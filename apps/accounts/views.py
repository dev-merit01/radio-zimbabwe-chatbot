from django.contrib import messages
from django.contrib.auth import authenticate, get_user_model, login, logout
from django.contrib.auth.decorators import login_required, user_passes_test
from django.shortcuts import redirect, render
from django.http import JsonResponse
from django.core.cache import cache
from django.utils.http import url_has_allowed_host_and_scheme
from django.views.decorators.http import require_POST
import hashlib


def safe_next(request, value):
    return (
        value
        if value
        and url_has_allowed_host_and_scheme(
            value, {request.get_host()}, require_https=request.is_secure()
        )
        else "/"
    )


from .passwords import login_attempt_key
from .forms import LoginForm, RegistrationForm
from .models import station_choices, station_exists, station_label


def login_view(request):
    if request.user.is_authenticated:
        return redirect("dashboard")

    next_url = safe_next(request, request.POST.get("next", request.GET.get("next", "")))

    if request.method == "POST":
        form = LoginForm(request.POST)
        if form.is_valid():
            username = form.cleaned_data["username"]
            password = form.cleaned_data["password"]
            # Creation rejects case-only duplicates. Older databases can still
            # contain them, in which case Django must use the exact spelling.
            matches = list(get_user_model().objects.filter(
                username__iexact=username
            ).values_list("username", flat=True)[:2])
            if len(matches) == 1:
                username = matches[0]
            throttle = login_attempt_key(username)
            try:
                if cache.add(throttle, 1, 900):
                    attempts = 1
                else:
                    attempts = cache.incr(throttle)
            except Exception:
                messages.error(
                    request,
                    "Sign-in is temporarily unavailable. Please try again shortly.",
                )
                return render(
                    request,
                    "accounts/login.html",
                    {"form": form, "next": next_url},
                    status=503,
                )
            if attempts > 10:
                messages.error(
                    request, "Too many sign-in attempts. Please wait 15 minutes."
                )
                return render(
                    request,
                    "accounts/login.html",
                    {"form": form, "next": next_url},
                    status=429,
                )
            user = authenticate(request, username=username, password=password)
            if user is not None:
                from apps.voting.models import ChartShow
                from .permissions import SESSION_CHART_SHOW_KEY

                chosen = form.cleaned_data.get("chart_show")
                show = None
                from .staff_policy import Role, access_for
                grant = access_for(user)
                if grant and not user.is_superuser:
                    if grant.role != Role.PRESENTER:
                        cache.delete(throttle)
                        login(request, user)
                        return redirect("dashboard" if grant.role == Role.STATION_ADMIN else "accounts:staff_home")
                    from .permissions import presenter_show
                    show = presenter_show(user)
                    if show and (show.is_archived or not station_exists(show.station, active_only=True)):
                        show = None
                    if show is None:
                        form.add_error("chart_show", "Ask your administrator to assign an active programme.")
                elif not user.is_superuser:
                    if not chosen:
                        form.add_error("chart_show", "Choose the chart show you are presenting.")
                    else:
                        station = getattr(getattr(user, "profile", None), "station", None)
                        if station and station_exists(station, active_only=True):
                            show = ChartShow.objects.filter(
                                pk=int(chosen), station=station,
                                kind__in=("weekly", "year_end"),
                                is_archived=False,
                            ).first()
                        if show is None:
                            form.add_error(
                                "chart_show",
                                "Select a chart show belonging to your station.",
                            )
                if user.is_superuser or show is not None:
                    cache.delete(throttle)
                    login(request, user)
                    # The selected programme belongs to this login session,
                    # never to a URL or a user-editable station switch value.
                    request.session.pop("switched_station", None)
                    request.session.pop("station_access_version", None)
                    request.session.pop(SESSION_CHART_SHOW_KEY, None)
                    if show is not None:
                        request.session[SESSION_CHART_SHOW_KEY] = show.pk
                    return redirect(next_url or "dashboard")
                return render(
                    request, "accounts/login.html",
                    {"form": form, "next": next_url}, status=400,
                )
            messages.error(request, "Invalid credentials, or your account is awaiting administrator approval.")
    else:
        form = LoginForm()

    return render(
        request,
        "accounts/login.html",
        {
            "form": form,
            "next": next_url,
        },
    )


def register_view(request):
    if request.user.is_authenticated:
        return redirect("dashboard")
    form = RegistrationForm(request.POST or None)
    if request.method == "POST":
        from django.db import IntegrityError
        # Bound account-creation work; do not trust proxy headers as client identity.
        key = "register:" + hashlib.sha256(request.META.get("REMOTE_ADDR", "").encode()).hexdigest()
        try:
            attempts = 1 if cache.add(key, 1, 3600) else cache.incr(key)
        except Exception:
            form.add_error(None, "Registration is temporarily unavailable. Please try again shortly.")
            return render(request, "accounts/register.html", {"form": form}, status=503)
        if attempts > 10:
            form.add_error(None, "Too many registration attempts. Please try again in an hour.")
            return render(request, "accounts/register.html", {"form": form}, status=429)
        if form.is_valid():
            try:
                form.save()
            except IntegrityError:
                form.add_error("username", "That username is already taken.")
            else:
                messages.success(request, "Account created. An administrator must approve your station access before you can sign in.")
                return redirect("accounts:login")
    return render(request, "accounts/register.html", {"form": form})


@login_required
@require_POST
def logout_view(request):
    logout(request)
    return redirect("accounts:login")


@login_required
def switch_station(request):
    from django.contrib.auth.hashers import check_password
    from .models import StationAccess
    from .context_processors import get_active_station
    from .permissions import request_presenter_show
    from apps.voting.models import ReviewAudit
    if request_presenter_show(request):
        return JsonResponse(
            {"error": "Presenters are restricted to their assigned station."},
            status=403,
        )

    if request.method == "GET":
        return JsonResponse({"current_station": get_active_station(request),
            "stations": [{"value": s, "label": label} for s, label in station_choices()]})
    if request.method != "POST":
        return JsonResponse({"error": "POST required"}, status=405)
    station = request.POST.get("station")
    next_url = safe_next(request, request.POST.get("next", "/"))
    if hasattr(request, "admin_station"):
        from .station_admin import verify_station_access
        verify_station_access(request.user, station)
        request.session["admin_station"] = station
        return redirect(next_url)
    if not station_exists(station, active_only=not request.user.is_superuser):
        return JsonResponse({"error": "Invalid station selected."}, status=400)
    previous = get_active_station(request)
    if station == previous:
        return redirect(next_url)
    version = None
    if not request.user.is_superuser:
        throttle = f"station-switch:{request.user.pk}"
        try:
            attempts = 1 if cache.add(throttle, 1, 900) else cache.incr(throttle)
        except Exception:
            return JsonResponse({"error": "Station switching temporarily unavailable."}, status=503)
        if attempts > 10:
            messages.error(request, "Too many station password attempts. Wait 15 minutes.")
            return redirect(next_url)
        access = StationAccess.objects.filter(station=station).first()
        password = request.POST.get("password", "")
        if not access or not password or len(password) > 128 or not check_password(password, access.password_hash):
            messages.error(request, "Station password not accepted. Ask an administrator for access.")
            return redirect(next_url)
        cache.delete(throttle)
        version = str(access.version)
    request.session["switched_station"] = station
    request.session["station_access_version"] = version
    request.session.cycle_key()
    ReviewAudit.objects.create(station=station, actor=request.user,
        action="station_switch", details={"from": previous})
    messages.success(request, f"Switched to {station_label(station)}")
    return redirect(next_url)


@login_required
@user_passes_test(lambda u: u.is_superuser)
@require_POST
def clear_station_switch(request):
    """Clear the station switch and return to user's default station."""
    if "switched_station" in request.session:
        del request.session["switched_station"]
        messages.success(request, "✅ Returned to your default station.")

    next_url = (
        request.GET.get("next") or request.META.get("HTTP_REFERER") or "dashboard"
    )
    return redirect(safe_next(request, next_url))


@login_required
def profile_view(request):
    from django.contrib.auth.forms import PasswordChangeForm
    from django.contrib.auth import update_session_auth_hash
    from .forms import ProfileForm
    from .context_processors import get_active_station_display
    profile_form = ProfileForm(instance=request.user)
    password_form = PasswordChangeForm(request.user)
    if request.method == "POST":
        if request.POST.get("action") == "password":
            password_form = PasswordChangeForm(request.user, request.POST)
            if password_form.is_valid():
                user = password_form.save()
                update_session_auth_hash(request, user)
                messages.success(request, "Password changed. Other signed-in sessions will need to sign in again.")
                return redirect("accounts:profile")
        elif request.POST.get("action") == "profile":
            profile_form = ProfileForm(request.POST, instance=request.user)
            if profile_form.is_valid():
                profile_form.save()
                messages.success(request, "Profile updated.")
                return redirect("accounts:profile")
        else:
            return JsonResponse({"error": "Invalid profile action."}, status=400)
    profile = getattr(request.user, "profile", None)
    return render(request, "accounts/profile.html", {
        "connection_origin": request.build_absolute_uri("/") if request.user.is_superuser else None,
        "profile_form": profile_form, "password_form": password_form,
        "assigned_station": station_label(profile.station) if profile else "Administrator access",
        "current_station": get_active_station_display(request),
    })
