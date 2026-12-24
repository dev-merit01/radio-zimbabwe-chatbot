import json
from datetime import date

from django.contrib import messages
from django.contrib.auth.decorators import login_required
from django.core.exceptions import PermissionDenied
from django.core.paginator import Paginator
from django.db import IntegrityError, transaction
from django.db.models import F, Q
from django.http import Http404
from django.shortcuts import get_object_or_404, redirect, render
from django.urls import reverse
from django.views.decorators.http import require_http_methods

from apps.charts.excel import chart_workbook
from apps.charts.publishing import publish_edition
from apps.dashboard.views import chart_today_for_show
from apps.voting.models import (
    CleanedSong,
    EligibleEdition,
    ReviewAudit,
    SuspectedSpamVote,
    WeeklyChart,
)
from apps.voting.shared_catalogue import catalogue_year_options
from apps.voting.pipeline import lock_station, review_song
from .models import BroadcastStation, StaffAccess
from .staff_forms import StaffAccountForm
from .staff_reporting import PHONE, dashboard_context
from .catalogue import catalogue_action, catalogue_template
from .workspace_scope import SECTIONS, scoped_catalogue, workspace_scope
from .staff_policy import (
    PRIVILEGES,
    shows_for,
    can_delegate_scope,
    can_delegate_privileges,
    Role,
    access_for,
    grantable_roles,
    permitted,
    require_privilege,
    stations_for,
)


@login_required
@require_http_methods(["GET", "POST"])
@transaction.atomic
def staff_accounts(request):
    if hasattr(request, "admin_station"):
        from .station_staff import staff_page
        return staff_page(request)
    actor = request.user
    if not actor.is_superuser:
        # Serialize delegation against a concurrent privilege edit.
        locked = StaffAccess.objects.select_for_update().filter(user=actor).first()
        if not locked:
            raise PermissionDenied
        actor.staff_access = locked
    roles = grantable_roles(actor)
    if not roles:
        raise PermissionDenied
    workspace = workspace_scope(request) if not actor.is_superuser else {}
    selected_station = workspace.get("selected_station")
    selected_show = workspace.get("show")
    scope = stations_for(actor)
    accounts = StaffAccess.objects.filter(
        role__in=roles, user__is_superuser=False, user__is_staff=False
    ).select_related("user")
    if not actor.is_superuser:
        accounts = (
            accounts.filter(stations__in=scope)
            .exclude(stations__in=BroadcastStation.objects.exclude(pk__in=scope))
            .distinct()
        )
    # Never let a delegate reset credentials or edit a more privileged account.
    visible = [
        row
        for row in accounts.order_by("user__username")
        if can_delegate_scope(actor, row)
        and can_delegate_privileges(actor, row)
    ]
    if selected_station:
        visible = [
            row
            for row in visible
            if row.network_access
            or row.role == Role.DIRECTOR
            or row.stations.filter(pk=selected_station.pk).exists()
        ]
    if selected_show:
        visible = [
            row
            for row in visible
            if shows_for(row.user, stations_for(row.user))
            .filter(pk=selected_show.pk)
            .exists()
        ]
    target = None
    if "edit" in request.GET:
        target = next(
            (row for row in visible if str(row.pk) == request.GET["edit"]), None
        )
        if not target:
            raise Http404
        target = StaffAccess.objects.select_for_update().get(pk=target.pk)
        if not actor.is_superuser and (
            not can_delegate_scope(actor, target)
            or target.role not in roles
            or target.stations.exclude(pk__in=scope).exists()
            or not can_delegate_privileges(actor, target)
        ):
            raise PermissionDenied
    role = target.role if target else request.GET.get("role", roles[0])
    if role not in roles:
        raise PermissionDenied
    form = StaffAccountForm(
        request.POST if request.method == "POST" else None,
        actor=actor,
        role=role,
        scope=scope,
        target=target,
    )
    if not target and selected_station:
        form.initial["stations"] = [selected_station.pk]
        if selected_show:
            form.initial.update(
                programme=selected_show.pk,
                selected_shows_only=True,
                shows=[selected_show.pk],
            )
    if request.method == "POST" and form.is_valid():
        if target and not actor.is_superuser:
            assigned = ({form.cleaned_data["programme"].station} if role == Role.PRESENTER else
                        {station.pk for station in form.cleaned_data.get("stations", [])})
            if assigned != set(target.stations.values_list("pk", flat=True)):
                raise PermissionDenied
        try:
            form.save()
        except IntegrityError:
            form.add_error(
                None, "Account details changed. Check the username and try again."
            )
        else:
            messages.success(request, "Staff account saved.")
            query = {
                key: request.GET[key]
                for key in ("station", "show", "archived", "period")
                if request.GET.get(key)
            }
            return redirect(reverse("accounts:staff_accounts", query=query))
    return render(
        request,
        "accounts/staff_accounts.html",
        {
            **workspace,
            "view_privileges": [right for _, _, _, right in SECTIONS],
            "form": form,
            "server_workspace": True,
            "creating_accounts": True,
            "show_form": bool(
                target or "role" in request.GET or request.method == "POST"
            ),
            "scope_stations": scope,
            "can_manage": True,
            "show_options": list(
                form.available_shows.values("pk", "name", "station", "is_archived")
            ),
            "roles": [(r, Role(r).label) for r in roles],
            "role": role,
            "role_name": Role(role).label,
            "target": target,
            "accounts": visible,
        },
    )


@login_required
@require_http_methods(["GET", "POST"])
def station_catalogue(request):
    require_privilege(request.user, "add_songs")
    station = getattr(request, "admin_station", None)
    if not station or request.GET.get("station") != station:
        raise PermissionDenied
    if request.method == "GET" and request.GET.get("template") == "songs":
        return catalogue_template(request.user)
    context = {
        "server_workspace": True,
        "selected_station": get_object_or_404(BroadcastStation, pk=station),
        "rights": ["add_songs"],
    }
    if request.method == "POST":
        response = catalogue_action(request, context)
        if response is not None:
            return response
    return render(request, "accounts/station_catalogue.html", context)


@login_required
@require_http_methods(["GET", "POST"])
def staff_home(request):
    user = request.user
    grant = access_for(user)
    if not user.is_superuser and not grant:
        raise PermissionDenied
    if request.method == "POST" and grant and grant.role == Role.MANAGER:
        with transaction.atomic():
            request.user.staff_access = get_object_or_404(StaffAccess.objects.select_for_update(), user=user, role=Role.MANAGER)
            return staff_workspace(request)
    return staff_workspace(request)


def staff_workspace(request):
    user = request.user
    grant = access_for(user)
    context = workspace_scope(request)
    show = context["show"]
    enabled = {key: label for key, label, _ in context["workspace_nav"]}
    tab = request.GET.get("tab", next(iter(enabled), "home"))
    if tab == "chart" and not (
        "overview" in enabled
        or "shows" in enabled
        or ("archive" in request.GET and "archives" in enabled)
    ):
        raise PermissionDenied
    if tab not in ("chart", "home") and tab not in enabled:
        raise PermissionDenied
    if tab == "chart" and not show:
        raise Http404
    if tab == "catalogue" and request.method == "GET" and request.GET.get("template") == "songs":
        return catalogue_template(user)
    if "archive" in request.GET:
        require_privilege(user, "archives")
    if "export" in request.GET and not (
        "overview" in enabled or "shows" in enabled or "archive" in request.GET
    ):
        raise PermissionDenied
    if request.GET.get("counted") == "1":
        require_privilege(user, "incoming")
    if request.method == "POST" and tab in {"review", "catalogue"} and request.POST.get("action") == "song_review":
        return staff_song_review(request, pending_only=tab == "review")
    if request.method == "POST" and tab == "review" and request.POST.get("action") == "review":
        return staff_flag_review(request)
    if request.method == "POST" and tab == "catalogue":
        response = catalogue_action(request, context)
        if response is not None:
            return response
    elif request.method == "POST":
        subject = show
        if request.POST.get("programme"):
            key = request.POST["programme"]
            if not key.isascii() or not key.isdecimal() or len(key) > 18:
                raise Http404
            subject = get_object_or_404(context["selected_shows"], pk=int(key))
        if not subject:
            raise Http404
        return show_action(request, subject)
    active_section = tab
    if "archive" in request.GET:
        active_section = "archives"
    elif tab == "chart":
        active_section = "shows" if "shows" in enabled else "overview"
    context.update(
        role_description=grant.role_description if grant else "",
        role_name=grant.get_role_display() if grant else "Super admin",
        can_manage=bool(grantable_roles(user)),
        tab=tab,
        active_section=active_section,
        section_title=enabled.get(tab, "Workspace" if tab == "home" else "Live chart"),
        rights=[key for key in PRIVILEGES if permitted(user, key)],
    )
    if not show and ("export" in request.GET or "archive" in request.GET):
        raise Http404
    if show and (
        tab in ("overview", "chart")
        or "export" in request.GET
        or "archive" in request.GET
    ):
        charts = WeeklyChart.objects.filter(
            station=show.station, chart_show=show, is_finalized=True
        )
        if "archive" in request.GET:
            key = request.GET["archive"]
            if not key.isdecimal() or len(key) > 18:
                raise Http404
            edition = get_object_or_404(charts, pk=int(key))
            countdown = edition.custom_countdown
            rows = [] if countdown else [
                {
                    "rank": e.rank,
                    "artists": e.artist,
                    "title": e.title,
                    "count": e.vote_count, "bonus_points": e.bonus_points,
                    "chart_votes": e.vote_count * edition.vote_multiplier + e.bonus_points,
                }
                for e in edition.entries.order_by("rank")
            ]
            context["edition"] = edition
        else:
            try:
                depth = max(1, min(int(request.GET.get("limit", show.chart_size)), 100))
            except ValueError:
                raise Http404
            context["chart_limit"] = depth
            chart = json.loads(
                chart_today_for_show(show, depth, user).content
            )
            countdown = chart.get("custom_countdown")
            rows = chart["top100"]
            context.update(chart_start=chart["week_start"], chart_end=chart["week_end"])
        if countdown:
            rows = [{**row, "chart_votes": row["points"], "count": row["points"]}
                    for row in countdown["rows"]]
        if request.GET.get("export"):
            require_privilege(user, "export")
            fields = ["rank", "artists", "title", "count"]
            headers = ["Rank", "Artist", "Title", "Votes"]
            if any(row.get("bonus_points") for row in rows):
                fields.append("bonus_points")
                headers.append("One-time bonus points")
            return chart_workbook(
                headers,
                ([r.get(field, 0) for field in fields] for r in rows),
            )
        context["rows"] = rows
    if "edition" in context:
        context["tab"] = tab = "chart"
        context["section_title"] = "Published chart"
    if tab in ("overview", "incoming"):
        context.update(
            dashboard_context(request, context, tab, "incoming" in context["rights"])
        )
    else:
        context.update(section_records(request, context, tab))
    template = (
        "accounts/staff_report_body.html"
        if request.headers.get("X-AirVote-Fragment") == "report"
        else "accounts/staff_home.html"
    )
    response = render(request, template, context)
    response["Cache-Control"] = "private, no-store"
    return response


def section_records(request, scope, tab):
    shows = scope["selected_shows"]
    if tab == "home":
        return {}
    if tab == "archives":
        records = (
            WeeklyChart.objects.filter(
                chart_show__in=shows,
                station=F("chart_show__station"),
                is_finalized=True,
            )
            .select_related("chart_show")
            .order_by("-week_end", "-pk")
        )
    elif tab == "review":
        show_flags = request.GET.get("held") == "1"
        records = scope["flags_query"] if show_flags else scope["flags_query"].none()
        search = request.GET.get("q", "").strip()[:100]
        if search:
            records = records.filter(Q(vote_text__icontains=search) | Q(vote_text="", text__icontains=search))
    elif tab == "eligibility":
        if scope["show"]:
            return {"editor_show": scope["show"]}
        records = (
            EligibleEdition.objects.filter(
                chart_show__in=shows, station=F("chart_show__station")
            )
            .select_related("chart_show")
            .order_by("-chart_date", "-pk")
        )
    elif tab == "catalogue":
        if request.GET.get("collection") == "videos":
            from apps.dashboard.video_countdown import shortlist_context
            return {"video_collection": True, **shortlist_context()}
        stations = scope["station_options"]
        if scope["selected_station"]:
            stations = stations.filter(pk=scope["selected_station"].pk)
        if scope["station_manager"] and scope["selected_station"].pk != "video_top_50":
            records = CleanedSong.objects.filter(station__in=stations.values("pk"), status="verified")
        else:
            records = scoped_catalogue(stations.values_list("pk", flat=True))
        years = list(catalogue_year_options(records))
        year = request.GET.get("year", "")
        if year:
            records = records.filter(catalogue_year=int(year)) if year in map(str, years) else records.none()
        records = records.filter(
            canonical_name__icontains=request.GET.get("q", "")[:100]
        ).order_by("artist", "title", "pk")
    elif tab == "shows":
        records = shows.order_by("station", "name", "pk")
    else:
        return {}
    result = {"records": Paginator(records, 30).get_page(request.GET.get("page"))}
    if tab == "catalogue":
        result["catalogue_years"] = years
    if tab == "review":
        for flag in result["records"]:
            flag.display_text = PHONE.sub("••••", flag.vote_text or flag.text)
        songs = scope["pending_songs_query"]
        if songs is not None and not show_flags:
            if search:
                songs = songs.filter(canonical_name__icontains=search)
            result["pending_songs"] = Paginator(songs, 30).get_page(request.GET.get("song_page"))
    if tab in {"review", "catalogue"} and request.GET.get("merge_song"):
        if not scope["station_manager"]:
            raise PermissionDenied
        station = scope["selected_station"].pk
        sources = scope["pending_songs_query"] if tab == "review" else CleanedSong.objects.filter(
            station=station, status__in=(*CleanedSong.REVIEW_STATUSES, "verified"),
        )
        source = get_object_or_404(sources, pk=song_review_id(request.GET["merge_song"]))
        result["merge_source"] = source
        search = request.GET.get("merge_q", "").strip()[:100]
        from apps.voting.models import StationRecordingRedirect
        targets = CleanedSong.objects.filter(station=station, status="verified").exclude(
            pk__in=StationRecordingRedirect.objects.filter(station=station).values("source_id")
        ).exclude(pk=source.pk)
        if search:
            targets = targets.filter(canonical_name__icontains=search)
        else:
            targets = targets.filter(Q(artist__iexact=source.artist) | Q(title__iexact=source.title))
        result["merge_targets"] = targets.order_by("artist", "title", "pk")[:20]
    return result


def song_review_id(key):
    if not key.isascii() or not key.isdecimal() or len(key) > 18:
        raise Http404
    return int(key)


@transaction.atomic
def staff_song_review(request, *, pending_only):
    user = request.user
    user.staff_access = get_object_or_404(StaffAccess.objects.select_for_update(), user=user)
    scope = workspace_scope(request)
    if not scope["station_manager"]:
        raise PermissionDenied
    decision = request.POST.get("decision")
    success = {"edit": "Song updated.", "verified": "Song verified.", "rejected": "Song rejected.", "merge": "Songs merged."}
    if decision not in success:
        raise PermissionDenied
    song_id = song_review_id(request.POST.get("song", ""))
    target_id = song_review_id(request.POST.get("target", "")) if decision == "merge" else None
    try:
        resolved = review_song(
            scope["selected_station"].pk, user, song_id, decision, target_id=target_id,
            artist=request.POST.get("artist"), title=request.POST.get("title"),
            station_only=True, pending_only=pending_only,
        )
    except CleanedSong.DoesNotExist as exc:
        raise Http404 from exc
    except ValueError as exc:
        messages.error(request, str(exc))
    else:
        message = success[decision]
        if decision in {"verified", "merge"}:
            message += f" Votes approved: {resolved}."
        messages.success(request, message)
        if decision == "merge" or (decision == "edit" and "edit_song" in request.GET):
            query = request.GET.copy()
            query.pop("edit_song", None)
            query.pop("merge_song", None)
            query.pop("merge_q", None)
            return redirect(reverse("accounts:staff_home", query=query))
    return redirect(request.get_full_path())


@transaction.atomic
def staff_flag_review(request):
    from apps.dashboard.show_management import resolve_flagged_vote

    user = request.user
    if not user.is_superuser:
        user.staff_access = get_object_or_404(StaffAccess.objects.select_for_update(), user=user)
    require_privilege(user, "view_review")
    require_privilege(user, "review")
    scope = workspace_scope(request)
    flag = get_object_or_404(
        scope["flag_scope"], pk=song_review_id(request.POST.get("flag", "")),
    )
    lock_station(flag.station)
    if flag.chart_show_id and flag.chart_show.is_archived:
        raise PermissionDenied
    try:
        state, _ = resolve_flagged_vote(flag.station, flag.pk, request.POST.get("decision"), user)
    except SuspectedSpamVote.DoesNotExist:
        messages.info(request, "This vote has already been reviewed.")
    except ValueError as exc:
        messages.error(request, str(exc))
    else:
        messages.success(request, "Vote released for processing." if state == "released" else "Flagged vote dismissed.")
    return redirect(request.get_full_path())


@transaction.atomic
def show_action(request, show):
    action = request.POST.get("action")
    if action not in ("publish", "shows"):
        raise PermissionDenied
    if not request.user.is_superuser:
        grant = get_object_or_404(
            StaffAccess.objects.select_for_update(), user=request.user
        )
        request.user.staff_access = grant
        if (
            not shows_for(request.user, stations_for(request.user))
            .filter(pk=show.pk)
            .exists()
        ):
            raise PermissionDenied
    if action == "publish" and not request.user.is_superuser:
        raise PermissionDenied
    if action == "publish" and not any(
        permitted(request.user, right) for right in ("view_overview", "view_shows")
    ):
        raise PermissionDenied
    if action == "shows":
        require_privilege(request.user, "view_shows")
    require_privilege(request.user, action)
    lock_station(show.station)
    show.refresh_from_db()
    if show.is_archived:
        raise PermissionDenied
    try:
        if action == "publish":
            publish_edition(
                show.station,
                date.fromisoformat(request.POST.get("date", "")),
                request.user,
                show.chart_size,
                show.kind,
                show,
            )
        elif show.station == "video_top_50":
            from apps.dashboard.show_management import save_show_settings, serialize

            data = serialize(show)
            data.update(presenter_name=request.POST.get("presenter", "").strip(),
                        campaign_start=request.POST.get("campaign_start"), campaign_end=request.POST.get("campaign_end"),
                        is_enabled=request.POST.get("is_enabled") == "on")
            save_show_settings(request, show.station, data)
        else:
            presenter = request.POST.get("presenter", "").strip()
            limit = int(request.POST.get("daily_limit", ""))
            if len(presenter) > 120 or not 1 <= limit <= 100:
                raise ValueError(
                    "Use a presenter name up to 120 characters and a daily limit from 1 to 100."
                )
            show.presenter_name, show.daily_limit = presenter, limit
            show.save(update_fields=["presenter_name", "daily_limit", "updated_at"])
            ReviewAudit.objects.create(
                station=show.station,
                actor=request.user,
                action="show_updated",
                details={"chart_show_id": show.pk, "daily_limit": limit},
            )
    except ValueError as exc:
        messages.error(request, str(exc))
    else:
        messages.success(request, "Changes saved.")
    return redirect(request.get_full_path())
