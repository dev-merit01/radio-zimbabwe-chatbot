"""Station-scoped account provisioning and credential management."""
import json
from dataclasses import dataclass

from django import forms
from django.contrib.auth import get_user_model
from django.core.cache import cache
from django.core.exceptions import PermissionDenied, ValidationError
from django.db import IntegrityError, transaction
from django.db.models import Count
from django.http import JsonResponse
from django.views.decorators.http import require_POST, require_http_methods

from apps.voting.models import ReviewAudit
from .models import AccountProfile, BroadcastStation, PresenterAssignment, StaffAccess
from .passwords import login_attempt_key, validate_staff_password
from .staff_forms import StaffAccountForm
from .staff_policy import DEFAULTS, Role
from .station_admin import denied, verify_station_access

STAFF_ROLES = (Role.PRESENTER, Role.MANAGER)


@dataclass
class StaffMember:
    """The account directory also includes presenters provisioned before StaffAccess."""
    user: object
    grant: StaffAccess | None
    managed_by_super_admin: bool

    @property
    def user_id(self):
        return self.user.pk

    @property
    def role(self):
        return self.grant.role if self.grant else Role.PRESENTER

    @property
    def role_description(self):
        return self.grant.role_description if self.grant else ""

    def get_role_display(self):
        return Role(self.role).label


def directory(station):
    # Filter membership separately so Count includes inactive and other stations.
    eligible = StaffAccess.objects.filter(stations=station).values("pk")
    grants = StaffAccess.objects.filter(pk__in=eligible, role__in=STAFF_ROLES, user__is_staff=False,
                                        user__is_superuser=False).select_related("user").annotate(
        station_count=Count("stations")
    )
    rows = [StaffMember(row.user, row, row.network_access or row.station_count != 1) for row in grants]
    legacy = PresenterAssignment.objects.filter(
        user__staff_access__isnull=True, user__is_staff=False, user__is_superuser=False,
        chart_show__station=station,
    ).select_related("user__profile")
    for assignment in legacy:
        profile = getattr(assignment.user, "profile", None)
        rows.append(StaffMember(assignment.user, None, not profile or profile.station != station))
    return sorted(rows, key=lambda member: member.user.username.casefold())


def editable_staff(actor, station, staff_id):
    # The grant is also locked by Super Admin's station-assignment editor.
    grant = StaffAccess.objects.select_for_update().filter(user_id=staff_id).first()
    user = get_user_model().objects.select_for_update().filter(pk=staff_id, is_staff=False, is_superuser=False).first()
    if not user:
        raise PermissionDenied
    if grant:
        if grant.role not in STAFF_ROLES or not grant.stations.filter(pk=station).exists():
            raise PermissionDenied
        shared = grant.network_access or grant.stations.exclude(pk=station).exists()
    else:
        # Legacy assignments and the user's profile must agree. Never infer a
        # presenter role from a station profile alone (monitoring users have one too).
        assigned = PresenterAssignment.objects.select_for_update().filter(user=user, chart_show__station=station)
        if not list(assigned.values_list("pk", flat=True)):
            raise PermissionDenied
        profile = AccountProfile.objects.select_for_update().filter(user=user).first()
        shared = not profile or profile.station != station
    if shared and not actor.is_superuser:
        raise PermissionDenied("Managed by Super Admin")
    return StaffMember(user, grant, shared)


class StaffDetailsForm(forms.Form):
    username = forms.CharField(min_length=3, max_length=150)
    password = forms.CharField(required=False, max_length=128, strip=False, widget=forms.PasswordInput)
    role_description = forms.CharField(required=False, max_length=200)
    active = forms.BooleanField(required=False)

    def __init__(self, *args, member, **kwargs):
        self.member = member
        super().__init__(*args, initial={"username": member.user.username, "active": member.user.is_active,
                                       "role_description": member.role_description}, **kwargs)
        if not member.grant:
            del self.fields["role_description"]

    def clean_username(self):
        username = self.cleaned_data["username"]
        get_user_model()._meta.get_field("username").run_validators(username)
        if get_user_model().objects.filter(username__iexact=username).exclude(pk=self.member.user_id).exists():
            raise ValidationError("This username is already in use.")
        return username

    def clean_password(self):
        value = self.cleaned_data["password"]
        if value:
            validate_staff_password(value, self.member.user)
        return value

    def save(self, actor, station):
        user = self.member.user
        data = self.cleaned_data
        user.username, user.is_active = data["username"], data["active"]
        changed = ["username", "is_active"]
        if data["password"]:
            changed.append("password")
            user.set_password(data["password"])
            transaction.on_commit(lambda: cache.delete(login_attempt_key(user.username)), robust=True)
        user.save(update_fields=changed)
        if self.member.grant:
            self.member.grant.role_description = data["role_description"]
            self.member.grant.save(update_fields=["role_description"])
        ReviewAudit.objects.create(actor=actor, station=station, action="staff_details_saved",
                                   details={"user_id": user.pk, "active": user.is_active,
                                            "password_reset": bool(data["password"])})


def create_form(actor, station, role, data):
    if role not in STAFF_ROLES:
        raise PermissionDenied
    values = None
    if data is not None:
        values = {key: data[key] for key in ("username", "password", "programme", "role_description") if key in data}
        values.update(stations=[station], active=True, privileges=[
            key for key in DEFAULTS[role] if key not in {"publish", "verify_songs"}
        ])
        programme = values.get("programme")
        if programme and role != Role.PRESENTER:
            raise PermissionDenied
        if programme:
            from apps.voting.models import ChartShow
            key = str(programme)
            if not key.isascii() or not key.isdigit() or len(key) > 18 or not ChartShow.objects.filter(
                pk=int(key), station=station
            ).exists():
                raise PermissionDenied
    return StaffAccountForm(values, actor=actor, role=role, scope=BroadcastStation.objects.filter(pk=station))


def staff_command(request, action, staff_id=None):
    try:
        with transaction.atomic():
            if not request.user.is_superuser and getattr(getattr(request.user, "staff_access", None), "role", None) != Role.STATION_ADMIN:
                raise PermissionDenied
            station = verify_station_access(request.user, request.headers.get("X-AirVote-Station"))
            data = json.loads(request.body or b"{}")
            if not isinstance(data, dict):
                raise ValueError
            if action == "create":
                if data.keys() - {"role", "username", "password", "programme", "role_description"}:
                    raise PermissionDenied
                role = data.get("role")
                form = create_form(request.user, station, role, data)
                if not form.is_valid():
                    return JsonResponse({"errors": form.errors}, status=400)
                grant = form.save()
                return JsonResponse({"id": grant.user_id, "station_id": station}, status=201)
            grant = editable_staff(request.user, station, staff_id)
            if action == "deactivate":
                if data:
                    raise PermissionDenied
                grant.user.is_active = False
                grant.user.save(update_fields=["is_active"])
                ReviewAudit.objects.create(actor=request.user, station=station, action="staff_deactivated",
                                           details={"user_id": staff_id})
            else:
                if data.keys() - StaffDetailsForm.base_fields.keys():
                    raise PermissionDenied
                previous = StaffDetailsForm(member=grant).initial
                form = StaffDetailsForm({**previous, **data}, member=grant)
                if not form.is_valid():
                    return JsonResponse({"errors": form.errors}, status=400)
                form.save(request.user, station)
            return JsonResponse({"ok": True})
    except PermissionDenied as exc:
        return denied(str(exc) or "Permission Denied")
    except (ValueError, UnicodeDecodeError):
        return JsonResponse({"error": "Invalid request."}, status=400)
    except IntegrityError:
        return JsonResponse({"error": "Conflicting staff account details."}, status=409)


@require_POST
def create_staff(request):
    return staff_command(request, "create")


@require_http_methods(["PUT"])
def deactivate_staff(request, staff_id):
    return staff_command(request, "deactivate", staff_id)


@require_http_methods(["PUT"])
def update_staff(request, staff_id):
    return staff_command(request, "update", staff_id)


def staff_page(request):
    from django.contrib import messages
    from django.shortcuts import redirect, render
    from django.urls import reverse

    station = request.admin_station
    if "station" not in request.GET:
        if request.method != "GET":
            raise PermissionDenied
        query = request.GET.copy()
        query["station"] = station
        return redirect(reverse("accounts:staff_accounts", query=query))
    rows = directory(station)
    target = None
    if "edit" in request.GET:
        key = request.GET["edit"]
        if not key.isascii() or not key.isdigit() or len(key) > 18:
            raise PermissionDenied
        target = editable_staff(request.user, station, int(key))
    role = target.role if target else request.GET.get("role", Role.PRESENTER)
    data = request.POST if request.method == "POST" else None
    if data is not None and data.keys() - {"csrfmiddlewaretoken", "username", "password", "programme",
                                           "role_description", "active"}:
        raise PermissionDenied
    form = StaffDetailsForm(data, member=target) if target else create_form(request.user, station, role, data)
    if data is not None and form.is_valid():
        try:
            with transaction.atomic():
                if target:
                    form.save(request.user, station)
                else:
                    form.save()
        except IntegrityError:
            form.add_error("username", "This username is already in use.")
        else:
            messages.success(request, "Staff account saved.")
            return redirect(reverse("accounts:staff_accounts", query={"station": station}))
    return render(request, "accounts/staff_accounts.html", {
        "form": form, "accounts": rows, "creating_accounts": True, "server_workspace": True,
        "target": target, "role": role, "role_name": Role(role).label, "roles": [(r, r.label) for r in STAFF_ROLES],
        "show_form": bool(target or "role" in request.GET), "can_manage": True,
    })
