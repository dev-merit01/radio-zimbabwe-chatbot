from django import forms
from django.contrib.auth import get_user_model
from django.core.cache import cache
from django.core.exceptions import ValidationError
from django.db import IntegrityError, transaction

from apps.voting.models import ChartShow, ReviewAudit
from .models import AccountProfile, BroadcastStation, PresenterAssignment, StaffAccess
from .passwords import STAFF_PASSWORD_MIN_LENGTH, login_attempt_key, validate_staff_password
from .staff_policy import DEFAULTS, MANAGER_REVIEW_RIGHTS, PRIVILEGES, Role, permitted, shows_for, access_for


class SingleStationRadio(forms.RadioSelect):
    def value_from_datadict(self, data, files, name):
        return data.getlist(name) if hasattr(data, "getlist") else data.get(name, [])

    def format_value(self, value):
        return super().format_value(value[0] if isinstance(value, (list, tuple)) and value else value)


class StaffAccountForm(forms.Form):
    username = forms.CharField(min_length=3, max_length=150)
    role_description = forms.CharField(
        max_length=200, required=False, label="Role description"
    )
    selected_shows_only = forms.BooleanField(
        required=False, label="Choose individual shows"
    )
    shows = forms.ModelMultipleChoiceField(
        queryset=ChartShow.objects.none(),
        required=False,
        widget=forms.CheckboxSelectMultiple,
    )
    password = forms.CharField(
        min_length=STAFF_PASSWORD_MIN_LENGTH,
        help_text=f"At least {STAFF_PASSWORD_MIN_LENGTH} characters.",
        max_length=128,
        strip=False,
        widget=forms.PasswordInput(attrs={"autocomplete": "new-password"}),
    )
    stations = forms.ModelMultipleChoiceField(
        queryset=BroadcastStation.objects.none(), widget=forms.CheckboxSelectMultiple
    )
    programme = forms.ModelChoiceField(queryset=ChartShow.objects.none())
    privileges = forms.MultipleChoiceField(
        required=False, widget=forms.CheckboxSelectMultiple
    )
    network_access = forms.BooleanField(
        required=False, label="All active stations, including future stations"
    )
    active = forms.BooleanField(required=False, initial=True, label="Account enabled")

    def __init__(self, *args, actor, role, scope, target=None, **kwargs):
        super().__init__(*args, **kwargs)
        self.role, self.actor, self.target = role, actor, target
        self.fields["stations"].queryset = scope
        if role == Role.MANAGER:
            self.fields["stations"].widget = SingleStationRadio()
            self.fields["stations"].widget.choices = self.fields["stations"].choices
        if role != Role.ADMIN or not actor.is_superuser:
            del self.fields["network_access"]
        else:
            self.fields["stations"].required = False
        if role == Role.STATION_ADMIN:
            self.fields["stations"].required = False
        self.available_shows = shows_for(actor, scope).order_by("station", "name")
        if role == Role.PRESENTER:
            del (
                self.fields["stations"],
                self.fields["shows"],
                self.fields["selected_shows_only"],
            )
            self.fields["programme"].queryset = self.available_shows.filter(
                is_archived=False
            )
        else:
            del self.fields["programme"]
            self.fields["shows"].queryset = self.available_shows
            if role == Role.DIRECTOR:
                del self.fields["stations"]
        self.included_privileges = MANAGER_REVIEW_RIGHTS if role == Role.MANAGER else frozenset()
        fixed_staff_role = (
            getattr(access_for(actor), "role", None) == Role.STATION_ADMIN
            and role in (Role.MANAGER, Role.PRESENTER) and target is None
        )
        choices = [
            (key, label)
            for key, label in PRIVILEGES.items()
            if (permitted(actor, key) or key in self.included_privileges or fixed_staff_role and key in DEFAULTS[role] and key != "publish")
            and (key not in {"presenters", "staff"} or role in {Role.ADMIN, Role.DIRECTOR})
            and (key != "staff" or role == Role.ADMIN)
            and (key != "verify_songs" or role == Role.MANAGER)
        ]
        self.fields["privileges"].choices = choices
        actor_grant = access_for(actor)
        self.requires_specific_shows = bool(
            not actor.is_superuser and actor_grant and actor_grant.selected_shows_only
        )
        self.initial["privileges"] = [
            key for key, _ in choices if key in DEFAULTS[role]
        ]
        self.initial["selected_shows_only"] = self.requires_specific_shows
        if target:
            self.fields["password"].required = False
            self.fields["password"].help_text += " Leave blank to keep the current password."
            self.initial.update(
                role_description=target.role_description,
                selected_shows_only=target.selected_shows_only,
                shows=list(target.shows.values_list("pk", flat=True)),
                network_access=target.network_access,
                username=target.user.username,
                active=target.user.is_active,
                privileges=target.privileges,
                stations=list(target.stations.all()),
            )
            if role == Role.PRESENTER:
                assignment = getattr(target.user, "presenter_assignment", None)
                self.initial["programme"] = (
                    assignment.chart_show_id if assignment else None
                )

    def clean_privileges(self):
        return [right for right in self.cleaned_data["privileges"] if right not in self.included_privileges]

    def clean(self):
        data = super().clean()
        if self.role in (Role.STATION_ADMIN, Role.MANAGER):
            data.update(privileges=list(DEFAULTS[self.role]), selected_shows_only=False, shows=[])
        privileges = data.get("privileges", [])
        if "add_songs" in privileges and "catalogue" not in privileges:
            self.add_error("privileges", "Select View the song catalogue to allow song additions.")
        username = data.get("username", "")
        users = get_user_model().objects.filter(username__iexact=username)
        if self.target:
            users = users.exclude(pk=self.target.user_id)
        if users.exists():
            self.add_error("username", "This username is already in use.")
        if self.role == Role.MANAGER:
            stations = data.get("stations", [])
            if len(stations) != 1:
                self.add_error("stations", "Choose one station for this manager.")
            else:
                occupied = StaffAccess.objects.filter(role=Role.MANAGER, stations=stations[0])
                if self.target:
                    occupied = occupied.exclude(pk=self.target.pk)
                if occupied.exists():
                    self.add_error("stations", "This station already has a manager account.")
        if (
            self.role == Role.ADMIN
            and not data.get("network_access")
            and not data.get("stations")
        ):
            self.add_error("stations", "Select stations or grant network access.")
        if self.role != Role.PRESENTER:
            chosen = data.get("shows")
            specific = data.get("selected_shows_only")
            if self.requires_specific_shows and not specific:
                self.add_error(
                    "selected_shows_only", "Choose shows within your own assignment."
                )
            if specific:
                if not chosen:
                    self.add_error("shows", "Select at least one chart show.")
                elif self.role != Role.DIRECTOR and not data.get("network_access"):
                    if chosen.exclude(
                        station__in=[s.pk for s in data.get("stations", [])]
                    ).exists():
                        self.add_error(
                            "shows", "Choose shows from the selected stations."
                        )
        candidate = get_user_model()(username=username)
        if username:
            try:
                candidate._meta.get_field("username").run_validators(username)
            except ValidationError as exc:
                self.add_error("username", exc)
        if data.get("password"):
            try:
                validate_staff_password(data["password"], candidate)
            except ValidationError as exc:
                self.add_error("password", exc)
        return data

    @transaction.atomic
    def save(self):
        data = self.cleaned_data
        if self.role == Role.MANAGER:
            station = BroadcastStation.objects.select_for_update().get(pk=data["stations"][0].pk)
            incumbents = StaffAccess.objects.filter(role=Role.MANAGER, stations=station)
            if self.target:
                incumbents = incumbents.exclude(pk=self.target.pk)
            if incumbents.exists():
                raise IntegrityError("This station already has a manager account.")
        user = self.target.user if self.target else get_user_model()()
        user.username, user.is_active = data["username"], data["active"]
        if data.get("password"):
            user.set_password(data["password"])
            if self.target:
                key = login_attempt_key(user.username)
                transaction.on_commit(lambda: cache.delete(key), robust=True)
        user.save()
        grant, _ = StaffAccess.objects.update_or_create(
            user=user,
            defaults={
                "role": self.role,
                "privileges": data.get("privileges", []),
                "role_description": data.get("role_description", ""),
                "selected_shows_only": bool(data.get("selected_shows_only")),
                "network_access": data.get("network_access", False),
            },
        )
        if self.role == Role.PRESENTER:
            show = data["programme"]
            stations = [show.station]
            PresenterAssignment.objects.update_or_create(
                user=user, defaults={"chart_show": show}
            )
        else:
            stations = [station.slug for station in data.get("stations", [])]
        grant.stations.set(stations)
        grant.shows.set(data.get("shows", []) if grant.selected_shows_only else [])
        profile, _ = AccountProfile.objects.get_or_create(user=user)
        if stations:
            profile.station = stations[0]
            profile.save(update_fields=["station"])
        ReviewAudit.objects.create(
            station=profile.station,
            actor=self.actor,
            action="staff_access_saved",
            details={
                "user_id": user.pk,
                "role": self.role,
                "stations": stations,
                "network_access": grant.network_access,
                "selected_shows": list(grant.shows.values_list("pk", flat=True))
                if grant.selected_shows_only
                else None,
                "privileges": grant.privileges,
                "active": user.is_active,
            },
        )
        return grant
