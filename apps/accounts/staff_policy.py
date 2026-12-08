from django.conf import settings
from django.core.exceptions import PermissionDenied

from .models import BroadcastStation, StaffAccess

Role = StaffAccess.Role
MANAGER_REVIEW_RIGHTS = frozenset({"view_review", "verify_songs"})
PRIVILEGES = {
    "view_overview": "View overview and live charts",
    "view_shows": "View chart shows",
    "view_eligible": "View eligible song lists",
    "view_review": "View the review queue and count",
    "catalogue": "View the song catalogue",
    "add_songs": "Add verified songs manually or from Excel",
    "incoming": "View incoming votes",
    "archives": "View published chart archives",
    "eligible": "Prepare eligible song lists",
    "publish_eligible": "Publish eligible song lists",
    "export": "Export chart reports",
    "review": "Resolve flagged votes",
    "verify_songs": "Edit, verify, reject and merge songs at the assigned station",
    "publish": "Publish final charts",
    "shows": "Edit programme details and daily limits",
    "presenters": "Manage presenter accounts",
    "staff": "Manage station manager accounts",
}
DEFAULTS = {
    Role.PRESENTER: ("view_overview", "view_shows", "view_eligible", "catalogue", "eligible", "publish_eligible", "export", "archives"),
    Role.MANAGER: ("view_overview", "view_shows", "view_eligible", "view_review", "catalogue", "publish_eligible", "incoming", "archives", "eligible", "export", "review", "add_songs", "shows", "verify_songs"),
    Role.DIRECTOR: ("view_overview", "view_shows", "incoming", "export", "archives"),
    Role.STATION_ADMIN: ("view_overview", "view_shows", "view_eligible", "incoming", "view_review", "catalogue", "add_songs", "archives", "review", "verify_songs", "presenters", "staff"),
    Role.ADMIN: tuple(key for key in PRIVILEGES if key not in ("eligible", "publish_eligible", "verify_songs")),
}


def access_for(user):
    return getattr(user, "staff_access", None)


def permitted(user, privilege):
    grant = access_for(user)
    if privilege == "publish":
        return user.is_superuser
    if not user.is_superuser and grant and grant.role in (Role.STATION_ADMIN, Role.MANAGER):
        return privilege in DEFAULTS[grant.role]
    return user.is_superuser or bool(grant and privilege in grant.privileges)


def can_delegate_privileges(actor, target):
    rights = set(target.privileges)
    if target.role == Role.MANAGER:
        # Station-wide manager administration includes the role's built-in rights.
        rights -= MANAGER_REVIEW_RIGHTS
    return all(permitted(actor, key) for key in rights)


def stations_for(user):
    stations = BroadcastStation.objects.filter(is_active=True)
    grant = access_for(user)
    if not user.is_superuser and not (
        grant
        and (
            grant.role == Role.DIRECTOR
            or (grant.role == Role.ADMIN and grant.network_access)
        )
    ):
        if grant and grant.role == Role.MANAGER and grant.stations.count() != 1:
            return stations.none()
        stations = stations.filter(staffaccess=grant) if grant else stations.none()
    if (
        settings.AIRVOTE_COMPANY_LICENSING_ENFORCED
        or settings.AIRVOTE_LICENSING_ENFORCED
    ):
        from apps.licensing.verification import licence_status

        stations = stations.filter(
            pk__in=[
                slug
                for slug in stations.values_list("pk", flat=True)
                if licence_status(slug)["permitted"]
            ]
        )
    return stations


def grantable_roles(user):
    if user.is_superuser:
        return list(Role.values)
    if access_for(user) and access_for(user).role == Role.STATION_ADMIN:
        return [Role.PRESENTER, Role.MANAGER]
    if access_for(user) and access_for(user).role == Role.MANAGER:
        return []
    roles = []
    if permitted(user, "presenters"):
        roles.append(Role.PRESENTER)
    if permitted(user, "staff") and access_for(user).role == Role.ADMIN and not access_for(user).selected_shows_only and all(permitted(user, right) for right in DEFAULTS[Role.MANAGER]):
        roles.append(Role.MANAGER)
    return roles


def require_privilege(user, name):
    if not permitted(user, name):
        raise PermissionDenied


def shows_for(user, stations):
    from apps.voting.models import ChartShow

    shows = ChartShow.objects.filter(station__in=stations.values("slug")).exclude(
        kind="legacy"
    )
    grant = access_for(user)
    if not user.is_superuser and grant and grant.role == Role.PRESENTER:
        return shows.filter(presenters__user=user, is_archived=False, station=user.profile.station)
    if not user.is_superuser and grant and grant.role != Role.MANAGER and grant.selected_shows_only:
        return shows.filter(pk__in=grant.shows.values("pk"))
    return shows


def can_delegate_scope(actor, target):
    grant = access_for(actor)
    if actor.is_superuser or not grant or not grant.selected_shows_only:
        return True
    allowed = grant.shows.values("pk")
    if target.role == Role.PRESENTER:
        assignment = getattr(target.user, "presenter_assignment", None)
        return bool(
            assignment and grant.shows.filter(pk=assignment.chart_show_id).exists()
        )
    return (
        target.selected_shows_only and not target.shows.exclude(pk__in=allowed).exists()
    )
