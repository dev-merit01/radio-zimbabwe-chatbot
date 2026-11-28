"""Resolve the manager's selected programme separately on every workspace request."""
from django.db import transaction
from django.http import Http404
from django.shortcuts import get_object_or_404

from .models import StaffAccess
from .staff_policy import Role, shows_for, stations_for


READ_PATHS = {
    "/", "/api/workspace/shows", "/api/workspace/overview", "/api/workspace/songs",
    "/api/workspace/eligibility",
}
EDIT_PATHS = {
    "/api/workspace/eligibility/create", "/api/workspace/eligibility/candidate",
    "/api/workspace/eligibility/suggest", "/api/workspace/eligibility/submit",
}


def manager_music_response(request, get_response):
    """Use the studio's existing programme and catalogue handlers with an explicit scope."""
    path = request.path_info
    key = request.GET.get("manager_show", "") if path == "/" else request.headers.get("X-AirVote-Show", "")
    if not key or not key.isascii() or not key.isdecimal() or len(key) > 18:
        return None
    editing = request.method == "POST" and path in EDIT_PATHS
    if not editing and not (request.method == "GET" and path in READ_PATHS):
        return None
    with transaction.atomic():
        if editing:
            grant = get_object_or_404(StaffAccess.objects.select_for_update(), user=request.user, role=Role.MANAGER)
            request.user.staff_access = grant
            if "eligible" not in grant.privileges:
                from django.core.exceptions import PermissionDenied
                raise PermissionDenied
        show = shows_for(request.user, stations_for(request.user)).filter(pk=int(key), is_archived=False).first()
        if show is None:
            raise Http404
        request.manager_workspace_show = show
        return get_response(request)
