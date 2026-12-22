"""Bind studio requests to a permitted programme before invoking existing handlers."""

from django.core.exceptions import PermissionDenied
from django.db import transaction
from django.http import Http404
from django.shortcuts import get_object_or_404

from .models import StaffAccess
from .staff_policy import permitted, shows_for, stations_for


PROGRAMME_ENDPOINTS = {
    "/api/workspace/shows": ("GET", "view_shows"),
    "/api/workspace/songs": ("GET", "catalogue"),
    "/api/workspace/overview": ("GET", "view_overview"),
    "/api/chart/today": ("GET", "view_overview"),
    "/api/chart/archives": ("GET", "archives"),
    "/api/workspace/export": ("GET", "export"),
    "/api/workspace/eligibility": ("GET", "view_eligible"),
    "/api/workspace/eligibility/search": ("GET", "eligible"),
    "/api/workspace/eligibility/create": ("POST", "eligible"),
    "/api/workspace/eligibility/import": ("POST", "eligible"),
    "/api/workspace/eligibility/candidate": ("POST", "eligible"),
    "/api/workspace/eligibility/suggest": ("POST", "eligible"),
    "/api/workspace/eligibility/submit": ("POST", "publish_eligible"),
}


def programme_response(request, get_response):
    method, right = PROGRAMME_ENDPOINTS[request.path_info]
    if request.method != method:
        raise PermissionDenied
    with transaction.atomic():
        if method == "POST" and not request.user.is_superuser:
            request.user.staff_access = get_object_or_404(
                StaffAccess.objects.select_for_update(), user=request.user
            )
        if request.path_info == "/api/workspace/export":
            source = "archives" if request.GET.get("archive") else "view_overview"
            if not permitted(request.user, source):
                raise PermissionDenied
        if "/eligibility" in request.path_info and not permitted(
            request.user, "view_eligible"
        ):
            raise PermissionDenied
        key = request.headers.get("X-AirVote-Show")
        shows = shows_for(request.user, stations_for(request.user))
        if key:
            if not key.isascii() or not key.isdecimal() or len(key) > 18:
                raise Http404
            show = get_object_or_404(shows, pk=int(key))
        elif (
            not request.user.is_superuser
            and request.user.staff_access.role == StaffAccess.Role.PRESENTER
        ):
            show = get_object_or_404(shows)
        else:
            raise PermissionDenied
        video_editor = (show.station == "video_top_50" and right in {"eligible", "publish_eligible"}
                        and permitted(request.user, "shows"))
        if right and not (video_editor or permitted(request.user, right)):
            raise PermissionDenied
        if method == "POST" and show.is_archived:
            raise PermissionDenied
        if request.headers.get("X-AirVote-Station", show.station) != show.station:
            raise PermissionDenied
        request.workspace_show = show
        return get_response(request)
