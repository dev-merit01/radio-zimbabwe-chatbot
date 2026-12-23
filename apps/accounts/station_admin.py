"""Bind each delegated studio request to one active, explicitly assigned station."""
from contextlib import nullcontext

from django.core.exceptions import PermissionDenied
from django.db import transaction
from django.http import JsonResponse
from django.shortcuts import redirect, render
from django.urls import Resolver404, resolve

from .models import BroadcastStation, StaffAccess
from .staff_policy import Role, stations_for


READ_PATHS = {
    "/api/workspace/shows", "/api/workspace/overview", "/api/workspace/eligibility",
    "/api/workspace/incoming", "/api/workspace/source-analytics", "/api/workspace/songs",
    "/api/workspace/unassigned", "/api/workspace/spam",
    "/api/chart/today", "/api/chart/archives", "/api/workspace/administration",
}
WRITE_ROUTES = {
    "video_nominee_add": "POST",
    "song_add": "POST", "song_review": "POST", "vote_merge": "POST", "vote_review": "POST", "staff_create": "POST",
    "assign_unassigned": "POST", "dismiss_unassigned": "POST", "review_suspicious_vote": "POST",
    "staff_deactivate": "PUT", "staff_update": "PUT",
}
SHELL_PATHS = {"/accounts/staff/catalogue/blocks/", "/", "/accounts/staff/catalogue/", "/accounts/staff/accounts/", "/accounts/profile/"}
UNSCOPED_PATHS = {"/video-top-50/", "/accounts/logout/", "/accounts/login/", "/api/desktop/status",
                  "/api/desktop/release", "/healthz/"}


def verify_station_access(user, station_id):
    if not user.is_authenticated or not user.is_active or not station_id:
        raise PermissionDenied
    if user.is_superuser:
        scope = BroadcastStation.objects.all()
    elif getattr(getattr(user, "staff_access", None), "role", None) in (Role.STATION_ADMIN, Role.MANAGER):
        scope = stations_for(user)
    else:
        raise PermissionDenied
    if not scope.filter(pk=station_id).exists():
        raise PermissionDenied
    return station_id


def require_local_song(station, pk):
    from apps.voting.models import CleanedSong
    if type(pk) is not int or not CleanedSong.objects.filter(pk=pk, station=station).exists():
        raise PermissionDenied


def denied(message="Permission Denied"):
    return JsonResponse({"error": message}, status=403)


def station_admin_response(request, get_response):
    path = request.path_info
    if path in UNSCOPED_PATHS:
        return get_response(request)
    if path == "/accounts/staff/":
        return redirect("dashboard") if request.method == "GET" else denied()
    api = path.startswith("/api/")
    write = request.method not in {"GET", "HEAD"}
    try:
        route = resolve(path).url_name
    except Resolver404:
        route = None
    # New APIs are inaccessible until their station scoping has been reviewed.
    role = request.user.staff_access.role
    if role == Role.MANAGER and api:
        manager_reads = READ_PATHS - {"/api/workspace/administration"}
        manager_writes = {"vote_review", "vote_merge", "assign_unassigned", "dismiss_unassigned",
                          "review_suspicious_vote", "manager_save_show", "manager_close_show", "manager_routing", "video_nominee_add"}
        allowed = ((request.method == "GET" and path in manager_reads)
                   or (request.method == "POST" and route in manager_writes))
        if not allowed:
            return denied()
    elif api:
        if not ((request.method == "GET" and (path in READ_PATHS or route == "chart_detail"))
                or WRITE_ROUTES.get(route) == request.method):
            return denied()
    elif path not in SHELL_PATHS and not (path == "/accounts/switch-station/" and request.method == "POST"):
        return denied()
    try:
        with transaction.atomic() if write else nullcontext():
            if write:
                # Super Admin edits to grants take the same row lock.
                grant = StaffAccess.objects.select_for_update().filter(
                    user=request.user, role=role, user__is_active=True,
                ).first()
                if grant is None:
                    raise PermissionDenied
                request.user.staff_access = grant
            choices = list(stations_for(request.user).values_list("pk", "name"))
            request.admin_station_choices = choices
            explicit = request.headers.get("X-AirVote-Station") if api else request.GET.get("station")
            if not choices:
                request.admin_station = None
                if path in SHELL_PATHS and not write:
                    return render(request, "dashboard/workspace.html")
                return JsonResponse({"error": "Contact Super Admin to request a station assignment.",
                                     "code": "NO_STATIONS"}, status=403)
            if api or explicit is not None:
                request.admin_station = verify_station_access(request.user, explicit)
            else:
                chosen = request.session.get("admin_station")
                request.admin_station = chosen if chosen in dict(choices) else choices[0][0]
            if api and request.GET.get("station", request.admin_station) != request.admin_station:
                raise PermissionDenied
            if api and "show_id" in request.GET:
                from apps.voting.models import ChartShow
                key = request.GET["show_id"]
                if not key.isascii() or not key.isdigit() or len(key) > 18 or not ChartShow.objects.filter(
                    station=request.admin_station, pk=int(key)
                ).exists():
                    raise PermissionDenied
            return get_response(request)
    except PermissionDenied:
        return denied()
