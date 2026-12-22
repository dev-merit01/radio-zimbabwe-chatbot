"""Published viewer shortlist and staff-only video catalogue additions."""
import json
import re
from datetime import date

from django.db import transaction
from django.http import HttpResponseForbidden, JsonResponse
from django.shortcuts import render
from django.utils import timezone
from django.views.decorators.http import require_GET, require_POST

from apps.accounts.context_processors import get_active_station
from apps.voting.models import ChartShow, CleanedSong, EligibleEdition, ReviewAudit, VideoNominee
from apps.voting.pipeline import lock_station
from apps.voting.video_countdown import CODE, STATION

from .workspace import api_access


@require_GET
def shortlist(request):
    return render(request, "video_collection.html" if request.GET.get("view") == "collection"
                  else "video_shortlist.html", shortlist_context())


def shortlist_context():
    edition = EligibleEdition.objects.filter(station=STATION, chart_show__code=CODE,
                                            status="locked").select_related("chart_show").first()
    videos = VideoNominee.objects.filter(song__candidate_editions__edition=edition, released_on__year=2026).select_related("song"
             ).order_by("-released_on", "song__artist", "youtube_id") if edition else []
    return {
        "videos": videos, "edition": edition,
        "accepting": edition and edition.chart_show.accepts_at(timezone.now()),
    }


@require_POST
@api_access("admin", station_admin_right="shows")
def add_nominee(request):
    if get_active_station(request) != STATION:
        return HttpResponseForbidden()
    data = json.loads(request.body)
    artist, title, credit = [str(data.get(k) or "").strip() for k in ("artist", "title", "credit")]
    if not all(1 <= len(s) <= 240 for s in (artist, title, credit)) or credit.casefold() not in artist.casefold():
        raise ValueError("Enter the artist, title and the credited Zimbabwean artist as listed.")
    match = re.fullmatch(r"https://(?:www\.youtube\.com/watch\?v=|youtu\.be/)([\w-]{11})",
                         str(data.get("video_url", "")).strip(), re.ASCII)
    if not match:
        raise ValueError("Use a YouTube watch or youtu.be link.")
    released = date.fromisoformat(str(data.get("released_on", "")))
    if released.year != 2026 or released > timezone.localdate():
        raise ValueError("Choose the official video's 2026 release date.")
    with transaction.atomic():
        lock_station(STATION)
        if VideoNominee.objects.filter(youtube_id=match[1]).exists():
            raise ValueError("This video is already registered.")
        song, _ = CleanedSong.objects.get_or_create(station=STATION, canonical_name=f"{artist} - {title}",
                                                   defaults={"artist": artist, "title": title, "status": "verified"})
        if song.status != "verified":
            raise ValueError("Verify the existing catalogue entry before adding its video.")
        if VideoNominee.objects.filter(song=song).exists():
            raise ValueError("This recording already has a registered video.")
        nominee = VideoNominee.objects.create(song=song, youtube_id=match[1], credited_artist=credit,
                                             released_on=released)
        ReviewAudit.objects.create(station=STATION, actor=request.user, action="video_nominee_added",
                                   details={"nominee_id": nominee.pk, "credited_artist": credit})
    return JsonResponse({"ok": True})


@transaction.atomic
def save_video_settings(request, data):
    from .show_management import parsed_bool, save_show_settings
    from apps.voting.video_countdown import publish_campaign_shortlist

    lock_station(STATION)
    show = ChartShow.objects.select_for_update().get(station=STATION, code=CODE)
    if data.get("id") != show.pk:
        raise ValueError("Select ZBC TOP 50 to configure the countdown.")
    data = {**data, "name": "ZBC TOP 50"}
    if parsed_bool(data, "is_enabled", False) and not show.eligible_editions.filter(status="locked").exists():
        save_show_settings(request, STATION, {**data, "is_enabled": False})
        show.refresh_from_db()
        if not show.campaign_start or not show.campaign_end or show.campaign_end <= timezone.now():
            raise ValueError("Enter the opening time and a closing time in the future.")
        publish_campaign_shortlist(show, request.user)
    return save_show_settings(request, STATION, data)


@require_POST
@api_access("admin", station_admin_right="shows")
def save_programme(request):
    from .show_management import save_show_settings

    station = get_active_station(request)
    data = json.loads(request.body)
    if station == STATION:
        return save_video_settings(request, data)
    return save_show_settings(request, station, data)


@require_POST
@transaction.atomic
def staff_video_settings(request):
    from django.contrib import messages
    from django.core.exceptions import PermissionDenied
    from django.shortcuts import get_object_or_404, redirect
    from apps.accounts.models import StaffAccess
    from apps.accounts.staff_policy import permitted, shows_for, stations_for
    from .show_management import serialize

    user = request.user
    if not user.is_authenticated:
        raise PermissionDenied
    if not user.is_superuser:
        user.staff_access = get_object_or_404(StaffAccess.objects.select_for_update(), user=user)
    if not all(permitted(user, right) for right in ("shows", "view_shows")):
        raise PermissionDenied
    show = get_object_or_404(shows_for(user, stations_for(user)), station=STATION, code=CODE,
                             pk=request.POST.get("programme"), is_archived=False)
    data = serialize(show)
    data.update(presenter_name=request.POST.get("presenter", ""), campaign_start=request.POST.get("campaign_start"),
                campaign_end=request.POST.get("campaign_end"), is_enabled=request.POST.get("is_enabled") == "on")
    try:
        save_video_settings(request, data)
    except ValueError as exc:
        messages.error(request, str(exc))
    else:
        messages.success(request, "ZBC TOP 50 settings saved.")
    return redirect("/accounts/staff/?tab=shows")
