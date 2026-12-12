from django.contrib import messages
from django.contrib.auth.decorators import login_required
from django.core.exceptions import PermissionDenied
from django.core.paginator import Paginator
from django.db import transaction
from django.db.models import Q
from django.shortcuts import redirect, render
from django.utils import timezone
from django.views.decorators.http import require_http_methods

from apps.voting.models import CleanedSong, ReviewAudit, StationSongBlock
from apps.voting.pipeline import lock_station
from apps.voting.shared_catalogue import catalogue_stations, lock_catalogue, verified_songs
from apps.voting.song_blocks import CENTRAL
from .staff_policy import Role, access_for, stations_for


@login_required
@require_http_methods(["GET", "POST"])
def central_song_blocks(request):
    grant = access_for(request.user)
    if not request.user.is_superuser and not (grant and grant.role in (Role.MANAGER, Role.STATION_ADMIN)):
        raise PermissionDenied
    if request.GET.get("station") != CENTRAL or not stations_for(request.user).filter(pk=CENTRAL).exists():
        raise PermissionDenied
    directory = verified_songs(CENTRAL)
    active = StationSongBlock.objects.filter(station=CENTRAL, ends_at=None)
    if request.method == "POST":
        action = request.POST.get("action")
        ids = request.POST.getlist("songs")
        if action not in ("block", "allow") or not 1 <= len(ids) <= 100 or any(
            not pk.isascii() or not pk.isdigit() or len(pk) > 18 for pk in ids
        ):
            messages.error(request, "Select at least one song on this page.")
            return redirect(request.get_full_path())
        with transaction.atomic():
            lock_catalogue(CENTRAL)
            lock_station(CENTRAL)
            selected_ids = set(map(int, ids))
            available = directory if action == "block" else CleanedSong.objects.filter(pk__in=active.values("song_id"))
            selected = list(available.filter(pk__in=selected_ids))
            if len(selected) != len(selected_ids):
                messages.error(request, "The selection has changed. Check the songs and try again.")
                return redirect(request.get_full_path())
            pairs = Q()
            for song in selected:
                pairs |= Q(artist__iexact=song.artist, title__iexact=song.title)
            copies = CleanedSong.objects.filter(pairs, station__in=catalogue_stations(CENTRAL))
            moment = timezone.now()
            if action == "block":
                ids_to_add = copies.filter(status="verified").exclude(pk__in=active.values("song_id")).values_list("pk", flat=True)
                StationSongBlock.objects.bulk_create([
                    StationSongBlock(station=CENTRAL, song_id=pk, starts_at=moment) for pk in ids_to_add
                ])
            else:
                active.filter(song__in=copies).update(ends_at=moment)
            ReviewAudit.objects.create(station=CENTRAL, actor=request.user, action="station_song_" + action,
                                       details={"song_ids": sorted(selected_ids), "effective_at": moment.isoformat()})
        messages.success(request, "Central Radio voting blocks updated.")
        return redirect(request.get_full_path())

    blocked = request.GET.get("list") == "blocked"
    songs = (CleanedSong.objects.filter(pk__in=active.values("song_id")) if blocked else
             directory.exclude(pk__in=active.values("song_id")))
    query = request.GET.get("q", "").strip()[:160]
    if query:
        songs = songs.filter(Q(artist__icontains=query) | Q(title__icontains=query))
    page = Paginator(songs.order_by("artist", "title", "pk"), 50).get_page(request.GET.get("page"))
    return render(request, "accounts/central_song_blocks.html", {
        "server_workspace": True, "records": page, "blocked": blocked, "query": query,
    })
