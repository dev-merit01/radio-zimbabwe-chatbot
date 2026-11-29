"""Resolve the current station, programme and navigation from the staff grant."""

from django.db.models import Exists, F, OuterRef, Q
from django.http import Http404
from django.shortcuts import get_object_or_404

from apps.voting.models import CleanedSong, RawVote, SuspectedSpamVote
from .context_processors import local_station_logo
from .staff_policy import Role, access_for, permitted, shows_for, stations_for


SECTIONS = (
    ("overview", "Overview", "grid", "view_overview"),
    ("shows", "Chart shows", "broadcast", "view_shows"),
    ("eligibility", "Eligible songs", "check", "view_eligible"),
    ("incoming", "Incoming votes", "wave", "incoming"),
    ("review", "Review queue", "review", "view_review"),
    ("catalogue", "Song catalogue", "music", "catalogue"),
    ("archives", "Chart archives", "folder", "archives"),
)


def workspace_scope(request):
    user = request.user
    grant = access_for(user)
    stations = stations_for(user)
    shows = shows_for(user, stations)
    station = show = None
    fixed_station = (
        grant and grant.role in (Role.MANAGER, Role.PRESENTER) and not user.is_superuser
    )
    fixed_show = fixed_station and grant.role == Role.PRESENTER
    if request.GET.get("station"):
        station = get_object_or_404(stations, pk=request.GET["station"])
    elif fixed_station:
        station = stations.first()
    if request.GET.get("show"):
        key = request.GET["show"]
        if not key.isascii() or not key.isdecimal() or len(key) > 18:
            raise Http404
        show = get_object_or_404(shows, pk=int(key))
    elif fixed_show:
        show = get_object_or_404(shows)
    if show:
        if station and show.station != station.pk:
            raise Http404
        station = get_object_or_404(stations, pk=show.station)
    archived = request.GET.get("archived") == "1" or bool(show and show.is_archived)
    options = shows if archived else shows.filter(is_archived=False)
    if station:
        options = options.filter(station=station.pk)
    selected = options.filter(pk=show.pk) if show else options
    flags = (
        SuspectedSpamVote.objects.filter(
            chart_show__in=selected, station=F("chart_show__station"), state="pending"
        )
        .select_related("chart_show")
        .order_by("received_at", "pk")
    )
    nav = [
        (key, title, icon)
        for key, title, icon, right in SECTIONS
        if not right or permitted(user, right)
    ]
    fallback = local_station_logo(station.pk) if station else ""
    return {
        "scoped_workspace": True,
        "server_workspace": True,
        "report": True,
        "station_options": stations,
        "selected_station": station,
        "show": show,
        "programmes": options.order_by("name"),
        "selected_shows": selected,
        "fixed_station": fixed_station,
        "fixed_show": fixed_show,
        "station_manager": bool(fixed_station and not fixed_show),
        "archived": archived,
        "report_station_logo": (station.logo_url or fallback) if station else "",
        "report_station_logo_fallback": fallback,
        "workspace_nav": nav,
        "flags_query": flags,
        "queue_count": flags.count() if permitted(user, "view_review") else None,
    }


def scoped_catalogue(stations, shows=None):
    songs = CleanedSong.objects.filter(status="verified", station__in=stations)
    if shows is None:
        return songs
    votes = RawVote.objects.filter(
        chart_show__in=shows,
        station=OuterRef("station"),
        match_key=OuterRef("match_keys__match_key"),
    )
    return songs.filter(
        Q(
            candidate_editions__edition__chart_show__in=shows,
            candidate_editions__edition__station=F("station"),
        )
        | Q(
            chart_entries__chart__chart_show__in=shows,
            chart_entries__chart__station=F("station"),
        )
        | Exists(votes)
    ).distinct()
