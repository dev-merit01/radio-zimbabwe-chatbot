"""Resolve the current station, programme and navigation from the staff grant."""

from django.db.models import Exists, F, OuterRef, Q, Sum
from django.http import Http404
from django.shortcuts import get_object_or_404

from apps.voting.models import MatchKeyMapping, RawVote
from apps.voting.review_queue import review_flags, review_songs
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
    station_manager = bool(fixed_station and not fixed_show)
    station_scope = [station.pk] if station else stations.values("pk")
    station_wide = user.is_superuser or station_manager or not (
        fixed_show or (grant and grant.selected_shows_only)
    )
    flag_scope = review_flags(selected, station_scope if station_wide and not show else [])
    flags = flag_scope.filter(state="pending").select_related("chart_show").order_by("received_at", "pk")
    pending_songs = None
    if permitted(user, "view_review"):
        pending_songs = review_songs(station_scope, include_legacy=station_manager)
        if not station_wide:
            votes = RawVote.objects.filter(chart_show__in=selected, station=OuterRef("station"),
                                           match_key=OuterRef("match_key"))
            mappings = MatchKeyMapping.objects.filter(station=OuterRef("station"),
                                                       cleaned_song_id=OuterRef("pk")).filter(Exists(votes))
            pending_songs = pending_songs.filter(Exists(mappings))
        if not station_manager:
            pending_songs = pending_songs.annotate(
                votes=Sum("match_keys__vote_count", filter=Q(match_keys__station=F("station")))
            ).order_by("-votes", "canonical_name", "pk")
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
        "station_manager": station_manager,
        "archived": archived,
        "report_station_logo": (station.logo_url or fallback) if station else "",
        "report_station_logo_fallback": fallback,
        "workspace_nav": nav,
        "flag_scope": flag_scope,
        "flags_query": flags,
        "pending_songs_query": pending_songs,
        "queue_count": (
            (flags.count() if station_manager else 0) + (pending_songs.count() if pending_songs is not None else 0)
            if permitted(user, "view_review") else None
        ),
    }


def scoped_catalogue(stations):
    from apps.voting.shared_catalogue import directory_for, catalogue_stations
    from apps.licensing.models import CompanyStation

    selected = list(stations)
    if len(selected) == 1:
        return directory_for(catalogue_stations(selected[0]), preferred=selected[0])
    owners = CompanyStation.objects.filter(station_slug__in=selected).values("company_id")
    peers = CompanyStation.objects.filter(company_id__in=owners).values_list("station_slug", flat=True)
    return directory_for(set(selected).union(peers))
