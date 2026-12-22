"""Verified recordings shared by stations belonging to the same broadcaster."""
from django.db.models import Min, Q
from django.db.models.functions import Coalesce, Lower, Trim

from apps.licensing.models import BroadcastCompany, CompanyStation
from .models import CleanedSong, StationRecordingRedirect


def catalogue_stations(station):
    from .video_countdown import STATION
    if station == STATION:
        return {station}
    owners = CompanyStation.objects.filter(station_slug=station).values("company_id")
    peers = CompanyStation.objects.filter(company_id__in=owners).values_list("station_slug", flat=True)
    return {station, *peers} - {STATION}


def available_songs(station):
    """Include local review records, while sharing only verified music metadata."""
    return CleanedSong.objects.filter(
        Q(station=station) | Q(station__in=catalogue_stations(station), status="verified")
    ).exclude(pk__in=StationRecordingRedirect.objects.filter(station=station).values("source_id"))


def verified_songs(station):
    """Prefer the local ID of historical duplicates to preserve existing editions."""
    return directory_for(catalogue_stations(station), preferred=station)


def directory_for(stations, preferred=None):
    songs = CleanedSong.objects.filter(status="verified", station__in=stations)
    if preferred:
        songs = songs.exclude(pk__in=StationRecordingRedirect.objects.filter(station=preferred).values("source_id"))
    identity = Min("pk")
    if preferred:
        identity = Coalesce(Min("pk", filter=Q(station=preferred)), identity)
    ids = songs.order_by().values(
        artist_key=Lower(Trim("artist")), title_key=Lower(Trim("title"))
    ).annotate(representative=identity).values("representative")
    return CleanedSong.objects.filter(pk__in=ids)


def catalogue_year_options(songs):
    return songs.order_by("-catalogue_year").values_list("catalogue_year", flat=True).distinct()


def lock_catalogue(station):
    """Serialise simultaneous verified additions at different sister stations."""
    company = CompanyStation.objects.filter(station_slug=station).values("company_id")
    return BroadcastCompany.objects.select_for_update().filter(pk__in=company).first()
