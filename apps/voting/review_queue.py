"""Queries shared by the staff and studio review queues."""
from django.db.models import F, Q
from .models import ChartShow, CleanedSong, StationRecordingRedirect, SuspectedSpamVote


def review_songs(stations):
    redirected = StationRecordingRedirect.objects.filter(station=F("source__station")).values("source_id")
    return CleanedSong.objects.filter(
        station__in=stations, status__in=CleanedSong.REVIEW_STATUSES,
    ).exclude(pk__in=redirected).order_by("created_at", "pk")


def review_flags(shows, unassigned_stations):
    scope = Q(chart_show__in=shows, station=F("chart_show__station"))
    return SuspectedSpamVote.objects.filter(scope | Q(chart_show__isnull=True, station__in=unassigned_stations))


def studio_flags(station, show):
    if show.kind != "legacy":
        return review_flags([show.pk], []).filter(state="pending")
    shows = ChartShow.objects.filter(station=station, is_archived=False).exclude(kind="legacy")
    return review_flags(shows, [station]).filter(state="pending")
