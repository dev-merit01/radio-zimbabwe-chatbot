"""Detect voting closures durably and publish each closed programme edition once."""
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from django.conf import settings
from django.db import transaction
from django.utils import timezone

from apps.charts.periods import campaign_local_dates
from apps.charts.publishing import _publish
from apps.voting.models import ChartShow, PendingChartArchive, WeeklyChart
from apps.voting.pipeline import lock_station


def next_weekly_close(show, instant):
    """Return the ordinary cutoff of the current weekly window."""
    tz = ZoneInfo(settings.TIME_ZONE)
    day = timezone.localdate(instant, tz)
    day += timedelta(days=(show.closes_weekday - day.weekday()) % 7)
    close = datetime.combine(day, show.closes_time, tz)
    if close <= instant:
        close += timedelta(weeks=1)
    return close


def queue_close(show, closed_at, *, scheduled_close=None):
    from apps.voting.video_countdown import STATION
    if show.station == STATION:
        return  # Super Admin publishes the final video countdown.
    # A midnight cutoff is exclusive, so the last voting day is the previous day.
    day = timezone.localdate((scheduled_close or closed_at) - timedelta(microseconds=1), ZoneInfo(settings.TIME_ZONE))
    annual = show.kind == "year_end"
    if annual:
        start, _ = campaign_local_dates(show)
        if not start or start > day:
            return
        end = day
    else:
        end = day + timedelta(days=(show.broadcast_weekday - day.weekday()) % 7)
        start = end - timedelta(days=6)
    PendingChartArchive.objects.get_or_create(
        show=show, chart_date=end,
        defaults={"closed_at": closed_at, "starts_on": start, "ends_on": end, "size": show.chart_size, "annual": annual},
    )


def record_elapsed_closes(show, now):
    """Caller holds the show lock. Save closures and the cursor in one transaction."""
    since = show.archive_checked_through
    if now <= since:
        return
    if show.is_enabled and not show.is_archived and show.kind != "legacy":
        if show.schedule_mode == "campaign" and show.campaign_end and since < show.campaign_end <= now:
            queue_close(show, show.campaign_end)
        elif show.schedule_mode == "weekly":
            tz = ZoneInfo(settings.TIME_ZONE)
            day = timezone.localdate(since, tz)
            day += timedelta(days=(show.closes_weekday - day.weekday()) % 7)
            close = datetime.combine(day, show.closes_time, tz)
            if close <= since:
                close += timedelta(weeks=1)
            while close <= now:
                if not show.early_closures.filter(scheduled_close=close).exists():
                    queue_close(show, close)
                close += timedelta(weeks=1)
    show.archive_checked_through = now
    show.save(update_fields=["archive_checked_through"])


def archive_closed_shows(now=None):
    now = now or timezone.now()
    ids = ChartShow.objects.filter(is_enabled=True, is_archived=False).exclude(
        kind="legacy"
    ).exclude(schedule_mode="manual").values_list("pk", flat=True)
    for pk in list(ids):
        with transaction.atomic():
            show = ChartShow.objects.select_for_update().get(pk=pk)
            record_elapsed_closes(show, now)

    waiting = PendingChartArchive.objects.select_related("show").order_by("chart_date", "pk")
    blocked = set()
    for job in list(waiting):
        if job.show_id in blocked:
            continue
        # Station lock first, matching the intake and manual publication paths.
        with transaction.atomic():
            lock_station(job.show.station)
            if not PendingChartArchive.objects.select_for_update().filter(pk=job.pk).exists():
                continue
            year, week, _ = job.chart_date.isocalendar()
            existing = WeeklyChart.objects.filter(
                station=job.show.station, chart_show=job.show, is_finalized=True,
                year=job.ends_on.year if job.annual else year,
                week_number=0 if job.annual else week, is_year_end=job.annual,
            ).exists()
            if not existing:
                try:
                    _publish(
                        job.show.station, job.starts_on, job.ends_on, None, job.size,
                        job.chart_date, job.annual, chart_show=job.show, closed_at=job.closed_at,
                    )
                except ValueError as exc:
                    blocked.add(job.show_id)
                    if job.last_error != str(exc):
                        job.last_error = str(exc)
                        job.save(update_fields=["last_error"])
                    continue
            job.delete()
