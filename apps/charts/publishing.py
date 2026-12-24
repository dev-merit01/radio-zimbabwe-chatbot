"""Immutable chart publication, scoped by both station and programme."""
from datetime import date, timedelta

from django.db import transaction
from django.db.models import Min, Sum, Q
from django.utils import timezone

from apps.voting.shared_catalogue import catalogue_stations
from apps.charts.routing import legacy_show
from apps.charts.periods import campaign_local_dates
from apps.charts.multiplier import station_multiplier
from apps.charts.movement import (
    previous_published_chart, published_history_ids, movement_for_rank,
)
from apps.charts.show_rankings import ranked_songs, show_totals
from apps.charts.custom_countdown import countdown_for_show
from apps.voting.models import (
    CleanedSong, InboundEvent, ReviewAudit, VoteJob, SuspectedSpamVote,
    WeeklyChart, WeeklyChartEntry,
)
from apps.voting.pipeline import lock_station, rebuild_tallies


def publish_week(station, start, actor, size=20):
    if start.weekday() != 0 or start + timedelta(days=6) >= timezone.localdate():
        raise ValueError(
            "Choose the Monday of a completed week. Live voting remains open for the current week."
        )
    if size not in (20, 50, 100):
        raise ValueError("Chart size must be 20, 50 or 100.")
    return _publish(
        station, start, start + timedelta(days=6), actor, size,
        chart_show=legacy_show(station),
    )


def publish_edition(station, chart_date, actor, size=20, kind="weekly", chart_show=None):
    if type(size) is not int or not 1 <= size <= 100:
        raise ValueError("Choose an official chart size between 1 and 100.")
    if chart_date > timezone.localdate():
        raise ValueError("Cannot save a chart for a future date.")
    show = chart_show or legacy_show(station)
    if show.station != station or show.is_archived:
        raise ValueError("Invalid chart show for this station.")
    if show.kind != "legacy" and size != show.chart_size:
        raise ValueError(
            f"This programme is configured as Top {show.chart_size}. "
            "Choose that chart size or update the show before voting begins."
        )
    if kind == "weekly":
        if show.kind == "year_end":
            raise ValueError("End-of-year shows require an annual edition.")
        if chart_date.weekday() != (5 if show.kind == "legacy" else show.broadcast_weekday):
            raise ValueError("The publication date must match this show's broadcast day.")
        start = chart_date - timedelta(days=6)
    elif kind == "year_end":
        if show.kind not in {"year_end", "legacy"}:
            raise ValueError("Select the end-of-year chart show.")
        from apps.voting.video_countdown import STATION
        if station == STATION:
            if not actor or not actor.is_superuser or not show.campaign_end or timezone.now() < show.campaign_end:
                raise ValueError("A Super Admin can publish the video countdown after voting closes.")
            if chart_date != campaign_local_dates(show)[1]:
                raise ValueError("Publish the full countdown using the final campaign date.")
        if (station != STATION and chart_date.month != 12) or size != 50:
            raise ValueError(
                "The year-end chart must be a Top 50 with a December publication date."
            )
        campaign_start, campaign_end = campaign_local_dates(show)
        start = (campaign_start if show.kind == "year_end" and campaign_start
                 else date(chart_date.year, 1, 1))
        if show.kind == "year_end" and campaign_end and chart_date > campaign_end:
            raise ValueError("The publication date is outside this campaign's voting period.")
        if start > chart_date:
            raise ValueError("Year-end voting has not started.")
    else:
        raise ValueError("Unknown chart type.")
    return _publish(
        station, start, chart_date, actor, size, chart_date,
        kind == "year_end", chart_show=show,
    )


def _publish(station, start, end, actor, size, chart_date=None, year_end=False, chart_show=None,
             closed_at=None):
    show = chart_show or legacy_show(station)
    if show.station != station:
        raise ValueError("Chart show does not belong to this station.")
    year, week, _ = (chart_date or start).isocalendar()
    if year_end:
        year, week = end.year, 0
    with transaction.atomic():
        lock_station(station)
        # A closure may have loaded the show before its latest countdown settings were saved.
        show.refresh_from_db(fields=["custom_countdown"])
        existing_charts = WeeklyChart.objects.filter(
            station=station, chart_show=show, year=year, is_year_end=year_end,
        )
        if not year_end:
            existing_charts = existing_charts.filter(week_number=week)
        existing = existing_charts.first()
        if existing:
            if existing.is_finalized:
                if (
                    existing.week_start != start
                    or existing.week_end != end
                    or existing.chart_size != size
                ):
                    raise ValueError(
                        "An archive already exists for this show and period with different settings. Saved charts cannot be overwritten."
                    )
                return existing, False
            raise ValueError(
                "An unfinished archive exists for this show and period. Review it first."
            )
        unfinished = ["queued", "running", "failed"]
        event_scope = Q(chart_show=show)
        job_scope = Q(vote__chart_show=show)
        if show.kind == "legacy":
            # Historical or manually created events may predate the show FK.
            event_scope |= Q(chart_show__isnull=True)
            job_scope |= Q(vote__chart_show__isnull=True)
        flag_scope = Q()
        if closed_at is not None:
            event_scope &= Q(received_at__lt=closed_at)
            flag_scope &= Q(received_at__lt=closed_at)
            job_scope &= (Q(vote__receipt__received_at__lt=closed_at) |
                          Q(vote__receipt__isnull=True, vote__created_at__lt=closed_at))
        if (
            InboundEvent.objects.filter(
                event_scope, station=station,
                received_at__date__range=(start, end),
                state__in=unfinished,
            ).exists()
            or VoteJob.objects.filter(
                job_scope, vote__station=station,
                vote__vote_date__range=(start, end),
                state__in=unfinished,
            ).exists()
        ):
            raise ValueError(
                "This chart show has unprocessed or flagged votes. "
                "Resolve its review queue before publishing."
            )
        # Flagged messages are held before ballot creation. For a scheduled or
        # manually triggered closure, archive only verified ballots and retain
        # the held messages unchanged for audit. Explicit publication retains
        # its stricter review requirement.
        pending_flags = SuspectedSpamVote.objects.filter(
            flag_scope, station=station, chart_show=show, state="pending",
            received_at__date__range=(start, end),
        ).count()
        if closed_at is None and pending_flags:
            raise ValueError(
                "This chart show has unprocessed or flagged votes. "
                "Resolve its review queue before publishing."
            )
        custom_countdown = None
        bonuses = {}
        total_bonus = 0
        multiplier = station_multiplier(station)
        if show.kind == "legacy":
            rebuild_tallies(station, date_range=(start, end))
            songs = (
                CleanedSong.objects.filter(
                    station__in=catalogue_stations(station), status="verified",
                    cleanedsongtally__station=station,
                    cleanedsongtally__date__range=(start, end),
                )
                .annotate(n=Sum("cleanedsongtally__count"))
                .filter(n__gt=0)
                .order_by("-n", "canonical_name", "id")
            )
            total_votes = songs.aggregate(total=Sum("n"))["total"] or 0
            unique_songs = songs.count()
            totals = [(song, song.n) for song in songs[:size]]
        else:
            counts, bonuses = show_totals(show, start, end, closed_at=closed_at)
            total_votes = sum(counts.values())
            unique_songs = len(counts)
            total_bonus = sum(bonuses.get(pk, 0) for pk in counts)
            totals = ranked_songs(show, start, end, size, counts=counts, bonuses=bonuses, multiplier=multiplier)
            custom_countdown = countdown_for_show(show, start, end, size, counts, bonuses=bonuses, station_weight=multiplier)
        if not totals and closed_at is None:
            raise ValueError("No verified votes exist for that chart show and period.")

        previous = previous_published_chart(
            show, start, end, annual=year_end,
        )
        previous_entries = (
            {entry.cleaned_song_id: entry for entry in previous.entries.all()
             if entry.cleaned_song_id is not None}
            if previous else {}
        )
        historical_ids = published_history_ids(
            show, start, annual=year_end,
            song_ids=[song.pk for song, _ in totals],
        )
        chart = WeeklyChart.objects.create(
            station=station, chart_show=show,
            comparison_chart=previous,
            vote_multiplier=multiplier, bonus_points=total_bonus,
            custom_countdown=custom_countdown or {},
            week_start=start, week_end=end,
            chart_date=chart_date, is_year_end=year_end,
            year=year, week_number=week,
            chart_size=size, total_votes=total_votes,
            unique_songs=unique_songs, is_finalized=True,
            finalized_at=timezone.now(),
        )
        historical_peaks = dict(
            WeeklyChartEntry.objects.filter(
                chart__station=station, chart__chart_show=show,
                chart__is_finalized=True,
                chart__week_start__lt=start,
                chart__is_year_end=year_end,
            )
            .values("cleaned_song_id")
            .annotate(peak=Min("rank"))
            .values_list("cleaned_song_id", "peak")
        )
        entries = []
        for rank, (song, count) in enumerate(totals, 1):
            old = previous_entries.get(song.id)
            peak = historical_peaks.get(song.id)
            movement = movement_for_rank(
                rank, old.rank if old else None,
                has_comparison=bool(previous),
                charted_before=song.id in historical_ids,
            )
            entries.append(
                WeeklyChartEntry(
                    chart=chart, rank=rank, cleaned_song=song,
                    title=song.title, artist=song.artist,
                    canonical_name=song.canonical_name,
                    vote_count=count, bonus_points=bonuses.get(song.pk, 0),
                    previous_rank=old.rank if old else None,
                    movement_status=movement["movement_status"],
                    weeks_on_chart=old.weeks_on_chart + 1 if old else 1,
                    peak_rank=min(rank, peak or rank),
                    spotify_track_id=song.spotify_track_id or "",
                    image_url=song.image_url, album=song.album,
                )
            )
        WeeklyChartEntry.objects.bulk_create(entries)
        ReviewAudit.objects.create(
            station=station, actor=actor, action="publish",
            details={
                "automatic": closed_at is not None, "chart_id": chart.id, "chart_show_id": show.pk,
                "unresolved_flags_excluded": pending_flags,
                "week_start": str(start), "end": str(end),
                "size": size, "kind": "year_end" if year_end else "weekly",
                "comparison_chart_id": previous.pk if previous else None,
                "movement_counts": {
                    status: sum(entry.movement_status == status for entry in entries)
                    for status in ("up", "down", "same", "new", "re_entry", "no_previous")
                },
            },
        )
        return chart, True
