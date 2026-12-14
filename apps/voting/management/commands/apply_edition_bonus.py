"""Snapshot a one-time points adjustment without modifying listener ballots."""
from datetime import date

from django.core.management.base import BaseCommand, CommandError
from django.db import transaction
from django.utils import timezone

from apps.charts.multiplier import station_multiplier
from apps.charts.periods import campaign_local_dates
from apps.charts.show_rankings import counts_for_show, ranked_songs
from apps.voting.models import ChartShow, CleanedSong, EditionScoreAdjustment, ReviewAudit, WeeklyChart
from apps.voting.pipeline import lock_station


class Command(BaseCommand):
    help = "Apply a one-time points bonus on the current annual Top 50 at each named station."

    def add_arguments(self, parser):
        parser.add_argument("--station", action="append", required=True)
        parser.add_argument("--title", required=True)
        parser.add_argument("--artist", required=True)
        parser.add_argument("--factor", type=int, required=True)
        parser.add_argument("--date", type=date.fromisoformat, required=True)
        parser.add_argument("--apply", action="store_true")

    def handle(self, **options):
        day = timezone.localdate()
        if options["date"] != day or options["factor"] < 2:
            raise CommandError("Check the effective date and factor.")
        results = []
        with transaction.atomic():
            for station in sorted(set(options["station"])):
                lock_station(station)
                shows = ChartShow.objects.filter(station=station, kind="year_end", chart_size=50,
                                                 is_archived=False, is_enabled=True)
                shows = [show for show in shows if show.accepts_at(timezone.now())]
                if len(shows) != 1:
                    raise CommandError(f"{station}: expected one open annual Top 50, found {len(shows)}.")
                show = shows[0]
                start = campaign_local_dates(show)[0] or date(day.year, 1, 1)
                if WeeklyChart.objects.filter(chart_show=show, is_year_end=True,
                                              year=day.year, is_finalized=True).exists():
                    raise CommandError(f"{station}: edition already published.")
                counts = counts_for_show(show, start, day)
                candidates = CleanedSong.objects.filter(pk__in=counts, title__iexact=options["title"])
                songs = list(candidates.filter(artist__iexact=options["artist"]))
                if len(songs) != 1:
                    matches = list(candidates.values_list("artist", "title")[:12])
                    similar = list(CleanedSong.objects.filter(pk__in=counts, artist__icontains=options["artist"])
                                   .values_list("artist", "title")[:15])
                    raise CommandError(f"{station}: expected one exact counted recording. Title matches {matches}; artist matches {similar}.")
                song = songs[0]
                count = counts[song.pk]
                multiplier = station_multiplier(station)
                selector = dict(chart_show=show, period_start=start, cleaned_song=song)
                existing = EditionScoreAdjustment.objects.filter(**selector).first()
                if existing:
                    results.append(f"{station} / {show.name}: already applied; baseline_votes={existing.baseline_votes}; bonus={existing.bonus_points}")
                    continue
                bonus = count * multiplier * (options["factor"] - 1)
                if options["apply"]:
                    adjustment = EditionScoreAdjustment.objects.create(
                        **selector, baseline_votes=count, bonus_points=bonus, applied_on=day)
                    ReviewAudit.objects.create(station=station, action="edition_points_adjustment",
                        details={"adjustment": adjustment.pk, "show": show.pk, "song": song.pk,
                                 "baseline_votes": count, "station_multiplier": multiplier,
                                 "bonus_points": bonus, "period_start": start.isoformat()})
                ranking = ranked_songs(show, start, day, len(counts), counts=counts)
                rank = next(i for i, (record, _) in enumerate(ranking, 1) if record.pk == song.pk)
                results.append(f"{station} / {show.name}: votes={count}; bonus={bonus}; rank={rank}; "
                               f"points={count * multiplier + (bonus if options['apply'] else 0)}")
        for result in results:
            self.stdout.write(("Applied " if options["apply"] else "Preview ") + result)
