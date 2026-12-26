"""Import the approved December Power FM carry as edition points, once."""
import hashlib
import json
import os
from datetime import date

from django.core.management.base import BaseCommand, CommandError
from django.db import transaction
from django.utils import timezone

from apps.charts.periods import campaign_local_dates
from apps.charts.show_rankings import show_totals
from apps.voting.models import ChartShow, EditionScoreAdjustment, ReviewAudit, WeeklyChart
from apps.voting.pipeline import lock_station
from apps.voting.presentation import music_name
from apps.voting.shared_catalogue import verified_songs


class Command(BaseCommand):
    help = "Apply the reviewed PFM50 2026 carry without modifying ballots or weekly editions."

    @transaction.atomic
    def handle(self, **options):
        rows = json.loads(os.environ["AIRVOTE_PFM50_CARRY_2026"])
        if len(rows) != 66 or any(
            len(row) != 3 or type(row[2]) is not int or row[2] <= 0 for row in rows
        ) or sum(row[2] for row in rows) != 21960:
            raise CommandError("Unexpected Power FM import size or total.")
        digest = hashlib.sha256(json.dumps(rows, ensure_ascii=False).encode()).hexdigest()
        station = "power_fm"
        lock_station(station)
        audit = ReviewAudit.objects.filter(station=station, action="pfm50_carry_2026").first()
        if audit:
            if audit.details.get("digest") != digest:
                raise CommandError("A different PFM50 2026 batch already exists.")
            self.stdout.write("PFM50 carry already recorded.")
            return
        show = ChartShow.objects.select_for_update().get(station=station, code="PFM50", kind="year_end")
        start, end = campaign_local_dates(show)
        day = date(2026, 12, 26)
        if not start or not end or not start <= day <= end or not show.accepts_at(timezone.now()):
            raise CommandError("PFM50 is outside the approved campaign.")
        if WeeklyChart.objects.filter(chart_show=show, year=2026, is_year_end=True, is_finalized=True).exists():
            raise CommandError("The annual edition has already been published.")
        def key(artist, title):
            return music_name(artist).casefold(), music_name(title).casefold()

        catalogue = {}
        for song in verified_songs(station).only("id", "artist", "title").order_by("pk"):
            catalogue.setdefault(key(song.artist, song.title), []).append(song.pk)
        counts, before = show_totals(show, start, day)
        seen = set()
        allocation = []
        for title, artist, points in rows:
            candidates = catalogue.get(key(artist, title), [])
            if len(candidates) != 1:
                raise CommandError(f"Expected one verified recording for {artist} / {title}, found {len(candidates)}.")
            song_id = candidates[0]
            if song_id in seen:
                raise CommandError(f"Repeated recording: {title}")
            seen.add(song_id)
            item, created = EditionScoreAdjustment.objects.select_for_update().get_or_create(
                chart_show=show, period_start=start, cleaned_song_id=song_id,
                defaults={"applied_on": day, "baseline_votes": counts.get(song_id, 0), "bonus_points": points},
            )
            if not created:
                if item.applied_on > day:
                    raise CommandError(f"Later adjustment exists for {title}.")
                item.bonus_points += points
                item.save(update_fields=["bonus_points"])
            allocation.append([song_id, points])
        after_counts, after = show_totals(show, start, day)
        if sum(after_counts.values()) != sum(counts.values()) or sum(after.values()) - sum(before.values()) != 21960:
            raise CommandError("Carry reconciliation failed.")
        if any(song_id not in after_counts or after.get(song_id, 0) < points for song_id, points in allocation):
            raise CommandError("A recording did not reconcile to the annual chart.")
        ReviewAudit.objects.create(station=station, action="pfm50_carry_2026",
            details={"digest": digest, "show": show.pk, "points_by_song": allocation, "points": 21960})
        self.stdout.write("Verified PFM50 carry: 66 recordings, 21960 points.")
