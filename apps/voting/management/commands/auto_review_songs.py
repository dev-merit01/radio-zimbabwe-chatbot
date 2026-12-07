import logging
import time
from collections import Counter

from django.conf import settings
from django.core.management.base import BaseCommand, CommandError
from django.db import close_old_connections
from django.db.models import Min, Max

from apps.accounts.models import station_choices
from apps.voting.automatic_review import REVIEW_INTERVAL, STATION, run_batch
from apps.voting.recording_reconciliation import reconcile_recordings
from apps.voting.hybrid_matching import enabled
from apps.voting.hybrid_backlog import clean_backlog
from apps.voting.models import CleanedSong, RawVote


class Command(BaseCommand):
    help = "Review song groups across registered stations, including newly arriving entries."

    def add_arguments(self, parser):
        parser.add_argument("--watch", action="store_true")

    def sweep(self, watch):
        stations = [slug for slug, _ in station_choices()]
        failed = set()
        # Complete confirmed recording corrections everywhere before invoking the parser.
        for station in stations:
            try:
                confirmed, others = reconcile_recordings(station)
                self.stdout.write(f"Recording consolidation station={station} confirmed={confirmed} other={others}")
            except Exception:
                failed.add(station)
                logging.getLogger(__name__).exception("Recording consolidation failed station=%s", station)
        for station in stations:
            if station not in failed and enabled(station):
                try:
                    result = clean_backlog(station, apply=True)
                    self.stdout.write(f"Hybrid review station={station} {dict(result)}")
                    if result["errors"]:
                        failed.add(station)
                except Exception:
                    failed.add(station)
                    logging.getLogger(__name__).exception("Hybrid review failed station=%s", station)
        if failed and not watch:
            raise CommandError(f"Review failed for {', '.join(sorted(failed))}")

    def handle(self, *args, **options):
        next_consolidation = 0
        while True:
            try:
                if settings.ADAPTIVE_VOTE_LEARNING and settings.AI_ALL_VOTES:
                    if time.monotonic() >= next_consolidation:
                        next_consolidation = time.monotonic() + REVIEW_INTERVAL.total_seconds()
                        self.sweep(options["watch"])
                    totals = Counter()
                    while not enabled(STATION):
                        n, outcomes = run_batch()
                        totals.update(outcomes)
                        if not n:
                            break
                        self.stdout.write(f"Song review batch station={STATION} examined={n} outcomes={dict(outcomes)}")
                    if totals or not options["watch"]:
                        songs = CleanedSong.objects.filter(station=STATION)
                        schedule = songs.filter(status="pending").aggregate(
                            first=Min("auto_review_after"), last=Max("auto_review_after"),
                        )
                        ballots = RawVote.objects.filter(station=STATION, ai_status="review").count()
                        self.stdout.write(f"Song review complete station={STATION} outcomes={dict(totals)} "
                                          f"pending={songs.filter(status='pending').count()} "
                                          f"unidentified={songs.filter(status='unidentified').count()} "
                                          f"review_ballots={ballots} next_checks={schedule['first']} to {schedule['last']}")
            except Exception:
                if not options["watch"]:
                    raise
                logging.getLogger(__name__).exception("Automatic song review will retry")
            if not options["watch"]:
                return
            close_old_connections()
            time.sleep(30)
