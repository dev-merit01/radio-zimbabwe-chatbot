import logging
import time
from collections import Counter

from django.conf import settings
from django.core.management.base import BaseCommand
from django.db import close_old_connections

from apps.voting.automatic_review import STATION, run_batch
from apps.voting.models import CleanedSong, RawVote


class Command(BaseCommand):
    help = "Review Radio Zimbabwe song groups automatically, including newly arriving entries."

    def add_arguments(self, parser):
        parser.add_argument("--watch", action="store_true")

    def handle(self, *args, **options):
        while True:
            try:
                if settings.ADAPTIVE_VOTE_LEARNING and settings.AI_ALL_VOTES:
                    totals = Counter()
                    while True:
                        n, outcomes = run_batch()
                        totals.update(outcomes)
                        if not n:
                            break
                        self.stdout.write(f"Song review batch station={STATION} examined={n} outcomes={dict(outcomes)}")
                    if totals or not options["watch"]:
                        songs = CleanedSong.objects.filter(station=STATION)
                        ballots = RawVote.objects.filter(station=STATION, ai_status="review").count()
                        self.stdout.write(f"Song review complete station={STATION} outcomes={dict(totals)} "
                                          f"pending={songs.filter(status='pending').count()} "
                                          f"unidentified={songs.filter(status='unidentified').count()} "
                                          f"review_ballots={ballots}")
            except Exception:
                if not options["watch"]:
                    raise
                logging.getLogger(__name__).exception("Automatic song review will retry")
            if not options["watch"]:
                return
            close_old_connections()
            time.sleep(30)
