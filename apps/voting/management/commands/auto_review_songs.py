import logging
import time
from collections import Counter

from django.conf import settings
from django.core.management.base import BaseCommand
from django.db import close_old_connections
from django.db.models import Count, Max

from apps.voting.ballot_review import review_ballots
from apps.voting.automatic_review import STATION, run_batch
from apps.voting.models import CleanedSong, RawVote


class Command(BaseCommand):
    help = "Review Radio Zimbabwe song groups automatically, including newly arriving entries."

    def add_arguments(self, parser):
        parser.add_argument("--watch", action="store_true")

        parser.add_argument("--preview-ballots", action="store_true", help="Inspect submitted ballots without writes.")

    def handle(self, *args, **options):
        if options["preview_ballots"]:
            totals, shows = review_ballots(preview=True)
            self.stdout.write(f"Ballot preview station={STATION} outcomes={dict(totals)} shows={shows}")
            return
        signature = None
        last_pass = 0
        while True:
            try:
                if settings.ADAPTIVE_VOTE_LEARNING and settings.AI_ALL_VOTES:
                    queue = RawVote.objects.filter(station=STATION, ai_status="review")
                    current = queue.aggregate(n=Count("pk"), latest=Max("pk"))
                    if current != signature or time.monotonic() - last_pass >= 6 * 3600:
                        ballot_totals, shows = review_ballots()
                        self.stdout.write(f"Ballot review station={STATION} outcomes={dict(ballot_totals)} shows={shows}")
                        signature = None if ballot_totals["errors"] else current
                        last_pass = time.monotonic()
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
