"""Autonomously evaluate National FM Top 50 held receipts while voting is open."""
import logging
import time

from django.core.management.base import BaseCommand
from django.db import close_old_connections

from apps.voting.nfm_recovery import autonomous_batch
from apps.voting.nfm_review_recovery import review_batch

logger = logging.getLogger(__name__)


class Command(BaseCommand):
    help = "Automatically recover, classify and audit NFM50 held messages without replies."

    def add_arguments(self, parser):
        parser.add_argument("--watch", action="store_true")

    def handle(self, *args, **options):
        while True:
            close_old_connections()
            try:
                result = autonomous_batch()
                if result["assessed"]:
                    self.stdout.write(
                        f"NFM50 auto recovery: {result['assessed']} receipts, "
                        f"{result['votes']} verified ballots; {result['counts']}"
                    )
            except Exception:
                if not options["watch"]:
                    raise
                logger.exception("NFM50 autonomous recovery will retry")
                result = {"assessed": 0}
            try:
                review = review_batch()
                if review["assessed"] or review.get("closed_groups") or review.get("protected_groups"):
                    self.stdout.write(f"NFM song review recovery: {review}")
            except Exception:
                if not options["watch"]:
                    raise
                logger.exception("NFM song review recovery will retry")
                review = {"assessed": 0}
            if not options["watch"]:
                return
            # Yield to live intake/matching between bounded transactions.
            time.sleep(2 if result["assessed"] or review["assessed"] or review.get("closed_groups") else 60)
