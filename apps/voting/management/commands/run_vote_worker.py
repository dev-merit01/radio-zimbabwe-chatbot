import logging
import os
import socket
import time

from django.core.management import call_command
from django.core.management.base import BaseCommand, CommandError
from django.db import connection
from django.utils import timezone

from apps.charts.auto_archive import archive_closed_shows
from apps.voting.adaptive_learning import revisit_review_queue
from apps.voting.models import InboundEvent, OutboundMessage, VoteJob, WorkerHeartbeat
from apps.voting.worker import recover_provider_jobs, run_one


class Command(BaseCommand):
    help = "Run the durable version 2 worker. Use one worker for SQLite development."

    def add_arguments(self, parser):
        parser.add_argument("--once", action="store_true")
        parser.add_argument(
            "--queue", choices=["all", "intake", "matching", "replies"], default="all"
        )
        parser.add_argument("--allow-sqlite", action="store_true")

    def handle(self, *args, **options):
        if connection.vendor != "postgresql" and not options["allow_sqlite"]:
            raise CommandError(
                "Production workers require PostgreSQL. Use --allow-sqlite for local single-worker development."
            )
        if options["queue"] in ("all", "intake"):
            call_command("audit_chart_routing", stdout=self.stdout)
        if options["queue"] in ("all", "matching"):
            call_command("retry_catalogue_votes", stdout=self.stdout)
        # Optional bounded startup backfill, only for matching workers.
        # An embedding outage must never interrupt intake or vote counting.
        from django.conf import settings
        if (
            options["queue"] in ("all", "matching")
            and settings.AI_VECTOR_ENABLED
            and settings.AI_VECTOR_AUTO_REFRESH
        ):
            from apps.accounts.models import station_choices
            for station, _label in station_choices(active_only=True):
                try:
                    call_command(
                        "refresh_song_embeddings", station=station, limit=1000,
                        batch_size=32, stdout=self.stdout,
                    )
                except Exception as exc:
                    self.stderr.write(
                        f"Embedding backfill skipped for {station}: {type(exc).__name__}"
                    )
        name = f"{socket.gethostname()}:{os.getpid()}"
        queues = {
            "intake": InboundEvent,
            "matching": VoteJob,
            "replies": OutboundMessage,
        }
        selected = (
            list(queues.values())
            if options["queue"] == "all"
            else [queues[options["queue"]]]
        )
        self.stdout.write("Version 2 worker running. Ctrl+C to stop.")
        next_archive_check = 0
        try:
            while True:
                WorkerHeartbeat.objects.update_or_create(
                    name=name,
                    defaults={"last_seen": timezone.now(), "queue": options["queue"]},
                )
                work = False
                for model in selected:
                    for _ in range(1):
                        if not run_one(model):
                            break
                        work = True
                if options["queue"] in ("all", "matching") and time.monotonic() >= next_archive_check:
                    try:
                        archive_closed_shows()
                    except Exception:
                        logging.getLogger(__name__).exception("Automatic chart archiving will retry")
                    try:
                        recover_provider_jobs()
                    except Exception:
                        logging.getLogger(__name__).exception("Vote verification recovery will retry")
                    try:
                        revisit_review_queue()
                    except Exception:
                        logging.getLogger(__name__).exception("Review queue learning will retry")
                    next_archive_check = time.monotonic() + 30
                if options["once"]:
                    return
                if not work:
                    time.sleep(1)
        except KeyboardInterrupt:
            self.stdout.write("Worker stopped.")
