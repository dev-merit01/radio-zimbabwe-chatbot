from django.core.management.base import BaseCommand, CommandError

from apps.accounts.models import station_choices
from apps.voting.hybrid_backlog import clean_backlog
from apps.voting.hybrid_matching import enabled


class Command(BaseCommand):
    help = "Preview or replay unresolved receipts across registered stations using the live vote resolver."

    def add_arguments(self, parser):
        parser.add_argument("--station", help="Limit review to one station slug.")
        parser.add_argument("--apply", action="store_true")
        parser.add_argument("--force", action="store_true", help="Reconsider unchanged evidence using cached parses.")
        parser.add_argument("--batch-size", type=int, default=100)

    def handle(self, *args, **options):
        if options["apply"] and not enabled(options["station"]):
            raise CommandError("Enable HYBRID_VOTE_MATCHING, ADAPTIVE_VOTE_LEARNING and AI_ALL_VOTES to apply.")
        if not 1 <= options["batch_size"] <= 1000:
            raise CommandError("Batch size must be between 1 and 1000.")
        stations = [slug for slug, _ in station_choices()]
        if options["station"]:
            if options["station"] not in stations:
                raise CommandError("Unknown station.")
            stations = [options["station"]]
        errors = 0
        for station in stations:
            totals = clean_backlog(station, apply=options["apply"], force=options["force"], batch_size=options["batch_size"])
            self.stdout.write(f"{station} {dict(totals)}")
            errors += totals["errors"]
        if errors:
            raise CommandError("Some items failed. See receipt or proposal IDs in worker logs.")
