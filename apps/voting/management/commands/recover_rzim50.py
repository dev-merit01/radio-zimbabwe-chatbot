"""Preview or recover the pending Radio Zimbabwe Top 50 routing backlog."""
import json
from collections import Counter

from django.core.management.base import BaseCommand
from django.db.models import Max

from apps.voting.held_recovery import STATION, assess, catalogue_index, recover, target_show
from apps.voting.models import UnassignedVote


class Command(BaseCommand):
    help = "Preview RZIM50 held messages. --apply sends only clear single-song matches to verification."

    def add_arguments(self, parser):
        parser.add_argument("--apply", action="store_true")
        parser.add_argument("--through-id", type=int, help="Upper receipt row ID from the preview")

    def handle(self, *args, **options):
        pending = UnassignedVote.objects.filter(station=STATION, state="pending")
        end = options["through_id"]
        if end is None:
            end = pending.aggregate(last=Max("pk"))["last"] or 0
        counts = Counter()
        show, index = target_show(), catalogue_index()
        for row in pending.filter(pk__lte=end).order_by("received_at", "pk").iterator(chunk_size=250):
            status, _ = assess(row, show, index)
            if options["apply"] and status == "strong_match":
                status = recover(row.pk, show, index)
            counts[status] += 1
        self.stdout.write(json.dumps({"through_id": end, "applied": options["apply"],
                                     "assessed": sum(counts.values()), "outcomes": counts}))
