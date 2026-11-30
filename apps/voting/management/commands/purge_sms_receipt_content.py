"""Clear old SMS originals once their review work has concluded."""

from datetime import timedelta

from django.core.management.base import BaseCommand, CommandError
from django.db import transaction
from django.utils import timezone

from apps.voting.models import InboundEvent, SmsPairingCode, SuspectedSpamVote, UnassignedVote


class Command(BaseCommand):
    help = "Redact SMS receipt text and sender after the specified retention period."

    def add_arguments(self, parser):
        parser.add_argument("--days", type=int, default=30)
        parser.add_argument("--apply", action="store_true")

    def handle(self, *args, **options):
        if not 1 <= options["days"] <= 3650:
            raise CommandError("Retention must be between 1 and 3650 days.")
        cutoff = timezone.now() - timedelta(days=options["days"])
        scope = {"provider": "sms", "received_at__lt": cutoff}
        rows = [
            InboundEvent.objects.filter(**scope, state="done").exclude(text=""),
            UnassignedVote.objects.filter(**scope).exclude(state="pending").exclude(text=""),
            SuspectedSpamVote.objects.filter(**scope).exclude(state="pending").exclude(text=""),
        ]
        codes = SmsPairingCode.objects.filter(expires_at__lt=cutoff)
        if not options["apply"]:
            self.stdout.write(f"Dry run. Eligible receipts: {sum(qs.count() for qs in rows)}. Expired codes: {codes.count()}.")
            return
        with transaction.atomic():
            changed = sum(qs.update(text="", vote_text="", sender="") for qs in rows)
            _, deleted = codes.delete()
        self.stdout.write(f"Redacted {changed} receipt copies and removed {sum(deleted.values())} expired codes.")
