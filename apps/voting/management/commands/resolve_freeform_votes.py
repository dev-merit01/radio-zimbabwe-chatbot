"""Replay review ballots through the same guarded transaction as live votes."""
from collections import Counter

from django.conf import settings
from django.core.management.base import BaseCommand
from django.db import transaction
from django.db.models import Count

from apps.voting.adaptive_learning import apply_learned_vote
from apps.voting.freeform_matching import freeform_target
from apps.voting.hybrid_matching import enabled
from apps.voting.models import CleanedSong, RawVote, ReviewAudit, SongAlias
from apps.voting.shared_catalogue import catalogue_stations


class Command(BaseCommand):
    help = "Preview review-queue decisions, or apply them without deleting submissions."

    def add_arguments(self, parser):
        parser.add_argument("--station")
        parser.add_argument("--apply", action="store_true")
        parser.add_argument("--once", action="store_true", help="Skip completed deployment batches.")

    def check_reviewed_spellings(self, station):
        # Evaluate only the text matcher, without supplying the reviewer's answer.
        stations = catalogue_stations(station)
        labels = SongAlias.objects.filter(
            station=station, source="reviewer", kind="full", is_approved=True,
            reviewed_identity__isnull=False, song__status="verified",
        ).select_related("song").order_by("-id")[:100]
        outcomes = Counter()
        for label in labels:
            if (label.reviewed_identity.get("artist"), label.reviewed_identity.get("title")) != (
                label.song.artist, label.song.title,
            ):
                continue
            selected, _ = freeform_target(RawVote(station=station, raw_input=label.value), stations)
            if selected is None:
                outcomes["deferred"] += 1
            elif (selected.artist.casefold(), selected.title.casefold()) == (
                label.song.artist.casefold(), label.song.title.casefold(),
            ):
                outcomes["agreed"] += 1
            else:
                outcomes["disagreed"] += 1
        self.stdout.write(f"Freeform reviewer comparison station={station} outcomes={dict(outcomes)}")

    def replay(self, queue, *, preview):
        outcomes = Counter()
        recordings = Counter()
        for vote in queue.order_by("pk").iterator(chunk_size=100):
            with transaction.atomic():
                apply_learned_vote(vote, "review")
                vote.refresh_from_db(fields=["ai_status"])
                outcomes[vote.ai_status] += 1
                if preview and vote.ai_status in {"approved", "duplicate"}:
                    diag = vote.matching_diagnostic
                    recordings[(diag.matched_song_id, vote.ai_status)] += 1
        return dict(outcomes), dict(recordings)

    def handle(self, *args, **options):
        if not (settings.ADAPTIVE_VOTE_LEARNING and settings.AI_ALL_VOTES):
            self.stdout.write("Freeform review replay disabled by station deployment settings.")
            return
        queues = RawVote.objects.filter(ai_status="review")
        if options["station"]:
            queues = queues.filter(station=options["station"])
        stations = list(queues.order_by().values_list("station", flat=True).distinct())
        for station in sorted(stations):
            if enabled(station):
                continue
            audits = ReviewAudit.objects.filter(station=station, action="freeform_replay_v1")
            if options["once"] and options["apply"] and audits.exists():
                continue
            queue = queues.filter(station=station)
            ceiling = queue.order_by("-pk").values_list("pk", flat=True).first()
            if ceiling is None:
                continue
            queue = queue.filter(pk__lte=ceiling)
            initial = queue.count()
            self.check_reviewed_spellings(station)
            daka = list(CleanedSong.objects.filter(
                station__in=catalogue_stations(station), status="verified", title__iexact="Daka",
            ).values_list("pk", "artist", "station"))
            with transaction.atomic():
                sample = queue.filter(raw_input__icontains="daka") if options["apply"] else queue
                outcomes, recordings = self.replay(sample, preview=True)
                transaction.set_rollback(True)
            self.stdout.write(f"Freeform preview station={station} ceiling={ceiling} pending={initial} "
                              f"daka_catalogue={daka} outcomes={outcomes} recording_counts={recordings}")
            if not options["apply"]:
                continue
            outcomes, _ = self.replay(queue, preview=False)
            remaining = queue.count()
            pending_songs = CleanedSong.objects.filter(station=station, status="pending").count()
            reasons = dict(queue.order_by().values_list("matching_diagnostic__decision_reason")
                           .annotate(n=Count("pk")))
            self.stdout.write(f"Freeform replay station={station} examined={sum(outcomes.values())} "
                              f"outcomes={outcomes} remaining_votes={remaining} "
                              f"pending_songs={pending_songs} reasons={reasons}")
            ReviewAudit.objects.create(
                station=station, action="freeform_replay_v1", details={
                    "ceiling": ceiling, "initial": initial, "outcomes": outcomes,
                    "remaining": remaining, "pending_songs": pending_songs,
                },
            )
        self.stdout.write("Freeform replay complete.")
