"""Keyset replay of unresolved receipts. A sweep has a fixed upper bound."""
import logging
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

from django.db import connection, connections
from django.db.models import Count, Q
from django.utils import timezone

from .automatic_review import metadata_only, review_metadata
from .hybrid_matching import directory, prepare_vote, resolve_vote, revision
from .vote_extraction import raw_key
from .models import CleanedSong, PendingNewSong, RawVote, SongProposal
from .song_consensus import promote

logger = logging.getLogger(__name__)


def prepare_page(page, songs):
    # Run provider I/O concurrently. Decisions and tally writes still commit in receipt order.
    unique = {(vote.chart_show_id, raw_key(vote.raw_input)): vote for vote in page}
    if len(unique) == 1 or connection.vendor != "postgresql" or connection.in_atomic_block:
        return {key: prepare_vote(vote, songs) for key, vote in unique.items()}

    def prepare_chunk(items):
        try:
            return [(key, prepare_vote(vote, songs)) for key, vote in items]
        finally:
            connections.close_all()

    workers = min(4, len(unique))
    items = list(unique.items())
    with ThreadPoolExecutor(max_workers=workers) as executor:
        parts = executor.map(prepare_chunk, (items[i::workers] for i in range(workers)))
        return {key: value for part in parts for key, value in part}


def clean_backlog(station, *, apply=False, force=False, batch_size=100):
    review = RawVote.objects.filter(station=station, ai_status="review")
    results = Counter(receipts_before=review.count(),
                      groups_before=review.order_by().values("match_key").distinct().count())
    stamp = revision(station, directory(station))
    due = review
    if not force:
        due = due.filter(Q(hybrid_review__isnull=True) | ~Q(hybrid_review__catalogue_revision=stamp)
                         | Q(hybrid_review__retry_after__lte=timezone.now()))
    results["due"] = due.count()
    metadata = metadata_only(station)
    results["metadata_only_before"] = metadata.count()
    if not apply:
        return results
    PendingNewSong.objects.filter(vote__station=station).exclude(vote__ai_status="review").delete()
    ceiling = due.order_by("-pk").values_list("pk", flat=True).first() or 0
    cursor = 0
    while cursor < ceiling:
        page = list(due.filter(pk__gt=cursor, pk__lte=ceiling).order_by("pk")[:batch_size])
        if not page:
            break
        try:
            prepared = prepare_page(page, directory(station))
        except Exception:
            # Isolate a database or provider-adapter failure to the individual receipt below.
            logger.exception("Hybrid page preparation deferred at receipt %s", page[0].pk)
            prepared = {}
        for vote in page:
            try:
                outcome = resolve_vote(vote, prepared=prepared.get((vote.chart_show_id, raw_key(vote.raw_input))), outcomes=results)
                results[outcome] += 1
            except Exception:
                results["errors"] += 1
                logger.exception("Hybrid review deferred for receipt %s", vote.pk)
        cursor = page[-1].pk
        logger.info("Hybrid ballot review station=%s through=%d ceiling=%d outcomes=%s", station, cursor, ceiling, dict(results))
    proposals = SongProposal.objects.filter(station=station, recording__isnull=True, evidence__vote__ai_status="review")
    for pk in proposals.annotate(n=Count("evidence__vote__user_id", distinct=True)).filter(n__gte=3).values_list("pk", flat=True):
        try:
            results.update(promote(pk))
        except Exception:
            results["errors"] += 1
            logger.exception("Hybrid review deferred for proposal %s", pk)
    for song in metadata.order_by("pk").iterator(chunk_size=batch_size):
        try:
            results["metadata_" + review_metadata(song, stamp, force)] += 1
        except Exception:
            results["errors"] += 1
            logger.exception("Hybrid review deferred for song %s", song.pk)
    results["metadata_only_after"] = metadata.count()
    results["pending_catalogue_after"] = CleanedSong.objects.filter(station=station, status="pending").count()
    for reason, count in review.order_by().values_list("hybrid_review__reason").annotate(total=Count("pk")):
        results["remaining_" + (reason or "unexamined")] = count
    results["receipts_after"] = review.count()
    results["groups_after"] = review.order_by().values("match_key").distinct().count()
    return results
