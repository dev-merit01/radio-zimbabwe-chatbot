"""Station-only receipt-time restrictions on verified recordings."""
from django.db.models import Exists, OuterRef, Q
from django.db.models.functions import Coalesce

from .models import MatchKeyMapping, StationSongBlock

CENTRAL = "central_radio"


def blocks_at(station, moment):
    return StationSongBlock.objects.filter(station=station, starts_at__lte=moment).filter(
        Q(ends_at__isnull=True) | Q(ends_at__gt=moment)
    )


def with_block_status(votes, song):
    votes = votes.alias(block_moment=Coalesce("receipt__received_at", "created_at"))
    blocks = blocks_at(OuterRef("station"), OuterRef("block_moment")).filter(song_id=song)
    return votes.alias(station_blocked=Exists(blocks))


def blocked_at_intake(station, moment, match_key, artist, title):
    blocks = blocks_at(station, moment)
    if not blocks.exists():
        return False
    mapped = MatchKeyMapping.objects.filter(station=station, match_key=match_key,
                                            cleaned_song__status="verified").values_list("cleaned_song_id", flat=True).first()
    if mapped:
        return blocks.filter(song_id=mapped).exists()
    return blocks.filter(song__artist__iexact=artist, song__title__iexact=title).exists()


def blocked_target(vote, target):
    if vote.station != CENTRAL:
        return False
    moment = vote.receipt.received_at if vote.receipt_id else vote.created_at
    return blocks_at(vote.station, moment).filter(song=target).exists()


def reject_blocked_target(vote, target):
    if not blocked_target(vote, target):
        return False
    from .vote_review import set_ballot_outcome
    return set_ballot_outcome(vote, None, automatic=True)
