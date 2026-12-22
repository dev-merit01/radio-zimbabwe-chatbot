"""Recover clearly routed single-song ballots through AirVote's original intake."""
from django.db import transaction
from django.utils import timezone

from .adaptive_learning import allowed_in_edition
from .channels import sender_block_key, vote_source
from .held_song_match import CODE, SongIndex
from .ballot_learning import decision_for
from .models import (BlockedVotingPhone, ChartShow, InboundEvent, RawVote, ReviewAudit,
                     SuspectedSpamVote, UnassignedVote)
from .pipeline import lock_station
from .services import VotingService
from .spam_detection import suspected_spam_reason
from .shared_catalogue import verified_songs

STATION = "radio_zimbabwe"


def catalogue_index():
    return SongIndex(verified_songs(STATION).values_list("pk", "artist", "title"))


def assess(row, show, index):
    if (row.reason != "missing_or_unknown_code" or row.intended_show_id not in (None, show.pk)
            or row.submitted_code and row.submitted_code.upper() != show.code
            or not show.accepts_at(row.received_at)):
        return "outside_scope", None
    suggestion = index.suggest(row.text)
    if not suggestion:
        return "unmatched", None
    if suggestion["ready"]:
        return "strong_match", suggestion
    return "review", suggestion


@transaction.atomic
def recover(pk, show, index, actor=None, *, assessor=assess):
    lock_station(STATION)
    row = UnassignedVote.objects.select_for_update().filter(pk=pk, station=STATION, state="pending").first()
    if not row:
        return "already_handled"
    show.refresh_from_db()
    status, match = assessor(row, show, index)
    if status != "strong_match":
        return status
    identity = dict(provider=row.provider, station=STATION, message_id=row.message_id)
    if InboundEvent.objects.filter(**identity).exists():
        return "already_processed"
    key = sender_block_key(row.provider, row.sender)
    if ((key and BlockedVotingPhone.objects.filter(pk=key).exists())
            or SuspectedSpamVote.objects.filter(**identity).exists()):
        return "blocked_or_flagged"
    if suspected_spam_reason(STATION, row.provider, row.sender, match["vote_text"], row.received_at):
        return "blocked_or_flagged"
    # Recheck the selected catalogue entry under the same station lock as reviews.
    song = verified_songs(STATION).filter(pk=match["song_id"]).first()
    if song is None or f"{song.artist} - {song.title}" != match["vote_text"]:
        return "review"
    event = InboundEvent.objects.create(**identity, sender=row.sender, text=row.text,
        vote_text=match["vote_text"], chart_show=show, submitted_code=show.code,
        received_at=row.received_at, state="done")
    day = timezone.localdate(row.received_at)
    ballot = RawVote(station=STATION, chart_show=show, vote_date=day, receipt=event,
                     raw_input=CODE.sub("", row.text, count=1).strip())
    if not allowed_in_edition(ballot, song):
        event.delete()
        return "outside_edition"
    prior, reason = decision_for(ballot)
    if (prior and prior.target_id != song.pk) or reason.startswith("conflicting_"):
        event.delete()
        return "review"
    channel = vote_source(row.provider)
    service = VotingService(channel, row.sender, STATION,
                            voter_fingerprint=row.sender if channel == "web" else "")
    event.reply = service.handle_incoming_text(event.vote_text, day,
                                              chart_show=show, submitted_code=show.code, receipt=event)
    event.save(update_fields=["reply"])
    accepted = RawVote.objects.filter(receipt=event).exists()
    if not accepted:
        # Preserve a held message for review if the normal intake declines it.
        event.delete()
        return "excluded_by_intake"
    row.state = "assigned"
    row.resolved_show = show
    row.save(update_fields=["state", "resolved_show"])
    ReviewAudit.objects.create(station=STATION, actor=actor, action="held_vote_recovery", details={
        "unassigned_id": row.pk, "event_id": event.pk, "chart_show_id": show.pk,
        "song_id": song.pk, "basis": match["basis"], "score": match["score"],
        "submitted_to_verification": accepted, "outcome": event.reply[:200],
    })
    return "sent_to_verification"


def target_show():
    return ChartShow.objects.get(station=STATION, code="RZIM50", kind="year_end", is_archived=False)
