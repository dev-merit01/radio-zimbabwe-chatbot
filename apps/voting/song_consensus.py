"""Promote independently corroborated spellings. The model chooses text, never IDs."""
from collections import Counter
from datetime import timedelta

from django.db import transaction
from django.utils import timezone

from . import vote_extraction as llm
from .adaptive_learning import can_assign_key
from .hybrid_matching import catalogue_match, digest, directory, key, resolve_vote
from .models import CleanedSong, RawVote, ReviewAudit, SongProposal
from .pipeline import lock_station
from .shared_catalogue import lock_catalogue


def evidence(proposal):
    rows = list(proposal.evidence.filter(vote__ai_status="review", reason="unseen_pair").order_by("vote_id")
                .values_list("vote_id", "vote__user_id", "vote__voter_fingerprint", "artist_name", "song_title"))
    # A changed or missing fingerprint never gives a user a second identity.
    # Cross-channel user IDs connected by a common fingerprint also count only once.
    parents = {}

    def root(user):
        parents.setdefault(user, user)
        while parents[user] != user:
            parents[user] = parents[parents[user]]
            user = parents[user]
        return user

    fingerprints = {}
    for _, user, fingerprint, _, _ in rows:
        user_root = root(user)
        if fingerprint:
            parents[user_root] = root(fingerprints.setdefault(fingerprint, user))
    if len({root(user) for user in parents}) < 3:
        return None
    spellings = Counter((artist, title) for _, _, _, artist, title in rows)
    choices = sorted(spellings, key=lambda pair: (-spellings[pair], pair))[:32]
    return digest(rows), choices


def promote(proposal_id):
    proposal = SongProposal.objects.get(pk=proposal_id)
    with transaction.atomic():
        lock_catalogue(proposal.station)
        lock_station(proposal.station)
        proposal.refresh_from_db()
        now = timezone.now()
        if proposal.recording_id or (proposal.retry_after and proposal.retry_after > now):
            return
        state = evidence(proposal)
        if not state or proposal.adjudicated == state[0]:
            return
        # Lease survives a worker crash and avoids concurrent paid adjudications.
        proposal.retry_after = now + timedelta(minutes=10)
        proposal.save(update_fields=["retry_after"])
    try:
        selected = llm.choose_spelling(state[1])
    except llm.ExtractionUnavailable:
        return
    with transaction.atomic():
        lock_catalogue(proposal.station)
        lock_station(proposal.station)
        proposal.refresh_from_db()
        if proposal.recording_id:
            return
        proposal.retry_after = None
        if state != evidence(proposal):
            proposal.save(update_fields=["retry_after"])
            return
        proposal.adjudicated = state[0]
        if selected:
            artist, title = selected
            songs = directory(proposal.station)
            target, reason = catalogue_match(artist, title, songs)
            # Every spelling must still indicate this identity after any concurrent catalogue changes.
            readings = [catalogue_match(a, t, songs) for a, t in proposal.evidence.filter(
                vote__ai_status="review").values_list("artist_name", "song_title").distinct()]
            if any(other != target or r.startswith("ambiguous_") for other, r in readings):
                target = None
            elif reason == "unseen_pair":
                target = create_recording(proposal, artist, title)
            if target:
                proposal.recording = target
                ReviewAudit.objects.create(station=proposal.station, action="listener_consensus", details={
                    "proposal_id": proposal.pk, "song_id": target.pk,
                })
        proposal.save(update_fields=["adjudicated", "retry_after", "recording"])
    outcome = Counter()
    if proposal.recording_id:
        outcome["matched_proposals"] = 1
        # These are still ordinary review receipts, subject to edition and repeat rules.
        # A crash here is repaired by the next catalogue-change sweep.
        for ballot in RawVote.objects.filter(hybrid_review__proposal=proposal, ai_status="review").order_by("pk").iterator():
            decision = resolve_vote(ballot)
            outcome["consensus_" + decision] += 1
    return outcome


def create_recording(proposal, artist, title):
    station = proposal.station
    name = f"{artist} - {title}"
    local = CleanedSong.objects.filter(station=station)
    if any((key(a), key(t)) == (key(artist), key(title)) for a, t in
           local.filter(status="rejected").exclude(auto_review_reason="duplicate_pending").values_list("artist", "title")):
        return None
    matches = list(local.filter(canonical_name__iexact=name)[:2])
    if not matches:
        return CleanedSong.objects.create(station=station, artist=artist, title=title,
                                          canonical_name=name, status="verified")
    song = matches[0]
    consolidated = song.status == "rejected" and song.auto_review_reason == "duplicate_pending"
    if (len(matches) != 1 or (song.status != "pending" and not consolidated) or song.candidate_editions.exists()
            or ReviewAudit.objects.filter(station=station, actor__isnull=False, details__before__id=song.pk).exists()):
        return None
    for mapping in song.match_keys.all():
        witness = RawVote(station=station, match_key=mapping.match_key)
        if mapping.station != station or not can_assign_key(witness, mapping):
            return None
    song.artist, song.title, song.canonical_name, song.status = artist, title, name, "verified"
    song.auto_review_reason = ""
    song.save(update_fields=["artist", "title", "canonical_name", "status", "auto_review_reason", "updated_at"])
    return song
