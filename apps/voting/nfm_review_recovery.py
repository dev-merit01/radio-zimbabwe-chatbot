"""Second-stage recovery of already-recorded National FM review ballots.

Unlike held routing recovery, these receipts already have a chart and listener.
Never create additional ballots, change another station, move a receipt to a
different chart, or rewrite a shared historical mapping.
"""
from collections import Counter
from datetime import timedelta

from django.db import transaction
from django.db.models import Q
from django.utils import timezone

from .adaptive_learning import allowed_in_edition, vote_is_archived
from .ballot_learning import decision_for
from .channels import phone_fingerprint
from .hybrid_matching import directory, direct, grounded_entities
from .models import (BlockedVotingPhone, CleanedSong, LearnedAlias, MatchKeyMapping, PendingNewSong,
                     RawSongTally, RawVote, ReviewAudit, SongAlias, StationRecordingRedirect)
from .nfm_recovery import STATION, index_for
from .nfm_recovery_match import NEGATION
from .pipeline import lock_station
from .shared_catalogue import catalogue_stations, lock_catalogue
from .station_vote_policy import voting_rules_for_station
from .vote_review import set_ballot_outcome

PROTECTED = "nfm_review_protected"


def daily_exclusion(vote, target, canonical_ids, policy):
    listener = Q(user_id=vote.user_id)
    fingerprint = vote.voter_fingerprint
    if vote.user.channel in ("sms", "whatsapp"):
        fingerprint = fingerprint or phone_fingerprint(vote.user.user_ref)
        listener |= Q(user__channel__in=("sms", "whatsapp"), user__user_ref=vote.user.user_ref)
    if fingerprint:
        listener |= Q(voter_fingerprint=fingerprint)
        if BlockedVotingPhone.objects.filter(pk=fingerprint).exists():
            return "blocked_listener"
    counted = RawVote.objects.filter(listener, station=STATION, vote_date=vote.vote_date,
                                    ai_status__in=("approved", "legacy")).exclude(pk=vote.pk)
    show_counted = counted.filter(chart_show_id=vote.chart_show_id)
    relevant = counted if policy["repeat_scope"] == "station" else show_counted
    mappings = dict(MatchKeyMapping.objects.filter(
        station=STATION, match_key__in=relevant.values("match_key")
    ).values_list("match_key", "cleaned_song_id"))
    target_id = canonical_ids.get(target.pk, target.pk)
    if any(canonical_ids.get(pk, pk) == target_id for pk in mappings.values()):
        return "repeat_song"
    limit = min(5, vote.chart_show.daily_limit)
    if show_counted.count() >= limit:
        return "daily_limit"
    station_limit = policy["station_daily_limit"]
    if station_limit is not None and counted.count() >= station_limit:
        return "station_daily_limit"
    return ""


def audit(vote, previous_key, reason, target=None, score=None):
    ReviewAudit.objects.create(station=STATION, action="nfm_review_recovery", details={
        "vote_id": vote.pk, "chart_show_id": vote.chart_show_id, "vote_date": vote.vote_date.isoformat(),
        "previous_key": previous_key, "target_song_id": target.pk if target else None,
        "score": score, "reason": reason, "status": vote.ai_status,
    })


def defer(vote, reason):
    # Do not touch a finalized or legacy ballot, even to reject it.
    PendingNewSong.objects.filter(vote=vote).update(reason=PROTECTED)
    audit(vote, vote.match_key, reason)
    return "protected"


def review_one(vote, index, ids, songs, policy):
    if not vote.chart_show_id or vote.chart_show.kind == "legacy" or vote_is_archived(vote):
        return defer(vote, "archived_or_legacy")
    if vote.chart_show.kind not in ("weekly", "year_end"):
        return defer(vote, "unsupported_chart")
    # Explicit editorial decisions and approved aliases always outrank fuzzy text.
    rule, decision = decision_for(vote)
    target, score, reason = None, None, ""
    if decision:
        if rule is None:
            reason = decision
        elif not rule.target_id:
            reason = "editorial_rejection"
        else:
            target, reason = rule.target, "editorial_decision"
    elif NEGATION.search(vote.raw_input):
        reason = "negated_or_cancelled_vote"
    else:
        target, reason = direct(vote, songs)
        if not reason:
            matches, _ = index.extract(vote.raw_input)
            if not matches and not NEGATION.search(vote.raw_input):
                # The normal verifier may have extracted a credible pair from
                # conversational wording. Use it only when both fields remain
                # independently supported by the original immutable text.
                evidence = vote.hybrid_review
                artist, title = grounded_entities(vote.raw_input, evidence.artist_name, evidence.song_title)
                if artist and title:
                    match = index.match(f"{artist} {title}")
                    if match:
                        matches = [match]
            if len(matches) == 1:
                song_id, score, reason = matches[0]
                target = CleanedSong.objects.filter(pk=song_id, status="verified").first()
            else:
                reason = "multiple_possible_songs" if matches else "unmatched_or_ambiguous"
    if target is not None:
        if target.status != "verified" or target.station not in catalogue_stations(STATION):
            target, reason = None, "unavailable_recording"
        elif not allowed_in_edition(vote, target):
            target, reason = None, "edition_ineligible_or_blocked"
        else:
            exclusion = daily_exclusion(vote, target, ids, policy)
            if exclusion:
                target, reason = None, exclusion
    old_key = vote.match_key
    if not set_ballot_outcome(vote, target, automatic=True):
        return defer(vote, "historical_mapping_conflict")
    audit(vote, old_key, reason, target, score)
    return vote.ai_status


def close_finished_song_groups(limit=150, cutoff=None):
    """Retire only local unresolved metadata after its ballot decisions finish."""
    pending = CleanedSong.objects.filter(station=STATION, status__in=CleanedSong.REVIEW_STATUSES,
                                        created_at__lte=cutoff or timezone.now())
    # Find groups with no active ballot mapped to them. Do not repeatedly scan
    # protected metadata on every worker tick.
    live = RawVote.objects.filter(station=STATION, ai_status__in=("review", "awaiting", "approved", "legacy", "video_review"))
    live_ids = MatchKeyMapping.objects.filter(station=STATION, match_key__in=live.values("match_key")).values("cleaned_song_id")
    candidates = pending.exclude(pk__in=live_ids).exclude(auto_review_reason=PROTECTED).order_by("pk")[:limit]
    results = Counter()
    for song in candidates:
        mappings = MatchKeyMapping.objects.filter(cleaned_song=song)
        local_keys = mappings.filter(station=STATION).values("match_key")
        protected = (song.candidate_editions.exists() or mappings.exclude(station=STATION).exists()
                     or LearnedAlias.objects.filter(recording=song).exists()
                     or StationRecordingRedirect.objects.filter(Q(source=song) | Q(target=song)).exists()
                     or SongAlias.objects.filter(song=song, is_approved=True).exists()
                     or ReviewAudit.objects.filter(station=STATION, actor__isnull=False, details__before__id=song.pk).exists()
                     or RawSongTally.objects.filter(station=STATION, match_key__in=local_keys, count__gt=0).exists())
        if protected:
            song.auto_review_reason = PROTECTED
            song.save(update_fields=["auto_review_reason"])
            results["protected_groups"] += 1
            continue
        song.status = "rejected"
        song.auto_review_reason = "nfm_review_resolved"
        song.auto_review_after = None
        song.save(update_fields=["status", "auto_review_reason", "auto_review_after"])
        ReviewAudit.objects.create(station=STATION, action="nfm_review_group_closed", details={
            "song_id": song.pk, "reason": "no_unresolved_or_counted_ballots", "original_metadata_retained": True,
        })
        results["closed_groups"] += 1
    return results


@transaction.atomic
def review_batch(batch_size=100, grace_minutes=10):
    lock_catalogue(STATION)
    lock_station(STATION)
    now = timezone.now()
    # Give the regular hybrid verifier first opportunity; only re-evaluate
    # completed, non-retry review outcomes. Avoid interfering with an outage.
    queue = RawVote.objects.filter(station=STATION, ai_status="review",
        created_at__lte=now - timedelta(minutes=grace_minutes),
        hybrid_review__isnull=False, hybrid_review__retry_after__isnull=True,
    ).exclude(hybrid_review__reason__in=(PROTECTED, "provider_retry", "catalogue_changed"))
    votes = list(queue.select_related("chart_show", "user", "hybrid_review").order_by("vote_date", "pk")[:batch_size])
    results = Counter(assessed=len(votes))
    if votes:
        index, ids = index_for(None)
        songs = directory(STATION)
        policy = voting_rules_for_station(STATION)
        for vote in votes:
            results[review_one(vote, index, ids, songs, policy)] += 1
    results.update(close_finished_song_groups(cutoff=now - timedelta(minutes=grace_minutes)))
    results["pending_groups"] = CleanedSong.objects.filter(station=STATION, status__in=CleanedSong.REVIEW_STATUSES).count()
    results["pending_ballots"] = RawVote.objects.filter(station=STATION, ai_status="review").count()
    return dict(results)
