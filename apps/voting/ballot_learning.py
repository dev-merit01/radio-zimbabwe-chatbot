"""Reuse explicit editorial decisions without reassigning any other listener's vote."""

from django.conf import settings
from django.db.models import Min, Q
from django.utils import timezone
from jellyfish import damerau_levenshtein_distance

from .adaptive_learning import allowed_in_edition, hold_for_review, vote_is_archived
from .catalogue_matching import normalise, variants
from .freeform_matching import freeform_target
from .models import BallotDecision, PendingNewSong, RawVote, ReviewAudit, SongAlias
from .services import parse_vote_input
from .shared_catalogue import catalogue_stations
from .vote_review import set_ballot_outcome


def identity(text):
    if not text or any(mark in text for mark in ("#", ";", "\n", "\r")):
        return None
    artist, title = parse_vote_input(text) or ("", text)
    artist, title = normalise(artist), normalise(title)
    if title and len(artist) <= 240 and len(title) <= 512:
        return artist, title
    return None


def show_id(vote):
    if vote.chart_show_id:
        return vote.chart_show_id
    from apps.charts.routing import legacy_show
    return legacy_show(vote.station).pk


def remember_decision(vote, target, *, source_song=None):
    parts = identity(vote.raw_input)
    if parts:
        BallotDecision.objects.update_or_create(chart_show_id=show_id(vote), artist=parts[0],
                                               title=parts[1], defaults={"target": target, "source_song": source_song})


def spelling_variant(left, right):
    words, others = left.split(), right.split()
    if len(words) != len(others) or variants(left) != variants(right):
        return False
    differences = [(a, b) for a, b in zip(words, others) if a != b]
    if len(differences) != 1:
        return False
    a, b = differences[0]
    return (min(len(a), len(b)) >= 5 and a.isalpha() and b.isalpha()
            and damerau_levenshtein_distance(a, b) == 1)


def decision_for(vote):
    parts = identity(vote.raw_input)
    if not parts:
        return None, ""
    artist, title = parts
    rules = BallotDecision.objects.filter(chart_show_id=show_id(vote)).select_related("target")
    exact = rules.filter(artist=artist, title=title).first()
    if exact:
        # The existing catalogue-review path validates group approvals against
        # approved aliases, catalogue history and other stations' recordings.
        if (exact.source_song_id and exact.target_id and settings.ADAPTIVE_VOTE_LEARNING
                and settings.AI_ALL_VOTES and SongAlias.objects.filter(
                    song_id=exact.target_id, kind="full", normalised=normalise(vote.raw_input),
                    is_approved=True, reviewed_identity__isnull=False,
                ).exists()):
            return None, ""
        return exact, "exact"
    if artist:
        candidates = rules.filter(Q(artist=artist) | Q(title=title)).exclude(artist="")
    elif len(title) >= 5:
        candidates = rules.filter(Q(title__startswith=title[:2]) | Q(title__endswith=title[-2:]), artist="")
    else:
        return None, ""
    matches = {}
    for rule in candidates.iterator():
        if ((artist == rule.artist and spelling_variant(title, rule.title)) or
                (title == rule.title and spelling_variant(artist, rule.artist))):
            matches[rule.target_id] = rule
            if len(matches) > 1:
                return None, "conflicting_review_decisions"
    if not matches:
        return None, ""
    rule = next(iter(matches.values()))
    literal, conflict = freeform_target(vote, catalogue_stations(vote.station))
    if (literal and literal.pk != rule.target_id) or (not literal and conflict):
        return None, "conflicting_catalogue_reading"
    return rule, "spelling"


def apply_decision_locked(vote):
    """Caller holds the station lock. Return None only if ordinary matching should run."""
    from .song_blocks import reject_blocked_target
    rule, reason = decision_for(vote)
    if not reason:
        return None
    if vote_is_archived(vote):
        return "archived"
    if rule and rule.target_id:
        if rule.target.status != "verified" or rule.target.station not in catalogue_stations(vote.station):
            rule, reason = None, "stale_review_target"
        elif reject_blocked_target(vote, rule.target):
            return "rejected"
        elif not allowed_in_edition(vote, rule.target):
            rule, reason = None, "edition_ineligible_or_archived"
    if rule and set_ballot_outcome(vote, rule.target, automatic=True):
        from .pipeline import record_matching_diagnostic
        record_matching_diagnostic(vote, [], {}, method="ballot_decision", decision=vote.ai_status,
                                   reason=reason, matched_song=rule.target)
        ReviewAudit.objects.create(station=vote.station, action="auto_ballot_decision", details={
            "vote_id": vote.pk, "rule_id": rule.pk, "target_song_id": rule.target_id,
            "status": vote.ai_status, "match": reason,
        })
        return vote.ai_status
    if vote.ai_status == "legacy":
        vote.ai_status = "awaiting"
    hold_for_review(vote, "historical_tally_conflict" if rule else reason, "ballot_decision")
    return "review"


def update_group_decisions(votes, song, action, merge_target, recording_ids, stations, *, human):
    scoped = BallotDecision.objects.filter(chart_show__station__in=stations)
    if action == "merge":
        scoped.filter(target_id__in=recording_ids).update(target=merge_target, updated_at=timezone.now())
    if not human:
        return
    group_rules = scoped.filter(source_song_id__in=recording_ids)
    if action in {"pending", "edit"}:
        group_rules.delete()
        return
    destination = song if action == "verified" else merge_target
    group_rules.update(target=destination, updated_at=timezone.now())
    samples = votes.order_by().values("chart_show_id", "raw_input").annotate(example=Min("pk"))
    for sample in RawVote.objects.filter(pk__in=samples.values("example")).iterator():
        remember_decision(sample, destination, source_song=song)
    if action == "rejected":
        for ballot in votes.select_related("chart_show").iterator():
            if not vote_is_archived(ballot):
                ballot.ai_status = "rejected"
                ballot.save(update_fields=["ai_status"])
                PendingNewSong.objects.filter(vote=ballot).delete()
