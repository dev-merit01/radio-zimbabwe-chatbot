"""Resolve a snapshot of Power FM's station-wide song review queue."""
from collections import Counter

from django.db import transaction
from django.db.models import Max

from .adaptive_learning import vote_is_archived
from .models import (LearnedAlias, MatchKeyMapping, RawSongTally, RawVote,
                     ReviewAudit, SongAlias, StationRecordingRedirect)
from .nfm_recovery import index_for
from .pipeline import lock_station
from .power40_recovery import STATION, review, target_show
from .review_queue import review_songs
from .shared_catalogue import lock_catalogue
from .station_vote_policy import voting_rules_for_station
from .vote_review import set_ballot_outcome


def resolve_group(song, index, policy, run, counts):
    mappings = MatchKeyMapping.objects.filter(cleaned_song=song)
    keys = list(mappings.filter(station=STATION).values_list("match_key", flat=True))
    votes = RawVote.objects.filter(station=STATION, match_key__in=keys)
    match = index.match(f"{song.artist} {song.title}")
    for vote in votes.filter(ai_status="review").select_related("user", "chart_show").order_by("vote_date", "pk"):
        if not vote.chart_show_id or vote.chart_show.kind == "legacy" or vote_is_archived(vote):
            continue
        outcome = review(vote, index, policy, run.actor, run, song_queue=True)
        if outcome in {"unresolved_or_ineligible", "repeat_or_limit", "blocked"}:
            if set_ballot_outcome(vote, None, automatic=True):
                ReviewAudit.objects.create(station=STATION, actor=run.actor, action="power_song_ballot_excluded",
                    details={"run_id": run.pk, "vote_id": vote.pk, "reason": outcome,
                             "chart_show_id": vote.chart_show_id})
        counts["ballots / " + outcome] += 1

    protected = (votes.filter(ai_status__in=["awaiting", "review", "video_review", "legacy", "approved"]).exists()
                 or mappings.exclude(station=STATION).exists() or song.candidate_editions.exists()
                 or RawSongTally.objects.filter(station=STATION, match_key__in=keys, count__gt=0).exists()
                 or LearnedAlias.objects.filter(recording=song).exists() or song.redirects_to.exists()
                 or SongAlias.objects.filter(song=song, is_approved=True).exists())
    outcome = "protected"
    if not protected:
        if match:
            StationRecordingRedirect.objects.create(station=STATION, source=song, target_id=match[0])
        outcome = "matched" if match else "unmatched"
        song.status = "rejected"
        song.auto_review_reason = "power_song_" + outcome
        song.auto_review_after = None
        song.save(update_fields=["status", "auto_review_reason", "auto_review_after"])
    counts["groups / " + outcome] += 1
    ReviewAudit.objects.create(station=STATION, actor=run.actor, action="power_song_group_review",
        details={"run_id": run.pk, "song_id": song.pk, "result": outcome,
                 "target_id": match[0] if match else None, "score": match[1] if match else None})


@transaction.atomic
def batch(actor, run_id=None):
    lock_catalogue(STATION)
    lock_station(STATION)
    pending = review_songs([STATION])
    if run_id is None:
        run = ReviewAudit.objects.create(actor=actor, station=STATION, action="power_song_review_run",
            details={"limit": pending.aggregate(n=Max("pk"))["n"] or 0, "cursor": 0, "counts": {}, "done": False})
    else:
        run = ReviewAudit.objects.select_for_update().get(actor=actor, station=STATION, action="power_song_review_run", pk=run_id)
        state = run.details
        if not state["done"]:
            rows = list(pending.filter(pk__gt=state["cursor"], pk__lte=state["limit"]).order_by("pk")[:15])
            if rows:
                index, _ = index_for(target_show())
                policy = voting_rules_for_station(STATION)
                counts = Counter(state["counts"])
                for song in rows:
                    resolve_group(song, index, policy, run, counts)
                state.update(cursor=rows[-1].pk, counts=dict(counts))
            state["done"] = len(rows) < 15
            run.save(update_fields=["details"])
    return {"run_id": run.pk, "intake_outcomes": {}, **run.details}
