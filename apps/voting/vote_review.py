"""Individual ballot corrections. Shared spelling mappings belong to many ballots."""
import json

from django.core.exceptions import PermissionDenied
from django.db import transaction
from django.db.models import F, Sum
from django.http import JsonResponse
from django.views.decorators.http import require_POST

from apps.accounts.station_admin import denied, verify_station_access
from .adaptive_learning import allowed_in_edition, already_counted, vote_is_archived
from .models import CleanedSong, MatchKeyMapping, PendingNewSong, RawSongTally, RawVote, ReviewAudit
from .pipeline import lock_station, update_song_tally
from .shared_catalogue import lock_catalogue


def set_ballot_outcome(vote, target, *, automatic=False):
    """Change one locked receipt, preserving shared mappings and legacy date totals."""
    station = vote.station
    mappings = MatchKeyMapping.objects.filter(station=station)
    old = mappings.filter(match_key=vote.match_key).first()
    # Normalised listener keys contain '::'. Reserve a separate mapping per corrected ballot.
    key = f"reviewed-ballot/{vote.pk}"
    original_key = vote.match_key
    legacy = not vote.chart_show_id or vote.chart_show.kind == "legacy"
    raw = RawSongTally.objects.filter(station=station, date=vote.vote_date)
    if legacy and original_key != key:
        if not raw.filter(match_key=original_key, count__gte=1).update(count=F("count") - 1):
            return False
        raw.create(station=station, date=vote.vote_date, match_key=key,
                   display_name=vote.display_name, count=1)
        if old:
            old.vote_count = RawSongTally.objects.filter(station=station, match_key=original_key).aggregate(
                n=Sum("count"))["n"] or 0
            old.save(update_fields=["vote_count"])
    vote.match_key = key
    if target:
        vote.ai_status = "duplicate" if already_counted(vote, target) else "approved"
        mappings.update_or_create(station=station, match_key=key, defaults={
            "cleaned_song": target, "sample_display_name": vote.display_name,
            "vote_count": int(legacy), "is_auto_mapped": automatic,
        })
    else:
        vote.ai_status = "rejected"
        mappings.filter(match_key=key).delete()
    vote.save(update_fields=["ai_status", "match_key"])
    PendingNewSong.objects.filter(vote=vote).delete()
    if legacy:
        for pk in {old.cleaned_song_id if old else None, target.pk if target else None} - {None}:
            update_song_tally(station, pk, vote.vote_date)
    return True


@require_POST
@transaction.atomic
def review_vote(request, vote_id, merge=False):
    try:
        station = verify_station_access(request.user, request.headers.get("X-AirVote-Station"))
        data = json.loads(request.body)
        if not isinstance(data, dict):
            raise ValueError
        action = "merge" if merge else data.get("action")
        if action not in ("merge", "edit", "verify", "reject"):
            raise ValueError
    except PermissionDenied:
        return denied()
    except (ValueError, UnicodeDecodeError):
        return JsonResponse({"error": "Invalid vote action."}, status=400)

    lock_catalogue(station)
    lock_station(station)
    vote = RawVote.objects.select_for_update().filter(pk=vote_id, station=station).first()
    if vote is None:
        return denied()
    if vote_is_archived(vote):
        return denied("This chart has been archived.")
    mappings = MatchKeyMapping.objects.filter(station=station)
    old = mappings.filter(match_key=vote.match_key).first()
    target = None
    if action != "reject":
        target_id = data.get("target_song_id", old.cleaned_song_id if old and action == "verify" else None)
        if type(target_id) is not int:
            return JsonResponse({"error": "Choose a verified song from this station."}, status=400)
        target = CleanedSong.objects.filter(station=station, pk=target_id).first()
        if target is None:
            return denied()
        if target.status != "verified" or (station != "video_top_50" and not allowed_in_edition(vote, target)):
            return JsonResponse({"error": "The song is unavailable for this edition."}, status=409)

    original_key = vote.match_key
    if station == "video_top_50":
        from .models import VideoDelivery, VideoNominee
        delivery = VideoDelivery.objects.filter(vote=vote).first()
        if delivery is None:
            return JsonResponse({"error": "No TV ballot receipt exists."}, status=409)
        nominee = VideoNominee.objects.filter(song=target, released_on__year=2026).first() if target else None
        if target and not nominee:
            return JsonResponse({"error": "Register the official 2026 video before verifying this vote."}, status=409)
        duplicate = nominee and VideoDelivery.objects.filter(
            nominee=nominee, vote__chart_show=vote.chart_show, vote__vote_date=vote.vote_date,
            vote__voter_fingerprint=vote.voter_fingerprint, vote__ai_status="approved",
        ).exclude(pk=delivery.pk).exists()
        delivery.nominee = nominee
        delivery.save(update_fields=["nominee"])
        vote.ai_status = ("duplicate" if duplicate else "approved") if nominee else "rejected"
        vote.save(update_fields=["ai_status"])
    elif not set_ballot_outcome(vote, target):
        return JsonResponse({"error": "The historical tally needs reconciliation."}, status=409)
    from .ballot_learning import remember_decision
    if station != "video_top_50":
        remember_decision(vote, target)
    ReviewAudit.objects.create(station=station, actor=request.user, action=f"vote_{action}",
                               details={"vote_id": vote.pk, "previous_key": original_key,
                                        "target_song_id": target.pk if target else None, "status": vote.ai_status})
    return JsonResponse({"id": vote.pk, "status": vote.ai_status})
