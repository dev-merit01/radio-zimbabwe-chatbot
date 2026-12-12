"""One authoritative station-scoped review and reconciliation pipeline."""

import logging
from itertools import islice

from django.conf import settings
from django.db import transaction
from django.db.models import F, Q, Count, OuterRef, Subquery, Sum

from apps.voting.shared_catalogue import catalogue_stations, lock_catalogue
from .models import (
    CleanedSong,
    CleanedSongTally,
    LLMDecisionLog,
    MatchKeyMapping,
    SongAlias,
    RawSongTally,
    RawVote,
    ReviewAudit,
    StationState,
)
from .song_blocks import CENTRAL, reject_blocked_target, with_block_status
from .presentation import music_name
from .artist_credits import combine_artist_credits

logger = logging.getLogger(__name__)

def lock_station(station):
    obj, _ = StationState.objects.get_or_create(station=station)
    return StationState.objects.select_for_update().get(pk=obj.pk)


def duplicate_adjustments(station, mappings, date_range=None):
    """Subtract repeated listener/day/song submissions without deleting evidence.

    Keep legacy raw tallies intact: only duplicates backed by individual raw
    submissions are deducted. Imported historical totals remain available.
    """
    if settings.ALLOW_REPEAT_SONG:
        return {}
    votes = RawVote.objects.filter(
        station=station, match_key__in=mappings.values("match_key"),
        ai_status__in=("legacy", "approved"),
    )
    if date_range:
        votes = votes.filter(vote_date__range=date_range)
    votes = votes.annotate(
        song_id=Subquery(
            mappings.filter(match_key=OuterRef("match_key"))
            .order_by()
            .values("cleaned_song_id")[:1]
        )
    )
    if station == CENTRAL:
        votes = with_block_status(votes, OuterRef("song_id")).filter(station_blocked=False)
    groups = (
        votes.order_by()
        .values("vote_date", "song_id")
        .annotate(extra=Count("id") - Count("user_id", distinct=True))
        .filter(extra__gt=0)
    )
    return {
        (r["vote_date"], r["song_id"]): r["extra"]
        for r in groups.iterator(chunk_size=500)
    }


def rebuild_tallies(station, song_ids=None, date_range=None):
    """Reconcile all dates, including zero totals and rejected/deleted mappings."""
    with transaction.atomic():
        lock_station(station)
        mapping_qs = MatchKeyMapping.objects.filter(
            station=station,
            cleaned_song__station__in=catalogue_stations(station),
            cleaned_song__status="verified",
        )
        raw = RawSongTally.objects.filter(station=station)
        cleaned = CleanedSongTally.objects.filter(station=station)
        if song_ids is not None:
            mapping_qs = mapping_qs.filter(cleaned_song_id__in=song_ids)
            cleaned = cleaned.filter(cleaned_song_id__in=song_ids)
        # Resolve and aggregate in SQL: no full mapping dictionary, giant IN
        # parameter list, or application-side per-key/date totals dictionary.
        # Keep affected-song rebuilds selective through the existing
        # (station, match_key, date) index, while the IN values remain in SQL.
        raw = raw.filter(
            match_key__in=mapping_qs.order_by().values("match_key")
        ).annotate(
            song_id=Subquery(
                mapping_qs.filter(match_key=OuterRef("match_key"))
                .order_by()
                .values("cleaned_song_id")[:1]
            )
        )
        if date_range is not None:
            raw = raw.filter(date__range=date_range)
            cleaned = cleaned.filter(date__range=date_range)
        totals = raw.order_by().values("date", "song_id").annotate(total=Sum("count"))
        duplicates = duplicate_adjustments(station, mapping_qs, date_range)
        # RawSongTally intentionally retains all received submissions. Exclude
        # new votes not yet approved by AI/reviewer from published counts.
        excluded = RawVote.objects.filter(
            station=station,
            match_key__in=mapping_qs.order_by().values("match_key"),
        ).annotate(
            song_id=Subquery(
                mapping_qs.filter(match_key=OuterRef("match_key"))
                .order_by().values("cleaned_song_id")[:1]
            )
        )
        exclude_vote = Q(ai_status__in=("awaiting", "review", "duplicate", "rejected"))
        if station == CENTRAL:
            excluded = with_block_status(excluded, OuterRef("song_id"))
            exclude_vote = (exclude_vote & Q(station_blocked=False)) | Q(station_blocked=True, chart_show__kind="legacy")
        excluded = excluded.filter(exclude_vote)
        if date_range is not None:
            excluded = excluded.filter(vote_date__range=date_range)
        exclusions = {
            (row["vote_date"], row["song_id"]): row["n"]
            for row in excluded.order_by().values("vote_date", "song_id")
            .annotate(n=Count("id")).iterator(chunk_size=500)
        }
        cleaned.delete()
        rows = (
            CleanedSongTally(
                station=station,
                date=row["date"],
                cleaned_song_id=row["song_id"],
                count=max(
                    0, row["total"]
                    - duplicates.get((row["date"], row["song_id"]), 0)
                    - exclusions.get((row["date"], row["song_id"]), 0)
                ),
            )
            for row in totals.iterator(chunk_size=500)
        )
        while batch := list(islice(rows, 500)):
            CleanedSongTally.objects.bulk_create(batch, batch_size=500)


def update_song_tally(station, song_id, date):
    # Caller holds the station lock.
    song = CleanedSong.objects.get(pk=song_id, station__in=catalogue_stations(station))
    keys = MatchKeyMapping.objects.filter(
        station=station, cleaned_song=song
    ).values_list("match_key", flat=True)
    count = (
        RawSongTally.objects.filter(
            station=station, date=date, match_key__in=keys
        ).aggregate(n=Sum("count"))["n"]
        or 0
    )
    # Votes awaiting or declined by AI stay in raw auditing totals only.
    recorded = RawVote.objects.filter(station=station, vote_date=date, match_key__in=keys)
    excluded_status = Q(ai_status__in=("awaiting", "review", "duplicate", "rejected"))
    if station == CENTRAL:
        recorded = with_block_status(recorded, song_id)
        excluded_status = (excluded_status & Q(station_blocked=False)) | Q(station_blocked=True, chart_show__kind="legacy")
    excluded = recorded.filter(excluded_status).count()
    count = max(0, count - excluded)
    if not settings.ALLOW_REPEAT_SONG:
        votes = RawVote.objects.filter(
            station=station, vote_date=date, match_key__in=keys,
            ai_status__in=("legacy", "approved"),
        )
        if station == CENTRAL:
            votes = with_block_status(votes, song_id).filter(station_blocked=False)
        counts = votes.aggregate(
            total=Count("id"), listeners=Count("user_id", distinct=True)
        )
        count = max(0, count - (counts["total"] - counts["listeners"]))
    if song.status != "verified" or not count:
        CleanedSongTally.objects.filter(
            station=station, date=date, cleaned_song=song
        ).delete()
    else:
        CleanedSongTally.objects.update_or_create(
            station=station, date=date, cleaned_song=song, defaults={"count": count}
        )


def process_vote(vote):
    from django.conf import settings

    from .ai import match_vote_with_llm

    # The AI-first workflow also handles opt-in reuse of reviewed spellings.
    if settings.AI_ALL_VOTES:
        from .hybrid_matching import enabled, resolve_vote
        if enabled(vote.station):
            return resolve_vote(vote, expected="awaiting")
        return process_vote_with_ai(vote)

    station = vote.station
    from .ballot_learning import apply_decision_locked, decision_for
    if decision_for(vote)[1]:
        with transaction.atomic():
            lock_catalogue(station)
            lock_station(station)
            current = RawVote.objects.select_for_update().get(pk=vote.pk)
            if current.ai_status != "legacy" or apply_decision_locked(current) is not None:
                return
    mapping = MatchKeyMapping.objects.filter(
        station=station, match_key=vote.match_key, cleaned_song__station__in=catalogue_stations(station)
    ).first()
    candidate = None
    decision = None
    if not mapping:
        from .catalogue_matching import automatic_candidate, ranked_candidates

        ranked = ranked_candidates(
            station, vote.artist_normalized, vote.song_normalized
        )
        candidate = automatic_candidate(
            ranked, vote.artist_normalized, vote.song_normalized
        )
        if candidate:
            decision = {
                "action": "match",
                "confidence": "high",
                "reasoning": "Conservative catalogue similarity with runner-up gap.",
            }
        elif settings.AUTO_AI_MATCH and ranked:
            shortlist = [row[3] for row in ranked]
            result = match_vote_with_llm(
                vote.artist_raw,
                vote.song_raw,
                [
                    {"id": song.id, "canonical_name": song.canonical_name}
                    for song in shortlist
                ],
                station=station,
            )
            if str(result.get("reasoning", "")).startswith(
                ("LLM error:", "LLM response parsing error:")
            ):
                raise RuntimeError("AI matching unavailable")
            allowed = {song.id: song for song in shortlist}
            matched_id = result.get("matched_song_id")
            # AI cannot override ambiguity between near-identical candidates.
            gap = ranked[0][0] - ranked[1][0] if len(ranked) > 1 else 1
            if (
                result.get("matched") is True
                and result.get("confidence") == "high"
                and type(matched_id) is int
                and gap >= 0.08
                and matched_id == ranked[0][3].pk
                and min(len(vote.song_normalized), len(ranked[0][3].title)) >= 6
            ):
                candidate = allowed.get(matched_id)
            decision = {
                "action": "match" if candidate else "new",
                "confidence": "high" if candidate else "none",
                "reasoning": "AI shortlist decision: "
                + str(result.get("reasoning", ""))[:2000],
            }
    # External calls complete before taking a database lock.
    with transaction.atomic():
        lock_station(station)
        current = RawVote.objects.select_for_update().get(pk=vote.pk)
        if current.match_key == f"reviewed-ballot/{vote.pk}" or current.ai_status != "legacy":
            return
        if apply_decision_locked(current) is not None:
            return
        mapping = MatchKeyMapping.objects.filter(
            station=station, match_key=vote.match_key, cleaned_song__station__in=catalogue_stations(station)
        ).first()
        if not mapping:
            if candidate:
                candidate = CleanedSong.objects.filter(
                    pk=candidate.pk,
                    station__in=catalogue_stations(station),
                    status="verified",
                    artist=candidate.artist,
                    title=candidate.title,
                ).first()
            if not candidate:
                candidate = CleanedSong.objects.filter(
                    station=station, canonical_name__iexact=vote.display_name
                ).first()
            if not candidate:
                candidate = CleanedSong.objects.create(
                    station=station,
                    artist=music_name(vote.artist_normalized),
                    title=music_name(vote.song_normalized),
                    canonical_name=vote.display_name,
                    status="pending",
                )
            mapping = MatchKeyMapping.objects.create(
                station=station,
                match_key=vote.match_key,
                cleaned_song=candidate,
                sample_display_name=vote.display_name,
                is_auto_mapped=candidate.status == "verified",
            )
            if decision and decision["reasoning"].startswith("AI shortlist"):
                LLMDecisionLog.objects.create(
                    station=station,
                    input_text=vote.raw_input,
                    input_type="raw_vote",
                    action=decision["action"],
                    confidence=decision["confidence"],
                    reasoning=decision["reasoning"],
                    matched_song=candidate,
                    matched_song_name=candidate.canonical_name,
                    was_applied=candidate.status == "verified",
                )
            if candidate.status == "verified":
                ReviewAudit.objects.create(
                    station=station,
                    actor=None,
                    action="auto_match",
                    details={
                        "vote_id": vote.pk,
                        "song_id": candidate.pk,
                        "method": "ai"
                        if decision and decision["reasoning"].startswith("AI shortlist")
                        else "catalogue",
                    },
                )
        total = (
            RawSongTally.objects.filter(
                station=station, match_key=vote.match_key
            ).aggregate(n=Sum("count"))["n"]
            or 0
        )
        MatchKeyMapping.objects.filter(pk=mapping.pk).update(vote_count=total)
        update_song_tally(station, mapping.cleaned_song_id, vote.vote_date)



def unresolved_mapping(mapping):
    """Only untouched machine-created pending entries may be reconsidered."""
    if not mapping or mapping.cleaned_song.status not in ("pending", "unidentified"):
        return False
    from django.db.models import Q
    song_id = mapping.cleaned_song_id
    reviewed = ReviewAudit.objects.filter(station=mapping.station).filter(
        Q(details__before__id=song_id) | Q(details__song_id=song_id)
    ).exclude(action__in=("auto_match", "ai_remap", "auto_song_review"))
    return not reviewed.exists() and not RawVote.objects.filter(
        station=mapping.station, match_key=mapping.match_key,
        ai_status__in=("approved", "legacy"),
    ).exists()



def record_matching_diagnostic(vote, ranked, result, *, cached=False, method=None, decision, reason, matched_song=None):
    """Keep operational evidence separate from raw message text and API prompts."""
    from django.utils import timezone
    from .models import VoteMatchingDiagnostic

    top = ranked[0] if ranked else None
    previous_attempts = (
        VoteMatchingDiagnostic.objects.filter(vote_id=vote.pk)
        .values_list("attempts", flat=True).first() or 0
    )
    age = timezone.now() - vote.created_at
    called = result.get("_api_called") is True
    VoteMatchingDiagnostic.objects.update_or_create(
        vote_id=vote.pk,
        defaults={
            "station": vote.station,
            "verification_method": method or ("cache" if cached else ("openai" if called else "unverified")),
            "model_used": str(result.get("_model_used", ""))[:80] if called else "",
            "api_status": str(result.get("_api_status", "unknown"))[:16] if called else "not_called",
            "api_latency_ms": result.get("_api_latency_ms") if called else None,
            "queue_wait_ms": max(0, round(age.total_seconds() * 1000)),
            "candidate_count": min(len(ranked), 65535),
            "fuzzy_score": top[0] if top else None,
            "artist_score": top[1] if top else None,
            "title_score": top[2] if top else None,
            # Vector-only retrieval is only a hint; do not invent a similarity.
            "vector_score": None,
            "decision": decision,
            "decision_reason": reason,
            "matched_song": matched_song,
            "attempts": min(65535, previous_attempts + 1),
        },
    )


def process_vote_with_ai(vote):
    """Verify a queued vote against explicit human evidence or the AI workflow.

    An AI network or parsing failure leaves the durable worker job for retry.
    Unknown/mismatched responses are saved for review, never auto-counted.
    """
    from .ai import match_vote_with_llm
    from .catalogue_matching import (
        automatic_candidate,
        artist_credits,
        normalise,
        ranked_candidates,
        variants,
    )

    # Retried/duplicate work must not purchase additional AI requests.
    if RawVote.objects.filter(pk=vote.pk, ai_status__in=("approved", "review", "duplicate", "rejected")).exists():
        return

    from .adaptive_learning import aliases_for, already_counted, apply_learned_vote, hold_for_review

    from .ballot_learning import apply_decision_locked, decision_for
    if not settings.ADAPTIVE_VOTE_LEARNING and decision_for(vote)[1]:
        with transaction.atomic():
            lock_catalogue(vote.station)
            lock_station(vote.station)
            current = RawVote.objects.select_for_update().get(pk=vote.pk)
            if current.ai_status != "awaiting" or apply_decision_locked(current) is not None:
                return
    if apply_learned_vote(vote, "awaiting") is not None:
        return
    station = vote.station
    from .matching_controls import options_for_station
    control = options_for_station(station)
    mapping = MatchKeyMapping.objects.select_related("cleaned_song").filter(
        station=station, match_key=vote.match_key,
        cleaned_song__station__in=catalogue_stations(station),
    ).first()
    ranked = ranked_candidates(
        station, vote.artist_normalized, vote.song_normalized,
        limit=control["shortlist_limit"],
    )
    shortlist = [row[3] for row in ranked]
    if (mapping and mapping.cleaned_song.status == "verified"
            and mapping.cleaned_song_id not in {song.pk for song in shortlist}):
        shortlist = [mapping.cleaned_song] + shortlist[:7]
    # Give OpenAI actual musical identities, not only opaque full strings.
    # Store approved station-scoped aliases separately from model guesses.
    approved_aliases = {}
    for row in SongAlias.objects.filter(
        station=F("song__station"), is_approved=True, song__id__in=[song.pk for song in shortlist],
        song__station__in=catalogue_stations(station), song__status="verified",
    ).values("song_id", "value").order_by("id"):
        approved_aliases.setdefault(row["song_id"], []).append(row["value"])
    candidates = []
    for song in shortlist:
        lead, featured = artist_credits(song.artist)
        candidates.append({
            "id": song.pk, "canonical_name": song.canonical_name,
            "primary_artist": lead, "featured_artists": featured,
            "title": song.title, "aliases": approved_aliases.get(song.pk, [])[:6],
        })
    from .verified_cache import remember_verified_spelling, reusable_song

    # Reusing a model-verified spelling is opt-in. It still must be unique in
    # the COMPLETE current station catalogue and compatible with any reviewed
    # match-key mapping. No cached event, count or listener identity is reused.
    cached_song = reusable_song(vote)
    if cached_song and (
        cached_song.pk not in {song.pk for song in shortlist}
        or (mapping and not unresolved_mapping(mapping)
            and mapping.cleaned_song_id != cached_song.pk)
    ):
        cached_song = None
    if cached_song:
        result = {
            "matched": True, "matched_song_id": cached_song.pk,
            "confidence": "high",
            "reasoning": "Verified phrase cache; current catalogue uniqueness checked",
        }
    else:
        result = match_vote_with_llm(vote.artist_raw, vote.song_raw, candidates, station=station)
    reason = str(result.get("reasoning", ""))
    if reason.startswith(("LLM error:", "LLM response parsing error:")):
        record_matching_diagnostic(
            vote, ranked, result, decision="retry",
            reason=result.get("_failure_reason", "provider_unavailable"),
        )
        raise RuntimeError("AI verification unavailable")

    chosen_id = result.get("matched_song_id")
    chosen = None
    if (result.get("matched") is True
            and result.get("confidence") == "high"
            and type(chosen_id) is int):
        selected = next((song for song in shortlist if song.pk == chosen_id), None)
        if selected and selected.status == "verified":
            if mapping and not unresolved_mapping(mapping):
                # Never override a reviewed, rejected or verified mapping.
                if mapping.cleaned_song_id == selected.pk:
                    chosen = selected
            elif ranked and selected.pk == ranked[0][3].pk:
                exact = (
                    normalise(vote.artist_normalized) == normalise(selected.artist)
                    and normalise(vote.song_normalized) == normalise(selected.title)
                )
                # Indexed and semantic retrieval maximise recall but can
                # miss a competing song. Before ANY non-exact approval,
                # independently scan the complete verified station catalogue.
                # This prevents a missing indexed runner-up falsely making
                # a song appear unique. The OpenAI decision is still required.
                checked = ranked if exact else ranked_candidates(
                    station, vote.artist_normalized,
                    vote.song_normalized, exhaustive=True,
                )
                from .calibration import active_thresholds, secondary_fuzzy_candidate

                safe = automatic_candidate(
                    checked, vote.artist_normalized, vote.song_normalized
                ) == selected
                fuzzy = secondary_fuzzy_candidate(
                    checked, vote.artist_normalized, vote.song_normalized,
                    active_thresholds(station),
                ) == selected
                if variants(vote.song_normalized) == variants(selected.title) and (
                    exact or safe or fuzzy
                ):
                    chosen = selected

    with transaction.atomic():
        lock_station(station)
        current = RawVote.objects.select_for_update().get(pk=vote.pk, station=station)
        if current.ai_status in ("approved", "review", "duplicate", "rejected"):
            return
        if apply_decision_locked(current) is not None:
            return
        if settings.ADAPTIVE_VOTE_LEARNING and aliases_for(
            current, catalogue_stations(station),
        ).filter(reviewed_identity__isnull=False).exists():
            # A reviewer supplied new evidence during the provider call. The
            # background sweep will re-evaluate it in catalogue/station lock order.
            hold_for_review(current, "human_decision_during_ai_request")
            return
        mapping = MatchKeyMapping.objects.select_related("cleaned_song").filter(
            station=station, match_key=vote.match_key,
            cleaned_song__station__in=catalogue_stations(station),
        ).first()
        if chosen:
            chosen = CleanedSong.objects.filter(
                pk=chosen.pk, station__in=catalogue_stations(station), status="verified",
                artist=chosen.artist, title=chosen.title,
            ).first()
        if chosen and reject_blocked_target(current, chosen):
            return
        if chosen and settings.ADAPTIVE_VOTE_LEARNING:
            from .adaptive_learning import allowed_in_edition

            if not allowed_in_edition(current, chosen) or already_counted(current, chosen):
                chosen = None
        if mapping and chosen and mapping.cleaned_song_id != chosen.pk:
            if unresolved_mapping(mapping):
                previous = mapping.cleaned_song
                mapping.cleaned_song = chosen
                mapping.is_auto_mapped = True
                mapping.save(update_fields=["cleaned_song", "is_auto_mapped"])
                ReviewAudit.objects.create(
                    station=station, action="ai_remap",
                    details={"vote_id": vote.pk, "from_song_id": previous.pk,
                             "song_id": chosen.pk},
                )
                # Retain the old placeholder for audit, remove it from review.
                if not MatchKeyMapping.objects.filter(cleaned_song=previous).exists():
                    previous.status = "rejected"
                    previous.save(update_fields=["status"])
                rebuild_tallies(station, song_ids=[previous.pk, chosen.pk])
            else:
                chosen = None
        if not mapping:
            target = chosen
            if not target:
                target = CleanedSong.objects.filter(
                    station=station, canonical_name__iexact=vote.display_name
                ).first()
                # Existing verified entries can hold a review mapping, but
                # remain UNCOUNTED because this vote has not passed AI.
            if not target:
                from .presentation import music_name
                target = CleanedSong.objects.create(
                    station=station,
                    artist=music_name(vote.artist_normalized),
                    title=music_name(vote.song_normalized),
                    canonical_name=vote.display_name,
                    status="pending",
                )
            mapping = MatchKeyMapping.objects.create(
                station=station, match_key=vote.match_key,
                cleaned_song=target,
                sample_display_name=vote.display_name,
                is_auto_mapped=chosen is not None,
            )
            if chosen:
                ReviewAudit.objects.create(
                    station=station, actor=None, action="auto_match",
                    details={"vote_id":vote.pk,"song_id":chosen.pk,
                             "method":"verified_cache" if cached_song else "ai"},
                )
        approved = chosen is not None and mapping.cleaned_song_id == chosen.pk
        if not approved:
            # Never log listener identities or full message contents.
            # These diagnostics distinguish failed retrieval, an uncertain
            # OpenAI answer and rejection by the independent safety gate.
            top = ranked[0] if ranked else None
            logger.info(
                "AI match review diagnostics station=%s vote_id=%s "
                "candidate_count=%s top_song_id=%s top_artist_score=%.3f "
                "top_title_score=%.3f llm_match=%s llm_confidence=%s "
                "llm_song_id=%s",
                station, current.pk, len(ranked),
                top[3].pk if top else None,
                top[1] if top else 0.0, top[2] if top else 0.0,
                result.get("matched"), result.get("confidence"),
                result.get("matched_song_id"),
            )
        if approved and not cached_song:
            remember_verified_spelling(current, chosen)
        current.ai_status = "approved" if approved else "review"
        current.save(update_fields=["ai_status"])
        record_matching_diagnostic(
            current, ranked, result, cached=bool(cached_song),
            decision=current.ai_status,
            reason=("approved" if approved else
                    "safety_gate" if result.get("matched") is True else
                    "no_candidate" if not ranked else "model_no_match"),
            matched_song=chosen if approved else None,
        )
        LLMDecisionLog.objects.create(
            station=station, input_text=vote.raw_input,
            input_type="cached_verified_vote" if cached_song else "raw_vote",
            action="match" if approved else "new",
            confidence="high" if approved else result.get("confidence", "none"),
            reasoning=(
                ("Cached earlier OpenAI decision: " if cached_song
                 else "AI per-vote decision: ") + reason
            )[:2000],
            matched_song=mapping.cleaned_song,
            matched_song_name=mapping.cleaned_song.canonical_name,
            was_applied=approved,
        )
        total = (RawSongTally.objects.filter(
            station=station, match_key=vote.match_key
        ).aggregate(n=Sum("count"))["n"] or 0)
        MatchKeyMapping.objects.filter(pk=mapping.pk).update(vote_count=total)
        update_song_tally(station, mapping.cleaned_song_id, vote.vote_date)
        tally = CleanedSongTally.objects.filter(
            station=station, cleaned_song_id=mapping.cleaned_song_id,
            date=vote.vote_date,
        ).values_list("count", flat=True).first() or 0
        logger.info("AI vote result station=%s vote_id=%s status=%s song_id=%s day_count=%s",
                    station, current.pk, current.ai_status, mapping.cleaned_song_id, tally)


def review_song(
    station, actor, song_id, action, target_id=None, artist=None, title=None,
    *, station_only=False, pending_only=False, automatic_source=None,
):
    from .models import EditionCandidate

    with transaction.atomic():
        lock_catalogue(station)
        peers = catalogue_stations(station)
        # Rare editorial changes can affect mappings and published lists at several stations.
        for slug in sorted(peers):
            lock_station(slug)
        if station_only:
            if action not in {"edit", "verified", "rejected", "merge"}:
                raise ValueError("Unknown station song action.")
            statuses = CleanedSong.REVIEW_STATUSES
            if not pending_only and action != "verified":
                statuses += ("verified",)
            song = CleanedSong.objects.get(pk=song_id, station=station, status__in=statuses)
            from .models import LearnedAlias, StationRecordingRedirect
            if (
                LearnedAlias.objects.filter(recording=song).exclude(station=station).exists()
                or StationRecordingRedirect.objects.filter(target=song).exclude(station=station).exists()
                or MatchKeyMapping.objects.filter(cleaned_song=song).exclude(station=station).exists()
                or EditionCandidate.objects.filter(song=song).exclude(edition__station=station).exists()
            ):
                raise ValueError("Another station uses this recording. Ask an administrator to review it.")
        else:
            song = CleanedSong.objects.filter(
                Q(station=station) | Q(station__in=peers, status="verified")
            ).get(pk=song_id)
        related = CleanedSong.objects.filter(pk=song.pk)
        if song.status == "verified" and not station_only:
            related = CleanedSong.objects.filter(
                station__in=peers, status="verified",
                artist__iexact=song.artist, title__iexact=song.title,
            ) | related
        recording_ids = list(related.values_list("pk", flat=True))
        # Do not silently remove, rename or unverify songs after the
        # presenter has published them in an official candidate list.
        if action in {"pending", "rejected", "merge", "edit"}:
            if EditionCandidate.objects.filter(
                song_id__in=recording_ids, edition__status="locked",
            ).exists():
                raise ValueError(
                    "This song is on a published eligible list. "
                    "Preserve the official edition and review changes separately."
                )
        if action == "verified" and song.status != "verified":
            copies = CleanedSong.objects.filter(
                station__in=peers, status="verified",
                artist__iexact=song.artist, title__iexact=song.title,
            )
            existing = copies.filter(station=station).first() if station_only else copies.order_by("pk").first()
            if station_only and not existing and copies.exists():
                raise ValueError("Another station has a verified copy. Ask an administrator to merge the songs.")
            if existing:
                action, target_id = "merge", existing.pk
        from .models import LearnedAlias

        affected = list(recording_ids)
        write_stations = (station,) if station_only else peers
        review_keys = list(MatchKeyMapping.objects.filter(
            station=station, cleaned_song_id__in=recording_ids
        ).values_list("match_key", flat=True))
        before = {"id": song.id, "name": song.canonical_name, "status": song.status}
        previous_identity = (song.artist, song.title)
        if action == "merge":
            target = CleanedSong.objects.get(
                pk=target_id, station__in=peers if automatic_source else write_stations, status="verified"
            )
            if target.pk in recording_ids:
                raise ValueError("Choose a different target song.")
            MatchKeyMapping.objects.filter(station__in=write_stations, cleaned_song_id__in=recording_ids).update(
                cleaned_song=target
            )
            LearnedAlias.objects.filter(station__in=write_stations, recording_id__in=recording_ids).update(recording=target)
            affected.append(target.id)
            # Preserve original record and immutable archive snapshots.
            song.status = "rejected"
        elif action in {"verified", "pending", "rejected"}:
            song.status = action
        elif action == "edit":
            if not isinstance(artist, str) or not isinstance(title, str):
                raise ValueError("Artist and title must be text.")
            # Keep the literal 'feat.' separator and artist-name acronym
            # casing intact during edits. Applying music_name() to the full
            # compound credit would turn 'feat.' into 'Feat.' and 'HKD'
            # into 'Hkd', generating a different canonical song identity.
            artist, title = combine_artist_credits(artist, None), music_name(title)
            if not artist or not title or len(artist) > 240 or len(title) > 240:
                raise ValueError(
                    "Artist and title are required (maximum 240 characters)."
                )
            canonical = f"{artist} - {title}"
            if (
                CleanedSong.objects.filter(
                    Q(station=song.station) | Q(station__in=peers, status="verified"),
                    canonical_name__iexact=canonical,
                )
                .exclude(pk__in=recording_ids)
                .exists()
            ):
                raise ValueError("That song already exists. Merge it instead.")
            song.artist, song.title = artist.strip(), title.strip()
            song.canonical_name = f"{song.artist} - {song.title}"
        else:
            raise ValueError("Unknown review action.")
        song.auto_review_after = None
        song.auto_review_reason = ""
        song.save()
        siblings = CleanedSong.objects.filter(pk__in=recording_ids).exclude(pk=song.pk)
        if action == "edit":
            siblings.update(artist=song.artist, title=song.title, canonical_name=song.canonical_name)
        else:
            siblings.update(status=song.status)
        reviewed_votes = RawVote.objects.filter(
            station=station, match_key__in=review_keys, ai_status="review",
        )
        from .ballot_learning import update_group_decisions
        update_group_decisions(
            reviewed_votes, song, action, target if action == "merge" else None, recording_ids,
            write_stations, human=bool(actor and actor.is_authenticated and not automatic_source),
        )
        edited_recording = action == "edit" and before["name"] != song.canonical_name
        if edited_recording or action in {"pending", "rejected"}:
            aliases = LearnedAlias.objects.filter(recording_id__in=recording_ids)
            (aliases.filter(station=station) if station_only else aliases).delete()
        if edited_recording or action in {"pending", "rejected", "merge"}:
            aliases = SongAlias.objects.filter(song_id__in=recording_ids, reviewed_identity__isnull=False)
            (aliases.filter(station=station) if station_only else aliases).update(reviewed_identity=None)
        if (not automatic_source and action in {"verified", "merge"}) or (
            edited_recording and song.status == "verified" and settings.ADAPTIVE_VOTE_LEARNING
        ):
            from .adaptive_learning import remember_reviewed_votes

            from .catalogue_matching import normalise

            # Renaming a catalogue recording does not endorse every spelling
            # mapped to it. Only its exact old identity is evidence on an edit.
            edited_from = [normalise(part) for part in previous_identity] if edited_recording else None
            remember_reviewed_votes(
                reviewed_votes, target if action == "merge" else song, actor, edited_from=edited_from,
            )
        resolved = 0
        if action in {"verified", "merge"}:
            # Manual approval resolves reviewed (already AI-checked) votes,
            # but never silently approves votes whose AI jobs are still queued.
            from .adaptive_learning import approve_reviewed_group

            resolved = approve_reviewed_group(reviewed_votes, station, target if action == "merge" else song)
        if action != "edit":
            for slug in sorted(write_stations):
                rebuild_tallies(slug, song_ids=affected)
        ReviewAudit.objects.create(
            station=station,
            actor=actor,
            action=action,
            details={
                "before": before,
                "after": {"name": song.canonical_name, "status": song.status},
                "target_id": target_id,
                **({"automatic_source": automatic_source, "votes_approved": resolved} if automatic_source else {}),
            },
        )
        return resolved
