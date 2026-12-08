"""Resolve one immutable listener receipt through the same path online and in replay."""
import hashlib
import json
import re
from datetime import timedelta
from functools import lru_cache

from django.conf import settings
from django.core.cache import cache
from django.db import transaction
from django.db.models import Count, Max
from django.utils import timezone
from jellyfish import jaro_winkler_similarity

from . import vote_extraction as llm
from .ballot_learning import apply_decision_locked, decision_for
from .adaptive_learning import apply_target_locked, hold_for_review
from .catalogue_matching import normalise, phonetic_spelling, variants
from .confirmed_recordings import MUDODODO, NATIONAL_YADEUKA, NETWORK_RECORDINGS, confirmed_name
from .freeform_matching import freeform_target, readings, token_spelling_matches
from .models import BallotDecision, EligibleEdition, LearnedAlias, PendingNewSong, RawVote, SongAlias, SongProposal, VoteExtraction
from .pipeline import lock_station
from .services import parse_vote_input
from .shared_catalogue import catalogue_stations, lock_catalogue, verified_songs


def enabled(station):
    return settings.HYBRID_VOTE_MATCHING and settings.AI_ALL_VOTES and settings.ADAPTIVE_VOTE_LEARNING


@lru_cache(maxsize=32768)
def key(value):
    return normalise((value or "").replace("_", " "))


def digest(value):
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()).hexdigest()


def directory(station):
    return list(verified_songs(station).only("pk", "artist", "title", "station").order_by("pk"))


def revision(station, songs):
    aliases = LearnedAlias.objects.filter(station=station).order_by("pk").values_list("raw_key", "recording_id")
    approved_aliases = SongAlias.objects.filter(
        station__in=catalogue_stations(station), song__status="verified", is_approved=True, kind__in=("full", "title"),
    ).order_by("pk").values_list("song_id", "kind", "normalised")
    editions = EligibleEdition.objects.filter(station=station, chart_show__eligibility_enforced=True, status="locked").order_by(
        "pk", "candidates__song_id").values_list("chart_show_id", "voting_start", "voting_end", "candidates__song_id")
    decisions = BallotDecision.objects.filter(chart_show__station=station).aggregate(latest=Max("updated_at"), total=Count("pk"))
    return digest(["station-review-4", str(decisions["latest"]), decisions["total"], llm.VERSION, settings.VOTE_EXTRACTION_MODEL,
                   [(show, str(start), str(end), song) for show, start, end, song in editions],
                   [(s.pk, s.artist, s.title) for s in songs], list(aliases), list(approved_aliases)])


def similarity(left, right):
    a, b = key(left), key(right)
    if not a or not b:
        return 0
    if a == b:
        return 1
    if min(len(a), len(b)) < 4:
        return 0
    literal = jaro_winkler_similarity(a, b)
    phonetic = jaro_winkler_similarity(phonetic_spelling(a), phonetic_spelling(b))
    return max(literal, min(phonetic, literal + 0.025))


def pair_score(artist, title, other_artist, other_title):
    # Disambiguators and part numbers are part of the recording identity.
    if variants(title) != variants(other_title) or re.findall(r"\d+", title) != re.findall(r"\d+", other_title):
        return 0
    return min(similarity(artist, other_artist), similarity(title, other_title))


def exact_field_tiebreak(artist, title, contenders):
    artist_key, title_key = key(artist), key(title)
    anchored = [(score, song) for score, song in contenders
                if key(song.artist) == artist_key or key(song.title) == title_key]
    if len(anchored) != 1:
        return None
    score, song = anchored[0]
    # The other field must still be a small spelling change. A score alone
    # cannot decide between plausible recordings with contradictory credits.
    if score <= .85:
        return None
    if key(song.artist) == artist_key:
        return song if token_spelling_matches(title_key, key(song.title)) else None
    other_artist = key(song.artist)
    if re.findall(r"\d+", artist_key) == re.findall(r"\d+", other_artist) and token_spelling_matches(artist_key, other_artist):
        return song
    return None


def catalogue_match(artist, title, songs):
    if not title:
        return None, "no_song"
    exact = [s for s in songs if key(s.title) == key(title) and (not artist or key(s.artist) == key(artist))]
    if exact:
        if len(exact) == 1:
            return exact[0], "exact"
        return None, "ambiguous_exact_pair" if artist else "ambiguous_title_only"
    if not artist:
        return None, "unseen_title"
    ranked = sorted(((pair_score(artist, title, s.artist, s.title), s) for s in songs),
                    key=lambda row: row[0], reverse=True)
    if not ranked or ranked[0][0] <= .85:
        return None, "unseen_pair"
    if len(ranked) > 1 and ranked[0][0] - ranked[1][0] < .035:
        contenders = [(score, song) for score, song in ranked if ranked[0][0] - score < .035]
        target = exact_field_tiebreak(artist, title, contenders)
        return (target, "fuzzy_exact_field") if target else (None, "ambiguous_fuzzy_pair")
    return ranked[0][1], "fuzzy"


def match_ballot(vote, artist, title, songs):
    if any(key(s.title) == key(vote.raw_input) for s in songs):
        artist, title = None, vote.raw_input
    target, reason = catalogue_match(artist, title, songs)
    if reason == "fuzzy_exact_field":
        # Check the full ballot and approved catalogue aliases before using a
        # tie-break based on extracted fields.
        if (key(artist), key(title)) not in readings(vote.raw_input)[1]:
            return None, "ambiguous_fuzzy_pair"
        literal, evidence = freeform_target(vote, catalogue_stations(vote.station), alias_target=target)
        if evidence and not literal:
            return None, evidence
        if literal is not None and literal.pk != target.pk:
            return None, "conflicting_catalogue_reading"
        return target, reason
    if target is not None:
        return target, reason
    # Recover discarded word boundaries, reversed credits and unique eligible
    # title readings using the listener's full submission and the show's shortlist.
    literal, evidence = freeform_target(vote, catalogue_stations(vote.station))
    if literal is not None:
        literal_pair = key(literal.artist), key(literal.title)
        if reason == "ambiguous_fuzzy_pair" and literal_pair not in readings(vote.raw_input)[1]:
            return None, reason
        return literal, evidence
    if evidence in ("conflicting_station_copy", "conflicting_catalogue_alias"):
        return None, evidence
    if evidence == "ambiguous_catalogue_reading" and not reason.startswith("ambiguous_"):
        return None, evidence
    return None, reason


def direct(vote, songs):
    name = confirmed_name(vote.raw_input, vote.station)
    if name in NETWORK_RECORDINGS or name == NATIONAL_YADEUKA:
        target = next((s for s in songs if s.artist.casefold() == name[0].casefold()
                       and s.title.casefold() == name[1].casefold()), None)
        return (target, "station_confirmed") if target else (None, "confirmed_recording_pending")
    if name == MUDODODO:
        # The station explicitly assigned every ballot containing this title, including older corrections.
        target = next((s for s in songs if s.station == vote.station and (s.artist, s.title) == name), None)
        return (target, "station_confirmed") if target else (None, "confirmed_recording_pending")
    alias = LearnedAlias.objects.filter(station=vote.station, raw_key=llm.raw_key(vote.raw_input)).values_list(
        "recording_id", flat=True).first()
    if alias:
        return next(((s, "learned_alias") for s in songs if s.pk == alias), (None, "stale_alias"))
    if name:
        return next(((s, "station_confirmed") for s in songs if (s.artist, s.title) == name),
                    (None, "confirmed_recording_pending"))
    return None, ""


def grounded_entities(text, artist, title):
    # A model can guess a plausible artist for a title-only message. Require
    # support in the actual listener wording before using a pair as evidence.
    words = key(text).split()
    def supported(value):
        tokens = key(value).split()
        return bool(tokens) and any(similarity(value, " ".join(words[i:i + len(tokens)])) >= .88
                                    for i in range(len(words)))
    if not title or not supported(title) or variants(text) != variants(title) or (
        sorted(re.findall(r"\d+", text)) != sorted(re.findall(r"\d+", f"{artist or ''} {title}"))
    ):
        return None, None
    if artist and (key(text) == key(title) or not supported(artist)):
        artist = None
    return artist, title


def entities(station, text):
    lookup = dict(station=station, raw_key=llm.raw_key(text),
                  version=f"{llm.VERSION}:{settings.VOTE_EXTRACTION_MODEL}")
    row = VoteExtraction.objects.filter(**lookup).first()
    if row:
        return row.artist_name, row.song_title, False
    outage = "airvote:hybrid:extract-outage"
    lease = "airvote:hybrid:extract:" + digest(lookup)
    if not cache.add(lease, True, 60):
        # A competing worker is parsing this wording. The next sweep reads its cached result.
        return None, None, True
    try:
        if cache.get(outage):
            raise llm.ExtractionUnavailable()
        artist, title = grounded_entities(text, *llm.extract_vote(text, station=station))
    except llm.ExtractionUnavailable:
        cache.add(outage, True, 60)
        artist, title = parse_vote_input(text) or (None, None)
        return artist, title, True
    row, _ = VoteExtraction.objects.get_or_create(**lookup, defaults={"artist_name": artist, "song_title": title})
    return row.artist_name, row.song_title, False


def proposal_for(station, artist, title):
    # Compare against a stable anchor, never chain A~B~C through the latest spelling.
    proposals = SongProposal.objects.filter(station=station, recording__isnull=True)
    matches = [p for p in proposals if pair_score(artist, title, p.artist, p.title) >= .92]
    if len(matches) > 1:
        return None
    if matches:
        return matches[0]
    return SongProposal.objects.get_or_create(station=station, artist=artist, title=title)[0]


def prepare_vote(vote, songs):
    if decision_for(vote)[1]:
        return "ballot_decision", (None, None, False)
    _, preliminary = direct(vote, songs)
    parsed = (None, None, False) if preliminary else entities(vote.station, vote.raw_input)
    return preliminary, parsed


def resolve_vote(vote, expected="review", *, prepared=None, outcomes=None):
    if vote.ai_status != expected:
        return vote.ai_status
    # Network I/O occurs before taking catalogue / station / receipt locks.
    preliminary, (artist, title, unavailable) = prepared or prepare_vote(vote, directory(vote.station))
    with transaction.atomic():
        lock_catalogue(vote.station)
        lock_station(vote.station)
        current = RawVote.objects.select_for_update().get(pk=vote.pk)
        if current.ai_status != expected:
            return current.ai_status
        learned = apply_decision_locked(current)
        if learned is not None:
            if learned == "review":
                PendingNewSong.objects.update_or_create(vote=current, defaults={
                    "reason": "ballot_decision_review", "proposal": None,
                    "catalogue_revision": revision(current.station, directory(current.station)),
                    "retry_after": None,
                })
            return learned
        songs = directory(current.station)
        target, reason = direct(current, songs)
        if not reason:
            if preliminary:
                # A human changed the alias while the vote was in flight.
                reason, unavailable = "catalogue_changed", True
            else:
                target, reason = match_ballot(current, artist, title, songs)
        proposal = None
        if target:
            apply_target_locked(current, target, "hybrid", reason)
            if current.ai_status in ("approved", "duplicate"):
                PendingNewSong.objects.filter(vote=current).delete()
                if outcomes is not None and reason == "fuzzy_exact_field":
                    outcomes[f"{current.ai_status}_by_exact_field"] += 1
                return current.ai_status
            reason = "protected_vote"
        elif unavailable:
            reason = "provider_retry"
        elif reason == "unseen_pair":
            if key(artist) in ("unknown", "unknown artist", "null"):
                artist, reason = None, "unseen_title"
            else:
                proposal = proposal_for(current.station, artist, title)
                if proposal is None:
                    reason = "ambiguous_cluster"
        hold_for_review(current, reason, "hybrid")
        PendingNewSong.objects.update_or_create(vote=current, defaults={
            "proposal": proposal, "reason": reason, "artist_name": artist, "song_title": title,
            "catalogue_revision": revision(current.station, songs),
            "retry_after": timezone.now() + timedelta(minutes=10) if unavailable else None,
        })
        return reason
