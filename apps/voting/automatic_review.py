"""Adjudicate Radio Zimbabwe's pending catalogue groups under the voting locks."""
import logging
from collections import Counter
from datetime import timedelta

from django.db import transaction
from django.db.models import Q
from django.utils import timezone

from .adaptive_learning import can_assign_key
from .catalogue_matching import normalise
from .models import CleanedSong, MatchKeyMapping, RawVote, ReviewAudit, SongAlias, StationRecordingRedirect
from .pipeline import lock_station, review_song
from .recording_directory import RecordingDirectory, key
from .shared_catalogue import catalogue_stations, lock_catalogue

STATION = "radio_zimbabwe"
REVIEW_INTERVAL = timedelta(minutes=10)


def hold(song, reason):
    next_check = timezone.now() + REVIEW_INTERVAL
    if song.auto_review_reason != reason:
        ReviewAudit.objects.create(station=song.station, action="auto_song_review", details={
            "song_id": song.pk, "outcome": "pending", "reason": reason,
        })
    CleanedSong.objects.filter(pk=song.pk).update(auto_review_reason=reason,
                                                 auto_review_after=next_check)
    return reason, 0


@transaction.atomic
def decide(song_id):
    lock_catalogue(STATION)
    for slug in sorted(catalogue_stations(STATION)):
        lock_station(slug)
    now = timezone.now()
    song = CleanedSong.objects.select_for_update().filter(station=STATION, pk=song_id, status="pending").filter(
        Q(auto_review_after__isnull=True) | Q(auto_review_after__lte=now)
    ).first()
    if not song:
        return "already_processed", 0
    if (song.candidate_editions.exists() or song.match_keys.exclude(station=STATION).exists()
            or ReviewAudit.objects.filter(station=STATION, actor__isnull=False,
                                          details__before__id=song.pk).exists()):
        return hold(song, "protected_record")
    directory = RecordingDirectory.for_station(STATION)
    identity = directory.from_song(song)
    if not identity:
        return hold(song, "no_unique_recording")
    artist, title = directory.names[identity]
    peers = catalogue_stations(STATION)
    copies = CleanedSong.objects.filter(station__in=peers, status="verified",
                                       artist__iexact=artist, title__iexact=title).exclude(
        pk__in=StationRecordingRedirect.objects.filter(station=STATION).values("source_id"))
    local = list(copies.filter(station=STATION)[:2])
    choices = local or list(copies[:2])
    if len(choices) > 1 or len(directory.ids.get(identity, ())) > 1:
        return hold(song, "competing_catalogue_ids")
    target = choices[0] if choices else None
    if directory.ids.get(identity) and (not target or target.pk not in directory.ids[identity]):
        return hold(song, "catalogue_changed")
    if target and MatchKeyMapping.objects.filter(station=STATION, cleaned_song__in=copies).exclude(
        cleaned_song=target,
    ).exists():
        return hold(song, "conflicting_station_copy")
    mappings = list(song.match_keys.filter(station=STATION).select_related("cleaned_song"))
    votes = RawVote.objects.filter(station=STATION, match_key__in=[m.match_key for m in mappings])
    submissions = votes.order_by().values_list("raw_input", flat=True).distinct()
    alias_keys = {normalise(title), normalise(song.title), normalise(song.canonical_name)}
    for text in submissions:
        if directory.from_text(text) != identity:
            return hold(song, "conflicting_ballot_text")
        alias_keys.add(normalise(text))
    if SongAlias.objects.filter(station__in=peers, is_approved=True, song__status="verified",
                                kind__in=("full", "title"), normalised__in=alias_keys).exclude(song__in=copies).exists():
        return hold(song, "conflicting_catalogue_alias")
    for mapping in mappings:
        witness = RawVote(station=STATION, match_key=mapping.match_key)
        if not can_assign_key(witness, mapping):
            return hold(song, "protected_history")
    source = "verified_catalogue" if target else "published_chart"
    if not target and CleanedSong.objects.filter(
        station__in=peers, status="rejected", artist__iexact=artist, title__iexact=title,
    ).exists():
        return hold(song, "previously_rejected_recording")
    if not target and (key(song.artist), key(song.title)) != identity:
        canonical = f"{artist} - {title}"
        if CleanedSong.objects.filter(station=STATION, canonical_name__iexact=canonical).exists():
            return hold(song, "catalogue_name_in_use")
        target = CleanedSong.objects.create(station=STATION, artist=artist, title=title,
                                            canonical_name=canonical, status="verified")
    action = "merge" if target else "verified"
    approved = review_song(STATION, None, song.pk, action, target.pk if target else None,
                           station_only=True, automatic_source=source)
    return action, approved


def run_batch(limit=25):
    now = timezone.now()
    # An older worker may finish a hold while the rolling release is in progress.
    station_songs = CleanedSong.objects.filter(station=STATION)
    station_songs.filter(status="unidentified").update(status="pending", auto_review_after=None)
    station_songs.filter(status="pending", auto_review_after__gt=now + 2 * REVIEW_INTERVAL).update(auto_review_after=None)
    queue = station_songs.filter(status="pending").filter(
        Q(auto_review_after__isnull=True) | Q(auto_review_after__lte=now))
    ids = list(queue.order_by("pk").values_list("pk", flat=True)[:limit])
    results = Counter()
    for song_id in ids:
        try:
            result, approved = decide(song_id)
        except Exception:
            logging.getLogger(__name__).exception("Song review retry station=%s song_id=%d", STATION, song_id)
            queue.filter(pk=song_id).update(auto_review_after=now + timedelta(minutes=5))
            result, approved = "retry_error", 0
        results[result] += 1
        results["votes_approved"] += approved
    return len(ids), results


def metadata_only(station):
    """A catalogue row may have no surviving individual vote. Never infer a listener."""
    keys = RawVote.objects.filter(station=station).order_by().values("match_key")
    mapped = MatchKeyMapping.objects.filter(station=station, match_key__in=keys).values("cleaned_song_id")
    return CleanedSong.objects.filter(station=station, status__in=("pending", "unidentified")).exclude(pk__in=mapped)


def review_metadata(song, stamp, force=False):
    from .hybrid_matching import digest, direct, directory, entities, match_ballot, revision

    raw = song.title if normalise(song.artist) in ("", "unknown", "unknown artist") else f"{song.artist} - {song.title}"
    signature = digest([stamp, raw])
    if not force and song.hybrid_review_revision == signature and (
        song.auto_review_after is None or song.auto_review_after > timezone.now()
    ):
        return "unchanged"
    witness = RawVote(station=song.station, raw_input=raw)
    _, route = direct(witness, directory(song.station))
    artist, title, outage = (None, None, False) if route else entities(song.station, raw)
    with transaction.atomic():
        lock_catalogue(song.station)
        for slug in sorted(catalogue_stations(song.station)):
            lock_station(slug)
        current = metadata_only(song.station).filter(pk=song.pk, artist=song.artist, title=song.title).first()
        if not current:
            return "changed"
        songs = directory(song.station)
        target, reason = direct(witness, songs)
        if not reason:
            target, reason = match_ballot(witness, artist, title, songs)
        if target and not current.candidate_editions.exists() and not ReviewAudit.objects.filter(
            station=song.station, actor__isnull=False, details__before__id=song.pk,
        ).exists() and all(m.station == song.station and can_assign_key(
            RawVote(station=m.station, match_key=m.match_key), m) for m in current.match_keys.all()
        ):
            review_song(song.station, None, song.pk, "merge", target.pk, station_only=True,
                        automatic_source="hybrid_metadata")
            return "merged"
        CleanedSong.objects.filter(pk=song.pk).update(
            status="pending", hybrid_review_revision=digest([revision(song.station, songs), raw]),
            auto_review_reason="protected_metadata" if target else reason,
            auto_review_after=timezone.now() + REVIEW_INTERVAL if outage else None,
        )
        return "held"
