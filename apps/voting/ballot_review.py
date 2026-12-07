"""Radio Zimbabwe ballot reconciliation. Originals, show attribution and chart history remain auditable."""
import logging
import re
from collections import Counter, defaultdict
from functools import lru_cache

from django.db import transaction
from django.db.models import Q

from .adaptive_learning import allowed_in_edition, approve_reviewed_group, can_assign_key, trusted_target
from .catalogue_matching import normalise
from .models import CleanedSong, MatchKeyMapping, RawVote, ReviewAudit, SongAlias
from .pipeline import lock_station, rebuild_tallies, review_song
from .recording_directory import RecordingDirectory, key, usable
from .services import parse_vote_input
from .shared_catalogue import catalogue_stations, lock_catalogue

STATION = "radio_zimbabwe"


def submitted_pair(text):
    """Require an explicit credit for a listener-supported addition."""
    if any(mark in text for mark in ("#", ";", "\r", "\n", ",")):
        return None
    if "_" in text and not re.search(r"[-–—|]", text):
        pieces = re.split(r"_+", text.strip())
        if len(pieces) == 2 and all(piece.strip() for piece in pieces):
            text = " - ".join(pieces)
    text = re.sub(r"^\s*[1-5]\s*[.):]\s*", "", text.replace("_", " ").strip())
    parts = parse_vote_input(text)
    if not parts or not parts[0]:
        by = re.fullmatch(r"(.+?)\s+by\s+(.+)", text, re.I)
        if not by:
            return None
        parts = by[2], by[1]
    artist, title = parts
    if not usable(artist, title) or max(len(artist), len(title)) > 240:
        return None
    return artist.strip(), title.strip()


def distinct_listeners(votes):
    # One user may have receipts both with and without a phone fingerprint.
    parent = {}
    def root(node):
        while node in parent:
            node = parent[node]
        return node
    users = set()
    for vote in votes:
        user = ("user", vote.user_id)
        users.add(user)
        if vote.voter_fingerprint:
            a, b = root(user), root(("phone", vote.voter_fingerprint))
            if a != b:
                parent[a] = b
    return len({root(user) for user in users})


def locked_station():
    lock_catalogue(STATION)
    for station in sorted(catalogue_stations(STATION)):
        lock_station(station)


def guarded(mapping, vote):
    return (not mapping or not mapping.cleaned_song.candidate_editions.exists()) and can_assign_key(vote, mapping)


@transaction.atomic
def verify_supported(pair, ids):
    locked_station()
    directory = RecordingDirectory.for_station(STATION)
    artist, title = pair
    identity = key(artist), key(title)
    peers = catalogue_stations(STATION)
    if (directory.ranked_reading(f"{artist} - {title}")[1] or identity[::-1] in directory.names
            or (identity[1] in directory.by_artist and identity[0] not in directory.by_artist)):
        return False
    if CleanedSong.objects.filter(station__in=peers, status="rejected",
                                  artist__iexact=artist, title__iexact=title).exists():
        return False
    votes = list(RawVote.objects.filter(pk__in=ids, station=STATION, ai_status="review").select_related("chart_show"))
    mappings = {m.match_key: m for m in MatchKeyMapping.objects.filter(
        station=STATION, match_key__in={v.match_key for v in votes}).select_related("cleaned_song")}
    permitted_keys = {}
    qualified = []
    for v in votes:
        if v.match_key not in permitted_keys:
            permitted_keys[v.match_key] = guarded(mappings.get(v.match_key), v)
        if not permitted_keys[v.match_key] or (v.chart_show and v.chart_show.eligibility_enforced):
            continue
        if allowed_in_edition(v, None):
            qualified.append(v)
    if distinct_listeners(qualified) < 3:
        return False
    keys = {normalise(v.raw_input) for v in qualified}
    if SongAlias.objects.filter(station__in=peers, is_approved=True, song__status="verified").filter(
        Q(kind="full", normalised__in=keys) | Q(kind="title", normalised=normalise(title))
    ).exists():
        return False
    canonical = f"{artist} - {title}"
    existing = list(CleanedSong.objects.filter(station=STATION, canonical_name__iexact=canonical)[:2])
    if existing:
        song = existing[0]
        if len(existing) != 1 or song.status not in ("pending", "unidentified") or song.candidate_editions.exists():
            return False
        if ReviewAudit.objects.filter(station=STATION, actor__isnull=False, details__before__id=song.pk).exists():
            return False
        unanimous = True
        for m in song.match_keys.select_related("cleaned_song"):
            if m.station != STATION or not guarded(m, RawVote(station=STATION, match_key=m.match_key)):
                return False
            for raw in RawVote.objects.filter(station=STATION, match_key=m.match_key).values_list("raw_input", flat=True):
                parts = submitted_pair(raw)
                if not parts or tuple(map(key, parts)) != identity:
                    unanimous = False
        if unanimous:
            review_song(STATION, None, song.pk, "verified", station_only=True, automatic_source="three_listeners")
        else:
            # Keep disputed ballots on their provisional ID. Free the verified
            # display name without changing the pending artist, title or tally.
            prior_name = song.canonical_name
            song.canonical_name = f"{prior_name[:470]} [review {song.pk}]"
            if CleanedSong.objects.filter(station=STATION, canonical_name=song.canonical_name).exists():
                return False
            song.save(update_fields=["canonical_name"])
            ReviewAudit.objects.create(station=STATION, action="separate_pending_credit", details={
                "provisional_id": song.pk, "previous_name": prior_name,
            })
            song = CleanedSong.objects.create(station=STATION, artist=artist, title=title,
                                              canonical_name=canonical, status="verified")
    else:
        song = CleanedSong.objects.create(station=STATION, artist=artist, title=title,
                                          canonical_name=canonical, status="verified")
    ReviewAudit.objects.create(station=STATION, action="listener_consensus", details={
        "song_id": song.pk, "supporting_vote_ids": [v.pk for v in qualified],
        "distinct_listeners": distinct_listeners(qualified),
    })
    return True


def select_target(vote, directory, aliases, peers, reading):
    if normalise(vote.raw_input) in aliases:
        return trusted_target(vote, peers)
    identity, _ = reading(vote.raw_input)
    if not identity or len(directory.ids[identity]) != 1:
        return None
    return next(iter(directory.ids[identity]))


@transaction.atomic
def reconcile_key(match_key, peers):
    lock_catalogue(STATION)
    lock_station(STATION)
    votes = list(RawVote.objects.filter(station=STATION, match_key=match_key, ai_status="review")
                 .select_related("chart_show").order_by("pk"))
    if not votes:
        return
    # Refresh catalogue evidence while holding the same locks as staff edits.
    directory = RecordingDirectory.for_station(STATION)
    reading = lru_cache(maxsize=None)(directory.ranked_reading)
    aliases = set(SongAlias.objects.filter(station__in=peers, kind="full", is_approved=True,
        reviewed_identity__isnull=False, song__status="verified",
        normalised__in={normalise(v.raw_input) for v in votes}).values_list("normalised", flat=True))
    mapping = MatchKeyMapping.objects.filter(station=STATION, match_key=match_key).select_related("cleaned_song").first()
    editable = guarded(mapping, votes[0])
    groups = defaultdict(list)
    for vote in votes:
        candidate = select_target(vote, directory, aliases, peers, reading)
        groups[getattr(candidate, "pk", candidate)].append(vote)
    for pk, group in groups.items():
        if pk is None:
            continue
        target = CleanedSong.objects.filter(pk=pk, station__in=peers, status="verified").first()
        if not target or directory.names.get((key(target.artist), key(target.title))) is None:
            continue
        same = mapping and mapping.cleaned_song_id == pk
        if not same and not editable:
            continue
        copies = CleanedSong.objects.filter(station__in=peers, status="verified",
                                            artist__iexact=target.artist, title__iexact=target.title)
        if MatchKeyMapping.objects.filter(station=STATION, cleaned_song__in=copies).exclude(cleaned_song=target).exists():
            continue
        if SongAlias.objects.filter(station__in=peers, is_approved=True, song__status="verified").filter(
            Q(kind="full", normalised__in={normalise(v.raw_input) for v in group}) |
            Q(kind="title", normalised=normalise(target.title))
        ).exclude(song__in=copies).exists():
            continue
        eligible = [v for v in group if allowed_in_edition(v, target)]
        if not eligible:
            continue
        previous = mapping.cleaned_song_id if mapping else None
        split = not same and (len(groups) > 1 or RawVote.objects.filter(
            station=STATION, match_key=match_key).exclude(ai_status="review").exists())
        if split:
            # Programme votes have no raw legacy tally. Preserve the original
            # key and all legacy history when a shared key has mixed readings.
            eligible = [v for v in eligible if v.chart_show and v.chart_show.kind != "legacy"]
            if not eligible:
                continue
            dest, _ = MatchKeyMapping.objects.get_or_create(station=STATION, match_key=f"@review:{pk}",
                defaults={"cleaned_song": target, "sample_display_name": target.canonical_name})
            if dest.cleaned_song_id != pk:
                continue
        elif not same:
            dest, _ = MatchKeyMapping.objects.update_or_create(station=STATION, match_key=match_key,
                defaults={"cleaned_song": target, "sample_display_name": eligible[0].display_name})
        rows = RawVote.objects.filter(station=STATION, pk__in=[v.pk for v in eligible], ai_status="review")
        if split:
            rows.update(match_key=dest.match_key)
        approved = approve_reviewed_group(rows, STATION, target)
        if any(not v.chart_show or v.chart_show.kind == "legacy" for v in eligible):
            rebuild_tallies(STATION, song_ids=[pk] + ([previous] if previous else []))
        ReviewAudit.objects.create(station=STATION, action="ballot_reconciliation", details={
            "song_id": pk, "from_song_id": previous, "original_key": match_key, "split_key": bool(split),
            "vote_ids": [v.pk for v in eligible], "approved": approved,
        })
        if previous and previous != pk and not split:
            CleanedSong.objects.filter(pk=previous, status__in=("pending", "unidentified"),
                match_keys__isnull=True, candidate_editions__isnull=True).update(status="rejected")


def review_ballots(*, preview=False):
    queue = RawVote.objects.filter(station=STATION, ai_status="review")
    initial = list(queue.order_by("pk").values_list("pk", "match_key", "raw_input"))
    if not initial:
        return Counter(), {}
    directory = RecordingDirectory.for_station(STATION)
    reading = lru_cache(maxsize=None)(directory.ranked_reading)
    support = defaultdict(list)
    spellings = {}
    for pk, _, raw in initial:
        parts = submitted_pair(raw)
        if parts and not reading(raw)[1]:
            identity = tuple(map(key, parts))
            support[identity].append(pk)
            spellings.setdefault(identity, parts)
    totals = Counter(examined=len(initial))
    if preview:
        totals["matched_wording"] = sum(bool(reading(raw)[0]) for _, _, raw in initial)
        totals["possible_new_groups"] = sum(len(ids) >= 3 for ids in support.values())
        return totals, {}
    for identity, ids in support.items():
        if len(ids) < 3 or len(support.get(identity[::-1], ())) >= 3:
            continue
        try:
            if verify_supported(spellings[identity], ids):
                totals["new_recordings"] += 1
        except Exception:
            logging.getLogger(__name__).exception("Listener consensus deferred for vote_id=%d", ids[0])
            totals["errors"] += 1
    directory = RecordingDirectory.for_station(STATION)
    reading = lru_cache(maxsize=None)(directory.ranked_reading)
    peers = catalogue_stations(STATION)
    aliases = set(SongAlias.objects.filter(station__in=peers, kind="full", is_approved=True,
        reviewed_identity__isnull=False, song__status="verified").values_list("normalised", flat=True))
    keys = {match for _, match, raw in initial if normalise(raw) in aliases or reading(raw)[0]}
    for match in sorted(keys):
        try:
            reconcile_key(match, peers)
        except Exception:
            logging.getLogger(__name__).exception("Ballot reconciliation deferred for station=%s", STATION)
            totals["errors"] += 1
    shows = Counter()
    for status, code in RawVote.objects.filter(pk__in=[pk for pk, _, _ in initial]).values_list("ai_status","chart_show__code"):
        totals[status] += 1
        if status == "approved":
            shows[code or "legacy"] += 1
    return totals, dict(shows)
