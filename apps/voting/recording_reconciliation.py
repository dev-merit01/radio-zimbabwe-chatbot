"""Consolidate recording IDs inside one station without rewriting archive snapshots."""
from collections import Counter, defaultdict
import re

from django.db import transaction
from django.db.models import Count, Exists, F, OuterRef, Q, Subquery, Sum
from django.db.models.functions import Coalesce

from .adaptive_learning import approve_reviewed_group, can_assign_key
from .confirmed_recordings import (
    CONFIRMED, DAKA, DAKA_PATTERN, MUDODODO, NATIONAL_FM, NATIONAL_YADEUKA, NATIONAL_YADEUKA_PATTERN,
    NDAKAINAMATIRA, NETWORK_RECORDINGS, STATION,
    catalogue_confirmed_name, compact, confirmed_name, network_name,
)
from .models import (
    CleanedSong, EditionCandidate, LearnedAlias, MatchKeyMapping, RawSongTally, RawVote, ReviewAudit, StationRecordingRedirect,
)
from .recording_duplicates import documented_spelling, recording_groups
from .pipeline import lock_station, rebuild_tallies
from .shared_catalogue import catalogue_stations, lock_catalogue, verified_songs
from .station_vote_policy import voting_rules_for_station


def identity(song, station=STATION):
    network = network_name(song.title)
    if network:
        return network
    swapped = network_name(song.artist)
    if swapped and compact(song.title) == compact(swapped[0]):
        return swapped
    if compact(song.artist) == compact(NDAKAINAMATIRA[0]) and "ndakainamatira" in compact(song.title):
        return NDAKAINAMATIRA
    if station == NATIONAL_FM:
        credit = "" if song.artist.casefold() in ("unknown artist", "") else song.artist
        if re.fullmatch(NATIONAL_YADEUKA_PATTERN, f"{credit} {song.title}", re.IGNORECASE):
            return NATIONAL_YADEUKA
    if station != STATION:
        return None if song.artist.casefold() in ("unknown artist", "") else (compact(song.artist), compact(song.title))
    if song.artist.casefold() in ("unknown artist", ""):
        return catalogue_confirmed_name(song.title)
    named = catalogue_confirmed_name(f"{song.artist} {song.title}")
    return named or (compact(song.artist), compact(song.title))


def lock_review(station):
    lock_catalogue(station)
    lock_station(station)


def canonical(station_songs, name, owner=STATION):
    artist, title = name
    label = f"{artist} - {title}"
    target = station_songs.filter(canonical_name=label).order_by("pk").first()
    if not target:
        target = station_songs.filter(canonical_name__iexact=label).order_by("pk").first()
    if not target:
        target = station_songs.filter(artist__iexact=artist, title__iexact=title).order_by("pk").first()
    if not target:
        return CleanedSong.objects.create(station=owner, artist=artist, title=title, canonical_name=label,
                                          status="verified")
    if (target.artist, target.title, target.canonical_name, target.status) != (artist, title, label, "verified"):
        target.artist, target.title, target.canonical_name, target.status = artist, title, label, "verified"
        target.save()
    return target


def national_yadeuka_target(songs, local):
    # Prefer the verified King Alpha row National FM is already counting, even if
    # it belongs to a sister station in the shared catalogue.
    artist, title = NATIONAL_YADEUKA
    originals = [s for s in songs if s.status == "verified" and
                 s.artist.casefold() == artist.casefold() and s.title.casefold() == title.casefold()]
    if originals:
        counted = set(MatchKeyMapping.objects.filter(
            station=NATIONAL_FM, cleaned_song_id__in=[s.pk for s in originals]
        ).values_list("cleaned_song_id", flat=True))
        return min(originals, key=lambda s: (s.pk not in counted, s.station != NATIONAL_FM, s.pk))
    return canonical(local, NATIONAL_YADEUKA, NATIONAL_FM)


def repeat_approvals(target, station):
    policy = voting_rules_for_station(station)
    if policy["allow_repeat_song"]:
        return 0
    keys = MatchKeyMapping.objects.filter(station=station, cleaned_song=target).values("match_key")
    votes = RawVote.objects.filter(station=station, match_key__in=keys)
    same_listener = Q(user_id=OuterRef("user_id")) | (~Q(voter_fingerprint="") &
                                                      Q(voter_fingerprint=OuterRef("voter_fingerprint")))
    prior = votes.filter(same_listener, vote_date=OuterRef("vote_date")).filter(
        Q(ai_status="legacy") | Q(ai_status="approved", pk__lt=OuterRef("pk")))
    if policy["repeat_scope"] == "show":
        # Correlated NULL show IDs refer to the same historical station chart.
        with_show = votes.filter(ai_status="approved", chart_show__isnull=False)
        duplicates = with_show.filter(Exists(prior.filter(chart_show_id=OuterRef("chart_show_id")))).update(ai_status="duplicate")
        return duplicates + votes.filter(ai_status="approved", chart_show__isnull=True).filter(
            Exists(prior.filter(chart_show__isnull=True))).update(ai_status="duplicate")
    return votes.filter(ai_status="approved").filter(Exists(prior)).update(ai_status="duplicate")


def map_confirmed_receipts(target, name, candidates):
    """Cover historical submissions without a placeholder, including misassigned keys."""
    keys = {match_key for match_key, raw in candidates if confirmed_name(raw) == name}
    if not keys:
        return 0
    existing = MatchKeyMapping.objects.filter(station=STATION, match_key__in=keys)
    keys.difference_update(existing.filter(cleaned_song=target).values_list("match_key", flat=True))
    if not keys:
        return 0
    # Match keys own historical totals. A mixed key cannot be redirected wholesale.
    history = RawVote.objects.filter(station=STATION, match_key__in=keys)
    for match_key, raw in history.order_by().values_list("match_key", "raw_input").distinct():
        if confirmed_name(raw) != name:
            keys.discard(match_key)
    if not keys:
        return 0
    # Imported historical totals can have no surviving listener receipts. Never
    # move those totals away from a different recording on text evidence alone.
    receipts = history.filter(match_key=OuterRef("match_key"), vote_date=OuterRef("date")).filter(
        Q(chart_show__isnull=True) | Q(chart_show__kind="legacy"),
    ).order_by().values("match_key").annotate(n=Count("pk")).values("n")
    tallies = RawSongTally.objects.filter(station=STATION, match_key__in=keys)
    keys.difference_update(tallies.exclude(count=Coalesce(Subquery(receipts), 0)).values_list("match_key", flat=True))
    retargeted = existing.filter(match_key__in=keys).update(cleaned_song=target, is_auto_mapped=True)
    missing = keys - set(existing.values_list("match_key", flat=True))
    counts = dict(tallies.filter(match_key__in=missing).order_by().values("match_key").annotate(
        n=Sum("count")).values_list("match_key", "n"))
    MatchKeyMapping.objects.bulk_create([
        MatchKeyMapping(station=STATION, cleaned_song=target, match_key=k, vote_count=counts.get(k, 0),
                        sample_display_name=target.canonical_name, is_auto_mapped=True) for k in missing
    ])
    return retargeted + len(missing)


@transaction.atomic
def reconcile_group(station, name, members, candidates, *, preferred=None):
    lock_review(station)
    peers = catalogue_stations(station)
    local = CleanedSong.objects.filter(station=station)
    songs = [s for s in CleanedSong.objects.filter(pk__in=members, station__in=peers).order_by("pk")
             if (preferred is not None or identity(s, station) == name) and (s.status == "verified" or (s.status in ("pending", "unidentified") and s.station == station))]
    network = name in NETWORK_RECORDINGS
    named = station == STATION and name in CONFIRMED
    national_yadeuka = station == NATIONAL_FM and name == NATIONAL_YADEUKA
    if national_yadeuka:
        target = national_yadeuka_target(songs, local)
    elif network:
        owner = STATION if STATION in peers else min(peers)
        target = canonical(CleanedSong.objects.filter(station__in=peers), name, owner)
    elif named:
        target = canonical(local, name)
    else:
        verified = [s for s in songs if s.status == "verified"]
        if len(songs) < 2 or not verified:
            return {}
        if station == STATION and name == tuple(map(compact, MUDODODO)):
            target = canonical(local, MUDODODO)
        else:
            target = next(s for s in verified if s.pk == preferred)
    sources = {s.pk for s in songs if s.pk != target.pk}
    aliases = StationRecordingRedirect.objects.filter(station=station)
    aliases.filter(source=target).delete()
    linked = set(aliases.filter(source_id__in=sources, target=target).values_list("source_id", flat=True))
    for source_id in sorted(sources - linked):
        aliases.update_or_create(station=station, source_id=source_id, defaults={"target": target})
    aliases.filter(target_id__in=sources).update(target=target)
    mappings = MatchKeyMapping.objects.filter(station=station, cleaned_song_id__in=sources)
    LearnedAlias.objects.filter(station=station, recording_id__in=sources).update(recording=target)
    moved = mappings.update(cleaned_song=target)
    # Transfer shortlist membership only within the receiving station’s edition.
    # The FK on a published chart entry and its recorded name/count are untouched.
    entries = EditionCandidate.objects.filter(edition__station=station, song_id__in=sources)
    editions = list(entries.order_by().values_list("edition_id", flat=True).distinct())
    EditionCandidate.objects.bulk_create([EditionCandidate(edition_id=e, song=target) for e in editions],
                                        ignore_conflicts=True)
    entries.delete()
    local.filter(pk__in=sources, status__in=("pending", "unidentified")).update(status="rejected")
    if named:
        # Include old targets in reconciliation when a confirmed phrase corrects a wrong mapping.
        review_keys = {k for k, raw in candidates if confirmed_name(raw) == name}
        old_targets = set(MatchKeyMapping.objects.filter(station=station, match_key__in=review_keys)
                          .exclude(cleaned_song=target).values_list("cleaned_song_id", flat=True))
        moved += map_confirmed_receipts(target, name, candidates)
    else:
        old_targets = set()
    keys = MatchKeyMapping.objects.filter(station=station, cleaned_song=target).values("match_key")
    votes = RawVote.objects.filter(station=station, match_key__in=keys, ai_status="review")
    if network or national_yadeuka:
        votes = votes.none()  # These rules apply to selected listener receipts below.
    elif not named:
        # Only approve a generic recording when the entire listener expression
        # supplies its artist and title; ambiguous title-only ballots use normal review.
        allowed = [raw for raw in votes.order_by().values_list("raw_input", flat=True).distinct()
                   if compact(raw.replace(" - ", " ")) in {compact(target.artist + target.title),
                                                           compact(target.title + target.artist)}]
        votes = votes.filter(raw_input__in=allowed)
    remaining_before = votes.count()
    duplicates = repeat_approvals(target, station) if moved or sources - linked else 0
    approved = approve_reviewed_group(votes, station, target) if remaining_before else 0
    remaining = votes.count() if remaining_before else 0
    duplicates += remaining_before - approved - remaining
    result = {"target_id": target.pk, "redirects": len(sources-linked), "mappings": moved,
              "approved": approved, "duplicates": duplicates, "remaining_review": remaining,
              "editions": len(editions)}
    if named:
        spellings = {raw for _, raw in candidates if confirmed_name(raw) == name}
        result["unmapped_review"] = RawVote.objects.filter(
            station=station, ai_status="review", raw_input__in=spellings,
        ).exclude(match_key__in=keys).count()
    if any((sources - linked, moved, approved, duplicates, editions)):
        rebuild_tallies(station, song_ids={target.pk, *sources, *old_targets})
        ReviewAudit.objects.create(station=station, action="canonical_recording", details=result)
    if network or national_yadeuka:
        result.update(reconcile_title_votes(station, name, target))
        result["duplicates"] += duplicates
    return result


@transaction.atomic
def reconcile_mudododo():
    """Assign the selected review receipts. A historical key can also own unrelated ballots."""
    lock_review(STATION)
    target = canonical(CleanedSong.objects.filter(station=STATION), MUDODODO)
    return reconcile_title_votes(STATION, MUDODODO, target)


def reconcile_title_votes(station, name, target):
    StationRecordingRedirect.objects.filter(station=station, source=target).delete()
    if name == NATIONAL_YADEUKA:
        expression = Q(raw_input__iregex=NATIONAL_YADEUKA_PATTERN)
    elif name == DAKA:
        expression = Q(raw_input__iregex=DAKA_PATTERN) & ~Q(raw_input__icontains="ndakainamatira")
    elif name == NDAKAINAMATIRA:
        expression = Q(raw_input__icontains="ndakainamatira")
    else:
        expression = Q(raw_input__icontains=MUDODODO[1]) & ~Q(raw_input__icontains="ndakainamatira") & ~Q(raw_input__iregex=DAKA_PATTERN)
    matched = RawVote.objects.filter(expression, station=station)
    queue = matched.filter(ai_status="review")
    receipts = matched.filter(ai_status__in=("review", "legacy", "approved", "duplicate")) if name in NETWORK_RECORDINGS or name == NATIONAL_YADEUKA else queue
    assigned_keys = MatchKeyMapping.objects.filter(station=station, cleaned_song=target).values("match_key")
    unassigned = receipts.exclude(match_key__in=assigned_keys)
    historical = unassigned.exclude(ai_status="review").count()
    before = queue.count()
    changed = set()
    changed_keys = set()
    for old_key in list(unassigned.order_by().values_list("match_key", flat=True).distinct()):
        group = receipts.filter(match_key=old_key)
        mapping = MatchKeyMapping.objects.filter(station=station, match_key=old_key).select_related("cleaned_song").first()
        if mapping and mapping.cleaned_song_id == target.pk:
            continue
        changed_keys.add(old_key)
        if mapping:
            changed.add(mapping.cleaned_song_id)
        history = RawVote.objects.filter(station=station, match_key=old_key)
        if not history.exclude(expression).exists() and can_assign_key(
            RawVote(station=station, match_key=old_key), mapping
        ):
            MatchKeyMapping.objects.update_or_create(station=station, match_key=old_key,
                defaults={"cleaned_song": target, "sample_display_name": target.canonical_name, "is_auto_mapped": True})
            continue
        # Move only the selected receipts off a mixed/protected key. This internal
        # key has no "::" separator and cannot be produced by listener input.
        key = f"station-confirmed/{target.pk}"
        MatchKeyMapping.objects.get_or_create(station=station, match_key=key, cleaned_song=target,
                                              defaults={"sample_display_name": target.canonical_name})
        days = group.filter(Q(chart_show__isnull=True) | Q(chart_show__kind="legacy")).order_by().values(
            "vote_date").annotate(n=Count("pk"))
        for day in days:
            prior = RawSongTally.objects.filter(station=station, match_key=old_key, date=day["vote_date"]).first()
            if prior and prior.count:
                n = min(prior.count, day["n"])
                RawSongTally.objects.filter(pk=prior.pk).update(count=F("count") - n)
                tally, _ = RawSongTally.objects.get_or_create(station=station, match_key=key, date=day["vote_date"],
                                                             defaults={"display_name": target.canonical_name})
                RawSongTally.objects.filter(pk=tally.pk).update(count=F("count") + n)
        group.update(match_key=key)
        changed_keys.add(key)
    for match_key in changed_keys:
        total = RawSongTally.objects.filter(station=station, match_key=match_key).aggregate(n=Sum("count"))["n"]
        MatchKeyMapping.objects.filter(station=station, match_key=match_key).update(vote_count=total or 0)
    repeats = repeat_approvals(target, station) if historical else 0
    approved = approve_reviewed_group(queue, station, target) if before else 0
    remaining = queue.count()
    result = {"target_id": target.pk, "examined": before, "approved": approved,
              "duplicates": repeats + before - approved - remaining, "remaining_review": remaining,
              "historical_reassigned": historical, "unmapped": receipts.exclude(match_key__in=assigned_keys).count()}
    if changed_keys or before != remaining:
        rebuild_tallies(station, song_ids=changed | {target.pk})
        CleanedSong.objects.filter(station=station, pk__in=changed, status__in=("pending", "unidentified"),
                                   match_keys__isnull=True, candidate_editions__isnull=True).update(status="rejected")
        ReviewAudit.objects.create(station=station, action="canonical_recording", details=result)
    return result


def reconcile_recordings(station=STATION):
    results = {MUDODODO[1]: reconcile_mudododo()} if station == STATION else {}
    scoped = {STATION: CONFIRMED, NATIONAL_FM: (NATIONAL_YADEUKA,)}.get(station, ())
    confirmed = (*NETWORK_RECORDINGS, *scoped)
    candidates = list(RawVote.objects.filter(station=station, ai_status="review").order_by()
                      .values_list("match_key", "raw_input").distinct())
    rows = CleanedSong.objects.filter(Q(station__in=catalogue_stations(station), status="verified") |
                                     Q(station=station, status__in=("pending", "unidentified")))
    named_members = defaultdict(list)
    for song in rows.only("artist", "title"):
        name = identity(song, station)
        if name in confirmed:
            named_members[name].append(song.pk)
    for name in confirmed:
        members = named_members[name]
        results[name[1]] = reconcile_group(station, name, members, candidates)
    totals = reconcile_ordinary(station, rows, confirmed, candidates)
    visible = Counter(identity(song, station) for song in verified_songs(station).only("artist", "title"))
    for name in confirmed:
        results[name[1]]["visible_recordings"] = visible[name]
    return results, dict(totals)


@transaction.atomic
def reconcile_ordinary(station, rows, confirmed, candidates):
    # All uniqueness decisions and subsequent moves use the same locked catalogue.
    lock_review(station)
    CleanedSong.objects.filter(station=station, status="unidentified").update(status="pending")
    groups, unknown, reserved = defaultdict(list), [], []
    redirects = dict(StationRecordingRedirect.objects.filter(station=station).values_list("source_id", "target_id"))
    mapped = set(MatchKeyMapping.objects.filter(station=station).values_list("cleaned_song_id", flat=True))
    listed = set(EditionCandidate.objects.filter(edition__station=station).values_list("song_id", flat=True))
    for song in rows.only("artist", "title", "status", "station", "spotify_track_id").order_by("pk"):
        name = identity(song, station)
        if name in confirmed:
            reserved.append(song)
            continue
        if not name or compact(song.artist) in ("unknown", "unknownartist", "variousartists"):
            if compact(song.artist) != "variousartists":
                unknown.append(song)
        else:
            groups[name].append(song)
    totals = Counter()
    for songs in recording_groups(groups, unknown, reserved):
        if len(songs) < 2 or len({s.spotify_track_id for s in songs if s.spotify_track_id}) > 1:
            continue
        verified = [s for s in songs if s.status == "verified" and
                    compact(s.artist) not in ("", "unknown", "unknownartist") and s.pk not in redirects]
        if not verified:
            # New-song spellings share one review row. Keep the individual
            # receipts pending for the independent-listener rule.
            if all(s.station == station and s.status in ("pending", "unidentified") for s in songs):
                totals.update(merge_pending_rows(station, songs))
            continue

        def priority(song):
            documented = documented_spelling(song)
            official = documented and (song.artist.casefold(), song.title.casefold()) == tuple(x.casefold() for x in documented)
            return (bool(documented and not official), song.pk not in listed, song.pk not in mapped,
                    song.station != station, song.pk)
        target = min(verified, key=priority)
        sources = [s for s in songs if s != target and redirects.get(s.pk, target.pk) == target.pk]
        # A pending row can carry imported totals or a prior human decision.
        # A spelling resemblance alone cannot transfer that history.
        sources = [s for s in sources if s.status == "verified" or movable_pending(station, {s.pk})]
        # Identical copies owned by different stations already display as one.
        # If the referenced ID is a foreign copy, any preferred local copy must
        # be redirected too so directory_for() and the chart return the same ID.
        if all(s.status == "verified" and (s.artist.casefold(), s.title.casefold()) ==
               (target.artist.casefold(), target.title.casefold()) for s in sources):
            default = min(verified, key=lambda s: (s.station != station, s.pk))
            if (target == default and len({s.station for s in [target, *sources]}) == len(sources) + 1
                    and all(s.pk not in listed and s.pk not in mapped for s in sources)):
                continue
        if not any(redirects.get(s.pk) != target.pk or s.pk in mapped or s.pk in listed or
                   s.status != "verified" for s in sources):
            continue
        result = reconcile_group(station, identity(target, station), [target.pk, *(s.pk for s in sources)],
                                 candidates, preferred=target.pk)
        totals.update({k: v for k, v in result.items() if k != "target_id"})
        totals["referenced_copies_merged"] += sum(s.pk in mapped or s.pk in listed for s in sources)
    hidden = StationRecordingRedirect.objects.filter(station=station).values("source_id")
    totals["redirected_chart_keys_after"] = MatchKeyMapping.objects.filter(
        station=station, cleaned_song_id__in=hidden).count()
    totals["redirected_shortlist_rows_after"] = EditionCandidate.objects.filter(
        edition__station=station, song_id__in=hidden).count()
    return totals


def movable_pending(station, ids):
    rows = CleanedSong.objects.filter(pk__in=ids)
    if (rows.filter(candidate_editions__isnull=False).exists() or
            MatchKeyMapping.objects.filter(cleaned_song_id__in=ids).exclude(station=station).exists() or
            ReviewAudit.objects.filter(station=station, actor__isnull=False, details__before__id__in=list(ids)).exists()):
        return False
    mappings = MatchKeyMapping.objects.filter(station=station, cleaned_song_id__in=ids).select_related("cleaned_song")
    return all(can_assign_key(RawVote(station=station, match_key=m.match_key), m) for m in mappings)


def merge_pending_rows(station, songs):
    ids = {s.pk for s in songs}
    if not movable_pending(station, ids):
        return {}
    rows = CleanedSong.objects.filter(pk__in=ids)
    target = min(songs, key=lambda s: (s.status != "pending", s.pk))
    sources = ids - {target.pk}
    moved = MatchKeyMapping.objects.filter(station=station, cleaned_song_id__in=sources).update(cleaned_song=target)
    rows.filter(pk__in=sources).update(status="rejected", auto_review_reason="duplicate_pending")
    rows.filter(pk=target.pk, status="unidentified").update(status="pending")
    ReviewAudit.objects.create(station=station, action="consolidate_pending", details={
        "target_id": target.pk, "source_ids": sorted(sources), "mappings": moved,
    })
    return {"pending_copies_merged": len(sources)}
