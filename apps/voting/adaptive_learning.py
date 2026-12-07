"""Exact reuse of staff decisions. All counts still derive from accepted vote rows."""
import logging

from django.conf import settings
from django.core.cache import cache
from django.db import transaction
from django.db.models import Count, Exists, F, OuterRef, Q, Subquery, Sum
from django.db.models.functions import Coalesce

from .catalogue_matching import normalise, variants
from .models import (
    CleanedSong, EditionCandidate, EligibleEdition, MatchKeyMapping, RawSongTally,
    RawVote, ReviewAudit, SongAlias, WeeklyChart,
)
from .presentation import music_name
from .services import parse_vote_input
from .shared_catalogue import catalogue_stations, lock_catalogue
from .station_vote_policy import voting_rules_for_station

logger = logging.getLogger(__name__)


def expression(text):
    parts = parse_vote_input(text)
    return [normalise(part) for part in parts] if parts else None


def remember_reviewed_votes(votes, target, actor, *, edited_from=None):
    for raw in votes.order_by("raw_input").values_list("raw_input", flat=True).distinct()[:100]:
        key = normalise(raw)
        parts = expression(raw)
        if not key or len(key) > 512 or not parts or (edited_from and parts != edited_from):
            continue
        alias, _ = SongAlias.objects.get_or_create(
            station=target.station, song=target, kind="full", normalised=key,
            defaults={"value": raw, "source": "reviewer"},
        )
        alias.is_approved = True
        alias.source = "reviewer"
        # Punctuation can move the artist/title boundary while producing the
        # same search key. A collision must not broaden the original approval.
        if actor and actor.is_authenticated and expression(alias.value) == parts:
            alias.reviewed_identity = {"artist": target.artist, "title": target.title, "submission": parts}
        alias.save(update_fields=["is_approved", "source", "reviewed_identity"])


def aliases_for(vote, stations):
    return SongAlias.objects.filter(
        normalised=normalise(vote.raw_input), station__in=stations,
        station=F("song__station"), song__status="verified", kind="full", is_approved=True,
    )


def confirmed_station_copy(vote, stations, aliases):
    """Resolve an explicitly confirmed spelling to the receiving station's recording."""
    local = list(aliases.filter(station=vote.station, source="confirmed_recording").select_related("song")[:2])
    if len(local) != 1 or any(mark in vote.raw_input for mark in ("#", ";", "\n")):
        return None
    alias = local[0]
    song = alias.song
    expected = expression(alias.value)
    actual = expression(vote.raw_input)
    if not expected or not actual or alias.reviewed_identity != {
        "artist": song.artist, "title": song.title, "submission": expected,
    }:
        return None
    if actual != expected and actual != ["", normalise(alias.value)]:
        return None
    if variants(vote.raw_input) != variants(song.title):
        return None

    copies = CleanedSong.objects.filter(
        station__in=stations, status="verified", artist__iexact=song.artist, title__iexact=song.title,
    )
    # Two local IDs would split the count. Also defer when this station already
    # counts votes against a different station's copy of the recording.
    others = copies.exclude(pk=song.pk)
    if others.filter(station=vote.station).exists() or MatchKeyMapping.objects.filter(
        station=vote.station, cleaned_song__in=others,
    ).exists():
        return None
    if aliases.exclude(song__in=copies).exists() or SongAlias.objects.filter(
        station__in=stations, station=F("song__station"), is_approved=True, song__status="verified",
        kind="title", normalised=normalise(song.title),
    ).exclude(song__in=copies).exists():
        return None
    return song


def trusted_target(vote, stations):
    aliases = aliases_for(vote, stations)
    if aliases.filter(source="confirmed_recording").exists():
        return confirmed_station_copy(vote, stations, aliases)
    rows = list(aliases.select_related("song")[:2])
    if len(rows) != 1:
        return None
    alias = rows[0]
    song = alias.song
    parts = expression(vote.raw_input)
    if alias.source == "catalogue_history":
        # Assisted review is bound to the exact listener wording and to the
        # same show having already counted this verified recording.
        if alias.value.strip().casefold() != vote.raw_input.strip().casefold():
            return None
        prior = RawVote.objects.filter(
            station=vote.station, chart_show_id=vote.chart_show_id, ai_status="approved",
        )
        mappings = MatchKeyMapping.objects.filter(station=vote.station)
        if not prior.filter(match_key__in=mappings.filter(cleaned_song=song).values("match_key")).exists():
            return None
        competing = mappings.exclude(cleaned_song=song).values("match_key")
        if prior.filter(raw_input__iexact=vote.raw_input, match_key__in=competing).exists():
            return None
    if (not parts or alias.source not in ("reviewer", "catalogue_history") or
            alias.reviewed_identity != {"artist": song.artist, "title": song.title, "submission": parts} or
            variants(parts[1]) != variants(song.title)):
        return None
    # Search the entire broadcaster directory for a competing literal reading.
    # This also catches a new recording added after the human confirmation.
    artist, title = parts
    identity = (normalise(song.artist), normalise(song.title))
    # An ASCII spelling with the same normalised reading contains at least
    # one intact token from the input or canonical title. Non-ASCII text is
    # included separately because Unicode folding can change those tokens.
    tokens = [max(value.split(), key=len) for value in (title, identity[1]) if value]
    possible = Q(artist__regex=r"[^ -~]") | Q(title__regex=r"[^ -~]")
    for token in tokens:
        possible |= Q(artist__icontains=token) | Q(title__icontains=token)
    recordings = CleanedSong.objects.filter(
        possible, station__in=stations, status="verified",
    ).exclude(pk=song.pk).order_by().values_list("artist", "title")
    for other_artist, other_title in recordings.iterator():
        name, track = normalise(other_artist), normalise(other_title)
        if ((not artist and (track == identity[1] or title in (track, f"{name} {track}", f"{track} {name}")))
                or (artist and (artist, title) in ((name, track), (track, name)))
                or (name, track) == identity):
            return None
    if SongAlias.objects.filter(
        station__in=stations, station=F("song__station"),
        song__status="verified", is_approved=True, normalised=title, kind="title",
    ).exclude(song=song).exists():
        return None
    return song


def literal_catalogue_target(vote, stations):
    """Require a complete artist/title reading in the original listener text."""
    if any(delimiter in vote.raw_input for delimiter in ("#", ";", "\n")):
        return None
    # Listeners use underscores as spaces on station voting phones.
    parts = expression(vote.raw_input.replace("_", " "))
    if not parts or not parts[1] or parts[0] == "unknown artist":
        return None
    artist, title = parts
    phrase = f"{artist} {title}" if artist else title
    # Every complete reading contains this token. Include Unicode rows because
    # case and accent folding can produce a match without a literal substring.
    token = max(phrase.split(), key=len)
    possible = (Q(artist__icontains=token) | Q(title__icontains=token)
                | Q(artist__regex=r"[^ -~]") | Q(title__regex=r"[^ -~]"))
    songs = CleanedSong.objects.filter(possible, station__in=stations, status="verified")
    candidates = []
    for song in songs.only("id", "station", "artist", "title").order_by().iterator():
        name, track = normalise(song.artist.replace("_", " ")), normalise(song.title.replace("_", " "))
        if not artist and title == track:
            # Could be a title-only vote for another recording.
            return None
        if not name or not track or name == "unknown artist":
            continue
        if artist:
            matches = (artist, title) in ((name, track), (track, name))
        else:
            matches = title in (f"{name} {track}", f"{track} {name}")
        if matches:
            candidates.append(song)
    if not candidates:
        return None
    # Only identical catalogue credits can be copies. Different partitions,
    # punctuation, versions or competing local IDs require staff review.
    identities = {(song.artist.casefold(), song.title.casefold()) for song in candidates}
    if len(identities) != 1:
        return None
    local = [song for song in candidates if song.station == vote.station]
    choices = local or candidates
    if len(choices) != 1:
        return None
    target = choices[0]
    # A newly added local copy must never split an existing station tally.
    if len(candidates) > 1 and MatchKeyMapping.objects.filter(
        station=vote.station, cleaned_song_id__in=[song.pk for song in candidates],
    ).exclude(cleaned_song=target).exists():
        return None
    if SongAlias.objects.filter(
        station__in=stations, station=F("song__station"), is_approved=True,
        song__status="verified",
    ).filter(Q(kind="full", normalised=normalise(vote.raw_input)) |
             Q(kind="title", normalised=normalise(target.title))).exclude(
        song_id__in=[song.pk for song in candidates],
    ).exists():
        return None
    return target


def allowed_in_edition(vote, target):
    show = vote.chart_show
    if show and (show.station != vote.station or show.is_archived):
        return False
    archives = WeeklyChart.objects.filter(
        station=vote.station, is_finalized=True,
        week_start__lte=vote.vote_date, week_end__gte=vote.vote_date,
    )
    scope = Q(chart_show=show)
    if not show or show.kind == "legacy":
        scope |= Q(chart_show__isnull=True) | Q(chart_show__kind="legacy")
    if archives.filter(scope).exists():
        return False
    if not show or not show.eligibility_enforced:
        return True
    editions = list(EligibleEdition.objects.filter(
        station=vote.station, chart_show=show, status="locked",
        voting_start__lte=vote.vote_date, voting_end__gte=vote.vote_date,
    ).values_list("pk", flat=True)[:2])
    return len(editions) == 1 and EditionCandidate.objects.filter(
        edition_id=editions[0], song=target,
    ).exists()


def already_counted(vote, target):
    policy = voting_rules_for_station(vote.station)
    if policy["allow_repeat_song"]:
        return False
    listener = Q(user_id=vote.user_id)
    if vote.voter_fingerprint:
        listener |= Q(voter_fingerprint=vote.voter_fingerprint)
    counted = RawVote.objects.filter(
        listener, station=vote.station, vote_date=vote.vote_date,
        ai_status__in=("approved", "legacy"),
    ).exclude(pk=vote.pk)
    if policy["repeat_scope"] == "show":
        counted = counted.filter(chart_show_id=vote.chart_show_id)
    keys = MatchKeyMapping.objects.filter(
        station=vote.station, cleaned_song__station__in=catalogue_stations(vote.station),
        cleaned_song__artist__iexact=target.artist, cleaned_song__title__iexact=target.title,
    )
    return counted.filter(Q(match_key=vote.match_key) | Q(match_key__in=keys.values("match_key"))).exists()


def approve_reviewed_group(votes, station, target):
    """Apply a group decision without re-counting a deferred duplicate."""
    if not settings.ADAPTIVE_VOTE_LEARNING:
        return votes.update(ai_status="approved")
    policy = voting_rules_for_station(station)
    if policy["allow_repeat_song"]:
        return votes.update(ai_status="approved")
    keys = MatchKeyMapping.objects.filter(station=station, cleaned_song=target)
    listener = Q(user_id=OuterRef("user_id")) | (
        ~Q(voter_fingerprint="") & Q(voter_fingerprint=OuterRef("voter_fingerprint"))
    )
    prior = RawVote.objects.filter(
        listener, station=station, vote_date=OuterRef("vote_date"),
        match_key__in=keys.values("match_key"),
    ).filter(
        Q(ai_status__in=("approved", "legacy")) |
        Q(pk__lt=OuterRef("pk"), pk__in=votes.order_by().values("pk"))
    )
    if policy["repeat_scope"] == "show":
        prior = prior.annotate(scope=Coalesce("chart_show_id", 0)).filter(
            scope=Coalesce(OuterRef("chart_show_id"), 0),
        )
    return votes.filter(~Exists(prior)).update(ai_status="approved")


def can_assign_key(vote, mapping):
    from .pipeline import unresolved_mapping

    if mapping and (mapping.cleaned_song.station != vote.station or not unresolved_mapping(mapping)):
        return False
    history = RawVote.objects.filter(station=vote.station, match_key=vote.match_key)
    if history.filter(ai_status__in=("legacy", "approved")).exists():
        return False
    # A legacy tally may contain imported votes without individual records.
    # Assigning the key would give those historical totals a new identity.
    receipt_count = history.filter(
        Q(chart_show__isnull=True) | Q(chart_show__kind="legacy"), vote_date=OuterRef("date"),
    ).order_by().values("vote_date").annotate(n=Count("id")).values("n")
    return not RawSongTally.objects.filter(
        station=vote.station, match_key=vote.match_key,
    ).exclude(count=Coalesce(Subquery(receipt_count), 0)).exists()


def hold_for_review(vote, reason):
    from .pipeline import record_matching_diagnostic

    if vote.ai_status == "awaiting":
        # Preserve the existing human review screen's match-key grouping.
        # Never create a verified mapping while deferring a decision.
        mappings = MatchKeyMapping.objects.filter(station=vote.station, match_key=vote.match_key)
        if not mappings.exists():
            local = CleanedSong.objects.filter(
                station=vote.station, canonical_name__iexact=vote.display_name,
            ).first()
            if local is None:
                local = CleanedSong.objects.create(
                    station=vote.station, canonical_name=vote.display_name,
                    artist=music_name(vote.artist_normalized), title=music_name(vote.song_normalized),
                    status="pending",
                )
            if local.status == "pending":
                mappings.create(station=vote.station, match_key=vote.match_key, cleaned_song=local,
                                sample_display_name=vote.display_name, is_auto_mapped=False)
        vote.ai_status = "review"
        vote.save(update_fields=["ai_status"])
        record_matching_diagnostic(vote, [], {}, method="human_confirmed",
                                   decision="review", reason=reason)
    return False


def apply_learned_vote(vote, expected_status):
    """True if applied, False for unsafe evidence, None if ordinary matching should run."""
    from .pipeline import lock_station, record_matching_diagnostic, update_song_tally

    if not settings.ADAPTIVE_VOTE_LEARNING or not settings.AI_ALL_VOTES:
        return None
    if expected_status != "review" and not aliases_for(
        vote, catalogue_stations(vote.station),
    ).filter(reviewed_identity__isnull=False).exists():
        return None
    with transaction.atomic():
        lock_catalogue(vote.station)
        lock_station(vote.station)
        current = RawVote.objects.select_for_update().get(pk=vote.pk, station=vote.station)
        if current.ai_status != expected_status:
            return current.ai_status == "approved"
        stations = catalogue_stations(current.station)
        method, reason = "human_confirmed", "reviewed_spelling"
        if expected_status == "review" and not aliases_for(current, stations).filter(
            reviewed_identity__isnull=False,
        ).exists():
            target = literal_catalogue_target(current, stations)
            if not target:
                return None
            method, reason = "verified_catalogue", "full_artist_and_title"
        else:
            target = trusted_target(current, stations)
            if not target:
                return hold_for_review(current, "ambiguous_or_stale_spelling")
            if aliases_for(current, stations).filter(song=target, source="catalogue_history").exists():
                method, reason = "catalogue_history", "reviewed_ballot_and_prior_show_count"
        if not allowed_in_edition(current, target):
            return hold_for_review(current, "edition_ineligible_or_archived")
        if already_counted(current, target):
            return hold_for_review(current, "listener_already_counted")
        legacy = not current.chart_show_id or current.chart_show.kind == "legacy"
        if legacy:
            # The legacy reconciler assumes its raw totals contain the same
            # population as its listener rows. Defer mixed-mode history.
            keys = MatchKeyMapping.objects.filter(station=current.station, cleaned_song=target)
            if RawVote.objects.filter(
                Q(match_key=current.match_key) | Q(match_key__in=keys.values("match_key")),
                station=current.station, vote_date=current.vote_date, chart_show__isnull=False,
            ).exclude(chart_show__kind="legacy").exists():
                return hold_for_review(current, "mixed_legacy_history")
        mapping = MatchKeyMapping.objects.select_related("cleaned_song").filter(
            station=current.station, match_key=current.match_key,
        ).first()
        previous_id = mapping.cleaned_song_id if mapping else None
        if previous_id != target.pk:
            if not can_assign_key(current, mapping):
                return hold_for_review(current, "protected_mapping_or_history")
            if mapping is None:
                mapping = MatchKeyMapping(station=current.station, match_key=current.match_key,
                                          sample_display_name=current.display_name)
            mapping.cleaned_song = target
            mapping.is_auto_mapped = True
        mapping.vote_count = RawSongTally.objects.filter(
            station=current.station, match_key=current.match_key,
        ).aggregate(n=Sum("count"))["n"] or 0
        mapping.save()
        current.ai_status = "approved"
        current.save(update_fields=["ai_status"])
        if legacy:
            update_song_tally(current.station, target.pk, current.vote_date)
        if previous_id and previous_id != target.pk:
            CleanedSong.objects.filter(
                pk=previous_id, status="pending", match_keys__isnull=True,
                candidate_editions__isnull=True,
            ).update(status="rejected")
        ReviewAudit.objects.create(station=current.station, action="auto_match", details={
            "method": method, "vote_id": current.pk,
            "song_id": target.pk, "from_song_id": previous_id,
        })
        record_matching_diagnostic(current, [], {}, method=method,
                                   decision="approved", reason=reason, matched_song=target)
        return True


def revisit_review_queue():
    if not settings.ADAPTIVE_VOTE_LEARNING or not settings.AI_ALL_VOTES:
        return
    # Across matching workers, examine at most one small page per interval.
    if not cache.add("airvote:adaptive:tick", 1, 30):
        return
    queue = RawVote.objects.filter(ai_status="review")
    cursor, ceiling = cache.get("airvote:adaptive:page") or (0, 0)
    if not ceiling:
        ceiling = queue.order_by("-pk").values_list("pk", flat=True).first() or 0
    page = list(queue.filter(pk__gt=cursor, pk__lte=ceiling).order_by("pk")[:12])
    approved = 0
    for vote in page:
        try:
            if apply_learned_vote(vote, "review"):
                approved += 1
        except Exception:
            logger.exception("Adaptive review deferred for vote_id=%s", vote.pk)
    if page:
        logger.info("Adaptive review sweep examined=%d approved=%d", len(page), approved)
    next_page = (page[-1].pk, ceiling) if len(page) == 12 else (0, 0)
    cache.set("airvote:adaptive:page", next_page, None)
