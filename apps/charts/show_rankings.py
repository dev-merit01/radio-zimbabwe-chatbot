"""Show-specific counts from individually approved votes, not station-wide tallies."""
from collections import Counter, defaultdict

from django.db.models import Case, Count, F, OuterRef, Value, When, Q, Subquery

from apps.voting.edition_policy import eligible_votes
from apps.voting.presentation import music_name
from apps.voting.shared_catalogue import catalogue_stations
from apps.voting.models import (
    CleanedSong, MatchKeyMapping, RawVote,
)


def recording_aliases(show, votes, bonuses):
    """Only collapse matching artist and title labels among eligible songs."""
    eligible_ids = Q(pk__in=votes.order_by().values("song_id"))
    if show.station == "power_fm" and show.code == "PFM50" and show.kind == "year_end":
        eligible_ids |= Q(pk__in=bonuses)
    songs = CleanedSong.objects.filter(eligible_ids)
    groups = defaultdict(list)
    for pk, station, artist, title in songs.order_by("pk").values_list("pk", "station", "artist", "title"):
        key = music_name(artist), music_name(title)
        if all(key):
            groups[key].append((pk, station))
    aliases = {}
    for members in groups.values():
        if len(members) < 2:
            continue
        # Keep an adjusted recording stable, then prefer the local catalogue.
        target, _ = min(members, key=lambda item: (
            item[0] not in bonuses, item[1] != show.station, item[0]
        ))
        for pk, _ in members:
            if pk != target:
                aliases[pk] = target
    return aliases


def counts_for_show(show, start, end, *, closed_at=None):
    return show_totals(show, start, end, closed_at=closed_at)[0]


def show_totals(show, start, end, *, closed_at=None):
    """Verified song totals, deduplicated per listener/day/song within a show.

    Match keys remain station-level so the same OpenAI-reviewed aliases work
    across programmes, but only RawVote rows linked to this show are counted.
    """
    from apps.voting.video_countdown import STATION
    from apps.voting.models import VideoDelivery
    if show.station == STATION:
        ballots = VideoDelivery.objects.filter(vote__chart_show=show, vote__ai_status="approved", nominee__isnull=False,
                                              vote__vote_date__range=(start, end))
        if closed_at:
            ballots = ballots.filter(vote__receipt__received_at__lt=closed_at)
        return dict(ballots.values("nominee__song_id").annotate(n=Count("pk")).values_list("nominee__song_id", "n")), {}
    bonuses = edition_bonuses(show, start, end)
    if show.kind == "legacy":
        from django.db.models import Sum
        from apps.voting.models import CleanedSongTally
        return dict(
            CleanedSongTally.objects.filter(
                station=show.station, date__range=(start, end),
                cleaned_song__station__in=catalogue_stations(show.station),
                cleaned_song__status="verified",
            ).values("cleaned_song_id").annotate(n=Sum("count"))
            .values_list("cleaned_song_id", "n")
        ), bonuses
    mapping = MatchKeyMapping.objects.filter(
        station=show.station, match_key=OuterRef("match_key"),
        cleaned_song__station__in=catalogue_stations(show.station),
        cleaned_song__status="verified",
    ).order_by()
    votes = RawVote.objects.filter(
        chart_show=show, station=show.station,
        vote_date__range=(start, end),
        ai_status__in=("approved", "legacy"),
    ).annotate(song_id=Subquery(mapping.values("cleaned_song_id")[:1]))
    if closed_at is not None:
        votes = votes.filter(
            Q(receipt__received_at__lt=closed_at) |
            Q(receipt__isnull=True, created_at__lt=closed_at)
        )
    votes = votes.filter(song_id__isnull=False)
    votes = eligible_votes(votes, OuterRef("song_id"))
    # Apply blocks and candidate lists to original IDs, then count distinct
    # listeners across all IDs for the recording before imposing chart size.
    aliases = recording_aliases(show, votes, bonuses)
    recording = F("song_id")
    if aliases:
        recording = Case(
            *(When(song_id=pk, then=Value(target)) for pk, target in aliases.items()),
            default=F("song_id"), output_field=CleanedSong._meta.pk,
        )
        for pk, target in aliases.items():
            if pk in bonuses:
                bonuses[target] = bonuses.get(target, 0) + bonuses.pop(pk)
    votes = votes.annotate(recording_id=recording)
    from apps.voting.station_vote_policy import voting_rules_for_station
    if voting_rules_for_station(show.station)["allow_repeat_song"]:
        rows = votes.order_by().values("recording_id").annotate(n=Count("id"))
    else:
        # A typo can arrive before the first AI job completes. Defend against
        # equivalent aliases from the same voter counting twice in one day.
        rows = votes.order_by().values("recording_id", "vote_date").annotate(
            n=Count("user_id", distinct=True)
        )
    result = Counter()
    for row in rows.iterator(chunk_size=500):
        result[row["recording_id"]] += row["n"]
    if show.station == "power_fm" and show.code == "PFM50" and show.kind == "year_end":
        # A carried recording starts at zero listener votes until its first ballot.
        for song_id in bonuses:
            result.setdefault(song_id, 0)
    return dict(result), bonuses


def edition_bonuses(show, start, end):
    from apps.voting.models import EditionScoreAdjustment
    return dict(EditionScoreAdjustment.objects.filter(
        chart_show=show, period_start=start, applied_on__lte=end,
    ).values_list("cleaned_song_id", "bonus_points"))


def ranked_songs(show, start, end, limit=50, *, counts=None, bonuses=None, multiplier=None):
    from apps.charts.multiplier import station_multiplier
    if counts is None:
        counts, adjusted = show_totals(show, start, end)
        if bonuses is None:
            bonuses = adjusted
    if bonuses is None:
        bonuses = edition_bonuses(show, start, end)
    if multiplier is None:
        multiplier = station_multiplier(show.station) if bonuses else 1
    songs = CleanedSong.objects.filter(
        pk__in=counts.keys(), station__in=catalogue_stations(show.station), status="verified"
    )
    from apps.voting.video_countdown import STATION
    if show.station == STATION:
        from apps.voting.models import VideoDelivery
        supporters = dict(VideoDelivery.objects.filter(vote__chart_show=show, vote__ai_status="approved", nominee__isnull=False,
                                              vote__vote_date__range=(start, end))
                          .values("nominee__song_id").annotate(n=Count("vote__voter_fingerprint", distinct=True))
                          .values_list("nominee__song_id", "n"))
        return sorted(((song, counts[song.pk]) for song in songs),
                      key=lambda row: (-row[1], -supporters.get(row[0].pk, 0), row[0].canonical_name.casefold(), row[0].pk))[:limit]
    return sorted(
        ((song, counts[song.pk]) for song in songs if counts.get(song.pk) or bonuses.get(song.pk)),
        key=lambda row: (-(row[1] * multiplier + bonuses.get(row[0].pk, 0)), row[0].canonical_name.casefold(), row[0].pk),
    )[:limit]
