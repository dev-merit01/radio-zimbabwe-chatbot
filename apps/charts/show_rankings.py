"""Show-specific counts from individually approved votes, not station-wide tallies."""
from collections import Counter

from django.db.models import Count, OuterRef, Q, Subquery

from apps.voting.edition_policy import eligible_votes
from apps.voting.shared_catalogue import catalogue_stations
from apps.voting.models import (
    CleanedSong, MatchKeyMapping, RawVote,
)


def counts_for_show(show, start, end, *, closed_at=None):
    """Verified song totals, deduplicated per listener/day/song within a show.

    Match keys remain station-level so the same OpenAI-reviewed aliases work
    across programmes, but only RawVote rows linked to this show are counted.
    """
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
        )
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
    from apps.voting.station_vote_policy import voting_rules_for_station
    if voting_rules_for_station(show.station)["allow_repeat_song"]:
        rows = votes.order_by().values("song_id").annotate(n=Count("id"))
    else:
        # A typo can arrive before the first AI job completes. Defend against
        # equivalent aliases from the same voter counting twice in one day.
        rows = votes.order_by().values("song_id", "vote_date").annotate(
            n=Count("user_id", distinct=True)
        )
    result = Counter()
    for row in rows.iterator(chunk_size=500):
        result[row["song_id"]] += row["n"]
    return dict(result)


def edition_bonuses(show, start, end):
    from apps.voting.models import EditionScoreAdjustment
    return dict(EditionScoreAdjustment.objects.filter(
        chart_show=show, period_start=start, applied_on__lte=end,
    ).values_list("cleaned_song_id", "bonus_points"))


def ranked_songs(show, start, end, limit=50, *, counts=None, bonuses=None, multiplier=None):
    from apps.charts.multiplier import station_multiplier
    if bonuses is None:
        bonuses = edition_bonuses(show, start, end)
    if multiplier is None:
        multiplier = station_multiplier(show.station) if bonuses else 1
    if counts is None:
        counts = counts_for_show(show, start, end)
    songs = CleanedSong.objects.filter(
        pk__in=counts.keys(), station__in=catalogue_stations(show.station), status="verified"
    )
    return sorted(
        ((song, counts[song.pk]) for song in songs if counts.get(song.pk)),
        key=lambda row: (-(row[1] * multiplier + bonuses.get(row[0].pk, 0)), row[0].canonical_name.casefold(), row[0].pk),
    )[:limit]
