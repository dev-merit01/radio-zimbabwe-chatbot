"""Transparent weighted chart scores; the underlying listener vote never changes."""
from apps.voting.models import StationVotingConfig


def station_multiplier(station):
    if station == "video_top_50":
        return 1
    return StationVotingConfig.objects.filter(station=station).values_list(
        "vote_multiplier", flat=True
    ).first() or 1


def score_for_votes(votes, multiplier):
    return int(votes) * int(multiplier)
