"""Apply edition eligibility at receipt time, including delayed processing."""
from django.db.models import Exists, OuterRef, Q
from django.db.models.functions import Coalesce

from .song_blocks import with_block_status
from .models import EditionCandidate, EligibleEdition


def eligible_votes(votes, song):
    votes = votes.alias(eligibility_moment=Coalesce("receipt__received_at", "created_at"))
    period = dict(chart_show_id=OuterRef("chart_show_id"), station=OuterRef("station"),
                  status="locked", voting_start__lte=OuterRef("vote_date"),
                  voting_end__gte=OuterRef("vote_date"))
    prospective = EligibleEdition.objects.filter(
        **period, eligible_from__lte=OuterRef("eligibility_moment")
    )
    candidates = EditionCandidate.objects.filter(
        **{"edition__" + key: value for key, value in period.items()}, song_id=song
    ).filter(Q(edition__eligible_from__isnull=True) |
             Q(edition__eligible_from__lte=OuterRef("eligibility_moment")))
    return with_block_status(votes, song).filter(station_blocked=False).filter(
        (Q(chart_show__eligibility_enforced=False) & ~Exists(prospective)) | Exists(candidates)
    )


def candidate_ids_for_vote(vote):
    """None means unrestricted. An empty queryset means no eligible candidates."""
    if not vote.chart_show_id:
        return None
    moment = vote.receipt.received_at if vote.receipt_id else vote.created_at
    editions = EligibleEdition.objects.filter(
        station=vote.station, chart_show_id=vote.chart_show_id, status="locked",
        voting_start__lte=vote.vote_date, voting_end__gte=vote.vote_date,
    )
    active = Q(eligible_from__lte=moment)
    if vote.chart_show.eligibility_enforced:
        active |= Q(eligible_from__isnull=True)
    ids = list(editions.filter(active).values_list("pk", flat=True)[:2])
    if not ids and not vote.chart_show.eligibility_enforced:
        return None
    return EditionCandidate.objects.filter(edition_id__in=ids if len(ids) == 1 else []).values("song_id")
