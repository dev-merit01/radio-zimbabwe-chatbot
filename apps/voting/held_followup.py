"""Receipt-level reconciliation and conservative second review for RZIM50."""
from collections import Counter
from datetime import date
import re

from django.db.models import OuterRef, Subquery
from django.utils import timezone

from apps.charts.multiplier import station_multiplier
from apps.charts.periods import campaign_local_dates
from apps.charts.show_rankings import edition_bonuses, recording_aliases, show_totals
from .edition_policy import eligible_votes
from .held_recovery import STATION, assess
from .held_song_match import CODE, words
from .models import CleanedSong, MatchKeyMapping, RawVote, ReviewAudit
from .shared_catalogue import catalogue_stations
from .station_vote_policy import voting_rules_for_station

TITLES = {"hatina nharo", "chaitemura chadzipwa", "mabhebhimusadero"}
NAMED_SHOW = re.compile(r"^\s*(?:radio\s+zimbabwe|rzim)\s+top\s*50\b\s*[:.\-]?\s*", re.I)
TRAILING = re.compile(r"\s+(?:r\s*z\s*i\s*m\s*50)\s*$", re.I)


def review_suggestion(row, show, index):
    status, old = assess(row, show, index)
    if status != "review":
        return "outside_suggestions", None
    text = row.text.strip()
    prefix = CODE.match(text) or NAMED_SHOW.match(text)
    suffix = TRAILING.search(text)
    if prefix:
        body = text[prefix.end():]
    elif suffix:
        body = text[:suffix.start()]
    elif row.intended_show_id == show.pk:
        body = text
    else:
        return "programme_uncertain", old
    # Strip outer delimiters and accept one separator between artist and title.
    # Only rescue a single independently identifiable catalogue recording.
    body = body.strip(" #。.*")
    if re.search(r"[\n\r;!?/]|\d{5,}", body) or body.count("#") + body.count(",") > 1:
        return "review", old
    body = re.sub(r"[#,]", " ", body)
    candidate = index.suggest("RZIM50 " + body)
    if candidate and candidate["ready"] and candidate["song_id"] == old["song_id"]:
        return "strong_match", candidate
    return "review", old


def original_run(show):
    audits = ReviewAudit.objects.filter(station=STATION, action="held_vote_recovery",
                                        details__chart_show_id=show.pk).order_by("pk")
    return list(audits.values_list("details__event_id", "created_at")[:2655])


def count_audit(show):
    history = original_run(show)
    receipts = {event for event, _ in history}
    start, stop = campaign_local_dates(show)
    today = timezone.localdate()
    start, end = start or date(today.year, 1, 1), min(stop or today, today)
    raw = RawVote.objects.filter(station=STATION, chart_show=show, vote_date__range=(start, end))
    statuses = Counter(raw.filter(receipt_id__in=receipts).values_list("ai_status", flat=True))
    mapping = MatchKeyMapping.objects.filter(station=STATION, match_key=OuterRef("match_key"),
        cleaned_song__station__in=catalogue_stations(STATION), cleaned_song__status="verified").order_by()
    ballots = raw.filter(ai_status__in=("approved", "legacy")).annotate(
        song_id=Subquery(mapping.values("cleaned_song_id")[:1])).filter(song_id__isnull=False)
    ballots = eligible_votes(ballots, OuterRef("song_id"))
    bonuses = edition_bonuses(show, start, end)
    aliases = recording_aliases(show, ballots, bonuses)
    repeat = voting_rules_for_station(STATION)["allow_repeat_song"]
    by_song = Counter()
    existing, recovered = set(), set()
    for pk, receipt, song, day, user in ballots.order_by().values_list(
            "pk", "receipt_id", "song_id", "vote_date", "user_id").iterator(chunk_size=4000):
        song = aliases.get(song, song)
        identity = (song, pk) if repeat else (song, day, user)
        (recovered if receipt in receipts else existing).add(identity)
    for identity in existing | recovered:
        by_song[identity[0]] += 1
    totals, bonuses = show_totals(show, start, end)
    multiplier = station_multiplier(STATION)
    targets = []
    for pk, title, artist in CleanedSong.objects.filter(pk__in=by_song).values_list("pk","title","artist"):
        if words(title) in TITLES:
            targets.append(dict(title=title, artist=artist, ballots=by_song[pk], chart_base=totals.get(pk,0),
                bonus=bonuses.get(pk,0), displayed=totals.get(pk,0)*multiplier+bonuses.get(pk,0)))
    return dict(original_receipts=len(receipts), statuses=dict(statuses),
                missing_from_period=len(receipts)-sum(statuses.values()), counted=len(recovered-existing),
                overlapping=len(recovered & existing), targets=targets, multiplier=multiplier,
                all_totals_reconcile=dict(by_song)==totals)
