"""Read-only preview of the National FM Top 50 routing backlog.

The preview uses authentic held receipts and existing ballots, never writes
votes, sends replies, changes queues, or creates new catalogue entries.
"""
from collections import Counter, defaultdict
from datetime import date, datetime, time, timedelta

from django.core import signing
from django.db.models import Max
from django.db.models.functions import TruncDate
from django.utils import timezone

from .channels import phone_fingerprint, vote_source
from .models import (BlockedVotingPhone, ChartShow, CleanedSong, EligibleEdition, InboundEvent,
                     MatchKeyMapping, RawVote, SongAlias, StationRecordingRedirect,
                     SuspectedSpamVote, UnassignedVote, WeeklyChart)
from .nfm_recovery_match import RecoveryIndex, normalize
from .shared_catalogue import catalogue_stations, verified_songs
from .station_vote_policy import voting_rules_for_station

STATION = "national_fm"
SALT = "airvote.nfm50.recovery.preview.v1"

def target_show():
    matches = list(ChartShow.objects.filter(station=STATION, kind="year_end",
        name__iexact="National FM Top 50", chart_size=50, is_archived=False)[:2])
    if len(matches) != 1:
        raise ValueError("National FM Top 50 was not uniquely found.")
    return matches[0]

def pending():
    return UnassignedVote.objects.filter(station=STATION, state="pending")

def manifest(through_id=None):
    show = target_show()
    maximum = pending().aggregate(n=Max("pk"))["n"] or 0
    if through_id is not None:
        if type(through_id) is not int or through_id < 1 or through_id > maximum:
            raise ValueError("Choose an existing positive receipt cutoff.")
        maximum = through_id
    qs = pending().filter(pk__lte=maximum)
    days = list(qs.annotate(day=TruncDate("received_at")).order_by("day").values_list("day", flat=True).distinct())
    return {"token": signing.dumps({"show": show.pk, "through": maximum}, salt=SALT),
            "through_id": maximum, "messages": qs.count(), "days": [d.isoformat() for d in days],
            "show": show.name, "daily_limit": min(5, show.daily_limit)}

def singer_identity(channel, sender, fingerprint=""):
    if not fingerprint and channel in ("sms", "whatsapp"):
        fingerprint = phone_fingerprint(sender)
    if fingerprint:
        return ("phone", fingerprint)
    return (channel, sender) if sender else None

def index_for(show):
    stations = catalogue_stations(STATION)
    rows = list(verified_songs(STATION).values_list("pk", "artist", "title"))
    # Include chart-linked verified recordings even if the shared directory
    # selects another exact spelling; redirects/identical labels canonicalize.
    labels = {(normalize(a), normalize(t)): pk for pk,a,t in rows}
    redirects = dict(StationRecordingRedirect.objects.filter(station=STATION).values_list("source_id", "target_id"))
    all_rows = list(CleanedSong.objects.filter(station__in=stations, status="verified").values_list("pk","artist","title"))
    def resolve(pk):
        seen = set()
        while pk in redirects and pk not in seen:
            seen.add(pk)
            pk = redirects[pk]
        return pk
    original = {pk:(a,t) for pk,a,t in all_rows}
    ids = {}
    for pk,a,t in all_rows:
        target = resolve(pk)
        ta,tt = original.get(target, (a,t))
        ids[pk] = labels.get((normalize(ta),normalize(tt)), target)
    aliases = []
    for pk,kind,alias in SongAlias.objects.filter(station__in=stations, is_approved=True).values_list("song_id","kind","value"):
        if pk in ids:
            aliases.append((ids[pk],kind,alias))
    for source,a,t in CleanedSong.objects.filter(pk__in=redirects).values_list("pk","artist","title"):
        target = ids.get(resolve(source))
        if target:
            aliases.extend([(target,"full",a+" "+t),(target,"full",t+" "+a)])
    return RecoveryIndex(rows, aliases), ids

def preview_day(token, day_string):
    try:
        payload = signing.loads(token, salt=SALT, max_age=3600)
    except signing.BadSignature as exc:
        raise ValueError("Preview expired or invalid. Start again.") from exc
    show = target_show()
    if payload["show"] != show.pk:
        raise ValueError("Chart changed; start a new preview.")
    day = date.fromisoformat(day_string)
    tz = timezone.get_current_timezone()
    start = timezone.make_aware(datetime.combine(day, time.min), tz)
    end = timezone.make_aware(datetime.combine(day+timedelta(days=1), time.min), tz)
    rows = list(pending().filter(pk__lte=payload["through"], received_at__gte=start,
        received_at__lt=end).order_by("received_at","pk"))
    index, ids = index_for(show)
    policy = voting_rules_for_station(STATION)
    show_limit = min(5, show.daily_limit)
    station_limit = policy["station_daily_limit"]
    prior = Counter()
    station_prior = Counter()
    known = defaultdict(set)
    mapped = dict(MatchKeyMapping.objects.filter(station=STATION).values_list("match_key","cleaned_song_id"))
    ballots = RawVote.objects.filter(station=STATION, vote_date=day)
    for show_id,channel,sender,fingerprint,key in ballots.values_list("chart_show_id","user__channel","user__user_ref","voter_fingerprint","match_key").iterator(chunk_size=2000):
        who = singer_identity(channel,sender,fingerprint)
        if not who:
            continue
        station_prior[who] += 1
        if show_id == show.pk:
            prior[who] += 1
        if show_id == show.pk or policy["repeat_scope"] == "station":
            if mapped.get(key) in ids:
                known[who].add(ids[mapped[key]])
            known[who].add(key)
    existing = set(InboundEvent.objects.filter(station=STATION, received_at__gte=start, received_at__lt=end).values_list("provider","message_id"))
    flagged = set(SuspectedSpamVote.objects.filter(station=STATION,received_at__gte=start,received_at__lt=end).values_list("provider","message_id"))
    blocked = set(BlockedVotingPhone.objects.values_list("pk",flat=True))
    finalized = WeeklyChart.objects.filter(station=STATION,chart_show=show,is_finalized=True,week_start__lte=day,week_end__gte=day).exists()
    enforce = show.eligibility_enforced or EligibleEdition.objects.filter(chart_show=show, status="locked", voting_start__lte=day, voting_end__gte=day).exists()
    counts, additions, sample = Counter(), Counter(), []
    excluded = Counter()
    from .adaptive_learning import allowed_in_edition
    from .models import create_match_key
    closures = list(show.early_closures.values_list("closed_at","scheduled_close"))
    def received_open(moment):
        if not show.is_enabled or show.is_archived:
            return False
        if any(a <= moment < b for a,b in closures):
            return False
        if show.schedule_mode == "campaign":
            return bool(show.campaign_start and show.campaign_end and show.campaign_start <= moment < show.campaign_end)
        return show.accepts_at(moment)
    for row in rows:
        if (row.reason != "missing_or_unknown_code" or row.intended_show_id not in (None,show.pk)
                or finalized or not received_open(row.received_at)):
            counts["outside_voting_window_or_other_show"] += 1
            continue
        identity = (row.provider,row.message_id)
        if identity in existing:
            counts["already_processed"] += 1
            continue
        who = singer_identity(vote_source(row.provider),row.sender)
        if not who or identity in flagged or (who[0] == "phone" and who[1] in blocked):
            counts["blocked_flagged_or_unknown_sender"] += 1
            continue
        matches, unresolved = index.extract(row.text)
        if not matches:
            counts["unmatched_or_ambiguous"] += 1
            continue
        accepted = []
        for song_id, score, basis in matches:
            artist,title = index.records[song_id]
            key = create_match_key(artist,title)
            if song_id in known[who] or key in known[who]:
                excluded["repeat_song"] += 1
                continue
            if prior[who] >= show_limit or (station_limit is not None and station_prior[who] >= station_limit):
                excluded["daily_limit"] += 1
                continue
            if enforce:
                # Check receipt-time locked eligible lists using the existing policy.
                receipt = InboundEvent(received_at=row.received_at)
                ballot = RawVote(station=STATION,chart_show=show,vote_date=day,receipt=receipt,
                                 created_at=row.received_at)
                if not allowed_in_edition(ballot,CleanedSong.objects.get(pk=song_id)):
                    excluded["edition_ineligible"] += 1
                    unresolved += 1
                    continue
            known[who].update((song_id,key))
            prior[who] += 1
            station_prior[who] += 1
            additions[song_id] += 1
            accepted.append({"song_id":song_id,"artist":artist,"title":title,"score":score,"basis":basis})
        counts["partially_recoverable" if accepted and unresolved else "recoverable" if accepted else "no_new_eligible_votes"] += 1
        if accepted and len(sample)<5:
            sample.append({"receipt_id":row.pk,"matches":accepted})
    return {"day":day_string,"assessed":len(rows),"counts":dict(counts),"exclusions":dict(excluded),
            "votes":sum(additions.values()),
            "songs":[{"id":pk,"artist":index.records[pk][0],"title":index.records[pk][1],"votes":n}
                     for pk,n in additions.most_common()],"samples":sample}
