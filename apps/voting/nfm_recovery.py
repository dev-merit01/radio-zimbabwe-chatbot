"""Preview and apply authentic National FM Top 50 held ballots."""
from collections import Counter, defaultdict
from datetime import date, datetime, time, timedelta

from django.core import signing
from django.db import transaction
from django.db.models import Max, Q
from django.db.models.functions import TruncDate
from django.utils import timezone

from .channels import phone_fingerprint, vote_source
from .models import (BlockedVotingPhone, ChartShow, CleanedSong, EligibleEdition, InboundEvent,
                     MatchKeyMapping, RawVote, SongAlias, StationRecordingRedirect,
                     SuspectedSpamVote, UnassignedVote, WeeklyChart, User, ReviewAudit)
from .nfm_recovery_match import RecoveryIndex, normalize
from .shared_catalogue import catalogue_stations, verified_songs, lock_catalogue
from .pipeline import lock_station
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
    station = show.station if show is not None else STATION
    stations = catalogue_stations(station)
    rows = list(verified_songs(station).values_list("pk", "artist", "title"))
    # Include chart-linked verified recordings even if the shared directory
    # selects another exact spelling; redirects/identical labels canonicalize.
    labels = {(normalize(a), normalize(t)): pk for pk,a,t in rows}
    redirects = dict(StationRecordingRedirect.objects.filter(station=station).values_list("source_id", "target_id"))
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
    return _process_day(token, day_string)


@transaction.atomic
def apply_day(token, day_string, actor):
    lock_catalogue(STATION)
    lock_station(STATION)
    return _process_day(token, day_string, actor=actor, persist=True)


def autonomous_scope(show):
    # Never consume a potentially valid receipt explicitly routed to another show.
    # A closed-show receipt, however, can be classified without awarding a ballot.
    return pending().filter(
        Q(intended_show__isnull=True) | Q(intended_show=show) | Q(reason="show_closed")
    )


@transaction.atomic
def autonomous_batch(batch_size=200, grace_minutes=5):
    """Process a bounded oldest-first batch with the same locks as manual recovery."""
    lock_catalogue(STATION)
    lock_station(STATION)
    try:
        show = target_show()
    except ValueError:
        return {"assessed": 0, "votes": 0}
    now = timezone.now()
    if not show.accepts_at(now):
        return {"assessed": 0, "votes": 0}
    cutoff = now - timedelta(minutes=grace_minutes)
    scope = autonomous_scope(show).filter(received_at__lte=cutoff)
    first = scope.order_by("received_at", "pk").first()
    if first is None:
        return {"assessed": 0, "votes": 0}
    maximum = scope.aggregate(n=Max("pk"))["n"]
    token = signing.dumps({"show": show.pk, "through": maximum}, salt=SALT)
    return _process_day(token, timezone.localdate(first.received_at).isoformat(),
                        persist=True, autonomous=True, cutoff=cutoff, batch_size=batch_size)


def _process_day(token, day_string, actor=None, persist=False, autonomous=False,
                 cutoff=None, batch_size=200):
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
    queryset = autonomous_scope(show).filter(received_at__lte=cutoff) if autonomous else pending()
    queryset = queryset.filter(pk__lte=payload["through"], received_at__gte=start,
        received_at__lt=end).order_by("received_at","pk")
    rows = list(queryset[:batch_size] if autonomous else queryset)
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
    planned = []
    dispositions = []
    proposed_keys = {}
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
            dispositions.append((row, "auto_excluded", "outside_voting_window_or_other_show"))
            continue
        identity = (row.provider,row.message_id)
        if identity in existing:
            counts["already_processed"] += 1
            dispositions.append((row, "auto_excluded", "already_processed"))
            continue
        who = singer_identity(vote_source(row.provider),row.sender)
        if not who or identity in flagged or (who[0] == "phone" and who[1] in blocked):
            counts["blocked_flagged_or_unknown_sender"] += 1
            dispositions.append((row, "auto_excluded", "blocked_flagged_or_unknown_sender"))
            continue
        matches, unresolved = index.extract(row.text)
        if not matches:
            counts["unmatched_or_ambiguous"] += 1
            dispositions.append((row, "auto_unmatched", "unmatched_or_ambiguous"))
            continue
        accepted = []
        if persist and not row.sender:
            counts["blocked_flagged_or_unknown_sender"] += 1
            dispositions.append((row, "auto_excluded", "blocked_flagged_or_unknown_sender"))
            continue
        row_exclusions = Counter()
        for song_id, score, basis in matches:
            artist,title = index.records[song_id]
            key = create_match_key(artist,title)
            # Do not replace existing mappings, which could alter unrelated ballots.
            if (key in mapped and ids.get(mapped[key], mapped[key]) != song_id
                    or key in proposed_keys and proposed_keys[key] != song_id):
                excluded["mapping_conflict"] += 1
                row_exclusions["mapping_conflict"] += 1
                unresolved += 1
                continue
            if song_id in known[who] or key in known[who]:
                excluded["repeat_song"] += 1
                row_exclusions["repeat_song"] += 1
                continue
            if prior[who] >= show_limit or (station_limit is not None and station_prior[who] >= station_limit):
                excluded["daily_limit"] += 1
                row_exclusions["daily_limit"] += 1
                continue
            if enforce:
                # Check receipt-time locked eligible lists using the existing policy.
                receipt = InboundEvent(received_at=row.received_at)
                ballot = RawVote(station=STATION,chart_show=show,vote_date=day,receipt=receipt,
                                 created_at=row.received_at)
                if not allowed_in_edition(ballot,CleanedSong.objects.get(pk=song_id)):
                    excluded["edition_ineligible"] += 1
                    row_exclusions["edition_ineligible"] += 1
                    unresolved += 1
                    continue
            proposed_keys[key] = song_id
            known[who].update((song_id,key))
            prior[who] += 1
            station_prior[who] += 1
            additions[song_id] += 1
            accepted.append({"song_id":song_id,"artist":artist,"title":title,"score":score,"basis":basis})
        counts["partially_recoverable" if accepted and unresolved else "recoverable" if accepted else "no_new_eligible_votes"] += 1
        if accepted:
            planned.append((row, who, accepted, unresolved))
            existing.add(identity)
        else:
            uncertain = unresolved or row_exclusions["mapping_conflict"]
            dispositions.append((row, "auto_unmatched" if uncertain else "auto_excluded",
                                 dict(row_exclusions) or "unmatched_or_ambiguous"))
        if accepted and len(sample)<5:
            sample.append({"receipt_id":row.pk,"matches":accepted})
    if persist:
        record_recovered(planned, show, day, actor, payload["through"])
    if autonomous:
        record_dispositions(dispositions, show, day, payload["through"])
    return {"day":day_string,"assessed":len(rows),"counts":dict(counts),"exclusions":dict(excluded),
            "votes":sum(additions.values()),
            "songs":[{"id":pk,"artist":index.records[pk][0],"title":index.records[pk][1],"votes":n}
                     for pk,n in additions.most_common()],"samples":sample}


def record_recovered(planned, show, day, actor, through_id):
    """Persist a day's validated ballots and receipt audit atomically."""
    if not planned:
        return
    from .models import create_match_key, normalize_text
    users = {(vote_source(row.provider), row.sender) for row, _, _, _ in planned}
    User.objects.bulk_create(
        [User(station=STATION, channel=channel, user_ref=sender) for channel, sender in users],
        ignore_conflicts=True, batch_size=500)
    user_ids = {(channel, sender): pk for channel, sender, pk in User.objects.filter(
        station=STATION, user_ref__in={sender for _, sender in users}
    ).values_list("channel", "user_ref", "pk")}
    keys = {}
    events = []
    selections = []
    for row, who, matches, unresolved in planned:
        for offset, match in enumerate(matches):
            artist, title = match["artist"], match["title"]
            key = create_match_key(artist, title)
            keys[key] = match
            events.append(InboundEvent(
                station=STATION, provider=row.provider,
                message_id=row.message_id if offset == 0 else f"nfm50-recovery:{row.pk}:{match['song_id']}",
                sender=row.sender, text=row.text, vote_text=f"{artist} - {title}"[:2048],
                submitted_code=show.code, chart_show=show, received_at=row.received_at, state="done"))
            selections.append((row, who, match, key))
    MatchKeyMapping.objects.bulk_create([
        MatchKeyMapping(station=STATION, match_key=key, cleaned_song_id=match["song_id"],
                        sample_display_name=f"{match['artist']} - {match['title']}"[:512])
        for key, match in keys.items()
    ], ignore_conflicts=True, batch_size=500)
    events = InboundEvent.objects.bulk_create(events, batch_size=500)
    ballots = []
    for event, (row, who, match, key) in zip(events, selections):
        channel = vote_source(row.provider)
        artist, title = match["artist"], match["title"]
        ballots.append(RawVote(
            station=STATION, chart_show=show, user_id=user_ids[channel, row.sender], receipt=event,
            source=channel, voter_fingerprint=who[1] if who[0] == "phone" else "",
            submitted_code=show.code, raw_input=row.text[:512], artist_raw=artist[:256],
            song_raw=title[:256], artist_normalized=normalize_text(artist)[:256],
            song_normalized=normalize_text(title)[:256], match_key=key,
            display_name=f"{artist} - {title}"[:512], vote_date=day, ai_status="approved"))
    ballots = RawVote.objects.bulk_create(ballots, batch_size=500)
    ids_by_receipt = defaultdict(list)
    increments = Counter()
    for ballot, (row, _, _, key) in zip(ballots, selections):
        ballot.created_at = row.received_at
        ids_by_receipt[row.pk].append(ballot.pk)
        increments[key] += 1
    RawVote.objects.bulk_update(ballots, ["created_at"], batch_size=500)
    mappings = list(MatchKeyMapping.objects.filter(station=STATION, match_key__in=keys))
    for mapping in mappings:
        mapping.vote_count += increments[mapping.match_key]
    MatchKeyMapping.objects.bulk_update(mappings, ["vote_count"], batch_size=500)
    audits = []
    resolved = []
    for row, _, matches, unresolved in planned:
        row.state = "assigned"
        row.resolved_show = show
        resolved.append(row)
        audits.append(ReviewAudit(station=STATION, actor=actor, action="nfm50_recovery", details={
            "unassigned_id": row.pk, "chart_show_id": show.pk, "ballot_ids": ids_by_receipt[row.pk],
            "matches": matches, "unresolved": unresolved, "through_id": through_id,
            "vote_date": day.isoformat(),
        }))
    UnassignedVote.objects.bulk_update(resolved, ["state", "resolved_show"], batch_size=500)
    ReviewAudit.objects.bulk_create(audits, batch_size=500)


def record_dispositions(dispositions, show, day, through_id):
    """Keep original held receipts and explicit reasons; never manufacture ballots."""
    if not dispositions:
        return
    rows, audits = [], []
    for row, state, reason in dispositions:
        row.state = state
        rows.append(row)
        audits.append(ReviewAudit(station=STATION, action="nfm50_auto_disposition", details={
            "unassigned_id": row.pk, "chart_show_id": show.pk, "state": state,
            "reason": reason, "original_reason": row.reason, "vote_date": day.isoformat(),
            "through_id": through_id, "ballot_ids": [],
        }))
    UnassignedVote.objects.bulk_update(rows, ["state"], batch_size=200)
    ReviewAudit.objects.bulk_create(audits, batch_size=200)
