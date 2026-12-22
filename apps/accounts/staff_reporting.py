"""Read-only reporting over the programmes authorised by the staff workspace."""

from collections import Counter, defaultdict
from datetime import datetime, time, timedelta
import re
from zoneinfo import ZoneInfo

from django.conf import settings
from django.core.paginator import Paginator
from django.db.models import (
    Case,
    Count,
    Exists,
    F,
    IntegerField,
    Max,
    OuterRef,
    Q,
    Subquery,
    Value,
    When,
    Window,
)
from django.db.models.functions import Coalesce, RowNumber, TruncDate, TruncHour
from django.utils import timezone

from apps.voting.edition_policy import eligible_votes
from apps.voting.models import (
    InboundEvent,
    MatchKeyMapping,
    RawVote,
    StationVotingConfig,
    SuspectedSpamVote,
    UnassignedVote,
)
from apps.voting.services import parse_vote_input
from .context_processors import local_station_logo
from .staff_policy import access_for, require_privilege

HARARE = ZoneInfo("Africa/Harare")
PHONE = re.compile(r"\+?\d(?:[\s().-]*\d){6,}")


def counted_votes(raw):
    """One eligible, verified vote per chart/song/listener/day unless repeats are enabled."""
    mapping = MatchKeyMapping.objects.filter(
        station=OuterRef("station"),

        match_key=OuterRef("match_key"),
        cleaned_song__status="verified",
    ).order_by()
    # Validate both station slugs against the same broadcaster for shared recordings.
    from apps.licensing.models import CompanyStation
    owner = CompanyStation.objects.filter(station_slug=OuterRef("station")).values("company_id")
    origin = CompanyStation.objects.filter(station_slug=OuterRef("cleaned_song__station")).values("company_id")
    mapping = mapping.alias(local_owner=Subquery(owner[:1]), song_owner=Subquery(origin[:1])).filter(
        Q(station=F("cleaned_song__station")) | Q(local_owner=F("song_owner"))
    )
    eligible = (
        raw.filter(ai_status__in=("approved", "legacy"))
        .annotate(song_key=Subquery(mapping.values("cleaned_song_id")[:1]))
        .exclude(song_key=None)
    )
    eligible = eligible_votes(eligible, OuterRef("song_key"))
    overrides = StationVotingConfig.objects.exclude(repeat_song_policy="inherit")
    allow = Q(
        station__in=overrides.filter(repeat_song_policy="allow").values("station")
    )
    if settings.ALLOW_REPEAT_SONG:
        allow |= ~Q(station__in=overrides.values("station"))
    eligible = eligible.annotate(
        position=Window(
            RowNumber(),
            partition_by=[
                F("chart_show_id"),
                F("song_key"),
                F("user_id"),
                F("vote_date"),
                Case(
                    When(allow, then=F("pk")),
                    default=Value(0),
                    output_field=IntegerField(),
                ),
            ],
            order_by=F("pk").asc(),
        )
    )
    return raw.filter(Q(pk__in=eligible.filter(position=1).order_by().values("pk")) |
                      Q(station="video_top_50", ai_status="approved", videodelivery__nominee__isnull=False))


def coded_submission(model):
    """Use the code recorded by the router at receipt time, even if the show is renamed."""
    if model is UnassignedVote:
        return Q(pk__isnull=True)
    coded = ~Q(submitted_code="") & Q(chart_show_id__isnull=False)
    if model is SuspectedSpamVote:
        return coded
    # Manual assignment copies the chosen show's code into the event. The
    # original held message identifies those retrospective assignments.
    prefix = "receipt__" if model is RawVote else ""
    original = UnassignedVote.objects.filter(
        station=OuterRef("station"), provider=OuterRef(prefix + "provider"),
        message_id=OuterRef(prefix + "message_id"),
    )
    if model is RawVote:
        coded |= Q(receipt__submitted_code__gt="", receipt__chart_show_id=F("chart_show_id"))
    # Video receipts identify their programme by the dedicated destination.
    coded |= Q(station="video_top_50", chart_show__code="VIDEO50")
    return coded & ~Exists(original)


def report_sources(show_ids, first, last, unrouted_stations):
    start = datetime.combine(first, time.min, HARARE)
    stop = datetime.combine(last + timedelta(days=1), time.min, HARARE)
    raw = (
        RawVote.objects.filter(
            chart_show_id__in=show_ids,
            station=F("chart_show__station"),
            vote_date__range=(first, last),
        )
        .order_by()
        .annotate(moment=Coalesce("receipt__received_at", "created_at"))
    )
    counted = counted_votes(raw)
    # Older accepted receipts have no FK. Their persisted acceptance reply and RawVote
    # describe the same submission. Keep the vote, which carries its current AI state.
    receipts = (
        InboundEvent.objects.filter(
            chart_show_id__in=show_ids,
            station=F("chart_show__station"),
            received_at__gte=start,
            received_at__lt=stop,
            recorded_vote__isnull=True,
        )
        .exclude(reply__startswith="✅ Submission received")
        .order_by()
    )
    flags = (
        SuspectedSpamVote.objects.filter(
            chart_show_id__in=show_ids,
            station=F("chart_show__station"),
            received_at__gte=start,
            received_at__lt=stop,
        )
        .exclude(state="released")
        .order_by()
    )
    held = (
        UnassignedVote.objects.filter(
            Q(intended_show_id__in=show_ids, station=F("intended_show__station"))
            | Q(intended_show__isnull=True, station__in=unrouted_stations),
            received_at__gte=start,
            received_at__lt=stop,
        )
        .exclude(state="assigned")
        .order_by()
    )
    sources = [
        (raw, "chart_show_id", Q(ai_status="review")),
        (
            receipts.annotate(moment=F("received_at")),
            "chart_show_id",
            Q(pk__isnull=True),
        ),
        (flags.annotate(moment=F("received_at")), "chart_show_id", Q(state="pending")),
        (
            held.annotate(moment=F("received_at")),
            "intended_show_id",
            Q(state="pending"),
        ),
    ]
    return sources, counted


def feed_page(sources, counted, counted_only, number, stations):
    raw, events, flags, held = [source for source, _, _ in sources]
    votes = (counted if counted_only else raw).annotate(
        result=Value("Counted")
        if counted_only
        else Case(
            When(pk__in=counted.values("pk"), then=Value("Counted")),
            When(ai_status="duplicate", then=Value("Repeat vote excluded")),
            When(ai_status__in=("review", "video_review"), then=Value("Needs review")),
            When(ai_status="awaiting", then=Value("Verifying")),
            default=Value("Outside chart count"),
        ),
        programme=F("chart_show__name"),
        title=F("song_raw"),
        artist=F("artist_raw"),
        origin=Value("vote"),
    )
    columns = (
        "moment",
        "programme",
        "result",
        "title",
        "artist",
        "origin",
        "pk",
        "station",
    )
    rows = votes.values(*columns)
    if not counted_only:
        more = []
        for qs, show_name, origin, status in [
            (
                events,
                "chart_show__name",
                "receipt",
                Case(
                    When(state="done", then=Value("Not accepted")),
                    When(state="failed", then=Value("Processing failed")),
                    default=Value("Processing"),
                ),
            ),
            (
                flags,
                "chart_show__name",
                "flag",
                Case(
                    When(state="pending", then=Value("Needs review")),
                    default=Value("Dismissed"),
                ),
            ),
            (
                held,
                "intended_show__name",
                "held",
                Case(
                    When(state="pending", then=Value("Held for routing")),
                    default=Value("Dismissed"),
                ),
            ),
        ]:
            more.append(
                qs.annotate(
                    programme=F(show_name),
                    result=status,
                    title=F("vote_text"),
                    artist=Value(""),
                    origin=Value(origin),
                ).values(*columns)
            )
        rows = rows.union(*more, all=True)
    page = Paginator(rows.order_by("-moment", "origin", "-pk"), 25).get_page(number)
    for row in page:
        row["station_name"] = stations.get(row["station"], "")
        if row["origin"] != "vote":
            # Parse only the routed song field. Sender, raw message and worker replies stay private.
            parsed = (
                parse_vote_input(PHONE.sub("••••", row["title"]))
                if row["title"]
                else None
            )
            row["artist"], row["title"] = parsed or ("", "")
        row["title"] = PHONE.sub("••••", row["title"])
        row["artist"] = PHONE.sub("••••", row["artist"] or "")
    return page


def reporting_start(last, period):
    return last - timedelta(days=6 if period == "week" else 0)


def studio_vote_summary(show, last, period, *, station_view):
    """Use the staff report population for the studio's activity cards."""
    from apps.voting.models import ChartShow
    show_ids = (ChartShow.objects.filter(station=show.station, is_archived=False)
                .exclude(kind="legacy").values("pk") if station_view else [show.pk])
    first = reporting_start(last, period)
    sources, counted = report_sources(show_ids, first, last, [show.station] if station_view else [])
    daily = Counter()
    for rows, _, _ in sources:
        if rows.model is UnassignedVote:
            continue
        rows = rows.filter(coded_submission(rows.model))
        day = F("vote_date") if rows.model is RawVote else TruncDate("moment", tzinfo=HARARE)
        for item in rows.values(day=day).annotate(n=Count("pk")):
            daily[item["day"]] += item["n"]
    return {
        "received": sum(daily.values()), "verified_votes": counted.count(),
        "listeners": sources[0][0].filter(coded_submission(RawVote)).values("user_id").distinct().count(),
        "timeline": [{"date": str(first + timedelta(days=i)), "count": daily[first + timedelta(days=i)]}
                     for i in range((last - first).days + 1)],
    }


def dashboard_context(request, scope, tab, can_view_feed):
    now = timezone.localtime(timezone.now(), HARARE)
    period = "week" if request.GET.get("period") == "week" else "today"
    first = reporting_start(now.date(), period)
    grant = access_for(request.user)
    station, show = scope["selected_station"], scope["show"]
    selected = list(scope["selected_shows"])
    station_list = list(scope["station_options"])
    station_names = {item.pk: item.name for item in station_list}
    unrouted_stations = []
    if not show and (request.user.is_superuser or not grant.selected_shows_only):
        unrouted_stations = [station.pk] if station else list(station_names)
    sources, counted = report_sources(
        [s.pk for s in selected], first, now.date(), unrouted_stations
    )
    totals, trend, recent = Counter(), Counter(), {}
    review = 0
    for qs, show_field, pending in sources:
        bucket = TruncHour("moment", tzinfo=HARARE)
        if period == "week":
            bucket = (
                F("vote_date")
                if qs.model is RawVote
                else TruncDate("moment", tzinfo=HARARE)
            )
        groups = (
            qs.annotate(bucket=bucket)
            .values(show_field, "station", "bucket")
            .annotate(
                n=Count("pk", filter=coded_submission(qs.model)),
                latest=Max("moment", filter=coded_submission(qs.model)),
                pending=Count("pk", filter=pending),
            )
        )
        for group in groups:
            key, bucket_time = group[show_field], group["bucket"]
            review += group["pending"]
            if not group["n"]:
                continue
            totals[key] += group["n"]
            recent[key] = max(group["latest"], recent.get(key, group["latest"]))
            index = (
                (bucket_time - first).days
                if period == "week"
                else bucket_time.hour // 3
            )
            trend[index] += group["n"]
    labels = (
        [(first + timedelta(days=i)).strftime("%a") for i in range(7)]
        if period == "week"
        else [f"{i:02d}h" for i in range(0, 24, 3)]
    )
    trend_max = max(trend.values(), default=1)
    grouped = defaultdict(list)
    for item in selected:
        item.received = totals[item.pk]
        item.last_vote = recent.get(item.pk)
        item.voting_open = item.accepts_at(now)
        grouped[item.station].append(item)
    directory = []
    for item in station_list:
        if station and item.pk != station.pk:
            continue
        programmes = sorted(grouped[item.pk], key=lambda s: (-s.received, s.name))
        item.logo_fallback = local_station_logo(item.pk)
        item.logo = item.logo_url or item.logo_fallback
        item.programmes = programmes
        item.received = sum(s.received for s in programmes)
        directory.append(item)
    directory.sort(key=lambda item: -item.received)
    if tab == "incoming" or request.GET.get("counted") == "1":
        require_privilege(request.user, "incoming")
    feed = None
    if can_view_feed and (tab == "incoming" or (show and tab == "overview")):
        feed = feed_page(
            sources,
            counted,
            request.GET.get("counted") == "1",
            request.GET.get("page"),
            station_names,
        )
    return dict(
        updated=now, period=period,
        station_rows=directory,
        tab=tab,
        feed=feed,
        counted_only=request.GET.get("counted") == "1",
        received=sum(totals.values()),
        counted=counted.count(),
        needs_review=review,
        open_shows=sum(s.voting_open for s in selected),
        trend=[
            (label, trend[i], round(100 * trend[i] / trend_max))
            for i, label in enumerate(labels)
        ],
    )
