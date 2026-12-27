import json
from datetime import date, timedelta
from functools import wraps
from django.conf import settings
from django.core.paginator import Paginator
from django.db import IntegrityError, connection
from django.db.models import Sum, Count, Q
from apps.voting.review_queue import review_songs
from apps.voting.shared_catalogue import catalogue_year_options, verified_songs
from apps.charts.excel import chart_workbook
from django.http import JsonResponse
from django.utils import timezone
from django.views.decorators.http import require_POST
from apps.accounts.context_processors import get_active_station
from apps.accounts.staff_policy import access_for, permitted
from apps.accounts.permissions import request_presenter_show
from apps.charts.routing import get_selected_show, station_show, station_requires_codes
from apps.charts.periods import campaign_local_dates
from apps.charts.show_rankings import counts_for_show, edition_bonuses
from apps.charts.multiplier import station_multiplier, score_for_votes
from apps.voting.models import (
    RawVote,
    CleanedSong,
    CleanedSongTally,
    InboundEvent,
    VoteJob,
    OutboundMessage,
    ReviewAudit,
    SuspectedSpamVote,
    WorkerHeartbeat,
)
from apps.voting.pipeline import review_song
from apps.voting.presentation import music_name
from apps.voting.artist_credits import combine_artist_credits, split_artist_credits
from apps.voting.channels import source_label, vote_source


def api_access(permission=None, *, allow_unassigned=False, station_admin_right=None, multipart=False):
    def wrap(fn):
        @wraps(fn)
        def call(request, *args, **kwargs):
            if not request.user.is_authenticated:
                return JsonResponse({"error": "Sign in to continue."}, status=401)
            # Station account approval is not chart-show access.
            station_admin = hasattr(request, "admin_station")
            if (not request.user.is_superuser and not station_admin and not allow_unassigned
                    and not request_presenter_show(request)):
                return JsonResponse(
                    {"error": "No chart show selected for this login. "
                              "Sign out and choose your chart show at sign-in."},
                    status=403,
                )
            admin_only = permission in {"admin", "voting.change_cleanedsong", "voting.add_cleanedsong", "voting.add_weeklychart"}
            delegated = station_admin and station_admin_right and permitted(request.user, station_admin_right)
            if permission and not delegated and not (request.user.is_superuser if admin_only else request.user.has_perm(permission)):
                return JsonResponse(
                    {"error": "Your account cannot perform this action."}, status=403
                )
            try:
                if request.method == "POST" and not multipart:
                    data = json.loads(request.body)
                    if not isinstance(data, dict):
                        raise ValueError("Expected a JSON object.")
                return fn(request, *args, **kwargs)
            except (ValueError, TypeError, KeyError, OverflowError) as exc:
                return JsonResponse(
                    {
                        "error": str(exc)
                        if isinstance(exc, ValueError)
                        else "Invalid request."
                    },
                    status=400,
                )
            except CleanedSong.DoesNotExist:
                return JsonResponse(
                    {"error": "Song not found for your station."}, status=404
                )
            except IntegrityError:
                return JsonResponse(
                    {"error": "That song already exists. Merge it instead."}, status=409
                )

        return call

    return wrap


def page(request, qs):
    p = Paginator(qs, 30).get_page(request.GET.get("page", 1))
    return p, {
        "page": p.number,
        "pages": p.paginator.num_pages,
        "total": p.paginator.count,
    }


@api_access()
def overview(request):
    station = get_active_station(request)
    can_add = request.user.is_superuser or (hasattr(request, "admin_station") and permitted(request.user, "add_songs"))
    multiplier = station_multiplier(station)
    today = timezone.localdate()
    from apps.charts.periods import week_dates
    show = get_selected_show(request)
    can_review = request.user.is_superuser or hasattr(request, "admin_station")
    pending = review_songs([station]).count() if can_review else 0
    period = request.GET.get("report_period")
    if period in ("today", "week"):
        from apps.accounts.staff_reporting import studio_vote_summary
        summary = studio_vote_summary(show, today, period, station_view=can_review and show.kind == "legacy")
        return JsonResponse({
            **summary, "today": str(today), "updated_at": timezone.now().isoformat(),
            "station": station, "chart_show_id": show.pk, "chart_show": show.name,
            "version": settings.APP_VERSION, "is_admin": request.user.is_superuser,
            "can_review": can_review, "can_add": can_add, "can_publish": request.user.is_superuser,
            "can_export": not access_for(request.user) or permitted(request.user, "export"),
            "can_record_vote": request.user.has_perm("voting.add_rawvote"), "pending_songs": pending,
            "report_period": period,
            **({"verified_score": score_for_votes(summary["verified_votes"], multiplier),
                "vote_multiplier": multiplier} if request.user.is_superuser else {}),
        })
    from apps.accounts.staff_reporting import coded_submission
    if show.kind != "legacy":
        end = today
        if show.kind == "year_end":
            campaign_start, campaign_end = campaign_local_dates(show)
            if period == "annual" and campaign_end:
                end = min(today, campaign_end)
            start = campaign_start or date(today.year, 1, 1)
        else:
            chart_day = today + timedelta(days=(show.broadcast_weekday - today.weekday()) % 7)
            start = chart_day - timedelta(days=6)
        votes = RawVote.objects.filter(
            station=station, chart_show=show, vote_date__range=(start, end)
        ).filter(coded_submission(RawVote))
        totals = counts_for_show(show, start, end)
        daily = dict(
            votes.values("vote_date").annotate(n=Count("id"))
            .values_list("vote_date", "n")
        )
        return JsonResponse({
            "is_admin": request.user.is_superuser,
            "version": settings.APP_VERSION, "station": station,
            "chart_show_id": show.pk, "chart_show": show.name,
            "today": str(today),
            "can_record_vote": request.user.has_perm("voting.add_rawvote"),
            "can_review": request.user.is_superuser or hasattr(request, "admin_station"),
            "can_add": can_add,
            "can_publish": request.user.is_superuser,
            "can_export": not access_for(request.user) or permitted(request.user, "export"),
            "received": votes.count(), "verified_votes": sum(totals.values()),
            **({
                "verified_score": score_for_votes(sum(totals.values()), multiplier) + sum(
                    points for pk, points in edition_bonuses(show, start, end).items() if pk in totals),
                "vote_multiplier": multiplier,
            } if request.user.is_superuser else {}),
            "listeners": votes.values("user_id").distinct().count(),
            "pending_songs": pending,
            "timeline": [
                {"date": str(today - timedelta(days=6-i)),
                 "count": daily.get(today - timedelta(days=6-i), 0)}
                for i in range(7)
            ],
            "updated_at": timezone.now().isoformat(),
        })
    start, _ = week_dates(today)
    votes = RawVote.objects.filter(
        station=station, vote_date__gte=start, vote_date__lte=today
    ).filter(coded_submission(RawVote))
    accepted = CleanedSongTally.objects.filter(
        station=station,
        cleaned_song__status="verified",
        date__gte=start,
        date__lte=today,
    )
    daily = dict(
        votes.values("vote_date").annotate(n=Count("id")).values_list("vote_date", "n")
    )
    return JsonResponse(
        {
            "is_admin": request.user.is_superuser,
            "version": settings.APP_VERSION,
            "station": station,
            "today": str(today),
            "can_record_vote": request.user.has_perm("voting.add_rawvote"),
            "can_review": request.user.is_superuser or hasattr(request, "admin_station"),
            "can_add": can_add,
            "can_publish": request.user.is_superuser,
            "can_export": not access_for(request.user) or permitted(request.user, "export"),
            "received": votes.count(),
            "verified_votes": accepted.aggregate(n=Sum("count"))["n"] or 0,
            **({
                "verified_score": score_for_votes(
                    accepted.aggregate(n=Sum("count"))["n"] or 0, multiplier
                ),
                "vote_multiplier": multiplier,
            } if request.user.is_superuser else {}),
            "listeners": votes.values("user_id").distinct().count(),
            "pending_songs": pending,
            "timeline": [
                {
                    "date": str(start + timedelta(days=i)),
                    "count": daily.get(start + timedelta(days=i), 0),
                }
                for i in range(7)
            ],
            "updated_at": timezone.now().isoformat(),
        }
    )


@api_access()
def songs(request):
    station = get_active_station(request)
    status = request.GET.get("status", "pending")
    if status == "unidentified":  # Older desktop clients used this filter.
        status = "pending"
    shared = verified_songs(station)
    from apps.voting.models import StationRecordingRedirect
    qs = CleanedSong.objects.filter(Q(pk__in=shared.values("pk")) | Q(station=station) & ~Q(status="verified")).exclude(
        pk__in=StationRecordingRedirect.objects.filter(station=station).values("source_id"),
    )
    if hasattr(request, "admin_station") or getattr(access_for(request.user), "role", None) == "manager":
        qs = CleanedSong.objects.filter(station=station).exclude(
            pk__in=StationRecordingRedirect.objects.filter(station=station).values("source_id"),
        )
    elif not request.user.is_superuser:
        # Presenters may choose from a shared verified catalogue, not review
        # other programmes' unverified songs.
        if status in {"pending", "rejected"}:
            return JsonResponse({"error": "Catalogue review is restricted to administrators."}, status=403)
        qs = qs.filter(status="verified")
    if station == "video_top_50" and request.GET.get("collection") == "music":
        from apps.licensing.models import CompanyStation
        from apps.voting.shared_catalogue import directory_for
        owners = CompanyStation.objects.filter(station_slug=station).values("company_id")
        peers = CompanyStation.objects.filter(company_id__in=owners).exclude(station_slug=station)
        qs = directory_for(peers.values_list("station_slug", flat=True))
    if status == "pending":
        qs = review_songs([station])
    elif status in {"verified", "rejected"}:
        qs = qs.filter(status=status)
    years = list(catalogue_year_options(qs)) if request.GET.get("years") == "1" else []
    year = request.GET.get("year")
    if year:
        if len(year) != 4 or not year.isascii() or not year.isdigit():
            return JsonResponse({"error": "Choose a four-digit catalogue year."}, status=400)
        qs = qs.filter(catalogue_year=int(year))
    q = request.GET.get("q", "").strip()[:100]
    if q:
        qs = qs.filter(canonical_name__icontains=q)
    p, meta = page(
        request,
        qs.annotate(votes=Sum("match_keys__vote_count", filter=Q(match_keys__station=station))).order_by(
            "-votes", "canonical_name", "id"
        ),
    )
    return JsonResponse(
        {
            **meta,
            "years": years,
            "items": [
                {
                    "id": s.id,
                    "catalogue_year": s.catalogue_year,
                    "artist": combine_artist_credits(s.artist, None),
                    "primary_artist": split_artist_credits(s.artist)[0],
                    "featured_artists": split_artist_credits(s.artist)[1],
                    "title": music_name(s.title),
                    "status": s.status,
                    # Station-wide match-key totals include other programmes.
                    "votes": (s.votes or 0) if request.user.is_superuser or hasattr(request, "admin_station") else None,
                    "spotify": bool(s.spotify_track_id),
                    "image_url": s.image_url,
                }
                for s in p
            ],
        }
    )


@require_POST
@api_access("voting.change_cleanedsong", station_admin_right="verify_songs")
def review(request, song_id):
    data = json.loads(request.body)
    artist = data.get("artist")
    if data["action"] == "edit" and "featured_artists" in data:
        artist = combine_artist_credits(artist, data["featured_artists"])
    if hasattr(request, "admin_station"):
        from apps.accounts.station_admin import require_local_song
        require_local_song(request.admin_station, song_id)
        if data["action"] == "merge":
            require_local_song(request.admin_station, data.get("target_id"))
    resolved = review_song(
        get_active_station(request),
        request.user,
        song_id,
        data["action"],
        target_id=data.get("target_id"),
        artist=artist,
        title=data.get("title"),
        station_only=hasattr(request, "admin_station"),
    )
    return JsonResponse({"ok": True, "votes_approved": resolved} if data["action"] in {"verified", "merge"} else {"ok": True})


@require_POST
@api_access("voting.add_cleanedsong", station_admin_right="add_songs")
def add_song(request):
    data = json.loads(request.body)
    from apps.voting.catalogue_additions import add_verified, song_names

    names = song_names(data.get("artist"), data.get("title"), data.get("featured_artists"))
    songs = add_verified(get_active_station(request), request.user, [names], source="manual",
                         station_only=hasattr(request, "admin_station"))
    if not songs:
        return JsonResponse({"error": "This song is already in the catalogue."}, status=409)
    return JsonResponse({"ok": True, "id": songs[0].pk, "status": "verified"}, status=201)


def incoming_listener(vote):
    if vote.source == "web":
        return "Verified visitor"
    if vote.station == "video_top_50" and vote.source == "whatsapp":
        suffix = vote.user.phone_last_four
        return "••••" + suffix if suffix else "Number unavailable"
    return "••••" + vote.user.user_ref[-4:]


@api_access()
def incoming(request):
    station = get_active_station(request)
    show = get_selected_show(request)
    qs = (
        RawVote.objects.filter(station=station, chart_show=show)
        .select_related("user")
        .order_by("-created_at", "-id")
    )
    q = request.GET.get("q", "").strip()[:100]
    write_ins = station == "video_top_50" and request.GET.get("write_ins") == "1"
    if write_ins:
        qs = qs.filter(ai_status="video_review")
    if q:
        qs = qs.filter(raw_input__icontains=q)
    p, meta = page(request, qs)
    # The recent-submissions panel must follow the same live search as votes,
    # otherwise unrelated messages remain visible beneath filtered results.
    submissions = InboundEvent.objects.filter(
        station=station, chart_show=show,
    )
    if write_ins:
        submissions = submissions.filter(recorded_vote__ai_status="video_review")
    if q:
        submissions = submissions.filter(text__icontains=q)
    return JsonResponse(
        {
            **meta,
            "submissions": [
                {**item, "source": vote_source(item["provider"]),
                 "source_label": source_label(item["provider"])}
                for item in submissions.order_by("-received_at", "-id")
                .values("id", "state", "reply", "text", "provider")[:10]
            ],
            "items": [
                {
                    "id": v.id,
                    "text": v.raw_input,
                    "song": v.display_name,
                    "channel": v.user.channel,
                    "source": v.source,
                    "source_label": source_label(v.source),
                    "verification_status": v.ai_status,
                    "listener": incoming_listener(v),
                    "date": str(v.vote_date),
                    "received_at": v.created_at.isoformat(),
                }
                for v in p
            ],
        }
    )


@api_access()
def source_analytics(request):
    """Source-by-source receipt and AI approval counts for this programme.

    These are *received submissions*, not official eligible song rankings.
    Station-wide totals are never exposed to other presenters.
    """
    station = get_active_station(request)
    show = get_selected_show(request)
    base = RawVote.objects.filter(station=station, chart_show=show)
    grouped = {
        row["source"]: row
        for row in base.order_by().values("source").annotate(
            received=Count("pk"),
            ai_approved=Count("pk", filter=Q(ai_status__in=["approved", "legacy"])),
            awaiting=Count("pk", filter=Q(ai_status="awaiting")),
            needs_review=Count("pk", filter=Q(ai_status="review")),
        )
    }
    return JsonResponse({
        "station": station,
        "chart_show_id": show.pk,
        "note": "Receipts per channel; official chart counts still require verified, eligible songs.",
        "sources": [
            {"source": src, "label": source_label(src),
             "received": grouped.get(src, {}).get("received", 0),
             "ai_approved": grouped.get(src, {}).get("ai_approved", 0),
             "awaiting": grouped.get(src, {}).get("awaiting", 0),
             "needs_review": grouped.get(src, {}).get("needs_review", 0)}
            for src in ("web", "whatsapp", "sms", "telegram", "manual")
        ],
    })


@api_access()
def health(request):
    if not request.user.is_superuser:
        return JsonResponse(
            {"error": "Station connections are administrator tools."}, status=403,
        )
    station = get_active_station(request)
    now = timezone.now()
    counts = {}
    for label, qs in [
        ("inbound", InboundEvent.objects.filter(station=station)),
        ("matching", VoteJob.objects.filter(vote__station=station)),
        ("replies", OutboundMessage.objects.filter(event__station=station)),
    ]:
        counts[label] = dict(
            qs.values("state").annotate(n=Count("id")).values_list("state", "n")
        )
    roles = set(
        WorkerHeartbeat.objects.filter(
            last_seen__gte=now - timedelta(minutes=4)
        ).values_list("queue", flat=True)
    )
    return JsonResponse(
        {
            "version": settings.APP_VERSION,
            "worker_online": "all" in roles or {"intake", "matching", "replies"}.issubset(roles),
            "worker_queues": sorted(roles),
            "queues": counts,
            "can_retry": request.user.is_superuser,
            "providers": [
                {"name": name, "configured": bool(value)}
                for name, value in [
                    (
                        "Telegram",
                        settings.TELEGRAM_BOT_TOKEN
                        and settings.TELEGRAM_WEBHOOK_SECRET,
                    ),
                    (
                        "Bird WhatsApp reception",
                        settings.BIRD_WEBHOOK_SECRET,
                    ),
                    (
                        "Bird legacy replies",
                        settings.BIRD_ACCESS_KEY
                        and settings.BIRD_WORKSPACE_ID
                        and settings.BIRD_CHANNEL_ID
                        and settings.BIRD_WEBHOOK_SECRET,
                    ),
                    (
                        "OneMsg WhatsApp",
                        settings.ONEMSG_APP_KEY
                        and settings.ONEMSG_AUTH_KEY
                        and settings.ONEMSG_WEBHOOK_SECRET,
                    ),
                    ("OpenAI", settings.OPENAI_API_KEY),
                    (
                        "Spotify",
                        settings.SPOTIFY_CLIENT_ID and settings.SPOTIFY_CLIENT_SECRET,
                    ),
                ]
            ],
            "ai_enabled": settings.AI_ALL_VOTES or settings.AUTO_AI_MATCH,
            "ai_all_votes": settings.AI_ALL_VOTES,
            "daily_limit": settings.VOTING_DAILY_LIMIT,
            "repeat_songs": settings.ALLOW_REPEAT_SONG,
            "database": connection.vendor,
            "note": "Configuration status does not verify live provider access.",
        }
    )


@require_POST
@api_access()
def retry_failed(request):
    if not request.user.is_superuser:
        return JsonResponse({"error": "Administrator access required."}, status=403)
    station = get_active_station(request)
    # Unknown send outcomes are deliberately excluded to avoid duplicate messages.
    total = 0
    for qs in [
        InboundEvent.objects.filter(station=station),
        VoteJob.objects.filter(vote__station=station),
        OutboundMessage.objects.filter(event__station=station),
    ]:
        total += qs.filter(state="failed").update(
            state="queued", attempts=0, available_at=timezone.now(), error=""
        )
    ReviewAudit.objects.create(
        station=station,
        actor=request.user,
        action="retry_failed",
        details={"count": total},
    )
    return JsonResponse({"ok": True, "count": total})


@api_access()
def audit(request):
    if not request.user.is_superuser:
        return JsonResponse(
            {"error": "Station audit logs are administrator tools."}, status=403,
        )
    p, meta = page(
        request,
        ReviewAudit.objects.filter(station=get_active_station(request))
        .select_related("actor")
        .order_by("-created_at", "-id"),
    )
    return JsonResponse(
        {
            **meta,
            "items": [
                {
                    "action": a.action,
                    "actor": a.actor.get_username() if a.actor else "System",
                    "details": a.details,
                    "created_at": a.created_at.isoformat(),
                }
                for a in p
            ],
        }
    )


@require_POST
@api_access("voting.add_weeklychart")
def publish(request):
    from apps.charts.publishing import publish_edition

    data = json.loads(request.body)
    station = get_active_station(request)
    show = station_show(station, data.get("show_id"), user=request.user, request=request)
    chart, created = publish_edition(
        station,
        date.fromisoformat(data["chart_date"]),
        request.user,
        int(data.get("size", 20)),
        kind=data.get("kind", "weekly"),
        chart_show=show,
    )
    return JsonResponse({"ok": True, "id": chart.id, "created": created})


@require_POST
@api_access("admin")
def save_custom_countdown(request):
    from django.db import transaction
    from apps.charts.custom_countdown import select_pins
    from apps.charts.show_rankings import ranked_songs, show_totals
    from apps.voting.models import ChartShow, WeeklyChart
    from apps.voting.pipeline import lock_station

    data = json.loads(request.body)
    station = get_active_station(request)
    selected = station_show(station, data.get("show_id"), user=request.user, request=request)
    today = timezone.localdate()
    with transaction.atomic():
        lock_station(station)
        show = ChartShow.objects.select_for_update().get(pk=selected.pk, station=station)
        if show.kind != "year_end" or not show.accepts_at(timezone.now()):
            raise ValueError("Custom countdowns can be configured for open annual campaigns only.")
        start, end = campaign_local_dates(show)
        start = start or date(today.year, 1, 1)
        if WeeklyChart.objects.filter(chart_show=show, year=today.year, is_year_end=True, is_finalized=True).exists():
            raise ValueError("This edition has already been archived.")
        previous = show.custom_countdown
        if data.get("clear") is True:
            show.custom_countdown = {}
        else:
            multiplier = data.get("multiplier", 1)
            if type(multiplier) is not int or not 1 <= multiplier <= 10:
                raise ValueError("Choose a points multiplier from 1 to 10.")
            score_basis = data.get("score_basis", "verified")
            if score_basis not in ("verified", "chart_score"):
                raise ValueError("Choose a valid custom score basis.")
            counts, _ = show_totals(show, start, min(today, end) if end else today)
            ranking = ranked_songs(show, start, today, len(counts), counts=counts, bonuses={}, multiplier=1)
            pins = select_pins(ranking, data.get("titles"))
            if len(pins) > show.chart_size:
                raise ValueError("Too many pinned songs for this chart.")
            show.custom_countdown = {"period_start": start.isoformat(),
                                     "multiplier": multiplier, "pins": pins, "score_basis": score_basis}
        show.save(update_fields=["custom_countdown", "updated_at"])
        ReviewAudit.objects.create(station=station, actor=request.user, action="custom_countdown",
                                   details={"show": show.pk, "before": previous, "after": show.custom_countdown})
    return JsonResponse({"ok": True})


@api_access()
def export_chart(request):
    if access_for(request.user) and not permitted(request.user, "export"):
        return JsonResponse({"error": "Export privilege required."}, status=403)
    from .views import chart_today, chart_detail

    archive = request.GET.get("archive")
    if archive:
        try:
            archive_id = int(archive)
            if archive_id <= 0:
                raise ValueError
        except (TypeError, ValueError):
            return JsonResponse({"error": "Invalid archived chart ID."}, status=400)
        response = chart_detail(request, archive_id)
    else:
        response = chart_today(request)
    if response.status_code != 200:
        return response
    data = json.loads(response.content)
    if request.GET.get("custom") == "1":
        custom = data.get("custom_countdown")
        if not custom:
            return JsonResponse({"error": "No custom countdown is available."}, status=404)
        basis = "chart scores including adjustments" if custom.get("score_basis") == "chart_score" else "verified votes"
        actual_votes = custom.get("score_basis", "verified") == "verified" and custom["multiplier"] == 1
        label = "Votes" if actual_votes else f"Custom points ({basis} x{custom['multiplier']})"
        if custom.get("score_basis") == "broadcast":
            label = "Votes" if custom.get("score_label") == "Votes" else "Countdown score"
        headers = ["Position", "Title", "Artist", label]
        return chart_workbook(headers, [[r["rank"], r["title"], r["artists"], r["points"]] for r in custom["rows"]])
    rows = data.get("entries", data.get("top100", []))

    multiplier = data.get("chart", data).get("vote_multiplier", 1)
    has_bonus = any(row.get("bonus_points") for row in rows)
    headers = (
        ["Position", "Title", "Artist", "Verified votes"] +
        (["Weighted score (x" + str(multiplier) + ")"] if multiplier != 1 else []) +
        (["One-time bonus points"] if has_bonus else []) +
        ["Previous position", "Position change", "Chart status"]
    )
    status_labels = {
        "up": "UP", "down": "DOWN", "same": "UNCHANGED",
        "new": "NEW ENTRY", "re_entry": "RE-ENTRY",
        "no_previous": "NO PRIOR EDITION",
    }
    values = []
    for row in rows:
        previous = row.get("previous_rank")
        delta = row.get("movement_delta")
        values.append(
            [row["rank"], row["title"], row["artists"], row["count"]] +
            ([row.get("score", row["count"] * multiplier)] if multiplier != 1 else []) +
            ([row.get("bonus_points", 0)] if has_bonus else []) +
            [
                previous, delta,
                status_labels.get(row.get("movement_status"), "NOT AVAILABLE"),
            ]
        )
    return chart_workbook(headers, values)


@require_POST
@api_access()
def station_password(request):
    import uuid
    from django.contrib.auth.hashers import make_password
    from django.contrib.auth.password_validation import validate_password
    from django.core.exceptions import ValidationError
    from apps.accounts.models import StationAccess
    from django.db import transaction
    if not request.user.is_superuser:
        return JsonResponse({"error": "Administrator access required."}, status=403)
    password = json.loads(request.body).get("password")
    if not isinstance(password, str) or not 12 <= len(password) <= 128:
        raise ValueError("Use a station password of 12 to 128 characters.")
    try:
        validate_password(password)
    except ValidationError as error:
        raise ValueError(" ".join(error.messages)) from error
    station = get_active_station(request)
    with transaction.atomic():
        StationAccess.objects.update_or_create(station=station,
            defaults={"password_hash": make_password(password), "version": uuid.uuid4()})
        ReviewAudit.objects.create(station=station, actor=request.user,
            action="station_password", details={"rotated": True})
    return JsonResponse({"ok": True})


@require_POST
@api_access("voting.add_rawvote")
def submit_vote(request):
    import uuid
    from django.db import transaction
    data = json.loads(request.body)
    listener, text = data.get("listener"), data.get("text")
    if not isinstance(listener, str) or not 1 <= len(listener.strip()) <= 64:
        raise ValueError("Enter a listener reference, up to 64 characters.")
    if not isinstance(text, str) or not 1 <= len(text.strip()) <= 100:
        raise ValueError("Enter Artist - Song, up to 100 characters.")
    from apps.voting.services import validate_submission
    station = get_active_station(request)
    valid, error = validate_submission(text, station)
    if not valid:
        raise ValueError(error)
    try:
        request_id = str(uuid.UUID(str(data.get("request_id", ""))))
    except ValueError as error:
        raise ValueError("Invalid submission identifier. Open the form again.") from error
    from apps.voting.pipeline import lock_station
    with transaction.atomic():
        lock_station(station)
        received_at = timezone.now()
        show = station_show(station, data.get("show_id"), user=request.user, request=request)
        if show.kind == "legacy" and station_requires_codes(station):
            raise ValueError("Select an active chart show to record this vote.")
        if show.kind != "legacy" and not show.accepts_at(received_at):
            raise ValueError("This chart show is not currently accepting votes.")
        event, created = InboundEvent.objects.get_or_create(provider="manual", station=station,
            message_id=f"staff:{request.user.pk}:{request_id}",
            defaults={
                "sender": listener.strip(), "text": text.strip(),
                "vote_text": text.strip(), "chart_show": show,
                "submitted_code": show.code, "received_at": received_at,
            })
        if not created and (event.sender != listener.strip() or event.text != text.strip() or event.chart_show_id != show.pk):
            return JsonResponse({"error": "This submission was already used. Open a new form."}, status=409)
        if created:
            ReviewAudit.objects.create(station=station, actor=request.user,
                action="manual_vote", details={"event_id": event.pk})
    return JsonResponse({"ok": True, "id": event.pk, "state": event.state,
                         "message": "Queued for processing. Check Recent submissions for the result."},
                        status=202 if created else 200)


@api_access("admin", station_admin_right="staff")
def administration(request):
    from django.contrib.auth import get_user_model
    from apps.accounts.context_processors import local_station_logo
    from apps.accounts.models import BroadcastStation, station_label
    stations = BroadcastStation.objects.all()
    votes_qs = RawVote.objects.all()
    songs = CleanedSong.objects.filter(status="pending")
    spam = SuspectedSpamVote.objects.filter(state="pending")
    users = get_user_model().objects.filter(is_superuser=False, profile__isnull=False)
    staff = {}
    if hasattr(request, "admin_station"):
        from apps.accounts.station_staff import directory
        station = request.admin_station
        stations = stations.filter(pk=station)
        votes_qs = votes_qs.filter(station=station)
        songs = songs.filter(station=station)
        spam = spam.filter(station=station)
        staff = {row.user_id: row for row in directory(station)}
        users = users.filter(pk__in=staff)

    def counts(rows):
        return dict(rows.order_by().values("station").annotate(n=Count("id")).values_list("station", "n"))

    votes, pending, flagged = counts(votes_qs), counts(songs), counts(spam)
    return JsonResponse({
        "summary": {"votes": sum(votes.values()), "pending_songs": sum(pending.values()), "flagged_votes": sum(flagged.values()), "active_accounts": users.filter(is_active=True).count(), "pending_accounts": users.filter(is_active=False).count()},
        "stations": [{
            "id": slug, "name": name, "logo": logo or local_station_logo(slug),
            "logo_fallback": local_station_logo(slug), "votes": votes.get(slug, 0),
            "pending": pending.get(slug, 0), "spam": flagged.get(slug, 0),
        } for slug, name, logo in stations.order_by("name", "slug").values_list("slug", "name", "logo_url")],
        "accounts": [{"id": u.pk, "username": u.username, "name": u.get_full_name(),
                      "station": station_label(request.admin_station if staff else u.profile.station), "active": u.is_active,
                      **({"managed_by_super_admin": staff[u.pk].managed_by_super_admin,
                          "staff_id": u.pk} if staff else {})}
                     for u in users.select_related("profile").order_by("is_active", "username")[:200]],
    })


@require_POST
@api_access("admin")
def approve_account(request, user_id):
    from django.contrib.auth import get_user_model
    from django.db import transaction
    with transaction.atomic():
        user = get_user_model().objects.select_for_update().filter(pk=user_id, is_superuser=False, profile__isnull=False).first()
        if not user:
            return JsonResponse({"error": "Account not found."}, status=404)
        if not user.is_active:
            user.is_active = True
            user.save(update_fields=["is_active"])
            ReviewAudit.objects.create(station=user.profile.station, actor=request.user,
                                       action="approve_account", details={"user_id": user.pk})
    return JsonResponse({"ok": True})
