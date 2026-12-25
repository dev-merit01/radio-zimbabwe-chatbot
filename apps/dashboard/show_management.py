"""Super-admin controls for the selected station's chart shows.

All writes operate in the session's active station, never a client-supplied station.
"""
import json
import re
from copy import copy
from datetime import datetime, time
from zoneinfo import ZoneInfo

from django.core.paginator import Paginator
from django.conf import settings
from django.db import IntegrityError, transaction
from django.http import JsonResponse
from django.utils import timezone
from django.views.decorators.http import require_GET, require_POST

from apps.charts.auto_archive import next_weekly_close, queue_close, record_elapsed_closes
from apps.accounts.context_processors import get_active_station
from apps.accounts.staff_policy import permitted
from apps.voting.channels import sender_block_key
from apps.voting.models import (
    BlockedVotingPhone,
    ChartShow, EarlyVotingClosure, InboundEvent, ReviewAudit, StationVotingConfig, UnassignedVote,
    SuspectedSpamVote, WeeklyChart,
)
from apps.voting.pipeline import lock_station
from apps.voting.services import validate_submission

from .workspace import api_access


def serialize(show):
    now = timezone.now()
    return {
        "id": show.pk, "station": show.station, "name": show.name,
        "presenter_name": show.presenter_name,
        "broadcast_start": show.broadcast_start.strftime("%H:%M") if show.broadcast_start else "",
        "broadcast_end": show.broadcast_end.strftime("%H:%M") if show.broadcast_end else "",
        "code": show.code, "kind": show.kind,
        "video_line": show.station == "video_top_50" and show.code == "VIDEO50",
        "schedule_mode": show.schedule_mode,
        "is_enabled": show.is_enabled, "manual_open": show.manual_open,
        "is_archived": show.is_archived,
        "chart_size": show.chart_size, "daily_limit": show.daily_limit,
        "broadcast_weekday": show.broadcast_weekday,
        "opens_weekday": show.opens_weekday,
        "closes_weekday": show.closes_weekday,
        "opens_time": show.opens_time.strftime("%H:%M"),
        "closes_time": show.closes_time.strftime("%H:%M"),
        "campaign_start": timezone.localtime(show.campaign_start).isoformat()
            if show.campaign_start else None,
        "campaign_end": timezone.localtime(show.campaign_end).isoformat()
            if show.campaign_end else None,
        "accepting": show.accepts_at(now),
        "early_closed": show.early_closures.filter(closed_at__lte=now, scheduled_close__gt=now).exists(),
        "campaign_ended": bool(show.schedule_mode == "campaign" and show.campaign_end and show.campaign_end <= now),
    }


@require_GET
@api_access(allow_unassigned=True)
def list_shows(request):
    station = get_active_station(request)
    config, _ = StationVotingConfig.objects.get_or_create(station=station)
    from apps.accounts.permissions import request_presenter_show
    from apps.charts.routing import station_requires_codes
    assigned = request_presenter_show(request)
    if hasattr(request, "admin_station"):
        from apps.charts.routing import legacy_show
        legacy_show(station)
    visible = ChartShow.objects.filter(station=station)
    if not request.user.is_superuser and not hasattr(request, "admin_station"):
        # Station accounts without a chart-show selection cannot browse programmes.
        # An assignment must be made before any chart show is visible.
        visible = visible.filter(pk=assigned.pk) if assigned else visible.none()
    return JsonResponse({
        "station": station, "is_admin": request.user.is_superuser,
        "can_close_voting": request.user.is_superuser or (hasattr(request, "admin_station") and permitted(request.user, "shows")),
        "require_codes": station_requires_codes(station),
        "codes_enforced_by_shows": ChartShow.objects.filter(
            station=station, kind__in=("weekly", "year_end"),
        ).exclude(code="").exists(),
        **({"vote_multiplier": config.vote_multiplier} if request.user.is_superuser else {}),
        "presenter_show_id": assigned.pk if assigned else None,
        "is_presenter": bool(assigned),
        "assignment_required": not request.user.is_superuser and not hasattr(request, "admin_station") and assigned is None,
        "shows": [serialize(s) for s in
                  visible.order_by("kind", "name", "id")],
        **({"nfm_auto_recovery": {
            "recovered_messages": ReviewAudit.objects.filter(station=station, action="nfm50_recovery", actor__isnull=True).count(),
            "unmatched_messages": UnassignedVote.objects.filter(station=station, state="auto_unmatched").count(),
            "excluded_messages": UnassignedVote.objects.filter(station=station, state="auto_excluded").count(),
        }} if station == "national_fm" and request.user.is_superuser else {}),
        "unassigned_pending": UnassignedVote.objects.filter(
            station=station, state="pending"
        ).count() if request.user.is_superuser or hasattr(request, "admin_station") else 0,
    })


def parsed_bool(data, key, default=False):
    value = data.get(key, default)
    if type(value) is not bool:
        raise ValueError(f"{key} must be true or false.")
    return value


def parsed_int(data, key, default, lower, upper):
    value = data.get(key, default)
    if type(value) is not int or not lower <= value <= upper:
        raise ValueError(f"Invalid {key}.")
    return value


def parsed_time(data, key, default):
    value = data.get(key, default)
    if not isinstance(value, str):
        raise ValueError(f"Invalid {key}.")
    try:
        return time.fromisoformat(value)
    except ValueError as exc:
        raise ValueError(f"Invalid {key}.") from exc


def parsed_datetime(data, key):
    value = data.get(key)
    if not value:
        return None
    if not isinstance(value, str) or len(value) > 40:
        raise ValueError(f"Invalid {key}.")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise ValueError(f"Invalid {key}.") from exc
    if timezone.is_naive(parsed):
        parsed = timezone.make_aware(parsed, ZoneInfo(settings.TIME_ZONE))
    return parsed


def parsed_optional_broadcast_time(data, key):
    """On-air metadata is independent of voting opening and closing times."""
    value = data.get(key, "")
    if value in (None, ""):
        return None
    if not isinstance(value, str) or not re.fullmatch(r"\d{2}:\d{2}", value):
        raise ValueError(f"Invalid {key}; use 24-hour HH:MM.")
    try:
        return time.fromisoformat(value)
    except ValueError as exc:
        raise ValueError(f"Invalid {key}.") from exc


@require_POST
@api_access("admin", station_admin_right="shows")
def save_show(request):
    return save_show_settings(request, get_active_station(request), json.loads(request.body))


def save_show_settings(request, station, data):
    if not isinstance(data, dict):
        raise ValueError("Expected show settings.")
    show_id = data.get("id")
    if show_id is not None and (type(show_id) is not int or show_id <= 0):
        raise ValueError("Invalid chart show ID.")
    name = data.get("name")
    code = data.get("code")
    if not isinstance(name, str) or not 2 <= len(name.strip()) <= 120:
        raise ValueError("Chart show name must contain 2–120 characters.")
    if not isinstance(code, str) or not re.fullmatch(
        r"[A-Z0-9]{2,16}", code.strip().upper()
    ):
        raise ValueError("Voting code must contain 2–16 letters or numbers.")
    name = name.strip()
    code = code.strip().upper()
    presenter = data.get("presenter_name", "")
    if not isinstance(presenter, str) or len(presenter.strip()) > 120:
        raise ValueError("Presenter must be a name up to 120 characters.")
    presenter = presenter.strip()
    broadcast_start = parsed_optional_broadcast_time(data, "broadcast_start")
    broadcast_end = parsed_optional_broadcast_time(data, "broadcast_end")
    if broadcast_end and not broadcast_start:
        raise ValueError("A broadcast end time requires a starting time.")
    kind = data.get("kind", "weekly")
    mode = data.get("schedule_mode", "weekly")
    if kind not in {"weekly", "year_end"}:
        raise ValueError("Choose a regular or year-end chart.")
    if mode not in {"weekly", "manual", "campaign"}:
        raise ValueError("Invalid voting schedule mode.")
    if kind == "year_end" and mode != "campaign":
        raise ValueError("End-of-year Top 50 must use an exact-date voting campaign.")
    size = parsed_int(data, "chart_size", 50 if kind == "year_end" else 20, 1, 100)
    if kind == "year_end" and size != 50:
        raise ValueError("Annual charts must be Top 50.")
    limit = parsed_int(data, "daily_limit", 5, 1, 100)
    broadcast = parsed_int(data, "broadcast_weekday", 5, 0, 6)
    start_day = parsed_int(data, "opens_weekday", 0, 0, 6)
    end_day = parsed_int(data, "closes_weekday", 5, 0, 6)
    start_time = parsed_time(data, "opens_time", "08:00")
    end_time = parsed_time(data, "closes_time", "18:00")
    enabled = parsed_bool(data, "is_enabled", False)
    manual_open = parsed_bool(data, "manual_open", False)
    start = parsed_datetime(data, "campaign_start")
    end = parsed_datetime(data, "campaign_end")
    if mode == "campaign" and enabled and (not start or not end or start >= end):
        raise ValueError("An enabled campaign requires a valid opening and closing date.")
    if mode == "campaign" and start and end and start >= end:
        raise ValueError("Campaign closing time must be after opening.")
    if (mode == "weekly" and start_day == end_day and
            end_time <= start_time):
        raise ValueError("A weekly voting window must have a non-zero duration.")

    with transaction.atomic():
        lock_station(station)
        show = (ChartShow.objects.select_for_update().filter(
            id=show_id, station=station
        ).first() if show_id is not None else None)
        if show_id is not None and show is None:
            return JsonResponse({"error": "Chart show not found."}, status=404)
        from apps.voting.video_countdown import STATION, CODE
        closing_video = bool(station == STATION and show and not enabled and show.accepts_at(timezone.now()))
        if station == STATION:
            if not show or code != CODE or kind != "year_end" or mode != "campaign" or size != 50 or limit != 5:
                raise ValueError("Use the existing Video Top 50 with five daily votes and campaign dates.")
            if enabled and not show.eligible_editions.filter(status="locked").exists():
                raise ValueError("Save campaign dates, then publish the 200-video shortlist before enabling voting.")
            if closing_video:
                end = timezone.now()
        if show and (show.kind == "legacy" or show.is_archived):
            raise ValueError("Historical or archived shows cannot be edited.")
        if (show and show.code != code and show.accepts_at(timezone.now())
                and not parsed_bool(data, "confirm_live_code_change", False)):
            raise ValueError(
                "Voting is currently open. Confirm this code change: "
                "listeners using the previous code will be sent to review. "
                "Previous votes and archives remain assigned to their show."
            )
        if ChartShow.objects.filter(
            station=station, code=code
        ).exclude(pk=show.pk if show else None).exists():
            raise ValueError("This voting code is already used by another chart show.")
        if ChartShow.objects.filter(
            station=station, name__iexact=name
        ).exclude(pk=show.pk if show else None).exists():
            raise ValueError("A chart show with this name already exists.")
        before = serialize(show) if show else None
        if show and show.kind != kind and (
            show.raw_votes.exists() or show.published_charts.exists()
        ):
            raise ValueError("Cannot change the type of a show containing votes or archives.")
        if show and show.chart_size != size and show.eligible_editions.filter(
            status="locked", voting_end__gte=timezone.localdate(),
        ).exists():
            raise ValueError("A published eligible list uses this official chart size for an ongoing or upcoming edition. You can change the number of positions shown on the live chart.")
        if show and show.eligible_editions.filter(status="locked").exists():
            # Preserve period boundaries for immutable candidate lists.
            if (
                show.schedule_mode != mode
                or show.broadcast_weekday != broadcast
                or show.campaign_start != start
                or (show.campaign_end != end and not closing_video)
            ):
                raise ValueError(
                    "Published candidate lists lock the programme schedule."
                )
        changed_at = timezone.now()
        previous = copy(show) if show else None
        if show:
            record_elapsed_closes(show, changed_at)
        show = show or ChartShow(station=station)
        show.name = name
        show.presenter_name = presenter
        show.broadcast_start = broadcast_start
        show.broadcast_end = broadcast_end
        show.code = code
        show.kind = kind
        show.schedule_mode = mode
        show.is_enabled = enabled
        show.manual_open = manual_open
        show.broadcast_weekday = broadcast
        show.opens_weekday = start_day
        show.closes_weekday = end_day
        show.opens_time = start_time
        show.closes_time = end_time
        show.campaign_start = start
        show.campaign_end = end
        show.chart_size = size
        show.daily_limit = limit
        try:
            show.save()
            if previous and previous.accepts_at(changed_at) and not show.accepts_at(changed_at):
                queue_close(previous, changed_at)
        except IntegrityError as exc:
            raise ValueError("A chart show already uses this code.") from exc
        ReviewAudit.objects.create(
            station=station, actor=request.user,
            action="chart_show_saved",
            details={"show_id": show.pk, "before": before, "after": serialize(show)},
        )
    return JsonResponse({"ok": True, "show": serialize(show)})


@require_POST
@api_access("admin", station_admin_right="shows")
def close_voting_now(request):
    """Close this edition immediately; keep the recurring programme configured."""
    data = json.loads(request.body)
    if set(data) != {"id"} or type(data["id"]) is not int or data["id"] <= 0:
        raise ValueError("Choose a valid chart show.")
    station = get_active_station(request)
    with transaction.atomic():
        lock_station(station)
        show = ChartShow.objects.select_for_update().filter(
            pk=data["id"], station=station, is_archived=False,
        ).exclude(kind="legacy").first()
        if show is None:
            return JsonResponse({"error": "Chart show not found for this station."}, status=404)
        now = timezone.now()
        record_elapsed_closes(show, now)
        if not show.accepts_at(now):
            return JsonResponse({"error": "Voting is already closed for this programme."}, status=409)

        from apps.voting.video_countdown import STATION
        scheduled_close = None
        if show.schedule_mode == "weekly":
            scheduled_close = next_weekly_close(show, now)
            EarlyVotingClosure.objects.create(show=show, closed_at=now, scheduled_close=scheduled_close)
            queue_close(show, now, scheduled_close=scheduled_close)
        elif show.schedule_mode == "campaign":
            queue_close(show, now)
            show.campaign_end = now
            show.save(update_fields=["campaign_end", "updated_at"])
        else:
            queue_close(show, now)
            show.manual_open = False
            show.save(update_fields=["manual_open", "updated_at"])
        ReviewAudit.objects.create(
            station=station, actor=request.user, action="chart_voting_closed",
            details={"show_id": show.pk, "closed_at": now.isoformat(),
                     "scheduled_close": scheduled_close.isoformat() if scheduled_close else None,
                     "schedule_mode": show.schedule_mode},
        )
    message = ("Voting closed. Super Admin can publish the final video countdown."
               if station == STATION else
               "Voting closed. The chart will be saved in Chart archives after vote processing finishes.")
    return JsonResponse({"ok": True, "show": serialize(show), "message": message})


@require_POST
@api_access("admin")
def archive_show(request):
    data = json.loads(request.body)
    show_id = data.get("id")
    if type(show_id) is not int or show_id <= 0:
        raise ValueError("Invalid chart show.")
    with transaction.atomic():
        station = get_active_station(request)
        lock_station(station)
        show = ChartShow.objects.select_for_update().filter(
            station=station, id=show_id, kind__in=("weekly", "year_end")
        ).first()
        if not show:
            return JsonResponse({"error": "Chart show not found."}, status=404)
        changed_at = timezone.now()
        record_elapsed_closes(show, changed_at)
        if show.accepts_at(changed_at):
            queue_close(show, changed_at)
        show.is_enabled = False
        show.is_archived = True
        show.save(update_fields=["is_enabled", "is_archived", "updated_at"])
        ReviewAudit.objects.create(
            station=station, actor=request.user, action="chart_show_archived",
            details={"show_id": show.pk, "name": show.name, "code": show.code},
        )
    return JsonResponse({"ok": True})


@require_POST
@api_access("admin", station_admin_right="shows")
def set_routing_policy(request):
    data = json.loads(request.body)
    enable = parsed_bool(data, "require_codes")
    station = get_active_station(request)
    with transaction.atomic():
        lock_station(station)
        # A station must be allowed to require valid chart codes BEFORE
        # opening its voting windows. Invalid/uncoded messages are safely
        # held in UnassignedVote, rather than leaking into a legacy chart.
        config, _ = StationVotingConfig.objects.get_or_create(station=station)
        if not enable and ChartShow.objects.filter(
            station=station, kind__in=("weekly", "year_end"),
        ).exclude(code="").exists():
            raise ValueError(
                "Programme codes are mandatory at a station with configured "
                "chart shows. Uncoded votes must not enter historical charts."
            )
        config.require_codes = enable
        config.save(update_fields=["require_codes", "updated_at"])
        ReviewAudit.objects.create(
            station=station, actor=request.user, action="voting_code_policy",
            details={"require_codes": enable},
        )
    return JsonResponse({"ok": True, "require_codes": enable})


def sender_controls(user, rows):
    if not user.is_superuser:
        return {}
    keys = {row.pk: sender_block_key(row.provider, row.sender) for row in rows}
    blocked = set(BlockedVotingPhone.objects.filter(pk__in=set(keys.values())).values_list("pk", flat=True))
    return {pk: ("unblock" if key in blocked else "block") for pk, key in keys.items() if key}


@require_POST
@api_access("admin")
def change_sender_block(request):
    if not request.user.is_superuser:
        return JsonResponse({"error": "Super admin access required."}, status=403)
    data = json.loads(request.body)
    queues = {"spam": SuspectedSpamVote, "unassigned": UnassignedVote}
    if (not isinstance(data, dict) or data.get("queue") not in queues
            or type(data.get("id")) is not int or data.get("action") not in ("block", "unblock")):
        raise ValueError("Choose a held message and sender action.")
    station = get_active_station(request)
    with transaction.atomic():
        row = queues[data["queue"]].objects.filter(station=station, pk=data["id"]).first()
        if row is None:
            return JsonResponse({"error": "Message not found."}, status=404)
        key = sender_block_key(row.provider, row.sender)
        if not key:
            raise ValueError("This message has no identifiable voting phone number.")
        if data["action"] == "block":
            _, changed = BlockedVotingPhone.objects.get_or_create(pk=key)
        else:
            changed, _ = BlockedVotingPhone.objects.filter(pk=key).delete()
        if changed:
            ReviewAudit.objects.create(station=station, actor=request.user,
                action="sender_" + data["action"], details={"queue": data["queue"], "message_row": row.pk})
    return JsonResponse({"ok": True})


@require_GET
@api_access("admin", station_admin_right="review")
def unassigned_list(request):
    station = get_active_station(request)
    rows = UnassignedVote.objects.filter(
        station=station, state="pending",
    ).select_related("intended_show").order_by("-received_at", "-id")
    meta = {}
    if "page" in request.GET:
        rows = Paginator(rows, 10).get_page(request.GET["page"])
        meta = {"page": rows.number, "pages": rows.paginator.num_pages, "total": rows.paginator.count}
    else:
        rows = rows[:100]
    controls = sender_controls(request.user, rows)
    suggestions = {}
    if station == "radio_zimbabwe" and request.GET.get("suggest") == "1":
        from apps.voting.held_recovery import assess, catalogue_index, target_show
        try:
            show = target_show()
        except ChartShow.DoesNotExist:
            show = None
        if show:
            index = catalogue_index()
            for row in rows:
                _, suggestion = assess(row, show, index)
                if suggestion:
                    suggestions[row.pk] = {**suggestion, "show_id": show.pk}
    return JsonResponse({**meta, "items": [
        {"id": x.pk, "text": x.text, "reason": x.reason, "sender_action": controls.get(x.pk),
         "listener": "••••" + x.sender[-4:],
         "code": x.submitted_code,
         "intended_show_id": x.intended_show_id,
         "intended_show": x.intended_show.name if x.intended_show_id else None,
         "vote_text": x.vote_text, "suggestion": suggestions.get(x.pk),
         "received_at": x.received_at.isoformat()} for x in rows
    ]})


@require_POST
@api_access("admin", station_admin_right="review")
def assign_unassigned(request):
    data = json.loads(request.body)
    record_id = data.get("id")
    show_id = data.get("show_id")
    body = data.get("vote_text")
    if type(record_id) is not int or type(show_id) is not int:
        raise ValueError("Invalid unassigned vote or show.")
    if not isinstance(body, str) or not 3 <= len(body.strip()) <= 100:
        raise ValueError("Please enter a valid Artist - Song.")
    station = get_active_station(request)
    valid, error = validate_submission(body.strip(), station)
    if not valid:
        raise ValueError(error)
    with transaction.atomic():
        lock_station(station)
        row = UnassignedVote.objects.select_for_update().filter(
            station=station, pk=record_id, state="pending",
        ).first()
        show = ChartShow.objects.filter(station=station, pk=show_id).first()
        if not row or not show:
            return JsonResponse({"error": "Vote or chart show not found."}, status=403 if hasattr(request, "admin_station") else 404)
        if row.intended_show_id is not None and row.intended_show_id != show.pk:
            raise ValueError("A coded vote cannot be reassigned to a different chart show.")
        # Manual voting mode has no historical opening/closing timestamps:
        # checking today's manual_open state against a past receipt is NOT
        # sufficient proof that the show was open back then. The webhook
        # already recorded that this message arrived while closed.
        if row.reason == "show_closed":
            raise ValueError(
                "This vote was received while its chart show was closed. "
                "Opening voting later cannot retroactively count it."
            )
        if not show.accepts_at(row.received_at):
            raise ValueError("This show was not open when the vote was received.")
        event, created = InboundEvent.objects.get_or_create(
            provider=row.provider, station=station, message_id=row.message_id,
            defaults={
                "sender": row.sender, "text": row.text, "vote_text": body.strip(),
                "chart_show": show, "submitted_code": show.code,
                "received_at": row.received_at,
            },
        )
        if not created:
            raise ValueError("This message has already been processed.")
        row.state = "assigned"
        row.resolved_show = show
        row.save(update_fields=["state", "resolved_show"])
        ReviewAudit.objects.create(
            station=station, actor=request.user, action="unassigned_resolved",
            details={"unassigned_id": row.pk, "chart_show_id": show.pk},
        )
    return JsonResponse({"ok": True, "event_id": event.pk})


@require_POST
@api_access("admin", station_admin_right="review")
def dismiss_unassigned(request):
    data = json.loads(request.body)
    record_id = data.get("id")
    if type(record_id) is not int or record_id <= 0:
        raise ValueError("Invalid unassigned vote.")
    station = get_active_station(request)
    with transaction.atomic():
        lock_station(station)
        record = UnassignedVote.objects.select_for_update().filter(
            station=station, id=record_id, state="pending",
        ).first()
        if record is None:
            return JsonResponse({"error": "Unassigned vote not found."}, status=403 if hasattr(request, "admin_station") else 404)
        record.state = "dismissed"
        record.save(update_fields=["state"])
        ReviewAudit.objects.create(
            station=station, actor=request.user, action="unassigned_dismissed",
            details={"unassigned_id": record.pk, "reason": record.reason},
        )
    return JsonResponse({"ok": True})


@require_POST
@api_access("admin")
def set_station_multiplier(request):
    """Update only the super-admin's current station, with an audit record.

    This changes live chart *points*, not authentic vote counts. Previously
    published chart editions retain the multiplier captured at publication.
    """
    data = json.loads(request.body)
    if not isinstance(data, dict) or set(data) != {"multiplier"}:
        raise ValueError("Provide only the vote multiplier.")
    multiplier = data["multiplier"]
    if type(multiplier) is not int or not 1 <= multiplier <= 10:
        raise ValueError("Choose a whole-number multiplier from 1 to 10.")
    station = get_active_station(request)
    with transaction.atomic():
        lock_station(station)
        config, _ = StationVotingConfig.objects.select_for_update().get_or_create(
            station=station
        )
        before = config.vote_multiplier
        if before != multiplier:
            config.vote_multiplier = multiplier
            config.save(update_fields=["vote_multiplier", "updated_at"])
            ReviewAudit.objects.create(
                station=station, actor=request.user,
                action="vote_multiplier",
                details={
                    "old_multiplier": before,
                    "new_multiplier": multiplier,
                    "scope": "live_chart_points_only",
                    "published_charts_unchanged": True,
                },
            )
    return JsonResponse({"ok": True, "station": station, "vote_multiplier": multiplier})


@require_GET
@api_access("admin", station_admin_right="review")
def suspicious_votes(request):
    """Central administrator sees only the selected station's held messages."""
    station = get_active_station(request)
    rows = SuspectedSpamVote.objects.filter(
        station=station, state="pending",
    ).select_related("chart_show").order_by("-received_at", "-pk")[:100]
    controls = sender_controls(request.user, rows)
    return JsonResponse({
        "station": station,
        "pending": SuspectedSpamVote.objects.filter(
            station=station, state="pending"
        ).count(),
        "items": [{
            "id": row.pk,
            "listener": "••••" + row.sender[-4:],
            "sender_action": controls.get(row.pk),
            "text": row.vote_text,
            "show": row.chart_show.name if row.chart_show else "Historical chart",
            "reason": row.reason,
            "received_at": row.received_at.isoformat(),
        } for row in rows],
    })


@require_POST
@api_access("admin", station_admin_right="review")
def review_suspicious_vote(request):
    """Approve only a previously held authentic message, not an arbitrary vote.

    Releasing still runs normal daily limits, duplication and AI verification.
    The original station, chart show and receipt timestamp cannot be changed.
    A finalized chart period cannot be modified retroactively.
    """
    data = json.loads(request.body)
    if not isinstance(data, dict) or set(data) != {"id", "action"}:
        raise ValueError("Expected flagged vote ID and review action.")
    record_id, action = data["id"], data["action"]
    if type(record_id) is not int or record_id <= 0:
        raise ValueError("Invalid suspicious vote ID.")
    if action not in ("release", "dismiss"):
        raise ValueError("Choose release or dismiss.")

    try:
        state, event_id = resolve_flagged_vote(get_active_station(request), record_id, action, request.user)
    except SuspectedSpamVote.DoesNotExist:
        return JsonResponse({"error": "Flagged vote not found."}, status=403 if hasattr(request, "admin_station") else 404)
    return JsonResponse({"ok": True, "state": state, "event_id": event_id})


def resolve_flagged_vote(station, record_id, action, actor):
    if action not in ("release", "dismiss"):
        raise ValueError("Choose release or dismiss.")
    with transaction.atomic():
        lock_station(station)
        record = SuspectedSpamVote.objects.select_for_update().filter(
            station=station, pk=record_id, state="pending",
        ).first()
        if record is None:
            raise SuspectedSpamVote.DoesNotExist
        event_id = None
        if action == "release":
            if record.chart_show and record.chart_show.station != station:
                raise ValueError("Flagged vote belongs to another station.")
            # A flagged vote cannot be inserted after an official snapshot was
            # locked, preventing a mismatch between live and archived totals.
            date_received = timezone.localtime(record.received_at).date()
            if WeeklyChart.objects.filter(
                station=station, chart_show=record.chart_show,
                is_finalized=True,
                week_start__lte=date_received, week_end__gte=date_received,
            ).exists():
                raise ValueError(
                    "This voting period has a published chart. "
                    "Keep this flagged message for audit instead."
                )
            event, created = InboundEvent.objects.get_or_create(
                provider=record.provider, station=station,
                message_id=record.message_id,
                defaults={
                    "sender": record.sender, "text": record.text,
                    "vote_text": record.vote_text,
                    "submitted_code": record.submitted_code,
                    "chart_show": record.chart_show,
                    "received_at": record.received_at, "media_type": "",
                },
            )
            if not created:
                raise ValueError("This message has already entered the voting pipeline.")
            event_id = event.pk
        record.state = "released" if action == "release" else "dismissed"
        record.resolved_by = actor
        record.resolved_at = timezone.now()
        record.save(update_fields=["state", "resolved_by", "resolved_at"])
        ReviewAudit.objects.create(
            station=station, actor=actor,
            action="spam_released" if action == "release" else "spam_dismissed",
            details={
                "flag_id": record.pk, "reason": record.reason,
                "chart_show_id": record.chart_show_id,
                "event_id": event_id,
            },
        )
    return record.state, event_id


@require_GET
@api_access("admin")
def get_station_multiplier(request):
    from apps.charts.multiplier import station_multiplier
    return JsonResponse({"vote_multiplier": station_multiplier(get_active_station(request))})


@require_POST
@api_access("admin", station_admin_right="review")
def recover_held_batch(request):
    """Scan a stable receipt range in small batches without changing ambiguous votes."""
    from collections import Counter
    from django.db.models import Max, Q
    from apps.voting.held_recovery import STATION, assess, catalogue_index, recover, target_show

    if get_active_station(request) != STATION or not request.user.is_superuser:
        return JsonResponse({"error": "Radio Zimbabwe administrator access required."}, status=403)
    data = json.loads(request.body)
    apply = data.get("apply", False)
    if type(apply) is not bool:
        raise ValueError("Invalid recovery mode.")
    rows = UnassignedVote.objects.filter(station=STATION, state="pending")
    show = target_show()
    assessor = assess
    if data.get("suggestions_only"):
        from apps.voting.held_followup import review_suggestion
        first = ReviewAudit.objects.filter(station=STATION, action="held_vote_recovery",
            details__chart_show_id=show.pk).order_by("pk").first()
        if first is None:
            raise ValueError("Run initial recovery first.")
        rows = rows.filter(created_at__lte=first.created_at)
        assessor = review_suggestion
    end = data.get("through_id")
    if end is None and not apply:
        end = rows.aggregate(last=Max("pk"))["last"] or 0
    if type(end) is not int or end < 0:
        raise ValueError("Preview the held messages first.")
    rows = rows.filter(pk__lte=end)
    cursor = data.get("cursor")
    if cursor is not None:
        if not isinstance(cursor, list) or len(cursor) != 2 or type(cursor[1]) is not int:
            raise ValueError("Invalid recovery cursor.")
        moment = datetime.fromisoformat(cursor[0])
        rows = rows.filter(Q(received_at__gt=moment) | Q(received_at=moment, pk__gt=cursor[1]))
    page = list(rows.order_by("received_at", "pk")[:41])
    index = catalogue_index()
    counts = Counter()
    for row in page[:40]:
        status, _ = assessor(row, show, index)
        if status == "strong_match" and apply:
            status = recover(row.pk, show, index, request.user, assessor=assessor)
        counts[status] += 1
    return JsonResponse({"counts": counts, "through_id": end,
                         "cursor": [page[39].received_at.isoformat(), page[39].pk] if len(page) > 40 else None})


@require_GET
@api_access("admin", station_admin_right="review")
def recovery_count_audit(request):
    from django.db import connection
    from apps.voting.held_followup import count_audit
    from apps.voting.held_recovery import STATION, target_show
    if get_active_station(request) != STATION or not request.user.is_superuser:
        return JsonResponse({"error": "Radio Zimbabwe administrator access required."}, status=403)
    with transaction.atomic():
        if connection.vendor == "postgresql":
            with connection.cursor() as cursor:
                cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        return JsonResponse(count_audit(target_show()))


@require_POST
@api_access("admin", station_admin_right="review")
def preview_nfm50_recovery(request):
    """Preview or apply authentic held National FM receipts, for super admins."""
    from apps.voting.nfm_recovery import STATION, manifest, preview_day, apply_day
    if get_active_station(request) != STATION or not request.user.is_superuser:
        return JsonResponse({"error": "National FM super administrator access required."}, status=403)
    data = json.loads(request.body)
    if data.get("apply") is not None and data.get("apply") is not True:
        raise ValueError("Invalid recovery action.")
    if "token" not in data:
        return JsonResponse(manifest(data.get("through_id")))
    if not isinstance(data.get("token"), str) or not isinstance(data.get("day"), str):
        raise ValueError("Invalid preview day.")
    if data.get("apply") is True:
        return JsonResponse(apply_day(data["token"], data["day"], request.user))
    return JsonResponse(preview_day(data["token"], data["day"]))


@require_POST
@api_access("admin")
def power40_recovery(request):
    from apps.voting.power40_recovery import STATION, batch
    if not request.user.is_superuser or get_active_station(request) != STATION:
        return JsonResponse({"error": "Select Power FM as a super administrator."}, status=403)
    data = json.loads(request.body)
    run_id = data.get("run_id")
    if data.get("song_queue") is True:
        if set(data) - {"run_id", "song_queue"} or run_id is not None and type(run_id) is not int:
            raise ValueError("Invalid song review run.")
        from apps.voting.power_song_review import batch as song_batch
        return JsonResponse(song_batch(request.user, run_id))
    reconcile = data.get("reconcile", False)
    if (set(data) - {"run_id", "reconcile"} or type(reconcile) is not bool
            or run_id is not None and type(run_id) is not int):
        raise ValueError("Invalid Power FM recovery run.")
    try:
        return JsonResponse(batch(request.user, run_id, reconcile=reconcile))
    except (ChartShow.DoesNotExist, ReviewAudit.DoesNotExist):
        raise ValueError("The Power FM Top 40 programme or recovery run was not found.")
