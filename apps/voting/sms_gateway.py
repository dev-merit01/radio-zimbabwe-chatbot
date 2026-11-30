"""Station SMS transport and parsing. Song acceptance stays in VotingService."""

import hashlib
import hmac
import json
import re
import secrets
import uuid
from datetime import timedelta

from django.conf import settings
from django.core.cache import cache
from django.core.exceptions import RequestDataTooBig
from django.db import transaction
from django.http import JsonResponse
from django.utils import timezone
from django.utils.dateparse import parse_datetime
from django.views.decorators.csrf import csrf_exempt
from django.views.decorators.http import require_POST

from apps.accounts.context_processors import local_station_logo
from apps.charts.routing import route_vote
from .channels import normalized_phone
from .models import (
    ChartShow, InboundEvent, ReviewAudit, SmsGateway, SmsPairingCode, SmsReceipt,
    SmsVotingSettings, SuspectedSpamVote, UnassignedVote, WeeklyChart,
)
from .pipeline import lock_station
from .services import VotingService, parse_vote_input, validate_submission
from .spam_detection import suspected_spam_reason


def digest(value):
    return hmac.new(
        settings.SECRET_KEY.encode(), ("airvote-sms:" + value).encode(), hashlib.sha256
    ).hexdigest()


def issue_code(station, name, actor, gateway=None):
    code = secrets.token_hex(16)
    with transaction.atomic():
        entry = SmsPairingCode.objects.create(
            station=station, name=name, digest=digest(code), gateway=gateway,
            expires_at=timezone.now() + timedelta(minutes=15),
        )
        ReviewAudit.objects.create(
            station=station.pk, actor=actor, action="sms_pair_code",
            details={"pairing_id": entry.pk},
        )
    return code


def fail(code, status):
    return JsonResponse({"error": code}, status=status)


def envelope(request):
    if request.content_type != "application/json":
        raise ValueError
    try:
        body = request.body
    except RequestDataTooBig as exc:
        raise ValueError from exc
    data = json.loads(body) if len(body) <= 16384 else None
    if not isinstance(data, dict):
        raise ValueError
    return data


def limited(key, maximum):
    key = "sms-gateway:" + key
    cache.add(key, 0, timeout=60)
    try:
        return cache.incr(key) > maximum
    except ValueError:
        cache.add(key, 1, timeout=60)
        return False


def config_response(gateway, config):
    return {
        "gateway_id": str(gateway.pk), "station": gateway.station.name,
        "station_logo_url": gateway.station.logo_url or local_station_logo(gateway.station_id),
        "prefix": config.prefix, "max_songs": config.max_songs,
        "exact_count": config.exact_count, "enabled": config.enabled,
    }


@csrf_exempt
@require_POST
def pair(request):
    if limited("pair", 60):
        return fail("rate_limited", 429)
    try:
        data = envelope(request)
        code = data.get("code")
        expected_gateway = uuid.UUID(data["gateway_id"]) if data.get("gateway_id") is not None else None
        if not isinstance(code, str) or not re.fullmatch(r"[0-9a-f]{32}", code):
            raise ValueError
    except (ValueError, TypeError, AttributeError, UnicodeError):
        return fail("invalid_request", 400)
    with transaction.atomic():
        now = timezone.now()
        entry = SmsPairingCode.objects.select_for_update(of=("self",)).filter(
            digest=digest(code), used_at=None, expires_at__gt=now, station__is_active=True,
        ).first()
        if not entry or entry.gateway_id != expected_gateway:
            return fail("invalid_pairing_code", 403)
        config = SmsVotingSettings.objects.filter(station=entry.station, enabled=True).first()
        if not config:
            return fail("sms_disabled", 403)
        credential = secrets.token_urlsafe(32)
        if entry.gateway_id:
            gateway = SmsGateway.objects.select_for_update().filter(
                pk=entry.gateway_id, station=entry.station, revoked_at=None,
            ).first()
            if not gateway:
                return fail("invalid_pairing_code", 403)
            gateway.credential_digest = digest(credential)
            gateway.save(update_fields=["credential_digest"])
        else:
            gateway = SmsGateway.objects.create(
                station=entry.station, name=entry.name, credential_digest=digest(credential)
            )
        entry.used_at = now
        entry.save(update_fields=["used_at"])
        ReviewAudit.objects.create(
            station=entry.station_id, action="sms_gateway_rotated" if entry.gateway_id else "sms_gateway_paired",
            details={"gateway_id": str(gateway.pk)}
        )
    response = JsonResponse({**config_response(gateway, config), "credential": credential}, status=201)
    response["Cache-Control"] = "no-store"
    return response


def identity(request):
    auth = request.headers.get("Authorization", "")
    match = re.fullmatch(r"Bearer ([0-9a-f-]{36})\.([\w-]{43})", auth, re.ASCII)
    if match:
        try:
            return uuid.UUID(match[1]), digest(match[2])
        except ValueError:
            pass
    return None


def active_gateway(auth, *, lock=False):
    if auth is None:
        return None
    gateways = SmsGateway.objects
    if lock:
        gateways = gateways.select_for_update(of=("self",))
    gateway = gateways.filter(pk=auth[0], revoked_at=None, station__is_active=True).first()
    return gateway if gateway and hmac.compare_digest(gateway.credential_digest, auth[1]) else None


@csrf_exempt
@require_POST
def heartbeat(request):
    auth = identity(request)
    gateway = active_gateway(auth)
    if not gateway:
        return fail("invalid_credential", 401)
    if limited(f"{gateway.pk}:heartbeat", 30):
        return fail("rate_limited", 429)
    try:
        data = envelope(request)
        version = data.get("app_version")
        pending, failed = data.get("pending"), data.get("failed")
        ready = data.get("sim_ready")
        model = data.get("device_model", "")
        sdk = data.get("android_sdk")
        if (
            not isinstance(version, str) or not re.fullmatch(r"[A-Za-z0-9.+-]{1,32}", version)
            or type(ready) is not bool
            or not isinstance(model, str) or len(model) > 100 or (model and not model.isprintable())
            or (sdk is not None and (type(sdk) is not int or not 26 <= sdk <= 1000))
            or any(type(n) is not int or not 0 <= n <= 1_000_000 for n in (pending, failed))
        ):
            raise ValueError
    except (ValueError, UnicodeError):
        return fail("invalid_request", 400)
    SmsGateway.objects.filter(pk=gateway.pk, revoked_at=None).update(
        last_heartbeat=timezone.now(), app_version=version, sim_ready=ready,
        pending_count=pending, failed_count=failed, device_model=model, android_sdk=sdk,
    )
    config = SmsVotingSettings.objects.filter(station_id=gateway.station_id).first()
    if not config:
        return fail("sms_disabled", 403)
    return JsonResponse(config_response(gateway, config))


@csrf_exempt
@require_POST
def unpair(request):
    auth = identity(request)
    with transaction.atomic():
        gateway = active_gateway(auth, lock=True)
        if not gateway:
            return fail("invalid_credential", 401)
        gateway.revoked_at = timezone.now()
        gateway.sim_ready = False
        gateway.save(update_fields=["revoked_at", "sim_ready"])
        ReviewAudit.objects.create(
            station=gateway.station_id, action="sms_gateway_unpaired",
            details={"gateway_id": str(gateway.pk)},
        )
    return JsonResponse({"ok": True})


def split_choices(text):
    if "#" in text:
        return [choice.strip() for choice in re.split(r"[#\r\n]", text) if choice.strip()]
    choices = []
    for line in text.splitlines():
        parts = [part.strip() for part in re.split("[,;]", line)]
        # Punctuation also occurs in artist credits and titles. Split only
        # if every resulting item explicitly includes an artist/title pair.
        if len(parts) > 1 and all(
            (parsed := parse_vote_input(part)) and parsed[0] is not None for part in parts
        ):
            choices.extend(parts)
        elif line.strip():
            choices.append(line.strip())
    return choices


def unique_choices(text):
    unique = {}
    for choice in split_choices(text):
        key = " ".join(choice.casefold().split())
        unique.setdefault(key, choice)
    return list(unique.values())


def chart_safe(station, show, received_at, now):
    if show.kind != "legacy" and (
        show.updated_at > received_at
        or (show.schedule_mode == "manual" and now - received_at > timedelta(minutes=5))
    ):
        return False
    day = timezone.localdate(received_at)
    return not WeeklyChart.objects.filter(
        station=station, chart_show=show, is_finalized=True,
        week_start__lte=day, week_end__gte=day,
    ).exists()


def route_receipt(station, event_id, sender, original, text, received_at, now):
    show, vote_text, submitted_code, error = route_vote(station, text, received_at)
    intended = show
    if error == "show_closed" and submitted_code:
        intended = ChartShow.objects.filter(station=station, code=submitted_code).first()
    if show and not chart_safe(station, show, received_at, now):
        error = "sms_period_unconfirmed"
    common = {
        "provider": "sms", "station": station, "message_id": event_id, "sender": sender,
        "text": original, "vote_text": vote_text or text, "received_at": received_at,
        "submitted_code": submitted_code,
    }
    if error:
        UnassignedVote.objects.create(**common, reason=error, intended_show=intended)
        return "routing_review", intended
    reason = suspected_spam_reason(station, "sms", sender, vote_text, received_at)
    if reason:
        SuspectedSpamVote.objects.create(**common, chart_show=show, reason=reason)
        return "spam_review", show
    InboundEvent.objects.create(**common, chart_show=show)
    return "queued", show


@csrf_exempt
@require_POST
def messages(request):
    auth = identity(request)
    gateway = active_gateway(auth)
    if not gateway:
        return fail("invalid_credential", 401)
    if limited(f"{gateway.pk}:messages", 1800):
        return fail("rate_limited", 429)
    try:
        data = envelope(request)
        message_id = uuid.UUID(data.get("message_id", ""))
        sender = data.get("sender")
        text = data.get("message")
        received_at = parse_datetime(data.get("received_at", ""))
        if (
            not normalized_phone(sender) or len(sender) > 64
            or not isinstance(text, str) or not 1 <= len(text) <= 2048
            or "\x00" in text or not received_at or timezone.is_naive(received_at)
        ):
            raise ValueError
        text.encode("utf-8")  # Reject invalid Unicode before writing to the database.
        received_at = received_at.astimezone(timezone.now().tzinfo)
        fingerprint = digest(json.dumps([sender, text, received_at.isoformat()], ensure_ascii=True))
    except (ValueError, TypeError, AttributeError, OverflowError, UnicodeError):
        return fail("invalid_request", 400)

    with transaction.atomic():
        gateway = active_gateway(auth, lock=True)
        if not gateway:
            return fail("invalid_credential", 401)
        station = gateway.station_id
        receipt = SmsReceipt.objects.filter(gateway=gateway, message_id=message_id).first()
        if receipt:
            if not hmac.compare_digest(receipt.digest, fingerprint):
                return fail("message_id_conflict", 409)
            return acknowledge(receipt, duplicate=True)
        now = timezone.now()
        if received_at > now + timedelta(minutes=2) or received_at < now - timedelta(days=7):
            return fail("receipt_time_out_of_range", 422)
        lock_station(station)
        config = SmsVotingSettings.objects.filter(station_id=station, enabled=True).first()
        if not config:
            return fail("sms_disabled", 403)
        match = re.fullmatch(re.escape(config.prefix) + r"[\s:]+(.+)", text.strip(), re.I | re.S)
        if not match or not match[1].strip() or re.search(
            r"\b(?:otp|one[- ]time password|verification code)\b[^\d\n]{0,28}\d{4,8}\b"
            r"|\b(?:transaction alert|never share this code)\b",
            text, re.I,
        ):
            return fail("ineligible_message", 422)
        disposition, show = route_receipt(
            station, f"{gateway.pk}:{message_id}", sender, text, match[1].strip(), received_at, now
        )
        receipt = SmsReceipt.objects.create(
            gateway=gateway, message_id=message_id, received_at=received_at, digest=fingerprint,
            max_songs=config.max_songs, exact_count=config.exact_count,
            disposition=disposition, chart_show=show,
        )
        gateway.last_received = max(gateway.last_received or received_at, received_at)
        gateway.save(update_fields=["last_received"])
    return acknowledge(receipt)


def acknowledge(receipt, duplicate=False):
    return JsonResponse({
        "accepted": True, "message_id": str(receipt.message_id),
        "duplicate": duplicate, "disposition": receipt.disposition,
    }, status=200 if duplicate else 202)


def record_choices(event):
    gateway_id, message_id = event.message_id.split(":", 1)
    receipt = SmsReceipt.objects.get(gateway_id=gateway_id, message_id=message_id)
    choices = unique_choices(event.vote_text)
    if not choices or len(choices) > receipt.max_songs or (receipt.exact_count and len(choices) != receipt.max_songs):
        event.reply = f"SMS must contain {'exactly' if receipt.exact_count else 'up to'} {receipt.max_songs} distinct choices."
        event.sms_outcomes = [{"status": "rejected", "reason": "song_count", "count": len(choices)}]
    else:
        service = VotingService("sms", normalized_phone(event.sender), event.station)
        results = []
        for position, choice in enumerate(choices):
            single_line = re.sub(r"[\t\r\n]+", " ", choice)
            valid, reason = validate_submission(single_line)
            if valid and single_line.lower() not in {"start", "/start", "help", "/help"}:
                reason = service.handle_incoming_text(
                    single_line, vote_date=timezone.localdate(event.received_at),
                    chart_show=event.chart_show, submitted_code=event.submitted_code,
                    receipt=event, receipt_choice=position,
                )
            recorded = event.recorded_vote.filter(receipt_choice=position).exists()
            results.append({
                "choice": position, "status": "queued" if recorded else "rejected",
                **({} if recorded else {"reason": reason or "Invalid song choice."}),
            })
        event.sms_outcomes = results
        count = sum(item["status"] == "queued" for item in results)
        event.reply = f"{count} of {len(choices)} song choices queued for verification."
    event.sms_rejected_count = sum(
        item.get("count", 1) for item in event.sms_outcomes if item["status"] == "rejected"
    )
    event.save(update_fields=["sms_outcomes", "sms_rejected_count"])
