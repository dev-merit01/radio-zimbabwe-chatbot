"""Station-scoped SMS gateway controls for AirVote administrators."""

import json
import re
import uuid
from datetime import timedelta

from django.db import transaction
from django.db.models import Count
from django.http import JsonResponse
from django.utils import timezone
from django.views.decorators.http import require_GET, require_POST

from apps.accounts.context_processors import get_active_station
from apps.accounts.models import BroadcastStation
from apps.voting.models import ReviewAudit, SmsGateway, SmsVotingSettings
from apps.voting.pipeline import lock_station
from apps.voting.sms_gateway import issue_code
from .workspace import api_access


@require_GET
@api_access("admin")
def list_gateways(request):
    station = get_active_station(request)
    config = SmsVotingSettings.objects.filter(station_id=station).first() or SmsVotingSettings()
    cutoff = timezone.now() - timedelta(minutes=40)
    devices = SmsGateway.objects.filter(station_id=station).annotate(
        forwarded=Count("receipts")
    ).order_by("-created_at")[:100]
    return JsonResponse({
        "settings": {
            "enabled": config.enabled, "prefix": config.prefix,
            "max_songs": config.max_songs, "exact_count": config.exact_count,
        },
        "gateways": [
            {
                "id": device.pk, "name": device.name, "app_version": device.app_version,
                "device_model": device.device_model, "android_sdk": device.android_sdk,
                "online": bool(device.last_heartbeat and device.last_heartbeat >= cutoff and not device.revoked_at),
                "revoked": bool(device.revoked_at), "sim_ready": device.sim_ready,
                "last_heartbeat": device.last_heartbeat, "last_received": device.last_received,
                "forwarded": device.forwarded, "pending": device.pending_count,
                "failed": device.failed_count,
            }
            for device in devices
        ],
    })


@require_POST
@api_access("admin")
def save_settings(request):
    data = json.loads(request.body)
    enabled, prefix = data.get("enabled"), data.get("prefix")
    maximum, exact = data.get("max_songs"), data.get("exact_count")
    if (
        type(enabled) is not bool or type(exact) is not bool
        or type(maximum) is not int or maximum not in {3, 5}
        or not isinstance(prefix, str) or not re.fullmatch(r"[A-Z][A-Z0-9]{1,15}", prefix)
    ):
        raise ValueError("Choose three or five songs and enter a 2–16 character uppercase vote prefix.")
    station = get_active_station(request)
    with transaction.atomic():
        lock_station(station)
        values = {"enabled": enabled, "prefix": prefix, "max_songs": maximum, "exact_count": exact}
        SmsVotingSettings.objects.update_or_create(station_id=station, defaults=values)
        ReviewAudit.objects.create(
            station=station, actor=request.user, action="sms_voting_settings", details=values
        )
    return JsonResponse({"ok": True})


@require_POST
@api_access("admin")
def pair_gateway(request):
    data = json.loads(request.body)
    station = BroadcastStation.objects.filter(pk=get_active_station(request), is_active=True).first()
    if not station or not SmsVotingSettings.objects.filter(station=station, enabled=True).exists():
        raise ValueError("Enable SMS voting for this station first.")
    gateway = None
    if data.get("gateway_id") is not None:
        gateway = SmsGateway.objects.filter(
            station=station, pk=device_id(data), revoked_at=None
        ).first()
        if not gateway:
            return JsonResponse({"error": "Gateway not available at this station."}, status=404)
        name = gateway.name
    else:
        name = data.get("name")
        if not isinstance(name, str) or not 1 <= len(name.strip()) <= 80:
            raise ValueError("Enter a gateway name between 1 and 80 characters.")
    code = issue_code(station, name.strip(), request.user, gateway)
    response = JsonResponse({"code": code, "station": station.pk, "expires_in_seconds": 900}, status=201)
    response["Cache-Control"] = "no-store"
    return response


def device_id(data):
    try:
        return uuid.UUID(data.get("gateway_id", ""))
    except (ValueError, TypeError, AttributeError) as exc:
        raise ValueError("Invalid gateway ID.") from exc


@require_POST
@api_access("admin")
def revoke_gateway(request):
    station = get_active_station(request)
    gateway_id = device_id(json.loads(request.body))
    with transaction.atomic():
        count = SmsGateway.objects.filter(
            station_id=station, pk=gateway_id, revoked_at=None,
        ).update(revoked_at=timezone.now(), sim_ready=False)
        if not count:
            return JsonResponse({"error": "Gateway not available at this station."}, status=404)
        ReviewAudit.objects.create(
            station=station, actor=request.user, action="sms_gateway_revoked",
            details={"gateway_id": str(gateway_id)},
        )
    return JsonResponse({"ok": True})
