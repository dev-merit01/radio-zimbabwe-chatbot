"""Public compatibility handshake; never returns staff, votes or credentials."""

import re

import requests
from django.core.cache import cache
from django.http import JsonResponse
from django.views.decorators.http import require_GET


@require_GET
def status(request):
    return JsonResponse(
        {"application": "radio-zimbabwe-voting-studio", "desktop_api": 1}
    )


MANIFEST_URL = (
    "https://github.com/dev-merit01/radio-zimbabwe-chatbot/releases/latest/download/latest.json"
)


def published_version():
    # Only publish a version hint. The installed client independently checks its
    # built-in release feed and verifies the installer signature.
    try:
        response = requests.get(MANIFEST_URL, timeout=(8, 10))
        response.raise_for_status()
        manifest = response.json()
        version = manifest["version"]
        if manifest["platforms"]["windows-x86_64"]["signature"] and re.fullmatch(r"[0-9]{1,6}(?:\.[0-9]{1,6}){2}", version):
            return version
    except (requests.RequestException, ValueError, TypeError, KeyError):
        pass
    return ""


@require_GET
def release(request):
    if not request.user.is_authenticated:
        return JsonResponse({"error": "Sign in to check for updates."}, status=401)
    version = cache.get_or_set("airvote:windows:release:v1", published_version, timeout=60)
    return JsonResponse({"version": version}, status=200 if version else 503)
