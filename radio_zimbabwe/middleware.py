from django.http import JsonResponse, HttpResponseForbidden


class WorkspaceSecurityMiddleware:
    """Protect staff responses from caching and require a real station assignment."""

    def __init__(self, get_response):
        self.get_response = get_response

    def __call__(self, request):
        if request.path == "/admin/login/" and not request.user.is_authenticated:
            from django.shortcuts import redirect

            return redirect("/accounts/login/?next=/admin/")
        private = request.path != "/video-top-50/" and not request.path.startswith(("/webhook/", "/static/"))
        if request.user.is_superuser and request.headers.get("X-AirVote-Show") and request.path_info.startswith("/api/workspace/eligibility"):
            from apps.accounts.workspace_api import PROGRAMME_ENDPOINTS, programme_response
            if request.path_info in PROGRAMME_ENDPOINTS:
                return self.secure_response(request, programme_response(request, self.get_response), private)
        if private and request.path not in {"/airvote-sw.js", "/airvote-offline/"} and request.user.is_authenticated and not request.user.is_superuser:
            from apps.accounts.models import station_exists

            profile = getattr(request.user, "profile", None)
            from apps.accounts.staff_policy import access_for
            grant = access_for(request.user)
            scoped_staff = grant is not None
            manager_tools = grant and grant.role == grant.Role.MANAGER and (
                request.path_info == "/" and request.GET.get("section") in {"incoming", "shows"}
                or request.path_info.startswith("/api/") and request.headers.get("X-AirVote-Station")
                and not request.headers.get("X-AirVote-Show")
            )
            if manager_tools or (grant and grant.role == grant.Role.STATION_ADMIN):
                from apps.accounts.station_admin import station_admin_response
                return self.secure_response(request, station_admin_response(request, self.get_response), private)
            if scoped_staff:
                from django.shortcuts import redirect
                from apps.accounts.workspace_api import PROGRAMME_ENDPOINTS, programme_response
                if request.path_info in PROGRAMME_ENDPOINTS:
                    response = programme_response(request, self.get_response)
                    return self.secure_response(request, response, private)
                if request.path_info == "/":
                    from django.urls import reverse
                    query = request.GET.copy()
                    if "manager_show" in query:
                        query["show"] = query.pop("manager_show")[-1]
                    if "section" in query:
                        query["tab"] = query.pop("section")[-1]
                    return redirect(reverse("accounts:staff_home", query=query))
                if request.path_info not in {
                    "/accounts/staff/catalogue/blocks/", "/accounts/staff/", "/accounts/staff/accounts/", "/accounts/logout/",
                    "/accounts/login/", "/api/desktop/status", "/api/desktop/release", "/healthz/",
                }:
                    return HttpResponseForbidden("This page is restricted.")
            if not scoped_staff and (not profile or not station_exists(profile.station, active_only=True)):
                if request.path.startswith("/api/"):
                    return JsonResponse(
                        {"error": "Ask an administrator to assign your station."},
                        status=403,
                    )
                return HttpResponseForbidden(
                    "Ask an administrator to assign your station."
                )
        response = self.get_response(request)
        return self.secure_response(request, response, private)

    @staticmethod
    def secure_response(request, response, private):
        if private:
            response["Cache-Control"] = "no-store, private"
            response["Referrer-Policy"] = "same-origin"
            response["Permissions-Policy"] = "camera=(), microphone=(), geolocation=()"
        if request.path == "/" or request.path.startswith("/accounts/"):
            response["Content-Security-Policy"] = (
                "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' https: data:; connect-src 'self'; object-src 'none'; base-uri 'self'; form-action 'self'; frame-ancestors 'none'"
            )
        return response


class LocalWebhookHostMiddleware:
    """Keep the local dashboard and DEBUG pages off the configured public tunnel."""
    def __init__(self, get_response):
        self.get_response = get_response

    def __call__(self, request):
        from django.conf import settings
        hosts = settings.LOCAL_WEBHOOK_HOSTS
        if hosts:
            host = request.get_host().split(":", 1)[0].lower().rstrip(".")
            if host in hosts and request.path not in {
                "/webhook/bird/", "/webhook/telegram/", "/webhook/whatsapp/"
            }:
                return JsonResponse({"error": "Not found."}, status=404)
        response = self.get_response(request)
        if hosts and host in hosts:
            # Never send a local DEBUG traceback to an external webhook caller.
            if response.status_code >= 500:
                return JsonResponse({"error": "Webhook processing unavailable."}, status=503)
            if response.status_code >= 400 and response.get("Content-Type", "").startswith("text/html"):
                return JsonResponse({"error": "Webhook request rejected."}, status=response.status_code)
        return response
