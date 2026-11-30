from django.contrib import admin
from django.urls import path, include
from django.views.generic import TemplateView
from apps.dashboard.api_urls import dashboard_urlpatterns
from apps.dashboard.readiness import readiness
from apps.voting import sms_gateway

admin.site.site_header = "AirVote administration"
admin.site.site_title = "AirVote"
admin.site.index_title = "Administration"

urlpatterns = [
    path("airvote-sw.js", TemplateView.as_view(template_name="airvote-sw.js", content_type="application/javascript")),
    path("airvote-offline/", TemplateView.as_view(template_name="offline.html")),
    path("healthz/", readiness),
    path('admin/', admin.site.urls),
    path("licensing/", include("apps.licensing.urls")),
    path('accounts/', include('apps.accounts.urls')),
    path("api/v1/sms-gateway/pair/", sms_gateway.pair),
    path("api/v1/sms-gateway/unpair/", sms_gateway.unpair),
    path("api/v1/sms-gateway/heartbeat/", sms_gateway.heartbeat),
    path("api/v1/sms-gateway/messages/", sms_gateway.messages),
    path('api/', include('apps.dashboard.api_urls')),
    path('webhook/', include('apps.bot.webhook_urls')),
    path('', include(dashboard_urlpatterns)),
]
