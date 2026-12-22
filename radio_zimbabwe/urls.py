from django.contrib import admin
from django.urls import path, include
from django.views.generic import TemplateView
from apps.dashboard.api_urls import dashboard_urlpatterns
from apps.dashboard.readiness import readiness
from apps.dashboard.video_countdown import shortlist

admin.site.site_header = "AirVote administration"
admin.site.site_title = "AirVote"
admin.site.index_title = "Administration"

urlpatterns = [
    path("video-top-50/", shortlist),
    path("airvote-sw.js", TemplateView.as_view(template_name="airvote-sw.js", content_type="application/javascript")),
    path("airvote-offline/", TemplateView.as_view(template_name="offline.html")),
    path("healthz/", readiness),
    path('admin/', admin.site.urls),
    path("licensing/", include("apps.licensing.urls")),
    path('accounts/', include('apps.accounts.urls')),
    path('api/', include('apps.dashboard.api_urls')),
    path('webhook/', include('apps.bot.webhook_urls')),
    path('', include(dashboard_urlpatterns)),
]
