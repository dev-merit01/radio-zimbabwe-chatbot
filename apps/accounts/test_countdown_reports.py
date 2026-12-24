from django.contrib.auth import get_user_model
from django.test import TestCase, override_settings
from django.urls import reverse
from django.utils import timezone

from apps.accounts.models import StaffAccess
from apps.voting.models import ChartShow


@override_settings(SECURE_SSL_REDIRECT=False)
class CountdownReportTests(TestCase):
    def setUp(self):
        user = get_user_model().objects.create_user("countdown-reader")
        self.access = StaffAccess.objects.create(user=user, role="director", privileges=["view_overview"])
        self.show = ChartShow.objects.get(station="radio_zimbabwe", code="G20")
        self.home = reverse("accounts:staff_home")
        self.client.force_login(user)

    def test_live_report_uses_the_broadcast_order(self):
        from unittest.mock import patch

        countdown = {"rows": [{"rank": 1, "artists": "Test", "title": "Broadcast first", "points": 501}]}
        with patch("apps.dashboard.views.countdown_for_show", return_value=countdown):
            response = self.client.get(self.home, {"show": self.show.pk, "tab": "chart"})
        self.assertContains(response, "Broadcast first")
        self.assertContains(response, "<td>501</td>", html=True)
        self.assertNotContains(response, "<strong>Music</strong>", html=True)

    def test_closed_programme_countdown_is_readable_from_station_archive(self):
        from apps.voting.models import WeeklyChart

        self.access.privileges = ["archives"]
        self.access.save()
        self.show.is_archived = True
        self.show.save()
        today = timezone.localdate()
        rows = [{"rank": i, "artists": "Artist", "title": f"Archived song {i}", "points": 500 - i}
                for i in range(1, 51)]
        edition = WeeklyChart.objects.create(
            station=self.show.station, chart_show=self.show, week_start=today, week_end=today,
            week_number=1, year=today.year, is_finalized=True, chart_size=50,
            custom_countdown={"rows": rows},
        )
        filters = {"station": self.show.station, "tab": "archives"}
        listing = self.client.get(self.home, filters)
        self.assertContains(listing, "Top 50")
        detail = self.client.get(self.home, {**filters, "show": self.show.pk, "archive": edition.pk})
        self.assertEqual([r["chart_votes"] for r in detail.context["rows"]], list(range(499, 449, -1)))
        self.assertContains(detail, "Archived song 50")
