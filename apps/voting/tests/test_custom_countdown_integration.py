"""Verify the live and frozen custom view is separate from vote standings."""
import json
from datetime import timedelta
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.test import TestCase, override_settings
from django.utils import timezone

from apps.charts.publishing import _publish
from apps.charts.periods import campaign_local_dates
from apps.voting.models import ChartShow, CleanedSong, ReviewAudit, RawVote


@override_settings(SECURE_SSL_REDIRECT=False, AI_ALL_VOTES=False, AUTO_AI_MATCH=False)
class CustomCountdownIntegrationTests(TestCase):
    def test_configure_live_and_archive_without_mutating_votes_or_rank(self):
        admin = get_user_model().objects.create_superuser(username="custom-admin", password="Local-Custom-234!")
        self.client.force_login(admin)
        self.client.post("/accounts/switch-station/", {"station": "national_fm"})
        today = timezone.localdate()
        show = ChartShow.objects.create(
            station="national_fm", name="Custom countdown test", code="NFCTEST",
            kind="year_end", schedule_mode="campaign", is_enabled=True,
            campaign_start=timezone.now() - timedelta(days=2),
            campaign_end=timezone.now() + timedelta(days=2), chart_size=50)
        a = CleanedSong.objects.create(station="national_fm", artist="A", title="Song A", status="verified")
        b = CleanedSong.objects.create(station="national_fm", artist="B", title="Song B", status="verified")
        counts = {a.pk: 10, b.pk: 3}
        url = "/api/workspace/custom-countdown"
        def configure(titles, multiplier=3, score_basis="verified"):
            return self.client.post(url, json.dumps({"show_id": show.pk, "titles": titles,
                                                    "multiplier": multiplier, "score_basis": score_basis}), content_type="application/json")
        with patch("apps.charts.show_rankings.show_totals", return_value=(counts, {a.pk: 4})), \
             patch("apps.dashboard.views.show_totals", return_value=(counts, {a.pk: 4})), \
             patch("apps.charts.publishing.show_totals", return_value=(counts, {a.pk: 4})):
            self.assertEqual(configure(["Song B", "Song B"]).status_code, 400)
            self.assertEqual(configure(["Song B"], multiplier=1.5).status_code, 400)
            response = configure(["Song B"])
            self.assertEqual(response.status_code, 200, response.content)
            show.refresh_from_db()
            self.assertEqual(show.custom_countdown["pins"], [{"artist": "B", "title": "Song B"}])
            live = self.client.get("/api/chart/today", {"show_id": show.pk}).json()
            self.assertEqual([r["title"] for r in live["top100"]], ["Song A", "Song B"])
            self.assertEqual([r["count"] for r in live["top100"]], [10, 3])
            self.assertEqual([r["points"] for r in live["custom_countdown"]["rows"]], [9, 30])
            self.assertEqual(configure(["Song B"], score_basis="invalid").status_code, 400)
            self.assertEqual(configure(["Song B"], score_basis="chart_score").status_code, 200)
            live = self.client.get("/api/chart/today", {"show_id": show.pk}).json()
            self.assertEqual([r["points"] for r in live["custom_countdown"]["rows"]], [9, 42])
            self.assertEqual(live["custom_countdown"]["score_basis"], "chart_score")
            self.assertEqual([r["count"] for r in live["top100"]], [10, 3])
            start = campaign_local_dates(show)[0]
            archive, created = _publish(show.station, start, today, admin, 50,
                                         year_end=True, chart_show=show)
            self.assertTrue(created)
            self.assertEqual(list(archive.entries.values_list("vote_count", flat=True)), [10, 3])
            self.assertEqual(archive.custom_countdown["rows"], live["custom_countdown"]["rows"])
            self.assertEqual(configure(["Song A"]).status_code, 400)
            detail = self.client.get(f"/api/chart/{archive.pk}").json()
            self.assertEqual(detail["custom_countdown"], archive.custom_countdown)
            self.assertEqual(self.client.get("/api/workspace/export", {"archive": archive.pk, "custom": "1"}).status_code, 200)
            self.assertEqual(RawVote.objects.count(), 0)
            self.assertTrue(ReviewAudit.objects.filter(action="custom_countdown", actor=admin).exists())
