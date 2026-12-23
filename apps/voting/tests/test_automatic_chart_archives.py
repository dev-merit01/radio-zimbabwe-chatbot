from datetime import date, datetime, time, timedelta
from io import BytesIO
from unittest.mock import patch
from zoneinfo import ZoneInfo

from django.contrib.auth import get_user_model
from django.test import TestCase, override_settings
from django.utils import timezone
from openpyxl import load_workbook

from apps.charts.auto_archive import archive_closed_shows
from apps.charts.excel import chart_workbook
from apps.charts.routing import route_vote
from apps.voting.models import ChartShow, EarlyVotingClosure, InboundEvent, PendingChartArchive, ReviewAudit, SuspectedSpamVote


@override_settings(SECURE_SSL_REDIRECT=False)
class AutomaticArchiveTests(TestCase):
    def setUp(self):
        self.friday = datetime(2026, 11, 27, 18, tzinfo=ZoneInfo("Africa/Harare"))
        self.show = ChartShow.objects.create(
            station="national_fm", name="Countdown", code="CNT", is_enabled=True,
            opens_time=time(8), closes_weekday=4, closes_time=time(18), broadcast_weekday=5,
            archive_checked_through=self.friday - timedelta(hours=1),
        )

    def test_closing_before_broadcast_and_catching_up_after_worker_restart(self):
        archive_closed_shows(self.friday - timedelta(seconds=1))
        self.assertFalse(self.show.published_charts.exists())
        archive_closed_shows(self.friday)
        chart = self.show.published_charts.get()
        self.assertEqual(chart.chart_date, date(2026, 11, 28))
        self.assertEqual((chart.total_votes, chart.chart_size), (0, 20))
        later = self.friday + timedelta(weeks=2)
        archive_closed_shows(later)
        archive_closed_shows(later)
        charts = list(self.show.published_charts.order_by("chart_date"))
        self.assertEqual(len(charts), 3)
        self.assertEqual(charts[-1].comparison_chart_id, charts[1].pk)

    def test_auto_publication_waits_for_queued_work_and_retries(self):
        event = InboundEvent.objects.create(
            provider="manual", station=self.show.station, chart_show=self.show,
            message_id="pending", sender="listener", received_at=self.friday - timedelta(minutes=1),
        )
        archive_closed_shows(self.friday)
        self.assertFalse(self.show.published_charts.exists())
        self.assertIn("unprocessed", PendingChartArchive.objects.get(show=self.show).last_error)
        event.state = "done"
        event.save(update_fields=["state"])
        archive_closed_shows(self.friday + timedelta(minutes=1))
        self.assertTrue(self.show.published_charts.get().is_finalized)
        self.assertFalse(PendingChartArchive.objects.filter(show=self.show).exists())

    def test_automatic_archive_excludes_unresolved_flags_and_preserves_audit(self):
        flag = SuspectedSpamVote.objects.create(
            provider="manual", station=self.show.station, chart_show=self.show,
            message_id="held", sender="listener", text="Artist - Song",
            vote_text="Artist - Song", reason="rapid", received_at=self.friday - timedelta(minutes=1),
        )
        archive_closed_shows(self.friday)
        archive_closed_shows(self.friday + timedelta(minutes=1))
        chart = self.show.published_charts.get()
        self.assertTrue(chart.is_finalized)
        self.assertEqual(chart.total_votes, 0)
        self.assertFalse(PendingChartArchive.objects.filter(show=self.show).exists())
        flag.refresh_from_db()
        self.assertEqual(flag.state, "pending")
        audit = ReviewAudit.objects.get(action="publish", details__chart_id=chart.pk)
        self.assertEqual(audit.details["unresolved_flags_excluded"], 1)

    def test_annual_midnight_close_uses_last_voting_day(self):
        close = datetime(2027, 1, 1, tzinfo=ZoneInfo("Africa/Harare"))
        self.show.kind = "year_end"
        self.show.chart_size = 50
        self.show.schedule_mode = "campaign"
        self.show.campaign_start = close - timedelta(days=31)
        self.show.campaign_end = close
        self.show.save()
        archive_closed_shows(close)
        chart = self.show.published_charts.get()
        self.assertEqual((chart.week_start, chart.week_end), (date(2026, 12, 1), date(2026, 12, 31)))
        self.assertTrue(chart.is_year_end)

    def test_switching_manual_voting_off_queues_the_show(self):
        self.show.schedule_mode = "manual"
        self.show.manual_open = True
        self.show.save()
        flag = SuspectedSpamVote.objects.create(
            provider="manual", station=self.show.station, chart_show=self.show,
            message_id="manual-held", sender="listener", text="Artist - Song",
            vote_text="Artist - Song", reason="rapid", received_at=timezone.now() - timedelta(seconds=1),
        )
        self.client.force_login(get_user_model().objects.create_superuser("archive-editor"))
        self.client.post("/accounts/switch-station/", {"station": self.show.station})
        response = self.client.post("/api/workspace/shows/save", {
            "id": self.show.pk, "name": self.show.name, "code": self.show.code,
            "schedule_mode": "manual", "is_enabled": True, "manual_open": False,
        }, content_type="application/json")
        self.assertEqual(response.status_code, 200, response.content)
        self.assertTrue(PendingChartArchive.objects.filter(show=self.show).exists())
        archive_closed_shows()
        self.assertEqual(self.show.published_charts.get().chart_size, 20)
        flag.refresh_from_db()
        self.assertEqual(flag.state, "pending")

    def close_show(self, at, show=None):
        show = show or self.show
        self.client.force_login(get_user_model().objects.get_or_create(username="early-close-admin", defaults={"is_superuser": True, "is_staff": True})[0])
        self.client.post("/accounts/switch-station/", {"station": self.show.station})
        with patch("django.utils.timezone.now", return_value=at):
            return self.client.post("/api/workspace/shows/close", {"id": show.pk}, content_type="application/json")

    def test_weekly_early_close_routes_late_votes_to_review_and_reopens(self):
        now = self.friday - timedelta(minutes=30)
        self.assertTrue(self.show.accepts_at(now))
        event = InboundEvent.objects.create(
            provider="manual", station=self.show.station, chart_show=self.show,
            message_id="before-close", sender="listener", received_at=now - timedelta(minutes=1),
        )
        response = self.close_show(now)
        self.assertEqual(response.status_code, 200, response.content)
        self.assertFalse(response.json()["show"]["accepting"])
        self.assertTrue(response.json()["show"]["early_closed"])
        self.show.refresh_from_db()
        self.assertTrue(self.show.is_enabled)
        self.assertFalse(self.show.is_archived)
        self.assertEqual(self.show.closes_time, time(18))
        cutoff = EarlyVotingClosure.objects.get(show=self.show)
        self.assertEqual(cutoff.closed_at, now)
        self.assertEqual(cutoff.scheduled_close, self.friday)
        self.assertTrue(self.show.accepts_at(now - timedelta(seconds=1)))
        self.assertEqual(route_vote(self.show.station, "CNT Artist - Song", now)[3], "show_closed")
        self.assertTrue(self.show.accepts_at(now + timedelta(weeks=1)))
        self.assertEqual(self.close_show(now + timedelta(minutes=1)).status_code, 409)
        job = PendingChartArchive.objects.get(show=self.show)
        self.assertEqual(job.closed_at, now)
        self.assertEqual(job.chart_date, date(2026, 11, 28))
        archive_closed_shows(now)
        self.assertFalse(self.show.published_charts.exists())
        event.state = "done"
        event.save(update_fields=["state"])
        archive_closed_shows(now + timedelta(minutes=2))
        self.assertEqual(self.show.published_charts.count(), 1)
        archive_closed_shows(self.friday)
        self.assertEqual(self.show.published_charts.count(), 1)
        self.assertFalse(PendingChartArchive.objects.filter(show=self.show).exists())

    def test_campaign_early_close_preserves_start_and_archives(self):
        close = datetime(2026, 12, 23, 12, tzinfo=ZoneInfo("Africa/Harare"))
        self.show.kind = "year_end"
        self.show.chart_size = 50
        self.show.schedule_mode = "campaign"
        self.show.campaign_start = close - timedelta(days=7)
        self.show.campaign_end = close + timedelta(days=8)
        self.show.save()
        response = self.close_show(close)
        self.assertEqual(response.status_code, 200, response.content)
        self.show.refresh_from_db()
        self.assertEqual(self.show.campaign_end, close)
        self.assertTrue(self.show.accepts_at(close - timedelta(seconds=1)))
        self.assertFalse(self.show.accepts_at(close))
        archive_closed_shows(close)
        chart = self.show.published_charts.get()
        self.assertEqual((chart.week_start, chart.week_end), (date(2026, 12, 16), date(2026, 12, 23)))

    def test_manual_early_close_stays_closed(self):
        self.show.schedule_mode = "manual"
        self.show.manual_open = True
        self.show.save()
        now = self.friday - timedelta(minutes=30)
        response = self.close_show(now)
        self.assertEqual(response.status_code, 200, response.content)
        self.show.refresh_from_db()
        self.assertFalse(self.show.manual_open)
        self.assertFalse(self.show.accepts_at(now + timedelta(weeks=1)))
        archive_closed_shows(now)
        self.assertTrue(self.show.published_charts.get().is_finalized)

    def test_cannot_close_show_at_another_station(self):
        other = ChartShow.objects.create(station="radio_zimbabwe", name="Other early close", code="OEC", is_enabled=True, schedule_mode="manual", manual_open=True)
        self.assertEqual(self.close_show(self.friday - timedelta(minutes=30), other).status_code, 404)
        other.refresh_from_db()
        self.assertTrue(other.manual_open)

    def test_excel_preserves_numbers_and_literal_song_titles(self):
        response = chart_workbook(["Rank", "Title"], [(1, "=COUNT(A1)")])
        self.assertTrue(response["Content-Disposition"].endswith('.xlsx"'))
        sheet = load_workbook(BytesIO(response.content)).active
        self.assertEqual(sheet["A2"].value, 1)
        self.assertEqual((sheet["B2"].data_type, sheet["B2"].value), ("s", "=COUNT(A1)"))
