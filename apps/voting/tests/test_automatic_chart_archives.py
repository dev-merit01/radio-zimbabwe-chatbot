from datetime import date, datetime, time, timedelta
from io import BytesIO
from zoneinfo import ZoneInfo

from django.contrib.auth import get_user_model
from django.test import TestCase, override_settings
from django.utils import timezone
from openpyxl import load_workbook

from apps.charts.auto_archive import archive_closed_shows
from apps.charts.excel import chart_workbook
from apps.voting.models import ChartShow, InboundEvent, PendingChartArchive, ReviewAudit, SuspectedSpamVote


@override_settings(SECURE_SSL_REDIRECT=False)
class AutomaticArchiveTests(TestCase):
    def setUp(self):
        self.friday = datetime(2026, 11, 27, 18, tzinfo=ZoneInfo("Africa/Harare"))
        self.show = ChartShow.objects.create(
            station="national_fm", name="Countdown", code="CNT", is_enabled=True,
            closes_weekday=4, closes_time=time(18), broadcast_weekday=5,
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

    def test_excel_preserves_numbers_and_literal_song_titles(self):
        response = chart_workbook(["Rank", "Title"], [(1, "=COUNT(A1)")])
        self.assertTrue(response["Content-Disposition"].endswith('.xlsx"'))
        sheet = load_workbook(BytesIO(response.content)).active
        self.assertEqual(sheet["A2"].value, 1)
        self.assertEqual((sheet["B2"].data_type, sheet["B2"].value), ("s", "=COUNT(A1)"))
