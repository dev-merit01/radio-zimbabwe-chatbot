from datetime import date, timedelta
from unittest.mock import patch

from django.core.management import call_command
from django.test import TestCase, override_settings
from django.utils import timezone

from apps.voting.automatic_review import run_batch
from apps.voting.models import CleanedSong, MatchKeyMapping, RawVote, ReviewAudit, SongAlias, WeeklyChart, WeeklyChartEntry
from apps.voting.pipeline import process_vote
from apps.voting.recording_directory import RecordingDirectory
from apps.voting.services import VotingService


@override_settings(AI_ALL_VOTES=True, ADAPTIVE_VOTE_LEARNING=True, ALLOW_REPEAT_SONG=False)
class AutomaticReviewTests(TestCase):
    station = "radio_zimbabwe"

    def setUp(self):
        self.archive = WeeklyChart.objects.create(station=self.station, week_start=date(2025, 1, 5),
                                                week_end=date(2025, 1, 11), year=2025,
                                                week_number=2, is_finalized=True)
        self.song = CleanedSong.objects.create(station=self.station, artist="Meridian",
                                              title="Bright Horizon", status="verified")

    def publish(self, artist, title):
        WeeklyChartEntry.objects.create(chart=self.archive, artist=artist, title=title, rank=self.archive.entries.count()+1)

    def ballot(self, text, listener="one", show=None):
        service = VotingService("telegram", listener, self.station)
        service.handle_incoming_text(text, chart_show=show)
        vote = RawVote.objects.filter(station=self.station).latest("pk")
        with self.settings(ADAPTIVE_VOTE_LEARNING=False), patch(
            "apps.voting.ai.match_vote_with_llm", return_value={"matched": False}
        ):
            process_vote(vote)
        vote.refresh_from_db()
        self.assertEqual(vote.ai_status, "review")
        return vote

    def test_merge_receipts_and_retry(self):
        raw = self.ballot("Meridiann - Bright Horizon")
        other = self.ballot("Meridiann - Bright Horizon", "two")
        self.assertEqual(run_batch()[1]["votes_approved"], 2)
        self.assertEqual(run_batch()[0], 0)
        self.assertEqual(RawVote.objects.filter(pk__in=[raw.pk, other.pk], ai_status="approved").count(), 2)
        self.assertEqual(MatchKeyMapping.objects.get(match_key=raw.match_key).cleaned_song, self.song)
        self.assertFalse(SongAlias.objects.filter(song=self.song, source="reviewer").exists())

    def test_pending_song_rechecked_after_ten_minutes(self):
        raw = self.ballot("North Avenue - New Moon")
        start = timezone.now()
        # Simulate a held row left behind by the previous version of the worker.
        source = CleanedSong.objects.get(status="pending")
        CleanedSong.objects.filter(pk=source.pk).update(status="unidentified", auto_review_after=start + timedelta(hours=6))
        with patch("apps.voting.automatic_review.timezone.now", return_value=start):
            self.assertEqual(run_batch()[1]["no_unique_recording"], 1)
        source.refresh_from_db()
        self.assertEqual(source.status, "pending")
        self.assertEqual(source.auto_review_after, start + timedelta(minutes=10))
        self.publish("North Avenue", "New Moon")
        with patch("apps.voting.automatic_review.timezone.now", return_value=start + timedelta(minutes=9, seconds=59)):
            self.assertEqual(run_batch()[0], 0)
        with patch("apps.voting.automatic_review.timezone.now", return_value=start + timedelta(minutes=10)):
            self.assertEqual(run_batch()[1]["verified"], 1)
        raw.refresh_from_db()
        self.assertEqual(raw.ai_status, "approved")
        self.assertEqual(ReviewAudit.objects.get(action="verified").details["automatic_source"], "published_chart")

    def test_metadata_only_merge_creates_no_votes(self):
        CleanedSong.objects.create(station=self.station, artist="Unknown Artist", title="Meridian_Bright Horizon")
        self.assertEqual(run_batch()[1], {"merge": 1, "votes_approved": 0})
        self.assertFalse(RawVote.objects.exists())

    def test_edition_protection_and_duplicate_receipts(self):
        from apps.voting.models import ChartShow
        open_show = ChartShow.objects.create(station=self.station, name="Requests")
        first = self.ballot("Meridiann - Bright Horizon", show=open_show)
        # Reproduce a repeat that arrived via the same match key and one receipt
        # for an eligibility-enforced show with no locked candidate edition.
        repeat = RawVote.objects.get(pk=first.pk)
        repeat.pk = None
        repeat.save()
        show = ChartShow.objects.create(station=self.station, name="Locked playlist", eligibility_enforced=True)
        outsider = RawVote.objects.get(pk=first.pk)
        outsider.pk = None
        outsider.chart_show = show
        outsider.save()
        self.assertEqual(run_batch()[1]["votes_approved"], 1)
        self.assertEqual(RawVote.objects.get(pk=repeat.pk).ai_status, "duplicate")
        self.assertEqual(RawVote.objects.get(pk=outsider.pk).ai_status, "review")

    def test_ambiguous_multi_song_and_protected_entries(self):
        self.publish("Other Artist", "Bright Horizon")
        self.publish("Meridian", "Bright Horizon Live")
        directory = RecordingDirectory.for_station(self.station)
        self.assertIsNone(directory.from_text("Bright Horizon"))
        self.assertIsNone(directory.from_text("#Bright Horizon#Different Song"))
        self.assertEqual(directory.from_text("Meridian - Bright Horizon Live"), ("meridian", "brighthorizonlive"))
        self.assertIsNone(directory.from_text("Meridian - Bright Horizon Acoustic"))
        parts = RecordingDirectory([("Meridian", "Bright Horizon 2", 1)])
        self.assertIsNone(parts.from_text("Meridian - Bright Horizon 3"))
        other = CleanedSong.objects.create(station="national_fm", artist="Meridian", title="Bright Horizons")
        raw = self.ballot("Meridiann - Bright Horizon")
        RawVote.objects.filter(pk=raw.pk).update(ai_status="legacy")
        call_command("auto_review_songs")
        other.refresh_from_db()
        self.assertEqual(other.status, "pending")
        self.assertTrue(CleanedSong.objects.filter(station=self.station, status="pending",
                                                  auto_review_reason="protected_history").exists())
