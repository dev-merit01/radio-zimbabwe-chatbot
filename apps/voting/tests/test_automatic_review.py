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

    def test_unidentified_reconsidered_with_published_evidence(self):
        raw = self.ballot("North Avenue - New Moon")
        self.assertEqual(run_batch()[1]["no_unique_recording"], 1)
        source = CleanedSong.objects.get(status="pending", auto_review_reason="no_unique_recording")
        self.assertEqual(run_batch()[0], 0)
        self.publish("North Avenue", "New Moon")
        CleanedSong.objects.filter(pk=source.pk).update(auto_review_after=timezone.now() - timedelta(seconds=1))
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

    def test_three_listeners_verify_new_recording_and_credit_original_show_once(self):
        from apps.charts.show_rankings import counts_for_show
        from apps.voting.ballot_review import review_ballots
        from apps.voting.models import ChartShow
        show = ChartShow.objects.create(station=self.station, name="Requests")
        for user in ("one", "two"):
            self.ballot("New Artist - New Song", user, show)
        review_ballots()
        self.assertFalse(CleanedSong.objects.filter(artist__iexact="New Artist", status="verified").exists())
        third = self.ballot("New Artist - New Song", "three", show)
        totals, _ = review_ballots()
        song = CleanedSong.objects.get(artist__iexact="New Artist", status="verified")
        self.assertEqual((totals["new_recordings"], totals["approved"]), (1, 3))
        review_ballots()
        self.assertEqual(counts_for_show(show, third.vote_date, third.vote_date), {song.pk: 3})

    def test_shared_fingerprint_and_title_only_requests_do_not_verify_new_song(self):
        from apps.voting.ballot_review import review_ballots
        for user in ("one", "two", "three"):
            self.ballot("New Artist - New Song", user)
        RawVote.objects.update(voter_fingerprint="same-person")
        for user in ("a", "b", "c"):
            self.ballot("Untold Story", user)
        totals, _ = review_ballots()
        self.assertEqual(totals["new_recordings"], 0)
        self.assertEqual(totals["review"], 6)

    def test_two_field_fuzzy_match_and_competing_recordings(self):
        directory = RecordingDirectory([("Meridian", "Bright Horizon", 1)])
        self.assertEqual(directory.ranked_reading("Meridiann - Bright Horzon")[0], ("meridian", "brighthorizon"))
        directory = RecordingDirectory([("Meridian", "Bright Horizon", 1), ("Meridiann", "Bright Horizons", 2)])
        self.assertIsNone(directory.ranked_reading("Meridiann - Bright Horzon")[0])

    def test_mixed_key_credits_only_independently_matched_ballot(self):
        from apps.voting.ballot_review import review_ballots
        from apps.voting.models import ChartShow
        show = ChartShow.objects.create(station=self.station, name="Requests")
        first = self.ballot("Meridiann - Bright Horzon", "one", show)
        other = self.ballot("Clouds - Mountain Road", "two", show)
        RawVote.objects.filter(pk=other.pk).update(match_key=first.match_key)
        totals, _ = review_ballots()
        first.refresh_from_db()
        other.refresh_from_db()
        self.assertEqual(totals["approved"], 1)
        self.assertEqual(other.ai_status, "review")
        self.assertEqual(MatchKeyMapping.objects.get(station=self.station, match_key=first.match_key).cleaned_song, self.song)
        self.assertNotEqual(first.match_key, other.match_key)

    def test_mixed_pending_group_can_supply_three_independent_artist_title_credits(self):
        from apps.voting.ballot_review import review_ballots, submitted_pair
        from apps.voting.models import ChartShow
        self.assertEqual(submitted_pair("River Band_Southern Lights"), ("River Band", "Southern Lights"))
        show = ChartShow.objects.create(station=self.station, name="Requests")
        for user in ("one", "two", "three"):
            first = self.ballot("River Band - Southern Lights", user, show)
        unrelated = self.ballot("Different Band - Other Song", "four", show)
        RawVote.objects.filter(pk=unrelated.pk).update(match_key=first.match_key)
        totals, _ = review_ballots()
        self.assertEqual((totals["new_recordings"], totals["approved"], totals["errors"]), (1, 3, 0))
        unrelated.refresh_from_db()
        self.assertEqual(unrelated.ai_status, "review")
