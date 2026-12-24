from datetime import timedelta

from django.test import TestCase
from django.utils import timezone

from apps.voting.models import ChartShow, CleanedSong, MatchKeyMapping, PendingNewSong, RawVote, ReviewAudit, User
from apps.voting.nfm_recovery import STATION
from apps.voting.nfm_review_recovery import review_batch


class NfmSongReviewRecoveryTests(TestCase):
    def setUp(self):
        now = timezone.now()
        self.day = timezone.localdate(now)
        self.show, _ = ChartShow.objects.update_or_create(station=STATION, name="National FM Top 50", defaults=dict(
            kind="year_end", code="NFM50", chart_size=50, daily_limit=5, schedule_mode="campaign",
            campaign_start=now-timedelta(days=3), campaign_end=now+timedelta(days=3),
            is_enabled=True, is_archived=False))
        self.listener = User.objects.create(station=STATION, channel="whatsapp", user_ref="263771234567")
        self.target = CleanedSong.objects.create(station=STATION, status="verified", artist="Example Performer",
            title="Mountain Road", canonical_name="Example Performer - Mountain Road")
        self.pending = CleanedSong.objects.create(station=STATION, status="pending", artist="Unknown Artist",
            title="Mountain Road", canonical_name="Unknown Artist - Mountain Road")
        MatchKeyMapping.objects.create(station=STATION, match_key="pending-key", cleaned_song=self.pending,
                                       sample_display_name="Mountain Road")

    def held(self, text, key="pending-key"):
        vote = RawVote.objects.create(station=STATION, chart_show=self.show, user=self.listener,
            vote_date=self.day, raw_input=text, match_key=key, display_name=text, ai_status="review")
        PendingNewSong.objects.create(vote=vote, reason="no_song", catalogue_revision="test")
        return vote

    def test_recover_existing_ballot_do_not_create_extra_or_change_shared_mapping(self):
        a = self.held("Mountain Road")
        repeat = self.held("Mountain Road")
        invalid = self.held("thanks for the programme")
        result = review_batch(grace_minutes=0)
        self.assertEqual(result["assessed"], 3)
        self.assertEqual(result["approved"], 1)
        a.refresh_from_db()
        repeat.refresh_from_db()
        invalid.refresh_from_db()
        self.pending.refresh_from_db()
        self.assertEqual(a.ai_status, "approved")
        self.assertEqual(repeat.ai_status, "rejected")
        self.assertEqual(invalid.ai_status, "rejected")
        self.assertEqual(a.chart_show_id, self.show.pk)
        self.assertEqual(a.vote_date, self.day)
        self.assertEqual(RawVote.objects.count(), 3)
        self.assertEqual(MatchKeyMapping.objects.get(station=STATION, match_key=a.match_key).cleaned_song_id, self.target.pk)
        self.assertEqual(MatchKeyMapping.objects.get(station=STATION, match_key="pending-key").cleaned_song_id, self.pending.pk)
        self.assertEqual(self.pending.status, "rejected")
        self.assertEqual(ReviewAudit.objects.filter(action="nfm_review_recovery").count(), 3)
        self.assertEqual(review_batch(grace_minutes=0)["assessed"], 0)

    def test_five_song_limit_and_preserve_archive(self):
        for i in range(5):
            RawVote.objects.create(station=STATION, chart_show=self.show, user=self.listener,
                vote_date=self.day, match_key=f"prior-{i}", ai_status="approved")
        held = self.held("Mountain Road")
        self.assertEqual(review_batch(grace_minutes=0)["rejected"], 1)
        held.refresh_from_db()
        self.assertEqual(held.ai_status, "rejected")
        self.assertEqual(RawVote.objects.filter(ai_status="approved").count(), 5)
        self.show.is_archived = True
        self.show.save(update_fields=["is_archived"])
        archived = self.held("Mountain Road", "archived-key")
        self.assertEqual(review_batch(grace_minutes=0)["protected"], 1)
        archived.refresh_from_db()
        self.assertEqual(archived.ai_status, "review")
        self.assertEqual(archived.match_key, "archived-key")
