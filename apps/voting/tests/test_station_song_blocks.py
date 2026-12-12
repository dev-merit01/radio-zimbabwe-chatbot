from datetime import timedelta

from django.contrib.auth import get_user_model
from django.test import TestCase, override_settings
from django.utils import timezone

from apps.charts.show_rankings import counts_for_show
from apps.voting.models import ChartShow, CleanedSong, InboundEvent, MatchKeyMapping, RawVote, StationSongBlock
from apps.voting.services import VotingService


@override_settings(SECURE_SSL_REDIRECT=False, AI_ALL_VOTES=False)
class CentralRadioBlockTests(TestCase):
    url = "/accounts/staff/catalogue/blocks/?station=central_radio"

    def setUp(self):
        self.admin = get_user_model().objects.create_superuser(username="operator")
        self.client.force_login(self.admin)
        self.song = CleanedSong.objects.create(station="central_radio", artist="Demo", title="Morning Light",
                                              canonical_name="Demo - Morning Light", status="verified")
        self.shows = [ChartShow.objects.create(station=station, name=code, code=code, kind="weekly")
                      for station, code in [("central_radio", "CR1"), ("central_radio", "CR2"), ("power_fm", "PF1")]]

    def submit(self, show, sender, receipt=None):
        return VotingService("sms", sender, show.station).handle_incoming_text(
            "Demo - Morning Light", chart_show=show, receipt=receipt
        )

    def test_cutoff_across_shows_and_reopening(self):
        first, second, other = self.shows
        today = timezone.localdate()
        self.assertIn("Submission received", self.submit(first, "early"))
        vote = RawVote.objects.get()
        MatchKeyMapping.objects.create(station=first.station, match_key=vote.match_key, cleaned_song=self.song)
        self.assertEqual(self.client.get(self.url).status_code, 200)
        self.assertEqual(self.client.post(self.url, {"songs": self.song.pk, "action": "block"}).status_code, 302)
        block = StationSongBlock.objects.get()
        for show in (first, second):
            self.assertIn("blocked", self.submit(show, show.code))
        self.assertIn("Submission received", self.submit(other, "other"))
        delayed = InboundEvent.objects.create(station=first.station, chart_show=first, provider="sms",
                                             message_id="late-worker", received_at=block.starts_at - timedelta(seconds=1))
        self.assertIn("Submission received", self.submit(first, "delayed", delayed))
        self.assertEqual(counts_for_show(first, today, today), {self.song.pk: 2})
        # A later alias resolved to this recording must also stay out after unblocking.
        RawVote.objects.create(station=first.station, chart_show=first, user=RawVote.objects.get(chart_show=other).user, match_key="alias",
                               vote_date=today, ai_status="approved")
        MatchKeyMapping.objects.create(station=first.station, match_key="alias", cleaned_song=self.song)
        self.client.post(self.url, {"songs": self.song.pk, "action": "allow"})
        self.assertIn("Submission received", self.submit(first, "reopened"))
        self.assertEqual(counts_for_show(first, today, today), {self.song.pk: 3})

    def test_unassigned_user_cannot_block(self):
        self.client.force_login(get_user_model().objects.create_user(username="listener"))
        self.assertEqual(self.client.post(self.url, {"songs": self.song.pk, "action": "block"}).status_code, 403)
        self.assertFalse(StationSongBlock.objects.exists())
