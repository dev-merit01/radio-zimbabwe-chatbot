from datetime import timedelta
from django.test import TestCase, override_settings
from django.utils import timezone
from apps.voting.models import ChartShow, CleanedSong, UnassignedVote, RawVote, User, MatchKeyMapping, InboundEvent, ReviewAudit
from apps.voting.nfm_recovery import manifest, preview_day, STATION
from apps.voting.channels import phone_fingerprint

class NfmRecoveryPreviewTests(TestCase):
    def setUp(self):
        now = timezone.now()
        self.show, _ = ChartShow.objects.update_or_create(station=STATION, name="National FM Top 50", defaults=dict(
            kind="year_end", code="NY50", chart_size=50, daily_limit=5, schedule_mode="campaign",
            campaign_start=now-timedelta(days=3), campaign_end=now+timedelta(days=3),
            is_enabled=True, is_archived=False))
        self.now = now
        self.day = timezone.localdate(now)
        self.songs = []
        for i,title in enumerate(["Mountain Road","Valley River","Ocean Sky","Forest Trail","City Lights","Summer Wind"]):
            self.songs.append(CleanedSong.objects.create(station=STATION, status="verified", artist="Example Performer",title=title,canonical_name="Example Performer - "+title))

    def held(self, key, text):
        return UnassignedVote.objects.create(station=STATION, provider="bird",sender="263771234567",
            message_id=key,text=text,received_at=self.now, reason="missing_or_unknown_code")

    def test_dry_run_respects_existing_votes_and_distinct_daily_cap(self):
        voter=User.objects.create(station=STATION,channel="whatsapp",user_ref="263771234567")
        raw=RawVote.objects.create(user=voter,station=STATION,chart_show=self.show,vote_date=self.day,
            voter_fingerprint=phone_fingerprint(voter.user_ref),match_key="original",ai_status="approved")
        MatchKeyMapping.objects.create(station=STATION,match_key="original",cleaned_song=self.songs[0],sample_display_name="Mountain Road")
        self.held("a","Mountain Road; Valley River; Ocean Sky; Forest Trail")
        self.held("b","City Lights; Summer Wind; Valley River")
        plan=manifest()
        result=preview_day(plan["token"], self.day.isoformat())
        self.assertEqual(result["votes"],4)
        self.assertEqual(result["exclusions"],{"repeat_song":2,"daily_limit":1})
        self.assertEqual(RawVote.objects.count(),1)
        self.assertEqual(UnassignedVote.objects.filter(state="pending").count(),2)
        self.assertFalse(InboundEvent.objects.exists())
        self.assertFalse(ReviewAudit.objects.exists())
