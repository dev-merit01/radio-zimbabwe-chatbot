from datetime import timedelta
from django.test import TestCase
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
        RawVote.objects.create(user=voter,station=STATION,chart_show=self.show,vote_date=self.day,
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


    def test_apply_recovery_multi_song_is_audited_capped_and_idempotent(self):
        from django.contrib.auth import get_user_model
        from apps.voting.nfm_recovery import apply_day
        actor = get_user_model().objects.create_superuser("recovery-admin", "", "test-password")
        self.held("a", "Mountain Road; Valley River; Ocean Sky; Forest Trail")
        self.held("b", "City Lights; Summer Wind; Valley River")
        plan = manifest()
        preview = preview_day(plan["token"], self.day.isoformat())
        result = apply_day(plan["token"], self.day.isoformat(), actor)
        self.assertEqual(result["votes"], 5)
        self.assertEqual(result["songs"], preview["songs"])
        self.assertEqual(RawVote.objects.filter(chart_show=self.show, ai_status="approved",
                                               vote_date=self.day).count(), 5)
        self.assertEqual(InboundEvent.objects.filter(state="done", chart_show=self.show).count(), 5)
        self.assertEqual(ReviewAudit.objects.filter(action="nfm50_recovery").count(), 2)
        self.assertEqual(UnassignedVote.objects.filter(state="assigned", resolved_show=self.show).count(), 2)
        self.assertEqual(apply_day(plan["token"], self.day.isoformat(), actor)["votes"], 0)
        self.assertEqual(RawVote.objects.count(), 5)

    def test_autonomous_resolves_without_inventing_votes_and_is_idempotent(self):
        from apps.voting.nfm_recovery import autonomous_batch
        first = self.held("first", "Mountain Road; Valley River; Ocean Sky; Forest Trail")
        second = self.held("second", "City Lights; Summer Wind; Mountain Road")
        duplicate = self.held("duplicate", "Mountain Road")
        unknown = self.held("unknown", "thanks for the programme")
        closed = self.held("closed", "Mountain Road")
        closed.reason = "show_closed"
        closed.save(update_fields=["reason"])
        self.assertEqual(autonomous_batch(batch_size=2, grace_minutes=0)["votes"], 5)
        self.assertEqual(autonomous_batch(batch_size=20, grace_minutes=0)["votes"], 0)
        self.assertEqual(autonomous_batch(grace_minutes=0)["assessed"], 0)
        for receipt in (first, second, duplicate, unknown, closed):
            receipt.refresh_from_db()
        self.assertEqual((first.state, second.state), ("assigned", "assigned"))
        self.assertEqual((duplicate.state, unknown.state, closed.state),
                         ("auto_excluded", "auto_unmatched", "auto_excluded"))
        self.assertEqual(unknown.text, "thanks for the programme")
        self.assertEqual(RawVote.objects.count(), 5)
        self.assertEqual(ReviewAudit.objects.filter(action="nfm50_auto_disposition", actor__isnull=True).count(), 3)
        self.assertEqual(ReviewAudit.objects.filter(action="nfm50_recovery", actor__isnull=True).count(), 2)
