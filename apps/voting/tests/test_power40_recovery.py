from datetime import timedelta

from django.contrib.auth import get_user_model
from django.test import TestCase
from django.utils import timezone

from apps.voting.models import (ChartShow, CleanedSong, InboundEvent, RawVote, SuspectedSpamVote,
                                UnassignedVote, User)
from apps.voting.power40_recovery import STATION, batch


class PowerRecoveryTests(TestCase):
    def setUp(self):
        self.actor = get_user_model().objects.create_superuser("operator")
        self.show, _ = ChartShow.objects.update_or_create(
            station=STATION, name="Power FM Top 40", defaults=dict(
                chart_size=40, kind="weekly", code="PFM40", schedule_mode="manual",
                manual_open=True, is_enabled=True, daily_limit=1))
        self.now = timezone.now()
        self.song = CleanedSong.objects.create(station=STATION, status="verified",
            artist="Example Performer", title="Mountain Road", canonical_name="Example Performer - Mountain Road")

    def receipt(self, key, text):
        return UnassignedVote.objects.create(station=STATION, provider="bird", sender="263771234567",
            message_id=key, text=text, received_at=self.now, reason="missing_or_unknown_code")

    def run_batch(self, run_id):
        while True:
            result = batch(self.actor, run_id)
            if result["done"]:
                return result

    def test_scoped_routing_cutoff_retries_and_limits(self):
        other = ChartShow.objects.create(station=STATION, code="DIFF50", kind="year_end", name="Other")
        for key, text in [("a", "#PFM40 Example Performer - Mountain Road"),
                          ("b", "#PFM40 Example Performer - Mountain Road"),
                          ("c", "Example Performer - Mountain Road"),
                          ("d", "#PFM40 DIFF50 Example Performer - Mountain Road")]:
            self.receipt(key, text)
        flag = SuspectedSpamVote.objects.create(station=STATION, chart_show=other, provider="bird",
            sender="263771234568", message_id="other", vote_text="Mountain Road", text="Mountain Road",
            received_at=self.now, reason="rapid_burst")
        p = batch(self.actor)
        self.receipt("late", "#PFM40 Mountain Road")
        r = self.run_batch(p["run_id"])
        self.assertEqual(r["counts"]["ballots_submitted"], 1)
        self.assertEqual(batch(self.actor, p["run_id"]), r)
        self.assertEqual(RawVote.objects.get().chart_show_id, self.show.pk)
        self.assertEqual(InboundEvent.objects.get().message_id, "a")
        self.assertEqual(UnassignedVote.objects.filter(state="pending").count(), 4)
        flag.refresh_from_db()
        self.assertEqual(flag.state, "pending")

    def test_scoped_flag_and_existing_review(self):
        prior = User.objects.create(station=STATION, channel="sms", user_ref="263771234569")
        vote = RawVote.objects.create(station=STATION, user=prior, chart_show=self.show,
            vote_date=timezone.localdate(), raw_input="Example Performer - Mountain Road",
            match_key="pending", ai_status="review")
        for key, reason in [("burst", "rapid_burst"), ("identical", "repeated_identical_vote")]:
            SuspectedSpamVote.objects.create(station=STATION, chart_show=self.show, provider="bird",
                sender="263771234568", message_id=key, vote_text="Mountain Road", text="PFM40 Mountain Road",
                received_at=self.now, reason=reason)
        old = self.receipt("closed", "#PFM40 Mountain Road")
        old.reason = "show_closed"
        old.received_at -= timedelta(days=7)
        old.save()
        r = self.run_batch(batch(self.actor)["run_id"])
        vote.refresh_from_db()
        self.assertEqual(vote.ai_status, "approved")
        self.assertEqual(r["counts"]["spam / released"], 1)
        self.assertEqual(r["counts"]["spam / spam_hold"], 1)
        self.assertEqual(RawVote.objects.count(), 2)

    def test_original_power_code_and_conflicting_programme(self):
        self.receipt("clear", "P40 Example Performer - Mountain Road")
        self.receipt("unknown", "XP40 Example Performer - Mountain Road")
        ChartShow.objects.create(station=STATION, name="Alternate countdown", code="ALT50")
        self.receipt("mixed", "P40 Example Performer - Mountain Road ALT50")
        result = self.run_batch(batch(self.actor)["run_id"])
        self.assertEqual(result["counts"]["unassigned / assigned"], 1)
        self.assertEqual(result["counts"]["unassigned / other_or_unclear_show"], 2)
        self.assertEqual(InboundEvent.objects.get().message_id, "clear")

    def test_uncoded_song_recovery_preserves_other_programmes(self):
        self.receipt("uncoded", "Mountain Road")
        self.receipt("duplicate", "Example Performer - Mountain Road")
        self.receipt("gospel", "Gospel Top 20 Mountain Road")
        self.receipt("annual", "Power FM Top 50 Mountain Road")
        self.receipt("typo", "PG2O Mountain Road")
        self.receipt("unknown", "Happy Christmas everyone")
        result = self.run_batch(batch(self.actor)["run_id"])
        self.assertEqual(result["counts"]["uncoded_ballots_submitted"], 1)
        self.assertEqual(result["counts"]["unassigned / other_or_unclear_show"], 3)
        self.assertEqual(InboundEvent.objects.get().message_id, "uncoded")
        self.assertEqual(UnassignedVote.objects.filter(state="pending").count(), 5)

    def test_reconcile_closes_only_the_snapshot_and_preserves_evidence(self):
        from apps.voting.models import ReviewAudit
        other, _ = ChartShow.objects.update_or_create(station=STATION, name="Gospel Top 20",
            defaults=dict(code="PG20", kind="weekly", schedule_mode="manual", manual_open=True, is_enabled=True))
        self.now = timezone.now()
        self.receipt("fuzzy", "PFM40 Example Prfr - Mountain Rod")
        self.receipt("duplicate", "P40 Example Performer - Mountain Road")
        self.receipt("ambiguous", "PFM40 PG20 Mountain Road")
        self.receipt("unmatched", "hello good morning everyone")
        self.receipt("closed", "PFM40 Mountain Road")
        UnassignedVote.objects.filter(message_id="closed").update(reason="show_closed")
        other_receipt = self.receipt("gospel", "PG2O Mountain Road")
        other_receipt.sender = "263771234568"
        other_receipt.save()
        plan = batch(self.actor, reconcile=True)
        self.receipt("after-snapshot", "Mountain Road")
        report = self.run_batch(plan["run_id"])
        self.assertEqual(report["counts"]["ballots for Power FM Top 40"], 1)
        self.assertEqual(report["counts"]["ballots for Gospel Top 20"], 1)
        self.assertEqual(RawVote.objects.filter(chart_show=other).count(), 1)
        self.assertEqual(UnassignedVote.objects.filter(state="pending").get().message_id, "after-snapshot")
        self.assertEqual(UnassignedVote.objects.get(message_id="unmatched").state, "auto_unmatched")
        self.assertEqual(ReviewAudit.objects.filter(action="power_routing_disposition").count(), 4)
        self.assertEqual(batch(self.actor, plan["run_id"]), report)
        self.assertEqual(RawVote.objects.count(), 2)

    def test_song_queue_reconciles_group_and_its_existing_ballot(self):
        from apps.voting.models import MatchKeyMapping, StationRecordingRedirect
        from apps.voting.power_song_review import batch as songs
        pending = CleanedSong.objects.create(station=STATION, status="pending", artist="Example Prfr",
            title="Mountain Rod", canonical_name="Example Prfr - Mountain Rod")
        MatchKeyMapping.objects.create(station=STATION, match_key="pending", cleaned_song=pending)
        listener = User.objects.create(station=STATION, channel="sms", user_ref="263771234569")
        vote = RawVote.objects.create(station=STATION, user=listener, chart_show=self.show,
            vote_date=timezone.localdate(), raw_input="Example Prfr - Mountain Rod",
            match_key="pending", ai_status="review")
        plan = songs(self.actor)
        late = CleanedSong.objects.create(station=STATION, status="pending", canonical_name="Later")
        result = songs(self.actor, plan["run_id"])
        self.assertTrue(result["done"])
        self.assertEqual(result["counts"]["ballots / approved"], 1)
        vote.refresh_from_db()
        self.assertEqual(vote.ai_status, "approved")
        self.assertEqual(StationRecordingRedirect.objects.get(source=pending).target_id, self.song.id)
        self.assertTrue(CleanedSong.objects.filter(pk=late.pk, status="pending").exists())
        self.assertEqual(songs(self.actor, plan["run_id"]), result)
