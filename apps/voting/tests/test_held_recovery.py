from datetime import timedelta

from django.contrib.auth import get_user_model

from django.test import TestCase, override_settings
from django.utils import timezone

from apps.voting.held_recovery import STATION, assess, catalogue_index, recover
from apps.voting.models import ChartShow, CleanedSong, InboundEvent, RawVote, UnassignedVote, BlockedVotingPhone
from apps.voting.channels import sender_block_key


@override_settings(AI_ALL_VOTES=True)
class HeldRecoveryTests(TestCase):
    def setUp(self):
        now = timezone.now()
        self.show = ChartShow(station=STATION, code="RZIM50", name="Recovery Top 50", kind="year_end")
        self.show.schedule_mode = "campaign"
        self.show.campaign_start = now - timedelta(days=5)
        self.show.campaign_end = now + timedelta(days=1)
        self.show.is_enabled = True
        self.show.save()
        CleanedSong.objects.create(station=STATION, status="verified", artist="Test Singer",
                                   title="Mountain Road", canonical_name="Test Singer - Mountain Road")
        self.index = catalogue_index()
        self.row = UnassignedVote.objects.create(station=STATION, provider="sms", sender="263771234567",
            message_id="test-rzim-held", text="R Zim 50 Test Snger Mountain Road",
            received_at=now - timedelta(days=2), reason="missing_or_unknown_code")

    def test_preserves_original_receipt_and_only_submits_once(self):
        self.assertEqual(recover(self.row.pk, self.show, self.index), "sent_to_verification")
        self.assertEqual(recover(self.row.pk, self.show, self.index), "already_handled")
        vote = RawVote.objects.get(chart_show=self.show)
        self.assertEqual(vote.vote_date, timezone.localdate(self.row.received_at))
        self.assertEqual(vote.receipt.text, self.row.text)
        self.assertEqual(vote.receipt.message_id, self.row.message_id)
        self.assertEqual(vote.ai_status, "awaiting")

    def test_code_free_and_closed_votes_stay_pending(self):
        self.row.text = "Test Singer - Mountain Road"
        self.row.save()
        self.assertEqual(recover(self.row.pk, self.show, self.index), "review")
        self.row.reason = "show_closed"
        self.assertEqual(assess(self.row, self.show, self.index)[0], "outside_scope")
        self.assertFalse(InboundEvent.objects.filter(message_id=self.row.message_id).exists())

    def test_blocked_sender_stays_held(self):
        key = sender_block_key(self.row.provider, self.row.sender)
        BlockedVotingPhone.objects.create(fingerprint=key)
        self.assertEqual(recover(self.row.pk, self.show, self.index), "blocked_or_flagged")
        self.assertFalse(RawVote.objects.exists())

    @override_settings(SECURE_SSL_REDIRECT=False)
    def test_preview_and_apply_api(self):
        self.client.force_login(get_user_model().objects.create_superuser(username="preview-admin"))
        url = "/api/workspace/unassigned/recover"
        preview = self.client.post(url, {}, content_type="application/json")
        self.assertEqual(preview.status_code, 200)
        self.assertEqual(preview.json()["counts"], {"strong_match": 1})
        self.assertFalse(RawVote.objects.exists())
        apply = self.client.post(url, {"through_id": preview.json()["through_id"], "apply": True},
                                 content_type="application/json")
        self.assertEqual(apply.json()["counts"], {"sent_to_verification": 1})

    def test_followup_preserves_uncertain_programme_and_compares_counted_receipts(self):
        from apps.voting.held_followup import count_audit, review_suggestion
        self.row.text = "Test Singer Mountain Road"
        self.assertEqual(review_suggestion(self.row, self.show, self.index)[0], "programme_uncertain")
        self.row.text = "RZIM 50 Test Singer#Mountain Road"
        self.row.save()
        self.assertEqual(review_suggestion(self.row, self.show, self.index)[0], "strong_match")
        self.assertEqual(recover(self.row.pk, self.show, self.index, assessor=review_suggestion), "sent_to_verification")
        audit = count_audit(self.show)
        self.assertEqual((audit["original_receipts"], audit["statuses"], audit["counted"]), (1, {"awaiting": 1}, 0))
