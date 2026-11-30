import uuid
from datetime import timedelta

from django.contrib.auth import get_user_model
from django.core.cache import cache
from django.test import Client, TestCase, override_settings
from django.utils import timezone

from apps.accounts.models import BroadcastStation
from apps.voting.models import (
    ChartShow, CleanedSong, InboundEvent, MatchKeyMapping, OutboundMessage, RawVote, SmsGateway, SmsReceipt,
    SmsVotingSettings, StationVotingConfig, UnassignedVote, VoteJob,
)
from apps.voting.sms_gateway import digest, issue_code, split_choices
from apps.voting.worker import run_one
from apps.voting.services import VotingService


@override_settings(SECURE_SSL_REDIRECT=False, AI_ALL_VOTES=True)
class SmsGatewayTests(TestCase):
    def setUp(self):
        cache.clear()
        self.station = BroadcastStation.objects.get(pk="radio_zimbabwe")
        self.admin = get_user_model().objects.create_superuser(username="sms-admin")
        self.options = SmsVotingSettings.objects.create(station=self.station, enabled=True)
        self.show = ChartShow.objects.create(
            station=self.station.pk, name="SMS test programme", code="TESTFM",
            schedule_mode="manual", manual_open=True, is_enabled=True, daily_limit=5,
        )
        self.gateway = SmsGateway.objects.create(
            station=self.station, name="Studio phone", credential_digest=digest("a" * 43)
        )
        self.auth = f"Bearer {self.gateway.pk}." + "a" * 43
        self.phone = Client()

    def post(self, endpoint, data, auth=None):
        return self.phone.post(
            f"/api/v1/sms-gateway/{endpoint}/", data, content_type="application/json",
            headers={"Authorization": auth} if auth else {},
        )

    def payload(self, body):
        return {
            "message_id": str(uuid.uuid4()), "received_at": timezone.now().isoformat(),
            "sender": "0771234567", "message": body, "station": "power_fm",
        }

    def test_expired_repeat_and_rotation_keep_station_and_gateway_identity(self):
        expired = issue_code(self.station, "Old code", self.admin)
        from apps.voting.models import SmsPairingCode
        SmsPairingCode.objects.filter(digest=digest(expired)).update(
            expires_at=timezone.now() - timedelta(seconds=1)
        )
        self.assertEqual(self.post("pair", {"code": expired}).status_code, 403)
        code = issue_code(self.station, "Studio phone", self.admin, self.gateway)
        result = self.post("pair", {"code": code, "gateway_id": str(self.gateway.pk)})
        self.assertEqual(result.status_code, 201)
        self.assertEqual(result.json()["gateway_id"], str(self.gateway.pk))
        self.assertEqual(self.post("pair", {"code": code, "gateway_id": str(self.gateway.pk)}).status_code, 403)
        data = self.payload("VOTE: TESTFM: Artist - Song")
        self.assertEqual(self.post("messages", data, self.auth).status_code, 401)
        rotated = f"Bearer {self.gateway.pk}.{result.json()['credential']}"
        self.assertEqual(self.post("messages", data, rotated).status_code, 202)

    def test_five_choices_with_one_invalid_choice_and_retry(self):
        text = "VOTE: TESTFM: Killer T - Mari Yechema # Ray Bopoto - Favour # 123 # Winky D - Ijipita # Tamy Moyo - Kwandinobva"
        data = self.payload(text)
        accepted = self.post("messages", data, self.auth)
        self.assertEqual(accepted.status_code, 202)
        self.assertEqual(accepted.json()["message_id"], data["message_id"])
        self.assertEqual(self.post("messages", data, self.auth).status_code, 200)
        self.assertEqual(self.post("messages", {**data, "message": "VOTE: Changed"}, self.auth).status_code, 409)
        self.assertTrue(run_one(InboundEvent))
        self.assertFalse(run_one(InboundEvent))
        event = InboundEvent.objects.get()
        self.assertEqual(event.text, text)
        self.assertEqual(event.sender, data["sender"])
        self.assertEqual(event.sms_rejected_count, 1)
        self.assertEqual(SmsReceipt.objects.count(), 1)
        self.assertEqual(VoteJob.objects.count(), 4)
        self.assertEqual(OutboundMessage.objects.count(), 0)
        self.assertEqual(set(RawVote.objects.values_list("source", "station", "chart_show_id")),
                         {("sms", self.station.pk, self.show.pk)})
        self.assertEqual(list(event.recorded_vote.order_by("receipt_choice").values_list("receipt_choice", flat=True)),
                         [0, 1, 3, 4])

    def test_same_song_is_only_recorded_once_even_when_station_allows_repeats(self):
        StationVotingConfig.objects.update_or_create(station=self.station.pk, defaults={"repeat_song_policy": "allow"})
        data = self.payload("VOTE TESTFM: Ray Bopoto - Favour # ray bopoto - favour # Killer T - Mari Yechema")
        self.assertEqual(self.post("messages", data, self.auth).status_code, 202)
        run_one(InboundEvent)
        self.assertEqual(RawVote.objects.count(), 2)
        self.assertEqual(self.post("messages", {**data, "message_id": str(uuid.uuid4())}, self.auth).status_code, 202)
        run_one(InboundEvent)
        self.assertEqual(RawVote.objects.count(), 4)

    def test_aliases_matched_later_count_once_per_sms(self):
        from apps.charts.show_rankings import counts_for_show

        StationVotingConfig.objects.update_or_create(
            station=self.station.pk, defaults={"repeat_song_policy": "allow"}
        )
        data = self.payload("VOTE TESTFM: Ray Bopoto - Favour # Ray Bopotto - Favour")
        self.assertEqual(self.post("messages", data, self.auth).status_code, 202)
        run_one(InboundEvent)
        self.assertEqual(RawVote.objects.count(), 2)
        canonical = CleanedSong.objects.create(
            station=self.station.pk, artist="ray bopoto", title="favour",
            canonical_name="Ray Bopoto - Favour", status="verified"
        )
        for vote in RawVote.objects.all():
            MatchKeyMapping.objects.create(
                station=self.station.pk, match_key=vote.match_key, cleaned_song=canonical
            )
        RawVote.objects.update(ai_status="approved")
        day = timezone.localdate()
        self.assertEqual(counts_for_show(self.show, day, day), {canonical.pk: 1})

    def test_heartbeat_diagnostics_and_unpair(self):
        status = self.post("heartbeat", {
            "app_version": "1.0.0", "sim_ready": True, "pending": 3, "failed": 1,
            "device_model": "Test phone", "android_sdk": 35,
        }, self.auth)
        self.assertEqual(status.status_code, 200)
        self.gateway.refresh_from_db()
        self.assertEqual(self.gateway.device_model, "Test phone")
        self.assertEqual(self.gateway.pending_count, 3)
        self.assertTrue(self.gateway.sim_ready)
        self.assertEqual(self.post("unpair", {}, self.auth).status_code, 200)
        self.assertEqual(self.post("unpair", {}, self.auth).status_code, 401)

    def test_cross_channel_daily_cap_and_misspellings(self):
        StationVotingConfig.objects.update_or_create(station=self.station.pk, defaults={"station_daily_limit": 3})
        VotingService("whatsapp", "263771234567", self.station.pk).handle_incoming_text(
            "Tamy Moyo - Kwandinobva", chart_show=self.show
        )
        data = self.payload("VOTE TESTFM: Kiiler T - Mari Yechma # Unrecognised Song # Winky D - Ijipita")
        self.assertEqual(self.post("messages", data, self.auth).status_code, 202)
        run_one(InboundEvent)
        sms = RawVote.objects.filter(source="sms")
        self.assertEqual(sms.count(), 2)
        self.assertTrue(sms.filter(raw_input="Unrecognised Song", ai_status="awaiting").exists())
        self.assertEqual(InboundEvent.objects.get().sms_rejected_count, 1)

    def test_exact_song_count_does_not_create_partial_ballot(self):
        self.options.exact_count = True
        self.options.max_songs = 3
        self.options.save()
        data = self.payload("VOTE TESTFM: Killer T - Mari Yechema # Tamy Moyo - Kwandinobva")
        self.assertEqual(self.post("messages", data, self.auth).status_code, 202)
        run_one(InboundEvent)
        self.assertFalse(RawVote.objects.exists())
        self.assertEqual(InboundEvent.objects.get().sms_outcomes[0]["reason"], "song_count")

    def test_no_vote_prefix_revocation_and_unrouted_message(self):
        otp = self.payload("Your verification code is 123456")
        self.assertEqual(self.post("messages", otp, self.auth).status_code, 422)
        ambiguous = self.payload("VOTE: Artist - Song # Other artist - Other song")
        self.assertEqual(self.post("messages", ambiguous, self.auth).json()["disposition"], "routing_review")
        self.assertEqual(UnassignedVote.objects.get().reason, "missing_or_unknown_code")
        self.assertFalse(InboundEvent.objects.exists())
        self.gateway.revoked_at = timezone.now()
        self.gateway.save()
        self.assertEqual(self.post("messages", ambiguous, self.auth).status_code, 401)

    def test_late_sms_is_held_when_manual_window_cannot_be_confirmed(self):
        data = self.payload("VOTE TESTFM: Ray Bopoto - Favour")
        data["received_at"] = (timezone.now() - timedelta(hours=1)).isoformat()
        self.assertEqual(self.post("messages", data, self.auth).json()["disposition"], "routing_review")
        self.assertEqual(UnassignedVote.objects.get().reason, "sms_period_unconfirmed")
        self.assertFalse(InboundEvent.objects.exists())

    def test_incoming_and_reporting_show_receipts_and_attempted_choices_separately(self):
        data = self.payload("VOTE TESTFM: Ray Bopoto - Favour # 123")
        self.assertEqual(self.post("messages", data, self.auth).status_code, 202)
        run_one(InboundEvent)
        self.client.force_login(self.admin)
        root = f"/api/workspace/incoming?show_id={self.show.pk}"
        self.assertEqual(len(self.client.get(root + "&source=whatsapp").json()["items"]), 0)
        row = self.client.get(root + "&source=sms").json()["items"][0]
        self.assertEqual(row["source_label"], "SMS")
        self.assertEqual(row["original_sms"], data["message"])
        self.assertEqual(row["listener"], "••••4567")
        analytics = self.client.get(f"/api/workspace/source-analytics?show_id={self.show.pk}").json()
        self.assertEqual((analytics["combined_votes"], analytics["sms_messages"], analytics["sms_rejected_choices"]),
                         (1, 1, 1))

    def test_conservative_punctuation(self):
        self.assertEqual(
            split_choices("Boy Nino, Mandie Mae, TBK - Angiy'ngeni"), ["Boy Nino, Mandie Mae, TBK - Angiy'ngeni"]
        )
        self.assertEqual(split_choices("Artist A - Song A; Artist B - Song B\nArtist C - Song C"),
                         ["Artist A - Song A", "Artist B - Song B", "Artist C - Song C"])
