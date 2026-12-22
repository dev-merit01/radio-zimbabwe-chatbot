from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from django.core.management import call_command
from django.test import TestCase, override_settings

from apps.charts.show_rankings import counts_for_show
from apps.voting.models import ChartShow, EditionCandidate, EligibleEdition, InboundEvent, OutboundMessage, VideoNominee
from apps.voting.video_countdown import STATION, receive_video


class VideoCountdownTests(TestCase):
    def setUp(self):
        call_command("setup_video_countdown", verbosity=0)
        self.start = datetime(2026, 12, 22, 23, 30, tzinfo=ZoneInfo("Africa/Harare"))
        self.show = ChartShow.objects.get(station=STATION)
        self.show.is_enabled = True
        self.show.campaign_start = self.start
        self.show.campaign_end = self.start + timedelta(days=10)
        self.show.save()
        self.edition = EligibleEdition.objects.create(
            chart_show=self.show, station=STATION, chart_date=self.show.campaign_end.date(),
            voting_start=self.start.date(), voting_end=self.show.campaign_end.date(), status="locked",
        )
        self.nominees = list(VideoNominee.objects.select_related("song").order_by("pk"))
        self.assertEqual(len(self.nominees), 200)
        EditionCandidate.objects.bulk_create([EditionCandidate(edition=self.edition, song_id=n.song_id)
                                             for n in self.nominees])

    @override_settings(SECURE_SSL_REDIRECT=False)
    def test_write_in_verification_and_daily_allowance(self):
        from django.contrib.auth import get_user_model
        from apps.voting.models import VideoDelivery

        self.client.force_login(get_user_model().objects.create_superuser("reviewer", password="local-test"))
        self.client.post("/accounts/switch-station/", {"station": STATION})
        self.assertTrue(receive_video("write", "viewer", "Example Artist - New Video", self.start))
        self.assertFalse(receive_video("retry", "viewer", "example artist — new video", self.start))
        for i, nominee in enumerate(self.nominees[:4]):
            self.assertTrue(receive_video(str(i), "viewer", nominee.song.canonical_name, self.start))
        self.assertFalse(receive_video("sixth", "viewer", "Other Artist - Other Video", self.start))
        delivery = VideoDelivery.objects.get(message_id="write")
        vote = delivery.vote
        self.assertEqual(vote.ai_status, "video_review")
        self.assertEqual(sum(counts_for_show(self.show, self.start.date(), self.start.date()).values()), 4)
        data = {"artist": "Example Artist", "title": "New Video", "credit": "Example Artist",
                "video_url": "https://youtu.be/abcdefghijk", "released_on": "2025-06-01"}
        url = "/api/workspace/video-nominees/add"
        self.assertEqual(self.client.post(url, data, content_type="application/json").status_code, 400)
        data["released_on"] = "2026-06-01"
        self.assertEqual(self.client.post(url, data, content_type="application/json").status_code, 200)
        target = VideoNominee.objects.get(youtube_id="abcdefghijk")
        def review(action):
            result = self.client.post(f"/api/votes/{vote.pk}/review", {"action": action, "target_song_id": target.song_id},
                                      content_type="application/json", HTTP_X_AIRVOTE_STATION=STATION)
            self.assertEqual(result.status_code, 200, result.content)
        review("verify")
        self.assertEqual(counts_for_show(self.show, self.start.date(), self.start.date())[target.song_id], 1)
        self.assertEqual(self.edition.candidates.count(), 200)
        review("reject")
        self.assertNotIn(target.song_id, counts_for_show(self.show, self.start.date(), self.start.date()))

    def test_quota_and_retries_across_midnight(self):
        titles = [n.song.canonical_name for n in self.nominees[:6]]
        self.assertFalse(receive_video("early", "listener", titles[0], self.start - timedelta(seconds=1)))
        self.assertFalse(receive_video("unknown", "listener", "Malformed", self.start))
        self.assertFalse(receive_video("list", "listener", "\n".join(titles[:2]), self.start))
        self.assertTrue(receive_video("0", "listener", titles[0].upper().replace(" - ", "—"), self.start))
        self.assertFalse(receive_video("alias", "listener", titles[0], self.start))
        for index in range(1, 5):
            self.assertTrue(receive_video(str(index), "listener", titles[index], self.start))
        self.assertFalse(receive_video("sixth", "listener", titles[5], self.start))
        tomorrow = self.start + timedelta(minutes=30)
        self.assertFalse(receive_video("sixth", "listener", titles[5], tomorrow))
        self.assertFalse(receive_video("0", "listener", titles[0], tomorrow))
        self.assertTrue(receive_video("fresh", "listener", titles[0], tomorrow))
        self.assertFalse(receive_video("late", "listener", titles[0], self.show.campaign_end))
        self.assertEqual(sum(counts_for_show(self.show, self.start.date(), tomorrow.date()).values()), 6)
        self.assertEqual(InboundEvent.objects.filter(station=STATION, state="done").count(), 6)
        self.assertFalse(OutboundMessage.objects.exists())


    @override_settings(SECURE_SSL_REDIRECT=False, BIRD_WEBHOOK_SECRET="dmlkZW8tdGVzdA==", BIRD_SILENT_VOTING=False)
    def test_signed_webhook_on_the_dedicated_number(self):
        import base64
        import hashlib
        import hmac
        import json
        import time
        from unittest.mock import patch

        text = self.nominees[0].song.canonical_name
        body = json.dumps({"type": "whatsapp.received", "data": {
            "whatsapp_id": "wam-video", "direction": "inbound",
            "to": {"phone_number": "+263719122204"}, "from": {"phone_number": "+263771234567"},
            "text": {"body": text},
        }})
        timestamp = str(int(time.time()))
        signature = base64.b64encode(hmac.new(b"video-test", ("v1." + timestamp + "." + body).encode(),
                                               hashlib.sha256).digest()).decode()
        with patch("django.utils.timezone.now", return_value=self.start):
            response = self.client.post("/webhook/bird/", body, content_type="application/json",
                                        HTTP_WEBHOOK_ID="v1", HTTP_WEBHOOK_TIMESTAMP=timestamp,
                                        HTTP_WEBHOOK_SIGNATURE="v1," + signature)
        self.assertEqual(response.status_code, 200)
        from apps.dashboard.workspace import incoming_listener

        receipt = InboundEvent.objects.get(message_id="wam-video")
        self.assertEqual(receipt.state, "done")
        vote = receipt.recorded_vote
        self.assertEqual(incoming_listener(vote), "••••4567")
        vote.user.phone_last_four = None
        self.assertEqual(incoming_listener(vote), "Number unavailable")
        self.assertFalse(OutboundMessage.objects.exists())
        self.assertContains(self.client.get("/video-top-50/"), text)


    @override_settings(SECURE_SSL_REDIRECT=False, BIRD_TV50_WEBHOOK_SECRET="dmlkZW8tdGVzdA==",
                       BIRD_WEBHOOK_SECRET="b3RoZXI=")
    def test_tv50_subscription_isolated_by_signature_and_recipient(self):
        import base64
        import hashlib
        import hmac
        import json
        import time
        from unittest.mock import patch

        def deliver(number, key=b"video-test", message_id="tv50-subscription-test"):
            body = json.dumps({"type": "whatsapp.received", "data": {
                "whatsapp_id": message_id, "direction": "inbound",
                "to": {"phone_number": number}, "from": {"phone_number": "+263771234567"},
                "text": {"body": self.nominees[0].song.canonical_name},
            }}).encode()
            timestamp = str(int(time.time()))
            signature = hmac.new(key, ("evt." + timestamp + ".").encode() + body, hashlib.sha256).digest()
            return self.client.post("/webhook/bird/tv50/", body, content_type="application/json",
                                    HTTP_WEBHOOK_ID="evt", HTTP_WEBHOOK_TIMESTAMP=timestamp,
                                    HTTP_WEBHOOK_SIGNATURE="v1," + base64.b64encode(signature).decode())

        with patch("django.utils.timezone.now", return_value=self.start):
            self.assertEqual(deliver("+263719122204", key=b"other").status_code, 403)
            with patch("apps.bot.views.bird_station_for_message", side_effect=AssertionError):
                for number in ("+263790603340", "", None):
                    self.assertTrue(deliver(number).json()["ignored"])
            self.assertFalse(InboundEvent.objects.exists())
            self.show.is_enabled = False
            self.show.save()
            self.assertEqual(deliver("+263719122204", message_id="closed-delivery").status_code, 200)
            self.assertFalse(InboundEvent.objects.exists())
            self.show.is_enabled = True
            self.show.save()
            self.assertEqual(deliver("+263719122204").status_code, 200)
            self.assertEqual(InboundEvent.objects.get(message_id="tv50-subscription-test").state, "done")
            self.assertFalse(OutboundMessage.objects.exists())


@override_settings(SECURE_SSL_REDIRECT=False)
class VideoCountdownSetupTests(TestCase):
    def test_admin_configures_one_show_without_opening_voting_by_default(self):
        from django.contrib.auth import get_user_model
        from django.utils import timezone

        call_command("setup_video_countdown", verbosity=0)
        call_command("setup_video_countdown", verbosity=0)
        show = ChartShow.objects.get(station=STATION)
        self.assertEqual(VideoNominee.objects.filter(featured=True, released_on__year=2026).count(), 200)
        self.assertFalse(show.is_enabled)
        self.client.force_login(get_user_model().objects.create_superuser("video-admin", password="local-test-password"))
        self.client.post("/accounts/switch-station/", {"station": STATION})

        def post(endpoint, data):
            response = self.client.post("/api/workspace/" + endpoint, data, content_type="application/json")
            self.assertEqual(response.status_code, 200, response.content)
            return response.json()

        start = timezone.now() - timedelta(hours=1)
        end = start + timedelta(days=20)
        config = {"id": show.pk, "name": "Video Top 50", "code": "VIDEO50", "kind": "year_end",
                  "schedule_mode": "campaign", "chart_size": 50, "daily_limit": 5,
                  "campaign_start": start.isoformat(), "campaign_end": end.isoformat()}
        self.assertEqual(show.name, "ZBC TOP 50")
        self.assertEqual(post("shows/save", {**config, "is_enabled": True})["show"]["is_enabled"], True)
        show.refresh_from_db()
        self.assertTrue(show.accepts_at(timezone.now()))
        self.assertTrue(show.eligible_editions.filter(status="locked").exists())
        edition = post("eligibility/create", {"chart_show_id": show.pk, "chart_date": timezone.localdate(end).isoformat()})
        self.assertEqual(edition["edition"]["candidate_count"], 200)
        self.assertEqual(post("shows/save", {**config, "is_enabled": True})["show"]["is_enabled"], True)
        self.client.logout()
        self.assertContains(self.client.get("/video-top-50/"), "Watch on YouTube", count=200)
