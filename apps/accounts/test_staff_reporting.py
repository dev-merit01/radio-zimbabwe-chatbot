from datetime import timedelta

from django.contrib.auth import get_user_model
from django.test import TestCase, override_settings
from django.urls import reverse
from django.utils import timezone

from apps.accounts.models import AccountProfile, BroadcastStation, PresenterAssignment, StaffAccess
from apps.voting.models import (
    ChartShow,
    CleanedSong,
    InboundEvent,
    MatchKeyMapping,
    RawVote,
    StationVotingConfig,
    SuspectedSpamVote,
    UnassignedVote,
    User,
)


@override_settings(SECURE_SSL_REDIRECT=False, ALLOW_REPEAT_SONG=False)
class DirectorReportingTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        cls.actor = get_user_model().objects.create_user("director-test")
        cls.access = StaffAccess.objects.create(
            user=cls.actor, role="director", privileges=["view_overview", "incoming"]
        )
        cls.show = ChartShow.objects.get(station="radio_zimbabwe", code="G20")
        cls.show.eligibility_enforced = False
        cls.show.save()
        cls.other = ChartShow.objects.get(station="national_fm", code="N20")
        cls.listener = User.objects.create(
            station=cls.show.station, channel="sms", user_ref="+263777000000"
        )
        song = CleanedSong.objects.create(
            station=cls.show.station,
            artist="Test",
            title="Music",
            canonical_name="Test - Music",
            status="verified",
        )
        MatchKeyMapping.objects.create(
            station=cls.show.station, match_key="test::music", cleaned_song=song
        )
        cls.home = reverse("accounts:staff_home")

    def setUp(self):
        self.client.force_login(self.actor)

    def vote(self, **changes):
        values = dict(
            station=self.show.station,
            chart_show=self.show,
            submitted_code=changes.get("chart_show", self.show).code,
            user=self.listener,
            ai_status="approved",
            artist_raw="Test",
            song_raw="Music",
            match_key="test::music",
            vote_date=timezone.localdate(),
        )
        return RawVote.objects.create(**(values | changes))

    def test_feed_deduplicates_receipts_and_matches_chart_rules(self):
        common = dict(
            station=self.show.station,
            chart_show=self.show,
            provider="sms",
            sender=self.listener.user_ref,
            text="private message",
            submitted_code=self.show.code,
        )
        linked = InboundEvent.objects.create(**common, message_id="1", state="done")
        self.vote(receipt=linked)
        self.vote()
        self.vote(ai_status="review", song_raw="+263777000000")
        InboundEvent.objects.create(
            **common,
            message_id="2",
            state="done",
            reply="✅ Submission received! Song verification",
        )
        InboundEvent.objects.create(**common, message_id="3")
        InboundEvent.objects.create(
            **common, message_id="4", state="done", reply="Limit reached"
        )
        SuspectedSpamVote.objects.create(
            **common, message_id="5", received_at=timezone.now()
        )
        UnassignedVote.objects.create(
            station=self.show.station,
            intended_show=self.show,
            sender="private",
            message_id="6",
            reason="show_closed",
            received_at=timezone.now(),
        )
        url = self.home + f"?show={self.show.pk}&tab=incoming"
        page = self.client.get(url)
        self.assertEqual(
            (
                page.context["received"],
                page.context["counted"],
                page.context["needs_review"],
            ),
            (6, 1, 3),
        )
        self.assertEqual(page.context["feed"].paginator.count, 7)
        self.assertContains(page, "Held for routing")
        self.assertNotContains(page, self.listener.user_ref)
        self.assertNotContains(page, "private message")
        filtered = self.client.get(url + "&counted=1")
        self.assertEqual(filtered.context["feed"].paginator.count, 1)
        self.assertContains(filtered, "Music")
        StationVotingConfig.objects.update_or_create(
            station=self.show.station, defaults={"repeat_song_policy": "allow"}
        )
        self.assertEqual(self.client.get(url).context["counted"], 2)
        self.show.eligibility_enforced = True
        self.show.save()
        self.assertEqual(self.client.get(url).context["counted"], 0)

    def test_missing_code_and_later_assignment_never_inflate_received(self):
        common = dict(station=self.show.station, provider="bird", sender="listener", message_id="held")
        UnassignedVote.objects.create(**common, received_at=timezone.now(), state="assigned")
        event = InboundEvent.objects.create(**common, chart_show=self.show, submitted_code=self.show.code)
        self.vote(receipt=event, ai_status="review")
        self.vote(submitted_code="", ai_status="review")
        self.vote(ai_status="review")
        for scope in ({"show": self.show.pk}, {"station": self.show.station}, {}):
            page = self.client.get(self.home, scope)
            self.assertEqual(page.context["received"], 1)
            self.assertEqual(sum(row[1] for row in page.context["trend"]), 1)

    def test_station_artwork_in_directory_and_selected_station(self):
        for slug, filename in (
            ("national_fm", "national_fm.webp"),
            ("radio_zimbabwe", "radioZim.jpg"),
            ("power_fm", "power_fm.webp"),
            ("central_radio", "central_radio.webp"),
            ("khulumani_fm", "khulumani_fm.png"),
            ("classic_263", "classic_263.webp"),
            ("luzibo_radio", "luzibo_radio.webp"),
        ):
            with self.subTest(slug=slug):
                fallback = f"/static/images/{filename}"
                directory = self.client.get(self.home)
                self.assertContains(directory, f'src="{fallback}" data-logo-fallback="{fallback}"')
                override = f"https://example.com/{slug}.png"
                BroadcastStation.objects.filter(pk=slug).update(logo_url=override)
                page = self.client.get(self.home, {"station": slug})
                self.assertContains(page, f'src="{override}" data-logo-fallback="{fallback}"', count=3)
                fragment = self.client.get(self.home, headers={"X-AirVote-Fragment": "report"})
                self.assertContains(fragment, f'src="{override}" data-logo-fallback="{fallback}"')

    def test_dates_scope_and_revocation(self):
        self.vote(vote_date=timezone.localdate() - timedelta(days=2))
        self.vote(
            station=self.other.station,
            chart_show=self.other,
            song_raw="outside-assignment",
        )
        self.access.selected_shows_only = True
        self.access.save()
        self.access.shows.add(self.show)
        page = self.client.get(self.home)
        self.assertEqual(page.context["received"], 0)
        page = self.client.get(self.home + "?period=week&tab=incoming")
        self.assertEqual(page.context["received"], 1)
        self.assertEqual(page.context["trend"][4][1], 1)
        self.assertNotContains(page, "outside-assignment")
        self.assertEqual(
            self.client.get(self.home + f"?show={self.other.pk}").status_code, 404
        )
        self.access.privileges = []
        self.access.save()
        self.assertEqual(self.client.get(self.home + "?tab=incoming").status_code, 403)
        self.assertEqual(self.client.get(self.home + "?counted=1").status_code, 403)
        self.assertNotContains(
            self.client.get(self.home + f"?show={self.show.pk}"),
            "Latest incoming votes",
        )

    def test_archives_follow_the_show_and_verified_catalogue_is_shared(self):
        from apps.voting.models import WeeklyChart

        self.access.privileges = ["catalogue", "archives"]
        self.access.save()
        sibling = ChartShow.objects.get(station=self.show.station, code="GP20")
        self.vote()
        today = timezone.localdate()
        charts = [
            WeeklyChart.objects.create(
                station=show.station, chart_show=show, week_start=today, week_end=today,
                week_number=1, year=today.year, is_finalized=True,
            ) for show in (self.show, sibling, self.other)
        ]
        base = {"station": self.show.station, "show": self.show.pk}
        editions = self.client.get(self.home, {**base, "tab": "archives"})
        self.assertEqual(list(editions.context["records"]), [charts[0]])
        wrong = {**base, "tab": "archives", "archive": charts[1].pk}
        self.assertEqual(self.client.get(self.home, wrong).status_code, 404)
        self.assertContains(self.client.get(self.home, {**base, "tab": "archives", "archive": charts[0].pk}), "Published chart")
        self.assertEqual(self.client.get(self.home, {**base, "tab": "archives", "archive": charts[0].pk, "export": "1"}).status_code, 403)
        songs = self.client.get(self.home, {**base, "tab": "catalogue"})
        self.assertEqual([row.title for row in songs.context["records"]], ["Music"])
        songs = self.client.get(self.home, {"show": sibling.pk, "tab": "catalogue"})
        self.assertEqual([row.title for row in songs.context["records"]], ["Music"])

    def test_roles_share_coded_submission_totals_within_their_scope(self):
        self.vote()
        self.vote()
        self.vote(vote_date=timezone.localdate() - timedelta(days=2))
        self.vote(station=self.other.station, chart_show=self.other)
        SuspectedSpamVote.objects.create(station=self.show.station, chart_show=self.show,
                                         submitted_code=self.show.code, provider="sms", message_id="held", received_at=timezone.now())
        for status in ("pending", "unidentified"):
            CleanedSong.objects.create(station=self.show.station, artist="Artist", title=status,
                                       canonical_name=f"Artist - {status}", status=status)
        self.vote(submitted_code="", ai_status="review")
        UnassignedVote.objects.create(station=self.show.station, provider="bird", message_id="uncoded",
                                      received_at=timezone.now())
        for role in ("director", "manager", "admin", "station_admin", "superuser", "presenter"):
            with self.subTest(role=role):
                user = get_user_model().objects.create_user(f"parity-{role}", is_superuser=role == "superuser")
                if role != "superuser":
                    grant = StaffAccess.objects.create(user=user, role=role, privileges=["view_overview", "view_review"])
                    grant.stations.add(self.show.station)
                if role == "presenter":
                    AccountProfile.objects.update_or_create(user=user, defaults={"station": self.show.station})
                    PresenterAssignment.objects.create(user=user, chart_show=self.show)
                    grant.shows.add(self.show)
                self.client.force_login(user)
                for period, expected in (("today", (3, 1, 1)), ("week", (4, 2, 1))):
                    if role in ("director", "manager", "admin"):
                        response = self.client.get(self.home, {"station": self.show.station, "show": self.show.pk,
                                                              "tab": "overview", "period": period})
                        self.assertEqual(response.status_code, 200)
                        result = tuple(response.context[k] for k in ("received", "counted", "queue_count"))
                    else:
                        response = self.client.get("/api/workspace/overview", {"show_id": self.show.pk,
                                                   "report_period": period}, headers={"X-AirVote-Station": self.show.station})
                        self.assertEqual(response.status_code, 200)
                        result = tuple(response.json()[k] for k in ("received", "verified_votes", "pending_songs"))
                    if role == "presenter":
                        self.assertEqual(response.json()["report_period"], period)
                        self.assertFalse(response.json()["can_review"])
                        expected = (*expected[:2], 0)
                    self.assertEqual(result, expected)
