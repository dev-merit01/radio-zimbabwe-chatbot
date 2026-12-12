"""Presenter permissions, direct publication and immutable candidate lists."""
import json
from datetime import timedelta

from django.contrib.auth import get_user_model
from django.test import Client, TestCase, override_settings
from django.utils import timezone

from apps.accounts.models import AccountProfile, PresenterAssignment
from apps.charts.show_rankings import counts_for_show, ranked_songs
from apps.voting.models import (
    CandidateSongSuggestion, ChartShow, CleanedSong, EditionCandidate,
    EligibleEdition, MatchKeyMapping, RawVote, ReviewAudit, User,
)


@override_settings(SECURE_SSL_REDIRECT=False)
class PresenterEligibleEditionsTests(TestCase):
    def setUp(self):
        self.admin = get_user_model().objects.create_superuser(
            username="chart-administrator", password="Administrator-Test-Password!8"
        )
        self.client.force_login(self.admin)
        self.client.post("/accounts/switch-station/", {"station": "national_fm"})
        self.saturday = ChartShow.objects.create(
            station="national_fm", name="New Saturday Countdown",
            code="WEEK", kind="weekly", schedule_mode="manual",
            manual_open=True, is_enabled=True, broadcast_weekday=5,
        )
        self.gospel = ChartShow.objects.create(
            station="national_fm", name="Sunday Gospel List",
            code="GOSPEL", kind="weekly", schedule_mode="manual",
            manual_open=True, is_enabled=True, broadcast_weekday=6,
        )
        self.power = ChartShow.objects.create(
            station="power_fm", name="Power FM Saturday",
            code="WEEK", kind="weekly", schedule_mode="manual",
            manual_open=True, is_enabled=True, broadcast_weekday=5,
        )
        self.next_saturday = timezone.localdate() + timedelta(
            days=(5 - timezone.localdate().weekday()) % 7 + 14
        )
        self.start = self.next_saturday - timedelta(days=6)
        self.song = CleanedSong.objects.create(
            station="national_fm", artist="Known Artist", title="Known Song",
            canonical_name="Known Artist - Known Song", status="verified",
        )
        self.outsider = CleanedSong.objects.create(
            station="national_fm", artist="Unknown Artist", title="New Track",
            canonical_name="Unknown Artist - New Track", status="verified",
        )

    def post(self, url, data, client=None):
        return (client or self.client).post(
            "/api/workspace/" + url, json.dumps(data),
            content_type="application/json",
        )

    def create_presenter(self, show=None, username="presenter-new"):
        show = show or self.saturday
        response = self.post("presenters/create", {
            "username": username,
            "password": "Presenter-Long-Unique-Test!87",
            "chart_show_id": show.pk,
        })
        self.assertEqual(response.status_code, 200, response.content)
        return get_user_model().objects.get(username=username)

    def create_edition(self, client=None, show=None):
        response = self.post("eligibility/create", {
            "chart_show_id": (show or self.saturday).pk,
            "chart_date": str(self.next_saturday),
        }, client)
        self.assertEqual(response.status_code, 200, response.content)
        return response.json()["edition"]["id"]

    def add_candidate(self, eid, song_id=None, client=None):
        return self.post("eligibility/candidate", {
            "edition_id": eid, "song_id": song_id or self.song.pk,
            "action": "add",
        }, client)

    def published_edition(self):
        eid = self.create_edition()
        self.assertEqual(self.add_candidate(eid).status_code, 200)
        response = self.post("eligibility/submit", {"edition_id": eid})
        self.assertEqual(response.status_code, 200, response.content)
        self.saturday.refresh_from_db()
        return EligibleEdition.objects.get(pk=eid)

    def raw_vote(self, song, sender, show=None):
        show = show or self.saturday
        user = User.objects.create(
            channel="whatsapp", user_ref=sender, station=show.station
        )
        key = song.artist.casefold() + "::" + song.title.casefold()
        MatchKeyMapping.objects.get_or_create(
            station=show.station, match_key=key,
            defaults={
                "cleaned_song": song, "sample_display_name": song.canonical_name,
            },
        )
        RawVote.objects.create(
            user=user, station=show.station, chart_show=show,
            raw_input=song.canonical_name,
            artist_raw=song.artist, song_raw=song.title,
            artist_normalized=song.artist.casefold(),
            song_normalized=song.title.casefold(),
            match_key=key, display_name=song.canonical_name,
            vote_date=self.start + timedelta(days=1),
            ai_status="approved", submitted_code=show.code,
        )

    def test_suggested_broadcast_date_is_future_and_skips_existing_editions(self):
        today = timezone.localdate()
        response = self.client.get("/api/workspace/eligibility", {
            "show_id": self.saturday.pk,
        })
        self.assertEqual(response.status_code, 200, response.content)
        data = response.json()
        self.assertTrue(data["can_create"])
        self.assertEqual(data["broadcast_weekday"], 5)
        from datetime import date
        suggested = date.fromisoformat(data["suggested_chart_date"])
        expected = today + timedelta(days=(5 - today.weekday()) % 7 or 7)
        self.assertEqual(suggested, expected)
        self.assertGreater(suggested, today)
        self.assertEqual(suggested.weekday(), 5)
        existing = self.post("eligibility/create", {
            "chart_show_id": self.saturday.pk,
            "chart_date": str(suggested),
        })
        self.assertEqual(existing.status_code, 200, existing.content)
        next_date = self.client.get("/api/workspace/eligibility", {
            "show_id": self.saturday.pk,
        }).json()["suggested_chart_date"]
        self.assertEqual(next_date, str(suggested + timedelta(days=7)))

    def test_presenter_gets_own_suggested_date_and_verified_catalogue_search(self):
        presenter = self.create_presenter()
        client = Client()
        client.force_login(presenter)
        overview = client.get("/api/workspace/eligibility")
        self.assertEqual(overview.status_code, 200, overview.content)
        data = overview.json()
        self.assertEqual(data["chart_show_id"], self.saturday.pk)
        self.assertTrue(data["can_create"])
        self.assertTrue(data["suggested_chart_date"])
        results = client.get("/api/workspace/songs", {
            "status": "verified", "q": "Known Artist - Known Song",
        })
        self.assertEqual(results.status_code, 200, results.content)
        self.assertEqual(
            [row["id"] for row in results.json()["items"]],
            [self.song.pk],
        )
        other_show = client.get("/api/workspace/eligibility", {
            "show_id": self.gospel.pk,
        })
        self.assertEqual(other_show.status_code, 400)

    def test_unconfigured_annual_show_cannot_create_edition(self):
        annual = ChartShow.objects.create(
            station="national_fm", name="Year-end Show",
            code="YRS", kind="year_end", chart_size=50,
            schedule_mode="campaign", is_enabled=False,
        )
        response = self.client.get("/api/workspace/eligibility", {
            "show_id": annual.pk,
        })
        self.assertEqual(response.status_code, 200, response.content)
        data = response.json()
        self.assertFalse(data["can_create"])
        self.assertIsNone(data["suggested_chart_date"])

    def test_presenter_login_is_locked_to_its_station_and_show(self):
        presenter = self.create_presenter()
        self.assertEqual(presenter.profile.station, "national_fm")
        self.assertEqual(
            PresenterAssignment.objects.get(user=presenter).chart_show_id,
            self.saturday.pk,
        )
        client = Client()
        self.assertTrue(client.login(
            username=presenter.username,
            password="Presenter-Long-Unique-Test!87",
        ))
        response = client.get("/api/workspace/shows")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["presenter_show_id"], self.saturday.pk)
        self.assertEqual(
            [show["id"] for show in response.json()["shows"]], [self.saturday.pk]
        )
        self.assertEqual(
            client.get("/api/workspace/overview").json()["chart_show_id"],
            self.saturday.pk,
        )
        self.assertEqual(
            client.get("/api/workspace/overview", {
                "show_id": self.gospel.pk
            }).status_code, 400,
        )
        self.assertEqual(
            client.get("/api/chart/today", {
                "show_id": self.gospel.pk
            }).status_code, 400,
        )
        self.assertEqual(
            client.get("/api/chart/today", {
                "show_id": self.power.pk
            }).status_code, 400,
        )
        self.assertEqual(
            client.post("/accounts/switch-station/", {
                "station": "power_fm"
            }).status_code, 403,
        )
        self.assertEqual(client.get("/api/workspace/presenters").status_code, 403)
        self.assertEqual(client.get("/api/workspace/administration").status_code, 403)
        self.assertEqual(client.get("/api/stats").status_code, 403)
        self.assertEqual(client.get("/api/workspace/health").status_code, 403)
        self.assertEqual(client.get("/api/workspace/audit").status_code, 403)

    def test_station_credentials_can_select_show_at_login_and_change_on_next_login(self):
        user = get_user_model().objects.create_user(
            username="shared-national-fm",
            password="Existing-Station-Password!89",
        )
        AccountProfile.objects.update_or_create(
            user=user, defaults={"station": "national_fm"},
        )
        station_client = Client()
        form = station_client.get("/accounts/login/")
        self.assertEqual(form.status_code, 200)
        self.assertContains(form, "Chart show")
        self.assertContains(form, self.saturday.name)
        self.assertContains(form, self.gospel.name)
        self.assertContains(form, "National FM")

        def login_to(show):
            return station_client.post("/accounts/login/", {
                "username": user.username,
                "password": "Existing-Station-Password!89",
                "chart_show": str(show.pk),
            })

        signed_in = login_to(self.saturday)
        self.assertEqual(signed_in.status_code, 302, signed_in.content)
        self.assertEqual(
            station_client.session["airvote_chart_show_id"], self.saturday.pk,
        )
        shows = station_client.get("/api/workspace/shows").json()
        self.assertEqual([item["id"] for item in shows["shows"]], [self.saturday.pk])
        self.assertFalse(shows["assignment_required"])
        self.assertEqual(
            station_client.get("/api/workspace/overview").json()["chart_show_id"],
            self.saturday.pk,
        )
        self.assertEqual(
            station_client.get("/api/workspace/overview", {
                "show_id": self.gospel.pk,
            }).status_code, 400,
        )
        self.assertEqual(
            station_client.get("/api/workspace/incoming", {
                "show_id": self.gospel.pk,
            }).status_code, 400,
        )
        self.assertEqual(
            station_client.get("/api/chart/today", {
                "show_id": self.gospel.pk,
            }).status_code, 400,
        )
        self.assertEqual(
            station_client.post("/accounts/switch-station/", {
                "station": "power_fm",
            }).status_code, 403,
        )

        self.assertEqual(
            station_client.post("/accounts/logout/").status_code, 302,
        )
        self.assertNotIn("airvote_chart_show_id", station_client.session)
        self.assertEqual(login_to(self.gospel).status_code, 302)
        self.assertEqual(
            [item["id"] for item in station_client.get("/api/workspace/shows").json()["shows"]],
            [self.gospel.pk],
        )
        self.assertEqual(
            station_client.get("/api/workspace/overview", {
                "show_id": self.saturday.pk,
            }).status_code, 400,
        )

    def test_login_requires_show_from_the_credentials_station(self):
        user = get_user_model().objects.create_user(
            username="shared-nfm-invalid", password="Station-Password!936",
        )
        AccountProfile.objects.update_or_create(
            user=user, defaults={"station": "national_fm"},
        )
        client = Client()
        for selected in ("", str(self.power.pk), "not-a-show", "999999999"):
            with self.subTest(show=selected):
                response = client.post("/accounts/login/", {
                    "username": user.username, "password": "Station-Password!936",
                    "chart_show": selected,
                })
                self.assertIn(response.status_code, (200, 400))
                self.assertNotIn("_auth_user_id", client.session)
                self.assertEqual(client.get("/api/workspace/shows").status_code, 401)
        self.assertEqual(
            client.post("/accounts/login/", {
                "username": self.admin.username,
                "password": "Administrator-Test-Password!8",
                "chart_show": "",
            }).status_code, 302,
        )
        self.assertGreater(
            len(client.get("/api/workspace/shows").json()["shows"]), 1,
        )

    def test_chart_show_choice_overrides_previous_station_assignment(self):
        presenter = self.create_presenter(show=self.saturday)
        client = Client()
        response = client.post("/accounts/login/", {
            "username": presenter.username,
            "password": "Presenter-Long-Unique-Test!87",
            "chart_show": str(self.gospel.pk),
        })
        self.assertEqual(response.status_code, 302, response.content)
        self.assertEqual(
            client.get("/api/workspace/overview").json()["chart_show_id"],
            self.gospel.pk,
        )
        self.assertEqual(
            [row["id"] for row in client.get("/api/workspace/shows").json()["shows"]],
            [self.gospel.pk],
        )
        self.assertEqual(
            client.get("/api/workspace/eligibility", {
                "show_id": self.saturday.pk,
            }).status_code, 400,
        )

    def test_unassigned_station_user_cannot_view_any_chart_show_data(self):
        station_user = get_user_model().objects.create_user(
            username="station-operator-unassigned",
            password="Unassigned-Test-Account!867",
        )
        AccountProfile.objects.update_or_create(
            user=station_user, defaults={"station": "national_fm"},
        )
        client = Client()
        client.force_login(station_user)
        response = client.get("/api/workspace/shows")
        self.assertEqual(response.status_code, 200, response.content)
        self.assertTrue(response.json()["assignment_required"])
        self.assertEqual(response.json()["shows"], [])

        for url in (
            "/api/workspace/overview",
            f"/api/workspace/overview?show_id={self.saturday.pk}",
            "/api/workspace/incoming",
            f"/api/workspace/incoming?show_id={self.gospel.pk}",
            "/api/workspace/songs?status=all",
            "/api/workspace/export",
            "/api/workspace/eligibility",
            "/api/workspace/health",
            "/api/workspace/audit",
            "/api/stats",
        ):
            with self.subTest(url=url):
                self.assertEqual(client.get(url).status_code, 403)
        for url in (
            "/api/chart/today",
            f"/api/chart/today?show_id={self.gospel.pk}",
            "/api/chart/archives",
            f"/api/chart/archives?show_id={self.saturday.pk}",
        ):
            with self.subTest(url=url):
                self.assertEqual(client.get(url).status_code, 400)
        self.assertEqual(client.get("/api/chart/999999").status_code, 404)

    def test_two_presenters_at_same_station_only_see_their_own_show(self):
        saturday_user = self.create_presenter()
        gospel_user = self.create_presenter(
            show=self.gospel, username="gospel-presenter",
        )
        for user, allowed, blocked in (
            (saturday_user, self.saturday, self.gospel),
            (gospel_user, self.gospel, self.saturday),
        ):
            with self.subTest(user=user.username):
                client = Client()
                client.force_login(user)
                shows = client.get("/api/workspace/shows")
                self.assertEqual(shows.status_code, 200)
                self.assertEqual(
                    [row["id"] for row in shows.json()["shows"]], [allowed.pk]
                )
                self.assertFalse(shows.json()["assignment_required"])
                self.assertEqual(
                    client.get("/api/workspace/overview").json()["chart_show_id"],
                    allowed.pk,
                )
                for url in (
                    f"/api/workspace/overview?show_id={blocked.pk}",
                    f"/api/workspace/incoming?show_id={blocked.pk}",
                    f"/api/chart/today?show_id={blocked.pk}",
                    f"/api/chart/archives?show_id={blocked.pk}",
                    f"/api/workspace/eligibility?show_id={blocked.pk}",
                ):
                    with self.subTest(url=url):
                        self.assertEqual(client.get(url).status_code, 400)
                self.assertEqual(
                    client.get("/api/workspace/songs", {
                        "status": "verified",
                    }).status_code, 200,
                )
                self.assertEqual(
                    client.get("/api/workspace/songs", {
                        "status": "pending",
                    }).status_code, 403,
                )

    def test_reassignment_replaces_old_chart_show_access(self):
        presenter = self.create_presenter()
        client = Client()
        client.force_login(presenter)
        self.assertEqual(
            client.get("/api/workspace/shows").json()["presenter_show_id"],
            self.saturday.pk,
        )
        changed = self.post("presenters/assign", {
            "user_id": presenter.pk, "chart_show_id": self.gospel.pk,
        })
        self.assertEqual(changed.status_code, 200, changed.content)
        result = client.get("/api/workspace/shows").json()
        self.assertEqual(result["presenter_show_id"], self.gospel.pk)
        self.assertEqual([row["id"] for row in result["shows"]], [self.gospel.pk])
        self.assertEqual(
            client.get("/api/workspace/overview", {
                "show_id": self.saturday.pk,
            }).status_code, 400,
        )
        self.assertEqual(
            client.get("/api/workspace/overview").json()["chart_show_id"],
            self.gospel.pk,
        )

    def test_admin_can_switch_stations_without_presenter_assignment(self):
        self.assertFalse(
            PresenterAssignment.objects.filter(user=self.admin).exists()
        )
        self.assertGreaterEqual(
            len(self.client.get("/api/workspace/shows").json()["shows"]), 3
        )
        self.assertEqual(
            self.client.post("/accounts/switch-station/", {
                "station": "power_fm"
            }).status_code, 302,
        )
        self.assertEqual(
            self.client.get("/api/workspace/shows").json()["station"], "power_fm"
        )

    def test_presenter_creates_edits_and_publishes_without_admin(self):
        presenter = self.create_presenter()
        client = Client()
        client.force_login(presenter)
        eid = self.create_edition(client)
        self.assertEqual(self.add_candidate(eid, client=client).status_code, 200)
        self.assertEqual(self.post(
            "eligibility/candidate", {
                "edition_id": eid, "song_id": self.outsider.pk, "action": "add",
            }, client,
        ).status_code, 200)
        self.assertEqual(self.post(
            "eligibility/candidate", {
                "edition_id": eid, "song_id": self.outsider.pk, "action": "remove",
            }, client,
        ).status_code, 200)
        publish = self.post("eligibility/submit", {"edition_id": eid}, client)
        self.assertEqual(publish.status_code, 200, publish.content)
        self.assertEqual(publish.json()["status"], "locked")
        edition = EligibleEdition.objects.get(pk=eid)
        self.assertEqual(edition.status, "locked")
        self.assertEqual(edition.approved_by, presenter)  # Legacy publisher column.
        self.assertIsNotNone(edition.approved_at)
        self.saturday.refresh_from_db()
        self.assertTrue(self.saturday.eligibility_enforced)
        overview = client.get("/api/workspace/eligibility", {
            "show_id": self.saturday.pk, "edition_id": eid,
        })
        self.assertEqual(overview.status_code, 200, overview.content)
        self.assertEqual(overview.json()["selected"]["published_by"], presenter.username)
        self.assertEqual(self.add_candidate(
            eid, song_id=self.outsider.pk, client=client,
        ).status_code, 400)
        self.assertEqual(self.post(
            "eligibility/submit", {"edition_id": eid}, client,
        ).status_code, 400)
        self.assertEqual(self.post(
            "eligibility/review", {"edition_id": eid, "action": "approve"}, client,
        ).status_code, 403)
        self.assertEqual(self.post(
            "eligibility/review", {"edition_id": eid, "action": "approve"},
        ).status_code, 410)
        self.assertTrue(ReviewAudit.objects.filter(
            station="national_fm", actor=presenter, action="edition_published",
        ).exists())

    def test_unapproved_songs_receive_interest_but_no_official_rank(self):
        edition = self.published_edition()
        self.raw_vote(self.song, "listener-1")
        for i in range(6):
            self.raw_vote(self.outsider, f"supporter-{i}")
        counts = counts_for_show(self.saturday, edition.voting_start, edition.voting_end)
        self.assertEqual(counts, {self.song.pk: 1})
        ranked = ranked_songs(self.saturday, edition.voting_start, edition.voting_end)
        self.assertEqual([(song.pk, count) for song, count in ranked],
                         [(self.song.pk, 1)])
        response = self.client.get(
            "/api/workspace/eligibility",
            {"show_id": self.saturday.pk, "edition_id": edition.pk},
        )
        self.assertEqual(response.status_code, 200, response.content)
        interest = response.json()["nomination_interest"]
        self.assertEqual(interest[0]["display_name"], self.outsider.canonical_name)
        self.assertEqual(interest[0]["n"], 6)
        self.assertEqual(RawVote.objects.count(), 7)
        # Another show's old ranking remains independent and unmodified.
        self.raw_vote(self.song, "other-listener", self.gospel)
        gospel_counts = counts_for_show(
            self.gospel, edition.voting_start, edition.voting_end,
        )
        self.assertEqual(gospel_counts, {self.song.pk: 1})

    def test_shared_recording_respects_each_published_shortlist_and_chart(self):
        from apps.accounts.staff_reporting import counted_votes

        self.song.station = "power_fm"
        self.song.save(update_fields=["station"])
        self.outsider.station = "power_fm"
        self.outsider.save(update_fields=["station"])
        edition = self.published_edition()
        self.raw_vote(self.song, "local-listener")
        self.raw_vote(self.outsider, "nomination")
        self.raw_vote(self.song, "power-listener", self.power)
        dates = edition.voting_start, edition.voting_end
        self.assertEqual(counts_for_show(self.saturday, *dates), {self.song.pk: 1})
        self.assertEqual(counts_for_show(self.power, *dates), {self.song.pk: 1})
        self.assertEqual(counted_votes(RawVote.objects.filter(chart_show=self.saturday)).count(), 1)
        self.assertEqual(self.post(f"songs/{self.song.pk}/review", {"action": "rejected"}).status_code, 400)

    def test_cross_show_and_cross_station_list_modification_denied(self):
        presenter = self.create_presenter()
        client = Client()
        client.force_login(presenter)
        eid = self.create_edition()
        self.assertEqual(
            self.post("eligibility/candidate", {
                "edition_id": eid, "song_id": self.song.pk, "action": "add",
            }, client).status_code, 200,
        )
        self.assertEqual(
            self.post("eligibility/create", {
                "chart_show_id": self.gospel.pk,
                "chart_date": str(self.next_saturday + timedelta(days=1)),
            }, client).status_code, 400,
        )
        self.assertEqual(
            self.post("eligibility/create", {
                "chart_show_id": self.power.pk,
                "chart_date": str(self.next_saturday),
            }, client).status_code, 400,
        )
        power_song = CleanedSong.objects.create(
            station="power_fm", artist="Another", title="Track",
            canonical_name="Another - Track", status="verified",
        )
        self.assertEqual(
            self.add_candidate(eid, power_song.pk, client).status_code, 200,
        )

    def test_presenter_proposal_preserves_multiple_featured_artists(self):
        presenter = self.create_presenter()
        presenter_client = Client()
        presenter_client.force_login(presenter)
        eid = self.create_edition(presenter_client)
        response = self.post("eligibility/suggest", {
            "edition_id": eid,
            "artist": "Jnr Spragga",
            "featured_artists": "Delroy Shewe, Gemma Griffiths",
            "title": "Pandotadza Ndepapi",
            "notes": "New collaboration",
        }, presenter_client)
        self.assertEqual(response.status_code, 200, response.content)
        proposal = CandidateSongSuggestion.objects.get(
            pk=response.json()["suggestion_id"]
        )
        self.assertEqual(
            proposal.artist, "Jnr Spragga feat. Delroy Shewe, Gemma Griffiths"
        )
        self.assertEqual(proposal.title, "Pandotadza Ndepapi")
        self.assertFalse(
            CleanedSong.objects.filter(
                canonical_name=proposal.artist + " - " + proposal.title
            ).exists()
        )
        selected = presenter_client.get("/api/workspace/eligibility", {
            "show_id": self.saturday.pk, "edition_id": eid,
        }).json()["selected"]
        self.assertEqual(selected["suggestions"][0]["primary_artist"], "Jnr Spragga")
        self.assertEqual(
            selected["suggestions"][0]["featured_artists"],
            "Delroy Shewe, Gemma Griffiths",
        )

        # Old clients may still submit complete credits in the artist field.
        legacy = self.post("eligibility/suggest", {
            "edition_id": eid,
            "artist": "Freeman HKD feat. Delroy Shewe",
            "title": "Another Collab",
        }, presenter_client)
        self.assertEqual(legacy.status_code, 200, legacy.content)
        self.assertEqual(
            CandidateSongSuggestion.objects.get(
                pk=legacy.json()["suggestion_id"]
            ).artist,
            "Freeman HKD feat. Delroy Shewe",
        )

    def test_presenter_proposal_prevents_duplicate_verified_collaborations(self):
        presenter = self.create_presenter()
        presenter_client = Client()
        presenter_client.force_login(presenter)
        eid = self.create_edition(presenter_client)
        CleanedSong.objects.create(
            station="national_fm",
            artist="Jnr Spragga feat. Delroy Shewe",
            title="Pandotadza Ndepapi",
            canonical_name="Jnr Spragga feat. Delroy Shewe - Pandotadza Ndepapi",
            status="verified",
        )
        response = self.post("eligibility/suggest", {
            "edition_id": eid, "artist": "Jnr Spragga",
            "featured_artists": "Delroy Shewe",
            "title": "Pandotadza Ndepapi",
        }, presenter_client)
        self.assertEqual(response.status_code, 400)
        self.assertIn("already verified", response.json()["error"])
        self.assertEqual(CandidateSongSuggestion.objects.count(), 0)

    def test_presenter_proposal_rejects_invalid_featured_credits(self):
        presenter = self.create_presenter()
        presenter_client = Client()
        presenter_client.force_login(presenter)
        eid = self.create_edition(presenter_client)
        response = self.post("eligibility/suggest", {
            "edition_id": eid, "artist": "Jnr Spragga",
            "featured_artists": ["Delroy Shewe"],
            "title": "Daka",
        }, presenter_client)
        self.assertEqual(response.status_code, 400)
        self.assertEqual(CandidateSongSuggestion.objects.count(), 0)

    def test_pending_suggestion_does_not_delay_verified_list_publication(self):
        presenter = self.create_presenter()
        client = Client()
        client.force_login(presenter)
        eid = self.create_edition(client)
        self.assertEqual(self.add_candidate(eid, client=client).status_code, 200)
        response = self.post("eligibility/suggest", {
            "edition_id": eid, "artist": "Fresh Artist",
            "title": "Upcoming Song", "notes": "Independent release",
        }, client)
        self.assertEqual(response.status_code, 200)
        suggestion_id = response.json()["suggestion_id"]
        self.assertEqual(self.post(
            "eligibility/submit", {"edition_id": eid}, client,
        ).status_code, 200)
        new_song = CleanedSong.objects.create(
            station="national_fm", artist="Fresh Artist",
            title="Upcoming Song", canonical_name="Fresh Artist - Upcoming Song",
            status="verified",
        )
        response = self.post("eligibility/suggestion/review", {
            "suggestion_id": suggestion_id, "action": "accept",
            "song_id": new_song.pk,
        })
        self.assertEqual(response.status_code, 200, response.content)
        self.assertEqual(
            list(EditionCandidate.objects.filter(edition_id=eid)
                 .values_list("song_id", flat=True)),
            [self.song.pk],
        )

    def test_publishing_requires_verified_candidates(self):
        eid = self.create_edition()
        self.assertEqual(
            self.post("eligibility/submit", {"edition_id": eid}).status_code, 400,
        )
        self.assertEqual(self.add_candidate(eid).status_code, 200)
        self.song.status = "pending"
        self.song.save(update_fields=["status"])
        self.assertEqual(
            self.post("eligibility/submit", {"edition_id": eid}).status_code, 400,
        )
        self.assertEqual(EligibleEdition.objects.get(pk=eid).status, "draft")

    def test_existing_staff_account_can_be_assigned_without_changing_password(self):
        existing = get_user_model().objects.create_user(
            username="existing-national", password="Old-Password-Testing!"
        )
        AccountProfile.objects.update_or_create(
            user=existing, defaults={"station": "national_fm"}
        )
        self.assertEqual(self.post(
            "presenters/assign", {
                "user_id": existing.pk, "chart_show_id": self.saturday.pk,
            }
        ).status_code, 200)
        self.assertTrue(existing.check_password("Old-Password-Testing!"))
        self.assertEqual(
            PresenterAssignment.objects.get(user=existing).chart_show_id,
            self.saturday.pk,
        )
        client = Client()
        client.force_login(existing)
        self.assertEqual(
            client.get("/api/workspace/overview").json()["chart_show_id"],
            self.saturday.pk,
        )

    def test_cannot_publish_edition_after_receiving_votes(self):
        eid = self.create_edition()
        self.assertEqual(self.add_candidate(eid).status_code, 200)
        self.raw_vote(self.song, "already-voted")
        self.assertEqual(
            self.post("eligibility/submit", {"edition_id": eid}).status_code, 400,
        )
        self.assertEqual(EligibleEdition.objects.get(pk=eid).status, "draft")
        self.saturday.refresh_from_db()
        self.assertFalse(self.saturday.eligibility_enforced)

    def test_publish_for_new_votes_preserves_receipts_and_other_editions(self):
        from apps.accounts.staff_reporting import counted_votes
        from apps.voting.adaptive_learning import allowed_in_edition
        from apps.voting.models import InboundEvent

        eid = self.create_edition()
        self.add_candidate(eid)
        self.raw_vote(self.outsider, "before")
        receipt = InboundEvent.objects.create(
            station=self.saturday.station, chart_show=self.saturday, message_id="delayed",
            provider="sms", received_at=timezone.now(),
        )
        result = self.post("eligibility/submit", {"edition_id": eid, "new_votes_only": True})
        self.assertEqual(result.status_code, 200, result.content)
        self.raw_vote(self.outsider, "delayed")
        RawVote.objects.filter(user__user_ref="delayed").update(receipt=receipt)
        self.raw_vote(self.outsider, "after")
        self.raw_vote(self.song, "listed")
        self.raw_vote(self.outsider, "next-edition")
        RawVote.objects.filter(user__user_ref="next-edition").update(vote_date=self.next_saturday + timedelta(days=1))
        self.assertEqual(counts_for_show(self.saturday, self.start, self.next_saturday),
                         {self.outsider.pk: 2, self.song.pk: 1})
        self.assertEqual(set(counted_votes(RawVote.objects.all()).values_list("user__user_ref", flat=True)),
                         {"before", "delayed", "listed", "next-edition"})
        for vote in RawVote.objects.exclude(user__user_ref="listed"):
            self.assertEqual(allowed_in_edition(vote, self.outsider), vote.user.user_ref != "after")

    def test_import_verified_candidates_excel_is_idempotent(self):
        from io import BytesIO
        from django.core.files.uploadedfile import SimpleUploadedFile
        from openpyxl import Workbook

        eid = self.create_edition()
        self.add_candidate(eid)
        book = Workbook()
        for row in [("Artist", "Song title"), (self.song.artist, self.song.title),
                    (self.outsider.artist, self.outsider.title), (self.outsider.artist, self.outsider.title),
                    ("Missing", "Recording")]:
            book.active.append(row)
        data = BytesIO()
        book.save(data)
        for expected in (1, 0):
            response = self.client.post("/api/workspace/eligibility/import", {
                "edition_id": eid, "workbook": SimpleUploadedFile("songs.xlsx", data.getvalue()),
            })
            self.assertEqual(response.status_code, 200, response.content)
            self.assertEqual(response.json()["added"], expected)
            self.assertEqual(response.json()["duplicates"], 3 - expected)
            self.assertIn("Row 5", response.json()["issues"][0])
            self.assertEqual(EditionCandidate.objects.filter(edition_id=eid).count(), 2)
