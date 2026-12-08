from django.contrib.auth import get_user_model
from django.test import TestCase, override_settings
from django.utils import timezone

from apps.accounts.models import StaffAccess
from apps.voting.models import ChartShow, CleanedSong, MatchKeyMapping, RawVote, User


@override_settings(SECURE_SSL_REDIRECT=False)
class StationAdminTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        cls.station = "national_fm"
        cls.other = "radio_zimbabwe"
        cls.user = get_user_model().objects.create_user("station_editor")
        cls.grant = StaffAccess.objects.create(user=cls.user, role="station_admin")
        cls.grant.stations.set([cls.station, cls.other])
        cls.show = ChartShow.objects.get(station=cls.station, code="N20")
        cls.foreign_show = ChartShow.objects.get(station=cls.other, code="G20")
        cls.local = CleanedSong.objects.create(station=cls.station, title="Local song", artist="A",
                                              canonical_name="A - Local song", status="verified")
        cls.foreign = CleanedSong.objects.create(station=cls.other, title="Other song", artist="B",
                                                canonical_name="B - Other song", status="verified")

    def setUp(self):
        self.client.force_login(self.user)
        self.header = {"HTTP_X_AIRVOTE_STATION": self.station}

    def post(self, url, data):
        return self.client.post(url, data, content_type="application/json", **self.header)

    def test_super_admin_provisions_role_and_assignments(self):
        owner = get_user_model().objects.create_superuser("owner")
        self.client.force_login(owner)
        response = self.client.post("/accounts/staff/accounts/?role=station_admin", {
            "username": "new_admin", "password": "Strong-password-546", "stations": [self.station, self.other],
            "active": "on",
        })
        self.assertEqual(response.status_code, 302)
        grant = StaffAccess.objects.get(user__username="new_admin")
        self.assertEqual(set(grant.stations.values_list("pk", flat=True)), {self.station, self.other})
        self.assertFalse(grant.user.is_superuser or grant.user.is_staff)
        self.client.logout()
        response = self.client.post("/accounts/login/", {"username": "new_admin", "password": "Strong-password-546"})
        self.assertRedirects(response, "/")

    def test_shell_selection_revocation_and_zero_stations(self):
        shell = self.client.get("/")
        self.assertTemplateUsed(shell, "dashboard/workspace.html")
        for page in ("overview", "shows", "eligibility", "incoming", "review", "catalogue", "archives", "administration"):
            self.assertContains(shell, f'data-page="{page}"')
        self.assertContains(shell, 'id="station-select"')
        self.assertEqual(self.client.post("/accounts/switch-station/", {"station": self.station}).status_code, 302)
        self.assertContains(self.client.get("/"), f'data-active-station="{self.station}"')
        self.assertEqual(self.client.get("/api/workspace/shows").status_code, 403)
        self.grant.stations.remove(self.station)
        self.assertEqual(self.client.get("/api/workspace/shows", **self.header).status_code, 403)
        self.assertNotContains(self.client.get("/"), 'id="station-select"')
        self.grant.stations.clear()
        self.assertContains(self.client.get("/"), "Contact Super Admin")
        self.assertEqual(self.client.get("/api/workspace/songs", **self.header).json()["code"], "NO_STATIONS")

    def test_sections_are_local_and_restricted_routes_deny_read_and_write(self):
        for path in ("workspace/shows", "workspace/overview", "workspace/eligibility", "workspace/incoming",
                     "workspace/songs", "workspace/source-analytics", "chart/today", "chart/archives",
                     "workspace/administration", "workspace/spam", "workspace/unassigned"):
            response = self.client.get("/api/" + path, {"show_id": self.show.pk}, **self.header)
            self.assertEqual(response.status_code, 200, path)
        response = self.client.get("/api/workspace/songs", {"status": "all"}, **self.header)
        self.assertEqual([item["id"] for item in response.json()["items"]], [self.local.pk])
        self.assertEqual(self.client.get("/api/workspace/overview", {"show_id": self.foreign_show.pk},
                                         **self.header).status_code, 403)
        for path in ("multiplier", "shows/multiplier", "intelligence", "intelligence/save", "intelligence/voting-policy", "publish",
                     "shows/archive", "shows/save", "presenters/assign", "stations/update"):
            self.assertEqual(self.client.get("/api/workspace/" + path, **self.header).status_code, 403)
            self.assertEqual(self.post("/api/workspace/" + path, {}).status_code, 403)
        self.assertEqual(self.post(f"/api/workspace/songs/{self.local.pk}/review",
                                   {"action": "merge", "target_id": self.foreign.pk}).status_code, 403)

    def test_add_and_import_verified_songs_within_assigned_station(self):
        from .test_catalogue_import import sheet

        overview = self.client.get("/api/workspace/overview", {"show_id": self.show.pk}, **self.header)
        self.assertTrue(overview.json()["can_add"])
        self.assertNotIn("vote_multiplier", overview.json())
        add = "/api/workspace/songs/add"
        entry = {"artist": "Test Band", "title": "Morning"}
        self.assertEqual(self.post(add, entry).status_code, 201)
        self.assertEqual(self.post(add, entry).status_code, 409)
        url = f"/accounts/staff/catalogue/?station={self.station}&tool=import"
        self.assertContains(self.client.get(url), "Import Excel")
        self.assertIn(".xlsx", self.client.get(url + "&template=songs")["Content-Disposition"])
        result = self.client.post(url, {"action": "preview_songs", "workbook": sheet([
            ("Artist", "Song title"), ("Test Band", "Morning"), ("Test Band", "Evening"),
        ])})
        self.assertEqual(result.context["import_preview"]["counts"]["existing"], 1)
        confirm = {"action": "import_songs", "preview_token": result.context["preview_token"]}
        self.assertContains(self.client.post(url.replace(self.station, self.other), confirm), "expired or changed")
        for _ in range(2):
            self.assertEqual(self.client.post(url, confirm).status_code, 302)
        songs = CleanedSong.objects.filter(artist="Test Band")
        self.assertEqual(songs.count(), 2)
        self.assertEqual(songs.filter(station=self.station, status="verified").count(), 2)
        self.grant.stations.remove(self.station)
        self.assertEqual(self.post(add, entry).status_code, 403)
        self.assertEqual(self.client.post(url, confirm).status_code, 403)
        self.assertEqual(self.client.get(url + "&template=songs").status_code, 403)

    def test_staff_lifecycle_and_shared_lock(self):
        create = "/api/admin/create-staff"
        payload = {"role": "manager", "username": "manager", "password": "Strong-password-4242"}
        for changes in ({"role": "station_admin"}, {"stations": [self.other]}, {"is_superuser": True}):
            self.assertEqual(self.post(create, {**payload, **changes}).status_code, 403)
        self.assertEqual(self.post(create, {**payload, "role": "presenter",
                                             "programme": self.foreign_show.pk}).status_code, 403)
        response = self.post(create, {**payload, "role": "presenter", "programme": self.show.pk})
        self.assertEqual(response.status_code, 201, response.content)
        staff_id = response.json()["id"]
        grant = StaffAccess.objects.get(user_id=staff_id)
        self.assertEqual(list(grant.stations.values_list("pk", flat=True)), [self.station])
        self.assertEqual(grant.user.presenter_assignment.chart_show_id, self.show.pk)
        url = f"/api/staff/{staff_id}"
        changes = {"password": "Changed-password-355", "username": "presenter"}
        self.assertEqual(self.client.put(url, changes, content_type="application/json", **self.header).status_code, 200)
        grant.user.refresh_from_db()
        self.assertTrue(grant.user.check_password(changes["password"]))
        grant.stations.add(self.other)
        self.assertContains(self.client.get("/accounts/staff/accounts/", {"station": self.station}),
                            "Managed by Super Admin")
        self.assertEqual(self.client.get("/accounts/staff/accounts/", {"station": self.station,
                                                                        "edit": staff_id}).status_code, 403)
        for suffix, body in (("", changes), ("/deactivate", {})):
            self.assertEqual(self.client.put(url + suffix, body, content_type="application/json",
                                             **self.header).status_code, 403)
        grant.stations.remove(self.other)
        self.assertEqual(self.client.put(url + "/deactivate", {}, content_type="application/json",
                                         **self.header).status_code, 200)
        grant.user.refresh_from_db()
        self.assertFalse(grant.user.is_active)

    def test_review_corrects_one_vote_with_shared_spelling(self):
        self.show.eligibility_enforced = False
        self.show.save(update_fields=["eligibility_enforced"])
        votes = [
            RawVote.objects.create(station=self.station, chart_show=self.show, match_key="a::typo",
                                   user=User.objects.create(station=self.station, channel="manual", user_ref=ref),
                                   vote_date=timezone.localdate(), ai_status="review")
            for ref in ("one", "two")
        ]
        vote, sibling = votes
        url = f"/api/votes/{vote.pk}/merge"
        self.assertEqual(self.post(url, {"target_song_id": self.foreign.pk}).status_code, 403)
        self.assertEqual(self.client.post(url, {"target_song_id": self.foreign.pk}, content_type="application/json",
                                          HTTP_X_AIRVOTE_STATION=self.other).status_code, 403)
        for _ in range(2):
            self.assertEqual(self.post(url, {"target_song_id": self.local.pk}).json()["status"], "approved")
        vote.refresh_from_db()
        sibling.refresh_from_db()
        self.assertEqual(sibling.ai_status, "review")
        self.assertNotEqual(sibling.match_key, vote.match_key)
        self.assertEqual(MatchKeyMapping.objects.get(station=self.station, match_key=vote.match_key).cleaned_song_id,
                         self.local.pk)
        self.assertEqual(self.post(f"/api/votes/{vote.pk}/review", {"action": "reject"}).json()["status"], "rejected")

    def test_legacy_presenters_require_agreeing_profile_and_show(self):
        from apps.accounts.models import AccountProfile, PresenterAssignment
        person = get_user_model().objects.create_user("early_presenter")
        profile, _ = AccountProfile.objects.update_or_create(user=person, defaults={"station": self.other})
        PresenterAssignment.objects.create(user=person, chart_show=self.show)
        url = f"/api/staff/{person.pk}/deactivate"
        self.assertEqual(self.client.put(url, {}, content_type="application/json", **self.header).status_code, 403)
        profile.station = self.station
        profile.save(update_fields=["station"])
        self.assertEqual(self.client.put(url, {}, content_type="application/json", **self.header).status_code, 200)
        self.assertFalse(StaffAccess.objects.filter(user=person).exists())

    def test_existing_slug_access_survives_a_joined_read_and_save(self):
        song = CleanedSong.objects.select_related("station").get(pk=self.local.pk)
        self.assertEqual(song.station, song.station_id)
        song.save()
