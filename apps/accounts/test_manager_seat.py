from django.contrib.auth import get_user_model
from django.test import TestCase, override_settings

from apps.accounts.models import StaffAccess
from apps.accounts.test_catalogue_import import sheet
from apps.voting.models import ChartShow, CleanedSong


@override_settings(SECURE_SSL_REDIRECT=False)
class ManagerSeatTests(TestCase):
    def setUp(self):
        self.owner = get_user_model().objects.create_superuser("owner")
        self.manager = get_user_model().objects.create_user("incumbent")
        self.seat = StaffAccess.objects.create(user=self.manager, role="manager")
        self.seat.stations.add("central_radio")
        self.client.force_login(self.manager)
        self.station = {"HTTP_X_AIRVOTE_STATION": "central_radio"}

    def test_full_navigation_and_server_boundaries(self):
        response = self.client.get("/accounts/staff/")
        self.assertEqual([s[0] for s in response.context["workspace_nav"]],
                         ["overview", "shows", "eligibility", "incoming", "review", "catalogue", "archives"])
        for section in ("shows", "incoming"):
            page = self.client.get("/", {"section": section})
            self.assertContains(page, "data-manager-studio")
            self.assertContains(page, "Themes")
            self.assertNotContains(page, "ADMINISTRATION")
            self.assertNotContains(page, 'id="station-select"')
        for path in ("workspace/multiplier", "workspace/intelligence", "workspace/administration"):
            self.assertEqual(self.client.get("/api/" + path, **self.station).status_code, 403)
        for path in ("workspace/publish", "workspace/shows/archive", "admin/create-staff"):
            self.assertEqual(self.client.post("/api/" + path, {}, **self.station).status_code, 403)
        self.assertEqual(self.client.get("/api/workspace/incoming", HTTP_X_AIRVOTE_STATION="national_fm").status_code, 403)
        path = "/api/workspace/shows/save"
        data = {"name": "Test Countdown", "code": "TC20", "kind": "weekly", "schedule_mode": "manual"}
        response = self.client.post(path, data, content_type="application/json", **self.station)
        self.assertEqual(response.status_code, 200, response.content)
        self.assertEqual(ChartShow.objects.get(code="TC20").station, "central_radio")

    def test_disabled_manager_reserves_seat_on_both_creation_paths(self):
        self.manager.is_active = False
        self.manager.save()
        self.client.force_login(self.owner)
        data = {"username": "second", "password": "Test-Manager-890", "stations": ["central_radio"], "active": "on"}
        self.assertContains(self.client.post("/accounts/staff/accounts/?role=manager", data), "already has a manager")
        delegate = get_user_model().objects.create_user("delegate")
        grant = StaffAccess.objects.create(role="station_admin", user=delegate)
        grant.stations.add("central_radio", "national_fm")
        self.client.force_login(delegate)
        payload = {"role": "manager", "username": "second", "password": data["password"]}
        path = "/api/admin/create-staff"
        self.assertEqual(self.client.post(path, payload, content_type="application/json", **self.station).status_code, 400)
        self.assertFalse(get_user_model().objects.filter(username="second").exists())
        self.assertEqual(self.client.post(path, payload, content_type="application/json",
                                         HTTP_X_AIRVOTE_STATION="national_fm").status_code, 201)

    def test_excel_deduplication_and_preview_are_local(self):
        entry = dict(artist="Band", title="Same Song", canonical_name="Band - Same Song", status="verified")
        CleanedSong.objects.create(station="national_fm", **entry)
        path = "/accounts/staff/?tab=catalogue"
        self.assertNotContains(self.client.get(path), "Same Song")
        preview = self.client.post(path, {"action": "preview_songs", "workbook": sheet([
            ("Artist", "Title"), ("Band", "Same Song")])})
        self.assertEqual(preview.context["import_preview"]["counts"], {"new": 1})
        self.assertEqual(self.client.post(path, {"action": "import_songs",
                         "preview_token": preview.context["preview_token"]}).status_code, 302)
        self.assertEqual(set(CleanedSong.objects.filter(**entry).values_list("station", flat=True)),
                         {"central_radio", "national_fm"})
