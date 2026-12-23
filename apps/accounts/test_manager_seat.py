from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from unittest import skipUnless
from django.db import close_old_connections, connection
from django.contrib.auth import get_user_model
from django.test import Client, TestCase, TransactionTestCase, override_settings

from apps.accounts.models import BroadcastStation, StaffAccess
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

    def test_manager_closes_only_own_station_programme(self):
        own = ChartShow.objects.create(station="central_radio", name="Own chart", code="OWC", is_enabled=True, schedule_mode="manual", manual_open=True)
        other = ChartShow.objects.create(station="national_fm", name="Other chart", code="OTC", is_enabled=True, schedule_mode="manual", manual_open=True)
        path = "/api/workspace/shows/close"
        self.assertEqual(self.client.post(path, {"id": other.pk}, content_type="application/json", **self.station).status_code, 404)
        response = self.client.post(path, {"id": own.pk}, content_type="application/json", **self.station)
        self.assertEqual(response.status_code, 200, response.content)
        own.refresh_from_db()
        other.refresh_from_db()
        self.assertFalse(own.manual_open)
        self.assertTrue(other.manual_open)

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


@skipUnless(connection.vendor == "postgresql", "Exercises PostgreSQL row locks")
@override_settings(SECURE_SSL_REDIRECT=False)
class ConcurrentManagerCreationTests(TransactionTestCase):
    def test_simultaneous_account_creations_leave_one_login_and_one_assignment(self):
        station = BroadcastStation.objects.create(slug="manager_concurrency", name="Concurrency station")
        station.is_active = True
        station.save()
        owner = get_user_model().objects.create_superuser("test_seat_owner")
        barrier = Barrier(2)

        def create(username):
            try:
                client = Client()
                client.force_login(owner)
                barrier.wait(timeout=10)
                response = client.post("/accounts/staff/accounts/?role=manager", {
                    "username": username, "password": "Test-Manager-890", "active": "on",
                    "stations": [station.pk],
                })
                return response.status_code
            finally:
                close_old_connections()

        with ThreadPoolExecutor(max_workers=2) as pool:
            codes = list(pool.map(create, ["candidate_one", "candidate_two"]))
        self.assertCountEqual(codes, [200, 302])
        self.assertEqual(StaffAccess.objects.filter(role="manager", stations=station).count(), 1)
        self.assertEqual(get_user_model().objects.filter(username__startswith="candidate_").count(), 1)
