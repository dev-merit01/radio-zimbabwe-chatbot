from django.test import TestCase, override_settings


@override_settings(SECURE_SSL_REDIRECT=False)
class TestDesktopHandshake(TestCase):
    def test_handshake_needs_no_login_or_database_queries(self):
        with self.assertNumQueries(0):
            response = self.client.get("/api/desktop/status")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            response.json(),
            {
                "application": "radio-zimbabwe-voting-studio",
                "desktop_api": 1,
            },
        )
        self.assertIn("no-store", response["Cache-Control"])

    def test_handshake_is_read_only(self):
        self.assertEqual(self.client.post("/api/desktop/status").status_code, 405)

    def test_release_hint_requires_login_and_uses_the_published_manifest(self):
        from unittest.mock import patch
        from django.contrib.auth import get_user_model
        from django.core.cache import cache

        cache.delete("airvote:windows:release:v1")
        self.addCleanup(cache.delete, "airvote:windows:release:v1")
        with patch("apps.dashboard.desktop.requests.get") as fetch:
            self.assertEqual(self.client.get("/api/desktop/release").status_code, 401)
            fetch.assert_not_called()
            self.client.force_login(get_user_model().objects.create_superuser("release-test"))
            fetch.return_value.json.return_value = {
                "version": "2.4.10", "platforms": {"windows-x86_64": {"signature": "test"}}
            }
            for _ in range(2):
                self.assertEqual(self.client.get("/api/desktop/release").json(), {"version": "2.4.10"})
            fetch.assert_called_once()
