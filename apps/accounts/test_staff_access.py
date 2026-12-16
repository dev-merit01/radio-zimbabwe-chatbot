from importlib import import_module
from io import BytesIO
from types import SimpleNamespace
from openpyxl import load_workbook
from django.apps import apps
from django.contrib.auth import get_user_model
from django.db import connection, IntegrityError, transaction
from django.test import TestCase, override_settings
from django.urls import reverse

from apps.accounts.models import AccountProfile, BroadcastStation, StaffAccess, PresenterAssignment
from apps.voting.models import ChartShow, CleanedSong, MatchKeyMapping, ReviewAudit


@override_settings(SECURE_SSL_REDIRECT=False)
class StaffAccessTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        cls.admin = get_user_model().objects.create_superuser("owner")
        cls.home = reverse("accounts:staff_home")
        cls.accounts = reverse("accounts:staff_accounts")
        cls.station = BroadcastStation.objects.get(pk="radio_zimbabwe")
        cls.show = ChartShow.objects.get(station=cls.station.pk, code="G20")
        cls.other = ChartShow.objects.get(station="national_fm", code="N20")

    def test_connection_address_is_only_rendered_for_superusers(self):
        url = reverse("accounts:profile")
        self.assertEqual(self.client.get(url).status_code, 302)
        staff = get_user_model().objects.create_user("station-admin", is_staff=True)
        StaffAccess.objects.create(user=staff, role="admin")
        self.client.force_login(staff)
        self.assertNotContains(self.client.get(url), "http://testserver/", status_code=403)
        member = get_user_model().objects.create_user("station-member")
        AccountProfile.objects.create(user=member, station="national_fm")
        self.client.force_login(member)
        self.assertNotContains(self.client.get(url), "Workspace server")
        self.client.force_login(self.admin)
        self.assertContains(self.client.get(url), "<code>http://testserver/</code>", html=True)

    def create(self, role, privileges=(), **values):
        self.client.force_login(self.admin)
        data = dict(
            username="new_" + role,
            password="Example-local-Testing394!",
            stations=[self.station.pk],
            privileges=privileges,
            active="on",
        )
        data.update(values)
        response = self.client.post(self.accounts + "?role=" + role, data)
        self.assertRedirects(response, self.accounts, fetch_redirect_response=False)
        user = get_user_model().objects.get(username=data["username"])
        self.assertFalse(user.is_staff or user.is_superuser)
        self.client.logout()
        self.client.post(
            reverse("accounts:login"),
            {"username": user.username, "password": data["password"]},
        )
        self.assertEqual(str(user.pk), self.client.session.get("_auth_user_id"))
        return user

    def test_manager_and_admin_sign_in_with_saved_password_and_phone_capitalization(self):
        for role in ("manager", "admin"):
            with self.subTest(role=role):
                password = " Staff example! "
                user = self.create(role, ["view_overview"], password=password)
                self.client.logout()
                response = self.client.post(reverse("accounts:login"), {
                    "username": user.username.capitalize(), "password": password,
                }, follow=True)
                self.assertEqual(response.redirect_chain, [(self.home, 302)])
                self.assertEqual(response.status_code, 200)
                self.assertEqual(self.client.session["_auth_user_id"], str(user.pk))
                self.assertContains(response, self.station.name)

    def test_ambiguous_usernames_require_exact_case_and_disabled_accounts_stay_disabled(self):
        users = get_user_model().objects
        first = users.create_user("Case.Manager", password="First-Example")
        second = users.create_user("case.manager", password="Second-Example")
        users.create_user("Disabled.Admin", is_active=False, password="Disabled-Example")
        for user, station in ((first, self.station), (second, self.other.station)):
            grant = StaffAccess.objects.create(user=user, role="manager")
            grant.stations.add(station)
        for spelling, password in (
            ("CASE.MANAGER", "First-Example"), ("Case.Manager", "Second-Example"),
            ("disabled.admin", "Disabled-Example"),
        ):
            response = self.client.post(reverse("accounts:login"), {"username": spelling, "password": password})
            self.assertContains(response, "Invalid credentials")
            self.assertNotIn("_auth_user_id", self.client.session)
        self.client.post(reverse("accounts:login"), {"username": first.username, "password": "First-Example"})
        self.assertEqual(self.client.session["_auth_user_id"], str(first.pk))

    def test_staff_password_reset_clears_sign_in_lock_after_save(self):
        from django.core.cache import cache
        from .passwords import login_attempt_key

        manager = self.create("manager")
        cache.set(login_attempt_key(manager.username), 10, 900)
        self.client.logout()
        login_url = reverse("accounts:login")
        credentials = {"username": manager.username, "password": "Replacement password!"}
        self.assertEqual(self.client.post(login_url, credentials).status_code, 429)
        self.client.force_login(self.admin)
        with self.captureOnCommitCallbacks(execute=True):
            response = self.client.post(self.accounts + f"?edit={manager.staff_access.pk}", {
                **credentials, "stations": [self.station.pk], "active": "on",
            })
        self.assertRedirects(response, self.accounts, fetch_redirect_response=False)
        self.client.logout()
        self.assertRedirects(self.client.post(login_url, credentials), self.home)
        self.assertEqual(self.client.session["_auth_user_id"], str(manager.pk))

    def test_staff_password_minimum_in_form_creation_and_login(self):
        self.client.force_login(self.admin)
        for role in ("director", "manager", "presenter", "admin"):
            with self.subTest(role=role):
                page = self.client.get(self.accounts + "?role=" + role)
                self.assertIn('minlength="5"', str(page.context["form"]["password"]))
        url = self.accounts + "?role=director"
        for password in ("Z9!q", "12345"):
            with self.subTest(password=password):
                page = self.client.post(url, {"username": "new_director", "password": password})
                self.assertIn("password", page.context["form"].errors)
                self.assertFalse(get_user_model().objects.filter(username="new_director").exists())
        self.create("director", password="Z9!qv")

    def test_staff_password_can_contain_surname_from_username(self):
        self.create("director", username="tariro.mavhunga", password="Mavhunga@TM")

    def test_station_manager_scope_through_direct_links_and_exports(self):
        self.create("manager", ["view_overview", "export"])
        page = self.client.get(self.home)
        self.assertContains(page, self.show.name)
        self.assertNotContains(page, self.other.name)
        self.assertEqual(
            self.client.get(self.home + f"?show={self.other.pk}&export=1").status_code,
            404,
        )
        url = self.home + f"?show={self.show.pk}"
        export = self.client.get(url + "&export=1")
        self.assertEqual(export.status_code, 200)
        headers = next(load_workbook(BytesIO(export.content)).active.values)
        self.assertEqual(headers, ("Rank", "Artist", "Title", "Votes"))
        self.assertEqual(self.client.post(url, {"action": "publish"}).status_code, 403)
        self.assertEqual(self.client.get(self.accounts).status_code, 403)
        for path in [
            "/api/workspace/intelligence",
            "/api/workspace/audit",
            "/api/workspace/health",
            "/api/workspace/shows",
            "/api/licensing/status",
            "/admin/",
            "/licensing/activate/",
        ]:
            self.assertEqual(self.client.get(path).status_code, 403, path)

    def test_director_sees_new_stations_and_configurable_actions(self):
        self.create("director", ["view_overview", "view_shows", "shows"])
        new = BroadcastStation.objects.create(
            slug="new", name="New Network Station", is_active=True
        )
        self.assertContains(self.client.get(self.home), new.name)
        self.assertContains(self.client.get(self.home), self.other.name)
        url = self.home + f"?show={self.other.pk}"
        self.assertEqual(
            self.client.post(
                url, dict(action="shows", presenter="Morning team", daily_limit=7)
            ).status_code,
            302,
        )
        self.other.refresh_from_db()
        self.assertEqual(self.other.daily_limit, 7)
        self.assertEqual(self.client.get(url + "&export=1").status_code, 403)

    def test_admin_cannot_escalate_or_grant_outside_scope(self):
        self.create("admin", ["presenters", "staff", "export"])
        for role in ("admin", "director"):
            self.assertEqual(
                self.client.get(self.accounts + "?role=" + role).status_code, 403
            )
        data = dict(
            username="delegated",
            password="Example-local-Testing394!",
            active="on",
            stations=["national_fm"],
            privileges=["export"],
        )
        self.client.post(self.accounts + "?role=manager", data)
        self.assertFalse(get_user_model().objects.filter(username="delegated").exists())
        data.update(stations=[self.station.pk], privileges=["publish"])
        self.client.post(self.accounts + "?role=manager", data)
        self.assertFalse(get_user_model().objects.filter(username="delegated").exists())
        data.update(privileges=["export"])
        self.client.post(self.accounts + "?role=manager", data)
        self.assertFalse(StaffAccess.objects.filter(user__username="delegated").exists())

    def test_show_limited_admin_cannot_delegate_station_wide_song_review(self):
        self.create("admin", ["staff", "presenters"], selected_shows_only="true", shows=[self.show.pk])
        self.assertEqual(self.client.get(self.accounts + "?role=manager").status_code, 403)
        self.assertEqual(self.client.get(self.accounts + "?role=presenter").status_code, 200)

    def test_managed_presenter_is_bound_to_assigned_show(self):
        user = self.create("presenter", programme=self.show.pk)
        self.assertEqual(
            PresenterAssignment.objects.get(user=user).chart_show, self.show
        )
        self.client.logout()
        other = ChartShow.objects.get(station=self.station.pk, code="GP20")
        self.client.post(
            reverse("accounts:login"),
            {
                "username": user.username,
                "password": "Example-local-Testing394!",
                "chart_show": other.pk,
            },
        )
        self.assertEqual(self.client.session["airvote_chart_show_id"], self.show.pk)
        self.assertEqual(self.client.get(self.home).context["show"], self.show)
        self.assertEqual(self.client.get(self.home, {"show": other.pk}).status_code, 404)

    def test_super_admin_edits_existing_grant_and_can_disable_account(self):
        user = self.create("manager")
        self.client.force_login(self.admin)
        self.client.post(
            self.accounts + f"?edit={user.staff_access.pk}",
            {
                "username": user.username,
                "stations": ["national_fm"],
                "privileges": ["publish"],
            },
        )
        user.refresh_from_db()
        self.assertFalse(user.is_active)
        self.assertNotIn("publish", user.staff_access.privileges)
        self.assertIn("add_songs", user.staff_access.privileges)
        self.assertTrue(user.check_password("Example-local-Testing394!"))

    def test_defaults_and_privilege_changes_apply_to_open_sessions(self):
        self.client.force_login(self.admin)
        for role, expected in (
            ("manager", {"view_overview", "view_shows", "view_eligible", "view_review", "catalogue", "publish_eligible", "review", "export", "archives", "add_songs", "shows", "eligible", "incoming", "verify_songs"}),
            ("director", {"view_overview", "view_shows", "incoming", "export", "archives"}),
        ):
            page = self.client.get(self.accounts + "?role=" + role)
            self.assertEqual(set(page.context["form"]["privileges"].value()), expected)
        user = self.create("admin", ["export", "presenters"])
        self.assertContains(self.client.get(self.accounts), "Presenter")
        user.staff_access.privileges = []
        user.staff_access.save()
        self.assertEqual(self.client.get(self.accounts).status_code, 403)
        self.assertEqual(
            self.client.get(self.home + f"?show={self.show.pk}&export=1").status_code,
            403,
        )

    def test_admin_network_grant_still_excludes_sensitive_controls(self):
        self.create("admin", ["staff"], network_access="on", stations=[])
        self.assertContains(self.client.get(self.home), self.other.name)
        for path in (
            "/api/workspace/shows/multiplier",
            "/api/workspace/station-password",
            "/api/workspace/intelligence/save",
            "/api/workspace/companies/create",
        ):
            self.assertEqual(self.client.post(path, {}).status_code, 403)
        self.assertNotContains(
            self.client.get(self.home + f"?show={self.other.pk}"), "multiplier"
        )

    def test_show_selection_is_checked_on_read_write_and_delegation(self):
        other_show = ChartShow.objects.get(station=self.station.pk, code="GP20")
        user = self.create(
            "admin",
            ["view_overview", "shows"],
            selected_shows_only="true",
            shows=[self.show.pk],
            role_description="Weekend producer",
        )
        self.assertContains(self.client.get(self.home), "Weekend producer")
        self.assertNotContains(self.client.get(self.home), other_show.name)
        url = self.home + f"?show={other_show.pk}"
        self.assertEqual(self.client.get(url).status_code, 404)
        self.assertEqual(
            self.client.post(url, {"action": "shows", "daily_limit": 10}).status_code,
            404,
        )
        data = {
            "username": "outside",
            "password": "Test-account-38924!",
            "programme": other_show.pk,
            "active": "on",
        }
        self.client.post(self.accounts + "?role=presenter", data)
        self.assertFalse(get_user_model().objects.filter(username="outside").exists())
        self.assertTrue(user.staff_access.selected_shows_only)

    def test_readonly_presenter_and_director(self):
        self.create("presenter", programme=self.show.pk)
        self.assertEqual(
            self.client.post(
                "/api/workspace/eligibility/create", {}, content_type="application/json"
            ).status_code,
            403,
        )
        self.assertEqual(self.client.get("/api/workspace/export").status_code, 403)
        self.assertEqual(self.client.get("/api/chart/archives").status_code, 403)
        self.create("director", ["view_overview"])
        url = self.home + f"?show={self.other.pk}"
        self.assertContains(self.client.get(url), "Live chart")
        for action in ("publish", "shows", "review"):
            self.assertEqual(self.client.post(url, {"action": action}).status_code, 403)

    def test_reject_shows_from_unselected_station_and_empty_selection(self):
        self.client.force_login(self.admin)
        data = {
            "username": "wrong-scope",
            "password": "Test-account-38924!",
            "stations": [self.station.pk],
            "selected_shows_only": "true",
            "active": "on",
        }
        for selected in ([], [self.other.pk]):
            response = self.client.post(
                self.accounts + "?role=admin", {**data, "shows": selected}
            )
            self.assertTrue(response.context["form"].errors.get("shows"))
        self.assertFalse(
            get_user_model().objects.filter(username="wrong-scope").exists()
        )

    def test_manager_lands_at_one_station_and_music_studio_uses_current_grant(self):
        user = self.create("manager", ["view_overview", "view_shows", "view_eligible", "catalogue", "eligible", "shows", "incoming"], selected_shows_only="on", shows=[self.show.pk])
        page = self.client.get("/", follow=True)
        self.assertEqual(page.context["selected_station"], self.station)
        self.assertContains(page, self.show.name)
        self.assertNotContains(page, 'id="report-station"')
        self.assertNotContains(page, "ADMINISTRATION")
        self.assertContains(self.client.get(self.home + f"?show={self.show.pk}"), "Eligible songs")
        self.assertContains(self.client.get(f"/?manager_show={self.show.pk}&section=catalogue", follow=True), 'name="tab" value="catalogue"')
        headers = {"X-AirVote-Show": str(self.show.pk)}
        self.assertEqual(self.client.get("/api/workspace/songs?status=verified", headers=headers).status_code, 200)
        self.assertEqual(self.client.get("/api/workspace/eligibility/search?q=music", headers=headers).status_code, 200)
        response = self.client.get("/api/workspace/eligibility", headers=headers)
        self.assertEqual(response.json()["chart_show_id"], self.show.pk)
        self.assertTrue(response.json()["can_prepare"])
        rejected = self.client.get("/api/workspace/eligibility", {"show_id": self.other.pk}, headers=headers)
        self.assertEqual(rejected.status_code, 400)
        self.assertEqual(self.client.get("/api/workspace/shows", headers={"X-AirVote-Show": str(self.other.pk)}).status_code, 404)
        self.assertEqual(self.client.post("/api/workspace/eligibility/review", {}, headers=headers).status_code, 403)
        user.staff_access.privileges = ["presenters", "staff"]
        user.staff_access.save()
        self.assertEqual(self.client.get(self.accounts).status_code, 403)
        self.assertTrue(self.client.get("/api/workspace/eligibility", headers=headers).json()["can_prepare"])
        try:
            with transaction.atomic():
                user.staff_access.stations.add("national_fm")
        except IntegrityError:
            pass  # PostgreSQL may also ignore a conflicting bulk insertion.

        self.assertEqual(list(user.staff_access.stations.values_list("pk", flat=True)), [self.station.pk])

    def test_review_visibility_scope_and_action_are_independent(self):
        from django.utils import timezone
        from apps.voting.models import SuspectedSpamVote

        flags = []
        for show in (self.show, self.other):
            flags.append(SuspectedSpamVote.objects.create(
                station=show.station, chart_show=show, provider="sms", message_id=str(show.pk),
                vote_text="Song at " + show.code, reason="rate", received_at=timezone.now(),
            ))
        actor = self.create("director", ["view_overview", "view_review", "archives"])
        selection = {"station": self.show.station, "show": self.show.pk}
        queue = self.client.get(self.home, {**selection, "tab": "review", "held": "1"})
        self.assertEqual(queue.context["queue_count"], 0)
        self.assertContains(queue, flags[0].vote_text)
        self.assertNotContains(queue, flags[1].vote_text)
        self.assertNotContains(queue, 'name="decision"')
        self.assertContains(queue, f'station={self.show.station}&amp;show={self.show.pk}&amp;tab=archives')
        url = self.home + f"?tab=review&station={self.show.station}&show={self.show.pk}"
        data = {"action": "review", "programme": self.show.pk, "flag": flags[0].pk, "decision": "dismiss"}
        self.assertEqual(self.client.post(url, data).status_code, 403)
        actor.staff_access.privileges = ["view_review", "review"]
        actor.staff_access.save()
        self.assertEqual(self.client.post(url, {**data, "flag": flags[1].pk}).status_code, 404)
        self.assertEqual(self.client.post(url, data).status_code, 302)
        self.assertEqual(self.client.get(url).context["queue_count"], 0)
        actor.staff_access.privileges = ["review", "view_overview"]
        actor.staff_access.save()
        self.assertEqual(self.client.get(url).status_code, 403)
        self.assertEqual(self.client.post(url, data).status_code, 403)
        home = self.client.get(self.home, selection)
        self.assertNotContains(home, "workspace-queue-count")
        self.assertNotContains(home, "Awaiting review")
        self.assertContains(home, "Themes")
        self.assertContains(home, "Broadcast Executive")

    def test_executive_and_super_admin_share_queue_and_updates(self):
        from django.utils import timezone
        from apps.voting.models import SuspectedSpamVote

        selection = {"station": self.station.pk, "show": self.show.pk, "tab": "review"}
        admin_query = {"show_id": self.show.pk}
        for status in ("pending", "unidentified", "verified"):
            CleanedSong.objects.create(station=self.station.pk, artist="Local", title=status,
                                       canonical_name=f"Local - {status}", status=status)
        flag = SuspectedSpamVote.objects.create(station=self.station.pk, chart_show=self.show,
                                                provider="sms", message_id="sync", vote_text="Flagged-only entry", received_at=timezone.now())
        executive = self.create("director", ["view_review"])
        queue = self.client.get(self.home, selection)
        self.assertEqual(queue.context["queue_count"], 1)
        self.assertEqual(queue.context["pending_songs"].paginator.count, 1)
        self.assertNotContains(queue, "Flagged-only entry")
        self.assertNotContains(queue, 'name="decision"')
        self.client.force_login(self.admin)
        self.assertEqual(self.client.get("/api/workspace/overview", admin_query).json()["pending_songs"], 1)
        self.assertEqual(self.client.get("/api/workspace/songs", {"status": "pending"}).json()["total"], 1)
        flags = self.client.get("/api/workspace/spam", {**admin_query, "queue": "1"}).json()
        self.assertEqual([f["id"] for f in flags["items"]], [flag.pk])
        SuspectedSpamVote.objects.filter(pk=flag.pk).update(state="dismissed")
        self.assertEqual(self.client.get("/api/workspace/overview", admin_query).json()["pending_songs"], 1)
        self.client.force_login(executive)
        self.assertEqual(self.client.get(self.home, selection).context["queue_count"], 1)
        CleanedSong.objects.filter(station=self.station.pk, status="pending").update(status="verified")
        self.assertEqual(self.client.get(self.home, selection).context["queue_count"], 0)
        self.client.force_login(self.admin)
        self.assertEqual(self.client.get("/api/workspace/overview", admin_query).json()["pending_songs"], 0)

    def test_station_manager_can_verify_only_pending_songs_at_their_station(self):
        song = CleanedSong.objects.create(
            station=self.station.pk, artist="Example Artist", title="Local pending song",
            canonical_name="Example Artist - Local pending song",
        )
        other = CleanedSong.objects.create(
            station=self.other.station, artist="Example Artist", title="Other pending song",
            canonical_name="Example Artist - Other pending song",
        )
        manager = self.create("manager")
        url = self.home + "?tab=review"
        action = {"action": "song_review", "decision": "verified", "song": song.pk}
        grant = manager.staff_access
        queue = self.client.get(url)
        self.assertEqual(queue.context["queue_count"], 1)
        self.assertContains(queue, song.title)
        self.assertNotContains(queue, other.title)
        self.assertEqual(self.client.post(url, {**action, "song": other.pk}).status_code, 404)

        grant.selected_shows_only = True
        grant.save(update_fields=["selected_shows_only"])
        grant.shows.add(self.show)
        self.assertContains(self.client.get(url), song.title)
        self.assertNotContains(self.client.get(url), other.title)

        self.assertRedirects(self.client.post(url, action), url)
        self.assertEqual(self.client.post(url, action).status_code, 404)
        song.refresh_from_db()
        other.refresh_from_db()
        self.assertEqual(song.status, "verified")
        self.assertEqual(other.status, "pending")
        self.assertEqual(ReviewAudit.objects.filter(actor=manager, action="verified").count(), 1)
        self.assertEqual(self.client.get(url).context["queue_count"], 0)

    def test_manager_verifies_local_song_also_verified_at_sister_station(self):
        from apps.voting.shared_catalogue import verified_songs

        credit = {"artist": "Test Artist", "title": "Same Track", "canonical_name": "Test Artist - Same Track"}
        local = CleanedSong.objects.create(station=self.station.pk, **credit)
        peer = CleanedSong.objects.create(station=self.other.station, status="verified", **credit)
        manager = self.create("manager")
        url = self.home + "?tab=review"
        response = self.client.post(url, {"action": "song_review", "song": local.pk, "decision": "verified"}, follow=True)
        self.assertContains(response, "Song verified.")
        self.assertEqual(response.context["queue_count"], 0)
        self.assertEqual(verified_songs(self.station.pk).get(**credit), local)
        self.assertEqual(verified_songs(self.other.station).get(**credit), peer)
        self.assertTrue(ReviewAudit.objects.filter(actor=manager, station=self.station.pk, action="verified").exists())

    def test_manager_song_edits_rejections_and_merges_are_station_scoped(self):
        def song(station, title, status="pending"):
            return CleanedSong.objects.create(
                station=station, artist="Test Artist", title=title,
                canonical_name=f"Test Artist - {title}", status=status,
            )

        source = song(self.station.pk, "Pending Recording")
        duplicate = song(self.station.pk, "Duplicate Recording")
        target = song(self.station.pk, "Verified Original", "verified")
        foreign = song(self.other.station, "Other Verified Original", "verified")
        mapping = MatchKeyMapping.objects.create(
            station=self.station.pk, cleaned_song=duplicate, match_key="artist::duplicate",
            sample_display_name="Duplicate Recording",
        )
        actor = self.create("manager", ["catalogue"], selected_shows_only="on", shows=[self.show.pk])
        review = self.home + "?tab=review"
        catalogue = self.home + "?tab=catalogue"
        edit = {"action": "song_review", "song": source.pk, "decision": "edit",
                "artist": "Test Artist", "title": "Correct Recording"}
        self.assertRedirects(self.client.post(review, edit), review)
        source.refresh_from_db()
        self.assertEqual(source.title, "Correct Recording")

        reject = {"action": "song_review", "song": source.pk, "decision": "rejected"}
        self.assertEqual(self.client.post(review, {**reject, "song": foreign.pk}).status_code, 404)
        self.assertRedirects(self.client.post(review, reject), review)
        source.refresh_from_db()
        self.assertEqual(source.status, "rejected")

        choices = review + f"&merge_song={duplicate.pk}&merge_q=Verified+Original"
        merge_page = self.client.get(choices)
        self.assertContains(merge_page, 'value="merge">Merge into this song')
        self.assertNotContains(merge_page, foreign.title)
        merge = {"action": "song_review", "song": duplicate.pk, "decision": "merge"}
        self.assertEqual(self.client.post(choices, {**merge, "target": foreign.pk}).status_code, 404)
        self.assertRedirects(self.client.post(choices, {**merge, "target": target.pk}), review)
        mapping.refresh_from_db()
        duplicate.refresh_from_db()
        self.assertEqual(mapping.cleaned_song, target)
        self.assertEqual(duplicate.status, "rejected")

        MatchKeyMapping.objects.create(
            station=self.other.station, cleaned_song=target, match_key="artist::other",
            sample_display_name="Verified Original",
        )
        self.assertContains(self.client.get(catalogue), "Edit song")
        blocked = self.client.post(catalogue, {**edit, "song": target.pk}, follow=True)
        self.assertContains(blocked, "Another station uses this recording.")
        target.refresh_from_db()
        self.assertEqual(target.title, "Verified Original")
        self.assertEqual(
            set(ReviewAudit.objects.filter(actor=actor).values_list("action", flat=True)),
            {"edit", "rejected", "merge"},
        )

    def test_manager_queue_excludes_legacy_songs_and_separates_unassigned_flags(self):
        from django.utils import timezone
        from apps.voting.models import SuspectedSpamVote

        self.create("manager")
        songs = [CleanedSong.objects.create(
            station=station, artist="Queue Artist", title=title,
            canonical_name=f"Queue Artist - {title}", status="unidentified",
        ) for station, title in ((self.station.pk, "Local Legacy Recording"),
                                 (self.other.station, "Foreign Legacy Recording"))]
        flags = [SuspectedSpamVote.objects.create(
            station=station, provider="sms", message_id=f"unassigned-{station}",
            text=f"Unassigned message {station} +263 700 000 000", received_at=timezone.now(),
        ) for station in (self.station.pk, self.other.station)]
        review = self.home + "?tab=review"
        queue = self.client.get(review)
        self.assertEqual(queue.context["queue_count"], 0)
        self.assertNotContains(queue, songs[0].title)
        self.assertNotContains(queue, "Unassigned message")
        held = self.client.get(review + "&held=1")
        self.assertContains(held, f"Unassigned message {self.station.pk} ••••")
        self.assertNotContains(held, "+263 700 000 000")
        self.assertNotContains(held, f"Unassigned message {self.other.station}")
        self.assertNotContains(self.client.get(f"{review}&held=1&show={self.show.pk}"), f"Unassigned message {self.station.pk}")
        action = {"action": "review", "flag": flags[1].pk, "decision": "dismiss"}
        self.assertEqual(self.client.post(review, action).status_code, 404)
        self.assertRedirects(self.client.post(review, {**action, "flag": flags[0].pk}), review)
        flags[0].refresh_from_db()
        self.assertEqual(flags[0].state, "dismissed")
        verify = {"action": "song_review", "song": songs[0].pk, "decision": "verified"}
        self.assertRedirects(self.client.post(review, verify), review)
        self.assertEqual(self.client.post(review, {**verify, "decision": "rejected"}).status_code, 404)
        songs[0].refresh_from_db()
        self.assertEqual(songs[0].status, "verified")
        self.assertEqual(self.client.get(review).context["queue_count"], 0)

    def test_song_management_upgrade_preserves_read_only_and_show_scoped_grants(self):
        # Seed legacy grants as stored before the station-wide role policy.
        def legacy_manager(username, privileges, show_only=False):
            user = get_user_model().objects.create_user(username)
            grant = StaffAccess.objects.create(
                user=user, role="manager", privileges=privileges, selected_shows_only=show_only,
            )
            station = {"manager": self.station.pk, "read-only-manager": "power_fm",
                       "show-only-manager": "national_fm"}[username]
            grant.stations.add(station)
            if show_only:
                grant.shows.add(self.show)
            return user

        manager = legacy_manager("manager", ["view_review", "publish_eligible"])
        read_only = legacy_manager("read-only-manager", ["view_review"])
        show_only = legacy_manager("show-only-manager", ["view_review", "review"], show_only=True)
        upgrade = import_module("apps.accounts.migrations.0012_manager_song_actions")
        upgrade.grant_song_management(apps, SimpleNamespace(connection=connection))
        self.assertIn("verify_songs", StaffAccess.objects.get(user=manager).privileges)
        self.assertNotIn("verify_songs", StaffAccess.objects.get(user=read_only).privileges)
        self.assertNotIn("verify_songs", StaffAccess.objects.get(user=show_only).privileges)

    def test_presenter_editor_and_publication_are_independent(self):
        actor = self.create("presenter", ["view_eligible", "eligible"], programme=self.show.pk)
        page = self.client.get("/", follow=True)
        self.assertEqual(page.context["show"], self.show)
        self.assertContains(page, 'id="scoped-eligible-editor"')
        self.assertNotContains(page, 'id="report-station"')
        self.assertNotContains(page, 'id="report-show"')
        endpoint = "/api/workspace/eligibility"
        payload = self.client.get(endpoint).json()
        self.assertTrue(payload["can_prepare"])
        self.assertFalse(payload["can_publish"])
        self.assertEqual(self.client.post(endpoint + "/submit", {}).status_code, 403)
        self.assertEqual(self.client.get(endpoint, headers={"X-AirVote-Show": str(self.other.pk)}).status_code, 404)
        actor.staff_access.privileges = ["view_eligible", "publish_eligible"]
        actor.staff_access.save()
        payload = self.client.get(endpoint).json()
        self.assertFalse(payload["can_prepare"])
        self.assertTrue(payload["can_publish"])
        self.assertEqual(self.client.post(endpoint + "/create", {}).status_code, 403)
        self.assertEqual(self.client.get(self.home, {"tab": "incoming"}).status_code, 403)

    def test_admin_scope_survives_account_navigation(self):
        self.create("admin", ["catalogue", "presenters"], stations=[self.show.station, self.other.station])
        selection = {"station": self.show.station, "show": self.show.pk}
        page = self.client.get(self.home, {**selection, "tab": "catalogue"})
        self.assertContains(page, "No verified songs match")
        self.assertContains(page, f'{self.accounts}?station={self.show.station}&amp;show={self.show.pk}')
        accounts = self.client.get(self.accounts, selection)
        self.assertEqual(accounts.context["selected_station"], self.station)
        self.assertContains(accounts, f'station={self.show.station}&amp;show={self.show.pk}&amp;tab=catalogue')
        self.assertEqual(self.client.get(self.home, {"station": "power_fm"}).status_code, 404)
        self.assertEqual(self.client.get(self.home, {"station": self.other.station, "show": self.show.pk}).status_code, 404)
        self.assertEqual(self.client.post("/api/workspace/shows/multiplier").status_code, 403)
