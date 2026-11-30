from io import BytesIO
from zipfile import ZipFile

from django.contrib.auth import get_user_model
from django.core.files.uploadedfile import SimpleUploadedFile
from django.test import TestCase, override_settings
from openpyxl import Workbook, load_workbook

from apps.accounts.models import StaffAccess
from apps.voting.models import CleanedSong, ReviewAudit


def sheet(rows):
    book = Workbook()
    for row in rows:
        book.active.append(row)
    data = BytesIO()
    book.save(data)
    return SimpleUploadedFile("songs.xlsx", data.getvalue())


@override_settings(SECURE_SSL_REDIRECT=False)
class CatalogueImportTests(TestCase):
    def setUp(self):
        self.user = get_user_model().objects.create_user("manager_import")
        self.grant = StaffAccess.objects.create(
            user=self.user, role="manager", privileges=["catalogue", "add_songs"])
        self.station = "radio_zimbabwe"
        self.grant.stations.set([self.station])
        self.client.force_login(self.user)
        self.url = "/accounts/staff/?tab=catalogue&station=radio_zimbabwe"

    def preview(self, rows):
        return self.client.post(self.url, {"action": "preview_songs", "workbook": sheet(rows)})

    def commit(self, token, **kwargs):
        return self.client.post(self.url, {"action": "import_songs", "preview_token": token, **kwargs})

    def test_verified_manual_import_and_retry(self):
        self.client.post(self.url, {"action":"manual_song", "artist":"Test   artist", "title":"First song"})
        old = CleanedSong.objects.get(station=self.station, title="First Song")
        self.assertEqual(old.status, "verified")
        rows = [("Song title", "Artist"), ("first song", "TEST artist"),
                ("New Song", "Test Artist"), (" new  SONG ", "TEST ARTIST"),
                ("New Song (Live)", "Test Artist"), (None, "Test Artist"), ("=SUM(2,2)", "Test Artist")]
        response = self.preview(rows)
        result = response.context["import_preview"]
        self.assertEqual(result["counts"], {"existing":1, "new":2, "repeated":1, "invalid":2})
        self.assertEqual([n for n, _ in result["issues"]], [6, 7])
        self.assertEqual(CleanedSong.objects.filter(station=self.station, artist="Test Artist").count(), 1)
        token = response.context["preview_token"]
        self.assertEqual(self.commit(token).status_code, 302)
        self.assertEqual(self.commit(token).status_code, 302)
        songs = CleanedSong.objects.filter(station=self.station, artist="Test Artist")
        self.assertEqual(songs.filter(status="verified").count(), 3)
        self.assertEqual(ReviewAudit.objects.filter(station=self.station, action="import_songs").count(), 1)
        self.assertFalse(self.preview(rows).context["import_preview"]["ready"])

    def test_preview_lists_songs_across_visible_sheets_and_saves_only_confirmed_rows(self):
        book = Workbook()
        book.active.title = "Cover"
        book.active.append(["Monthly playlist"])
        for name in ("Monday", "Tuesday"):
            tab = book.create_sheet(name)
            tab.append(["Station playlist"])
            tab.append([])
            tab.append(["Rank", "Track_Name", " ARTISTE  NAME "])
            tab.append([1, 1999, "Day Band"])
        tab.append([2, "Next Single", "Night Band"])
        tab.append([3, "No Artist", None])
        hidden = book.create_sheet("Private drafts")
        hidden.sheet_state = "hidden"
        hidden.append(["Artist", "Song title"])
        hidden.append(["Hidden Band", "Hidden Song"])
        data = BytesIO()
        book.save(data)
        response = self.client.post(self.url, {"action": "preview_songs", "workbook":
            SimpleUploadedFile("playlist.xlsm", data.getvalue())})
        preview = response.context["import_preview"]
        self.assertEqual(preview["counts"], {"new": 2, "repeated": 1, "invalid": 1})
        self.assertContains(response, "Monday · 4")
        self.assertContains(response, "Tuesday · 4")
        self.assertContains(response, "Day Band")
        self.assertContains(response, "1999")
        self.assertContains(response, "Next Single")
        self.assertContains(response, "No Artist")
        self.assertContains(response, "Artist is missing.")
        self.assertContains(response, "Skipped worksheets without song headings: Cover")
        self.assertNotContains(response, "Hidden Song")
        self.assertFalse(CleanedSong.objects.exists())
        self.commit(response.context["preview_token"])
        self.assertEqual(set(CleanedSong.objects.values_list("title", flat=True)), {"1999", "Next Single"})

    def test_manual_mapping_previews_a_headerless_sheet_and_checks_column_choices(self):
        rows = [("Weekly chart",), (1, "New Song", "My Band")]
        choices = {"artist_column": "c", "title_column": "B", "first_row": "2", "sheet_name": "sheet"}
        def upload(**overrides):
            return self.client.post(self.url, {"action": "preview_songs", "workbook": sheet(rows),
                                               **choices, **overrides})
        self.assertEqual(upload().context["import_preview"]["ready"], [("My Band", "New Song")])
        self.assertContains(upload(title_column="C"), "Choose two different columns")
        self.assertContains(upload(artist_column=""), "Enter both Excel column letters")
        self.assertContains(upload(first_row="0"), "First song row must be between")
        self.assertContains(upload(sheet_name="Missing tab"), "No visible worksheet named")

    def test_sparse_rows_and_repeated_headings_do_not_count_as_songs(self):
        rows = [("Performer", "Track title"), ("Band", "First"), ("Performer", "Track title")]
        rows += [(None, None)] * 1100 + [("Band", "Last")]
        result = self.preview(rows).context["import_preview"]
        self.assertEqual(result["entries"], [(2, "Band", "First", "Ready to add"),
                                             (1104, "Band", "Last", "Ready to add")])

    def test_ambiguous_headers_and_oversized_song_list_explain_how_to_fix_the_file(self):
        self.assertContains(self.preview([("Artist", "Title", "Song name")]), "Multiple possible columns")
        rows = [("Artist", "Song")] + [("Band", str(n)) for n in range(1001)]
        self.assertContains(self.preview(rows), "Import up to 1,000 song rows")

    def test_duplicate_at_confirmation_and_near_match_selection(self):
        def add(title):
            return self.client.post(self.url, {"action":"manual_song", "artist":"Band", "title":title})
        add("Morning Sunlight")
        response = self.preview([("Artist", "Title"), ("Band", "Morning Sunligt"), ("Band", "Sunrise")])
        token = response.context["preview_token"]
        self.assertEqual(len(response.context["import_preview"]["similar"]), 1)
        add("Sunrise")
        self.commit(token)
        self.assertFalse(CleanedSong.objects.filter(title="Morning Sunligt").exists())
        self.commit(token, include=["2"])
        self.assertTrue(CleanedSong.objects.filter(title="Morning Sunligt",status="verified").exists())

    def test_authorization_for_every_step(self):
        token = self.preview([("Artist", "Song title"), ("Band", "A")]).context["preview_token"]
        self.assertEqual(self.client.get(self.url.replace("radio_zimbabwe","power_fm")).status_code, 404)
        self.commit(token+"x")
        self.assertFalse(CleanedSong.objects.filter(title="A").exists())
        self.grant.privileges = ["catalogue"]
        self.grant.save()
        self.assertEqual(self.commit(token).status_code, 403)
        self.assertEqual(self.client.post(self.url, {"action":"manual_song"}).status_code, 403)
        self.assertEqual(self.client.get(self.url+"&template=songs&export=1").status_code, 403)
        self.assertNotContains(self.client.get(self.url),"Import Excel")

    def test_manual_and_excel_songs_are_shared_with_sister_stations(self):
        from apps.licensing.models import BroadcastCompany, CompanyStation

        self.grant.stations.set(["power_fm"])
        other = BroadcastCompany.objects.create(slug="outside", name="Other broadcaster")
        CompanyStation.objects.filter(station_slug="national_fm").update(company=other)
        self.url = self.url.replace("radio_zimbabwe", "power_fm")
        self.client.post(self.url, {"action":"manual_song", "artist":"First Artist", "title":"First Song"})
        preview = self.preview([("Artist","Title"), ("Second Artist","Second Song")])
        self.commit(preview.context["preview_token"])
        self.grant.stations.set(["central_radio"])
        self.url = self.url.replace("power_fm", "central_radio")
        page = self.client.get(self.url)
        self.assertContains(page, "First Song")
        self.assertContains(page, "Second Song")
        duplicate = self.preview([("Artist","Title"), ("first artist","first song")])
        self.assertEqual(duplicate.context["import_preview"]["counts"], {"existing":1})
        self.client.post(self.url, {"action":"manual_song", "artist":"Second Artist", "title":"Second Song"})
        self.assertEqual(CleanedSong.objects.count(), 2)
        self.grant.stations.set(["national_fm"])
        self.assertNotContains(self.client.get(self.url.replace("central_radio", "national_fm")), "First Song")

    def test_template_and_invalid_workbooks(self):
        result = self.client.get(self.url+"&export=1&template=songs")
        self.assertEqual(next(load_workbook(BytesIO(result.content)).active.values), ("Artist","Song title"))
        self.assertContains(self.preview([("Wrong header","Title")]), "Use one Artist column")
        file = SimpleUploadedFile("songs.xlsx", b"broken")
        self.assertContains(self.client.post(self.url, {"action":"preview_songs","workbook":file}), "could not be opened")
        data=BytesIO()
        with ZipFile(data, "w") as archive:
            archive.writestr("songfile", "missing workbook parts")
        file = SimpleUploadedFile("songs.xlsx", data.getvalue())
        self.assertContains(self.client.post(self.url, {"action":"preview_songs","workbook":file}), "could not be opened")
