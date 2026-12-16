from django.test import TestCase, override_settings
from django.utils import timezone

from apps.charts.show_rankings import counts_for_show
from apps.voting.confirmed_recordings import ISIBINDI, STATION, YADEUKA, confirmed_name
from apps.voting.models import ChartShow, CleanedSong, EditionCandidate, EligibleEdition, MatchKeyMapping, RawVote
from apps.voting.pipeline import process_vote
from apps.voting.recording_reconciliation import reconcile_recordings
from apps.voting.services import VotingService
from apps.voting.shared_catalogue import verified_songs


@override_settings(AI_ALL_VOTES=True, ADAPTIVE_VOTE_LEARNING=True, ALLOW_REPEAT_SONG=False)
class RecordingReconciliationTests(TestCase):
    def song(self, artist, title, station=STATION, status="verified"):
        return CleanedSong.objects.create(artist=artist, title=title, station=station, status=status)

    def test_listener_spellings_and_other_songs_by_artist(self):
        for phrase in ("Yadeukayadeuka", "Yadekayadeuka", "Kadiki Yadeu Yadeuka",
                       "= King Alfa Kidiki = Yadeuka Yadeuka", "My vote is Yadeuka", "King Alpha Kadiki"):
            self.assertEqual(confirmed_name(phrase), YADEUKA)
        for title in ("Isibindi Seliqour", "Isibindi Se Liquor", "Godolude - Isibindi Seliquor"):
            self.assertEqual(confirmed_name(title), ISIBINDI)
        for phrase in ("King Alpha Kadiki - Nzira", "Godolude - Another Song", "Other Artist - Isibindi"):
            self.assertIsNone(confirmed_name(phrase))

    def test_existing_ballot_and_future_spelling_use_same_chart_position(self):
        old = self.song("King Alfa Aka Kadiki", "Yadekayadeuka")
        other = self.song("King Alpha Kadiki", "Nzira")
        foreign = self.song("King Alfa Aka Kadiki", "Yadekayadeuka", "national_fm")
        self.song("Unknown Artist", "Kadiki _ Yadeuka Yadeuka", status="pending")
        show = ChartShow.objects.create(station=STATION, name="Top 50", eligibility_enforced=True)
        day = timezone.localdate()
        edition = EligibleEdition.objects.create(station=STATION, chart_show=show, chart_date=day,
                                                 voting_start=day, voting_end=day, status="locked")
        EditionCandidate.objects.bulk_create([EditionCandidate(edition=edition, song=s) for s in (old, other)])
        VotingService("telegram", "historical", STATION).handle_incoming_text("Yadekayadeuka", chart_show=show)
        ballot = RawVote.objects.latest("pk")
        ballot.match_key = "old::yadekayadeuka"
        ballot.ai_status = "review"
        ballot.save()
        MatchKeyMapping.objects.create(station=STATION, cleaned_song=old, match_key=ballot.match_key)
        summary, _ = reconcile_recordings()
        target = CleanedSong.objects.get(station=STATION, artist=YADEUKA[0], title=YADEUKA[1])
        self.assertEqual(summary[YADEUKA[1]]["approved"], 1)
        self.assertEqual(counts_for_show(show, day, day), {target.pk: 1})
        self.assertEqual(set(edition.candidates.values_list("song_id", flat=True)), {target.pk, other.pk})
        self.assertTrue(verified_songs("national_fm").filter(pk=foreign.pk).exists())
        self.assertEqual(list(verified_songs(STATION).filter(title__icontains="yadeuka")), [target])
        VotingService("telegram", "new", STATION).handle_incoming_text("Whatever Yadeuka", chart_show=show)
        new = RawVote.objects.latest("pk")
        process_vote(new)
        self.assertEqual(counts_for_show(show, day, day), {target.pk: 2})
        self.assertEqual(reconcile_recordings()[0][YADEUKA[1]]["approved"], 0)
        self.assertEqual(counts_for_show(show, day, day), {target.pk: 2})

    def test_godolude_merges_three_catalogue_choices_and_deduplicates_one_listener(self):
        copies = [self.song("Godolude", t) for t in ("Isibindi Seliqour", "Isibindi Seliquor", "Isibindi Se Liquor")]
        show = ChartShow.objects.create(station=STATION, name="Broadcast")
        day = timezone.localdate()
        for i, source in enumerate(copies[:2]):
            VotingService("telegram", f"listener-{i}", STATION).handle_incoming_text(source.title, chart_show=show)
            ballot = RawVote.objects.latest("pk")
            ballot.match_key = f"old-spelling-{i}"
            ballot.user = RawVote.objects.order_by("pk").first().user
            ballot.ai_status = "approved"
            ballot.save()
            MatchKeyMapping.objects.create(station=STATION, cleaned_song=source, match_key=ballot.match_key)
        summary, _ = reconcile_recordings()
        target = copies[1]
        self.assertEqual(summary[ISIBINDI[1]]["duplicates"], 1)
        self.assertEqual(list(verified_songs(STATION).filter(artist="Godolude")), [target])
        self.assertEqual(counts_for_show(show, day, day), {target.pk: 1})
        self.assertEqual(RawVote.objects.count(), 2)

    def test_general_duplicates_and_distinct_versions(self):
        first = self.song("Third Artist", "Some Song")
        self.song("Third Artist", "SomeSong")
        remix = self.song("Third Artist", "Some Song Remix")
        namesake = self.song("Fourth Artist", "Some Song")
        reconcile_recordings()
        ids = set(verified_songs(STATION).filter(title__startswith="Some").values_list("pk", flat=True))
        self.assertEqual(ids, {first.pk, remix.pk, namesake.pk})

    @override_settings(HYBRID_VOTE_MATCHING=True)
    def test_mudododo_uses_ballot_text_even_with_conflicting_artist_and_alias(self):
        from unittest.mock import patch
        from apps.voting.models import LearnedAlias
        from apps.voting.confirmed_recordings import MUDODODO

        other = self.song("Different Artist", "Other Recording")
        show = ChartShow.objects.create(station=STATION, name="Requests")
        text = "My request is MUDODODO!"
        LearnedAlias.objects.create(station=STATION, raw_key=text.casefold(), recording=other)
        for listener, wording in (("one", text), ("two", "Wrong singer - Mudododo"), ("outside", "Another tune")):
            VotingService("telegram", listener, STATION).handle_incoming_text(wording, chart_show=show)
        ballots = RawVote.objects.order_by("pk")
        ballots.update(match_key="old-shared-key", ai_status="review")
        MatchKeyMapping.objects.create(station=STATION, match_key="old-shared-key", cleaned_song=other)
        foreign = self.song("Someone Else", "Mudododo", "national_fm")
        summary = reconcile_recordings()[0]["Mudododo"]
        target = CleanedSong.objects.get(pk=summary["target_id"])
        self.assertEqual((target.artist, target.title), MUDODODO)
        self.assertEqual((summary["approved"], summary["remaining_review"]), (2, 0))
        self.assertEqual(counts_for_show(show, timezone.localdate(), timezone.localdate()), {target.pk: 2})
        outside = ballots.get(user__user_ref="outside")
        self.assertEqual((outside.match_key, outside.ai_status), ("old-shared-key", "review"))
        self.assertTrue(verified_songs("national_fm").filter(pk=foreign.pk).exists())
        self.assertEqual(reconcile_recordings()[0]["Mudododo"]["examined"], 0)
        with patch("apps.voting.vote_extraction.extract_vote", side_effect=AssertionError):
            VotingService("telegram", "later", STATION).handle_incoming_text(text, chart_show=show)
            process_vote(RawVote.objects.latest("pk"))
        self.assertEqual(counts_for_show(show, timezone.localdate(), timezone.localdate()), {target.pk: 3})

    def test_mudododo_preserves_imported_totals_and_counts_repeated_listener_once(self):
        from apps.voting.models import RawSongTally, CleanedSongTally

        other = self.song("Different singer", "Another")
        for listener in ("one", "two"):
            VotingService("telegram", listener, STATION).handle_incoming_text("Mudododo!")
        ballots = RawVote.objects.order_by("pk")
        previous_key = ballots.first().match_key
        ballots.update(ai_status="review", user_id=ballots.first().user_id)
        RawSongTally.objects.filter(match_key=previous_key).update(count=12)
        MatchKeyMapping.objects.create(station=STATION, match_key=previous_key, cleaned_song=other)
        result = reconcile_recordings()[0]["Mudododo"]
        self.assertEqual((result["approved"], result["duplicates"]), (1, 1))
        self.assertEqual(CleanedSongTally.objects.get(cleaned_song=other).count, 10)
        self.assertEqual(CleanedSongTally.objects.get(cleaned_song_id=result["target_id"]).count, 1)

    @override_settings(HYBRID_VOTE_MATCHING=True)
    def test_network_rules_share_recordings_and_keep_counts_in_the_original_show(self):
        from unittest.mock import patch
        from apps.voting.confirmed_recordings import DAKA, NDAKAINAMATIRA
        from apps.voting.models import LearnedAlias
        from apps.voting.shared_catalogue import catalogue_stations

        sister = "national_fm"
        self.assertIn(sister, catalogue_stations(STATION))
        grace = self.song(*NDAKAINAMATIRA)
        daka = self.song(*DAKA, station=sister)
        alternate = self.song("Grace Wave", "Ndakainamatira", station=sister)
        other = self.song("Someone", "Dakar Dreams", station=sister)
        shows = [ChartShow.objects.create(station=slug, name="Top Requests") for slug in (STATION, sister)]
        phrase = "My vote is _DAKA!"
        for show in shows:
            LearnedAlias.objects.create(station=show.station, raw_key=phrase.casefold(), recording=other)
            for listener, wording in (("one", phrase), ("two", "NDAKAINAMATIRA!"), ("three", "Dakar Dreams")):
                VotingService("telegram", listener, show.station).handle_incoming_text(wording, chart_show=show)
            RawVote.objects.filter(station=show.station).update(ai_status="review")
        with patch("apps.voting.vote_extraction.extract_vote", side_effect=AssertionError):
            for show in shows:
                summary, _ = reconcile_recordings(show.station)
                self.assertEqual(summary[DAKA[1]]["target_id"], daka.pk)
                self.assertEqual(summary[NDAKAINAMATIRA[1]]["target_id"], grace.pk)
                self.assertEqual(summary[DAKA[1]]["approved"], 1)
                self.assertEqual(summary[NDAKAINAMATIRA[1]]["approved"], 1)
                self.assertFalse(verified_songs(show.station).filter(pk=alternate.pk).exists())
                self.assertTrue(verified_songs(show.station).filter(pk=other.pk).exists())
                VotingService("telegram", "later", show.station).handle_incoming_text(phrase, chart_show=show)
                process_vote(RawVote.objects.latest("pk"))
                day = timezone.localdate()
                self.assertEqual(counts_for_show(show, day, day), {daka.pk: 2, grace.pk: 1})
                self.assertEqual(reconcile_recordings(show.station)[0][DAKA[1]]["examined"], 0)

    def test_network_rule_reassigns_only_matching_counted_receipts_on_shared_key(self):
        from apps.voting.confirmed_recordings import DAKA

        show = ChartShow.objects.create(station="power_fm", name="Requests")
        wrong = self.song("Other artist", "Other song", station=show.station)
        for listener, wording in (("one", "DAKA"), ("two", "Other song")):
            VotingService("telegram", listener, show.station).handle_incoming_text(wording, chart_show=show)
        RawVote.objects.filter(station=show.station).update(match_key="mixed-key", ai_status="approved")
        MatchKeyMapping.objects.create(station=show.station, match_key="mixed-key", cleaned_song=wrong)
        summary = reconcile_recordings(show.station)[0][DAKA[1]]
        self.assertEqual(summary["historical_reassigned"], 1)
        self.assertEqual(summary["unmapped"], 0)
        day = timezone.localdate()
        self.assertEqual(counts_for_show(show, day, day), {wrong.pk: 1, summary["target_id"]: 1})

    @override_settings(HYBRID_VOTE_MATCHING=True)
    def test_worker_discovers_new_station_and_reviews_ordinary_votes(self):
        from io import StringIO
        from unittest.mock import patch
        from django.core.management import call_command
        from apps.accounts.models import BroadcastStation

        slug = "test_requests_fm"
        BroadcastStation.objects.create(slug=slug, name="Test Requests FM", is_active=True)
        self.song("New Band", "Morning Light", station=slug)
        VotingService("telegram", "listener", slug).handle_incoming_text("Morning Light")
        vote = RawVote.objects.get(station=slug)
        RawVote.objects.filter(pk=vote.pk).update(ai_status="review")
        output = StringIO()
        with patch("apps.voting.vote_extraction.extract_vote", return_value=(None, "Morning Light")) as parser:
            call_command("auto_review_songs", stdout=output)
        parser.assert_called_once_with("Morning Light", station=slug)
        self.assertIn(f"Hybrid review station={slug}", output.getvalue())
        vote.refresh_from_db()
        self.assertEqual(vote.ai_status, "approved")

    @override_settings(HYBRID_VOTE_MATCHING=True)
    def test_national_fm_merges_both_kadiki_credits_into_charted_king_alpha(self):
        from unittest.mock import patch
        from apps.charts.show_rankings import ranked_songs

        station, title = "national_fm", "Yadeuka Yadeuka"
        alpha = self.song("King Alpha", title, "power_fm")
        alfa = self.song("King Alfa Kadiki", title, station)
        kadiki = self.song("King Alpha Kadiki", title, station)
        shared_kadiki = self.song("King Alpha Kadiki", title)
        remix = self.song("King Alpha", title + " Remix", station)
        cover = self.song("Another Artist", title, station)
        show = ChartShow.objects.create(station=station, name="National Top 50")
        ballot = lambda user, raw: VotingService("telegram", user, station).handle_incoming_text(raw, chart_show=show)
        for i, recording in enumerate((alpha, alfa, kadiki, shared_kadiki)):
            ballot(str(i), recording.canonical_name)
            key = f"original-{recording.pk}"
            RawVote.objects.filter(pk=RawVote.objects.latest("pk").pk).update(match_key=key, ai_status="approved")
            MatchKeyMapping.objects.create(station=station, match_key=key, cleaned_song=recording)
        other_mapping = MatchKeyMapping.objects.create(station=STATION, match_key="existing", cleaned_song=shared_kadiki)
        summary = reconcile_recordings(station)[0][title]
        self.assertEqual(summary["target_id"], alpha.pk)
        self.assertEqual(summary["visible_recordings"], 1)
        self.assertEqual(summary["redirects"], 3)
        self.assertEqual(summary["unmapped"], 0)
        today = timezone.localdate()
        self.assertEqual(ranked_songs(show, today, today), [(alpha, 4)])
        self.assertEqual(verified_songs(station).filter(pk__in=[remix.pk, cover.pk]).count(), 2)
        other_mapping.refresh_from_db()
        self.assertEqual(other_mapping.cleaned_song_id, shared_kadiki.pk)
        with patch("apps.voting.vote_extraction.extract_vote", side_effect=AssertionError):
            ballot("new", "King Alpha Kadiki - Yadeuka Yadeuka")
            process_vote(RawVote.objects.latest("pk"))
        self.assertEqual(ranked_songs(show, today, today), [(alpha, 5)])
        self.assertEqual(reconcile_recordings(station)[0][title]["redirects"], 0)

    def test_sister_station_merges_chart_spellings_and_keeps_review_evidence(self):
        station = "power_fm"
        show = ChartShow.objects.create(station=station, name="Listeners' chart")
        official = self.song("Meridian", "Bright Horizon", station)
        typo = self.song("Meridain", "Bright Horizon", station)
        self.song("Meridian", "Bright Horizon Live", station)
        self.song("Other Artist", "Bright Horizon", station)
        day = timezone.localdate()
        for i, song in enumerate((official, typo)):
            VotingService("telegram", str(i), station).handle_incoming_text(song.canonical_name, chart_show=show)
            v = RawVote.objects.latest("pk")
            RawVote.objects.filter(pk=v.pk).update(ai_status="approved")
            MatchKeyMapping.objects.create(station=station, match_key=v.match_key, cleaned_song=song)
        pend = self.song("Unknown Artist", "Bright Horizon", station, status="pending")
        anchor = self.song("Newcomer", "Mountain Sunrise", station, status="pending")
        alternate = self.song("Newcommer", "Mountain Sunrise", station, status="pending")
        MatchKeyMapping.objects.create(station=station, match_key="new-key", cleaned_song=alternate)
        totals = reconcile_recordings(station)[1]
        self.assertEqual(counts_for_show(show, day, day), {official.pk: 2})
        self.assertEqual(totals["referenced_copies_merged"], 1)
        self.assertEqual(totals["pending_copies_merged"], 1)
        pend.refresh_from_db()
        self.assertEqual(pend.status, "pending")
        self.assertEqual(MatchKeyMapping.objects.get(match_key="new-key").cleaned_song, anchor)
        self.assertNotIn("referenced_copies_merged", reconcile_recordings(station)[1])
        self.assertTrue(verified_songs("national_fm").filter(pk=typo.pk).exists())
        self.assertEqual(RawVote.objects.count(), 2)

    def test_different_versions_and_competing_chains_are_held_apart(self):
        station = "central_radio"
        titles = ["Northern Lights", "Northerr Lights", "Northetr Lights", "Northern Lights 2"]
        songs = [self.song("Meridian", title, station) for title in titles]
        reconcile_recordings(station)
        ids = set(verified_songs(station).values_list("pk", flat=True))
        self.assertTrue(all(song.pk in ids for song in songs))

    def test_chart_combines_identical_labels_before_cutoff_and_listener_limit(self):
        from apps.charts.show_rankings import ranked_songs

        show = ChartShow.objects.create(station=STATION, name="Top 40")
        day = timezone.localdate()
        songs = [
            self.song("Winky D", "Fevha"),
            self.song("WINKY   D", "FEVHA"),
            self.song("Winky D", "Fevha (Live)"),
            self.song("Another Artist", "Fevha"),
        ]
        for i, index in enumerate([0, 1, 1, 2, 3]):
            key = f"submission-{i}"
            VotingService("telegram", f"listener-{i}", STATION).handle_incoming_text(songs[index].title, chart_show=show)
            ballot = RawVote.objects.latest("pk")
            if i == 1:
                ballot.user = RawVote.objects.order_by("pk").first().user
            ballot.match_key = key
            ballot.ai_status = "approved"
            ballot.save()
            MatchKeyMapping.objects.create(station=STATION, cleaned_song=songs[index], match_key=key)
        self.assertEqual(counts_for_show(show, day, day), {songs[0].pk: 2, songs[2].pk: 1, songs[3].pk: 1})
        self.assertEqual(ranked_songs(show, day, day, 1), [(songs[0], 2)])
        with override_settings(ALLOW_REPEAT_SONG=True):
            self.assertEqual(ranked_songs(show, day, day, 1), [(songs[0], 3)])
        self.assertEqual(RawVote.objects.count(), 5)
