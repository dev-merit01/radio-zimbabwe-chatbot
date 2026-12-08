from io import StringIO
from threading import Barrier
from unittest import skipUnless
from types import SimpleNamespace
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.core.cache import cache
from django.core.management import call_command
from django.db import connection
from django.test import TestCase, TransactionTestCase, override_settings

from apps.voting import vote_extraction
from apps.voting.hybrid_backlog import clean_backlog
from apps.voting.hybrid_matching import catalogue_match
from apps.voting.models import ChartShow, CleanedSong, CleanedSongTally, LearnedAlias, PendingNewSong, RawVote, SongAlias
from apps.voting.pipeline import process_vote, review_song
from apps.voting.services import VotingService

STATION = "radio_zimbabwe"


@override_settings(HYBRID_VOTE_MATCHING=True, AI_ALL_VOTES=True, ADAPTIVE_VOTE_LEARNING=True,
                   ALLOW_REPEAT_SONG=False, OPENAI_API_KEY="mock-only")
class HybridTests(TestCase):
    def setUp(self):
        self.enterContext(override_settings(CACHES={"default": {"BACKEND": "django.core.cache.backends.locmem.LocMemCache",
                                                               "LOCATION": self.id()}}))
        self.addCleanup(cache.clear)
        self.extract = self.enterContext(patch("apps.voting.vote_extraction.extract_vote",
                                              side_effect=lambda raw, station: tuple(raw.split(" - ", 1)) if " - " in raw else (None, raw)))
        self.choose = self.enterContext(patch("apps.voting.vote_extraction.choose_spelling", side_effect=lambda pairs: pairs[0]))

    def song(self, artist="Meridian", title="Bright Horizon"):
        return CleanedSong.objects.create(station=STATION, artist=artist, title=title, status="verified")

    def submit(self, listener, text, **kwargs):
        service = VotingService("telegram", listener, STATION, voter_fingerprint=kwargs.pop("fingerprint", ""))
        self.assertIn("Submission received", service.handle_incoming_text(text, **kwargs))
        vote = RawVote.objects.latest("pk")
        process_vote(vote)
        vote.refresh_from_db()
        return vote

    def test_live_and_backlog_use_same_fuzzy_and_cached_parse(self):
        song = self.song()
        phrase = "Meridien Bright Horizon"
        self.extract.side_effect = lambda _, station: ("Meridien", "Bright Horizon")
        first = self.submit("one", phrase)
        self.assertEqual(first.ai_status, "approved")
        VotingService("telegram", "two", STATION).handle_incoming_text(phrase)
        vote = RawVote.objects.latest("pk")
        RawVote.objects.filter(pk=vote.pk).update(ai_status="review")
        preview = clean_backlog(STATION)
        self.assertEqual(preview["due"], 1)
        summary = clean_backlog(STATION, apply=True, batch_size=1)
        self.assertEqual(summary["approved"], 1)
        self.assertEqual(summary["receipts_after"], 0)
        self.assertEqual(CleanedSongTally.objects.get(cleaned_song=song).count, 2)
        self.assertEqual(self.extract.call_count, 1)

    def test_unique_title_ambiguous_title_and_ties(self):
        self.song()
        self.assertEqual(self.submit("one", "Bright Horizon").ai_status, "approved")
        self.song("Second")
        for listener in ("two", "three", "four"):
            vote = self.submit(listener, "Bright Horizon")
            self.assertEqual(vote.hybrid_review.reason, "ambiguous_title_only")
        self.assertEqual(clean_backlog(STATION, apply=True)["due"], 0)
        self.choose.assert_not_called()
        self.assertFalse(PendingNewSong.objects.exclude(proposal=None).exists())

    def test_manual_merge_learns_exact_raw_across_live_and_review(self):
        target = self.song()
        vote = self.submit("original", "paper moons")
        placeholder = CleanedSong.objects.get(status="pending")
        review_song(STATION, get_user_model().objects.create_user("editor"), placeholder.pk, "merge", target.pk)
        self.assertEqual(LearnedAlias.objects.get(raw_key=vote.raw_input).recording, target)
        self.extract.reset_mock()
        self.assertEqual(self.submit("later", "PAPER MOONS").ai_status, "approved")
        self.extract.assert_not_called()

    def test_three_independent_listeners_with_spelling_variation(self):
        self.submit("a", "Mavuno - Mwedzi")
        self.submit("b", "Mavunoo - Mwedzi", fingerprint="shared")
        self.submit("also-b", "Mavuno - Mwedzi", fingerprint="shared")
        self.assertEqual(clean_backlog(STATION, apply=True)["receipts_after"], 3)
        self.choose.assert_not_called()
        self.submit("c", "Mavuno - Mwedzi")
        result = clean_backlog(STATION, apply=True)
        self.assertEqual(result["receipts_after"], 0)
        self.assertEqual(result["consensus_approved"], 3)
        self.assertEqual(result["consensus_duplicate"], 1)
        self.assertEqual(CleanedSong.objects.filter(status="verified").count(), 1)
        self.assertEqual(RawVote.objects.filter(ai_status="approved").count(), 3)
        self.assertEqual(RawVote.objects.filter(ai_status="duplicate").count(), 1)
        self.assertEqual(CleanedSongTally.objects.get().count, 3)
        clean_backlog(STATION, apply=True)
        self.choose.assert_called_once()

    def test_provider_failure_is_retryable_and_not_consensus(self):
        self.extract.side_effect = vote_extraction.ExtractionUnavailable
        self.song()
        self.assertEqual(self.submit("known", "Meridien - Bright Horizon").ai_status, "approved")
        vote = self.submit("one", "Paper - Moon")
        self.assertEqual(vote.hybrid_review.reason, "provider_retry")
        self.assertIsNone(vote.hybrid_review.proposal_id)
        self.assertIsNotNone(vote.hybrid_review.retry_after)

    def test_new_catalogue_evidence_wakes_held_vote_without_new_extraction(self):
        vote = self.submit("one", "Bright Horizon")
        clean_backlog(STATION, apply=True)
        self.song()
        self.assertEqual(clean_backlog(STATION, apply=True)["approved"], 1)
        self.extract.assert_called_once_with(vote.raw_input, station=STATION)

    def test_confirmed_spellings_bypass_provider_and_respect_locked_show(self):
        self.song("King Alpha Kadiki", "Yadeuka Yadeuka")
        for i, text in enumerate(("Kadiki_Yadeuka Yadeuka", "Yadeukayadeuka", "King Alfa - Yadeuka")):
            self.assertEqual(self.submit(str(i), text).ai_status, "approved")
        self.song("Godolude", "Isibindi Seliquor")
        show = ChartShow.objects.create(station=STATION, name="Selection", eligibility_enforced=True)
        self.assertEqual(self.submit("held", "Godolude Isibindi Se Liquor", chart_show=show).ai_status, "review")
        self.extract.assert_not_called()

    def test_title_only_hallucination_does_not_create_artist_evidence(self):
        self.extract.side_effect = lambda _, station: ("Imaginary Singer", "Silver Moon")
        vote = self.submit("one", "Silver Moon")
        self.assertIsNone(vote.hybrid_review.artist_name)
        self.assertIsNone(vote.hybrid_review.proposal_id)

    def test_declined_spelling_is_not_retried_without_new_evidence(self):
        self.choose.side_effect = lambda pairs: None
        for listener in ("a", "b", "c"):
            self.submit(listener, "Mavuno - Mwedzi")
        clean_backlog(STATION, apply=True)
        clean_backlog(STATION, apply=True)
        self.choose.assert_called_once()
        self.assertEqual(RawVote.objects.filter(ai_status="review").count(), 3)

    def test_metadata_only_preview_and_merge_without_creating_votes(self):
        self.song()
        pending = CleanedSong.objects.create(station=STATION, artist="Unknown Artist", title="Bright Horizon")
        call_command("clean_vote_backlog", stdout=StringIO())
        self.extract.assert_not_called()
        self.assertEqual(clean_backlog(STATION, apply=True)["metadata_merged"], 1)
        pending.refresh_from_db()
        self.assertEqual(pending.status, "rejected")
        self.assertFalse(RawVote.objects.exists())

    def test_cutoff_runner_up_and_version(self):
        song = self.song()
        with patch("apps.voting.hybrid_matching.pair_score", return_value=.85):
            self.assertIsNone(catalogue_match("Meridien", song.title, [song])[0])
        self.assertIsNone(catalogue_match(song.artist, song.title + " Live", [song])[0])
        other = self.song("Meridienn")
        self.assertEqual(catalogue_match("Meridien", song.title, [song, other])[1], "ambiguous_fuzzy_pair")

    def test_replay_breaks_close_scores_with_exact_title_and_literal_artist_typo(self):
        target = self.song()
        self.song("Meridienn", "Bright Horizone")
        VotingService("telegram", "one", STATION).handle_incoming_text("Meridien - Bright Horizon")
        vote = RawVote.objects.latest("pk")
        RawVote.objects.filter(pk=vote.pk).update(ai_status="review")
        PendingNewSong.objects.create(vote=vote, reason="ambiguous", catalogue_revision="old-matcher")
        summary = clean_backlog(STATION, apply=True)
        self.assertEqual(summary["approved_by_exact_field"], 1)
        self.assertEqual(summary["receipts_after"], 0)
        self.assertEqual(CleanedSongTally.objects.get(cleaned_song=target).count, 1)
        self.assertEqual(vote.matching_diagnostic.decision_reason, "fuzzy_exact_field")
        self.assertEqual(clean_backlog(STATION, apply=True)["due"], 0)

    def test_conflicting_exact_credits_stay_in_review(self):
        self.song()
        self.song("Meridien", "Bright Horizonn")
        vote = self.submit("one", "Meridian - Bright Horizonn")
        self.assertEqual(vote.ai_status, "review")
        self.assertEqual(vote.hybrid_review.reason, "ambiguous_fuzzy_pair")
        self.assertFalse(CleanedSongTally.objects.exists())

    def test_approved_catalogue_alias_can_veto_title_typo_tiebreak(self):
        target = self.song()
        other = self.song("Meridien", "Bright Horizone")
        phrase = "Meridian - Bright Horizonn"
        alias = SongAlias.objects.create(song=other, station=STATION, kind="full", value=phrase, is_approved=True)
        vote = self.submit("one", phrase)
        self.assertEqual(vote.ai_status, "review")
        self.assertEqual(vote.hybrid_review.reason, "conflicting_catalogue_alias")
        self.assertFalse(CleanedSongTally.objects.exists())
        alias.delete()
        self.assertEqual(clean_backlog(STATION, apply=True)["approved_by_exact_field"], 1)
        self.assertEqual(CleanedSongTally.objects.get(cleaned_song=target).count, 1)


@override_settings(OPENAI_API_KEY="mock-only")
class ParserTests(TestCase):
    def test_sdk_sends_raw_only_and_returns_nullable_entities(self):
        examples = [
            ("Kadiki Yadeuka Yadeuka", "King Alpha Kadiki", "Yadeuka Yadeuka"),
            ("Yadeuka Yadeuka", None, "Yadeuka Yadeuka"),
            ("King Alfa - Yadeuka", "King Alfa", "Yadeuka"),
        ]
        import json
        with patch("apps.voting.vote_extraction.client") as client:
            call = client.return_value.chat.completions.create
            for raw, artist, title in examples:
                message = SimpleNamespace(refusal=None, content=json.dumps({"artist_name": artist, "song_title": title}))
                call.return_value.choices = [SimpleNamespace(message=message, finish_reason="stop")]
                self.assertEqual(vote_extraction.extract_vote(raw), (artist, title))
                kwargs = call.call_args.kwargs
                self.assertEqual(json.loads(kwargs["messages"][1]["content"]), raw)
                self.assertTrue(kwargs["response_format"]["json_schema"]["strict"])
            message.content = '{"artist_name": 123, "song_title": "Example"}'
            with self.assertRaises(vote_extraction.ExtractionUnavailable):
                vote_extraction.extract_vote("example")


# Production uses separate PostgreSQL connections for bounded parallel extraction.
# TransactionTestCase lets those connections see committed setup rows.
@skipUnless(connection.vendor == "postgresql", "PostgreSQL parallel backlog path")
@override_settings(HYBRID_VOTE_MATCHING=True, AI_ALL_VOTES=True, ADAPTIVE_VOTE_LEARNING=True)
class ParallelBacklogTests(TransactionTestCase):
    def test_four_concurrent_parses_apply_eight_votes_once(self):
        from apps.accounts.models import BroadcastStation
        BroadcastStation.objects.get_or_create(slug=STATION, defaults={"name": STATION, "is_active": True})
        gate = Barrier(4)
        for n in range(4):
            artist, title = f"Artist {n}", f"Song {n}"
            CleanedSong.objects.create(station=STATION, artist=artist, title=title, status="verified")
            for user in ("left", "right"):
                VotingService("telegram", f"{user}{n}").handle_incoming_text(f"{artist} - {title}")
        RawVote.objects.update(ai_status="review")

        def parse(raw, station):
            gate.wait(timeout=5)
            return tuple(raw.split(" - "))

        with patch("apps.voting.vote_extraction.extract_vote", side_effect=parse) as extract:
            result = clean_backlog(STATION, apply=True)
            self.assertEqual(result["approved"], 8)
            self.assertEqual(result["receipts_after"], 0)
            self.assertEqual(extract.call_count, 4)
            self.assertEqual(clean_backlog(STATION, apply=True)["due"], 0)


@override_settings(HYBRID_VOTE_MATCHING=True, AI_ALL_VOTES=True, ADAPTIVE_VOTE_LEARNING=True)
class StationBacklogTests(TestCase):
    def test_locked_shortlist_disambiguates_title_only_for_the_receiving_show(self):
        from apps.voting.models import EditionCandidate, EligibleEdition, MatchKeyMapping
        from django.utils import timezone

        station = "khulumani_fm"
        show = ChartShow.objects.create(station=station, name="Chart", eligibility_enforced=True)
        day = timezone.localdate()
        edition = EligibleEdition.objects.create(station=station, chart_show=show, chart_date=day,
                                                 voting_start=day, voting_end=day, status="locked")
        songs = [CleanedSong.objects.create(station=station, artist=a, title="Eastern Sky", status="verified")
                 for a in ("First Artist", "Second Artist")]
        VotingService("telegram", "one", station).handle_incoming_text("Eastern Sky", chart_show=show)
        RawVote.objects.filter(station=station).update(ai_status="review")
        with patch("apps.voting.vote_extraction.extract_vote", return_value=(None, "Eastern Sky")) as parser:
            self.assertEqual(clean_backlog(station, apply=True)["receipts_after"], 1)
            EditionCandidate.objects.create(edition=edition, song=songs[1])
            self.assertEqual(clean_backlog(station, apply=True)["approved"], 1)
            parser.assert_called_once()
        self.assertEqual(MatchKeyMapping.objects.get(station=station).cleaned_song, songs[1])
