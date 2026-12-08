from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from unittest import skipUnless
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.core.cache import cache
from django.db import close_old_connections, connection, connections
from django.test import TestCase, TransactionTestCase, override_settings

from apps.charts.show_rankings import counts_for_show
from apps.voting.adaptive_learning import apply_learned_vote, revisit_review_queue
from apps.voting.models import (
    ChartShow, CleanedSong, CleanedSongTally, EditionCandidate, EligibleEdition,
    MatchKeyMapping, RawVote, ReviewAudit, SongAlias, WeeklyChart,
)
from apps.voting.pipeline import process_vote, review_song
from apps.voting.services import VotingService


class ReviewFixtures:
    phrase = "Meridian - Brigt Horizon"

    def setUp(self):
        super().setUp()
        self.actor = get_user_model().objects.create_user("reviewer")
        self.song = CleanedSong.objects.create(
            station="radio_zimbabwe", artist="Meridian", title="Bright Horizon", status="verified",
        )
        self.show = ChartShow.objects.create(station="national_fm", name="New music")
        self.addCleanup(cache.delete_many, ["airvote:adaptive:tick", "airvote:adaptive:page"])

    def submit(self, identity, text=None, show=None, channel="telegram", fingerprint=""):
        station = show.station if show else "radio_zimbabwe"
        service = VotingService(channel, identity, station, voter_fingerprint=fingerprint)
        reply = service.handle_incoming_text(text or self.phrase, chart_show=show)
        self.assertIn("Submission received", reply)
        return RawVote.objects.filter(station=station, user__user_ref=identity).latest("pk")

    def send_to_review(self, vote):
        # Reproduce historical rows that the old AI-first worker deferred.
        with self.settings(ADAPTIVE_VOTE_LEARNING=False), patch(
            "apps.voting.ai.match_vote_with_llm", return_value={"matched": False},
        ):
            process_vote(vote)
        vote.refresh_from_db()
        self.assertEqual(vote.ai_status, "review")
        return MatchKeyMapping.objects.get(station=vote.station, match_key=vote.match_key)

    def teach(self):
        raw = self.submit("original")
        pending = self.send_to_review(raw).cleaned_song
        review_song(raw.station, self.actor, pending.pk, "merge", self.song.pk)
        return raw


@override_settings(AI_ALL_VOTES=True, ADAPTIVE_VOTE_LEARNING=True, ALLOW_REPEAT_SONG=False)
class AdaptiveLearningTests(ReviewFixtures, TestCase):
    def test_merge_resolves_sister_station_queue_and_new_ballot_once(self):
        stranded = self.submit("stranded", show=self.show)
        self.send_to_review(stranded)
        original = self.teach()
        live = self.submit("new", text=self.phrase.upper(), show=self.show)
        with patch("apps.voting.ai.match_vote_with_llm", side_effect=AssertionError):
            revisit_review_queue()
            revisit_review_queue()
            process_vote(live)
            process_vote(live)
        stranded.refresh_from_db()
        self.assertEqual(stranded.ai_status, "approved")
        self.assertEqual(counts_for_show(self.show, live.vote_date, live.vote_date), {self.song.pk: 2})
        self.assertEqual(CleanedSongTally.objects.get(station=original.station, cleaned_song=self.song).count, 1)
        self.assertFalse(CleanedSongTally.objects.filter(station=self.show.station).exists())
        self.assertEqual(live.matching_diagnostic.verification_method, "human_confirmed")
        self.assertEqual(live.matching_diagnostic.api_status, "not_called")

    def test_assisted_review_needs_exact_expression_and_prior_show_count(self):
        original = self.teach()
        alias = SongAlias.objects.get(song=self.song, kind="full")
        alias.source = "catalogue_history"
        alias.save(update_fields=["source"])
        elsewhere = self.submit("elsewhere", show=self.show)
        self.assertFalse(apply_learned_vote(elsewhere, "awaiting"))
        original.refresh_from_db()
        self.assertEqual(original.ai_status, "approved")
        same = self.submit("same")
        self.assertTrue(apply_learned_vote(same, "awaiting"))
        self.assertEqual(same.matching_diagnostic.verification_method, "catalogue_history")
        changed = self.submit("changed", "Meridian  -  Brigt Horizon")
        self.assertFalse(apply_learned_vote(changed, "awaiting"))
        competitor = CleanedSong.objects.create(station=self.song.station, artist="Second",
                                               title="Different", status="verified")
        MatchKeyMapping.objects.filter(station=original.station, match_key=original.match_key).update(
            cleaned_song=competitor)
        conflict = self.submit("conflict")
        self.assertFalse(apply_learned_vote(conflict, "awaiting"))

    def test_owner_confirmed_title_credits_only_local_copy_and_rejects_conflicts(self):
        local = CleanedSong.objects.create(station=self.show.station, artist=self.song.artist,
                                           title=self.song.title, status="verified")
        for song in (self.song, local):
            SongAlias.objects.create(station=song.station, song=song, kind="full",
                                     value=song.title, source="confirmed_recording", is_approved=True,
                                     reviewed_identity={"artist": song.artist, "title": song.title,
                                                        "submission": ["", "bright horizon"]})
        vote = self.submit("title-only", text=local.title.upper(), show=self.show)
        with patch("apps.voting.ai.match_vote_with_llm", side_effect=AssertionError):
            process_vote(vote)
            process_vote(vote)
        self.assertEqual(counts_for_show(self.show, vote.vote_date, vote.vote_date), {local.pk: 1})
        other = CleanedSong.objects.create(station="classic_263", artist="Rival", title="Other",
                                           status="verified")
        SongAlias.objects.create(station=other.station, song=other, kind="full",
                                 value=local.title, is_approved=True)
        conflict = self.submit("conflicting-alias", text=local.title, show=self.show)
        process_vote(conflict)
        conflict.refresh_from_db()
        self.assertEqual(conflict.ai_status, "review")

    def test_each_station_credits_only_its_own_chart(self):
        self.teach()
        stations = ("radio_zimbabwe", "national_fm", "power_fm", "classic_263",
                    "central_radio", "khulumani_fm", "luzibo_radio")
        with patch("apps.voting.ai.match_vote_with_llm", side_effect=AssertionError):
            for n, station in enumerate(stations, 1):
                show = ChartShow.objects.create(station=station, name="Voting test")
                for i in range(n):
                    vote = self.submit(f"listener-{i}", show=show)
                    process_vote(vote)
                    process_vote(vote)
                with self.subTest(station=station):
                    self.assertEqual(counts_for_show(show, vote.vote_date, vote.vote_date),
                                     {self.song.pk: n})

    def test_ambiguous_alias_and_changed_recording_version_stay_in_review(self):
        self.teach()
        other = CleanedSong.objects.create(station="power_fm", artist="Rival", title="Other", status="verified")
        alias = SongAlias.objects.create(station=other.station, song=other, kind="full",
                                        value=self.phrase, is_approved=True)
        vote = self.submit("ambiguous", show=self.show)
        with patch("apps.voting.ai.match_vote_with_llm", side_effect=AssertionError):
            process_vote(vote)
        vote.refresh_from_db()
        self.assertEqual(vote.ai_status, "review")
        alias.delete()
        learned = SongAlias.objects.get(song=self.song)
        version = self.phrase + " Live"
        learned.value = version
        learned.reviewed_identity["submission"][1] += " live"
        learned.save()
        variant = self.submit("alternate", version, self.show)
        self.assertFalse(apply_learned_vote(variant, "awaiting"))

    def test_title_only_sms_spelling_stops_when_another_artist_records_the_title(self):
        phrase = "Brigt Horizon"
        raw = self.submit("original-sms", phrase, channel="sms")
        pending = self.send_to_review(raw).cleaned_song
        review_song(raw.station, self.actor, pending.pk, "merge", self.song.pk)
        accepted = self.submit("listener-sms", phrase, self.show, "sms")
        with patch("apps.voting.ai.match_vote_with_llm", side_effect=AssertionError):
            process_vote(accepted)
            CleanedSong.objects.create(station="power_fm", artist="Second Artist",
                                       title=self.song.title, status="verified")
            ambiguous = self.submit("later-sms", phrase, self.show, "sms")
            process_vote(ambiguous)
        ambiguous.refresh_from_db()
        self.assertEqual(ambiguous.ai_status, "review")
        self.assertEqual(counts_for_show(self.show, accepted.vote_date, accepted.vote_date), {self.song.pk: 1})

    def test_freeform_saka_live_and_replay_count_listeners(self):
        song = CleanedSong.objects.create(station=self.show.station, artist="Jnr Spragga",
                                         title="Saka", status="verified")
        first = self.submit("listener", "4 Junior Spraga Saka", self.show)
        repeated = self.submit("listener", "Saka_Junior Spraga", self.show)
        self.send_to_review(first)
        with patch("apps.voting.ai.match_vote_with_llm", side_effect=AssertionError):
            self.assertTrue(apply_learned_vote(first, "review"))
            process_vote(repeated)
            for i, phrase in enumerate(("Artist Jnr Spragga Saka", "Saka by Junior Spraga",
                                        "vote for Saka", "Saka")):
                process_vote(self.submit(f"another-{i}", phrase, self.show))
            process_vote(repeated)
        repeated.refresh_from_db()
        self.assertEqual(repeated.ai_status, "duplicate")
        self.assertEqual(counts_for_show(self.show, first.vote_date, first.vote_date), {song.pk: 5})

    def test_distinctive_typo_and_competing_titles(self):
        song = CleanedSong.objects.create(station=self.show.station, artist="Sugar Sugar",
                                         title="Mudododo", status="verified")
        with patch("apps.voting.ai.match_vote_with_llm", side_effect=AssertionError):
            vote = self.submit("title-typo", "vote for mudoddo", self.show)
            process_vote(vote)
            self.assertEqual(vote.matching_diagnostic.matched_song_id, song.pk)
            other = CleanedSong.objects.create(station=self.show.station, artist="Another",
                                               title="Mudododo", status="verified")
            amb = self.submit("ambiguous", "Mudododo", self.show)
            process_vote(amb)
            amb.refresh_from_db()
            self.assertEqual(amb.ai_status, "review")
            self.show.eligibility_enforced = True
            self.show.save()
            ed = EligibleEdition.objects.create(station=self.show.station, chart_show=self.show,
                chart_date=amb.vote_date, status="locked", voting_start=amb.vote_date, voting_end=amb.vote_date)
            EditionCandidate.objects.create(edition=ed, song=other)
            self.assertTrue(apply_learned_vote(amb, "review"))
            self.assertEqual(amb.matching_diagnostic.matched_song_id, other.pk)

    def test_numbered_artist_reading_competes_with_literal_numeric_title(self):
        CleanedSong.objects.create(station=self.show.station, artist="Junior Spraga", title="Saka", status="verified")
        CleanedSong.objects.create(station=self.show.station, artist="Rival", title="4 Junior Spraga Saka", status="verified")
        with patch("apps.voting.ai.match_vote_with_llm", side_effect=AssertionError):
            vote = self.submit("numbered", "4 Junior Spraga Saka", self.show)
            process_vote(vote)
        self.assertEqual(vote.matching_diagnostic.decision_reason, "ambiguous_catalogue_reading")

    def test_queue_preview_and_repeat_apply(self):
        from io import StringIO
        from django.core.management import call_command

        song = CleanedSong.objects.create(station="radio_zimbabwe", artist="Jnr Spragga",
                                         title="Saka", status="verified")
        first = self.submit("same", "4 Junior Spraga Saka")
        second = self.submit("same", "Saka by Junior Spraga")
        self.send_to_review(first)
        self.send_to_review(second)
        output = StringIO()
        call_command("resolve_freeform_votes", stdout=output)
        self.assertIn("'approved': 1, 'duplicate': 1", output.getvalue())
        self.assertEqual(RawVote.objects.filter(ai_status="review").count(), 2)
        for _ in range(2):
            call_command("resolve_freeform_votes", apply=True, once=True, stdout=output)
        self.assertEqual(CleanedSongTally.objects.get(cleaned_song=song).count, 1)
        self.assertFalse(RawVote.objects.filter(ai_status="review").exists())

    def test_queue_rotates_past_unmatchable_votes(self):
        # More than one page of unrelated review records must not starve a later match.
        for i in range(12):
            vote = self.submit(f"other-{i}", f"Unfamiliar - Track {i}", self.show)
            self.send_to_review(vote)
        stranded = self.submit("stranded", show=self.show)
        self.send_to_review(stranded)
        self.teach()
        revisit_review_queue()
        stranded.refresh_from_db()
        self.assertEqual(stranded.ai_status, "review")
        cache.delete("airvote:adaptive:tick")
        revisit_review_queue()
        stranded.refresh_from_db()
        self.assertEqual(stranded.ai_status, "approved")

    def test_two_channels_and_different_spellings_count_once(self):
        self.teach()
        # Both are admitted before either station mapping is known.
        first = self.submit("sms-user", self.phrase, self.show, "sms", "same-person")
        other = self.submit("wa-user", self.song.canonical_name, self.show, "whatsapp", "same-person")
        process_vote(first)
        with patch("apps.voting.ai.match_vote_with_llm", return_value={
                "matched": True, "matched_song_id": self.song.pk, "confidence": "high"}):
            process_vote(other)
        other.refresh_from_db()
        self.assertEqual(other.ai_status, "duplicate")
        self.assertEqual(counts_for_show(self.show, first.vote_date, first.vote_date), {self.song.pk: 1})

    def test_group_review_cannot_reapprove_a_cross_channel_duplicate(self):
        self.teach()
        first = self.submit("sms-user", self.phrase, self.show, "sms", "same-listener")
        other = self.submit("wa-user", self.song.canonical_name, self.show, "whatsapp", "same-listener")
        process_vote(first)
        placeholder = self.send_to_review(other).cleaned_song
        review_song(self.show.station, self.actor, placeholder.pk, "merge", self.song.pk)
        other.refresh_from_db()
        self.assertEqual(other.ai_status, "duplicate")
        self.assertEqual(counts_for_show(self.show, first.vote_date, first.vote_date), {self.song.pk: 1})

    def test_archived_ineligible_or_conflicting_votes_stay_in_review(self):
        self.teach()
        vote = self.submit("next", show=self.show)
        self.show.eligibility_enforced = True
        self.show.save()
        process_vote(vote)
        vote.refresh_from_db()
        self.assertEqual(vote.ai_status, "review")
        edition = EligibleEdition.objects.create(
            station=self.show.station, chart_show=self.show, chart_date=vote.vote_date,
            status="locked", voting_start=vote.vote_date, voting_end=vote.vote_date,
        )
        EditionCandidate.objects.create(edition=edition, song=self.song)
        archive = WeeklyChart.objects.create(
            station=self.show.station, chart_show=self.show, week_start=vote.vote_date,
            week_end=vote.vote_date, week_number=1, year=2026, is_finalized=True, total_votes=43,
        )
        self.assertFalse(apply_learned_vote(vote, "review"))
        archive.refresh_from_db()
        self.assertEqual(archive.total_votes, 43)
        archive.delete()
        competitor = CleanedSong.objects.create(station="power_fm", artist="Meridian",
                                               title="Brigt Horizon", status="verified")
        self.assertFalse(apply_learned_vote(vote, "review"))
        competitor.delete()
        self.assertTrue(apply_learned_vote(vote, "review"))

    def test_unconfirmed_aliases_and_unrelated_broadcasters_have_no_authority(self):
        self.teach()
        vote = self.submit("waiting", show=self.show)
        vote.station = "independent"
        self.assertIsNone(apply_learned_vote(vote, "awaiting"))
        vote.refresh_from_db()
        with self.settings(ADAPTIVE_VOTE_LEARNING=False):
            self.assertIsNone(apply_learned_vote(vote, "awaiting"))
        alias = SongAlias.objects.get(song=self.song)
        alias.reviewed_identity = None
        alias.save()
        self.assertIsNone(apply_learned_vote(vote, "awaiting"))

    def test_pending_edit_requires_verification_and_later_renames_expire(self):
        vote = self.submit("original")
        pending = self.send_to_review(vote).cleaned_song
        review_song(vote.station, self.actor, pending.pk, "edit", artist="Meridian", title="New Horizon")
        self.assertFalse(SongAlias.objects.filter(reviewed_identity__isnull=False).exists())
        review_song(vote.station, self.actor, pending.pk, "verified")
        self.assertTrue(SongAlias.objects.filter(song=pending, reviewed_identity__isnull=False).exists())
        other = self.submit("sister", show=self.show)
        CleanedSong.objects.filter(pk=pending.pk).update(title="Changed identity")
        self.assertFalse(apply_learned_vote(other, "awaiting"))

    def test_queue_resolves_full_catalogue_readings_without_learning_alias(self):
        for i, text in enumerate(("Meridian - Bright Horizon", "Bright Horizon - Meridian",
                                  "Meridian Bright Horizon", "Bright Horizon Meridian",
                                  "Meridian_Bright Horizon")):
            vote = self.submit(f"listener-{i}", text, self.show)
            self.send_to_review(vote)
            with patch("apps.voting.ai.match_vote_with_llm", side_effect=AssertionError):
                self.assertTrue(apply_learned_vote(vote, "review"))
            self.assertEqual(vote.matching_diagnostic.verification_method, "verified_catalogue")
        self.assertFalse(SongAlias.objects.filter(reviewed_identity__isnull=False).exists())

    def test_literal_queue_protects_competing_readings_and_rejections(self):
        vote = self.submit("listener", "Meridian Bright Horizon", self.show)
        pending = self.send_to_review(vote).cleaned_song
        conflict = CleanedSong.objects.create(station="power_fm", artist="Another",
                                              title="Meridian Bright Horizon", status="verified")
        self.assertFalse(apply_learned_vote(vote, "review"))
        conflict.delete()
        pending.status = "rejected"
        pending.save()
        self.assertFalse(apply_learned_vote(vote, "review"))

    def test_literal_queue_honours_duplicate_across_verified_station_copies(self):
        first = self.submit("sms-user", "Bright Horizon - Meridian", self.show, "sms", "one-listener")
        self.send_to_review(first)
        self.assertTrue(apply_learned_vote(first, "review"))
        CleanedSong.objects.create(station=self.show.station, artist=self.song.artist,
                                   title=self.song.title, status="verified")
        other = self.submit("wa-user", "Bright Horizon Meridian", self.show, "whatsapp", "one-listener")
        self.send_to_review(other)
        self.assertFalse(apply_learned_vote(other, "review"))
        independent = self.submit("another-listener", "Meridian Bright Horizon", self.show)
        self.send_to_review(independent)
        self.assertFalse(apply_learned_vote(independent, "review"))
        self.assertEqual(counts_for_show(self.show, first.vote_date, first.vote_date),
                         {self.song.pk: 1})

    def test_edit_of_verified_record_learns_only_reviewed_submissions(self):
        vote = self.submit("first", self.song.canonical_name)
        other = self.submit("second")
        mapping = self.send_to_review(vote)
        mapping.cleaned_song = self.song
        mapping.save()
        review_song(vote.station, self.actor, self.song.pk, "edit", artist="Meridian", title="Brighter Horizon")
        self.assertTrue(apply_learned_vote(vote, "review"))
        other.refresh_from_db()
        self.assertEqual(other.ai_status, "awaiting")


@skipUnless(connection.vendor == "postgresql", "Requires real row locks")
@override_settings(AI_ALL_VOTES=True, ADAPTIVE_VOTE_LEARNING=True, ALLOW_REPEAT_SONG=False)
class ConcurrentAdaptiveLearningTests(ReviewFixtures, TransactionTestCase):
    def setUp(self):
        from apps.accounts.models import BroadcastStation
        for slug in ("radio_zimbabwe", "national_fm"):
            BroadcastStation.objects.get_or_create(slug=slug, defaults={"name": slug, "is_active": True})
        super().setUp()

    def test_two_matching_workers_approve_one_vote_once(self):
        self.teach()
        # Use the same station. TransactionTestCase can flush seeded station associations.
        vote = self.submit("concurrent")
        barrier = Barrier(2)

        def run():
            close_old_connections()
            try:
                submission = RawVote.objects.get(pk=vote.pk)
                barrier.wait(timeout=10)
                return apply_learned_vote(submission, "awaiting")
            finally:
                connections.close_all()

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = [pool.submit(run) for _ in range(2)]
            self.assertEqual([future.result(timeout=20) for future in results], [True, True])
        self.assertEqual(ReviewAudit.objects.filter(details__vote_id=vote.pk, details__method="human_confirmed").count(), 1)
        self.assertEqual(CleanedSongTally.objects.get(cleaned_song=self.song).count, 2)
