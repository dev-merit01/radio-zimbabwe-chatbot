from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.test import TestCase, override_settings
from django.utils import timezone

from apps.accounts.models import StaffAccess
from apps.charts.show_rankings import counts_for_show
from apps.voting.ballot_learning import decision_for
from apps.voting.hybrid_matching import resolve_vote
from apps.voting.models import BallotDecision, ChartShow, CleanedSong, RawVote, User
from apps.voting.pipeline import process_vote


@override_settings(AI_ALL_VOTES=True, ADAPTIVE_VOTE_LEARNING=True, HYBRID_VOTE_MATCHING=True,
                   ALLOW_REPEAT_SONG=False, SECURE_SSL_REDIRECT=False)
class BallotLearningTests(TestCase):
    def setUp(self):
        self.station = "national_fm"
        self.show = ChartShow.objects.create(station=self.station, name="Listener requests", eligibility_enforced=False)
        self.actor = get_user_model().objects.create_user("reviewer")
        StaffAccess.objects.create(user=self.actor, role="station_admin").stations.set([self.station])
        self.client.force_login(self.actor)
        self.target = CleanedSong.objects.create(station=self.station, artist="Band", title="Morning",
                                                 canonical_name="Band - Morning", status="verified")

    def receipt(self, text, listener, *, status="awaiting", show=None):
        person, _ = User.objects.get_or_create(station=self.station, channel="manual", user_ref=listener)
        return RawVote.objects.create(station=self.station, chart_show=show or self.show, user=person,
                                      raw_input=text, match_key=text.casefold(), vote_date=timezone.localdate(),
                                      ai_status=status)

    def review(self, vote, action, target=None):
        path = "merge" if action == "merge" else "review"
        result = self.client.post(f"/api/votes/{vote.pk}/{path}", {"action": action, "target_song_id": target},
                                  content_type="application/json", HTTP_X_AIRVOTE_STATION=self.station)
        self.assertEqual(result.status_code, 200, result.content)

    def test_rejection_reused_on_exact_and_near_repeats_and_latest_correction_wins(self):
        original = self.receipt("Artist - Sunshine", "first", status="review")
        self.review(original, "reject")
        with patch("apps.voting.vote_extraction.extract_vote", side_effect=AssertionError):
            for i, text in enumerate(("ARTIST – SUNSHINE!", "Artist - Sunshinne")):
                repeat = self.receipt(text, str(i))
                process_vote(repeat)
                process_vote(repeat)
                repeat.refresh_from_db()
                self.assertEqual(repeat.ai_status, "rejected")
            self.review(original, "verify", self.target.pk)
            corrected = self.receipt("Artist - Sunshnie", "another")
            process_vote(corrected)
            process_vote(corrected)
            corrected.refresh_from_db()
            self.assertEqual(corrected.ai_status, "approved")
            duplicate = self.receipt("Artist - Sunshine", "another")
            process_vote(duplicate)
            duplicate.refresh_from_db()
            self.assertEqual(duplicate.ai_status, "duplicate")
        self.assertEqual(counts_for_show(self.show, original.vote_date, original.vote_date), {self.target.pk: 2})
        self.assertEqual(BallotDecision.objects.count(), 1)

    def test_merge_applied_in_live_modes_and_backlog_but_respects_show_and_eligibility(self):
        original = self.receipt("Meridian - Dawning", "one", status="review")
        self.review(original, "merge", self.target.pk)
        for ai, adaptive, hybrid in [(True, False, False), (True, True, False), (False, False, False)]:
            with self.settings(AI_ALL_VOTES=ai, ADAPTIVE_VOTE_LEARNING=adaptive, HYBRID_VOTE_MATCHING=hybrid):
                row = self.receipt("Meriddian - Dawning", str((ai, adaptive)), status="awaiting" if ai else "legacy")
                process_vote(row)
                row.refresh_from_db()
                self.assertEqual(row.ai_status, "approved")
        queued = self.receipt("Meridian - Dawnning", "queued", status="review")
        self.assertEqual(resolve_vote(queued), "approved")
        other_show = ChartShow.objects.create(station=self.station, name="Other show")
        other = self.receipt(original.raw_input, "other", show=other_show)
        self.assertEqual(decision_for(other), (None, ""))
        self.show.eligibility_enforced = True
        self.show.save()
        blocked = self.receipt(original.raw_input, "ineligible")
        process_vote(blocked)
        blocked.refresh_from_db()
        self.assertEqual(blocked.ai_status, "review")

    def test_distinct_tracks_and_conflicting_nearby_decisions_stay_separate(self):
        self.review(self.receipt("Artist - Morning", "one"), "reject")
        for text in ("Artist - Morning Live", "Artist - Morning 2", "Another - Morning"):
            self.assertEqual(decision_for(self.receipt(text, text)), (None, ""))
        self.review(self.receipt("Artist - Mornins", "two"), "merge", self.target.pk)
        conflict = self.receipt("Artist - Morninx", "three")
        process_vote(conflict)
        conflict.refresh_from_db()
        self.assertEqual(conflict.ai_status, "review")
        self.assertFalse(conflict.hybrid_review.proposal_id)

    def test_pending_group_rejection_is_learned_and_reverification_supersedes_it(self):
        from apps.voting.models import MatchKeyMapping
        from apps.voting.pipeline import review_song

        self.target.status = "pending"
        self.target.save()
        original = self.receipt("Band - Mystical", "one", status="review")
        MatchKeyMapping.objects.create(station=self.station, match_key=original.match_key, cleaned_song=self.target)
        review_song(self.station, self.actor, self.target.pk, "rejected")
        original.refresh_from_db()
        self.assertEqual(original.ai_status, "rejected")
        repeat = self.receipt("Band - Mysttical", "two")
        process_vote(repeat)
        repeat.refresh_from_db()
        self.assertEqual(repeat.ai_status, "rejected")
        review_song(self.station, self.actor, self.target.pk, "verified")
        accepted = self.receipt("Band - Mystical", "three")
        process_vote(accepted)
        accepted.refresh_from_db()
        self.assertEqual(accepted.ai_status, "approved")

    def test_legacy_tallies_preserved_when_reused_and_retried(self):
        from apps.charts.routing import legacy_show
        from apps.voting.models import CleanedSongTally, RawSongTally

        show = legacy_show(self.station)
        def add(text, person):
            vote = self.receipt(text, person, show=show)
            RawSongTally.objects.create(station=self.station, date=vote.vote_date, match_key=vote.match_key, count=1)
            return vote

        original = add("Band - Sunrise", "one")
        self.review(original, "verify", self.target.pk)
        repeat = add("Band - Sunrrise", "two")
        process_vote(repeat)
        process_vote(repeat)
        self.assertEqual(CleanedSongTally.objects.get(cleaned_song=self.target).count, 2)
        self.review(original, "reject")
        reject = add("Band - Sunnrise", "three")
        process_vote(reject)
        self.assertEqual(CleanedSongTally.objects.get(cleaned_song=self.target).count, 1)
