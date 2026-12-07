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
