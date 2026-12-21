import unittest
from apps.voting.held_song_match import SongIndex


class HeldSongMatchTests(unittest.TestCase):
    def setUp(self):
        self.index = SongIndex([(1, "Taruvinga Manjokota", "Mudododo"),
                                (2, "Calvin Dowe", "Hatina Nharo"),
                                (3, "Other Artist", "Hatina Nharo")])

    def test_missing_letters_and_delimiter(self):
        result = self.index.suggest("R Zim 50 Taruvnga Manjkota Mudoddo")
        self.assertEqual(result["song_id"], 1)
        self.assertTrue(result["ready"])

    def test_code_free_and_ambiguous_titles_remain_held(self):
        self.assertFalse(self.index.suggest("Mudododo")["ready"])
        result = self.index.suggest("RZIM50 Hatina Nharo")
        self.assertFalse(result["ready"])
        self.assertTrue(result["alternatives"])

    def test_unique_title_and_joined_code(self):
        self.assertTrue(self.index.suggest("RZIM50Mudododo")["ready"])

    def test_other_programme_and_recording_versions(self):
        for message in ("GP20 Mudododo", "RZIM50 Mudododo live", "RZIM50 not Mudododo"):
            result = self.index.suggest(message)
            self.assertFalse(result and result["ready"])


class HeldBallotNarrativeTests(unittest.TestCase):
    def test_explicit_voting_phrase_and_transposed_letters(self):
        index = SongIndex([(5, "Grace Wave", "Makanaka Mwari")])
        result = index.suggest("R Zim 50 I vote for Grace Wave Makanak Mwari")
        self.assertTrue(result["ready"])

    def test_unrelated_message_and_two_song_ballot_do_not_auto_route(self):
        index = SongIndex([(5, "Grace Wave", "Makanaka Mwari"), (6, "Ray Bopoto", "Favour")])
        for message in ("Please help me find my brother", "RZIM50 Makanaka Mwari # Ray Bopoto Favour"):
            result = index.suggest(message)
            self.assertFalse(result and result["ready"])

    def test_conversational_mention_is_only_a_suggestion(self):
        index = SongIndex([(5, "Test Singer", "Mountain Road")])
        result = index.suggest("Rzim 50 hello friends please play Mountain Road by Test Singer for my brother")
        self.assertEqual(result["song_id"], 5)
        self.assertFalse(result["ready"])
