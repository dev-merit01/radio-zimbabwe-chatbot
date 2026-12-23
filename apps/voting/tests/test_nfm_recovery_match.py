import unittest

from apps.voting.nfm_recovery_match import RecoveryIndex


class NfmRecoveryMatchTests(unittest.TestCase):
    def setUp(self):
        self.index = RecoveryIndex([
            (1, "Taruvinga Manjokota", "Mudododo"),
            (2, "Mark Ngwazi", "Sei Zvichidaro"),
            (3, "Simon Mutambi", "Tumazano"),
            (4, "Jnr Spragga", "Daka"),
            (5, "Jnr Spragga", "Dinga"),
            (6, "Mathias Mhere feat. Pastor Matende", "Bvunza Mweya"),
            (7, "Another Artist", "Home"),
            (8, "Third Artist", "Home"),
        ], [(1,"artist","Sugar Sugar")])

    def matches(self, text):
        return [pk for pk,_,_ in self.index.extract(text)[0]]

    def test_typo_multiple_songs_and_missing_code(self):
        self.assertEqual(self.matches("Sugar Sugar Mudododo, Mark Ngwazi Sei Zvirikudaro; Simon Mutambi Tumazano"), [1,2,3])

    def test_unseparated_songs(self):
        self.assertEqual(self.matches("Sugar Sugar Mudododo Mark Ngwazi Sei Zvichidaro"), [1,2])

    def test_distinct_and_repeated_songs(self):
        self.assertEqual(self.matches("NFM50 Daka; Dinga; Daka"), [4,5])

    def test_uncertainty_is_not_a_vote(self):
        for text in ("Home","No Daka","Thanks for the programme","Daka live"):
            self.assertEqual(self.matches(text), [], text)

    def test_partial_recovery(self):
        matches, unresolved = self.index.extract("NFM50 Mudododo; unknown nonsense")
        self.assertEqual([pk for pk,_,_ in matches], [1])
        self.assertEqual(unresolved, 1)

    def test_feature_credit_omitted_and_misspelled(self):
        self.assertEqual(self.matches("Mathius Mhere Bvunza Mweya"), [6])

    def test_local_language_and_conjunction(self):
        self.assertEqual(self.matches("ndiri kuvhotera Mudododo uye Tumazano"), [1,3])
        self.assertEqual(self.matches("ngiyavotela Daka"), [4])
        self.assertEqual(self.matches("Mark Sei Zvichidaro"), [2])
        self.assertEqual(self.matches("Daka and nonsense"), [])
        self.assertEqual(self.matches("Home"), [])

    def test_phonetic_variant_requires_unique_title(self):
        index = RecoveryIndex([(10, "Example Artist", "Nhepfutepfu")])
        self.assertEqual(index.extract("Nhefutefu")[0][0][0], 10)
        ambiguous = RecoveryIndex([(10, "Artist A", "Nhepfutepfu"), (11, "Artist B", "Nhefutefu")])
        self.assertEqual(ambiguous.extract("Nhephutefuu")[0], [])
