from types import SimpleNamespace
from unittest import TestCase
from apps.charts.custom_countdown import build_countdown, select_pins


def song(pk, title, artist="Artist"):
    return SimpleNamespace(pk=pk, title=title, artist=artist)


class CustomCountdownTests(TestCase):
    def test_pinned_first_22_with_vote_sorted_tail_and_no_duplicates(self):
        raw = [(song(i, f"Song {i}"), 101-i) for i in range(1, 71)]
        # An alias must not receive a second chart position.
        raw.append((song(100, "SONG 3", "artist"), 1))
        titles = [f"Song {i}" for i in range(40, 62)]
        pins = select_pins(raw, titles)
        custom = build_countdown(raw, {"pins": pins, "multiplier": 3}, 50)
        rows = custom["rows"]
        self.assertEqual([r["title"] for r in rows[:22]], titles)
        self.assertEqual([r["title"] for r in rows[22:]], [f"Song {i}" for i in range(1, 29)])
        self.assertEqual(len({r["title"].casefold() for r in rows}), 50)
        self.assertEqual(rows[0]["points"], 183)
        self.assertEqual(rows[22]["points"], 300)
        self.assertEqual(raw[0][1], 100)

    def test_ambiguous_or_duplicate_pins_rejected(self):
        raw = [(song(1, "Song", "A"), 10), (song(2, "Song", "B"), 9)]
        for titles in [["Song"], ["A | Song", "A | Song"], ["Absent"]]:
            with self.assertRaises(ValueError):
                select_pins(raw, titles)
        self.assertEqual(select_pins(raw, ["B | Song"]), [{"artist": "B", "title": "Song"}])

    def test_missing_pin_is_explicit_and_unconfigured_chart_untouched(self):
        raw = [(song(1, "Song"), 5)]
        self.assertIsNone(build_countdown(raw, {}, 50))
        result = build_countdown(raw, {"pins": [{"artist": "A", "title": "Missing"}],
                                      "multiplier": 1}, 50)
        self.assertEqual(result["missing"], ["Missing"])
        self.assertEqual(result["rows"][0]["points"], 5)
