"""Identify a recording from the complete artist and title or a unique title."""
import re
from collections import defaultdict
from difflib import SequenceMatcher
from functools import lru_cache

from .catalogue_matching import normalise, variants
from .freeform_matching import readings
from .models import WeeklyChartEntry
from .shared_catalogue import verified_songs


@lru_cache(maxsize=32768)
def words(value):
    return re.sub(r"\b(?:jr|jnr)\b", "junior", normalise(value.replace("_", " ")))


@lru_cache(maxsize=32768)
def key(value):
    return words(value).replace(" ", "")


def usable(artist, title):
    return bool(key(artist) and key(title) and key(artist) not in {"unknown", "unknownartist", "variousartists"}
                and key(title) not in {"unknown", "untitled", "track"})


class RecordingDirectory:
    def __init__(self, recordings):
        self.names = {}
        self.by_artist = defaultdict(set)
        self.by_title = defaultdict(set)
        self.ids = defaultdict(set)
        for artist, title, pk in recordings:
            if not usable(artist, title):
                continue
            a, t = key(artist), key(title)
            identity = (a, t)
            self.names.setdefault(identity, (artist, title))
            if pk:
                self.ids[identity].add(pk)
            self.by_artist[a].add(identity)
            self.by_title[t].add(identity)

    @classmethod
    def for_station(cls, station):
        songs = verified_songs(station).values_list("artist", "title", "pk")
        published = WeeklyChartEntry.objects.filter(
            chart__station=station, chart__is_finalized=True,
        ).order_by().values_list("artist", "title").distinct()
        return cls([*songs, *((a, t, None) for a, t in published)])

    def identify(self, pairs, titles):
        strong, possible = set(), set()
        for artist, title in pairs:
            a, t = key(artist), key(title)
            if not a or not t:
                continue
            for candidate in self.by_artist.get(a, set()) | self.by_title.get(t, set()):
                ca, ct = candidate
                if candidate == (a, t):
                    strong.add(candidate)
                    continue
                left, right = (t, ct) if ca == a else (a, ca)
                if min(len(left), len(right)) < 5:
                    continue
                candidate_artist, candidate_title = self.names[candidate]
                supplied, official = (title, candidate_title) if ca == a else (artist, candidate_artist)
                if (len(words(supplied).split()) != len(words(official).split())
                        or re.findall(r"\d+", supplied) != re.findall(r"\d+", official)):
                    continue
                if variants(artist + " " + title) != variants(candidate_artist + " " + candidate_title):
                    continue
                ratio = SequenceMatcher(None, left, right, autojunk=False).ratio()
                if ratio >= .83:
                    possible.add(candidate)
                    if ratio >= .90:
                        strong.add(candidate)
        for title in titles:
            if key(title) not in self.by_artist:
                strong.update(self.by_title.get(key(title), ()))
        if len(strong) == 1 and len(strong | possible) == 1:
            return next(iter(strong))
        return None

    def from_song(self, song):
        if any(c in song.artist + song.title for c in "#;\r\n"):
            return None
        if key(song.artist) == "unknownartist":
            return self.from_text(song.title)
        return self.identify([(song.artist, song.title), (song.title, song.artist)], ())

    def from_text(self, text):
        titles, pairs = readings(text)
        return self.identify(pairs, titles)
