"""Rank verified recordings for a held ballot, independently of programme routing."""
import re
import unicodedata
from collections import Counter, defaultdict
from difflib import SequenceMatcher

CODE = re.compile(r"^\s*#?r\s*z\s*(?:i\s*m\s*)?5\s*0\s*[:.#-]?\s*", re.I)
WORDS = re.compile(r"[^\W_]+", re.UNICODE)
VERSION = {"live", "remix", "acoustic", "instrumental", "cover", "medley"}
NEGATION = re.compile(r"\b(no|not|never|don't|dont|cancel|instead|remove)\b", re.I)


def words(value):
    return " ".join(WORDS.findall(unicodedata.normalize("NFKC", value).casefold()))


def grams(value):
    return {value[i:i + 3] for i in range(len(value) - 2)}


def key(value):
    return value.replace(" ", "")


def similarity(left, right):
    return SequenceMatcher(None, left, right, autojunk=False).ratio() if left and right else 0


class SongIndex:
    def __init__(self, rows):
        self.songs = {}
        self.postings = defaultdict(set)
        self.exact = defaultdict(set)
        for pk, artist, title in rows:
            a, t = words(artist), words(title)
            if not a or not t or a == "unknown artist":
                continue
            self.songs[pk] = (artist, title, a, t)
            for label in (t, a + " " + t, t + " " + a):
                self.exact[key(label)].add(pk)
                for gram in grams(key(label)):
                    self.postings[gram].add(pk)

    def suggest(self, message):
        route = CODE.match(message)
        body = message[route.end():] if route else message
        body = re.sub(r"\s+vote\*?\s*$", "", body, flags=re.I).strip()
        body = re.sub(r"^(?:my vote is for|i vote for|ndinovhotera|vote for)\s+", "", body, flags=re.I)
        normalized = words(body)
        compact = key(normalized)
        if len(compact) < 3 or len(body) > 240 or len(normalized.split()) > 22:
            return None
        overlaps = Counter()
        for gram in grams(compact):
            overlaps.update(self.postings.get(gram, ()))
        ids = set(self.exact.get(compact, ()))
        # Include ties at the retrieval boundary so catalogue order cannot hide ambiguity.
        shortlist = overlaps.most_common(32)
        if shortlist:
            cutoff = shortlist[-1][1]
            ids.update(pk for pk, n in overlaps.items() if n >= cutoff)
        ranked = []
        for pk in ids:
            artist, title, a, t = self.songs[pk]
            title_key = key(t)
            scores = [(similarity(compact, title_key), "title")]
            for left, right in ((a, t), (t, a)):
                pieces = normalized.split()
                split = len(left.split())
                if len(pieces) > split:
                    first = similarity(key(" ".join(pieces[:split])), key(left))
                    second = similarity(key(" ".join(pieces[split:])), key(right))
                    scores.append((min(first, second), "artist and title"))
                if compact == key(left + right):
                    scores.append((1.0, "artist and title"))
            # A longer message may mention a song in a greeting or dedication.
            # Surface it to the reviewer without inferring voting intent.
            phrase = " " + normalized + " "
            if len(title_key) >= 6 and f" {t} " in phrase:
                mentions_artist = any(len(token) >= 4 and f" {token} " in phrase
                                      for token in a.split())
                scores.append((.88 if mentions_artist else .74, "title in message"))
            score, basis = max(scores, key=lambda pair: pair[0])
            if score >= 0.70:
                ranked.append((score, pk, basis))
        if not ranked:
            return None
        ranked.sort(key=lambda item: (-item[0], item[1]))
        score, pk, basis = ranked[0]
        margin = score - (ranked[1][0] if len(ranked) > 1 else 0)
        artist, title, a, t = self.songs[pk]
        version_ok = (set(normalized.split()) & VERSION) == (set((a + " " + t).split()) & VERSION)
        simple = not re.search(r"[#;,/\n!?]|\d{5,}", body) and not NEGATION.search(body)
        strong = (score >= .90 and basis == "artist and title") or (
            basis == "title" and ((len(compact) >= 6 and score == 1) or (len(compact) >= 8 and score >= .94)))
        return {
            "song_id": pk, "vote_text": f"{artist} - {title}", "basis": basis,
            "score": round(score, 3), "clear_route": bool(route),
            "ready": bool(route and simple and strong and margin >= .08 and version_ok),
            "alternatives": [f"{self.songs[i][0]} - {self.songs[i][1]}"
                             for s, i, _ in ranked[1:3] if score - s < .12],
        }
