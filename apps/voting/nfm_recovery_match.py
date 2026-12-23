"""Conservative multi-song recovery for malformed NFM50 receipts.

Similarity is a text score, not a probability. A 60% floor never overrides
ambiguity, version disagreement or the need for independent artist evidence.
"""
import re
import unicodedata
from collections import defaultdict, Counter
from functools import lru_cache
from difflib import SequenceMatcher

try:
    from jellyfish import levenshtein_distance
except ImportError:
    levenshtein_distance = None

FLOOR = .60
MARGIN = .09
CODE = re.compile(r"(?<!\w)(?:n\s*f\s*m|n\s*y|national\s*fm)\s*[-_ ]?(?:top\s*)?5\s*0(?!\d)", re.I)
BREAK = re.compile(r"[;,#\n\r/|]+|(?<!\w)\d{1,2}[.)]\s+")
NEGATION = re.compile(r"\b(?:don't|dont|not|never|cancel|remove|instead)\b", re.I)
VERSION = {"live", "remix", "acoustic", "instrumental", "cover", "medley", "extended"}
PREFIX = re.compile(r"^(?:(?:please )?(?:i (?:want to )?vote for|my vote is for|vote for|ndovhotera|ndinovhotera)\s+)", re.I)

def normalize(s):
    s = unicodedata.normalize("NFKD", str(s or "")).casefold()
    return " ".join(re.findall(r"[^\W_]+", "".join(c for c in s if not unicodedata.combining(c))))

def compact(s):
    return s.replace(" ", "")

def grams(s):
    return {s[i:i+3] for i in range(max(0, len(s)-2))}

@lru_cache(maxsize=100000)
def similarity(a, b):
    if not a or not b:
        return 0.0
    if a == b:
        return 1.0
    # Avoid inflated short-prefix scores.
    return (1 - levenshtein_distance(a, b) / max(len(a), len(b)) if levenshtein_distance else SequenceMatcher(None, a, b, autojunk=False).ratio())

class RecoveryIndex:
    def __init__(self, records, aliases=()):
        self.records = {}
        self.title = defaultdict(set)
        self.full = defaultdict(set)
        self.postings = defaultdict(set)
        self.forms = defaultdict(set)
        self.max_words = 2
        self.cache = {}
        for pk, artist, title in records:
            a, t = normalize(artist), normalize(title)
            if not a or not t or a == "unknown artist":
                continue
            self.records[pk] = (artist, title)
            lead = re.split(r"\s+(?:feat|ft|featuring)\s+", a, maxsplit=1)[0]
            for name in {a, lead}:
                self.forms[pk].add((name, t))
        for pk, kind, value in aliases:
            if pk not in self.records:
                continue
            value = normalize(value)
            if not value:
                continue
            a, t = map(normalize, self.records[pk])
            if kind == "full":
                self.full[compact(value)].add(pk)
            elif kind == "artist":
                self.forms[pk].add((value, t))
            elif kind == "title":
                self.forms[pk].add((a, value))
        for pk, pairs in self.forms.items():
            for a, t in pairs:
                self.title[compact(t)].add(pk)
                for label in (a + " " + t, t + " " + a):
                    self.full[compact(label)].add(pk)
                    self.max_words = max(self.max_words, min(18, len(label.split())))
        for k, ids in list(self.title.items()) + list(self.full.items()):
            for gram in grams(k):
                self.postings[gram].update(ids)

    def match(self, segment):
        if segment not in self.cache:
            if len(self.cache) >= 30000:
                self.cache.clear()
            self.cache[segment] = self._match(segment)
        return self.cache[segment]

    def _match(self, segment):
        s = normalize(segment)
        k = compact(s)
        if len(k) < 3 or len(s.split()) > 24:
            return None
        exact = self.full.get(k, set())
        if exact:
            return (next(iter(exact)), 1.0, "artist_title_or_alias") if len(exact) == 1 else None
        exact = self.title.get(k, set())
        if exact and len(k) >= 4:
            return (next(iter(exact)), 1.0, "unique_title") if len(exact) == 1 else None
        overlap = Counter()
        for gram in grams(k):
            overlap.update(self.postings.get(gram, ()))
        if not overlap:
            return None
        # Include ties at retrieval boundary.
        top = overlap.most_common(24)
        ids = [pk for pk, n in overlap.items() if n >= top[-1][1]]
        ranks = []
        pieces = s.split()
        for pk in ids:
            best = (0.0, "")
            for a, t in self.forms[pk]:
                if set(s.split()) & VERSION != set((a+" "+t).split()) & VERSION:
                    continue
                tk = compact(t)
                ts = similarity(k, tk)
                # Standalone title typos need stronger evidence than the floor.
                if len(k) >= 7 and ts >= .85:
                    best = max(best, (ts, "distinctive_title"))
                for left, right in ((a,t),(t,a)):
                    expected = len(left.split())
                    for cut in range(max(1, expected-2), min(len(pieces), expected+3)):
                        x = similarity(compact(" ".join(pieces[:cut])), compact(left))
                        y = similarity(compact(" ".join(pieces[cut:])), compact(right))
                        # One independently strong component, both above 60%.
                        if min(x,y) >= FLOOR and max(x,y) >= .85:
                            best = max(best, ((x+y)/2, "artist_title"))
            if best[0] >= FLOOR:
                ranks.append((best[0], pk, best[1]))
        ranks.sort(key=lambda r: (-r[0], r[1]))
        if not ranks or (len(ranks)>1 and ranks[0][0]-ranks[1][0] < MARGIN):
            return None
        score, pk, basis = ranks[0]
        return pk, round(score,3), basis

    def extract(self, message):
        if not message or len(message) > 2048 or NEGATION.search(message):
            return [], 1
        body = CODE.sub(";", message)
        body = PREFIX.sub("", body.strip())
        segments = [normalize(PREFIX.sub("", part.strip())) for part in BREAK.split(body)]
        matches, unresolved = [], 0
        for segment in segments:
            if not segment or segment.isdecimal() or segment in {"vote", "votes", "top 50", "nfm"}:
                continue
            # Remove an explicit suffix, not arbitrary names.
            segment = re.sub(r"\s+(?:my vote|number one|vote)$", "", segment)
            match = self.match(segment)
            if match:
                matches.append(match)
                continue
            # Unseparated ballot: require a complete contiguous segmentation.
            # Do not reward a mere song mention in a greeting or ambiguous text.
            words = segment.split()
            if len(words) > 70:
                unresolved += 1
                continue
            # Exact boundaries first; if none, permit fuzzy artist+title chunks.
            solutions = {0: (0.0, ())}
            for start in range(len(words)):
                if start not in solutions:
                    continue
                base, previous = solutions[start]
                for end in range(start+1, min(len(words), start+self.max_words+2)+1):
                    phrase = " ".join(words[start:end])
                    k = compact(phrase)
                    if k not in self.full and k not in self.title:
                        # Fuzzy segmentation only with a plausible multiword pair.
                        if end-start < 3 or not any(g in self.postings for g in grams(k)):
                            continue
                    candidate = self.match(phrase)
                    if not candidate:
                        continue
                    if candidate[2] == "distinctive_title":
                        continue
                    weight = base + candidate[1]*(end-start) - .15
                    if end not in solutions or weight > solutions[end][0]:
                        solutions[end] = (weight, previous+(candidate,))
            found = solutions.get(len(words))
            if found and len(found[1]) > 1:
                matches.extend(found[1])
            else:
                unresolved += 1
        unique = {}
        for match in matches:
            if match[0] not in unique or match[1] > unique[match[0]][1]:
                unique[match[0]] = match
        return list(unique.values()), unresolved or int(not unique)
