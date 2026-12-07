"""Plan high-confidence station merges, keeping competing spellings separate."""
import re
from collections import defaultdict
from itertools import combinations

from jellyfish import damerau_levenshtein_distance

from .catalogue_matching import phonetic_spelling, variants
from .confirmed_recordings import ISIBINDI, YADEUKA, compact
from .freeform_matching import readings


def spelling(text):
    # Preserve meaningful symbols, credits, version labels and digits.
    value = text.casefold().replace("_", " ")
    value = re.sub(r"\b(?:jr|jnr)\b", "junior", value)
    value = re.sub(r"\b(?:ft|feat|featuring)\b", "feat", value)
    return re.sub(r"[.'’]", "", value).split()


def close_words(left, right):
    if len(left) != len(right):
        return False
    differences = [(a, b) for a, b in zip(left, right) if a != b]
    if len(differences) != 1:
        return not differences
    a, b = differences[0]
    if not (a.isalpha() and b.isalpha()) or min(len(a), len(b)) < 5 or a[0] != b[0]:
        return False
    if a == b + "s" or b == a + "s":
        return False
    return damerau_levenshtein_distance(a, b) == 1 or phonetic_spelling(a) == phonetic_spelling(b)


def documented_spelling(song):
    # The station-specific target (e.g. National FM's King Alpha ID) is
    # selected before these shared artist/title spellings reach this planner.
    artist = compact(song.artist)
    title = compact(song.title)
    if not title.isalpha():
        return None
    if (re.fullmatch(r"kingal(?:ph|f)a(?:r)?(?:(?:aka)?k[ai]diki)?", artist) and
            any(damerau_levenshtein_distance(title, t) <= 1 for t in ("yadeuka", "yadeukayadeuka"))):
        return YADEUKA
    if artist == compact(ISIBINDI[0]) and damerau_levenshtein_distance(title, compact(ISIBINDI[1])) <= 2:
        return ISIBINDI
    return None


def neighbours(first, second):
    known = documented_spelling(first)
    if known and known == documented_spelling(second) and not variants(first.title + " " + second.title):
        return True
    a, t = spelling(first.artist), spelling(first.title)
    b, u = spelling(second.artist), spelling(second.title)
    if variants(first.title) != variants(second.title):
        return False
    same_artist, same_title = "".join(a) == "".join(b), "".join(t) == "".join(u)
    return ((same_artist and same_title) or
            (same_artist and len("".join(a)) >= 4 and close_words(t, u)) or
            (same_title and len("".join(t)) >= 5 and close_words(a, b)))


def recording_groups(groups, unknown, reserved):
    """Block by one complete field. Merge a component only if all pairs agree."""
    by_field = defaultdict(list)
    graph = {name: set() for name in groups}
    for name, songs in groups.items():
        documented = documented_spelling(songs[0])
        if documented:
            by_field["documented", documented].append(name)
        for field in ("artist", "title"):
            value = "".join(spelling(getattr(songs[0], field)))
            if value:
                by_field[field, value].append(name)
    for names in by_field.values():
        for a, b in combinations(names, 2):
            if neighbours(groups[a][0], groups[b][0]):
                graph[a].add(b)
                graph[b].add(a)

    seen, clusters = set(), []
    for name in groups:
        if name in seen:
            continue
        component, todo = set(), [name]
        while todo:
            node = todo.pop()
            if node not in component:
                component.add(node)
                todo.extend(graph[node] - component)
        seen.update(component)
        if all(len(graph[node]) == len(component) - 1 for node in component):
            clusters.append([s for node in sorted(component) for s in groups[node]])
        else:
            clusters.extend(groups[node] for node in sorted(component))

    # Old imports sometimes stored the whole credit, or just the title, in
    # the title column. Require a single verified identity across the directory.
    pairs, titles = defaultdict(set), defaultdict(set)
    for index, songs in enumerate(clusters):
        for song in songs:
            if song.status == "verified":
                a, t = compact(song.artist), compact(song.title)
                pairs[a, t].add(index)
                titles[t].add(index)
    for song in reserved:
        titles[compact(song.title)].add(None)
        pairs[compact(song.artist), compact(song.title)].add(None)
    unknown_groups = defaultdict(list)
    for song in unknown:
        title_readings, pair_readings = readings(song.title)
        matches = set()
        for phrase in title_readings:
            matches.update(titles.get(compact(phrase), ()))
        for artist, title in pair_readings:
            matches.update(pairs.get((compact(artist), compact(title)), ()))
        if len(matches) == 1 and None not in matches:
            clusters[matches.pop()].append(song)
        elif song.status in ("pending", "unidentified") and compact(song.title):
            unknown_groups[compact(song.title)].append(song)
    return [*clusters, *unknown_groups.values()]
