"""Match complete listener expressions against verified recordings in their voting edition."""
import re

from django.db.models import F, Q

from .catalogue_matching import normalise, strip_vote_prefix, variants
from .models import CleanedSong, EditionCandidate, EligibleEdition, MatchKeyMapping, SongAlias, StationRecordingRedirect
from .services import parse_vote_input


def one_edit(left, right):
    """At most one insertion, deletion or substitution, in linear time."""
    if len(left) > len(right):
        left, right = right, left
    if len(right) - len(left) > 1:
        return False
    for i, char in enumerate(left):
        if char != right[i]:
            if len(left) == len(right):
                return left[i + 1:] == right[i + 1:]
            return left[i:] == right[i + 1:]
    return True


def artist_key(value):
    return re.sub(r"\b(?:jr|jnr)\b", "junior", value)


def artist_matches(value, canonical):
    return token_spelling_matches(artist_key(value), artist_key(canonical))


def token_spelling_matches(value, canonical):
    left, right = value.split(), canonical.split()
    if len(left) != len(right):
        return False
    differences = [(a, b) for a, b in zip(left, right) if a != b]
    return not differences or (
        len(differences) == 1 and min(map(len, differences[0])) >= 5
        and one_edit(*differences[0])
    )


def readings(raw):
    parts = parse_vote_input(raw.replace("_", " "))
    titles, pairs = set(), set()
    if not parts or any(mark in raw for mark in ("#", ";", "\n", "\r")):
        return titles, pairs

    def add_pair(artist, title):
        if artist and title:
            pairs.add((artist, title))
            if artist.startswith("artist "):
                pairs.add((artist[7:], title))

    first, second = map(normalise, parts)
    if first:
        for left in (first, strip_vote_prefix(first)):
            add_pair(left, second)
            add_pair(second, left)
        return titles, pairs

    for phrase in {second, strip_vote_prefix(second)}:
        titles.add(phrase)
        # A bare list position is stripped only for a complete artist/title
        # reading. Keep the literal number as a possible part of a recording.
        for words in (phrase.split(), re.sub(r"^[1-5] +", "", phrase).split()):
            if len(words) > 24:
                continue
            for i in range(1, len(words)):
                left, right = " ".join(words[:i]), " ".join(words[i:])
                add_pair(left, right)
                add_pair(right, left)
                if words[i] == "by" and i + 1 < len(words):
                    add_pair(" ".join(words[i + 1:]), left)
    return titles, pairs


def distinctive(value):
    return len(value) >= 7 and value.isalpha() and value.isascii()


def freeform_target(vote, stations, *, alias_target=None):
    """Return (song, reason). A conflict must never fall through to AI."""
    titles, pairs = readings(vote.raw_input)
    if not titles and not pairs:
        return None, ""
    songs = CleanedSong.objects.filter(status="verified", station__in=stations)
    songs = songs.exclude(pk__in=StationRecordingRedirect.objects.filter(station=vote.station).values("source_id"))
    qualified_ids = None
    if vote.chart_show_id and vote.chart_show.eligibility_enforced:
        editions = list(EligibleEdition.objects.filter(
            station=vote.station, chart_show_id=vote.chart_show_id, status="locked",
            voting_start__lte=vote.vote_date, voting_end__gte=vote.vote_date,
        ).values_list("pk", flat=True)[:2])
        if len(editions) != 1:
            return None, "edition_ineligible_or_archived"
        qualified_ids = EditionCandidate.objects.filter(edition_id=editions[0]).values("song_id")
        songs = songs.filter(pk__in=qualified_ids)

    # Every possible exact title contains its longest token. For a single
    # edit at least one half survives. Include Unicode rows for case folding.
    anchors = {max(s.split(), key=len) for s in titles | {t for _, t in pairs} if s}
    for title in titles:
        if distinctive(title):
            middle = len(title) // 2
            anchors.update([title[:middle], title[middle:]])
    possible = Q(title__regex=r"[^ -~]")
    for token in anchors:
        possible |= Q(title__icontains=token)
    by_title = {}
    for artist, title in pairs:
        by_title.setdefault(title, set()).add(artist)
    candidates = []
    for song in songs.filter(possible).only("id", "station", "artist", "title").order_by().iterator():
        artist = normalise(song.artist.replace("_", " "))
        title = normalise(song.title.replace("_", " "))
        if title in titles or any(
            distinctive(word) and distinctive(title) and one_edit(word, title) for word in titles
        ) or (artist and artist != "unknown artist" and any(
            artist_matches(name, artist) and variants(name) == variants(artist)
            for name in by_title.get(title, ())
        )):
            candidates.append(song)
    if candidates:
        identities = {(s.artist.casefold(), s.title.casefold()) for s in candidates}
        choices = [s for s in candidates if s.station == vote.station] or candidates
        if len(identities) != 1 or len(choices) != 1:
            return None, "ambiguous_catalogue_reading"
        target = choices[0]
    elif alias_target is not None:
        target = alias_target
    else:
        return None, ""
    copies = CleanedSong.objects.filter(station__in=stations, status="verified",
                                       artist__iexact=target.artist, title__iexact=target.title)
    if MatchKeyMapping.objects.filter(station=vote.station, cleaned_song__in=copies).exclude(
        cleaned_song=target,
    ).exists():
        return None, "conflicting_station_copy"
    aliases = SongAlias.objects.filter(
        station__in=stations, station=F("song__station"), is_approved=True, song__status="verified",
    )
    if qualified_ids is not None:
        aliases = aliases.filter(song_id__in=qualified_ids)
    if aliases.filter(
        Q(kind="full", normalised__in={normalise(vote.raw_input), *titles}) |
        Q(kind="title", normalised__in={normalise(target.title), *titles})
    ).exclude(song__in=copies).exists():
        return None, "conflicting_catalogue_alias"
    return target, "unique_freeform_recording"
