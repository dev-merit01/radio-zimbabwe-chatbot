"""Staff-entered catalogue songs and the Excel import preview."""
from collections import Counter, defaultdict
from difflib import get_close_matches
from zipfile import BadZipFile, ZipFile

from django.db import transaction
from openpyxl import load_workbook

from apps.voting.shared_catalogue import available_songs, lock_catalogue
from .artist_credits import combine_artist_credits
from .models import CleanedSong, ReviewAudit
from .pipeline import lock_station
from .presentation import music_name


def song_names(artist, title, featured=None):
    if not isinstance(artist, str) or not isinstance(title, str):
        raise ValueError("Artist and song title must be text.")
    artist = combine_artist_credits(artist, featured)
    title = music_name(title)
    if not title or len(title) > 240:
        raise ValueError("Enter a song title of 1–240 characters.")
    return artist, title


def key(value):
    return " ".join(value.split()).casefold()


def station_songs(station, *, station_only):
    songs = CleanedSong.objects.filter(station=station) if station_only else available_songs(station)
    return songs.order_by().values_list(
        "artist", "title", "canonical_name"
    ).iterator()


def excel_rows(upload):
    if not upload or not upload.name.lower().endswith(".xlsx"):
        raise ValueError("Choose an Excel workbook (.xlsx).")
    if upload.size > 5 * 1024 * 1024:
        raise ValueError("Choose a workbook smaller than 5 MB.")
    try:
        with ZipFile(upload) as archive:
            if sum(entry.file_size for entry in archive.infolist()) > 24 * 1024 * 1024:
                raise ValueError("This workbook is too large. Split it into smaller sheets.")
        upload.seek(0)
        book = load_workbook(upload, read_only=True, data_only=False, keep_links=False)
    except (BadZipFile, KeyError, OSError) as exc:
        raise ValueError("The workbook could not be opened. Save it again as .xlsx.") from exc
    try:
        if not book.worksheets:
            raise ValueError("The workbook needs a worksheet.")
        sheet = book.worksheets[0]
        sheet.reset_dimensions()
        rows = sheet.iter_rows(max_col=32)
        header = [key(str(c.value or "")) for c in next(rows, ())]
        artist_cols = [i for i, label in enumerate(header) if label == "artist"]
        title_cols = [i for i, label in enumerate(header) if label in {"song title", "title"}]
        if len(artist_cols) != 1 or len(title_cols) != 1:
            raise ValueError("Use one Artist column and one Song title column in the first row.")
        result = []
        for number, row in enumerate(rows, 2):
            if number > 1001:
                raise ValueError("Import up to 1,000 rows at a time.")
            if not any(c.value is not None for c in row):
                continue
            a, t = row[artist_cols[0]], row[title_cols[0]]
            try:
                if any(c.data_type in {"e", "f"} for c in (a, t)):
                    raise ValueError("Replace formulas or spreadsheet errors with text.")
                artist, title = song_names(a.value, t.value)
                result.append((number, artist, title, ""))
            except ValueError as exc:
                result.append((number, "", "", str(exc)))
        if not result:
            raise ValueError("The worksheet contains no songs.")
        return result
    finally:
        book.close()


def preview(station, rows, *, station_only=False):
    known = defaultdict(dict)
    canonical = set()
    for artist, title, name in station_songs(station, station_only=station_only):
        known[key(artist)][key(title)] = title
        canonical.add(key(name))
    counts = Counter()
    seen = set()
    ready, similar, issues = [], [], []
    for n, artist, title, error in rows:
        pair = key(artist), key(title)
        if error:
            status = "invalid"
        elif pair in seen:
            status = "repeated"
        elif pair[1] in known[pair[0]] or key(f"{artist} - {title}") in canonical:
            status = "existing"
        elif matches := get_close_matches(pair[1], known[pair[0]], n=1, cutoff=.93):
            status = "similar"
            similar.append((n, artist, title, known[pair[0]][matches[0]]))
        else:
            status = "new"
            ready.append((artist, title))
        counts[status] += 1
        if status == "invalid":
            issues.append((n, error))
        if not error:
            seen.add(pair)
    return {"counts": dict(counts), "ready": ready, "similar": similar, "issues": issues}


@transaction.atomic
def add_verified(station, actor, songs, *, source, station_only=False):
    lock_catalogue(station)
    lock_station(station)
    names = set()
    pairs = set()
    for artist, title, canonical in station_songs(station, station_only=station_only):
        names.add(key(canonical))
        pairs.add((key(artist), key(title)))
    new = []
    for artist, title in songs:
        canonical = f"{artist} - {title}"
        pair = key(artist), key(title)
        if pair in pairs or key(canonical) in names:
            continue
        names.add(key(canonical))
        pairs.add(pair)
        new.append(CleanedSong(station=station, artist=artist, title=title,
                               canonical_name=canonical, status="verified"))
    if new:
        CleanedSong.objects.bulk_create(new, batch_size=200)
        details = ({"id": new[0].pk, "name": new[0].canonical_name} if source == "manual"
                   else {"ids": [song.pk for song in new], "count": len(new)})
        ReviewAudit.objects.create(station=station, actor=actor,
                                   action="add" if source == "manual" else "import_songs",
                                   details={**details, "status": "verified"})
    return new
