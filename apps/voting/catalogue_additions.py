"""Staff-entered catalogue songs and the Excel import preview."""
import re
from collections import Counter, defaultdict
from difflib import get_close_matches
from itertools import islice
from zipfile import BadZipFile, ZipFile

from django.db import transaction
from openpyxl import load_workbook
from openpyxl.utils import column_index_from_string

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


def station_songs(station):
    return available_songs(station).order_by().values_list(
        "artist", "title", "canonical_name"
    ).iterator()


ARTIST_HEADERS = {
    "artist", "artists", "artiste", "artistes", "artist name", "artiste name",
    "main artist", "lead artist", "performer", "performing artist", "musician", "band",
    "artist s", "artiste s", "singer", "name of artist",
}
TITLE_HEADERS = {"title", "song", "song title", "song name", "track", "track title", "track name"}


def header_label(value):
    if not isinstance(value, str):
        return ""
    return re.sub(r"[\W_]+", " ", value.casefold()).strip()


def song_columns(row):
    labels = [header_label(cell.value) for cell in row]
    artists = [i for i, label in enumerate(labels) if label in ARTIST_HEADERS]
    titles = [i for i, label in enumerate(labels) if label in TITLE_HEADERS]
    if artists and titles:
        if len(artists) != 1 or len(titles) != 1:
            raise ValueError("Use one Artist column and one Song title column. Multiple possible columns were found.")
        return artists[0], titles[0]


def cell_text(cell, label):
    if cell.data_type in {"e", "f"}:
        raise ValueError(f"{label}: replace the formula or spreadsheet error with text.")
    if cell.value is None or (isinstance(cell.value, str) and not cell.value.strip()):
        raise ValueError(f"{label} is missing.")
    if cell.data_type == "n" and isinstance(cell.value, (int, float)):
        return str(cell.value)
    if not isinstance(cell.value, str):
        raise ValueError(f"{label} must be text.")
    return cell.value


def manual_columns(artist, title, first_row):
    if not (artist or title):
        return None
    try:
        columns = tuple(column_index_from_string(value.strip()) - 1 for value in (artist, title))
    except ValueError as exc:
        raise ValueError("Enter both Excel column letters, for example B for artist and C for title.") from exc
    if columns[0] == columns[1] or max(columns) >= 64:
        raise ValueError("Choose two different columns between A and BL.")
    try:
        start = int(first_row or 1)
    except ValueError:
        start = 0
    if not 1 <= start <= 10000:
        raise ValueError("First song row must be between 1 and 10,000.")
    return columns, start


def read_song_sheets(book, mapping, sheet_name):
    sheets = [sheet for sheet in book.worksheets if sheet.sheet_state == "visible"]
    if sheet_name:
        sheets = [sheet for sheet in sheets if sheet.title.casefold() == sheet_name.casefold()]
        if not sheets:
            raise ValueError(f'No visible worksheet named “{sheet_name}”. Enter the name on the Excel tab.')
    if mapping:
        sheets = sheets[:1]
    result, skipped_sheets = [], []
    for sheet in sheets:
        sheet.reset_dimensions()
        rows = enumerate(sheet.iter_rows(max_col=64), 1)
        header = None
        if mapping:
            (artist_col, title_col), start = mapping
            rows = islice(rows, start - 1, None)
        else:
            for number, row in islice(rows, 50):
                try:
                    columns = song_columns(row)
                except ValueError as exc:
                    raise ValueError(f"{sheet.title}, row {number}: {exc}") from exc
                if columns:
                    artist_col, title_col = columns
                    header = header_label(row[artist_col].value), header_label(row[title_col].value)
                    break
            else:
                skipped_sheets.append(sheet.title)
                continue
        for number, row in rows:
            if number > 10000:
                raise ValueError(f"{sheet.title}: remove empty or formatted rows after the song list "
                                 "or copy the list into a new worksheet. Scan limit: 10,000 rows.")
            a, t = row[artist_col], row[title_col]
            if a.value is None and t.value is None:
                continue
            if header and (header_label(a.value), header_label(t.value)) == header:
                continue
            if len(result) >= 1000:
                raise ValueError("Import up to 1,000 song rows at a time. Split this workbook into smaller files.")
            location = number if len(sheets) == 1 else f"{sheet.title} · {number}"
            try:
                artist, title = song_names(cell_text(a, "Artist"), cell_text(t, "Song title"))
                result.append((location, artist, title, ""))
            except ValueError as exc:
                artist = str(a.value)[:240] if a.value is not None and a.data_type in {"s", "n"} else ""
                title = str(t.value)[:240] if t.value is not None and t.data_type in {"s", "n"} else ""
                result.append((location, artist, title, str(exc)))
    if len(skipped_sheets) == len(sheets):
        raise ValueError("Use one Artist column and one Song title column on the same row "
                         "within the first 50 rows and 64 columns of a visible worksheet, or choose the columns manually.")
    if not result:
        raise ValueError("No songs were found in the selected columns below the starting row. Check the worksheet and row number.")
    return result, skipped_sheets


def excel_rows(upload, *, artist_column="", title_column="", first_row="", sheet_name=""):
    if not upload:
        raise ValueError("Choose an Excel workbook to preview.")
    if not upload.name.lower().endswith((".xlsx", ".xlsm")):
        raise ValueError("Open the file in Excel and use Save As to choose Excel Workbook (.xlsx).")
    if upload.size > 5 * 1024 * 1024:
        raise ValueError("Choose a workbook of 5 MB or less.")
    mapping = manual_columns(artist_column, title_column, first_row)
    if first_row and not mapping:
        raise ValueError("Enter the artist and title columns when choosing a first song row.")
    try:
        with ZipFile(upload) as archive:
            if sum(entry.file_size for entry in archive.infolist()) > 24 * 1024 * 1024:
                raise ValueError("This workbook is too large. Split it into smaller files.")
        upload.seek(0)
        book = load_workbook(upload, read_only=True, data_only=False, keep_links=False)
    except (BadZipFile, KeyError, OSError) as exc:
        raise ValueError("The workbook could not be opened. Save it again as .xlsx.") from exc
    try:
        return read_song_sheets(book, mapping, sheet_name.strip())
    finally:
        book.close()


def preview(station, rows):
    known = defaultdict(dict)
    canonical = set()
    for artist, title, name in station_songs(station):
        known[key(artist)][key(title)] = title
        canonical.add(key(name))
    counts = Counter()
    seen = set()
    ready, similar, issues, entries = [], [], [], []
    labels = {"new": "Ready to add", "existing": "Already in catalogue",
              "repeated": "Repeated in workbook", "similar": "Possible match"}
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
        entries.append((n, artist, title, error or labels[status]))
        counts[status] += 1
        if status == "invalid":
            issues.append((n, error))
        if not error:
            seen.add(pair)
    return {"counts": dict(counts), "ready": ready, "similar": similar, "issues": issues, "entries": entries}


@transaction.atomic
def add_verified(station, actor, songs, *, source):
    lock_catalogue(station)
    lock_station(station)
    names = set()
    pairs = set()
    for artist, title, canonical in station_songs(station):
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
