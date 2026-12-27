"""Editorial countdowns: never change the vote ledger or official rankings."""
from unicodedata import normalize


def key_part(value):
    return " ".join(normalize("NFKC", value).casefold().split())


def recording_key(song):
    return key_part(song.artist), key_part(song.title)


def select_pins(ranking, titles):
    """Resolve exactly one voted recording for each user-entered title."""
    if not isinstance(titles, list) or not titles or len(titles) > 50:
        raise ValueError("Enter between 1 and 50 song titles.")
    pins = []
    used = set()
    for title in titles:
        if not isinstance(title, str) or not title.strip():
            raise ValueError("Each pinned title must be non-empty.")
        # Optionally disambiguate with Artist | Song.
        artist, sep, name = title.partition("|")
        if not sep:
            name, artist = title, ""
        candidates = {recording_key(song): song for song, _ in ranking
                      if key_part(song.title) == key_part(name)
                      and (not artist or key_part(song.artist) == key_part(artist))}
        if len(candidates) != 1:
            raise ValueError(f"Expected one voted recording for {title!r}; use Artist | Song if ambiguous.")
        key, song = next(iter(candidates.items()))
        if key in used:
            raise ValueError(f"Duplicate pinned recording: {title}")
        used.add(key)
        pins.append({"artist": song.artist, "title": song.title})
    return pins


def build_countdown(ranking, config, limit):
    """Pinned editorial order, then descending scores from the chosen basis."""
    if not config or not config.get("pins"):
        return None
    # The supplied ranking has already applied eligible-recording alias and ballot deduplication.
    by_key = {}
    for song, count in ranking:
        by_key.setdefault(recording_key(song), (song, count))
    pinned = []
    missing = []
    used = set()
    for pin in config["pins"]:
        key = key_part(pin["artist"]), key_part(pin["title"])
        if key in used:
            continue
        used.add(key)
        if key not in by_key:
            missing.append(pin["title"])
            continue
        pinned.append(by_key[key])
    # Preserve AirVote's established vote-ranking tie order instead of using a new tie rule.
    remaining = sorted((pair for key, pair in by_key.items() if key not in used),
                       key=lambda pair: -pair[1])
    multiplier = config["multiplier"]
    from apps.voting.presentation import music_name
    rows = [{"rank": rank, "title": music_name(song.title), "artists": music_name(song.artist),
             "points": count * multiplier}
            for rank, (song, count) in enumerate((pinned + remaining)[:limit], 1)]
    return {"multiplier": multiplier, "score_basis": config.get("score_basis", "verified"),
            "pinned_count": len(config["pins"]),
            "missing": missing, "rows": rows, "pins": config["pins"]}


def countdown_for_show(show, start, end, limit, counts, *, bonuses=None, station_weight=1):
    if (show.station == "national_fm" and show.code == "NFM50" and show.kind == "year_end"
            and start.isoformat() == "2026-12-01"):
        from apps.charts.nfm50_2026 import RECORDINGS
        rows = [{"rank": i, "title": title, "artists": artist, "points": score}
                for i, (title, artist, score) in enumerate(RECORDINGS[:limit], 1)]
        return {"score_basis": "broadcast", "rows": rows, "missing": [], "multiplier": 1,
                "pins": [], "pinned_count": 23}
    config = show.custom_countdown
    if show.kind != "year_end" or not config or config.get("period_start") != start.isoformat():
        return None
    if ((show.station, show.code) in {("classic_263", "CT50"), ("khulumani_fm", "KFM50")}
            and config.get("score_basis") == "broadcast" and config.get("broadcast_rows")):
        return {"score_basis": "broadcast", "rows": config["broadcast_rows"][:limit],
                "score_label": "Votes", "show_name": show.name, "missing": [], "multiplier": 1,
                "pins": [], "pinned_count": 0}
    from apps.charts.show_rankings import ranked_songs
    if (show.station == "classic_263" and show.code == "CLG50"
            and config.get("score_basis") == "broadcast"):
        from apps.voting.presentation import music_name
        bonuses = bonuses or {}
        ranked = ranked_songs(show, start, end, limit, counts=counts, bonuses=bonuses,
                              multiplier=station_weight)
        rows = [{"rank": rank, "title": music_name(song.title), "artists": music_name(song.artist),
                 "points": n * station_weight + bonuses.get(song.pk, 0)}
                for rank, (song, n) in enumerate(ranked, 1)]
        return {"score_basis": "broadcast", "rows": rows, "score_label": "Votes",
                "show_name": show.name, "missing": [], "multiplier": 1, "pins": [], "pinned_count": 0}
    # Use the same aliased counts and adjustments as the ordinary chart; never mutate votes.
    use_chart_score = config.get("score_basis") == "chart_score"
    bonuses = (bonuses or {}) if use_chart_score else {}
    weight = station_weight if use_chart_score else 1
    ranking = ranked_songs(show, start, end, len(counts), counts=counts, bonuses=bonuses, multiplier=weight)
    if use_chart_score:
        from apps.charts.multiplier import score_for_votes
        ranking = [(song, score_for_votes(count, weight) + bonuses.get(song.pk, 0))
                   for song, count in ranking]
    return build_countdown(ranking, config, limit)
