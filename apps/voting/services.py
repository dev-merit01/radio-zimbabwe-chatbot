import re
import logging
import unicodedata
from django.db import transaction
from django.utils import timezone
from django.core.cache import cache
from apps.voting.shared_catalogue import catalogue_stations, verified_songs
from .models import (
    User,
    RawVote,
    RawSongTally,
    normalize_text,
    create_match_key,
    make_display_name,
)
from .text_cleaning import clean_vote_text, correct_artist_typo
from .song_blocks import CENTRAL, blocked_at_intake
from .channels import vote_source, phone_fingerprint

logger = logging.getLogger(__name__)

MAX_VOTES_PER_DAY = 5
SPAM_WINDOW_SECONDS = 60  # Time window for spam detection
SPAM_MAX_IDENTICAL = 3  # Max identical messages in window

# Pattern to match various dash separators: "artist - song", "artist- song", "artist -song", "artist-song"
SEPARATOR_PATTERN = re.compile(r"\s*-\s*")

# Pattern to detect URLs/links
URL_PATTERN = re.compile(
    r"https?://|www\.|"
    r"\b[a-zA-Z0-9-]+\.(com|org|net|io|co|me|buzz|info|biz|xyz|online|site|link|click)\b",
    re.IGNORECASE,
)

# Pattern to detect emojis (common ranges)
EMOJI_PATTERN = re.compile(
    r"[\U0001F600-\U0001F64F]"  # Emoticons
    r"|[\U0001F300-\U0001F5FF]"  # Misc Symbols
    r"|[\U0001F680-\U0001F6FF]"  # Transport
    r"|[\U0001F1E0-\U0001F1FF]"  # Flags
    r"|[\U00002702-\U000027B0]"  # Dingbats
    r"|[\U0001F900-\U0001F9FF]"  # Supplemental
    r"|[\U0001FA00-\U0001FA6F]"  # Chess, etc
    r"|[\U0001FA70-\U0001FAFF]"  # More symbols
    r"|[\U00002600-\U000026FF]"  # Misc symbols
)

# Maximum allowed emojis in a vote
MAX_EMOJIS = 2

# Words/phrases that should be rejected (greetings, spam, etc.)
REJECTED_WORDS = {
    "link",
    "hie",
    "hi",
    "hello",
    "hey",
    "helo",
    "hallo",
    "good morning",
    "good afternoon",
    "good evening",
    "good night",
    "how are you",
    "how r u",
    "whats up",
    "wassup",
    "watsup",
    "please",
    "thanks",
    "thank you",
    "thanx",
    "send",
    "give",
    "share",
    "forward",
    "join",
    "subscribe",
    "follow",
    "click",
    "tap",
    "open",
    "visit",
    "free",
    "win",
    "winner",
    "prize",
    "money",
    "cash",
    "call",
    "contact",
    "number",
    "phone",
}


def validate_vote_content(text: str) -> tuple[bool, str | None]:
    """
    Validate that the vote content is acceptable.

    Returns:
        (is_valid, error_message) - error_message is None if valid
    """
    if not isinstance(text, str):
        return False, "Please send a text vote: Artist - Song."
    if any(unicodedata.category(c).startswith("C") for c in text):
        return False, "Please send a single line vote without control characters."
    if not any(c.isalpha() for c in text):
        return (
            False,
            "Please include an artist or song name, not just numbers or symbols.",
        )
    text_lower = text.lower().strip()

    # Check for URLs/links
    if URL_PATTERN.search(text):
        return False, (
            "❌ Links are not allowed.\n\n"
            "Please send only your vote:\n"
            "Artist - Song\n\n"
            "Example: Winky D - Ijipita"
        )

    # Allow a clearly stated song vote beginning with polite wording; it
    # still goes through the same artist/title/AI validation as any other vote.
    polite_vote = bool(re.match(
        r"^please\s+(?:i\s+(?:want\s+to\s+)?vote\s+for|vote\s+for|"
        r"my\s+vote\s+is|i\s+choose)\s+",
        text_lower,
    ))
    # Check for rejected words/phrases (greetings, spam, etc.)
    for word in REJECTED_WORDS:
        if word == "please" and polite_vote:
            continue
        # Check if the message IS just the word, or starts/ends with it
        if (
            text_lower == word
            or text_lower.startswith(word + " ")
            or text_lower.startswith(word + ",")
        ):
            return False, (
                "👋 This is a voting platform.\n\n"
                "To vote, send:\n"
                "Artist - Song\n\n"
                "Example: Winky D - Ijipita"
            )

    # Check for excessive emojis
    emojis = EMOJI_PATTERN.findall(text)
    if len(emojis) > MAX_EMOJIS:
        return False, (
            "❌ Too many emojis.\n\n"
            "Please send a simple vote:\n"
            "Artist - Song\n\n"
            "Example: Winky D - Ijipita"
        )

    # Check for very long messages (likely spam or paragraphs)
    if len(text) > 100:
        return False, (
            "❌ Message too long.\n\n"
            "Please send a simple vote:\n"
            "Artist - Song\n\n"
            "Example: Winky D - Ijipita"
        )

    # Check for multiple lines/paragraphs (newlines)
    if text.count("\n") > 1:
        return False, (
            "❌ Please send a single line vote.\n\n"
            "Format: Artist - Song\n\n"
            "Example: Winky D - Ijipita"
        )

    # Check for multiple sentences (multiple periods, question marks, etc.)
    sentence_enders = text.count(".") + text.count("?") + text.count("!")
    if sentence_enders > 2:
        return False, (
            "❌ Please send just the song vote.\n\n"
            "Format: Artist - Song\n\n"
            "Example: Winky D - Ijipita"
        )

    # Check for only emojis (no actual text)
    text_without_emojis = EMOJI_PATTERN.sub("", text).strip()
    if len(text_without_emojis) < 3:
        return False, (
            "❌ Please send a valid vote.\n\n"
            "Format: Artist - Song\n\n"
            "Example: Winky D - Ijipita"
        )

    return True, None


def check_spam(user_ref: str, message: str) -> tuple[bool, str | None]:
    """
    Check if a message is spam (repeated identical messages).

    Returns:
        (is_spam, error_message) - error_message is None if not spam
    """
    # Create a safe cache key (no spaces or special chars)
    import hashlib

    message_hash = hashlib.md5(normalize_text(message).encode()).hexdigest()[:16]
    cache_key = f"spam_{user_ref}_{message_hash}"

    try:
        count = cache.get(cache_key, 0)

        if count >= SPAM_MAX_IDENTICAL:
            return True, (
                "⚠️ You've sent this message too many times.\n\n"
                "Please wait a moment before trying again."
            )

        # Increment count with expiry
        cache.set(cache_key, count + 1, SPAM_WINDOW_SECONDS)

    except Exception as e:
        # If cache fails, don't block the user
        logger.warning(f"Spam check cache error: {e}")

    return False, None


def parse_vote_input(text: str):
    """
    Parse user input into artist and song parts.
    Handles various separator formats:
    - "Killer T - Hwahwa"
    - "Killer T- Hwahwa"
    - "Killer T -Hwahwa"
    - "Killer T-Hwahwa"

    Also handles song-only input (no dash).

    Returns:
        (artist, song) - tuple of strings
        None - if completely invalid
        'song_only' - special marker + song name tuple for song-only votes
    """
    text = unicodedata.normalize("NFKC", text).translate(
        str.maketrans(
            {
                "–": "-",
                "—": "-",
                "−": "-",
                "‐": "-",
                "‑": "-",
                "|": "-",
            }
        )
    )
    # Prefer a spaced separator so hyphenated artist names remain intact.
    spaced = re.search(r"\s+-\s+", text)
    # Must contain at least one dash for standard format
    if "-" not in text:
        # Could be a song-only vote
        cleaned = text.strip()
        if len(cleaned) >= 3 and len(cleaned) <= 100:
            # Return as song-only (artist is None)
            return (None, cleaned)
        return None

    # Split on dash with optional surrounding spaces
    parts = (
        [text[: spaced.start()], text[spaced.end() :]]
        if spaced
        else SEPARATOR_PATTERN.split(text, maxsplit=1)
    )

    if len(parts) != 2:
        return None

    artist = parts[0].strip()
    song = parts[1].strip()

    if len(artist) < 2 or len(song) < 2:
        return None

    if not any(c.isalpha() for c in artist) or not any(c.isalnum() for c in song):
        return None
    return artist, song


def intake_parts(text, station):
    parts = parse_vote_input(text)
    if not parts and station:
        from .hybrid_matching import enabled
        if enabled(station):
            # The NLP worker gets the exact ballot. Intake still enforces content and quota rules.
            return None, text.strip()
    return parts


def validate_submission(text, station=None):
    """Cheap pre-storage gate shared by providers, manual entry and intake."""
    if isinstance(text, str) and text.strip().lower() in {
        "/start",
        "start",
        "/help",
        "help",
    }:
        return True, None
    valid, error = validate_vote_content(text)
    if not valid:
        return valid, error
    parsed = intake_parts(text, station)
    if not parsed:
        return False, "Please use: Artist - Song. Example: Winky D - Ijipita"
    artist, title = parsed
    artist, title = clean_vote_text(artist or "Unknown Artist", title)
    if not any(c.isalpha() for c in artist) or not any(c.isalnum() for c in title):
        return False, "Please include an artist and song title."
    return True, None


class VotingService:
    def __init__(self, channel: str, user_ref: str, station="radio_zimbabwe",
                 voter_fingerprint=""):
        from apps.accounts.models import station_exists

        if not station_exists(station, active_only=True):
            raise ValueError("Unknown station")
        self.channel, self.user_ref, self.station = channel, user_ref, station
        self.voter_fingerprint = voter_fingerprint or (
            phone_fingerprint(user_ref) if channel in {"whatsapp", "sms"} else ""
        )

    def handle_incoming_text(self, text: str, vote_date=None, chart_show=None, submitted_code="", receipt=None) -> str:
        """Record a vote in exactly one chart show; AI matching remains station-shared."""
        from django.conf import settings
        from apps.charts.routing import legacy_show
        chart_show = chart_show or legacy_show(self.station)
        if chart_show.station != self.station:
            raise ValueError("Chart show does not belong to this station.")
        from django.db.models import F
        from .models import VoteJob

        text = (text or "").strip()
        if not text or text.lower() in {"/start", "start"}:
            return self._welcome_message()
        if text.lower() in {"/help", "help"}:
            return self._help_message()
        valid, error = validate_submission(text, self.station)
        if not valid:
            return error
        parsed = intake_parts(text, self.station)
        if not parsed:
            return "Please use: Artist - Song. Example: Winky D - Ijipita"
        artist_raw, song_raw = parsed
        # Title-only votes are resolved only when there is exactly one verified candidate.
        if artist_raw is None:
            songs = list(
                verified_songs(self.station).filter(
                    title__iexact=song_raw
                )[:2]
            )
            artist_raw = songs[0].artist if len(songs) == 1 else "Unknown Artist"
        artist, title = clean_vote_text(artist_raw, song_raw)
        artist = correct_artist_typo(artist)
        if not artist.strip() or not title.strip():
            return "Please include both an artist and a song title."
        from .confirmed_recordings import confirmed_name
        confirmed = confirmed_name(text, self.station)
        if confirmed:
            artist, title = map(normalize_text, confirmed)
        match_key = create_match_key(artist, title)
        display_name = make_display_name(artist, title)
        today = vote_date or timezone.localdate()
        show_limit = (
            settings.VOTING_DAILY_LIMIT
            if chart_show.kind == "legacy" else chart_show.daily_limit
        )
        # Lock the voter row before counting: different requests for one voter cannot
        # both use the final slot. Production requires PostgreSQL row locking.
        with transaction.atomic():
            # Same lock order as reconciliation keeps raw and canonical totals
            # consistent while a reviewer merges songs or publishes a chart.
            from .pipeline import lock_station

            lock_station(self.station)
            if self.station == CENTRAL and blocked_at_intake(
                self.station, receipt.received_at if receipt else timezone.now(),
                match_key, artist, title,
            ):
                return "This song is blocked for voting on Central Radio. Please choose another song."
            user, _ = User.objects.get_or_create(
                channel=self.channel, user_ref=self.user_ref, station=self.station
            )
            user = User.objects.select_for_update().get(pk=user.pk)
            from .station_vote_policy import voting_rules_for_station

            policy = voting_rules_for_station(self.station)
            # Compute BOTH station-wide and programme limits under the station
            # lock. A listener cannot evade an active station cap by switching
            # chart shows, WhatsApp/SMS, or concurrent submissions.
            station_votes = RawVote.objects.filter(
                station=self.station, vote_date=today,
            )
            if self.voter_fingerprint:
                station_votes = station_votes.filter(
                    voter_fingerprint=self.voter_fingerprint
                )
            else:
                station_votes = station_votes.filter(user=user)
            show_votes = station_votes.filter(chart_show=chart_show)
            if not policy["allow_repeat_song"]:
                prior_votes = (
                    station_votes if policy["repeat_scope"] == "station"
                    else show_votes
                )
                if self._already_voted(prior_votes, match_key, artist, title):
                    return "⚠️ You already voted for this song today. Please choose another song."
            show_count = show_votes.count()
            if show_count >= show_limit:
                # Preserve the long-standing legacy message for existing clients.
                if chart_show.kind == "legacy":
                    return (
                        f"🚫 You have used all {show_limit} votes for today. Come back tomorrow!"
                    )
                return (
                    f"🚫 You have used all {show_limit} votes for this chart show today."
                )
            station_limit = policy["station_daily_limit"]
            station_count = station_votes.count() if station_limit is not None else None
            if station_limit is not None and station_count >= station_limit:
                return (
                    f"🚫 You have used all {station_limit} votes for this station today."
                )
            vote = RawVote.objects.create(
                receipt=receipt,
                user=user,
                station=self.station,
                source=vote_source(self.channel),
                voter_fingerprint=self.voter_fingerprint,
                raw_input=text,
                artist_raw=artist_raw,
                song_raw=song_raw,
                artist_normalized=normalize_text(artist),
                song_normalized=normalize_text(title),
                match_key=match_key,
                display_name=display_name,
                vote_date=today,
                chart_show=chart_show,
                submitted_code=submitted_code,
                ai_status="awaiting" if settings.AI_ALL_VOTES else "legacy",
            )
            # Legacy tallies are kept separate; show-specific results aggregate
            # approved RawVote rows by chart_show and never pollute old charts.
            if chart_show.kind == "legacy":
                tally, _ = RawSongTally.objects.get_or_create(
                    station=self.station, date=today, match_key=match_key,
                    defaults={"display_name": display_name, "count": 0},
                )
                RawSongTally.objects.filter(pk=tally.pk).update(count=F("count") + 1)
            VoteJob.objects.create(vote=vote)
        remaining = show_limit - show_count - 1
        if station_limit is not None:
            remaining = min(remaining, station_limit - station_count - 1)
        return f"✅ Submission received! Song verification is required before it counts on the chart.\n\n🎵 {display_name}\n\nYou have {remaining} vote{'s' if remaining != 1 else ''} remaining today."

    def _already_voted(self, votes, match_key, artist, title):
        """Check known aliases even when the canonical vote is still queued.

        The caller holds the voter lock. Never use fuzzy/AI guesses to reject a
        vote; reviewer mappings take precedence over exact catalogue lookup.
        """
        from django.db.models import Q
        from .models import MatchKeyMapping

        mappings = MatchKeyMapping.objects.filter(
            station=self.station, cleaned_song__station__in=catalogue_stations(self.station)
        )
        mapping = (
            mappings.select_related("cleaned_song").filter(match_key=match_key).first()
        )
        song = mapping.cleaned_song if mapping else None
        if song is None:
            candidates = list(
                verified_songs(self.station).filter(
                    artist__iexact=normalize_text(artist),
                    title__iexact=normalize_text(title),
                )[:2]
            )
            if len(candidates) == 1:
                song = candidates[0]
        duplicates = Q(match_key=match_key)
        if song:
            duplicates |= Q(
                match_key__in=mappings.filter(cleaned_song=song).values("match_key")
            )
            canonical_artist, canonical_title = clean_vote_text(song.artist, song.title)
            canonical_key = create_match_key(
                correct_artist_typo(canonical_artist), canonical_title
            )
            # An existing reviewer mapping must not be overridden by a renamed
            # catalogue entry that now happens to have the same spelling.
            if (
                not mappings.filter(match_key=canonical_key)
                .exclude(cleaned_song=song)
                .exists()
            ):
                duplicates |= Q(match_key=canonical_key)
        return votes.filter(duplicates).exists()

    def _welcome_message(self):
        from .station_vote_policy import voting_rules_for_station

        policy = voting_rules_for_station(self.station)
        limit = policy["station_daily_limit"]
        limit_text = (
            f"Up to {limit} votes per station per day."
            if limit is not None
            else "Daily voting limits depend on the chart show."
        )
        return (
            "🎶 Welcome to AirVote!\n\nSend: Artist - Song\n"
            f"Example: Winky D - Ijipita\n\n{limit_text}"
        )

    def _help_message(self):
        from .station_vote_policy import voting_rules_for_station

        policy = voting_rules_for_station(self.station)
        repeat = (
            "Repeat songs are allowed."
            if policy["allow_repeat_song"]
            else "Choose a different song for each vote."
        )
        limit = policy["station_daily_limit"]
        limit_text = (
            f"Station limit: {limit} votes per day."
            if limit is not None else "Daily limits vary by chart show."
        )
        return (
            "📋 How to vote:\n\nSend: Artist - Song\n"
            f"{limit_text} {repeat}\nVotes reset at midnight, Africa/Harare."
        )
