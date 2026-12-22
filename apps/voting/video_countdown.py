"""Silent, recipient-specific voting for the Zimbabwe music video countdown."""
import re
import unicodedata
from zoneinfo import ZoneInfo

from django.db import transaction
from django.utils import timezone

from .models import SongAlias, ChartShow, InboundEvent, RawVote, User, VideoDelivery, VideoNominee
from .pipeline import lock_station

STATION = "video_top_50"
NUMBER = "263719122204"
CODE = "VIDEO50"


def video_key(text):
    text = unicodedata.normalize("NFKC", text).casefold()
    return re.sub(r"\s*[-‐‑‒–—]\s*", "-", " ".join(text.split()))


@transaction.atomic
def receive_video(message_id, sender_key, text, received_at, *, phone_last_four=""):
    lock_station(STATION)
    delivery, created = VideoDelivery.objects.get_or_create(message_id=message_id)
    if not created or not sender_key or len(text) > 512 or len(text.splitlines()) != 1:
        return False
    show = ChartShow.objects.filter(station=STATION, code=CODE).first()
    if not show or not show.accepts_at(received_at):
        return False
    day = timezone.localdate(received_at, ZoneInfo("Africa/Harare"))
    prior = VideoDelivery.objects.filter(vote__chart_show=show, vote__vote_date=day,
                                         vote__voter_fingerprint=sender_key)
    if prior.count() >= 5:
        return False
    if not show.eligible_editions.filter(status="locked", voting_start__lte=day, voting_end__gte=day).exists():
        return False
    candidates = VideoNominee.objects.filter(
        released_on__year=2026, song__station=STATION, song__status="verified"
    ).values("song_id")
    key = video_key(text)
    aliases = {}
    for song_id, kind, value in SongAlias.objects.filter(
        station=STATION, song_id__in=candidates, is_approved=True,
    ).values_list("song_id", "kind", "value"):
        aliases.setdefault(song_id, []).append((kind, value))
    choices = []
    for nominee in VideoNominee.objects.select_related("song").filter(song_id__in=candidates):
        song = nominee.song
        primary = re.split(r"\s+(?:ft|feat)\.?\s+|, ", song.artist, maxsplit=1, flags=re.I)[0]
        credits = re.split(r"\s+(?:ft|feat)\.?\s+|,\s*", song.artist, flags=re.I)
        labels = [song.canonical_name, *(f"{credit} - {song.title}" for credit in credits)]
        labels.append(f"{nominee.credited_artist} - {song.title}")
        for kind, value in aliases.get(song.pk, []):
            if kind == "artist":
                labels.append(f"{value} - {song.title}")
            elif kind == "title":
                labels.append(f"{primary} - {value}")
            elif "-" in video_key(value):
                labels.append(value)
        if any(key == video_key(label) for label in labels):
            choices.append(nominee)
    nominee = choices[0] if len(choices) == 1 else None
    if nominee:
        if prior.filter(nominee=nominee, vote__ai_status="approved").exists():
            return False
        song = nominee.song
        artist, title = song.artist, song.title
        match_key, display = f"video::{nominee.youtube_id}", song.canonical_name
    else:
        from .services import parse_vote_input
        parts = parse_vote_input(text)
        if not parts or not all(parts) or any(len(part) > 256 for part in parts):
            return False
        if any(video_key(value) == key for value in prior.values_list("vote__raw_input", flat=True)):
            return False
        artist, title = parts
        match_key, display = f"video-write-in/{delivery.pk}", text
    receipt = InboundEvent.objects.create(
        provider="bird", station=STATION, chart_show=show, message_id=message_id,
        sender=sender_key, text=text, vote_text=text, state="done", received_at=received_at,
    )
    listener, _ = User.objects.get_or_create(station=STATION, channel="whatsapp", user_ref=sender_key)
    if phone_last_four and listener.phone_last_four != phone_last_four:
        listener.phone_last_four = phone_last_four
        listener.save(update_fields=["phone_last_four"])
    delivery.vote = RawVote.objects.create(
        station=STATION, chart_show=show, receipt=receipt, user=listener, source="whatsapp",
        voter_fingerprint=sender_key, raw_input=text, artist_raw=artist, song_raw=title,
        artist_normalized=artist.lower()[:256], song_normalized=title.lower()[:256],
        match_key=match_key, display_name=display,
        vote_date=day, ai_status="approved" if nominee else "video_review",
    )
    delivery.nominee = nominee
    delivery.save(update_fields=["vote", "nominee"])
    return True


def ranked_video_ids():
    return VideoNominee.objects.filter(song__station=STATION, song__status="verified", released_on__year=2026, featured=True).exclude(
        credited_artist=""
    ).order_by("-chart_date", "chart_rank", "youtube_id").values_list("song_id", flat=True)[:200]


def publish_campaign_shortlist(show, actor):
    """Called under the show settings transaction and station lock."""
    from apps.charts.periods import campaign_local_dates
    from apps.voting.models import EditionCandidate, EligibleEdition, ReviewAudit

    first, last = campaign_local_dates(show)
    edition, created = EligibleEdition.objects.get_or_create(
        chart_show=show, station=STATION, chart_date=last,
        defaults={"voting_start": first, "voting_end": last, "prepared_by": actor},
    )
    if created:
        EditionCandidate.objects.bulk_create([
            EditionCandidate(edition=edition, song_id=pk) for pk in ranked_video_ids()
        ])
    candidates = edition.candidates
    if (candidates.count() != 200 or candidates.exclude(song__station=STATION, song__status="verified").exists()
            or candidates.exclude(song__video_nominee__released_on__year=2026).exists()):
        raise ValueError("The shortlist needs 200 verified Zimbabwean music videos before voting can open.")
    edition.voting_start, edition.voting_end = first, last
    edition.status = "locked"
    edition.approved_at = timezone.now()
    edition.approved_by = actor
    edition.save()
    ReviewAudit.objects.create(station=STATION, actor=actor, action="edition_published",
                               details={"edition_id": edition.pk, "show_id": show.pk, "candidate_count": 200})
