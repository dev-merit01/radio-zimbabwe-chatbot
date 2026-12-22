"""Silent, recipient-specific voting for the Zimbabwe music video countdown."""
import re
import unicodedata
from zoneinfo import ZoneInfo

from django.db import transaction
from django.utils import timezone

from .models import SongAlias, ChartShow, EditionCandidate, InboundEvent, RawVote, User, VideoDelivery, VideoNominee
from .pipeline import lock_station

STATION = "video_top_50"
NUMBER = "263719122204"
CODE = "VIDEO50"


def video_key(text):
    text = unicodedata.normalize("NFKC", text).casefold()
    return re.sub(r"\s*[-‐‑‒–—]\s*", "-", " ".join(text.split()))


@transaction.atomic
def receive_video(message_id, sender_key, text, received_at):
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
    candidates = EditionCandidate.objects.filter(
        edition__chart_show=show, edition__status="locked", edition__voting_start__lte=day,
        edition__voting_end__gte=day, song__status="verified",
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
    if len(choices) != 1 or prior.filter(nominee=choices[0]).exists():
        return False
    nominee = choices[0]
    song = nominee.song
    receipt = InboundEvent.objects.create(
        provider="bird", station=STATION, chart_show=show, message_id=message_id,
        sender=sender_key, text=text, vote_text=text, state="done", received_at=received_at,
    )
    listener, _ = User.objects.get_or_create(station=STATION, channel="whatsapp", user_ref=sender_key)
    delivery.vote = RawVote.objects.create(
        station=STATION, chart_show=show, receipt=receipt, user=listener, source="whatsapp",
        voter_fingerprint=sender_key, raw_input=text, artist_raw=song.artist, song_raw=song.title,
        artist_normalized=song.artist.lower(), song_normalized=song.title.lower(),
        match_key=f"video::{nominee.youtube_id}", display_name=song.canonical_name,
        vote_date=day, ai_status="approved",
    )
    delivery.nominee = nominee
    delivery.save(update_fields=["vote", "nominee"])
    return True
