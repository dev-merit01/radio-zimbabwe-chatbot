"""Station-local PostgreSQL trigram/pattern candidate prefilter.

All candidate acceptance still belongs to catalogue_matching/pipeline.
GIN pg_trgm indexes support ILIKE substring and trigram searches; SQLite
tests use the original full-catalogue fallback for identical behaviour.
"""
import logging
import re
from django.db.models import F
from functools import lru_cache

from django.conf import settings
from django.db import connection
from django.db.models import Q

from apps.voting.shared_catalogue import verified_songs
from .models import SongAlias

logger = logging.getLogger(__name__)


@lru_cache(maxsize=1)
def trigram_available():
    if connection.vendor != "postgresql":
        return False
    with connection.cursor() as cursor:
        cursor.execute("SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_trgm')")
        return bool(cursor.fetchone()[0])


def narrowed_catalogue(station, artist, title):
    """Return (queryset, was_filtered) without crossing station boundaries."""
    songs = verified_songs(station).only(
        "id", "artist", "title", "canonical_name"
    )
    if not getattr(settings, "AI_INDEXED_SEARCH_ENABLED", True):
        return songs, False
    if connection.vendor != "postgresql":
        return songs, False

    from .catalogue_matching import normalise, strip_vote_prefix

    raw = strip_vote_prefix(normalise(
        (" " if normalise(artist) == "unknown artist" else artist + " ") + title
    ))
    # Whole phrases are still compared later in the exhaustive matcher.
    tokens = []
    for token in raw.split():
        if len(token) >= 3 and token not in tokens:
            tokens.append(token)
    # Cap SQL complexity on unusually long listener messages.
    tokens = sorted(tokens, key=len, reverse=True)[:8]
    if not tokens:
        return songs, False

    # PostgreSQL's built-in GIN full-text index is available without any
    # extension. Prefix search retrieves abbreviated artist/title words.
    fts_words = [re.sub(r"[^a-z0-9]", "", token) for token in tokens]
    fts_query = " | ".join(word + ":*" for word in fts_words if word)
    predicate = Q()
    if fts_query:
        fts_songs = songs.extra(
            where=[
                "to_tsvector('simple', coalesce(artist, '') || ' ' || coalesce(title, '')) "
                "@@ to_tsquery('simple', %s)"
            ],
            params=[fts_query],
        ).values("pk")
        predicate |= Q(pk__in=fts_songs)
    for token in tokens:
        predicate |= (
            Q(artist__icontains=token) | Q(title__icontains=token)
            | Q(canonical_name__icontains=token)
        )
    try:
        trigrams = trigram_available()
    except Exception as exc:
        logger.warning("Trigram extension inspection unavailable (%s)", type(exc).__name__)
        trigrams = False
    if trigrams:
        for token in tokens:
            predicate |= (
                Q(artist__trigram_similar=token)
                | Q(title__trigram_similar=token)
            )

    # Curated aliases can carry spellings very different from canonical names.
    alias_predicate = Q()
    for token in tokens:
        alias_predicate |= Q(normalised__icontains=token)
        if trigrams:
            alias_predicate |= Q(normalised__trigram_similar=token)
    alias_rows = SongAlias.objects.filter(
        is_approved=True, song_id__in=verified_songs(station).values("pk"),
        station=F("song__station"),
        song__status="verified",
    )
    if fts_query:
        fts_alias = alias_rows.extra(
            where=[
                "to_tsvector('simple', coalesce(normalised, '')) "
                "@@ to_tsquery('simple', %s)"
            ],
            params=[fts_query],
        ).values("pk")
        alias_predicate |= Q(pk__in=fts_alias)
    alias_ids = alias_rows.filter(alias_predicate).values("song_id")
    predicate |= Q(pk__in=alias_ids)
    return songs.filter(predicate).distinct(), True
