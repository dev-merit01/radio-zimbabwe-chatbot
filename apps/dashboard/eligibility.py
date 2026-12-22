"""Presenter-owned chart shortlists: draft, publish, immutable eligibility."""
import json
from collections import defaultdict

from apps.voting.catalogue_additions import excel_rows, key
from datetime import date, timedelta

from django.db import transaction
from django.db.models.functions import Coalesce
from django.db.models import Count
from django.http import JsonResponse
from django.utils import timezone
from django.views.decorators.http import require_GET, require_POST

from apps.voting.shared_catalogue import catalogue_stations
from apps.accounts.context_processors import get_active_station
from apps.accounts.permissions import request_presenter_show, require_presenter_show
from apps.charts.routing import station_show
from apps.charts.periods import campaign_local_dates
from apps.charts.movement import previous_published_chart, comparison_metadata
from apps.voting.models import (
    CandidateSongSuggestion, CleanedSong, EditionCandidate,
    EligibleEdition, InboundEvent, MatchKeyMapping, RawVote, ReviewAudit,
)
from apps.voting.pipeline import lock_station
from apps.voting.artist_credits import combine_artist_credits, split_artist_credits

from .workspace import api_access


def _catalogue_scope(request, station):
    grant = getattr(request.user, "staff_access", None)
    if not request.user.is_superuser and grant and grant.role in ("manager", "station_admin"):
        return {station}
    return catalogue_stations(station)


def _catalogue(request, station):
    from apps.voting.shared_catalogue import directory_for
    return directory_for(_catalogue_scope(request, station), preferred=station)


def _permitted(request, privilege="eligible"):
    from apps.accounts.staff_policy import access_for, permitted
    if (getattr(request, "admin_station", None) == "video_top_50" or
            getattr(getattr(request, "workspace_show", None), "station", None) == "video_top_50"):
        return permitted(request.user, "shows") or permitted(request.user, privilege)
    return (request.user.is_superuser or
            bool(request_presenter_show(request)) and
            (not access_for(request.user) or permitted(request.user, privilege)))


def _show(request, show_id):
    station = get_active_station(request)
    show = station_show(station, show_id, user=request.user, request=request)
    if show.kind == "legacy":
        raise ValueError("Select a regular or end-of-year chart show.")
    return show


def _edition(request, edition_id, lock=False):
    qs = EligibleEdition.objects.select_related("chart_show")
    if lock:
        qs = qs.select_for_update()
    edition = qs.filter(
        id=edition_id, station=get_active_station(request),
    ).first()
    if edition is None:
        raise ValueError("Candidate list not found for this station.")
    require_presenter_show(request, edition.chart_show)
    return edition


def _edition_window(show, chart_date):
    if show.kind == "weekly":
        if chart_date.weekday() != show.broadcast_weekday:
            raise ValueError("Chart date must match the programme's broadcast day.")
        return chart_date - timedelta(days=6), chart_date
    if show.kind == "year_end":
        from apps.voting.video_countdown import STATION
        if (show.station != STATION and chart_date.month != 12) or not show.campaign_start or not show.campaign_end:
            raise ValueError("End-of-year shows require December and a configured campaign.")
        start, end = campaign_local_dates(show)
        if not start <= chart_date <= end:
            raise ValueError("Chart date must fall in the configured annual campaign.")
        return start, end
    raise ValueError("Historical charts cannot use candidate lists.")


def _next_edition_date(show):
    """A useful, valid default date for a presenter's next candidate list."""
    today = timezone.localdate()
    if show.kind == "weekly":
        # Never suggest today's already-started broadcast; instead select the
        # next occurrence, skipping dates with existing shortlists.
        days_ahead = (show.broadcast_weekday - today.weekday()) % 7 or 7
        proposed = today + timedelta(days=days_ahead)
        existing_dates = set(EligibleEdition.objects.filter(
            station=show.station, chart_show=show, chart_date__gte=proposed
        ).values_list("chart_date", flat=True))
        while proposed in existing_dates:
            proposed += timedelta(days=7)
        return proposed
    if show.kind == "year_end" and show.campaign_start and show.campaign_end:
        start, end = campaign_local_dates(show)
        if end and end >= today:
            return end
    return None



def _serialize(edition, details=False):
    data = {
        "id": edition.pk, "chart_show_id": edition.chart_show_id,
        "chart_show": edition.chart_show.name,
        "chart_date": str(edition.chart_date),
        "voting_start": str(edition.voting_start),
        "voting_end": str(edition.voting_end),
        "status": edition.status,
        "prepared_by": edition.prepared_by.username if edition.prepared_by else "",
        "approved_by": edition.approved_by.username if edition.approved_by else "",
        "approved_at": edition.approved_at.isoformat() if edition.approved_at else None,
        "published_by": edition.approved_by.username if edition.approved_by else "",
        "published_at": edition.approved_at.isoformat() if edition.approved_at else None,
        "voting_open": bool(
            edition.status == "locked"
            and edition.voting_start <= timezone.localdate() <= edition.voting_end
            and edition.chart_show.accepts_at(timezone.now())
        ),
        "note": edition.note,
        "candidate_count": edition.candidates.count(),
    }
    if details:
        # A presenter can see how a candidate performed on the immediately
        # preceding official show, even before the new edition begins.
        # This is reference information, not a current-edition ranking.
        previous = previous_published_chart(
            edition.chart_show, edition.voting_start, edition.voting_end,
            annual=(edition.chart_show.kind == "year_end"),
        )
        previous_entries = (
            {item.cleaned_song_id: item for item in previous.entries.all()
             if item.cleaned_song_id is not None} if previous else {}
        )
        data["previous_chart"] = comparison_metadata(
            previous, annual=(edition.chart_show.kind == "year_end"),
        )
        data["candidates"] = [
            {"id": row.song_id, "artist": row.song.artist,
             "title": row.song.title, "status": row.song.status,
             "previous_rank": (
                 previous_entries[row.song_id].rank
                 if row.song_id in previous_entries else None
             ),
             "previous_votes": (
                 previous_entries[row.song_id].vote_count
                 if row.song_id in previous_entries else None
             )}
            for row in edition.candidates.select_related("song")
            .order_by("song__artist", "song__title", "pk")
        ]
        data["suggestions"] = [
            {"id": row.pk, "artist": row.artist, "title": row.title,
             "primary_artist": split_artist_credits(row.artist)[0],
             "featured_artists": split_artist_credits(row.artist)[1],
             "notes": row.notes, "status": row.status,
             "matched_song_id": row.matched_song_id}
            for row in edition.suggestions.order_by("-created_at", "-pk")[:100]
        ]
    return data


@require_GET
@api_access()
def search_candidates(request):
    if not _permitted(request):
        return JsonResponse({"error": "Shortlist editing permission required."}, status=403)
    query = request.GET.get("q", "").strip()[:100]
    songs = _catalogue(request, get_active_station(request)).filter(
        canonical_name__icontains=query
    ).order_by("artist", "title", "pk")
    return JsonResponse({"items": list(songs.values("id", "artist", "title")[:30]) if query else []})


@require_GET
@api_access()
def list_editions(request):
    if not request.user.is_superuser and not hasattr(request, "admin_station") and not request_presenter_show(request):
        return JsonResponse({"error": "Presenter assignment required."}, status=403)
    show = _show(request, request.GET.get("show_id") and
                 int(request.GET["show_id"]) if
                 str(request.GET.get("show_id", "")).isdigit() else None)
    if show.is_archived:
        # Archived shows remain visible read-only.
        pass
    available = (EligibleEdition.objects.filter(
        station=show.station, chart_show=show
    ).select_related("chart_show", "prepared_by", "approved_by")
        .order_by("-chart_date", "-id"))
    editions = list(available[:40])
    requested = request.GET.get("edition_id", "")
    if requested and (not requested.isascii() or not requested.isdecimal() or len(requested) > 18):
        raise ValueError("Invalid edition ID.")
    chosen = next((e for e in editions if e.pk == int(requested)), None) if requested else (
        editions[0] if editions else None
    )
    if requested and not chosen:
        chosen = available.filter(pk=int(requested)).first()
        if not chosen:
            raise ValueError("Candidate list not found.")
        editions.append(chosen)
    next_chart_date = _next_edition_date(show) if not show.is_archived else None
    payload = {
        "station": show.station, "chart_show_id": show.pk,
        "chart_show": show.name, "chart_size": show.chart_size,
        "broadcast_weekday": show.broadcast_weekday,
        "kind": show.kind,
        "suggested_chart_date": str(next_chart_date) if next_chart_date else None,
        "eligibility_enforced": show.eligibility_enforced or bool(chosen and chosen.status == "locked"),
        "is_admin": request.user.is_superuser and not hasattr(request, "workspace_show"),
        "can_publish": _permitted(request, "publish_eligible") and not show.is_archived,
        "can_prepare": _permitted(request) and not show.is_archived,
        "can_create": _permitted(request) and not show.is_archived and bool(next_chart_date),
        "editions": [_serialize(e) for e in editions],
        "selected": _serialize(chosen, True) if chosen else None,
    }
    if chosen:
        # Interest from votes that match no approved candidate; never count as
        # official votes. No listener phone numbers are exposed.
        included = list(chosen.candidates.values_list("song_id", flat=True))
        keys = MatchKeyMapping.objects.filter(
            station=show.station, cleaned_song_id__in=included
        ).values_list("match_key", flat=True)
        other = RawVote.objects.filter(
            station=show.station, chart_show=show,
            vote_date__range=(chosen.voting_start, chosen.voting_end),
        ).exclude(match_key__in=keys)
        if chosen.eligible_from:
            other = other.alias(received=Coalesce("receipt__received_at", "created_at")).filter(
                received__gte=chosen.eligible_from
            )
        payload["nomination_interest"] = list(
            other.values("display_name").annotate(n=Count("id"))
            .order_by("-n", "display_name")[:25]
        )
    return JsonResponse(payload)


@require_POST
@api_access()
def create_edition(request):
    if not _permitted(request):
        return JsonResponse({"error": "Presenter assignment required."}, status=403)
    data = json.loads(request.body)
    show = _show(request, data.get("chart_show_id"))
    if show.is_archived:
        raise ValueError("Archived shows cannot accept new candidate lists.")
    try:
        chart_date = date.fromisoformat(data["chart_date"])
    except (TypeError, KeyError) as exc:
        raise ValueError("Enter a valid chart date.") from exc
    start, end = _edition_window(show, chart_date)
    if end < timezone.localdate():
        raise ValueError("Cannot create candidate lists for past editions.")
    with transaction.atomic():
        lock_station(show.station)
        edition, created = EligibleEdition.objects.get_or_create(
            station=show.station, chart_show=show, chart_date=chart_date,
            defaults={
                "voting_start": start, "voting_end": end,
                "prepared_by": request.user,
            },
        )
        if created:
            from apps.voting.video_countdown import STATION
            from apps.voting.models import VideoNominee
            if show.station == STATION:
                EditionCandidate.objects.bulk_create([
                    EditionCandidate(edition=edition, song_id=pk)
                    for pk in VideoNominee.objects.values_list("song_id", flat=True)
                ])
            ReviewAudit.objects.create(
                station=show.station, actor=request.user, action="edition_created",
                details={"edition_id": edition.pk, "show_id": show.pk},
            )
    return JsonResponse({"ok": True, "created": created, "edition": _serialize(edition)})


@require_POST
@api_access()
def edit_candidate(request):
    if not _permitted(request):
        return JsonResponse({"error": "Presenter assignment required."}, status=403)
    data = json.loads(request.body)
    edition_id, song_id, action = data.get("edition_id"), data.get("song_id"), data.get("action")
    if type(edition_id) is not int or type(song_id) is not int:
        raise ValueError("Expected edition ID and verified song ID.")
    if action not in ("add", "remove"):
        raise ValueError("Choose add or remove.")
    with transaction.atomic():
        station = get_active_station(request)
        lock_station(station)
        edition = _edition(request, edition_id, lock=True)
        if edition.status not in ("draft", "returned", "submitted"):
            raise ValueError("Published candidate lists cannot be edited.")
        if action == "add":
            song = _catalogue(request, station).filter(pk=song_id).first()
        else:
            song = CleanedSong.objects.filter(pk=song_id, candidate_editions__edition=edition).first()
        if not song:
            raise ValueError("Select a verified song from the shared catalogue.")
        if action == "add":
            EditionCandidate.objects.get_or_create(edition=edition, song=song)
        else:
            EditionCandidate.objects.filter(edition=edition, song=song).delete()
        ReviewAudit.objects.create(
            station=station, actor=request.user, action="edition_candidate",
            details={"edition_id": edition.pk, "song_id": song.pk, "action": action},
        )
    return JsonResponse({"ok": True})


@require_POST
@api_access(multipart=True)
def import_candidates(request):
    if not _permitted(request):
        return JsonResponse({"error": "Presenter assignment required."}, status=403)
    rows = excel_rows(request.FILES.get("workbook"))
    station = get_active_station(request)
    with transaction.atomic():
        lock_station(station)
        edition = _edition(request, int(request.POST.get("edition_id", "")), lock=True)
        if edition.chart_show.is_archived or edition.status not in ("draft", "returned", "submitted"):
            raise ValueError("Choose an editable candidate list.")
        directory = defaultdict(list)
        for pk, artist, title in _catalogue(request, station).values_list("pk", "artist", "title"):
            directory[key(artist), key(title)].append(pk)
        existing = set(edition.candidates.values_list("song_id", flat=True))
        additions = set()
        issues = []
        for row, artist, title, error in rows:
            matches = directory.get((key(artist), key(title)), ())
            if error or len(matches) != 1:
                issues.append(f"Row {row}: {error or 'No unique verified catalogue match.'}")
            elif matches[0] not in existing:
                additions.add(matches[0])
        EditionCandidate.objects.bulk_create([
            EditionCandidate(edition=edition, song_id=pk) for pk in sorted(additions)
        ])
        if additions:
            ReviewAudit.objects.create(
                station=station, actor=request.user, action="edition_candidate_import",
                details={"edition_id": edition.pk, "song_ids": sorted(additions)},
            )
    return JsonResponse({"added": len(additions), "issues": issues,
                         "duplicates": len(rows) - len(issues) - len(additions)})


@require_POST
@api_access()
def suggest_song(request):
    if not _permitted(request):
        return JsonResponse({"error": "Presenter assignment required."}, status=403)
    data = json.loads(request.body)
    edition_id = data.get("edition_id")
    if type(edition_id) is not int:
        raise ValueError("Invalid candidate list.")
    artist, title, notes = data.get("artist"), data.get("title"), data.get("notes", "")
    if not (isinstance(artist, str) and isinstance(title, str)
            and isinstance(notes, str) and
            2 <= len(artist.strip()) <= 240 and 2 <= len(title.strip()) <= 240
            and len(notes) <= 500):
        raise ValueError("Provide an artist and title of 2–240 characters.")
    # Keep main and featured credits in the same canonical format as the
    # station catalogue, so admin review, duplicate detection and matching
    # preserve the collaborators without changing the existing schema.
    artist = combine_artist_credits(artist, data.get("featured_artists"))
    with transaction.atomic():
        station = get_active_station(request)
        lock_station(station)
        edition = _edition(request, edition_id, lock=True)
        if edition.status not in ("draft", "returned", "submitted"):
            raise ValueError("This list is no longer open for suggestions.")
        if CleanedSong.objects.filter(
            station__in=_catalogue_scope(request, station), canonical_name__iexact=f"{artist} - {title.strip()}",
            status="verified",
        ).exists():
            raise ValueError("That song is already verified. Search and add it directly.")
        proposal = CandidateSongSuggestion.objects.create(
            edition=edition, artist=artist, title=title.strip(),
            notes=notes.strip(), suggested_by=request.user,
        )
        ReviewAudit.objects.create(
            station=station, actor=request.user, action="song_suggested",
            details={"suggestion_id": proposal.pk, "edition_id": edition.pk},
        )
    return JsonResponse({"ok": True, "suggestion_id": proposal.pk})


@require_POST
@api_access()
def submit_edition(request):
    """Publish a presenter's verified shortlist without an admin approval step.

    Keep the historical 'locked' database value and approved_* columns for
    compatibility with existing chart queries and deployed installations.
    """
    if not _permitted(request, "publish_eligible"):
        return JsonResponse({"error": "Presenter assignment required."}, status=403)
    data = json.loads(request.body)
    edition_id = data.get("edition_id")
    if type(edition_id) is not int:
        raise ValueError("Invalid candidate list.")
    with transaction.atomic():
        station = get_active_station(request)
        lock_station(station)
        edition = _edition(request, edition_id, lock=True)
        if edition.chart_show.is_archived:
            raise ValueError("Archived programmes cannot publish candidate lists.")
        if edition.status not in ("draft", "returned", "submitted"):
            raise ValueError("This edition is already published.")
        current_window = _edition_window(edition.chart_show, edition.chart_date)
        if current_window != (edition.voting_start, edition.voting_end):
            raise ValueError("Programme dates changed. Create a new candidate list.")
        if edition.voting_end < timezone.localdate():
            raise ValueError("Cannot publish a past edition.")
        prospective = data.get("new_votes_only") is True
        if not prospective and (RawVote.objects.filter(
            station=station, chart_show=edition.chart_show,
            vote_date__range=(edition.voting_start, edition.voting_end),
        ).exists() or InboundEvent.objects.filter(
            station=station, chart_show=edition.chart_show,
            received_at__date__range=(edition.voting_start, edition.voting_end),
        ).exists()):
            raise ValueError(
                "Votes have already been received for this edition. "
                "Prepare the candidate list for the next edition."
            )
        if (not prospective and edition.voting_start <= timezone.localdate() <= edition.voting_end
                and edition.chart_show.accepts_at(timezone.now())):
            raise ValueError(
                "Voting is currently open for this edition. "
                "Publish the next edition before its voting period opens."
            )
        from apps.voting.video_countdown import STATION
        if station == STATION and (
            edition.candidates.count() != 100 or edition.candidates.filter(song__video_nominee__isnull=True).exists()
        ):
            raise ValueError("The countdown needs 100 eligible Zimbabwean music videos.")
        if not edition.candidates.exists():
            raise ValueError("Add at least one verified catalogue song before publishing.")
        if edition.candidates.exclude(
            song__station__in=_catalogue_scope(request, station), song__status="verified",
        ).exists():
            raise ValueError("All selected songs must still be verified for this station.")
        if EligibleEdition.objects.filter(
            chart_show=edition.chart_show, status="locked",
            voting_start__lte=edition.voting_end,
            voting_end__gte=edition.voting_start,
        ).exclude(pk=edition.pk).exists():
            raise ValueError("A published edition already covers these voting dates.")
        # Pending new-song proposals do not hold up a presenter's verified list.
        # Admin verification of such proposals remains separate and cannot
        # retroactively add a song to an already-published edition.
        edition.status = "locked"
        edition.approved_by = request.user
        edition.approved_at = timezone.now()
        edition.eligible_from = edition.approved_at if prospective else None
        edition.note = ""
        edition.save(update_fields=[
            "status", "approved_by", "approved_at", "eligible_from", "note", "updated_at",
        ])
        show = edition.chart_show
        if not prospective and not show.eligibility_enforced:
            show.eligibility_enforced = True
            show.save(update_fields=["eligibility_enforced", "updated_at"])
        ReviewAudit.objects.create(
            station=station, actor=request.user, action="edition_published",
            details={"edition_id": edition.pk, "show_id": edition.chart_show_id,
                     "candidate_count": edition.candidates.count()},
        )
    return JsonResponse({"ok": True, "status": edition.status,
                         "published_by": request.user.username})


@require_POST
@api_access("admin")
def review_suggestion(request):
    data = json.loads(request.body)
    proposal_id, action = data.get("suggestion_id"), data.get("action")
    if type(proposal_id) is not int or action not in ("accept", "reject"):
        raise ValueError("Invalid suggestion review.")
    with transaction.atomic():
        station = get_active_station(request)
        lock_station(station)
        proposal = CandidateSongSuggestion.objects.select_for_update().filter(
            pk=proposal_id, edition__station=station, status="pending"
        ).select_related("edition").first()
        if not proposal:
            raise ValueError("Suggestion not found or already reviewed.")
        song = None
        if action == "accept":
            song_id = data.get("song_id")
            if type(song_id) is not int:
                raise ValueError("Choose a verified catalogue song to accept.")
            song = _catalogue(request, station).filter(pk=song_id).first()
            if not song:
                raise ValueError("Verify the proposed song in the catalogue first.")
            # Verification after publication never changes the frozen list.
            if proposal.edition.status != "locked":
                EditionCandidate.objects.get_or_create(
                    edition=proposal.edition, song=song,
                )
        proposal.status = "accepted" if song else "rejected"
        proposal.matched_song = song
        proposal.reviewed_by = request.user
        proposal.reviewed_at = timezone.now()
        proposal.save(update_fields=[
            "status", "matched_song", "reviewed_by", "reviewed_at",
        ])
        ReviewAudit.objects.create(
            station=station, actor=request.user, action="suggestion_reviewed",
            details={"suggestion_id": proposal.pk, "action": action,
                     "song_id": song.pk if song else None},
        )
    return JsonResponse({"ok": True})


@require_POST
@api_access("admin")
def review_edition(request):
    """Retired endpoint kept to give older clients an actionable response."""
    return JsonResponse({
        "error": "Administrator shortlist approval has been retired. "
                 "The presenter publishes the eligible list directly.",
    }, status=410)
