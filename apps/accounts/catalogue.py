from django.contrib import messages
from django.core import signing
from django.core.exceptions import PermissionDenied
from django.shortcuts import redirect
from django.views.decorators.debug import sensitive_post_parameters
from defusedxml.common import DefusedXmlException
from openpyxl.utils.exceptions import InvalidFileException
from xml.etree.ElementTree import ParseError
from zipfile import BadZipFile

from apps.charts.excel import chart_workbook
from apps.voting.catalogue_additions import add_verified, excel_rows, preview, song_names
from .staff_policy import require_privilege


def catalogue_template(user):
    require_privilege(user, "add_songs")
    response = chart_workbook(("Artist", "Song title"), ())
    response["Content-Disposition"] = 'attachment; filename="airvote-song-template.xlsx"'
    return response


@sensitive_post_parameters("preview_token")
def catalogue_action(request, context):
    require_privilege(request.user, "add_songs")
    station = context["selected_station"]
    if not station:
        raise PermissionDenied
    action = request.POST.get("action")
    salt = f"catalogue-preview:{request.user.pk}:{station.pk}"
    try:
        if action == "manual_song":
            entry = song_names(request.POST.get("artist"), request.POST.get("title"))
            added = add_verified(station.pk, request.user, [entry], source="manual")
            message = "Song added and verified." if added else "This song is already in the shared catalogue."
        elif action == "preview_songs":
            workbook = request.FILES.get("workbook")
            rows, context["skipped_sheets"] = excel_rows(
                workbook, artist_column=request.POST.get("artist_column", ""),
                title_column=request.POST.get("title_column", ""),
                first_row=request.POST.get("first_row", ""), sheet_name=request.POST.get("sheet_name", ""),
            )
            context["workbook_name"] = workbook.name
            result = preview(station.pk, rows)
            context["import_preview"] = result
            candidates = [(n, a, t) for n, a, t, _ in result["similar"]]
            context["preview_token"] = signing.dumps((result["ready"], candidates), salt=salt, compress=True)
            return None
        elif action == "import_songs":
            ready, similar = signing.loads(request.POST.get("preview_token", ""), salt=salt, max_age=3600)
            chosen = set(request.POST.getlist("include"))
            ready.extend((a, t) for row, a, t in similar if str(row) in chosen)
            added = add_verified(station.pk, request.user, ready, source="excel")
            message = f"{len(added)} new song{'s' if len(added) != 1 else ''} added and verified."
            if len(added) < len(ready):
                message += f" Skipped {len(ready) - len(added)} already in the catalogue."
        else:
            raise PermissionDenied
    except signing.BadSignature:
        context["catalogue_error"] = "This preview has expired or changed. Select the workbook again."
    except (ParseError, DefusedXmlException, InvalidFileException, BadZipFile, KeyError, IndexError, OSError):
        context["catalogue_error"] = "The workbook could not be read. Save it again as .xlsx."
    except ValueError as exc:
        context["catalogue_error"] = str(exc)
    else:
        messages.success(request, message)
        return redirect(request.get_full_path())
    context["failed_action"] = action
    return None
