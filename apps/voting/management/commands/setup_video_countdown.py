"""Provision the closed Zimbabwe video countdown without modifying existing programmes."""
import csv
from datetime import date
from pathlib import Path

from django.conf import settings
from django.core.management.base import BaseCommand, CommandError
from django.db import transaction
from django.utils import timezone

from apps.accounts.models import BroadcastStation
from apps.licensing.models import CompanyStation
from apps.voting.models import ChartShow, CleanedSong, EditionCandidate, ReviewAudit, VideoNominee
from apps.voting.pipeline import lock_station
from apps.voting.video_countdown import CODE, NUMBER, STATION, video_key


class Command(BaseCommand):
    help = __doc__

    def add_arguments(self, parser):
        parser.add_argument("--if-zbc", action="store_true", help="Only provision on the routed Radio Zimbabwe installation.")

    @transaction.atomic
    def handle(self, *args, **options):
        radio_number = "263790603340"
        routes = settings.BIRD_NUMBER_STATION_MAP or {}
        if options["if_zbc"] and not (
            routes.get(radio_number, routes.get("+" + radio_number)) == "radio_zimbabwe"
            or BroadcastStation.objects.filter(slug="radio_zimbabwe", bird_number=radio_number).exists()
        ):
            return
        lock_station(STATION)
        show = ChartShow.objects.filter(station=STATION, code=CODE).first()
        if show:
            ChartShow.objects.filter(pk=show.pk).exclude(name="ZBC TOP 50").update(name="ZBC TOP 50")
            BroadcastStation.objects.filter(slug=STATION).exclude(name="ZBC TOP 50").update(name="ZBC TOP 50")
            if ReviewAudit.objects.filter(station=STATION, action="video_2026_catalogue_200").exists():
                return
        else:
            if BroadcastStation.objects.filter(bird_number=NUMBER).exists() or routes.get(NUMBER, routes.get("+" + NUMBER)) not in (None, STATION):
                raise CommandError("The reserved video number already belongs to another route.")
            if BroadcastStation.objects.filter(slug=STATION).exists():
                raise CommandError("An existing station already uses the video countdown ID.")
            owner = CompanyStation.objects.get(station_slug="radio_zimbabwe")
            BroadcastStation.objects.create(slug=STATION, name="ZBC TOP 50", bird_number=NUMBER, is_active=True)
            CompanyStation.objects.create(station_slug=STATION, company_id=owner.company_id)
            show = ChartShow.objects.create(station=STATION, name="ZBC TOP 50", code=CODE, kind="year_end",
                                     schedule_mode="campaign", chart_size=50, daily_limit=5, eligibility_enforced=True)
        path = Path(__file__).resolve().parents[2] / "data" / "video_top50_2026.csv"
        with path.open(encoding="utf-8", newline="") as source:
            rows = list(csv.DictReader(source))
        keys = {video_key(row["artist"] + " - " + row["title"]) for row in rows}
        ids = {row["youtube_id"] for row in rows}
        if len(rows) != 200 or len(keys) != 200 or len(ids) != 200:
            raise CommandError("Expected 200 distinct releases.")
        featured = []
        for row in rows:
            released = date.fromisoformat(row["released_on"])
            if released.year != 2026:
                raise CommandError("The ZBC video catalogue accepts 2026 releases only.")
            nominee = VideoNominee.objects.select_related("song").filter(youtube_id=row["youtube_id"]).first()
            if nominee and (nominee.song.station != STATION or nominee.song.status != "verified"):
                raise CommandError("Review the conflicting video registration before publishing.")
            if nominee is None:
                song, _ = CleanedSong.objects.get_or_create(
                    station=STATION, canonical_name=f"{row['artist']} - {row['title']}",
                    defaults={"artist": row["artist"], "title": row["title"], "status": "verified", "catalogue_year": 2026},
                )
                if song.status != "verified":
                    raise CommandError("An existing recording requires review.")
                nominee = VideoNominee(song=song, youtube_id=row["youtube_id"], credited_artist=row["credited_artist"])
            nominee.chart_date = row["chart_date"] or None
            nominee.chart_rank = int(row["chart_rank"]) if row["chart_rank"] else None
            nominee.released_on = released
            nominee.featured = True
            nominee.save()
            featured.append(nominee.song_id)
        # Replace only shortlist membership. Ballots and archived editions keep their records.
        for edition in show.eligible_editions.filter(status="locked", voting_end__gte=timezone.localdate()):
            edition.candidates.exclude(song_id__in=featured).delete()
            EditionCandidate.objects.bulk_create(
                [EditionCandidate(edition=edition, song_id=pk) for pk in featured], ignore_conflicts=True,
            )
        ReviewAudit.objects.create(station=STATION, action="video_2026_catalogue_200",
                                   details={"candidate_count": len(featured)})
        self.stdout.write("Prepared the 200-video ZBC catalogue for 2026.")
