"""Provision the closed Zimbabwe video countdown without modifying existing programmes."""
import csv
from pathlib import Path

from django.conf import settings
from django.core.management.base import BaseCommand, CommandError
from django.db import transaction

from apps.accounts.models import BroadcastStation
from apps.licensing.models import CompanyStation
from apps.voting.models import ChartShow, CleanedSong, VideoNominee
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
            if show.eligible_editions.filter(status="locked").exists():
                return
        else:
            if BroadcastStation.objects.filter(bird_number=NUMBER).exists() or routes.get(NUMBER, routes.get("+" + NUMBER)) not in (None, STATION):
                raise CommandError("The reserved video number already belongs to another route.")
            if BroadcastStation.objects.filter(slug=STATION).exists():
                raise CommandError("An existing station already uses the video countdown ID.")
            owner = CompanyStation.objects.get(station_slug="radio_zimbabwe")
            BroadcastStation.objects.create(slug=STATION, name="ZBC TOP 50", bird_number=NUMBER, is_active=True)
            CompanyStation.objects.create(station_slug=STATION, company_id=owner.company_id)
            ChartShow.objects.create(station=STATION, name="ZBC TOP 50", code=CODE, kind="year_end",
                                     schedule_mode="campaign", chart_size=50, daily_limit=5, eligibility_enforced=True)
        path = Path(__file__).resolve().parents[2] / "data" / "video_top50_2026.csv"
        with path.open(encoding="utf-8", newline="") as source:
            rows = list(csv.DictReader(source))
        if len(rows) != 100 or len({video_key(r["artist"] + " - " + r["title"]) for r in rows}) != 100:
            raise CommandError("Expected 100 distinct starter videos.")
        for row in rows:
            if VideoNominee.objects.filter(youtube_id=row["youtube_id"]).exists():
                continue
            song = CleanedSong.objects.create(station=STATION, artist=row["artist"], title=row["title"],
                                              status="verified", catalogue_year=2026)
            VideoNominee.objects.create(song=song, youtube_id=row["youtube_id"], credited_artist=row["credited_artist"],
                                        chart_date=row["chart_date"], chart_rank=row["chart_rank"])
        self.stdout.write("Prepared ZBC TOP 50 and its 100-video catalogue.")
