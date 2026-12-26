from datetime import date

import pytest

from apps.charts.show_rankings import ranked_songs, show_totals
from apps.voting.models import ChartShow, CleanedSong, EditionScoreAdjustment


@pytest.mark.django_db
def test_pfm50_carry_can_rank_before_first_ballot():
    show, _ = ChartShow.objects.get_or_create(
        station="power_fm", code="PFM50", defaults={"name": "Power FM Top 50", "kind": "year_end"})
    song = CleanedSong.objects.create(station="power_fm", title="Carry test", artist="Test artist",
                                     canonical_name="Test artist - Carry test", status="verified")
    start, day = date(2026, 11, 26), date(2026, 12, 26)
    EditionScoreAdjustment.objects.create(chart_show=show, cleaned_song=song, period_start=start,
                                          applied_on=day, baseline_votes=0, bonus_points=91)
    counts, bonuses = show_totals(show, start, day)
    assert counts == {song.pk: 0}
    assert ranked_songs(show, start, day, counts=counts, bonuses=bonuses) == [(song, 0)]
    assert not ranked_songs(show, start, day, counts=counts, bonuses={})
    assert song.pk not in show_totals(show, start, date(2026, 12, 25))[0]
