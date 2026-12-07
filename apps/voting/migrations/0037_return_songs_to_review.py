from django.db import migrations, models


def return_to_review(apps, schema_editor):
    songs = apps.get_model("voting", "CleanedSong").objects.using(schema_editor.connection.alias)
    station = songs.filter(station="radio_zimbabwe")
    restored = station.filter(status="unidentified").update(status="pending", auto_review_after=None)
    station.filter(status="pending", auto_review_after__isnull=False).update(auto_review_after=None)
    print(f"Radio Zimbabwe songs returned to review: {restored}")


class Migration(migrations.Migration):
    dependencies = [("voting", "0036_automatic_song_review")]
    operations = [
        migrations.RunPython(return_to_review, migrations.RunPython.noop),
        migrations.AlterField(
            model_name="cleanedsong", name="status",
            field=models.CharField(
                choices=[("pending", "Pending Review"), ("verified", "Verified"), ("rejected", "Rejected")],
                default="pending", max_length=16,
            ),
        ),
    ]
