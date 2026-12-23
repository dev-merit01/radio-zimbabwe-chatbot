from django.db import migrations, models
import django.db.models.deletion


class Migration(migrations.Migration):
    dependencies = [("voting", "0048_video_release_and_write_ins")]
    operations = [
        migrations.CreateModel(
            name="EarlyVotingClosure",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("closed_at", models.DateTimeField()),
                ("scheduled_close", models.DateTimeField()),
                ("show", models.ForeignKey(on_delete=django.db.models.deletion.PROTECT, related_name="early_closures", to="voting.chartshow")),
            ],
            options={"constraints": [models.UniqueConstraint(fields=("show", "scheduled_close"), name="unique_early_show_close")]},
        ),
    ]
