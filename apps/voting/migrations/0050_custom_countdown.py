from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [("voting", "0049_early_voting_closure")]
    operations = [
        migrations.AddField(model_name="chartshow", name="custom_countdown",
                            field=models.JSONField(default=dict, blank=True)),
        migrations.AddField(model_name="weeklychart", name="custom_countdown",
                            field=models.JSONField(default=dict, blank=True)),
    ]
