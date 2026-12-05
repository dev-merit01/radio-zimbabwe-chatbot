from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [("voting", "0033_cleanedsong_catalogue_year")]

    operations = [
        migrations.AddField(
            model_name="songalias",
            name="reviewed_identity",
            field=models.JSONField(blank=True, null=True),
        ),
    ]
