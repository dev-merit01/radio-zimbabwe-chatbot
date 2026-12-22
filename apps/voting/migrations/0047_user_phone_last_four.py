from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [("voting", "0046_video_countdown")]
    operations = [
        migrations.AddField(
            model_name="user",
            name="phone_last_four",
            field=models.CharField(blank=True, max_length=4, null=True),
        ),
    ]
