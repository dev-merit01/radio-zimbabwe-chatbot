from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [("voting", "0041_ballot_decision")]
    operations = [
        migrations.AddField(
            model_name="eligibleedition", name="eligible_from",
            field=models.DateTimeField(null=True, blank=True),
        ),
    ]
