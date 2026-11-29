from django.db import migrations


def preserve_access(apps, schema_editor):
    grants = apps.get_model("accounts", "StaffAccess").objects.using(
        schema_editor.connection.alias
    )
    for grant in grants.all().iterator():
        rights = set(grant.privileges)
        rights.update(("view_overview", "view_shows"))
        if grant.role in ("manager", "presenter"):
            rights.update(("view_eligible", "catalogue"))
        if grant.role == "presenter":
            rights.add("incoming")
        if "review" in rights:
            rights.add("view_review")
        if "eligible" in rights:
            rights.update(("view_eligible", "publish_eligible"))
        grant.privileges = sorted(rights)
        grant.save(update_fields=["privileges"])


class Migration(migrations.Migration):
    dependencies = [("accounts", "0009_manager_station_operations")]
    operations = [migrations.RunPython(preserve_access, migrations.RunPython.noop)]
