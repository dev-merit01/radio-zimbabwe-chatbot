from django.db import migrations


def grant_song_management(apps, schema_editor):
    grants = apps.get_model("accounts", "StaffAccess").objects.using(schema_editor.connection.alias)
    operational_rights = {"add_songs", "eligible", "publish_eligible", "review", "publish", "shows"}
    for grant in grants.filter(role="manager", selected_shows_only=False).iterator():
        rights = set(grant.privileges)
        if "view_review" in rights and rights & operational_rights and "verify_songs" not in rights:
            grant.privileges = [*grant.privileges, "verify_songs"]
            grant.save(update_fields=["privileges"])


class Migration(migrations.Migration):
    dependencies = [("accounts", "0011_alter_staffaccess_role")]
    operations = [migrations.RunPython(grant_song_management, migrations.RunPython.noop)]
