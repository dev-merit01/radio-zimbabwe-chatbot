from django.db import migrations


def update_manager_access(apps, schema_editor):
    grants = apps.get_model("accounts", "StaffAccess").objects.using(schema_editor.connection.alias)
    for grant in grants.filter(role="manager").iterator():
        privileges = [key for key in grant.privileges if key not in {"presenters", "staff"}]
        if set(grant.privileges) == {"export", "review", "archives"}:
            privileges.extend(["incoming", "eligible", "publish", "shows"])
        if privileges != grant.privileges:
            grant.privileges = privileges
            grant.save(update_fields=["privileges"])


class Migration(migrations.Migration):
    dependencies = [("accounts", "0008_director_incoming")]
    operations = [migrations.RunPython(update_manager_access, migrations.RunPython.noop)]
