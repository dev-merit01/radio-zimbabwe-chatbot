"""Project the parent role onto station links so unique indexes can enforce both limits."""
from django.db import migrations


def install(apps, schema_editor):
    db = schema_editor.connection
    links = "user_station_access"
    grants = "accounts_staffaccess"
    with db.cursor() as cur:
        if db.vendor == "postgresql":
            # Keep grant edits and station assignments stable through backfill and trigger installation.
            cur.execute(f"LOCK TABLE {grants}, {links} IN SHARE ROW EXCLUSIVE MODE")
        # Refuse to choose between real incumbents, including disabled accounts.
        for column in ("broadcaststation_id", "staffaccess_id"):
            cur.execute(f"""SELECT {column} FROM {links} l JOIN {grants} g ON g.id=l.staffaccess_id
                WHERE g.role='manager' GROUP BY {column} HAVING COUNT(*) > 1""")
            conflicts = [str(row[0]) for row in cur.fetchall()]
            if conflicts:
                raise RuntimeError(f"Conflicting manager assignments ({column}): " + ", ".join(conflicts))
        cur.execute(f"ALTER TABLE {links} ADD COLUMN manager_link boolean NOT NULL DEFAULT FALSE")
        cur.execute(f"UPDATE {links} SET manager_link=TRUE WHERE staffaccess_id IN (SELECT id FROM {grants} WHERE role='manager')")
        cur.execute(f"CREATE UNIQUE INDEX one_manager_per_station ON {links}(broadcaststation_id) WHERE manager_link")
        cur.execute(f"CREATE UNIQUE INDEX one_station_per_manager ON {links}(staffaccess_id) WHERE manager_link")
        if db.vendor == "postgresql":
            cur.execute(f"""
                CREATE FUNCTION airvote_manager_link() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    SELECT role='manager' INTO STRICT NEW.manager_link FROM {grants}
                    WHERE id=NEW.staffaccess_id FOR NO KEY UPDATE;
                    RETURN NEW;
                END $$;
                CREATE TRIGGER manager_link BEFORE INSERT OR UPDATE ON {links}
                    FOR EACH ROW EXECUTE FUNCTION airvote_manager_link();
                CREATE FUNCTION airvote_manager_role() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    UPDATE {links} SET manager_link=(NEW.role='manager') WHERE staffaccess_id=NEW.id;
                    RETURN NEW;
                END $$;
                CREATE TRIGGER manager_role AFTER UPDATE OF role ON {grants} FOR EACH ROW
                    WHEN (OLD.role IS DISTINCT FROM NEW.role) EXECUTE FUNCTION airvote_manager_role();
            """)
        elif db.vendor == "sqlite":
            for event in ("INSERT", "UPDATE OF staffaccess_id, broadcaststation_id"):
                name = event.split()[0].lower()
                cur.execute(f"""CREATE TRIGGER manager_link_{name} AFTER {event} ON {links} BEGIN
                    SELECT RAISE(ABORT, 'Station already has a manager or manager has a station')
                    WHERE (SELECT role FROM {grants} WHERE id=NEW.staffaccess_id)='manager'
                    AND EXISTS (SELECT 1 FROM {links} WHERE manager_link AND id!=NEW.id
                        AND (broadcaststation_id=NEW.broadcaststation_id OR staffaccess_id=NEW.staffaccess_id));
                    UPDATE {links} SET manager_link=(SELECT role='manager' FROM {grants} WHERE id=NEW.staffaccess_id)
                    WHERE id=NEW.id;
                END""")
            cur.execute(f"""CREATE TRIGGER manager_role AFTER UPDATE OF role ON {grants} BEGIN
                UPDATE {links} SET manager_link=(NEW.role='manager') WHERE staffaccess_id=NEW.id;
            END""")
        else:
            raise RuntimeError("Manager assignments require PostgreSQL or SQLite.")


def uninstall(apps, schema_editor):
    with schema_editor.connection.cursor() as cur:
        if schema_editor.connection.vendor == "postgresql":
            cur.execute("DROP FUNCTION airvote_manager_link() CASCADE")
            cur.execute("DROP FUNCTION airvote_manager_role() CASCADE")
        else:
            for name in ("manager_link_insert", "manager_link_update", "manager_role"):
                cur.execute(f"DROP TRIGGER {name}")
        cur.execute("DROP INDEX one_manager_per_station")
        cur.execute("DROP INDEX one_station_per_manager")
        cur.execute("ALTER TABLE user_station_access DROP COLUMN manager_link")


class Migration(migrations.Migration):
    dependencies = [("accounts", "0013_station_admin_access")]
    operations = [migrations.RunPython(install, uninstall)]
