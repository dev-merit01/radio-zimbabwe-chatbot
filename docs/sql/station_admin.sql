-- PostgreSQL SQL for accounts.0013 and voting.0040. Apply through Django migrate.
BEGIN;
--
-- Alter field role on staffaccess
--
ALTER TABLE "accounts_staffaccess" ALTER COLUMN "role" TYPE varchar(16);
--
-- Alter field stations on staffaccess
--
ALTER TABLE "accounts_staffaccess_stations" RENAME TO "user_station_access";
--
-- Create constraint station_admin_explicit_stations on model staffaccess
--
ALTER TABLE "accounts_staffaccess" ADD CONSTRAINT "station_admin_explicit_stations" CHECK ((NOT ("role" = 'station_admin') OR (NOT "network_access" AND NOT "selected_shows_only")));
COMMIT;
BEGIN;
--
-- Raw SQL operation
--

            INSERT INTO accounts_broadcaststation
                (slug, name, is_active, logo_url, created_at, updated_at)
            SELECT old.station, old.station, FALSE, '', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP
            FROM (SELECT station FROM voting_rawvote UNION SELECT station FROM voting_cleanedsong) old
            WHERE NOT EXISTS (SELECT 1 FROM accounts_broadcaststation s WHERE s.slug = old.station)
            ;
--
-- Alter field station on cleanedsong
--
ALTER TABLE "voting_cleanedsong" ADD CONSTRAINT "voting_cleanedsong_station_5296259f_fk_accounts_" FOREIGN KEY ("station") REFERENCES "accounts_broadcaststation" ("slug") DEFERRABLE INITIALLY DEFERRED;
--
-- Alter field ai_status on rawvote
--
-- (no-op)
--
-- Alter field station on rawvote
--
ALTER TABLE "voting_rawvote" ADD CONSTRAINT "voting_rawvote_station_8027da86_fk_accounts_" FOREIGN KEY ("station") REFERENCES "accounts_broadcaststation" ("slug") DEFERRABLE INITIALLY DEFERRED;
COMMIT;
