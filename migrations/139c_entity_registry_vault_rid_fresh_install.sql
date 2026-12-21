\set ON_ERROR_STOP on
-- Set first, so that a psql older than 10 (no \if) stops here instead of running the body.

-- Migration 139c: entity_registry.vault_rid for fresh personal installs
--
-- The API reads and writes entity_registry.vault_rid (entity registration, the merge
-- and retype routes, retrieval), but no migration creates it: personal_ingest_api adds
-- it at startup with ALTER TABLE ... ADD COLUMN IF NOT EXISTS. A database built by the
-- migration chain alone, as the test gate builds one, lacks it until the API has
-- started once, so code that touches it failed with UndefinedColumnError. This adds the
-- column as the startup code does (text, nullable, no default).
--
-- Fresh-install only: a no-op unless scripts/run_migrations.sh is building an empty
-- personal_koi database (koi.fresh_install=on and the koi_fresh_install_in_progress marker).
-- Applied any other way, for example psql -f against a live database, it does nothing.

SELECT (coalesce(current_setting('koi.fresh_install', true), '') = 'on'
        AND current_database() = 'personal_koi'
        AND to_regclass('public.koi_fresh_install_in_progress') IS NOT NULL) AS koi_fresh_install \gset
\if :koi_fresh_install
ALTER TABLE entity_registry ADD COLUMN IF NOT EXISTS vault_rid TEXT;
\else
\echo 'not a fresh personal_koi install in progress: nothing to do'
\endif
