-- 149_entity_public_status_down.sql
--
-- Reverse of 149_entity_public_status.sql. Dropping the materialized view also drops
-- its unique index. koi-query-api.ts's entity-graph privacy filter reads this view, so
-- only run this down migration alongside reverting that code.

DROP MATERIALIZED VIEW IF EXISTS entity_public_status;
