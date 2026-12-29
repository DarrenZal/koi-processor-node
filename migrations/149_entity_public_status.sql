-- 149_entity_public_status.sql
--
-- Precomputed entity visibility for the entity-graph privacy filter
-- (entity-graph-privacy.ts). The anonymous-visibility rule derives an entity's privacy
-- from the documents it is linked to, via koi_entity_chunk_links.entity_uri ->
-- koi_memories. On a large node koi_entity_chunk_links has millions of rows, and
-- evaluating that rule per neighbor inside the neighborhood query took seconds for a
-- well-linked entity. This matview precomputes it once (one row per entity_uri that has
-- >=1 document link), turning the filter into an index lookup.
--
-- has_public_link is TRUE iff at least one linked document resolves to a public
-- koi_memories row (is_private FALSE or NULL). An entity with no document links is
-- absent from the view and is therefore treated as visible (not private-only).
--
-- Refreshed on an interval by koi-query-api.ts
-- (REFRESH MATERIALIZED VIEW CONCURRENTLY entity_public_status). The unique index is
-- required for CONCURRENTLY and serves the entity-graph filter's lookup by entity_uri.
-- The view is created WITH DATA (populated immediately), so the first CONCURRENTLY
-- refresh is valid.
--
-- Ported from regen-network/koi-processor's migration 067_entity_public_status.sql and
-- renumbered to 149, because this repository numbers its migrations independently.

CREATE MATERIALIZED VIEW IF NOT EXISTS entity_public_status AS
SELECT l.entity_uri,
       bool_or(m.rid IS NOT NULL AND (m.is_private = FALSE OR m.is_private IS NULL)) AS has_public_link
FROM koi_entity_chunk_links l
LEFT JOIN koi_memories m ON m.rid = l.document_rid
GROUP BY l.entity_uri;

CREATE UNIQUE INDEX IF NOT EXISTS entity_public_status_uri
  ON entity_public_status (entity_uri);
