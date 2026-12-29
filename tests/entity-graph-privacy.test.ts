// bun test tests/entity-graph-privacy.test.ts
//
// The entity-graph endpoints (resolve, neighborhood, and POST /api/koi/entity)
// must hide "private-only" entities -- those linked only to private documents --
// from anonymous callers, and must not 500 on the alias lookup. These are pure
// SQL-fragment builders, so the generated SQL is asserted directly, with no DB.
//
// Privacy is derived once into the entity_public_status materialized view (migration
// 149) and the builders read that view, so the filter is an index lookup by entity_uri
// rather than a per-edge scan of the millions of rows in koi_entity_chunk_links.
//
// NEGATIVE CONTROLS: every filter returns "" for an authenticated caller (full
// graph); the builders no longer touch koi_entity_chunk_links / koi_memories at query
// time (that would reintroduce the 6-10s hub latency); and the alias parameter is a
// plain lowercased string, never the JSON array the old `aliases @> $n::jsonb` code
// bound (which 500'd every resolve call).
import { describe, expect, test } from "bun:test";
import {
  entityIsPrivateOnlySql,
  entityVisibleToAnonSql,
  entityResolvePrivacyClause,
  neighborhoodEdgePrivacyClause,
  aliasLookupParam,
} from "../entity-graph-privacy.ts";

const PRIVATE_ONLY = (uri: string) =>
  `EXISTS (SELECT 1 FROM entity_public_status s` +
  ` WHERE s.entity_uri = ${uri} AND s.has_public_link = FALSE)`;

describe("entityIsPrivateOnlySql", () => {
  test("reads the precomputed view, keyed on the given uri expression", () => {
    expect(entityIsPrivateOnlySql("es.fuseki_uri")).toBe(PRIVATE_ONLY("es.fuseki_uri"));
  });
  test("derives privacy from the entity_public_status view, not the raw tables", () => {
    const sql = entityIsPrivateOnlySql("$1");
    expect(sql).toContain("entity_public_status");
    expect(sql).toContain("has_public_link = FALSE");
  });
  test("does NOT scan koi_entity_chunk_links / koi_memories at query time (perf regression guard)", () => {
    const sql = entityIsPrivateOnlySql("$1");
    expect(sql).not.toContain("koi_entity_chunk_links");
    expect(sql).not.toContain("koi_memories");
  });
  test("never uses the jsonb operator that broke resolve", () => {
    expect(entityIsPrivateOnlySql("$1")).not.toContain("jsonb");
    expect(entityIsPrivateOnlySql("$1")).not.toContain("@>");
  });
});

describe("entityVisibleToAnonSql", () => {
  test("is the negation of private-only", () => {
    expect(entityVisibleToAnonSql("entity_registry.fuseki_uri")).toBe(
      `(NOT ${PRIVATE_ONLY("entity_registry.fuseki_uri")})`,
    );
  });
});

describe("entityResolvePrivacyClause", () => {
  test("authenticated callers get no filter (full graph)", () => {
    expect(entityResolvePrivacyClause(true)).toBe("");
    expect(entityResolvePrivacyClause(true, "e.fuseki_uri")).toBe("");
  });
  test("anonymous callers get an ' AND <visible>' clause on entity_registry by default", () => {
    expect(entityResolvePrivacyClause(false)).toBe(
      ` AND (NOT ${PRIVATE_ONLY("entity_registry.fuseki_uri")})`,
    );
  });
  test("anonymous clause honors a custom uri expression", () => {
    expect(entityResolvePrivacyClause(false, "e.fuseki_uri")).toBe(
      ` AND (NOT ${PRIVATE_ONLY("e.fuseki_uri")})`,
    );
  });
  test("the clause begins with ' AND ' so it can be appended to a WHERE group", () => {
    expect(entityResolvePrivacyClause(false).startsWith(" AND ")).toBe(true);
  });
});

describe("neighborhoodEdgePrivacyClause", () => {
  test("authenticated callers get no filter (full graph)", () => {
    expect(neighborhoodEdgePrivacyClause(true)).toBe("");
    expect(neighborhoodEdgePrivacyClause(true, "$3")).toBe("");
  });
  test("anonymous callers drop edges whose neighbor (the non-resolved end) is private-only", () => {
    const other = "(CASE WHEN r.subject_entity_id = $1 THEN r.object_entity_id ELSE r.subject_entity_id END)";
    expect(neighborhoodEdgePrivacyClause(false)).toBe(
      ` AND NOT EXISTS (SELECT 1 FROM entity_registry es WHERE es.id = ${other} AND ${PRIVATE_ONLY("es.fuseki_uri")})`,
    );
  });
  test("honors a custom resolved-id parameter", () => {
    expect(neighborhoodEdgePrivacyClause(false, "$5")).toContain("r.subject_entity_id = $5");
  });
  test("checks the neighbor via the precomputed view, not the resolved entity, and never uses jsonb", () => {
    const sql = neighborhoodEdgePrivacyClause(false);
    expect(sql).toContain("FROM entity_registry es");
    expect(sql).toContain("entity_public_status");
    expect(sql).not.toContain("koi_entity_chunk_links");
    expect(sql).not.toContain("jsonb");
  });
});

describe("aliasLookupParam", () => {
  test("lowercases the label", () => {
    expect(aliasLookupParam("Regen Network")).toBe("regen network");
    expect(aliasLookupParam("BCT")).toBe("bct");
  });
  test("is a plain string, not the JSON array the jsonb code bound (regression guard)", () => {
    const param = aliasLookupParam("Regen");
    expect(param).toBe("regen");
    expect(param.includes("[")).toBe(false);
    expect(param.includes('"')).toBe(false);
  });
});
