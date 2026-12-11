"""POST /entities/merge through the real route: refusals, optional tables, concurrent merges.

Needs KOI_TEST_DATABASE_URL; skips otherwise. Rows use unique URIs and are removed afterwards.
"""
import asyncio
import json
from types import SimpleNamespace
import uuid

import asyncpg
import httpx
import pytest
from fastapi import FastAPI

from api.routers import admin_router
from tests import koi_test_targets as targets

pytestmark = pytest.mark.anyio
TOKEN = "entity-merge-route-test-token"


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
async def route(monkeypatch):
    monkeypatch.setenv("KOI_CLAIMS_SERVICE_TOKEN", TOKEN)
    pool = await asyncpg.create_pool(targets.database_url(), min_size=2, max_size=8, command_timeout=30)
    app = FastAPI()
    app.include_router(admin_router.create_router(pool), prefix="/entities")
    state = SimpleNamespace(pool=pool, uris=[], docs=[])
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    async with httpx.AsyncClient(transport=transport, base_url="http://node", timeout=60,
                                 headers={"Authorization": f"Bearer {TOKEN}"}) as client:
        state.client = client
        yield state
    async with pool.acquire() as conn:
        await conn.execute("DELETE FROM document_entity_links WHERE document_rid = ANY($1)", state.docs)
        await conn.execute("DELETE FROM entity_merge_log WHERE loser_uri = ANY($1) OR survivor_uri = ANY($1)", state.uris)
        await conn.execute("UPDATE entity_registry SET merged_into = NULL WHERE fuseki_uri = ANY($1)", state.uris)
        await conn.execute("DELETE FROM entity_registry WHERE fuseki_uri = ANY($1)", state.uris)
    await pool.close()


async def _entity(route, text):
    uri = f"orn:personal-koi.entity:concept-merge-route-{uuid.uuid4().hex[:12]}"
    route.uris.append(uri)
    async with route.pool.acquire() as conn:
        size = await conn.fetchval("SELECT atttypmod FROM pg_attribute WHERE attrelid = 'entity_registry'::regclass AND attname = 'embedding'")
        await conn.execute(
            "INSERT INTO entity_registry (fuseki_uri, entity_text, entity_type, normalized_text, embedding) "
            "VALUES ($1, $2, 'Concept', $3, array_fill(0.001::real, ARRAY[$4::int])::vector)",
            uri, text, text.lower(), size)
    return uri


def _merge(route, survivor, loser):
    return route.client.post("/entities/merge", json={"survivor_uri": survivor, "loser_uri": loser, "dry_run": False})


async def _merged_into(route, uri):
    async with route.pool.acquire() as conn:
        return await conn.fetchval("SELECT merged_into FROM entity_registry WHERE fuseki_uri = $1", uri)


async def test_merge_works_whichever_optional_tables_exist(route):
    a = await _entity(route, f"Merge Route A {uuid.uuid4().hex[:8]}")
    b = await _entity(route, f"Merge Route B {uuid.uuid4().hex[:8]}")
    r = await _merge(route, a, b)
    assert r.status_code == 200, r.text
    assert await _merged_into(route, b) == a


async def test_persona_refusal_is_a_409_and_changes_nothing(route):
    survivor = await _entity(route, f"Merge Route Elsewhere {uuid.uuid4().hex[:8]}")
    persona = await _entity(route, f"Merge Route Person {uuid.uuid4().hex[:8]} (via Platform)")
    r = await _merge(route, survivor, persona)
    assert r.status_code == 409, r.text
    assert await _merged_into(route, persona) is None


async def test_serial_opposing_merges_are_refused(route):
    a = await _entity(route, f"Merge Route C {uuid.uuid4().hex[:8]}")
    b = await _entity(route, f"Merge Route D {uuid.uuid4().hex[:8]}")
    assert (await _merge(route, a, b)).status_code == 200
    assert (await _merge(route, b, a)).status_code == 409


@pytest.mark.parametrize("delay", [0.0, 0.002, 0.005, 0.01, 0.02, 0.04])
async def test_opposing_concurrent_merges_never_leave_a_cycle(route, delay):
    for _ in range(5):
        a = await _entity(route, f"Merge Route E {uuid.uuid4().hex[:8]}")
        b = await _entity(route, f"Merge Route F {uuid.uuid4().hex[:8]}")
        first = asyncio.create_task(_merge(route, a, b))
        await asyncio.sleep(delay)
        second = asyncio.create_task(_merge(route, b, a))
        statuses = sorted(r.status_code for r in await asyncio.gather(first, second))
        assert statuses == [200, 409], statuses
        assert not (await _merged_into(route, a) == b and await _merged_into(route, b) == a)


# --- Unmerge restores what the merge deleted (issue #13) ----------------------
# A merge deletes rows: relationships that collide with one the survivor already
# has, and the loser's document link where the survivor links the same document
# (after adding the loser's mention_count to the survivor's link). The assertion
# that matters is that every one of those rows comes back exactly as it was.


def _doc(route, name):
    rid = f"orn:test.doc:merge-route-{name}-{uuid.uuid4().hex[:12]}"
    route.docs.append(rid)
    return rid


def _unmerge(route, merge_log_id, **extra):
    return route.client.post("/entities/unmerge",
                             json={"merge_log_id": merge_log_id, "dry_run": False, **extra})


async def _snapshot(route, uris, docs):
    """Full rows of every link, relationship and pending relationship the test made."""
    out = {}
    async with route.pool.acquire() as conn:
        for table, where, arg in (
            ("document_entity_links", "document_rid = ANY($1)", docs),
            ("entity_relationships", "subject_uri = ANY($1) OR object_uri = ANY($1)", uris),
            ("pending_relationships", "subject_uri = ANY($1) OR object_uri = ANY($1)", uris),
        ):
            rows = await conn.fetch(
                f"SELECT to_jsonb(t)::text AS r FROM {table} t WHERE {where} ORDER BY id", arg)
            out[table] = [json.loads(r["r"]) for r in rows]
    return out


async def _mentions(route, doc, uri):
    async with route.pool.acquire() as conn:
        return await conn.fetchval(
            "SELECT mention_count FROM document_entity_links WHERE document_rid = $1 AND entity_uri = $2",
            doc, uri)


async def _has_rel(route, s, p, o):
    async with route.pool.acquire() as conn:
        return await conn.fetchval(
            "SELECT EXISTS (SELECT 1 FROM entity_relationships "
            "WHERE subject_uri = $1 AND predicate = $2 AND object_uri = $3)", s, p, o)


async def _reported_case(route):
    """The reported reproduction: survivor and loser both link doc-shared and both know other."""
    tag = uuid.uuid4().hex[:8]
    s = await _entity(route, f"Merge Route Survivor {tag}")
    l = await _entity(route, f"Merge Route Loser {tag}")
    o = await _entity(route, f"Merge Route Other {tag}")
    shared, only_loser = _doc(route, "shared"), _doc(route, "only-loser")
    async with route.pool.acquire() as conn:
        await conn.execute(
            "INSERT INTO document_entity_links (document_rid, entity_uri, mention_count) "
            "VALUES ($1, $2, 2), ($1, $3, 3), ($4, $3, 1)", shared, s, l, only_loser)
        await conn.execute(
            "INSERT INTO entity_relationships (subject_uri, predicate, object_uri) "
            "VALUES ($1, 'knows', $3), ($2, 'knows', $3), ($2, 'collaborates_with', $3)", s, l, o)
    return SimpleNamespace(s=s, l=l, o=o, shared=shared, only_loser=only_loser,
                           uris=[s, l, o], docs=[shared, only_loser])


async def _merge_reported_case(route, c):
    r = await _merge(route, c.s, c.l)
    assert r.status_code == 200, r.text
    body = r.json()
    # The merge did delete and fold, or the round trip proves nothing.
    assert body["rewired"]["entity_relationships"]["subject_deduped"] == 1
    assert body["rewired"]["document_entity_links"]["merged"] == 1
    assert body["rewired"]["document_entity_links"]["deduped"] == 1
    assert await _mentions(route, c.shared, c.s) == 5
    assert await _mentions(route, c.shared, c.l) is None
    assert not await _has_rel(route, c.l, "knows", c.o)
    return body["merge_log_id"]


async def test_unmerge_restores_the_rows_the_merge_deleted(route):
    c = await _reported_case(route)
    before = await _snapshot(route, c.uris, c.docs)

    mid = await _merge_reported_case(route, c)
    r = await _unmerge(route, mid)
    assert r.status_code == 200, r.text

    # The reported table, row by row.
    assert await _mentions(route, c.shared, c.s) == 2
    assert await _mentions(route, c.shared, c.l) == 3
    assert await _mentions(route, c.only_loser, c.l) == 1
    assert await _has_rel(route, c.l, "knows", c.o)
    assert await _has_rel(route, c.l, "collaborates_with", c.o)
    # And every column of every row, ids included.
    assert await _snapshot(route, c.uris, c.docs) == before
    assert await _merged_into(route, c.l) is None

    body = r.json()
    assert body["complete"] is True, body
    assert body["not_restored"] == {}
    assert body["restored"]["entity_relationships.deleted_rows_reinserted"] == 1
    assert body["restored"]["document_entity_links.deleted_rows_reinserted"] == 1
    assert body["restored"]["document_entity_links.folded_counts_subtracted"] == 1


async def test_merge_log_holds_deleted_rows_and_counts_only_in_rewired(route):
    c = await _reported_case(route)
    async with route.pool.acquire() as conn:
        rel_id = await conn.fetchval(
            "SELECT id FROM entity_relationships WHERE subject_uri = $1 AND predicate = 'knows'", c.l)
        surv_link = await conn.fetchval(
            "SELECT id FROM document_entity_links WHERE document_rid = $1 AND entity_uri = $2",
            c.shared, c.s)
        loser_link = await conn.fetchval(
            "SELECT id FROM document_entity_links WHERE document_rid = $1 AND entity_uri = $2",
            c.shared, c.l)
    mid = await _merge_reported_case(route, c)

    async with route.pool.acquire() as conn:
        row = await conn.fetchrow("SELECT rewired, reversal FROM entity_merge_log WHERE id = $1", mid)
    rewired, reversal = json.loads(row["rewired"]), json.loads(row["reversal"])

    deletions = reversal.get("deletions") or {}
    assert [r["id"] for r in deletions.get("entity_relationships", [])] == [rel_id]
    assert deletions["entity_relationships"][0]["subject_uri"] == c.l
    assert [r["id"] for r in deletions.get("document_entity_links", [])] == [loser_link]
    assert deletions["document_entity_links"][0]["mention_count"] == 3
    assert reversal["folded_counts"] == [{"id": str(surv_link), "count": 3}]
    assert "_pre_images" not in reversal, "the pre-merge snapshot was persisted"
    assert reversal["schema"] == 3

    def leaves(v):
        if isinstance(v, dict):
            for x in v.values():
                yield from leaves(x)
        else:
            yield v
    assert all(isinstance(v, int) for v in leaves(rewired)), rewired


async def test_unmerge_reports_a_row_it_cannot_reinsert(route):
    c = await _reported_case(route)
    mid = await _merge_reported_case(route, c)
    # After the merge, someone writes the deleted relationship's key again.
    async with route.pool.acquire() as conn:
        await conn.execute(
            "INSERT INTO entity_relationships (subject_uri, predicate, object_uri) "
            "VALUES ($1, 'knows', $2)", c.l, c.o)

    r = await _unmerge(route, mid)
    assert r.status_code == 200, r.text

    # Everything else is back.
    assert await _mentions(route, c.shared, c.s) == 2
    assert await _mentions(route, c.shared, c.l) == 3
    assert await _mentions(route, c.only_loser, c.l) == 1
    assert await _has_rel(route, c.l, "knows", c.o)  # the post-merge row, untouched
    assert await _has_rel(route, c.l, "collaborates_with", c.o)
    assert await _merged_into(route, c.l) is None

    # And the one row that could not go back is reported, not hidden.
    body = r.json()
    assert body.get("complete") is False, body
    gaps = body["not_restored"]
    assert list(gaps) == ["entity_relationships"], gaps
    [miss] = gaps["entity_relationships"]["rows_not_reinserted"]
    assert miss["reason"].startswith("conflict"), miss
    assert miss["row"]["subject_uri"] == c.l and miss["row"]["predicate"] == "knows"
    assert body["restored"]["entity_relationships.deleted_rows_reinserted"] == 0


async def test_unmerge_subtracts_only_the_folded_count(route):
    c = await _reported_case(route)
    mid = await _merge_reported_case(route, c)
    async with route.pool.acquire() as conn:  # one more mention of the survivor after the merge
        await conn.execute(
            "UPDATE document_entity_links SET mention_count = mention_count + 1 "
            "WHERE document_rid = $1 AND entity_uri = $2", c.shared, c.s)
    assert await _mentions(route, c.shared, c.s) == 6

    r = await _unmerge(route, mid)
    assert r.status_code == 200, r.text
    assert await _mentions(route, c.shared, c.s) == 3
    assert await _mentions(route, c.shared, c.l) == 3
    assert r.json().get("complete") is True, r.json()


async def test_pending_relationship_dedup_is_restored(route):
    tag = uuid.uuid4().hex[:8]
    s = await _entity(route, f"Merge Route Pending S {tag}")
    l = await _entity(route, f"Merge Route Pending L {tag}")
    async with route.pool.acquire() as conn:
        # pending_relationships holds exactly one URI per row; the other side is NULL.
        await conn.execute(
            "INSERT INTO pending_relationships "
            "(subject_uri, object_uri, predicate, raw_unknown_label, unknown_side) VALUES "
            "($1, NULL, 'knows', 'Unknown Person', 'object'), "
            "($2, NULL, 'knows', 'Unknown Person', 'object'), "
            "(NULL, $1, 'knows', 'Someone', 'subject'), "
            "(NULL, $2, 'knows', 'Someone', 'subject'), "
            "($2, NULL, 'knows', 'Only The Loser', 'object')", s, l)
    before = await _snapshot(route, [s, l], [])

    r = await _merge(route, s, l)
    assert r.status_code == 200, r.text
    pending = r.json()["rewired"]["pending_relationships"]
    assert pending["subject_deduped"] == 1 and pending["object_deduped"] == 1, pending

    r = await _unmerge(route, r.json()["merge_log_id"])
    assert r.status_code == 200, r.text
    assert await _snapshot(route, [s, l], []) == before
    assert r.json().get("complete") is True, r.json()
    assert r.json()["restored"]["pending_relationships.deleted_rows_reinserted"] == 2


async def test_related_survivor_and_loser_merge_and_unmerge(route):
    """Relationships between the two would become self-loops at the rewire.

    The migrated schema's CHECK (subject_uri <> object_uri) rejected that rewire,
    so merging two related entities returned 500. The merge now deletes those rows
    first, and unmerge puts them back with their original ids and ends.
    """
    tag = uuid.uuid4().hex[:8]
    a = await _entity(route, f"Merge Route Related A {tag}")
    b = await _entity(route, f"Merge Route Related B {tag}")
    c = await _entity(route, f"Merge Route Related C {tag}")
    async with route.pool.acquire() as conn:
        between = {
            (r["subject_uri"], r["predicate"], r["object_uri"]): r["id"]
            for r in await conn.fetch(
                "INSERT INTO entity_relationships (subject_uri, predicate, object_uri) "
                "VALUES ($2, 'knows', $1), ($1, 'knows', $2), ($1, 'supports', $2) "
                "RETURNING id, subject_uri, predicate, object_uri", a, b)
        }
        await conn.execute(  # unrelated control: rewired by the merge, repointed by unmerge
            "INSERT INTO entity_relationships (subject_uri, predicate, object_uri) "
            "VALUES ($1, 'collaborates_with', $2)", b, c)
    before = await _snapshot(route, [a, b, c], [])

    r = await _merge(route, a, b)
    assert r.status_code == 200, r.text
    assert r.json()["rewired"]["entity_relationships"]["self_loops_deleted"] == 3
    async with route.pool.acquire() as conn:
        assert not await conn.fetchval(
            "SELECT EXISTS (SELECT 1 FROM entity_relationships WHERE id = ANY($1))",
            list(between.values())), "a relationship between the two survived the merge"
        assert not await conn.fetchval(
            "SELECT EXISTS (SELECT 1 FROM entity_relationships "
            "WHERE subject_uri = object_uri AND subject_uri = ANY($1))", [a, b])
    assert await _has_rel(route, a, "collaborates_with", c)

    r = await _unmerge(route, r.json()["merge_log_id"])
    assert r.status_code == 200, r.text
    async with route.pool.acquire() as conn:
        for (subj, pred, obj), rid in between.items():
            row = await conn.fetchrow(
                "SELECT subject_uri, predicate, object_uri FROM entity_relationships WHERE id = $1", rid)
            assert row is not None and tuple(row) == (subj, pred, obj), (rid, row)
    assert await _snapshot(route, [a, b, c], []) == before
    body = r.json()
    assert body["complete"] is True and body["not_restored"] == {}, body
    assert body["restored"]["entity_relationships.deleted_rows_reinserted"] == 3


@pytest.mark.parametrize("schema", [1, 2])
async def test_older_reversal_with_deletions_is_refused_unless_allowed(route, schema):
    """Schema 1 and 2 never captured deleted rows, so unmerge cannot put them back."""
    c = await _reported_case(route)
    mid = await _merge_reported_case(route, c)
    async with route.pool.acquire() as conn:  # what the same merge recorded before schema 3
        await conn.execute(
            "UPDATE entity_merge_log SET reversal = (reversal - 'folded_counts' - 'retype') "
            "|| jsonb_build_object('schema', $2::int, 'deletions', '{}'::jsonb) WHERE id = $1",
            mid, schema)

    r = await _unmerge(route, mid)
    assert r.status_code == 409, r.text
    detail = r.json()["detail"]
    assert "NOT FULLY REVERSIBLE" in detail and "allow_incomplete" in detail
    assert "entity_relationships: 1 deleted row(s)" in detail
    assert "document_entity_links: 1 deleted row(s) and 1 mention count(s)" in detail
    assert await _merged_into(route, c.l) == c.s, "a refused unmerge changed something"

    r = await _unmerge(route, mid, allow_incomplete=True)
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["complete"] is False
    assert body["not_restored"] == {
        "entity_relationships": {"uncaptured_deletions": 1},
        "document_entity_links": {"uncaptured_deletions": 1, "uncaptured_folds": 1},
    }
    # What could be restored was; what was never captured is still missing.
    assert await _merged_into(route, c.l) is None
    assert await _mentions(route, c.only_loser, c.l) == 1
    assert await _has_rel(route, c.l, "collaborates_with", c.o)
    assert await _mentions(route, c.shared, c.l) is None
    assert not await _has_rel(route, c.l, "knows", c.o)


async def test_older_reversal_without_deletions_unmerges_completely(route):
    tag = uuid.uuid4().hex[:8]
    s = await _entity(route, f"Merge Route Plain S {tag}")
    l = await _entity(route, f"Merge Route Plain L {tag}")
    doc = _doc(route, "plain")
    async with route.pool.acquire() as conn:
        await conn.execute(
            "INSERT INTO document_entity_links (document_rid, entity_uri, mention_count) "
            "VALUES ($1, $2, 4)", doc, l)
    r = await _merge(route, s, l)
    assert r.status_code == 200, r.text
    mid = r.json()["merge_log_id"]
    async with route.pool.acquire() as conn:
        await conn.execute(
            "UPDATE entity_merge_log SET reversal = (reversal - 'folded_counts' - 'deletions') "
            "|| '{\"schema\": 2}'::jsonb WHERE id = $1", mid)

    r = await _unmerge(route, mid)
    assert r.status_code == 200, r.text
    assert await _mentions(route, doc, l) == 4
    assert r.json().get("complete") is True and r.json()["not_restored"] == {}, r.json()


async def test_retype_into_a_live_twin_restores_deleted_rows(route):
    """/entities/retype is the other caller of _do_merge; its deletions must come back too."""
    from api.personal_ingest_api import generate_entity_uri

    text = f"Merge Route Retype Twin {uuid.uuid4().hex[:8]}"
    concept, person = generate_entity_uri(text, "Concept"), generate_entity_uri(text, "Person")
    route.uris += [concept, person]
    doc = _doc(route, "retype")
    async with route.pool.acquire() as conn:
        for uri, etype in ((concept, "Concept"), (person, "Person")):
            await conn.execute(
                "INSERT INTO entity_registry (fuseki_uri, entity_text, entity_type, normalized_text) "
                "VALUES ($1, $2, $3, $4)", uri, text, etype, text.lower())
        await conn.execute(
            "INSERT INTO document_entity_links (document_rid, entity_uri, mention_count) "
            "VALUES ($1, $2, 2), ($1, $3, 7)", doc, person, concept)
    before = await _snapshot(route, [concept, person], [doc])

    r = await route.client.post("/entities/retype",
                                json={"uri": concept, "new_type": "Person", "dry_run": False})
    assert r.status_code == 200, r.text
    assert r.json()["merged_into_existing"] is True
    assert r.json()["rewired"]["document_entity_links"]["deduped"] == 1
    mid = r.json()["merge_log_id"]

    r = await _unmerge(route, mid)
    assert r.status_code == 200, r.text
    assert await _snapshot(route, [concept, person], [doc]) == before
    assert r.json().get("complete") is True, r.json()

    async with route.pool.acquire() as conn:
        reversal = json.loads(await conn.fetchval(
            "SELECT reversal FROM entity_merge_log WHERE id = $1", mid))
    assert "_pre_images" not in reversal
    assert len(reversal["deletions"]["document_entity_links"]) == 1
