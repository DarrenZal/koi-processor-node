"""A failure inside /entities/merge, /retype or /{uri}/close answers 500 without the
exception text. Needs KOI_TEST_DATABASE_URL; skips otherwise.

Each test makes one statement inside the handler's transaction raise an exception
whose message holds a marker, as a database error would carry table, column or value
text. The response must carry a fixed message and not the marker, and nothing may be
committed. NEGATIVE CONTROL: before this fix each handler answered
f"<verb> failed: {e}", so all three tests fail on the marker check there.
"""
import contextlib
import uuid
from types import SimpleNamespace

import asyncpg
import httpx
import pytest
from fastapi import FastAPI

from api.routers import admin_router
from tests import koi_test_targets as targets

pytestmark = pytest.mark.anyio

TOKEN = "admin-error-response-test-token"
MARKER = "MARKER-5e2b"


@pytest.fixture
def anyio_backend():
    return "asyncio"


class _FailingConn:
    """Forwards to a real connection, but raises on a statement containing ``fail_on``."""

    def __init__(self, real, fail_on):
        self._real, self._fail_on = real, fail_on

    def __getattr__(self, name):
        return getattr(self._real, name)

    def _check(self, sql):
        if self._fail_on in sql:
            raise RuntimeError(f'{MARKER} relation "secret_table" column "secret_col"')

    async def fetchrow(self, sql, *args, **kwargs):
        self._check(sql)
        return await self._real.fetchrow(sql, *args, **kwargs)

    async def fetchval(self, sql, *args, **kwargs):
        self._check(sql)
        return await self._real.fetchval(sql, *args, **kwargs)

    async def execute(self, sql, *args, **kwargs):
        self._check(sql)
        return await self._real.execute(sql, *args, **kwargs)


class _FailingPool:
    def __init__(self, real):
        self._real, self.fail_on = real, "\x00never"

    @contextlib.asynccontextmanager
    async def acquire(self):
        async with self._real.acquire() as conn:
            yield _FailingConn(conn, self.fail_on)


@pytest.fixture
async def route(monkeypatch):
    monkeypatch.setenv("KOI_CLAIMS_SERVICE_TOKEN", TOKEN)
    pool = await asyncpg.create_pool(targets.database_url(), min_size=1, max_size=4, command_timeout=30)
    failing = _FailingPool(pool)
    app = FastAPI()
    app.include_router(admin_router.create_router(failing), prefix="/entities")
    state = SimpleNamespace(pool=pool, failing=failing, uris=[])
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    async with httpx.AsyncClient(transport=transport, base_url="http://node", timeout=60,
                                 headers={"Authorization": f"Bearer {TOKEN}"}) as client:
        state.client = client
        yield state
    async with pool.acquire() as conn:
        await conn.execute("DELETE FROM entity_merge_log WHERE loser_uri = ANY($1) OR survivor_uri = ANY($1)", state.uris)
        await conn.execute("UPDATE entity_registry SET merged_into = NULL WHERE fuseki_uri = ANY($1)", state.uris)
        await conn.execute("DELETE FROM entity_registry WHERE fuseki_uri = ANY($1)", state.uris)
    await pool.close()


async def _entity(route, entity_type="Concept"):
    text = f"Error Response {entity_type} {uuid.uuid4().hex[:10]}"
    uri = f"orn:personal-koi.entity:{entity_type.lower()}-error-response-{uuid.uuid4().hex[:12]}"
    route.uris.append(uri)
    async with route.pool.acquire() as conn:
        size = await conn.fetchval("SELECT atttypmod FROM pg_attribute WHERE attrelid = 'entity_registry'::regclass AND attname = 'embedding'")
        await conn.execute(
            "INSERT INTO entity_registry (fuseki_uri, entity_text, entity_type, normalized_text, embedding) "
            "VALUES ($1, $2, $3, $4, array_fill(0.001::real, ARRAY[$5::int])::vector)",
            uri, text, entity_type, text.lower(), size)
    return uri


def _assert_fixed_500(r, verb):
    assert r.status_code == 500, r.text
    assert r.json()["detail"] == f"{verb} failed; see the server log"
    assert MARKER not in r.text and "secret_table" not in r.text


async def test_merge_failure_hides_the_exception_text(route):
    survivor, loser = await _entity(route), await _entity(route)
    route.failing.fail_on = "INSERT INTO entity_merge_log"
    r = await route.client.post("/entities/merge", json={
        "survivor_uri": survivor, "loser_uri": loser, "dry_run": False})
    _assert_fixed_500(r, "merge")
    async with route.pool.acquire() as conn:
        assert await conn.fetchval(
            "SELECT merged_into FROM entity_registry WHERE fuseki_uri = $1", loser) is None


async def test_retype_failure_hides_the_exception_text(route):
    uri = await _entity(route)
    route.failing.fail_on = "INSERT INTO entity_merge_log"
    r = await route.client.post("/entities/retype", json={
        "uri": uri, "new_type": "Organization", "dry_run": False})
    _assert_fixed_500(r, "retype")
    async with route.pool.acquire() as conn:
        assert await conn.fetchval(
            "SELECT entity_type FROM entity_registry WHERE fuseki_uri = $1", uri) == "Concept"


async def test_close_failure_hides_the_exception_text(route):
    uri = await _entity(route)
    route.failing.fail_on = "INSERT INTO entity_closure_log"
    r = await route.client.post(f"/entities/{uri}/close", json={
        "status": "REFUTED", "rationale": "error-response test", "dry_run": False})
    _assert_fixed_500(r, "close")
    async with route.pool.acquire() as conn:
        assert await conn.fetchval(
            "SELECT count(*) FROM entity_closure_log WHERE entity_uri = $1", uri) == 0
