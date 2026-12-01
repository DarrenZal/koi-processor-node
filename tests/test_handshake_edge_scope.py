"""A handshake cannot approve a new inbound edge or widen an existing one.

The receiver applies only what an APPROVED inbound edge declares
(tests/test_receiver_edge_scope.py). Before this change an unsigned handshake
could create an APPROVED inbound edge for a new node, and a re-handshake rewrote
an existing edge's rid_types to whatever the peer said it provides.

DB tests run inside a rolled-back transaction on POSTGRES_URL and are skipped
when it is unset.
"""

import os
import uuid

import pytest

from tests.test_receiver_edge_scope import SELF, _SingleConnPool, _uid, anyio_backend, conn  # noqa: F401

DB_URL = os.getenv("POSTGRES_URL")
needs_db = pytest.mark.skipif(not DB_URL, reason="POSTGRES_URL not set")


@pytest.fixture
async def router_app(conn, monkeypatch):
    from fastapi import FastAPI
    import api.koi_net_router as r
    from api.koi_protocol import NodeProfile, NodeProvides

    monkeypatch.setattr(r, "_db_pool", _SingleConnPool(conn))
    monkeypatch.setattr(r, "_vault_sync", None)
    monkeypatch.setattr(r, "_node_profile", NodeProfile(
        node_rid=SELF, node_name="scope-self", node_type="FULL", base_url="http://self.invalid",
        provides=NodeProvides(event=["Person", "task", "entity"], state=[]),
    ))
    app = FastAPI()
    app.include_router(r.koi_net_router, prefix="/koi-net")
    return app


# /handshake takes a first contact only with a public key the node RID is
# bound to, and changes a known peer only under that key's signature (register entry 26). So
# each test node has a real key: the first handshake is unsigned and carries the key, and
# later ones are signed with it.
_KEYS = {}
_SEEN = set()


def _node(prefix):
    from api.node_identity import derive_node_rid, generate_keypair

    key = generate_keypair()
    rid = derive_node_rid(f"{prefix}{_uid()}", key.public_key())
    _KEYS[rid] = key
    return rid


async def _handshake(app, node_rid, provides, defer=False):
    import httpx
    from api.koi_envelope import sign_envelope
    from api.node_identity import get_public_key_der_b64

    key = _KEYS[node_rid]
    body = {"type": "handshake", "defer_approval": defer, "profile": {
        "node_rid": node_rid, "node_name": node_rid.split(":")[-1].split("+")[0],
        "node_type": "FULL", "base_url": "http://peer.invalid",
        "provides": {"event": provides, "state": []},
        "public_key": get_public_key_der_b64(key),
    }}
    if node_rid in _SEEN:
        body = sign_envelope(body, node_rid, SELF, key)
    _SEEN.add(node_rid)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        return await client.post("/koi-net/handshake", json=body)


async def _edge(conn, source, target):
    return await conn.fetchrow(
        "SELECT status, rid_types FROM koi_net_edges WHERE edge_rid = $1",
        f"orn:koi-net.edge:{source}>{target}:poll",
    )


@needs_db
class TestHandshakeCannotWidenScope:
    @pytest.mark.anyio
    @pytest.mark.parametrize("defer_env", [None, "false", "true"])
    async def test_first_contact_inbound_edge_is_proposed(self, router_app, conn, monkeypatch, defer_env):
        if defer_env is None:
            monkeypatch.delenv("KOI_NET_DEFER_UNKNOWN_HANDSHAKE", raising=False)
        else:
            monkeypatch.setenv("KOI_NET_DEFER_UNKNOWN_HANDSHAKE", defer_env)
        node = _node("scope-new")

        resp = await _handshake(router_app, node, ["task", "entity"])

        assert resp.status_code == 200, resp.text
        assert resp.json()["edge_status"] == "PROPOSED"
        assert (await _edge(conn, node, SELF))["status"] == "PROPOSED"

    @pytest.mark.anyio
    async def test_rehandshake_leaves_a_proposed_edge_proposed(self, router_app, conn):
        node = _node("scope-again")
        await _handshake(router_app, node, ["Person"])

        resp = await _handshake(router_app, node, ["Person"])

        assert resp.json()["edge_status"] == "PROPOSED"
        assert (await _edge(conn, node, SELF))["status"] == "PROPOSED"

    @pytest.mark.anyio
    async def test_rehandshake_keeps_approved_status_and_declared_types(self, router_app, conn):
        node = _node("scope-known")
        await _handshake(router_app, node, ["Person"])
        await conn.execute(
            "UPDATE koi_net_edges SET status = 'APPROVED', rid_types = $2 WHERE edge_rid = $1",
            f"orn:koi-net.edge:{node}>{SELF}:poll", ["Person", "Vault-file"],
        )

        resp = await _handshake(router_app, node, ["Person", "Vault-file", "task", "entity"])

        assert resp.json()["edge_status"] == "APPROVED"
        edge = await _edge(conn, node, SELF)
        assert (edge["status"], list(edge["rid_types"])) == ("APPROVED", ["Person", "Vault-file"])

    @pytest.mark.anyio
    async def test_rehandshake_does_not_reset_the_outbound_scope(self, router_app, conn):
        node = _node("scope-out")
        await _handshake(router_app, node, ["Person"])
        await conn.execute(
            "UPDATE koi_net_edges SET status = 'APPROVED', rid_types = $2 WHERE edge_rid = $1",
            f"orn:koi-net.edge:{SELF}>{node}:poll", ["Person"],
        )

        await _handshake(router_app, node, ["Person"])

        edge = await _edge(conn, SELF, node)
        assert (edge["status"], list(edge["rid_types"])) == ("APPROVED", ["Person"])

    @pytest.mark.anyio
    async def test_control_revoked_edge_stays_revoked(self, router_app, conn):
        node = _node("scope-rev")
        await _handshake(router_app, node, ["Person"])
        await conn.execute(
            "UPDATE koi_net_edges SET status = 'REVOKED' WHERE edge_rid = $1",
            f"orn:koi-net.edge:{node}>{SELF}:poll",
        )

        resp = await _handshake(router_app, node, ["Person", "task"])

        assert resp.json()["edge_status"] == "REVOKED"
        assert (await _edge(conn, node, SELF))["status"] == "REVOKED"
