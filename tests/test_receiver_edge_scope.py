"""The receiver applies only what an approved edge declares.

Before this change the poller fetched each edge's rid_types and never used them:
any `_koi_domain` event a peer served was applied. The provider-side filter is
the peer's own code, so it cannot protect this node. Covered here:

  S. event_in_edge_scope, the receiver's scope rule (pure).
  P. KOIPoller._poll_peer applies only in-scope events and confirms the rest.
  T. A remote task event cannot change or delete a task it did not send.
  (Handshake: tests/test_handshake_edge_scope.py.)

DB tests run inside a rolled-back transaction on KOI_TEST_DATABASE_URL (see
tests/koi_test_targets.py) and are skipped when it is unset.
"""

import json
import uuid
from unittest.mock import AsyncMock

import pytest

from tests import koi_test_targets as targets

DB_URL = targets.configured(targets.DATABASE_VAR)
needs_db = pytest.mark.skipif(not DB_URL, reason=f"{targets.DATABASE_VAR} not set")

PEER_EDGE_TYPES = ["Organization", "Person", "Project", "Concept", "Location", "Vault-file"]
PEER = "orn:koi-net.node:scope-peer+aaaa"
OTHER_PEER = "orn:koi-net.node:scope-other+bbbb"
SELF = "orn:koi-net.node:scope-self+cccc"


def _uid():
    return uuid.uuid4().hex[:12]


@pytest.fixture
def anyio_backend():
    return "asyncio"


class _SingleConnPool:
    """One asyncpg connection behaving like a pool, so every write shares the test transaction."""

    def __init__(self, conn):
        self._conn = conn

    class _CM:
        def __init__(self, conn):
            self.conn = conn

        async def __aenter__(self):
            return self.conn

        async def __aexit__(self, *a):
            return False

    def acquire(self):
        return self._CM(self._conn)


@pytest.fixture
async def conn():
    import asyncpg

    c = await asyncpg.connect(DB_URL)
    tx = c.transaction()
    await tx.start()
    yield c
    await tx.rollback()
    await c.close()


# ---------------------------------------------------------------------------
# S. Scope rule
# ---------------------------------------------------------------------------

class TestScopeRule:
    def test_declared_rid_types_pass(self):
        from api.event_queue import event_in_edge_scope

        assert event_in_edge_scope("orn:koi-net.vault-file:Shared/x.md", {"_vault_sync": True}, PEER_EDGE_TYPES)
        assert event_in_edge_scope("orn:koi-net.person:ada+1", {"name": "Ada"}, PEER_EDGE_TYPES)

    def test_case_is_ignored(self):
        from api.event_queue import event_in_edge_scope

        assert event_in_edge_scope("orn:koi-net.vault-file:a.md", {}, ["vault-file"])
        assert event_in_edge_scope("x", {"_koi_domain": "TASK"}, ["task"])

    @pytest.mark.parametrize("domain", ["task", "entity", "document_entity_link", "knowledge_episode",
                                        "knowledge_fact", "claim", "commitment", "intent", "document"])
    def test_undeclared_domains_fail(self, domain):
        from api.event_queue import event_in_edge_scope

        # A domain event is matched by its domain, not its RID: a declared-type RID does not help.
        assert not event_in_edge_scope("orn:koi-net.person:ada+1", {"_koi_domain": domain}, PEER_EDGE_TYPES)

    def test_declared_domain_passes(self):
        from api.event_queue import event_in_edge_scope

        assert event_in_edge_scope("k", {"_koi_domain": "task"}, PEER_EDGE_TYPES + ["task"])

    @pytest.mark.parametrize("contents", [{"_koi_domain": ""}, {"_koi_domain": None}, {"_koi_domain": ["task"]}])
    def test_malformed_domain_fails(self, contents):
        from api.event_queue import event_in_edge_scope

        assert not event_in_edge_scope("orn:koi-net.person:ada+1", contents, PEER_EDGE_TYPES + ["task"])

    @pytest.mark.parametrize("rid", ["orn:koi-net.task:k", "orn:personal-koi.doclink:abc", "not-an-orn", "", None, 7])
    def test_undeclared_or_unparseable_rid_fails(self, rid):
        from api.event_queue import event_in_edge_scope

        assert not event_in_edge_scope(rid, {"name": "x"}, PEER_EDGE_TYPES)

    @pytest.mark.parametrize("rid_types", [None, []])
    def test_nothing_declared_matches_nothing(self, rid_types):
        from api.event_queue import event_in_edge_scope

        assert not event_in_edge_scope("orn:koi-net.vault-file:a.md", {}, rid_types)
        assert not event_in_edge_scope("k", {"_koi_domain": "task"}, rid_types)

    def test_non_dict_contents_use_the_rid(self):
        from api.event_queue import event_in_edge_scope

        assert event_in_edge_scope("orn:koi-net.vault-file:a.md", None, PEER_EDGE_TYPES)
        assert not event_in_edge_scope("orn:koi-net.task:a", '{"_koi_domain": "task"}', PEER_EDGE_TYPES)

    # The marker that decides _process_event's branch decides the scope.

    def test_vault_sync_event_needs_a_declared_vault_file_rid(self):
        from api.event_queue import event_in_edge_scope

        # _process_event hands any _vault_sync event to vault sync, whatever else it carries.
        assert event_in_edge_scope("orn:koi-net.vault-file:a.md", {"_vault_sync": True, "_koi_domain": "task"}, PEER_EDGE_TYPES)
        assert not event_in_edge_scope("orn:koi-net.person:ada+1", {"_vault_sync": True}, PEER_EDGE_TYPES)
        assert not event_in_edge_scope("orn:koi-net.vault-file:a.md", {"_vault_sync": True}, ["Person"])
        assert not event_in_edge_scope("x", {"_vault_sync": True, "_koi_domain": "Person"}, PEER_EDGE_TYPES)

    def test_share_needs_a_declared_rid_type(self):
        from api.event_queue import event_in_edge_scope

        # A share is stored by its RID before any domain dispatch, so a declared domain name does not admit it.
        assert not event_in_edge_scope("orn:obsidian.note:Shared/x.md", {"_koi_share": True, "_koi_domain": "Person"}, PEER_EDGE_TYPES)
        assert not event_in_edge_scope("orn:koi-net.task:k", {"_koi_share": True}, PEER_EDGE_TYPES)

    def test_share_with_a_domain_needs_both_declared(self):
        from api.event_queue import event_in_edge_scope

        assert not event_in_edge_scope("orn:koi-net.person:ada+1", {"_koi_share": True, "_koi_domain": "task"}, PEER_EDGE_TYPES)
        assert event_in_edge_scope("orn:koi-net.person:ada+1", {"_koi_share": True, "_koi_domain": "task"}, PEER_EDGE_TYPES + ["task"])

    def test_control_share_of_a_declared_type_passes(self):
        from api.event_queue import event_in_edge_scope

        # The edge model has no share type: a share whose RID type is declared is in scope.
        assert event_in_edge_scope("orn:koi-net.person:ada+1", {"_koi_share": True}, PEER_EDGE_TYPES)

    def test_document_event_needs_document_declared(self, monkeypatch):
        from api.event_queue import event_in_edge_scope

        # With KOI_FEDERATE_DOCUMENTS on, the poller sends a document-shaped
        # payload, or any event on an allowlisted RID, to the document handler.
        rid = "orn:koi-net.person:newsletter_nate-jones-substack_x"
        doc = {"document": {"content": "body", "source": "newsletters:nate-jones-substack"}}
        monkeypatch.delenv("KOI_FEDERATE_DOCUMENTS_RID_ALLOW", raising=False)
        monkeypatch.setenv("KOI_FEDERATE_DOCUMENTS", "true")
        assert not event_in_edge_scope(rid, doc, PEER_EDGE_TYPES)
        assert not event_in_edge_scope(rid, {"name": "x"}, PEER_EDGE_TYPES)
        assert event_in_edge_scope(rid, doc, PEER_EDGE_TYPES + ["document"])
        monkeypatch.setenv("KOI_FEDERATE_DOCUMENTS", "false")
        assert event_in_edge_scope(rid, doc, PEER_EDGE_TYPES)

    def test_peer_vault_shapes_stay_in_scope(self):
        from api.event_queue import event_in_edge_scope

        peer_node = "orn:koi-net.node:vault-peer+abababababababababababababababababababababababababababababababab"
        shapes = [
            ("orn:koi-net.vault-file:Shared/a b (c).md", {"_vault_sync": True, "markdown": "x"}),
            ("orn:koi-net.vault-file:Shared/a.md", {"_vault_sync": True, "ciphertext": "AAAA", "e2ee_version": 1}),
            ("orn:personal-koi.vault-file:Shared/a.md", {"_vault_sync": True}),
            (f"orn:koi-net.vault-file:reconcile/{peer_node}", {"_vault_sync": True, "_reconcile": True, "entries": []}),
        ]
        assert all(event_in_edge_scope(r, c, PEER_EDGE_TYPES) for r, c in shapes)


# ---------------------------------------------------------------------------
# P. Poller
# ---------------------------------------------------------------------------

class _FakeResponse:
    status_code = 200
    text = ""

    def __init__(self, body):
        self._body = body

    def json(self):
        return self._body


def _fake_client_factory(body):
    class _FakeClient:
        def __init__(self, *a, **k):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            return False

        async def post(self, url, json=None):
            return _FakeResponse(body)

    return _FakeClient


def _events(uid):
    return [
        {"event_id": f"e-task-{uid}", "rid": f"scope-task-{uid}", "event_type": "NEW",
         "contents": {"_koi_domain": "task", "payload": {"task_key": f"scope-task-{uid}", "title": "Injected"}}},
        {"event_id": f"e-link-{uid}", "rid": f"orn:personal-koi.doclink:{uid}", "event_type": "NEW",
         "contents": {"_koi_domain": "document_entity_link", "payload": {}}},
        {"event_id": f"e-vault-{uid}", "rid": f"orn:koi-net.vault-file:Shared/{uid}.md", "event_type": "NEW",
         "contents": {"_vault_sync": True}},
    ]


def _bare_poller(monkeypatch, body, pool=None):
    import api.koi_poller as kp

    monkeypatch.setattr(kp, "REQUIRE_SIGNED_REQUESTS", False)
    monkeypatch.setattr(kp, "REQUIRE_SIGNED_RESPONSES", False)
    monkeypatch.setattr(kp.httpx, "AsyncClient", _fake_client_factory(body))
    poller = kp.KOIPoller.__new__(kp.KOIPoller)
    poller.private_key = None
    poller.node_rid = SELF
    poller.node_profile = None
    poller.vault_sync = None
    poller.pool = pool
    poller._confirm_events = AsyncMock()
    return poller


class TestPollerScope:
    @pytest.mark.anyio
    async def test_only_declared_events_are_processed_and_all_are_confirmed(self, monkeypatch):
        uid = _uid()
        poller = _bare_poller(monkeypatch, {"events": _events(uid)})
        poller._process_event = AsyncMock()

        await poller._poll_peer(source_node=PEER, base_url="http://peer.invalid", rid_types=PEER_EDGE_TYPES)

        processed = [c.kwargs["rid"] for c in poller._process_event.await_args_list]
        assert processed == [f"orn:koi-net.vault-file:Shared/{uid}.md"]
        confirmed = poller._confirm_events.await_args.kwargs["event_ids"]
        assert sorted(confirmed) == sorted([f"e-task-{uid}", f"e-link-{uid}", f"e-vault-{uid}"])

    @pytest.mark.anyio
    @pytest.mark.parametrize("rid_types", [None, []])
    async def test_edge_declaring_nothing_applies_nothing(self, monkeypatch, rid_types):
        uid = _uid()
        poller = _bare_poller(monkeypatch, {"events": _events(uid)})
        poller._process_event = AsyncMock()

        await poller._poll_peer(source_node=PEER, base_url="http://peer.invalid", rid_types=rid_types)

        assert poller._process_event.await_count == 0
        assert len(poller._confirm_events.await_args.kwargs["event_ids"]) == 3

    @pytest.mark.anyio
    async def test_rejections_are_logged_by_type_without_content(self, monkeypatch, caplog):
        uid = _uid()
        poller = _bare_poller(monkeypatch, {"events": _events(uid)})
        poller._process_event = AsyncMock()

        with caplog.at_level("WARNING", logger="api.koi_poller"):
            await poller._poll_peer(source_node=PEER, base_url="http://peer.invalid", rid_types=PEER_EDGE_TYPES)

        lines = [r.getMessage() for r in caplog.records if "scope_reject" in r.getMessage()]
        assert len(lines) == 1
        assert "rejected=2" in lines[0]
        assert '"domain:task": 1' in lines[0] and '"domain:document_entity_link": 1' in lines[0]
        assert "Injected" not in lines[0]

    @pytest.mark.anyio
    async def test_rejection_log_is_one_bounded_line(self, monkeypatch, caplog):
        uid = _uid()
        events = [{"event_id": f"e-{i}-{uid}", "rid": f"r{i}", "event_type": "NEW",
                   "contents": {"_koi_domain": f"d{i}\nFORGED " + "x" * 80, "payload": {"title": "Injected"}}}
                  for i in range(30)]
        poller = _bare_poller(monkeypatch, {"events": events})
        poller._process_event = AsyncMock()

        with caplog.at_level("WARNING", logger="api.koi_poller"):
            await poller._poll_peer(source_node=PEER, base_url="http://peer.invalid", rid_types=PEER_EDGE_TYPES)

        lines = [r.getMessage() for r in caplog.records if "scope_reject" in r.getMessage()]
        assert len(lines) == 1
        assert "rejected=30" in lines[0]
        assert "\n" not in lines[0] and "FORGED " not in lines[0] and "Injected" not in lines[0]
        by_type = json.loads(lines[0].split("by_type=", 1)[1])
        assert len(by_type) == 21 and by_type["other"] == 10
        assert all(len(k) <= 40 for k in by_type)

    @pytest.mark.anyio
    async def test_vault_sync_event_under_a_person_rid_never_reaches_vault_sync(self, monkeypatch):
        from unittest.mock import MagicMock

        uid = _uid()
        vault_rid = f"orn:koi-net.vault-file:Shared/{uid}.md"
        events = [{"event_id": f"e-p-{uid}", "rid": f"orn:koi-net.person:{uid}", "event_type": "NEW",
                   "contents": {"_vault_sync": True, "markdown": "x"}, "manifest": {}},
                  {"event_id": f"e-v-{uid}", "rid": vault_rid, "event_type": "NEW",
                   "contents": {"_vault_sync": True, "markdown": "x"}, "manifest": {}}]
        poller = _bare_poller(monkeypatch, {"events": events})
        poller.vault_sync = MagicMock()
        poller.vault_sync.apply_event = AsyncMock()
        poller.vault_sync.apply_reconcile = AsyncMock()

        await poller._poll_peer(source_node=PEER, base_url="http://peer.invalid", rid_types=PEER_EDGE_TYPES)

        assert [c.args[0] for c in poller.vault_sync.apply_event.await_args_list] == [vault_rid]

    @pytest.mark.anyio
    async def test_document_payload_reaches_the_document_handler_only_when_declared(self, monkeypatch):
        import api.domain_event_handlers as deh
        from api.document_federation import DOCUMENT_DOMAIN

        monkeypatch.delenv("KOI_FEDERATE_DOCUMENTS_RID_ALLOW", raising=False)
        monkeypatch.setenv("KOI_FEDERATE_DOCUMENTS", "true")
        calls = []

        async def fake_apply(conn, domain, rid, event_type, payload, source_node):
            calls.append((domain, rid))
        monkeypatch.setattr(deh, "apply_domain_event", fake_apply)

        class _NullPool:
            class _CM:
                async def __aenter__(self):
                    return None

                async def __aexit__(self, *a):
                    return False

            def acquire(self):
                return self._CM()

        rid = f"orn:koi-net.person:newsletter_nate-jones-substack_{_uid()}"
        events = [{"event_id": f"e-doc-{_uid()}", "rid": rid, "event_type": "NEW",
                   "contents": {"document": {"content": "Injected", "source": "newsletters:nate-jones-substack"},
                                "metadata": {"newsletter_slug": "nate-jones-substack"}}}]

        poller = _bare_poller(monkeypatch, {"events": events}, pool=_NullPool())
        await poller._poll_peer(source_node=PEER, base_url="http://peer.invalid", rid_types=PEER_EDGE_TYPES)
        assert calls == []

        poller = _bare_poller(monkeypatch, {"events": events}, pool=_NullPool())
        await poller._poll_peer(source_node=PEER, base_url="http://peer.invalid", rid_types=PEER_EDGE_TYPES + ["document"])
        assert calls == [(DOCUMENT_DOMAIN, rid)]

    @needs_db
    @pytest.mark.anyio
    async def test_share_under_an_undeclared_rid_writes_no_share_row(self, monkeypatch, conn):
        uid = _uid()
        rid = f"orn:obsidian.note:Shared/{uid}.md"
        events = [{"event_id": str(uuid.uuid4()), "rid": rid, "event_type": "NEW",
                   "contents": {"_koi_domain": "Person", "_koi_share": True, "message": "Injected",
                                "_koi_share_meta": {"recipient_type": "commons"}}}]
        poller = _bare_poller(monkeypatch, {"events": events}, pool=_SingleConnPool(conn))

        await poller._poll_peer(source_node=PEER, base_url="http://peer.invalid", rid_types=PEER_EDGE_TYPES)

        assert await conn.fetchval("SELECT count(*) FROM koi_shared_documents WHERE document_rid = $1", rid) == 0

    @needs_db
    @pytest.mark.anyio
    async def test_control_share_under_a_declared_rid_writes_a_share_row(self, monkeypatch, conn):
        uid = _uid()
        rid = f"orn:koi-net.person:{uid}"
        events = [{"event_id": str(uuid.uuid4()), "rid": rid, "event_type": "NEW",
                   "contents": {"_koi_share": True, "message": "Shared"}}]
        poller = _bare_poller(monkeypatch, {"events": events}, pool=_SingleConnPool(conn))

        await poller._poll_peer(source_node=PEER, base_url="http://peer.invalid", rid_types=PEER_EDGE_TYPES)

        assert await conn.fetchval("SELECT count(*) FROM koi_shared_documents WHERE document_rid = $1", rid) == 1

    @needs_db
    @pytest.mark.anyio
    async def test_task_event_from_a_peer_edge_never_reaches_task_registry(self, monkeypatch, conn):
        uid = _uid()
        poller = _bare_poller(monkeypatch, {"events": _events(uid)}, pool=_SingleConnPool(conn))

        await poller._poll_peer(source_node=PEER, base_url="http://peer.invalid", rid_types=PEER_EDGE_TYPES)

        assert await conn.fetchval("SELECT count(*) FROM task_registry WHERE task_key = $1", f"scope-task-{uid}") == 0

    @needs_db
    @pytest.mark.anyio
    async def test_control_task_event_applies_when_the_edge_declares_task(self, monkeypatch, conn):
        uid = _uid()
        poller = _bare_poller(monkeypatch, {"events": _events(uid)}, pool=_SingleConnPool(conn))

        await poller._poll_peer(source_node=PEER, base_url="http://peer.invalid", rid_types=PEER_EDGE_TYPES + ["task"])

        assert await conn.fetchval("SELECT count(*) FROM task_registry WHERE task_key = $1", f"scope-task-{uid}") == 1

    @needs_db
    @pytest.mark.anyio
    async def test_issue_4_reproduction_task_event_on_a_vault_file_only_edge(self, monkeypatch, conn):
        # koi-processor-node issue #4 as reported: a NEW task event polled on an edge
        # that declares only Vault-file used to appear in task_registry.
        key = f"audit-scope-task-{_uid()}"
        event = {"event_id": f"e-{key}", "rid": key, "event_type": "NEW",
                 "contents": {"_koi_domain": "task",
                              "payload": {"task_key": key, "title": "audit marker task"}}}
        poller = _bare_poller(monkeypatch, {"events": [event]}, pool=_SingleConnPool(conn))

        await poller._poll_peer(source_node=PEER, base_url="http://peer.invalid", rid_types=["Vault-file"])

        assert await conn.fetchval("SELECT count(*) FROM task_registry WHERE task_key = $1", key) == 0
        # Confirmed, so the publisher does not deliver it again.
        assert poller._confirm_events.await_args.kwargs["event_ids"] == [f"e-{key}"]


# ---------------------------------------------------------------------------
# T. Task origin guard
# ---------------------------------------------------------------------------

LOCAL_ROW = {
    "title": "Local draft to a peer", "status": "waiting", "priority": "high",
    "context": "local context", "source_type": "outbound-comm", "tags": ["comm"],
}


async def _insert_local_task(conn, task_key):
    await conn.execute(
        """INSERT INTO task_registry (task_key, title, status, priority, context, source_type, tags)
           VALUES ($1, $2, $3, $4, $5, $6, $7)""",
        task_key, LOCAL_ROW["title"], LOCAL_ROW["status"], LOCAL_ROW["priority"],
        LOCAL_ROW["context"], LOCAL_ROW["source_type"], LOCAL_ROW["tags"],
    )


async def _row(conn, task_key):
    return await conn.fetchrow(
        "SELECT title, status, priority, context, source_type, tags, metadata FROM task_registry WHERE task_key = $1",
        task_key,
    )


HOSTILE = {"title": "Overwritten", "status": "done", "priority": "low", "context": "remote text",
           "source_type": "meeting", "tags": ["remote"]}


@needs_db
class TestTaskOriginGuard:
    @pytest.mark.anyio
    async def test_remote_insert_records_its_sender(self, conn):
        from api.domain_event_handlers import apply_domain_event

        key = f"scope-t-{_uid()}"
        await apply_domain_event(conn, "task", key, "NEW", {"task_key": key, "title": "Remote"}, PEER)

        meta = (await _row(conn, key))["metadata"]
        meta = json.loads(meta) if isinstance(meta, str) else meta
        assert meta == {"koi_origin_node": PEER}

    @pytest.mark.anyio
    async def test_same_sender_can_update(self, conn):
        from api.domain_event_handlers import apply_domain_event

        key = f"scope-t-{_uid()}"
        await apply_domain_event(conn, "task", key, "NEW", {"task_key": key, "title": "Remote"}, PEER)
        await apply_domain_event(conn, "task", key, "UPDATE", {"task_key": key, "title": "Remote v2", "status": "done"}, PEER)

        row = await _row(conn, key)
        assert (row["title"], row["status"]) == ("Remote v2", "done")

    @pytest.mark.anyio
    async def test_remote_event_cannot_change_a_local_task(self, conn):
        from api.domain_event_handlers import apply_domain_event

        key = f"scope-t-{_uid()}"
        await _insert_local_task(conn, key)
        before = dict(await _row(conn, key))

        await apply_domain_event(conn, "task", key, "UPDATE", {"task_key": key, **HOSTILE}, PEER)

        assert dict(await _row(conn, key)) == before

    @pytest.mark.anyio
    async def test_another_peer_cannot_change_a_peers_task(self, conn):
        from api.domain_event_handlers import apply_domain_event

        key = f"scope-t-{_uid()}"
        await apply_domain_event(conn, "task", key, "NEW", {"task_key": key, "title": "Remote"}, PEER)
        before = dict(await _row(conn, key))

        await apply_domain_event(conn, "task", key, "UPDATE", {"task_key": key, **HOSTILE}, OTHER_PEER)

        assert dict(await _row(conn, key)) == before

    @pytest.mark.anyio
    async def test_remote_forget_cannot_delete_a_local_task(self, conn):
        from api.domain_event_handlers import apply_domain_event

        key = f"scope-t-{_uid()}"
        await _insert_local_task(conn, key)

        await apply_domain_event(conn, "task", key, "FORGET", {"task_key": key}, PEER)

        assert await _row(conn, key) is not None

    @pytest.mark.anyio
    async def test_refusal_log_lines_escape_the_peer_task_key(self, conn, caplog):
        from api.domain_event_handlers import apply_domain_event

        key = f"scope-t-{_uid()}\nFORGED domain.task.apply key=x" + "y" * 200
        await _insert_local_task(conn, key)

        with caplog.at_level("WARNING", logger="api.domain_event_handlers"):
            await apply_domain_event(conn, "task", key, "UPDATE", {"task_key": key, **HOSTILE}, PEER)
            await apply_domain_event(conn, "task", key, "FORGET", {"task_key": key}, PEER)

        lines = [r.getMessage() for r in caplog.records if "domain.task.refuse_" in r.getMessage()]
        assert len(lines) == 2
        assert all("\n" not in line and len(line) < 260 for line in lines)

    @pytest.mark.anyio
    async def test_another_peer_cannot_delete_a_peers_task(self, conn):
        from api.domain_event_handlers import apply_domain_event

        key = f"scope-t-{_uid()}"
        await apply_domain_event(conn, "task", key, "NEW", {"task_key": key, "title": "Remote"}, PEER)

        await apply_domain_event(conn, "task", key, "FORGET", {"task_key": key}, OTHER_PEER)

        assert await _row(conn, key) is not None

    @pytest.mark.anyio
    async def test_control_sender_can_delete_its_own_task(self, conn):
        from api.domain_event_handlers import apply_domain_event

        key = f"scope-t-{_uid()}"
        await apply_domain_event(conn, "task", key, "NEW", {"task_key": key, "title": "Remote"}, PEER)

        await apply_domain_event(conn, "task", key, "FORGET", {"task_key": key}, PEER)

        assert await _row(conn, key) is None

    @pytest.mark.anyio
    async def test_payload_task_key_cannot_redirect_to_a_local_task(self, conn):
        """The guard keys on the row the event would touch, whatever the event's RID says."""
        from api.domain_event_handlers import apply_domain_event

        key = f"scope-t-{_uid()}"
        await _insert_local_task(conn, key)
        before = dict(await _row(conn, key))

        await apply_domain_event(conn, "task", f"decoy-{key}", "UPDATE", {"task_key": key, **HOSTILE}, PEER)
        await apply_domain_event(conn, "task", f"decoy-{key}", "FORGET", {"task_key": key}, PEER)

        assert dict(await _row(conn, key)) == before
