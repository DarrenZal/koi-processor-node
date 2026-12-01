"""Error responses in api/pipeline_metadata_api.py never carry the exception text (offline).

Four handlers catch every exception and answer the caller, who may be anonymous:
/api/koi/graph/provenance, /api/koi/rids, /api/koi/rid-lookup and /api/koi/cat/chain.
Each one now answers with a fixed "internal error" and logs only the exception type,
with the RID quoted by %r, so exception text can neither reach the caller nor forge
log lines (log injection through a newline).

Each test raises an exception whose message holds a marker and a newline, then checks
that the marker is in neither the response nor the log. NEGATIVE CONTROL: on the base
commit every handler returns "error": str(e) and logs the raw message, so all four
tests fail there and pass here.
"""
from __future__ import annotations

import asyncio
import importlib
import json
import logging
import pathlib
import sys
import types

import pytest

REPO = pathlib.Path(__file__).resolve().parents[1]
API_DIR = REPO / "api"

MARKER = "MARKER-7f3a"
MESSAGE = f"{MARKER} detail\nFORGED log line"
RID = "orn:regen.document:github/acme/some-repo"


@pytest.fixture
def pm(monkeypatch):
    monkeypatch.setenv("POSTGRES_URL", "postgresql://u:p@localhost:5432/db")  # mocked; never dialed
    monkeypatch.syspath_prepend(str(API_DIR))
    sys.modules.pop("pipeline_metadata_api", None)
    return importlib.import_module("pipeline_metadata_api")


@pytest.fixture
def failing_connect(monkeypatch):
    import asyncpg

    async def _connect(*args, **kwargs):
        raise RuntimeError(MESSAGE)

    monkeypatch.setattr(asyncpg, "connect", _connect)


def _assert_clean(result, caplog):
    assert result["error"] == "internal error"
    assert MARKER not in json.dumps(result)
    assert MARKER not in caplog.text
    assert "FORGED" not in caplog.text
    assert "RuntimeError" in caplog.text


def test_provenance_error_hides_exception_text(pm, failing_connect, caplog):
    caplog.set_level(logging.ERROR)
    result = asyncio.run(pm.get_document_provenance(rid=RID, user_email=None))
    _assert_clean(result, caplog)
    assert result["found"] is False


def test_list_rids_error_hides_exception_text(pm, failing_connect, caplog):
    caplog.set_level(logging.ERROR)
    result = asyncio.run(pm.list_available_rids(
        limit=50, source=None, context=None, offset=0,
        indexed_after=None, indexed_before=None, user_email=None,
    ))
    _assert_clean(result, caplog)
    assert result["rids"] == []


def test_rid_lookup_error_hides_exception_text(pm, failing_connect, caplog):
    caplog.set_level(logging.ERROR)
    result = asyncio.run(pm.rid_lookup(rid=RID, include_chunks=True, limit=50, user_email=None))
    _assert_clean(result, caplog)
    assert result["found"] is False


def test_cat_chain_error_hides_exception_text(pm, monkeypatch, caplog):
    class FailingChain:
        async def initialize(self):
            raise RuntimeError(MESSAGE)

    fake = types.ModuleType("cat_receipt_chain")
    fake.CATReceiptChain = FailingChain
    monkeypatch.setitem(sys.modules, "cat_receipt_chain", fake)
    caplog.set_level(logging.ERROR)
    result = asyncio.run(pm.get_cat_receipt_chain(rid=RID))
    _assert_clean(result, caplog)
    assert result["found"] is False
