"""connect-peers.sh: what it shows the operator, which inbound edge it offers, and how it
approves. These tests check:

  D. Display. The peer's node_name is shown only as a JSON string, at most 49 printed
     characters, so a newline or terminal escape in it cannot forge a prompt line.
  B. Step 7b offers only a PROPOSED inbound edge, shows its declared types as JSON, and
     refuses a stored row that is not printable ASCII.
  L. Step 7: the approval body is built by json.dumps, and a failed approval request
     is reported, not fatal.
  T. The admin token never reaches curl's arguments.

The script runs for real with bash, against a fake curl (no network) and a stub psycopg2
whose rows come from the test, in temp directories, as in test_connect_peers_remote_values.
"""
import json
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
SCRIPT = REPO / "scripts" / "federation" / "connect-peers.sh"
GOOD_RID = "orn:koi-net.node:remote-peer+" + "a" * 64
LOCAL_RID = "orn:koi-net.node:local+" + "b" * 64
KEY = "AAAAB3NzaC1lZDI1NTE5AAAA"  # any base64: only its fingerprint is printed
FAKE_TOKEN = "fake-admin-token-connect-checks"

FAKE_CURL = r"""#!/bin/bash
# Fake curl: log each call's arguments, one JSON list per line, and any -d body; never touch the network.
python3 -c 'import json,sys; print(json.dumps(sys.argv[1:]))' "$@" >> "$NC_CURL_LOG"
url="${@: -1}"
case "$*" in *'%{http_code}'*) printf '200'; exit 0 ;; esac
case "$url" in
  *127.0.0.1*/koi-net/health) cat "$NC_LOCAL_HEALTH" ;;
  */koi-net/health) cat "$NC_REMOTE_HEALTH" ;;
  */koi-net/handshake) echo '{"type": "handshake_response", "accepted": true, "edge_status": "PROPOSED"}' ;;
  */koi-net/edges/approve)
    if [[ -n "${NC_APPROVE_FAILS:-}" ]]; then exit 22; fi
    echo '{"status": "approved"}' ;;
  *) echo '{}' ;;
esac
exit 0
"""

# Rows by query: step 7's outbound lookup, step 7b's inbound row, the summary's status.
STUB_PSYCOPG2 = """import json, os
class _C:
    _row = None
    def cursor(self): return self
    def execute(self, sql, params=None):
        with open(os.environ["NC_PSY_LOG"], "a") as f:
            f.write(json.dumps([sql.split()[0], list(params or [])]) + "\\n")
        if "rid_types FROM koi_net_edges" in sql:
            self._row = json.loads(os.environ.get("NC_INBOUND_ROW", "null"))
        elif "SELECT edge_rid FROM koi_net_edges" in sql:
            self._row = json.loads(os.environ.get("NC_OUTBOUND_ROW", "null"))
        else:
            self._row = None
    def fetchone(self): return tuple(self._row) if self._row is not None else None
    def close(self): pass
    autocommit = False
def connect(url): return _C()
"""


def run_script(tmp_path, *, name="remote-peer", inbound=None, outbound=None, approve_fails=False):
    bin_dir, stub, cfg, state = (tmp_path / d for d in ("bin", "stub", "kp", "state"))
    for d in (bin_dir, stub, cfg / "config", state, tmp_path / "home"):
        d.mkdir(parents=True, exist_ok=True)
    (bin_dir / "curl").write_text(FAKE_CURL)
    (bin_dir / "curl").chmod(0o755)
    (bin_dir / "python3").symlink_to(sys.executable)
    (stub / "psycopg2.py").write_text(STUB_PSYCOPG2)
    (cfg / "config" / "personal.env").write_text(
        "KOI_NET_REQUIRE_APPROVED_EDGE_FOR_POLL=true\nKOI_ENFORCE_SOURCE_KEY_RID_BINDING=true\n"
        "KOI_BASE_URL=http://192.0.2.10:8400\n")
    (state / "admin_token").write_text(FAKE_TOKEN + "\n")
    registry = tmp_path / "registry.json"
    registry.write_text("[]")
    remote = tmp_path / "remote.json"
    remote.write_text(json.dumps({"node": {"node_rid": GOOD_RID, "node_name": name, "node_type": "FULL",
                                           "public_key": KEY, "provides": {"event": [], "state": []}}}))
    local = tmp_path / "local.json"
    local.write_text(json.dumps({"node": {"node_rid": LOCAL_RID, "node_name": "local",
                                          "node_type": "FULL", "public_key": KEY}}))
    env = {
        "PATH": f"{bin_dir}:/usr/bin:/bin", "HOME": str(tmp_path / "home"), "PYTHONPATH": str(stub),
        "PYTHONDONTWRITEBYTECODE": "1", "KOI_API_PORT": "8400", "KOI_PROCESSOR_DIR": str(cfg),
        "KOI_STATE_DIR": str(state), "PEER_REGISTRY": str(registry),
        "NC_CURL_LOG": str(tmp_path / "curl.log"), "NC_PSY_LOG": str(tmp_path / "psy.log"),
        "NC_REMOTE_HEALTH": str(remote), "NC_LOCAL_HEALTH": str(local),
        "NC_INBOUND_ROW": json.dumps(inbound), "NC_OUTBOUND_ROW": json.dumps(outbound),
    }
    if approve_fails:
        env["NC_APPROVE_FAILS"] = "1"
    proc = subprocess.run(["/bin/bash", str(SCRIPT), "http://peer.invalid:8400"], input="y\n" * 8, env=env,
                          capture_output=True, text=True, timeout=60)
    log = tmp_path / "curl.log"
    calls = [json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []
    return proc, calls


def _approve_calls(calls):
    return [c for c in calls if c and c[-1].endswith("/koi-net/edges/approve")]


def _body(call):
    return json.loads(call[call.index("-d") + 1])


INBOUND_EDGE = "orn:koi-net.edge:" + GOOD_RID + ">" + LOCAL_RID + ":poll"
OUTBOUND_EDGE = "orn:koi-net.edge:" + LOCAL_RID + ">" + GOOD_RID + ":poll"


# ------------------------------------------------------------------ D. display

def test_d_a_name_with_a_newline_and_escape_cannot_forge_a_prompt_line(tmp_path):
    forged = "peer\n  Key fingerprint: FORGED\x1b[2K\x1b[1A"
    proc, _ = run_script(tmp_path, name=forged)
    out = proc.stdout + proc.stderr
    assert "\x1b" not in out
    # The escaped name may contain the words, but only inside its JSON string: exactly one
    # line starts with "Key fingerprint:", and it is the real one.
    lines = [l.strip() for l in out.splitlines() if l.strip().startswith("Key fingerprint:")]
    assert len(lines) == 1 and "FORGED" not in lines[0], lines


def test_d_the_shown_name_is_capped_at_49_characters(tmp_path):
    proc, _ = run_script(tmp_path, name="n" * 300)
    line = next(l for l in proc.stdout.splitlines() if l.strip().startswith("Remote node:"))
    shown = line.split("Remote node:", 1)[1].strip()
    assert shown.startswith('"') and len(shown) <= 49, shown


# ------------------------------------------------------------------ B. step 7b

def test_b_a_proposed_inbound_edge_is_offered_with_its_types_and_approved(tmp_path):
    proc, calls = run_script(tmp_path, inbound=[INBOUND_EDGE, "PROPOSED", ["Person", "Vault-file"]])
    assert '["Person", "Vault-file"]' in proc.stdout, proc.stdout[-1500:]
    assert [_body(c) for c in _approve_calls(calls)] == [{"edge_rid": INBOUND_EDGE}]


def test_b_an_inbound_edge_that_is_not_proposed_is_left_unchanged(tmp_path):
    proc, calls = run_script(tmp_path, inbound=[INBOUND_EDGE, "REVOKED", ["Person"]])
    assert "Inbound edge is REVOKED, left unchanged" in proc.stdout + proc.stderr, proc.stdout[-1500:]
    assert _approve_calls(calls) == []


def test_b_a_stored_row_that_is_not_printable_ascii_is_refused(tmp_path):
    proc, calls = run_script(tmp_path, inbound=[INBOUND_EDGE, "PROPOSED", ["Person\n  [y/N]: y", "task"]])
    assert "not printable ASCII" in proc.stdout + proc.stderr
    assert "[y/N]: y" not in proc.stdout.replace("  [y/N]: ", "")
    assert _approve_calls(calls) == []


# ------------------------------------------------------------------ L. step 7

def test_l_the_outbound_approval_body_is_built_by_json_dumps(tmp_path):
    quoted = OUTBOUND_EDGE + '","x":"y'  # printable ASCII; interpolated, it would add a key
    proc, calls = run_script(tmp_path, outbound=[quoted])
    bodies = [_body(c) for c in _approve_calls(calls)]
    assert {"edge_rid": quoted} in bodies, (bodies, proc.stdout[-1500:])


def test_l_a_failed_outbound_approval_is_reported_and_the_script_goes_on(tmp_path):
    proc, calls = run_script(tmp_path, outbound=[OUTBOUND_EDGE], approve_fails=True)
    out = proc.stdout + proc.stderr
    assert "Edge approval failed" in out, out[-1500:]
    assert "Connection Status" in out, out[-1500:]


# ------------------------------------------------------------------ T. the token

def test_t_the_admin_token_never_reaches_curls_arguments(tmp_path):
    _, calls = run_script(tmp_path, inbound=[INBOUND_EDGE, "PROPOSED", ["Person"]], outbound=[OUTBOUND_EDGE])
    assert len(_approve_calls(calls)) == 2
    assert not any(FAKE_TOKEN in arg for call in calls for arg in call)
    assert all(any(a.startswith("@/dev/fd/") for a in c) for c in _approve_calls(calls))
