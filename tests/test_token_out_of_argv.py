"""The admin token never reaches a command line in setup-node.sh's koi-sync,
smoke-vault-sync.sh, soak-check.sh or bootstrap-node.sh's vault-sync step.

Any local user can read a process's arguments. The token now reaches curl as a header
read from a file descriptor (koi-sync, soak-check.sh locally, bootstrap-node.sh), from a
0600 file in a private directory removed on exit (the smoke test, local mode), or over
ssh's stdin (the smoke test in two-peer mode, and soak-check.sh's peer requests).

Each script runs for real with bash, offline, against fakes. The fake curl records, as
booleans and counts only, whether the token is in its own arguments, whether a header
file it was given carries the token, and how many of its ancestor processes hold the
token in their arguments (a pid-by-pid walk up the process tree). The token is fake and
is never printed.
"""
import glob
import json
import os
import re
import stat
import subprocess
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[1]
SETUP = REPO / "scripts" / "federation" / "setup-node.sh"
SMOKE = REPO / "scripts" / "federation" / "smoke-vault-sync.sh"
FAKE_TOKEN = "fake-token-out-of-argv-0123"

FAKE_CURL = f"""#!{sys.executable}
import json, os, subprocess, sys
args = sys.argv[1:]
token = os.environ["NC_TOKEN"]
header_ok = None
for i, a in enumerate(args):
    if a == "-H" and i + 1 < len(args) and args[i + 1].startswith("@"):
        path = args[i + 1][1:]
        st = os.stat(path)
        with open(path) as f:
            header_ok = f.read() == "Authorization: Bearer " + token + "\\n"
        if not path.startswith("/dev/fd/"):
            header_ok = header_ok and (st.st_mode & 0o077) == 0
ancestors_with_token, pid = 0, os.getppid()
for _ in range(12):
    if pid <= 1:
        break
    a = subprocess.run(["ps", "-o", "args=", "-p", str(pid)], capture_output=True, text=True).stdout
    ancestors_with_token += token in a
    pid = int(subprocess.run(["ps", "-o", "ppid=", "-p", str(pid)], capture_output=True, text=True).stdout.strip() or 1)
with open(os.environ["NC_CURL_LOG"], "a") as f:
    f.write(json.dumps({{"url": args[-1] if args else "", "urls": [a for a in args if a.startswith("http")],
                         "post": "POST" in args,
                         "token_in_argv": any(token in a for a in args), "header_ok": header_ok,
                         "ancestors_with_token": ancestors_with_token}}) + "\\n")
print("{{}}")
"""


def _fakebin(tmp_path, extra=()):
    fakebin = tmp_path / "bin"
    fakebin.mkdir(exist_ok=True)
    (fakebin / "curl").write_text(FAKE_CURL)
    (fakebin / "curl").chmod(0o755)
    for name, text in extra:
        (fakebin / name).write_text(text)
        (fakebin / name).chmod(0o755)
    return fakebin


def _calls(log):
    return [json.loads(l) for l in log.read_text().splitlines()] if log.exists() else []


def _env(tmp_path, fakebin, **extra):
    tmpdir = tmp_path / "tmp"
    tmpdir.mkdir(exist_ok=True)
    return {"PATH": f"{fakebin}:/usr/bin:/bin", "HOME": str(tmp_path), "TMPDIR": str(tmpdir),
            "NC_TOKEN": FAKE_TOKEN, "NC_CURL_LOG": str(tmp_path / "curl.log"), **extra}


# ------------------------------------------------------------------ setup-node.sh's koi-sync

def _koi_sync(tmp_path, with_token):
    text = SETUP.read_text()
    body = re.search(r"<<'KOISYNC_INNER'\n(.*?)\nKOISYNC_INNER\n", text, re.S).group(1)
    state = tmp_path / "state"
    state.mkdir()
    if with_token:
        (state / "admin_token").write_text(FAKE_TOKEN + "\n")
    script = tmp_path / "koi-sync"
    script.write_text(body.replace("@@STATE_DIR@@", str(state)).replace("@@KOI_PORT@@", "59997"))
    return script


def test_koi_sync_sends_the_token_as_a_header_never_an_argument(tmp_path):
    script = _koi_sync(tmp_path, with_token=True)
    env = _env(tmp_path, _fakebin(tmp_path))
    for cmd in ("status", "sync"):
        r = subprocess.run(["bash", str(script), cmd], env=env, capture_output=True, text=True, timeout=60)
        assert r.returncode == 0, r.stderr[-400:]
        assert FAKE_TOKEN not in r.stdout + r.stderr
    calls = _calls(tmp_path / "curl.log")
    assert [(c["url"].rsplit("/", 1)[1], c["post"]) for c in calls] == [("status", False), ("trigger", True)]
    assert all(c["header_ok"] is True for c in calls), calls
    assert not any(c["token_in_argv"] or c["ancestors_with_token"] for c in calls), calls


def test_koi_sync_without_a_token_sends_no_header(tmp_path):
    script = _koi_sync(tmp_path, with_token=False)
    env = _env(tmp_path, _fakebin(tmp_path))
    r = subprocess.run(["bash", str(script), "status"], env=env, capture_output=True, text=True, timeout=60)
    assert r.returncode == 0, r.stderr[-400:]
    assert [c["header_ok"] for c in _calls(tmp_path / "curl.log")] == [None]


def test_koi_sync_has_no_eval_left():
    text = SETUP.read_text()
    body = re.search(r"<<'KOISYNC_INNER'\n(.*?)\nKOISYNC_INNER\n", text, re.S).group(1)
    assert "eval " not in body and "Bearer $TOKEN" not in body


# ------------------------------------------------------------------ smoke-vault-sync.sh, local

def _smoke_env(tmp_path, fakebin, **extra):
    koi_python = fakebin / "koi-python"
    koi_python.write_text('#!/bin/sh\ncase "$*" in *" cleanup "*|*" record "*) exit 0 ;; esac\n'
                          f'exec "{sys.executable}" "$@"\n')
    koi_python.chmod(0o755)
    vault = tmp_path / "vault"
    vault.mkdir(exist_ok=True)
    return _env(tmp_path, fakebin, KOI_PYTHON=str(koi_python), VAULT_PATH=str(vault),
                KOI_TEST_API_URL="http://127.0.0.1:59998",
                KOI_TEST_DATABASE_URL="postgresql://koi@127.0.0.1:1/koi_test_vault",
                PEER_NAME="test-peer", **extra)


def test_smoke_local_sends_the_token_from_a_private_file_and_removes_it(tmp_path):
    fakebin = _fakebin(tmp_path, [("psql", "#!/bin/sh\nexit 97\n"), ("ssh", "#!/bin/sh\nexit 97\n")])
    env = _smoke_env(tmp_path, fakebin, KOI_ADMIN_TOKEN=FAKE_TOKEN)
    r = subprocess.run(["bash", str(SMOKE), "--apply"], env=env, capture_output=True, text=True, timeout=60)
    # The fake psql fails the preflight, so the run stops after the health check.
    assert r.returncode == 1, r.stdout[-600:] + r.stderr[-600:]
    assert FAKE_TOKEN not in r.stdout + r.stderr
    health = [c for c in _calls(tmp_path / "curl.log") if c["url"].endswith("/health")]
    assert len(health) == 1 and health[0]["header_ok"] is True, health
    assert not health[0]["token_in_argv"] and health[0]["ancestors_with_token"] == 0, health
    assert glob.glob(os.path.join(env["TMPDIR"], "koi-smoke-auth.*")) == []


def test_smoke_local_without_a_token_writes_no_file(tmp_path):
    fakebin = _fakebin(tmp_path, [("psql", "#!/bin/sh\nexit 97\n"), ("ssh", "#!/bin/sh\nexit 97\n")])
    env = _smoke_env(tmp_path, fakebin)
    subprocess.run(["bash", str(SMOKE), "--apply"], env=env, capture_output=True, text=True, timeout=60)
    health = [c for c in _calls(tmp_path / "curl.log") if c["url"].endswith("/health")]
    assert [c["header_ok"] for c in health] == [None]
    assert glob.glob(os.path.join(env["TMPDIR"], "koi-smoke-auth.*")) == []


# ------------------------------------------------------------------ smoke-vault-sync.sh, two-peer

# Fake ssh: record whether the token is in its arguments, then run the remote command
# string the way sshd does (the login shell's -c), with this test's fakes on PATH.
FAKE_SSH = f"""#!{sys.executable}
import json, os, sys
args = sys.argv[1:]
with open(os.environ["NC_SSH_LOG"], "a") as f:
    f.write(json.dumps({{"host": args[0], "token_in_argv": any(os.environ["NC_TOKEN"] in a for a in args)}}) + "\\n")
os.execv("/bin/sh", ["sh", "-c", " ".join(args[1:])])
"""


def _peer_trigger(tmp_path, token):
    text = SMOKE.read_text()
    func = re.search(r"^peer_trigger\(\) \{\n.*?^\}\n", text, re.S | re.M).group(0)
    fakebin = _fakebin(tmp_path, [("ssh", FAKE_SSH)])
    env = _env(tmp_path, fakebin, NC_SSH_LOG=str(tmp_path / "ssh.log"),
               PEER_KOI_ADMIN_TOKEN=token, PEER_SSH="peer.invalid", API_PORT="59996")
    r = subprocess.run(["bash", "-c", func + "peer_trigger"], env=env, capture_output=True, text=True, timeout=60)
    ssh = [json.loads(l) for l in (tmp_path / "ssh.log").read_text().splitlines()]
    return r, ssh, _calls(tmp_path / "curl.log")


def test_peer_trigger_sends_the_token_over_ssh_stdin(tmp_path):
    r, ssh, curl = _peer_trigger(tmp_path, FAKE_TOKEN)
    assert r.returncode == 0, r.stderr[-400:]
    assert FAKE_TOKEN not in r.stdout + r.stderr
    assert ssh == [{"host": "peer.invalid", "token_in_argv": False}]
    assert len(curl) == 1 and curl[0]["url"] == "http://localhost:59996/koi-net/vault-sync/trigger" and curl[0]["post"]
    assert curl[0]["header_ok"] is True and not curl[0]["token_in_argv"] and curl[0]["ancestors_with_token"] == 0, curl


def test_peer_trigger_without_a_token_sends_no_header(tmp_path):
    r, ssh, curl = _peer_trigger(tmp_path, "")
    assert r.returncode == 0, r.stderr[-400:]
    assert [c["header_ok"] for c in curl] == [None] and curl[0]["post"]


def test_both_peer_trigger_call_sites_use_the_function():
    text = SMOKE.read_text()
    assert "PEER_CURL" not in text and "Bearer ${PEER_KOI_ADMIN_TOKEN}" not in text
    assert text.count("peer_trigger >/dev/null 2>&1") == 2


# ------------------------------------------------------------------ soak-check.sh

SOAK = REPO / "scripts" / "federation" / "soak-check.sh"
LOCAL_TOKEN = "fake-local-token-soak-4567"
PEER_TOKEN = "fake-peer-token-soak-89ab"

# Fake curl for two tokens: which one the header file carries ("local", "peer", "bad" or
# None), whether either token is in its own arguments or an ancestor's, and the body.
FAKE_CURL_2 = f"""#!{sys.executable}
import json, os, subprocess, sys
args = sys.argv[1:]
tokens = {{"local": os.environ["NC_LOCAL_TOKEN"], "peer": os.environ["NC_PEER_TOKEN"]}}
header = None
for i, a in enumerate(args):
    if a == "-H" and i + 1 < len(args) and args[i + 1].startswith("@"):
        with open(args[i + 1][1:]) as f:
            text = f.read()
        header = next((k for k, t in tokens.items() if text == "Authorization: Bearer " + t + "\\n"), "bad")
ancestors, pid = 0, os.getppid()
for _ in range(12):
    if pid <= 1:
        break
    a = subprocess.run(["ps", "-o", "args=", "-p", str(pid)], capture_output=True, text=True).stdout
    ancestors += any(t in a for t in tokens.values())
    pid = int(subprocess.run(["ps", "-o", "ppid=", "-p", str(pid)], capture_output=True, text=True).stdout.strip() or 1)
with open(os.environ["NC_CURL_LOG"], "a") as f:
    f.write(json.dumps({{"side": os.environ.get("NC_SIDE", "local"), "url": args[-1], "post": "POST" in args,
                         "body": args[args.index("-d") + 1] if "-d" in args else None, "header": header,
                         "token_in_argv": any(t in a for a in args for t in tokens.values()),
                         "ancestors_with_token": ancestors}}) + "\\n")
print(json.dumps({{"pending_events": 0, "metrics": {{"scans_completed": 1, "watcher_enabled": True}}, "total_drift": 0}}))
"""

# Fake ssh: record whether either token is in its arguments, then run the remote command
# string the way sshd does (the login shell's -c), as the peer: its own HOME, with stdin.
FAKE_SSH_2 = f"""#!{sys.executable}
import json, os, sys
args = sys.argv[1:]
tokens = (os.environ["NC_LOCAL_TOKEN"], os.environ["NC_PEER_TOKEN"])
with open(os.environ["NC_SSH_LOG"], "a") as f:
    f.write(json.dumps({{"host": args[0], "token_in_argv": any(t in a for a in args for t in tokens)}}) + "\\n")
os.execve("/bin/sh", ["sh", "-c", " ".join(args[1:])], dict(os.environ, NC_SIDE="peer", HOME=os.environ["NC_PEER_HOME"]))
"""


def _soak(tmp_path, *, local_token, peer_token_file):
    fakebin = tmp_path / "bin"
    fakebin.mkdir()
    for name, text in (("curl", FAKE_CURL_2), ("ssh", FAKE_SSH_2)):
        (fakebin / name).write_text(text)
        (fakebin / name).chmod(0o755)
    (fakebin / "python3").symlink_to(sys.executable)
    project = tmp_path / "project"
    (project / "scripts" / "federation").mkdir(parents=True)
    script = project / "scripts" / "federation" / "soak-check.sh"
    script.write_text(SOAK.read_text())  # its durable log lands under this temp project
    peer_home = tmp_path / "peer-home"
    (peer_home / ".config" / "personal-koi" / "koi-state").mkdir(parents=True)
    if peer_token_file:
        (peer_home / ".config" / "personal-koi" / "koi-state" / "admin_token").write_text(PEER_TOKEN + "\n")
    (tmp_path / "local-state").mkdir()
    env = {"PATH": f"{fakebin}:/usr/bin:/bin", "HOME": str(tmp_path), "TMPDIR": str(tmp_path),
           "NC_LOCAL_TOKEN": LOCAL_TOKEN, "NC_PEER_TOKEN": PEER_TOKEN, "NC_PEER_HOME": str(peer_home),
           "NC_CURL_LOG": str(tmp_path / "curl.log"), "NC_SSH_LOG": str(tmp_path / "ssh.log"),
           "KOI_STATE_DIR": str(tmp_path / "local-state"), "PEER_SSH": "peer@peer.invalid", "API_PORT": "59995",
           "SOAK_LOG": str(tmp_path / "soak.jsonl")}
    if local_token:
        env["KOI_ADMIN_TOKEN"] = LOCAL_TOKEN
    r = subprocess.run(["bash", str(script)], env=env, capture_output=True, text=True, timeout=60)
    ssh = [json.loads(l) for l in (tmp_path / "ssh.log").read_text().splitlines()]
    return r, ssh, _calls(tmp_path / "curl.log")


def _requests(curl):
    return [(c["side"], c["url"].rsplit("/", 1)[1], c["post"], c["body"]) for c in curl]


SOAK_REQUESTS = [("local", "status", False, None), ("local", "reconcile", True, '{"mode":"detect"}'),
                 ("peer", "status", False, None), ("peer", "reconcile", True, '{"mode":"detect"}')]


def test_soak_check_sends_each_token_as_a_header_never_an_argument(tmp_path):
    r, ssh, curl = _soak(tmp_path, local_token=True, peer_token_file=True)
    assert r.returncode == 0, r.stdout[-600:] + r.stderr[-600:]
    assert LOCAL_TOKEN not in r.stdout + r.stderr and PEER_TOKEN not in r.stdout + r.stderr
    assert _requests(curl) == SOAK_REQUESTS, curl
    assert [c["header"] for c in curl] == ["local", "local", "peer", "peer"], curl
    assert all(c["url"] == "http://localhost:59995/koi-net/vault-sync/" + c["url"].rsplit("/", 1)[1] for c in curl)
    assert not any(c["token_in_argv"] or c["ancestors_with_token"] for c in curl), curl
    # One ssh call reads the peer's token, two carry the requests; none has a token in its arguments.
    assert ssh == [{"host": "peer@peer.invalid", "token_in_argv": False}] * 3, ssh


def test_soak_check_without_tokens_sends_no_header(tmp_path):
    r, _, curl = _soak(tmp_path, local_token=False, peer_token_file=False)
    assert r.returncode == 0, r.stdout[-600:] + r.stderr[-600:]
    assert _requests(curl) == SOAK_REQUESTS, curl
    assert [c["header"] for c in curl] == [None] * 4, curl


# ------------------------------------------------------------------ bootstrap-node.sh

BOOTSTRAP = REPO / "scripts" / "federation" / "bootstrap-node.sh"


@pytest.mark.skipif(not BOOTSTRAP.exists(), reason="scripts/federation/bootstrap-node.sh is not in this tree")
def test_bootstrap_vault_sync_step_sends_the_token_as_a_header(tmp_path):
    # Bootstrap's step 13 needs a running node, WireGuard and an invite, so its vault-sync
    # block is taken out of the script and run for real with bash, with log stubs.
    text = BOOTSTRAP.read_text()
    block = re.search(r"\n    # Configure vault sync \(non-fatal\)\n(.*?\n    fi\n)", text, re.S).group(1)
    script = tmp_path / "vault-sync-step.sh"
    script.write_text('log_info() { :; }\nlog_warn() { echo "WARN: $*" >&2; }\n' + block)
    env = _env(tmp_path, _fakebin(tmp_path), LOCAL_ADMIN_TOKEN=FAKE_TOKEN, KOI_PORT="59994",
               INVITE_VAULT_SYNC_FOLDER="Shared")
    r = subprocess.run(["bash", str(script)], env=env, capture_output=True, text=True, timeout=60)
    assert r.returncode == 0 and "WARN" not in r.stderr, r.stderr[-400:]
    calls = _calls(tmp_path / "curl.log")
    assert [(c["urls"], c["post"]) for c in calls] == [(["http://127.0.0.1:59994/koi-net/vault-sync/configure"], True)]
    assert calls[0]["header_ok"] is True and not calls[0]["token_in_argv"] and calls[0]["ancestors_with_token"] == 0


def test_no_script_expands_a_token_into_a_bearer_header():
    scripts = sorted((REPO / "scripts").rglob("*.sh"))
    assert len(scripts) > 20, len(scripts)  # the scan found the scripts at all
    expanded = re.compile(r"Bearer \$")
    assert expanded.search('-H "Authorization: Bearer ${TOKEN}"')  # the pattern catches the old form
    offenders = [(p.relative_to(REPO).as_posix(), n) for p in scripts
                 for n, line in enumerate(p.read_text(errors="replace").splitlines(), 1) if expanded.search(line)]
    assert offenders == [], offenders
