"""Tests for pi-web-dispatch. No real pi-web traffic: `call` is replaced
with a fake transport."""
import datetime
import fcntl
import hashlib
import json
import shlex
import sys
import threading
import time
import urllib.error
import urllib.parse
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
from pi_web_dispatch import cli as pd

_REAL_CALL = pd.call  # before fixtures replace it with the fake transport


# ---------------------------------------------------------------- fake transport
class FakeTransport:
    """Minimal pi-web API stand-in: per-session messages and statuses."""

    def __init__(self, streaming=False):
        self.messages = {}          # session_id -> [msg, ...]
        self.statuses = {}          # session_id -> status entry
        self.apply_count = 0
        self.streaming = streaming
        self.created = 0
        self.refused_sessions = set()
        self.ws_projects = [{"id": "proj-1", "name": "demo-app",
                             "path": "/home/user/projects/demo-app"}]
        self.ws_workspaces = {"proj-1": [
            {"id": "ws-1", "projectId": "proj-1",
             "path": "/home/user/projects/demo-app",
             "label": "demo-app", "isMain": True}]}
        self.ws_files = {}
        self.ws_puts = []
        self.ws_deletes = []
        self.ws_fail_put = False
        self.ws_fail_put_paths = set()
        self.ws_truncate = False

    def add_session(self, sid, cwd="/home/user/projects/demo-app"):
        self.messages.setdefault(sid, [])
        self.statuses[sid] = {
            "sessionId": sid,
            "isStreaming": self.streaming,
            "activity": {"phase": "streaming" if self.streaming else "idle"},
        }

    def set_idle(self, sid):
        self.statuses[sid] = {"sessionId": sid, "isStreaming": False,
                              "activity": {"phase": "idle"}}

    def inject_assistant(self, sid, text):
        self.messages[sid].append(
            {"role": "assistant", "content": [{"type": "text", "text": text}]})

    def raw_call(self, method, path, data=None, content_type=None):
        parsed = urllib.parse.urlsplit(path)
        route = parsed.path
        query = urllib.parse.parse_qs(parsed.query)
        parts = route.strip("/").split("/")
        if parts[:4] == ["api", "machines", "local", "projects"]:
            if len(parts) == 4 and method == "GET":
                return 200, json.dumps(self.ws_projects).encode("utf-8")
            if len(parts) == 6 and parts[5] == "workspaces" \
                    and method == "GET":
                pid = parts[4]
                return 200, json.dumps(
                    {"workspaces": self.ws_workspaces.get(pid, [])}
                ).encode("utf-8")
            if len(parts) == 8 and parts[5] == "workspaces" \
                    and parts[7] == "file":
                pid, wid = parts[4], parts[6]
                rel = query.get("path", [""])[0]
                key = (pid, wid, rel)
                if method == "GET":
                    if key not in self.ws_files:
                        return 404, json.dumps({"error": "Path does not exist"}).encode()
                    raw = self.ws_files[key]
                    content = raw.decode("utf-8")
                    truncated = False
                    if self.ws_truncate:
                        content = content[:max(0, len(content) // 2)]
                        truncated = True
                    return 200, json.dumps(
                        {"path": rel, "size": len(raw), "content": content,
                         "truncated": truncated}).encode("utf-8")
                if method == "PUT":
                    overwrite = query.get("overwrite", ["true"])[0] != "false"
                    self.ws_puts.append({"pid": pid, "wid": wid, "path": rel,
                                         "overwrite": overwrite,
                                         "bytes": data})
                    if self.ws_fail_put \
                            or rel in self.ws_fail_put_paths:
                        return 500, json.dumps({"error": "disk full"}).encode()
                    existed = key in self.ws_files
                    if existed and not overwrite:
                        return 400, json.dumps(
                            {"error": f"File already exists: {rel}"}
                        ).encode("utf-8")
                    self.ws_files[key] = data
                    return 200, json.dumps(
                        {"path": rel, "size": len(data),
                         "modifiedAt": "2026-12-29T00:00:00.000Z",
                         "created": not existed}).encode("utf-8")
                if method == "DELETE":
                    self.ws_deletes.append({"pid": pid, "wid": wid,
                                            "path": rel})
                    existed = key in self.ws_files
                    self.ws_files.pop(key, None)
                    return 200, json.dumps(
                        {"path": rel, "existed": existed}).encode("utf-8")
        raise AssertionError(f"unexpected raw call: {method} {path}")

    def __call__(self, method, path, body=None):
        if path.endswith("/api/pi-web/status"):
            return {"components": {"web": {
                "runtimeVersion": getattr(self, "pi_web_version", "2.202611.10"),
                "installedVersion": getattr(self, "pi_web_version", "2.202611.10")}}}
        if path.endswith("/sessions/statuses"):
            return {"statuses": list(self.statuses.values())}
        if method == "POST" and path.endswith("/sessions"):
            self.created += 1
            sid = f"sess-new-{self.created}"
            self.add_session(sid, body["cwd"])
            return {"id": sid}
        if "/messages" in path:
            sid = path.split("/sessions/")[1].split("/")[0]
            if sid not in self.messages:
                raise RuntimeError("no such session")
            msgs = self.messages[sid]
            total = len(msgs)
            query = urllib.parse.parse_qs(
                urllib.parse.urlsplit(path).query)
            if "limit" in query or "before" in query:
                before = int(query.get("before", [total])[0])
                limit = int(query.get("limit", ["100"])[0])
                before = max(0, min(before, total))
                start = max(0, before - limit)
                return {"messages": msgs[start:before], "start": start,
                        "total": total}
            return {"messages": msgs, "start": 0, "total": total}
        if path.endswith("/operations/apply"):
            sid = path.split("/sessions/")[1].split("/")[0]
            if sid not in self.messages:
                raise RuntimeError("no such session")
            self.apply_count += 1
            if sid in self.refused_sessions:
                return {
                    "results": [{"status": "refused", "httpStatus": 400,
                                 "error": "archived session is read-only"}],
                    "standing": {"appliedThrough": body["ackedThrough"]}}
            op = body["operations"][0]
            self.messages[sid].append(
                {"role": "user", "content": [{"type": "text", "text": op["text"]}]})
            return {"results": [{"status": "applied"}],
                    "standing": {"appliedThrough": op["seq"]}}
        raise AssertionError(f"unexpected call: {method} {path}")


@pytest.fixture
def env(tmp_path, monkeypatch):
    """Point DATA_DIR at tmp and set up a registry and fake transport."""
    monkeypatch.setattr(pd, "DATA_DIR", tmp_path)
    fake = FakeTransport()
    fake.add_session("sess-1")
    monkeypatch.setattr(pd, "call", fake)
    monkeypatch.setattr(pd, "raw_call", fake.raw_call)
    registry = {"projects": {"demo-app": {
        "repo": "example/demo-app",
        "cwd": "/home/user/projects/demo-app",
        "session": "sess-1",
        "session_policy": "fixed",
        "allowed_types": ["review-fix", "spec-impl", "research", "question"],
        "max_active": 1,
    }}}
    (tmp_path / "registry.json").write_text(json.dumps(registry), encoding="utf-8")
    body = tmp_path / "body.md"
    body.write_text("Fix finding F-1. Rationale and acceptance criteria are in the body.", encoding="utf-8")
    return {"tmp": tmp_path, "fake": fake, "body": body}


def send_args(body, **kw):
    args = ["send", "--project", "demo-app", "--type", "review-fix",
            "--base", "abc1234", "--body-file", str(body)]
    for k, v in kw.items():
        args += [f"--{k.replace('_', '-')}", str(v)]
    return args


# ---------------------------------------------------------------- package building
def test_build_package_body_first_and_footer():
    ch = pd.compute_content_hash("demo-app", "abc1234", "body text")
    pkg = pd.build_package("deadbeefcafe1234", "review-fix", "demo-app",
                           "abc1234", ch, "body text")
    lines = pkg.splitlines()
    assert lines[0] == "body text"
    assert "[pi-dispatch] id:" not in pkg
    assert "type:review-fix" not in pkg
    assert "---" not in lines
    # The report template at the end carries the id and decisions field;
    # the hash marker is the last line (idempotency check reads it).
    assert "[pi-dispatch-report] id:deadbeefcafe1234" in pkg
    assert "decisions:" in pkg
    assert "status: <exactly one of done|partial|blocked>" in pkg
    assert lines[-1] == f"(hash:{ch[:12]})"


def test_report_template_is_slim_and_keeps_single_choice_wording():
    template = pd.REPORT_BLOCK_SPEC
    assert "status: <exactly one of done|partial|blocked>" in template
    assert "commits:<sha,...|none>" in template
    assert "tests:<summary|not-run>" in template
    assert "decisions:<ID=adopted|ID=rejected:reason;...|none>" in template
    assert "unresolved:<items;...|none>" in template
    ch = pd.compute_content_hash("demo-app", "abc1234", "body text")
    pkg = pd.build_package("deadbeefcafe1234", "review-fix", "demo-app",
                           "abc1234", ch, "body text")
    assert "End the report with:\n" in pkg
    assert "End the final report with the following block:" not in pkg
    goal = pd.build_goal_message("deadbeefcafe1234", "/tmp/goal.md", ch,
                                 "body text")
    assert "goal_complete summary" in goal
    assert "not in final text" in goal
    assert "status: blocked with the reason in the summary" in goal
    assert "keeping the exact line format" not in goal
    put_goal = pd.build_goal_put_first_message(
        "deadbeefcafe1234", "/tmp/goal.md", "/tmp/goal.md.manifest.json", ch)
    assert "goal_complete summary" in put_goal
    assert "not in final text" in put_goal
    assert "keeping the exact line format" not in put_goal


def test_steer_message_asks_original_id_in_report():
    msg = pd.build_steer_message("a" * 16, "demo-app", "h" * 64, "fix it")
    assert msg.splitlines()[0].startswith("[steer correction]")
    assert "original dispatch" in msg
    assert msg.splitlines()[-1].startswith("[pi-dispatch-steer] id:" + "a" * 16)


def test_collect_closes_original_via_steer_report(env):
    did, steer_id = "1" * 16, "2" * 16
    pd.append_ledger(did, "demo-app", "sess-1", "sent",
                     {"content_hash": "h" * 64, "base": "b",
                      "type": "review-fix"})
    env["fake"].messages["sess-1"] = [
        _msg("user", pd.build_package(did, "review-fix", "demo-app", "b",
                                      "h" * 64, "body")),
        _msg("user", pd.build_steer_message(steer_id, "demo-app",
                                            "h" * 64, "correction")),
        _msg("assistant", _report_text_for(steer_id)),
    ]
    assert pd.main(["collect"]) == 0
    st = pd.derive_states(pd.read_ledger())[did]
    assert st["state"] == "replied"
    assert pd.read_ledger()[-1]["detail"]["via_steer_id"] == steer_id


def test_collect_ignores_steer_report_before_original(env):
    did, steer_id = "3" * 16, "4" * 16
    pd.append_ledger(did, "demo-app", "sess-1", "sent",
                     {"content_hash": "h" * 64, "base": "b",
                      "type": "review-fix"})
    env["fake"].messages["sess-1"] = [
        _msg("user", pd.build_steer_message(steer_id, "demo-app",
                                            "h" * 64, "earlier correction")),
        _msg("assistant", _report_text_for(steer_id)),
        _msg("user", pd.build_package(did, "review-fix", "demo-app", "b",
                                      "h" * 64, "body")),
    ]
    env["fake"].statuses["sess-1"] = _idle_status(time.time())
    assert pd.main(["collect"]) == 0
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "sent"


def test_content_hash_stable_and_base_sensitive():
    a = pd.compute_content_hash("p", "base1", "body")
    b = pd.compute_content_hash("p", "base1", "body")
    c = pd.compute_content_hash("p", "base2", "body")
    assert a == b and a != c


# ---------------------------------------------------------------- validation
@pytest.mark.parametrize("secret", [
    "token is ghp_1234567890abcdefghijklmnopqrst",
    "github_pat_11ABCDEFG0abcdefghijklmnopqrstuvwxyz",
    "sk-1234567890abcdefghijklmnopqrstuv",
    "-----BEGIN RSA PRIVATE KEY-----",
    "aws AKIAIOSFODNN7EXAMPLE",
])
def test_secret_rejection(secret):
    with pytest.raises(pd.ValidationError):
        pd.validate_body(f"body {secret}", "review-fix", ["review-fix"])


def test_empty_body_rejection():
    with pytest.raises(pd.ValidationError):
        pd.validate_body("   \n", "review-fix", ["review-fix"])


def test_unallowed_type_rejection():
    with pytest.raises(pd.ValidationError):
        pd.validate_body("ordinary body", "unknown-type", ["review-fix"])


def test_send_rejects_secret_body(env, tmp_path):
    bad = tmp_path / "bad.md"
    bad.write_text("key: ghp_1234567890abcdefghijklmnopqrst", encoding="utf-8")
    rc = pd.main(["send", "--project", "demo-app", "--type", "review-fix",
                  "--base", "abc1234", "--body-file", str(bad)])
    assert rc == 6
    assert env["fake"].apply_count == 0


# ---------------------------------------------------------------- send and idempotency
def test_send_applies_once_and_records_sent(env):
    rc = pd.main(send_args(env["body"]))
    assert rc == 0
    assert env["fake"].apply_count == 1
    states = pd.derive_states(pd.read_ledger())
    assert len(states) == 1
    st = next(iter(states.values()))
    assert st["state"] == "sent"
    assert st["content_hash"] == pd.compute_content_hash(
        "demo-app", "abc1234", env["body"].read_text(encoding="utf-8"))
    # seq state is written atomically
    seq = json.loads((env["tmp"] / "state" / "seq.json").read_text())
    assert seq["sess-1"] == 1


def test_idempotency_second_send_same_content(env):
    assert pd.main(send_args(env["body"])) == 0
    assert pd.main(send_args(env["body"])) == 0  # accepted as duplicate
    assert env["fake"].apply_count == 1         # no second apply


def test_max_active_blocks_second_distinct_send(env):
    assert pd.main(send_args(env["body"])) == 0
    other = env["tmp"] / "body2.md"
    other.write_text("Body of a different finding F-2.", encoding="utf-8")
    rc = pd.main(send_args(other))
    assert rc == 4  # queued because max_active=1
    states = pd.derive_states(pd.read_ledger())
    assert sorted(s["state"] for s in states.values()) == ["queued", "sent"]


# ---------------------------------------------------------------- busy → queue → flush
def test_busy_session_queues_then_flush_sends(env):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")  # re-register in streaming state
    rc = pd.main(send_args(env["body"]))
    assert rc == 4
    assert env["fake"].apply_count == 0
    assert list((env["tmp"] / "queue").glob("*.json"))
    states = pd.derive_states(pd.read_ledger())
    assert next(iter(states.values()))["state"] == "queued"
    # back to idle, then flush
    env["fake"].set_idle("sess-1")
    assert pd.main(["flush"]) == 0
    assert env["fake"].apply_count == 1
    assert not list((env["tmp"] / "queue").glob("*.json"))
    states = pd.derive_states(pd.read_ledger())
    assert next(iter(states.values()))["state"] == "sent"


# ---------------------------------------------------------------- dry-run
def test_dry_run_writes_nothing(env, capsys):
    rc = pd.main(["send", "--project", "demo-app",
                  "--type", "review-fix", "--base", "abc1234",
                  "--body-file", str(env["body"]), "--dry-run"])
    assert rc == 0
    out = capsys.readouterr().out
    assert "DRY-RUN" in out
    assert env["fake"].apply_count == 0
    assert not (env["tmp"] / "ledger.jsonl").exists()
    assert not list((env["tmp"] / "queue").glob("*.json")) if (env["tmp"] / "queue").exists() else True


# ---------------------------------------------------------------- collect
REPORT = """Work is done.
[pi-dispatch-report] id:{did}
status: done
commits: abc1234, def5678
tests: pytest 120 passed
decisions: F-1=adopted ; F-2=rejected:weak rationale
unresolved: none
"""


def _sent_dispatch_id(env):
    states = pd.derive_states(pd.read_ledger())
    return next(iter(states.keys()))


def test_collect_parses_report_incl_decisions(env):
    assert pd.main(send_args(env["body"])) == 0
    did = _sent_dispatch_id(env)
    env["fake"].inject_assistant("sess-1", REPORT.format(did=did))
    assert pd.main(["collect"]) == 0
    states = pd.derive_states(pd.read_ledger())
    st = states[did]
    assert st["state"] == "replied"
    assert st["report"]["status"] == "done"
    assert st["report"]["commits"] == "abc1234, def5678"
    assert st["report"]["tests"] == "pytest 120 passed"
    assert st["report"]["decisions"] == "F-1=adopted ; F-2=rejected:weak rationale"
    assert st["report"]["unresolved"] == "none"


def test_collect_blocked(env):
    assert pd.main(send_args(env["body"])) == 0
    did = _sent_dispatch_id(env)
    blocked = REPORT.format(did=did).replace("status: done", "status: blocked")
    env["fake"].inject_assistant("sess-1", blocked)
    assert pd.main(["collect"]) == 0
    states = pd.derive_states(pd.read_ledger())
    assert states[did]["state"] == "blocked"


def test_collect_without_report_keeps_sent(env, capsys):
    assert pd.main(send_args(env["body"])) == 0
    env["fake"].inject_assistant("sess-1", "still working")
    assert pd.main(["collect"]) == 0
    states = pd.derive_states(pd.read_ledger())
    assert next(iter(states.values()))["state"] == "sent"


def test_collect_unknown_confirmed_by_message_presence(env):
    # Create an unknown state directly; presence of the id settles it to sent
    pd.append_ledger("unknownid0000001", "demo-app", "sess-1", "unknown",
                     {"content_hash": "x" * 64, "base": "abc1234", "type": "review-fix"})
    env["fake"].messages["sess-1"].append(
        {"role": "user", "content": [{"type": "text",
                                      "text": "[pi-dispatch] id:unknownid0000001 ..."}]})
    assert pd.main(["collect"]) == 0
    states = pd.derive_states(pd.read_ledger())
    assert states["unknownid0000001"]["state"] == "sent"


# ---------------------------------------------------------------- ledger state derivation
def test_derive_states_transitions():
    events = []
    for ev, det in [("drafted", {"content_hash": "h1", "base": "b", "type": "review-fix"}),
                    ("queued", {}), ("sent", {}), ("replied", {"report": {"status": "done"}})]:
        events.append({"ts": "t", "dispatch_id": "d1", "project": "p",
                       "session": "s", "event": ev, "detail": det})
    events.append({"ts": "t", "dispatch_id": "d2", "project": "p", "session": "s",
                   "event": "cancelled", "detail": {}})
    states = pd.derive_states(events)
    assert states["d1"]["state"] == "replied"
    assert states["d1"]["content_hash"] == "h1"
    assert states["d1"]["report"]["status"] == "done"
    assert states["d2"]["state"] == "cancelled"
    # Terminal states are excluded from duplicate detection
    assert pd.find_duplicate(states, "h1") is not None       # replied counts as duplicate
    states["d1"]["state"] = "closed"
    assert pd.find_duplicate(states, "h1") is None           # closed does not


# ---------------------------------------------------------------- status / register-session
def test_status_lists_open_dispatch(env, capsys):
    assert pd.main(send_args(env["body"])) == 0
    assert pd.main(["status"]) == 0
    out = capsys.readouterr().out
    assert "sent" in out and "demo-app" in out


def test_register_session(env):
    reg = json.loads((env["tmp"] / "registry.json").read_text())
    reg["projects"]["demo-app"]["session"] = None
    (env["tmp"] / "registry.json").write_text(json.dumps(reg), encoding="utf-8")
    assert pd.main(["register-session", "--project", "demo-app"]) == 0
    reg2 = json.loads((env["tmp"] / "registry.json").read_text())
    assert reg2["projects"]["demo-app"]["session"] == "sess-new-1"


# ---------------------------------------------------------------- refused applies
def test_send_refused_terminalizes_and_allows_resend(env, capsys):
    env["fake"].refused_sessions.add("sess-1")
    rc = pd.main(send_args(env["body"]))
    assert rc == 3
    err = capsys.readouterr().err
    assert "REFUSED" in err
    assert "non-delivery" in err
    events = pd.read_ledger()
    last = events[-1]
    did = last["dispatch_id"]
    assert last["event"] == "abandoned"
    assert last["detail"]["reason_code"] == "refused"
    assert last["detail"]["detected_by"] == "send"
    resp = last["detail"]["evidence"]["apply_response"]
    assert resp["results"][0]["status"] == "refused"
    st = pd.derive_states(events)[did]
    assert st["state"] == "abandoned"
    assert (env["tmp"] / "packages" / f"{did}.txt").exists()
    # refused does not advance the saved seq
    seq_file = env["tmp"] / "state" / "seq.json"
    assert not seq_file.exists() or json.loads(seq_file.read_text()).get("sess-1", 0) == 0
    # same content can be resent after the refused attempt
    env["fake"].refused_sessions.clear()
    assert pd.main(send_args(env["body"])) == 0
    assert env["fake"].apply_count == 2
    states = pd.derive_states(pd.read_ledger())
    assert states[did]["state"] == "abandoned"
    assert any(s["state"] == "sent" for s in states.values())


def test_flush_refused_terminalizes_not_unknown(env, capsys):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(send_args(env["body"])) == 4
    env["fake"].set_idle("sess-1")
    env["fake"].refused_sessions.add("sess-1")
    assert pd.main(["flush"]) == 0
    out = capsys.readouterr().out
    assert "refused" in out
    assert "unknown" not in out
    assert not list((env["tmp"] / "queue").glob("*.json"))
    last = pd.read_ledger()[-1]
    assert last["event"] == "abandoned"
    assert last["detail"]["reason_code"] == "refused"
    assert last["detail"]["detected_by"] == "flush"
    assert pd.derive_states(pd.read_ledger())[last["dispatch_id"]]["state"] == "abandoned"


def test_steer_refused_not_reported_as_steered(env, capsys):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    env["fake"].refused_sessions.add("sess-1")
    rc = pd.main(send_args(env["body"]) + ["--steer"])
    assert rc == 3
    captured = capsys.readouterr()
    assert "REFUSED" in captured.err
    assert "STEERED" not in captured.out
    last = pd.read_ledger()[-1]
    assert last["event"] == "abandoned"
    assert last["detail"]["reason_code"] == "refused"
    assert last["detail"]["detected_by"] == "send"


def test_collect_legacy_unknown_refused_without_grace(env):
    did = "7" * 16
    refused = {"results": [{"status": "refused", "httpStatus": 400,
                            "error": "archived session is read-only"}],
               "standing": {"appliedThrough": 0}}
    pd.append_ledger(did, "demo-app", "sess-1", "unknown",
                     {"content_hash": "h" * 64, "base": "b",
                      "type": "review-fix",
                      "evidence": {"apply_response": refused}})
    # busy session and no grace elapse: refused still settles immediately
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(["collect"]) == 0
    last = [e for e in pd.read_ledger() if e["dispatch_id"] == did][-1]
    assert last["event"] == "abandoned"
    assert last["detail"]["reason_code"] == "refused"
    assert last["detail"]["evidence"]["apply_response"] == refused


# ---------------------------------------------------------------- put-first goal
PUT_GOAL = "/home/user/projects/demo-app/goal-package.md"
PUT_MANIFEST = PUT_GOAL + ".manifest.json"


def put_first_args(env, put_files=(), overwrite=False,
                   goal_path=PUT_GOAL):
    args = ["send", "--project", "demo-app", "--type", "spec-impl",
            "--base", "abc1234", "--body-file", str(env["body"]),
            "--goal", "--goal-path", goal_path, "--put-first"]
    for local, target in put_files:
        args += ["--put-file", f"{local}={target}"]
    if overwrite:
        args += ["--put-overwrite"]
    return args


def test_put_first_places_files_then_sends_short_goal(env):
    spec = env["tmp"] / "spec.md"
    spec_text = "Specification body that must not be embedded in the /goal message."
    spec.write_text(spec_text, encoding="utf-8")
    spec_target = "/home/user/projects/demo-app/spec.md"
    rc = pd.main(put_first_args(env, [(spec, spec_target)]))
    assert rc == 0
    assert env["fake"].apply_count == 1
    # placement order: entry, referenced spec, manifest last
    put_paths = [p["path"] for p in env["fake"].ws_puts]
    assert put_paths == ["goal-package.md", "spec.md",
                         "goal-package.md.manifest.json"]
    assert all(p["overwrite"] is False for p in env["fake"].ws_puts)
    entry_bytes = env["body"].read_bytes()
    assert env["fake"].ws_puts[0]["bytes"] == entry_bytes
    assert env["fake"].ws_puts[1]["bytes"] == spec.read_bytes()
    manifest = json.loads(
        env["fake"].ws_files[("proj-1", "ws-1", "goal-package.md.manifest.json")]
        .decode("utf-8"))
    assert manifest["files"] == [
        {"path": PUT_GOAL, "sha256": hashlib.sha256(entry_bytes).hexdigest(),
         "bytes": len(entry_bytes)},
        {"path": spec_target, "sha256": hashlib.sha256(spec.read_bytes()).hexdigest(),
         "bytes": len(spec.read_bytes())},
    ]
    sent = pd.message_text(env["fake"].messages["sess-1"][-1])
    assert sent.startswith(f"/goal Read {PUT_GOAL}")
    assert PUT_MANIFEST in sent
    assert "sha256" in sent and "byte count" in sent
    assert "blocked" in sent and "do no work" in sent
    assert "[pi-dispatch-report] id:" in sent
    assert spec_text not in sent
    assert env["body"].read_text(encoding="utf-8") not in sent
    states = pd.derive_states(pd.read_ledger())
    did = next(iter(states.keys()))
    detail = [e for e in pd.read_ledger() if e["dispatch_id"] == did][-1]["detail"]
    assert detail["manifest_path"] == PUT_MANIFEST
    assert detail["placed_targets"] == [PUT_GOAL, spec_target, PUT_MANIFEST]


@pytest.mark.parametrize("target", [
    "/home/user/projects/demo-app/.env",
    "/home/user/projects/demo-app/.git/config",
    "/home/user/projects/demo-app/notes.exe",
    "/home/user/projects/other/spec.md",
])
def test_put_first_rejects_bad_or_outside_targets(env, target):
    spec = env["tmp"] / "spec.md"
    spec.write_text("spec", encoding="utf-8")
    rc = pd.main(put_first_args(env, [(spec, target)]))
    assert rc == 6
    assert env["fake"].ws_puts == []
    assert env["fake"].apply_count == 0
    assert env["fake"].messages["sess-1"] == []


def test_put_first_put_failure_aborts_without_goal(env, capsys):
    spec = env["tmp"] / "spec.md"
    spec.write_text("spec", encoding="utf-8")
    env["fake"].ws_fail_put = True
    rc = pd.main(put_first_args(
        env, [(spec, "/home/user/projects/demo-app/spec.md")]))
    assert rc == 3
    assert "placement failed" in capsys.readouterr().err
    assert env["fake"].apply_count == 0
    assert env["fake"].messages["sess-1"] == []


def test_put_first_differing_existing_requires_overwrite(env):
    spec = env["tmp"] / "spec.md"
    spec.write_text("new specification", encoding="utf-8")
    target = "/home/user/projects/demo-app/spec.md"
    env["fake"].ws_files[("proj-1", "ws-1", "spec.md")] = b"old specification"
    args = put_first_args(env, [(spec, target)])
    assert pd.main(args) == 3
    assert env["fake"].apply_count == 0
    assert env["fake"].ws_files[("proj-1", "ws-1", "spec.md")] == b"old specification"
    env["fake"].ws_puts.clear()
    assert pd.main(put_first_args(env, [(spec, target)], overwrite=True)) == 0
    assert env["fake"].apply_count == 1
    assert env["fake"].ws_files[("proj-1", "ws-1", "spec.md")] == spec.read_bytes()
    spec_puts = [p for p in env["fake"].ws_puts if p["path"] == "spec.md"]
    assert [p["overwrite"] for p in spec_puts] == [False, True]


def test_put_first_identical_existing_counts_as_placed(env):
    spec = env["tmp"] / "spec.md"
    spec.write_text("same specification", encoding="utf-8")
    env["fake"].ws_files[("proj-1", "ws-1", "spec.md")] = spec.read_bytes()
    rc = pd.main(put_first_args(
        env, [(spec, "/home/user/projects/demo-app/spec.md")]))
    assert rc == 0
    assert env["fake"].apply_count == 1
    spec_puts = [p for p in env["fake"].ws_puts if p["path"] == "spec.md"]
    assert [p["overwrite"] for p in spec_puts] == [False]


def test_put_first_changing_referenced_file_changes_content_hash(env):
    spec = env["tmp"] / "spec.md"
    spec.write_text("spec version one", encoding="utf-8")
    target = "/home/user/projects/demo-app/spec.md"
    assert pd.main(put_first_args(env, [(spec, target)])) == 0
    assert env["fake"].apply_count == 1
    # identical content is a duplicate (no new dispatch, no apply)
    assert pd.main(put_first_args(env, [(spec, target)])) == 0
    assert env["fake"].apply_count == 1
    states = pd.derive_states(pd.read_ledger())
    assert len(states) == 1
    # close the first dispatch so the same targets can be reused
    first_did = next(iter(states.keys()))
    pd.append_ledger(first_did, "demo-app", "sess-1", "closed", {})
    # changing the referenced file changes the hash (new dispatch applies)
    spec.write_text("spec version two", encoding="utf-8")
    assert pd.main(put_first_args(env, [(spec, target)], overwrite=True)) == 0
    assert env["fake"].apply_count == 2
    assert len(pd.derive_states(pd.read_ledger())) == 2


def test_put_first_does_not_overwrite_files_of_unfinished_dispatch(env, capsys):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    spec = env["tmp"] / "spec.md"
    spec.write_text("spec version one", encoding="utf-8")
    target = "/home/user/projects/demo-app/spec.md"
    assert pd.main(put_first_args(env, [(spec, target)])) == 4
    assert len(env["fake"].ws_puts) == 3
    manifest_key = ("proj-1", "ws-1", "goal-package.md.manifest.json")
    first_manifest = env["fake"].ws_files[manifest_key]
    first_spec = env["fake"].ws_files[("proj-1", "ws-1", "spec.md")]
    env["fake"].set_idle("sess-1")
    spec.write_text("spec version two", encoding="utf-8")
    rc = pd.main(put_first_args(env, [(spec, target)], overwrite=True))
    assert rc == 3
    assert "unfinished dispatch" in capsys.readouterr().err
    assert len(env["fake"].ws_puts) == 3
    assert env["fake"].ws_files[manifest_key] == first_manifest
    assert env["fake"].ws_files[("proj-1", "ws-1", "spec.md")] == first_spec
    assert env["fake"].apply_count == 0
    assert len(pd.derive_states(pd.read_ledger())) == 1


def test_put_first_missing_session_does_not_place_files(env):
    reg = json.loads((env["tmp"] / "registry.json").read_text())
    reg["projects"]["demo-app"]["session"] = "sess-missing"
    (env["tmp"] / "registry.json").write_text(json.dumps(reg), encoding="utf-8")
    spec = env["tmp"] / "spec.md"
    spec.write_text("spec", encoding="utf-8")
    assert pd.main(put_first_args(
        env, [(spec, "/home/user/projects/demo-app/spec.md")])) == 3
    assert env["fake"].ws_puts == []
    assert env["fake"].apply_count == 0


def test_put_first_requires_goal_and_excludes_save_first_and_steer(env):
    spec = env["tmp"] / "spec.md"
    spec.write_text("spec", encoding="utf-8")
    base = ["send", "--project", "demo-app", "--type", "spec-impl",
            "--base", "abc1234", "--body-file", str(env["body"]),
            "--put-first"]
    assert pd.main(base) == 6
    assert pd.main(base + ["--goal", "--goal-path", PUT_GOAL,
                           "--save-first"]) == 6
    assert pd.main(base + ["--goal", "--goal-path", PUT_GOAL,
                           "--steer"]) == 6
    assert env["fake"].ws_puts == []
    assert env["fake"].apply_count == 0


def test_put_first_rejects_local_non_utf8_and_secrets(env):
    binary = env["tmp"] / "bad.md"
    binary.write_bytes(b"\xff\xfe bad")
    assert pd.main(put_first_args(
        env, [(binary, "/home/user/projects/demo-app/bad.md")])) == 6
    secret = env["tmp"] / "secret.md"
    secret.write_text("token ghp_1234567890abcdefghijklmnopqrst", encoding="utf-8")
    assert pd.main(put_first_args(
        env, [(secret, "/home/user/projects/demo-app/secret.md")])) == 6
    assert env["fake"].ws_puts == []
    assert env["fake"].apply_count == 0


def test_put_first_truncated_readback_identical_size_accepted(env):
    spec = env["tmp"] / "spec.md"
    spec.write_text("a specification longer than a prefix", encoding="utf-8")
    env["fake"].ws_files[("proj-1", "ws-1", "spec.md")] = spec.read_bytes()
    env["fake"].ws_truncate = True
    rc = pd.main(put_first_args(
        env, [(spec, "/home/user/projects/demo-app/spec.md")]))
    assert rc == 0
    assert env["fake"].apply_count == 1


def test_put_first_truncated_readback_compares_prefix(env):
    spec = env["tmp"] / "spec.md"
    spec.write_text("new specification text", encoding="utf-8")
    target = "/home/user/projects/demo-app/spec.md"
    env["fake"].ws_files[("proj-1", "ws-1", "spec.md")] = b"old specification text"
    env["fake"].ws_truncate = True
    rc = pd.main(put_first_args(env, [(spec, target)]))
    assert rc == 3
    assert env["fake"].apply_count == 0
    assert env["fake"].ws_files[("proj-1", "ws-1", "spec.md")] == \
        b"old specification text"


def test_put_first_partial_placement_rolls_back_created_files(env):
    spec = env["tmp"] / "spec.md"
    spec.write_text("spec body", encoding="utf-8")
    env["fake"].ws_fail_put_paths.add("goal-package.md.manifest.json")
    rc = pd.main(put_first_args(
        env, [(spec, "/home/user/projects/demo-app/spec.md")]))
    assert rc == 3
    assert env["fake"].apply_count == 0
    assert env["fake"].ws_files == {}
    deleted = [d["path"] for d in env["fake"].ws_deletes]
    assert "spec.md" in deleted and "goal-package.md" in deleted


def test_put_first_rollback_keeps_preexisting_identical_file(env):
    spec = env["tmp"] / "spec.md"
    spec.write_text("spec body", encoding="utf-8")
    spec_key = ("proj-1", "ws-1", "spec.md")
    env["fake"].ws_files[spec_key] = spec.read_bytes()
    env["fake"].ws_fail_put_paths.add("goal-package.md.manifest.json")
    assert pd.main(put_first_args(
        env, [(spec, "/home/user/projects/demo-app/spec.md")])) == 3
    assert env["fake"].ws_files[spec_key] == spec.read_bytes()
    deleted = [d["path"] for d in env["fake"].ws_deletes]
    assert "goal-package.md" in deleted
    assert "spec.md" not in deleted


@pytest.mark.parametrize("targets", [
    ("/home/user/projects/demo-app/sub//spec.md",
     "/home/user/projects/demo-app/sub/spec.md"),
    ("/home/user/projects/demo-app/sub/./spec.md",
     "/home/user/projects/demo-app/sub/spec.md"),
    ("C:/Repo/Spec.md", "c:\\repo\\spec.md"),
])
def test_put_first_duplicate_targets_normalized(env, targets):
    spec = env["tmp"] / "spec.md"
    spec.write_text("spec", encoding="utf-8")
    rc = pd.main(put_first_args(env, [(spec, targets[0]), (spec, targets[1])]))
    assert rc == 6
    assert env["fake"].ws_puts == []
    assert env["fake"].apply_count == 0


def test_put_first_put_file_local_path_with_equals(env):
    local = env["tmp"] / "a=b.md"
    local.write_text("equals in local filename", encoding="utf-8")
    target = "/home/user/projects/demo-app/spec.md"
    assert pd.main(put_first_args(env, [(local, target)])) == 0
    assert env["fake"].ws_files[("proj-1", "ws-1", "spec.md")] == local.read_bytes()
    assert pd.main(send_args(env["body"]) + [
        "--goal", "--goal-path", PUT_GOAL, "--put-first",
        "--put-file", "local=relative.md"]) == 6
    assert env["fake"].apply_count == 1


def test_put_first_dry_run_validates_targets_without_placing(env, capsys):
    spec = env["tmp"] / "spec.md"
    spec.write_text("spec", encoding="utf-8")
    args = put_first_args(
        env, [(spec, "/home/user/projects/demo-app/spec.md")]) + ["--dry-run"]
    assert pd.main(args) == 0
    assert "targets verified" in capsys.readouterr().out
    assert env["fake"].ws_puts == []
    assert env["fake"].ws_deletes == []
    assert env["fake"].apply_count == 0
    # outside workspace -> exit 6, still nothing placed
    outside = put_first_args(
        env, [(spec, "/home/user/projects/other/spec.md")]) + ["--dry-run"]
    assert pd.main(outside) == 6
    assert env["fake"].ws_puts == []
    # differing existing without --put-overwrite -> exit 3, nothing placed
    env["fake"].ws_files[("proj-1", "ws-1", "spec.md")] = b"different"
    assert pd.main(args) == 3
    assert env["fake"].ws_puts == []
    # with --put-overwrite the dry-run validates cleanly
    overwrite_args = put_first_args(
        env, [(spec, "/home/user/projects/demo-app/spec.md")],
        overwrite=True) + ["--dry-run"]
    assert pd.main(overwrite_args) == 0
    assert env["fake"].ws_puts == []


def test_refused_record_failure_wording(env, monkeypatch, capsys):
    env["fake"].refused_sessions.add("sess-1")

    def boom(*a, **kw):
        raise RuntimeError("ledger full")

    monkeypatch.setattr(pd, "append_ledger_if_clean", boom)
    rc = pd.main(send_args(env["body"]))
    assert rc == 5
    err = capsys.readouterr().err
    assert "was refused" in err
    assert "could not be recorded" in err
    assert "was applied" not in err


def test_put_first_record_failed_warns_conflict_blind_spot(env, monkeypatch,
                                                          capsys):
    spec = env["tmp"] / "spec.md"
    spec.write_text("spec", encoding="utf-8")

    def boom(*a, **kw):
        raise RuntimeError("ledger full")

    monkeypatch.setattr(pd, "append_ledger_if_clean", boom)
    rc = pd.main(put_first_args(
        env, [(spec, "/home/user/projects/demo-app/spec.md")]))
    assert rc == 5
    err = capsys.readouterr().err
    assert "target-conflict check cannot see them" in err


def test_put_first_conflict_blocks_for_sent_and_unknown(env, capsys):
    spec = env["tmp"] / "spec.md"
    spec.write_text("spec v1", encoding="utf-8")
    target = "/home/user/projects/demo-app/spec.md"
    # sent first dispatch conflicts
    assert pd.main(put_first_args(env, [(spec, target)])) == 0
    assert len(env["fake"].ws_puts) == 3
    spec.write_text("spec v2", encoding="utf-8")
    assert pd.main(put_first_args(env, [(spec, target)], overwrite=True)) == 3
    assert len(env["fake"].ws_puts) == 3
    assert env["fake"].apply_count == 1
    # unknown first dispatch (ledger detail carries placed targets) conflicts
    did = "5" * 16
    pd.append_ledger(did, "demo-app", "sess-1", "unknown",
                     {"content_hash": "h" * 64, "base": "b",
                      "type": "spec-impl", "mode": "goal",
                      "goal_path": PUT_GOAL,
                      "manifest_path": PUT_MANIFEST,
                      "placed_targets": [PUT_GOAL, target, PUT_MANIFEST]})
    assert pd.main(put_first_args(env, [(spec, target)], overwrite=True)) == 3
    assert len(env["fake"].ws_puts) == 3
    assert "unfinished dispatch" in capsys.readouterr().err


def test_put_first_model_mismatch_places_nothing(env):
    reg = json.loads((env["tmp"] / "registry.json").read_text())
    reg["projects"]["demo-app"]["expected_model"] = "provider-a/model-x"
    (env["tmp"] / "registry.json").write_text(json.dumps(reg), encoding="utf-8")
    env["fake"].statuses["sess-1"]["model"] = {
        "provider": "provider-b", "id": "model-y"}
    spec = env["tmp"] / "spec.md"
    spec.write_text("spec", encoding="utf-8")
    assert pd.main(put_first_args(
        env, [(spec, "/home/user/projects/demo-app/spec.md")])) == 3
    assert env["fake"].ws_puts == []
    assert env["fake"].apply_count == 0


# ---------------------------------------------------------------- message tail fetch
def test_fetch_messages_passes_limit_only_when_given(env, monkeypatch):
    seen = []

    def spy(method, path, body=None):
        seen.append(path)
        assert "/messages" in path
        return {"messages": []}

    monkeypatch.setattr(pd, "call", spy)
    assert pd.fetch_messages("sess-1", "/home/user/projects/demo-app") == []
    assert "limit=" not in seen[-1]
    assert pd.fetch_messages("sess-1", "/home/user/projects/demo-app",
                             limit=400) == []
    assert "limit=400" in seen[-1]


def test_send_and_dry_run_fetch_only_message_tail(env, monkeypatch):
    paths = []
    real_call = env["fake"].__call__

    def spy(method, path, body=None):
        if "/messages" in path:
            paths.append(path)
        return real_call(method, path, body)

    monkeypatch.setattr(pd, "call", spy)
    assert pd.main(send_args(env["body"]) + ["--dry-run"]) == 0
    # idempotency check is limit=400, preflight cwd check is limit=1
    assert paths and all(("limit=400" in p or "limit=1" in p)
                         for p in paths)
    paths.clear()
    assert pd.main(send_args(env["body"])) == 0
    assert paths and all(("limit=400" in p or "limit=1" in p)
                         for p in paths)


def test_preflight_existence_check_fetches_limit_one(env, monkeypatch):
    env["fake"].statuses.clear()
    paths = []
    real_call = env["fake"].__call__

    def spy(method, path, body=None):
        if "/messages" in path:
            paths.append(path)
        return real_call(method, path, body)

    monkeypatch.setattr(pd, "call", spy)
    assert pd.main(send_args(env["body"])) == 0
    assert any("limit=1" in p for p in paths)
    assert any("limit=400" in p for p in paths)


def test_preflight_cwd_mismatch_when_messages_404(env, monkeypatch):
    monkeypatch.setattr(pd, "fetch_statuses",
                        lambda: {"sess-1": {"sessionId": "sess-1",
                                            "isStreaming": False,
                                            "activity": {"phase": "idle"}}})

    def _404(session, cwd, limit=None):
        raise urllib.error.HTTPError("url", 404, "Not Found", None, None)

    monkeypatch.setattr(pd, "fetch_messages", _404)
    proj = {"session": "sess-1", "cwd": "/home/user/projects/demo-app",
            "max_active": 1}
    outcome, reason = pd.preflight("demo-app", proj, {})
    assert outcome == "cwd-mismatch"
    assert "/home/user/projects/demo-app" in reason


def test_preflight_missing_when_no_status_and_messages_fail(monkeypatch):
    monkeypatch.setattr(pd, "fetch_statuses", lambda: {})

    def _fail(session, cwd, limit=None):
        raise RuntimeError("boom")

    monkeypatch.setattr(pd, "fetch_messages", _fail)
    proj = {"session": "sess-1", "cwd": "/home/user/projects/demo-app",
            "max_active": 1}
    outcome, _ = pd.preflight("demo-app", proj, {})
    assert outcome == "missing"


def test_preflight_ok_when_messages_fetchable(monkeypatch):
    monkeypatch.setattr(pd, "fetch_statuses",
                        lambda: {"sess-1": {"sessionId": "sess-1",
                                            "isStreaming": False,
                                            "activity": {"phase": "idle"}}})
    monkeypatch.setattr(pd, "fetch_messages",
                        lambda session, cwd, limit=None: [])
    proj = {"session": "sess-1", "cwd": "/home/user/projects/demo-app",
            "max_active": 1}
    outcome, _ = pd.preflight("demo-app", proj, {})
    assert outcome == "ok"


def test_send_cwd_mismatch_stops_before_put_first_placement(env, monkeypatch):
    spec = env["tmp"] / "spec.md"
    spec.write_text("spec", encoding="utf-8")
    monkeypatch.setattr(pd, "fetch_messages",
                        lambda session, cwd, **kw: (_ for _ in ()).throw(
                            urllib.error.HTTPError("url", 404, "Not Found",
                                                    None, None)))
    rc = pd.main(put_first_args(
        env, [(spec, "/home/user/projects/demo-app/spec.md")]))
    assert rc == 3
    assert env["fake"].ws_puts == []
    assert env["fake"].apply_count == 0


def test_flush_holds_cwd_mismatch_queue(env, monkeypatch):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(send_args(env["body"])) == 4
    env["fake"].set_idle("sess-1")

    def _404_on_preflight(session, cwd, limit=None):
        if limit == 1:
            raise urllib.error.HTTPError("url", 404, "Not Found", None, None)
        return []

    monkeypatch.setattr(pd, "fetch_messages", _404_on_preflight)
    assert pd.main(["flush"]) == 0
    assert env["fake"].apply_count == 0
    assert list((env["tmp"] / "queue").glob("*.json"))


def test_wait_polling_fetches_only_message_tail(env, monkeypatch):
    did = "a" * 16
    env["fake"].messages["sess-1"].append(
        _msg("assistant", REPORT.format(did=did)))
    env["fake"].set_idle("sess-1")
    monkeypatch.setattr(pd.time, "sleep", lambda _: None)
    paths = []
    real_call = env["fake"].__call__

    def spy(method, path, body=None):
        if "/messages" in path:
            paths.append(path)
        return real_call(method, path, body)

    monkeypatch.setattr(pd, "call", spy)
    reply = pd.wait_for_reply("sess-1", "/home/user/projects/demo-app", did, 10)
    assert reply is not None
    assert paths and all("limit=400" in p for p in paths)


# ---------------------------------------------------------------- single-line reports
def test_parse_report_single_line_all_fields():
    did = "0123456789abcdef"
    text = (f"[pi-dispatch-report] id:{did} status: done "
            "commits: abc1234, def5678 tests: 446 passed "
            "decisions: F-1=adopted ; F-2=rejected:weak "
            "unresolved: none")
    rep = pd.parse_report(text, did)
    assert rep == {
        "status": "done",
        "commits": "abc1234, def5678",
        "tests": "446 passed",
        "decisions": "F-1=adopted ; F-2=rejected:weak",
        "unresolved": "none",
    }


def test_parse_report_single_line_status_synonym_and_partial():
    did = "0123456789abcdef"
    rep = pd.parse_report(
        f"[pi-dispatch-report] id:{did} status: completed commits: abc "
        "tests: ok decisions: none unresolved: none", did)
    assert rep["status"] == "done" and rep["unresolved"] == "none"
    partial = pd.parse_report(
        f"[pi-dispatch-report] id:{did} status: in-review commits: abc "
        "tests: ok decisions: none unresolved: none", did)
    assert partial["status"] == "partial"
    assert partial["status_raw"] == "in-review"
    assert partial["tests"] == "ok" and partial["unresolved"] == "none"


def test_parse_report_single_line_template_echo_rejected():
    did = "0123456789abcdef"
    text = (f"[pi-dispatch-report] id:{did} status: done|partial "
            "commits: abc tests: ok decisions: none unresolved: none")
    assert pd.parse_report(text, did) is None


def test_parse_report_single_line_stops_at_next_marker():
    did = "0123456789abcdef"
    text = (f"[pi-dispatch-report] id:{did} status: done commits: abc "
            "tests: ok decisions: none unresolved: none "
            "[pi-dispatch-report]")
    rep = pd.parse_report(text, did)
    assert rep["status"] == "done" and rep["tests"] == "ok"
    assert rep["unresolved"] == "none"
    other = "fedcba9876543210"
    bad = (f"[pi-dispatch-report] id:{did} status: done commits: abc "
           f"[pi-dispatch-report] id:{other} status: blocked")
    assert pd.parse_report(bad, did) is None


def test_parse_report_single_line_canonical_field_order():
    did = "0123456789abcdef"
    # unresolved is the last field: an earlier field name in its value stays
    rep = pd.parse_report(
        f"[pi-dispatch-report] id:{did} status: done "
        "unresolved: status: unknown", did)
    assert rep["status"] == "done"
    assert rep["unresolved"] == "status: unknown"
    # repeated / earlier field names inside a value are not split off
    rep2 = pd.parse_report(
        f"[pi-dispatch-report] id:{did} status: done "
        "commits: see status: unknown tests: ok decisions: none "
        "unresolved: none", did)
    assert rep2["status"] == "done"
    assert rep2["commits"] == "see status: unknown"
    assert rep2["tests"] == "ok"
    rep3 = pd.parse_report(
        f"[pi-dispatch-report] id:{did} status: done "
        "commits: fixes commits: more tests: ok decisions: none "
        "unresolved: none", did)
    assert rep3["commits"] == "fixes commits: more"
    assert rep3["tests"] == "ok"
    # later fields still split in canonical order
    rep4 = pd.parse_report(
        f"[pi-dispatch-report] id:{did} status: done commits: abc "
        "tests: ok decisions: none unresolved: status: unknown", did)
    assert rep4["status"] == "done" and rep4["tests"] == "ok"
    assert rep4["decisions"] == "none"
    assert rep4["unresolved"] == "status: unknown"
    # out-of-order fields are not promoted into new fields
    rep5 = pd.parse_report(
        f"[pi-dispatch-report] id:{did} status: done tests: ok "
        "commits: later", did)
    assert rep5["status"] == "done"
    assert rep5["tests"] == "ok commits: later"
    assert "commits" not in rep5


def test_collect_single_line_report_replied(env):
    assert pd.main(send_args(env["body"])) == 0
    did = _sent_dispatch_id(env)
    env["fake"].inject_assistant(
        "sess-1",
        f"[pi-dispatch-report] id:{did} status: done commits: abc1234 "
        "tests: 446 passed decisions: none unresolved: none")
    assert pd.main(["collect"]) == 0
    st = pd.derive_states(pd.read_ledger())[did]
    assert st["state"] == "replied"
    assert st["report"]["commits"] == "abc1234"
    assert st["report"]["unresolved"] == "none"


def test_parse_report_thin_fields_carry_body_excerpt():
    text = ("Checked the live state. Usage is 39/10,000 and the original "
            "is available.\n\n"
            "[pi-dispatch-report] id:0123456789abcdef status: done "
            "commits: none tests: not-run decisions: none unresolved: none")
    rep = pd.parse_report(text, "0123456789abcdef")
    assert rep["status"] == "done"
    assert "Checked the live state" in rep["body_excerpt"]
    assert "Usage is 39/10,000" in rep["body_excerpt"]


def test_parse_report_rich_fields_no_body_excerpt():
    text = ("Implemented the change.\n\n"
            "[pi-dispatch-report] id:0123456789abcdef status: done "
            "commits: abc1234 tests: pytest 10 passed decisions: none "
            "unresolved: none")
    rep = pd.parse_report(text, "0123456789abcdef")
    assert "body_excerpt" not in rep


def test_parse_report_thin_excerpt_is_capped_with_ellipsis():
    body = "x" * 750
    text = (f"{body}\n\n"
            "[pi-dispatch-report] id:0123456789abcdef\nstatus: done\n"
            "commits: none\ntests: not-run\ndecisions: none\n"
            "unresolved: none")
    rep = pd.parse_report(text, "0123456789abcdef")
    assert rep["body_excerpt"] == "x" * 600 + "…"


def test_parse_report_thin_with_hash_line_in_unresolved():
    text = ("Summary result: 437,187 items total.\n\n"
            "[pi-dispatch-report] id:0123456789abcdef\nstatus: done\n"
            "commits:none\ntests:not-run\ndecisions:none\n"
            "unresolved:none\n(hash:e3e4bb897c54)")
    rep = pd.parse_report(text, "0123456789abcdef")
    assert "437,187 items" in rep["body_excerpt"]


def test_parse_report_rich_fields_with_hash_does_not_get_excerpt():
    text = ("Body prose.\n\n"
            "[pi-dispatch-report] id:0123456789abcdef\nstatus: done\n"
            "commits: abc1234 tests: ok decisions: none\n"
            "unresolved: none (hash:e3e4bb897c54)")
    rep = pd.parse_report(text, "0123456789abcdef")
    assert "body_excerpt" not in rep


def test_collect_thin_report_keeps_body_excerpt_in_ledger(env):
    assert pd.main(send_args(env["body"])) == 0
    did = _sent_dispatch_id(env)
    env["fake"].inject_assistant(
        "sess-1",
        "Investigation result: all checks passed.\n\n"
        f"[pi-dispatch-report] id:{did} status: done "
        "commits: none tests: not-run decisions: none unresolved: none")
    assert pd.main(["collect"]) == 0
    st = pd.derive_states(pd.read_ledger())[did]
    assert st["state"] == "replied"
    assert "Investigation result" in st["report"]["body_excerpt"]


# ---------------------------------------------------------------- collect paging
def test_fetch_messages_page_defaults_when_api_omits_start_total(env, monkeypatch):
    monkeypatch.setattr(pd, "call",
                        lambda method, path, body=None: {
                            "messages": [{"role": "user"},
                                         {"role": "assistant"}]})
    msgs, start, total = pd.fetch_messages_page(
        "sess-1", "/home/user/projects/demo-app")
    assert len(msgs) == 2
    assert start == 0 and total == 2


def test_fetch_messages_for_dispatch_tail_found_stops_after_one_fetch(env, monkeypatch):
    did = "d" * 16
    messages = [{"role": "assistant",
                 "content": [{"type": "text", "text": f"note {did}"}]}]
    messages += [{"role": "assistant",
                  "content": [{"type": "text", "text": f"row {i}"}]}
                 for i in range(9)]
    env["fake"].messages["sess-1"] = messages
    paths = []
    real_call = env["fake"].__call__

    def spy(method, path, body=None):
        if "/messages" in path:
            paths.append(path)
        return real_call(method, path, body)

    monkeypatch.setattr(pd, "call", spy)
    got = pd.fetch_messages_for_dispatch(
        "sess-1", "/home/user/projects/demo-app", did)
    assert got == messages
    assert len(paths) == 1
    assert "limit=400" in paths[0] and "before=" not in paths[0]


def test_fetch_messages_for_dispatch_pages_back_in_order(env, monkeypatch):
    did = "e" * 16
    messages = []
    for i in range(900):
        text = f"row {i}"
        if i == 100:
            text = f"dispatch message id:{did}"
        messages.append({"role": "assistant",
                         "content": [{"type": "text", "text": text}]})
    env["fake"].messages["sess-1"] = messages
    paths = []
    real_call = env["fake"].__call__

    def spy(method, path, body=None):
        if "/messages" in path:
            paths.append(path)
        return real_call(method, path, body)

    monkeypatch.setattr(pd, "call", spy)
    got = pd.fetch_messages_for_dispatch(
        "sess-1", "/home/user/projects/demo-app", did)
    assert got == messages[100:]
    assert len(paths) == 2
    assert "before=500" in paths[1]
    assert [m["content"][0]["text"] for m in got] == [
        m["content"][0]["text"] for m in messages[100:]]


def test_fetch_messages_for_dispatch_missing_returns_full_history(env, monkeypatch):
    messages = [{"role": "assistant",
                 "content": [{"type": "text", "text": f"row {i}"}]}
                for i in range(900)]
    env["fake"].messages["sess-1"] = messages
    got = pd.fetch_messages_for_dispatch(
        "sess-1", "/home/user/projects/demo-app", "f" * 16)
    assert got == messages


def test_collect_finds_dispatch_deep_in_history(env):
    did = "9" * 16
    pd.append_ledger(did, "demo-app", "sess-1", "sent",
                     {"content_hash": "h" * 64, "base": "b",
                      "type": "review-fix"})
    messages = [{"role": "assistant",
                 "content": [{"type": "text", "text": f"row {i}"}]}
                for i in range(900)]
    messages[50] = _msg("user", pd.build_package(
        did, "review-fix", "demo-app", "b", "h" * 64, "body"))
    messages.append(_msg("assistant", REPORT.format(did=did)))
    env["fake"].messages["sess-1"] = messages
    assert pd.main(["collect"]) == 0
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "replied"


def test_fetch_messages_paging_non_progress_raises(env, monkeypatch):
    def stuck_call(method, path, body=None):
        return {"messages": [
            {"role": "assistant",
             "content": [{"type": "text", "text": "row"}]}],
            "start": 500, "total": 900}

    monkeypatch.setattr(pd, "call", stuck_call)
    with pytest.raises(ValueError, match="did not progress"):
        pd.fetch_messages_for_dispatch(
            "sess-1", "/home/user/projects/demo-app", "a" * 16)


def test_fetch_messages_paging_page_bound_raises(env, monkeypatch):
    monkeypatch.setattr(pd, "MAX_MESSAGE_FETCH_PAGES", 5)
    calls = []

    def slow_call(method, path, body=None):
        calls.append(path)
        query = urllib.parse.parse_qs(
            urllib.parse.urlsplit(path).query)
        before = int(query.get("before", ["100000"])[0])
        start = max(0, before - 1) if before < 100000 else 99000
        if before >= 99999:
            start = 99000
        return {"messages": [
            {"role": "assistant",
             "content": [{"type": "text", "text": f"r{before}"}]}],
            "start": start, "total": 100000}

    monkeypatch.setattr(pd, "call", slow_call)
    with pytest.raises(ValueError, match="page bound"):
        pd.fetch_messages_for_dispatch(
            "sess-1", "/home/user/projects/demo-app", "b" * 16)


def test_fetch_messages_for_dispatch_requires_whole_id_token(env):
    did = "abcd1234abcd1234"
    messages = [{"role": "assistant",
                 "content": [{"type": "text", "text": f"row {i}"}]}
                for i in range(900)]
    messages[100] = _msg("user", f"id:{did} dispatch")
    # partial mention in the tail must not stop paging early
    messages[-1] = _msg("assistant", f"prefix{did}suffix")
    env["fake"].messages["sess-1"] = messages
    got = pd.fetch_messages_for_dispatch(
        "sess-1", "/home/user/projects/demo-app", did)
    assert got == messages[100:]


def test_collect_dedupes_prefetch_per_session(env, monkeypatch):
    did1, did2 = "a" * 16, "b" * 16
    for did in (did1, did2):
        pd.append_ledger(did, "demo-app", "sess-1", "sent",
                         {"content_hash": "h" * 64, "base": "b",
                          "type": "review-fix"})
        env["fake"].messages["sess-1"].append(
            _msg("assistant", REPORT.format(did=did)))
    paths = []
    real_call = env["fake"].__call__

    def spy(method, path, body=None):
        if "/messages" in path:
            paths.append(path)
        return real_call(method, path, body)

    monkeypatch.setattr(pd, "call", spy)
    assert pd.main(["collect"]) == 0
    states = pd.derive_states(pd.read_ledger())
    assert states[did1]["state"] == "replied"
    assert states[did2]["state"] == "replied"
    assert len(paths) == 1
    assert "limit=400" in paths[0]


def test_collect_prefetch_state_change_window_is_safe(env, monkeypatch):
    did = "c" * 16
    pd.append_ledger(did, "demo-app", "sess-1", "sent",
                     {"content_hash": "h" * 64, "base": "b",
                      "type": "review-fix"})
    real_fetch = pd.fetch_messages_for_dispatch

    def sneaky_fetch(session, cwd, dispatch_id):
        pd.append_ledger(did, "demo-app", "sess-1", "cancelled", {})
        return real_fetch(session, cwd, dispatch_id)

    monkeypatch.setattr(pd, "fetch_messages_for_dispatch", sneaky_fetch)
    assert pd.main(["collect"]) == 0
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "cancelled"


def test_collect_prefetches_in_parallel_and_settles_all(env, monkeypatch):
    reg = json.loads((env["tmp"] / "registry.json").read_text())
    reg["projects"]["other"] = dict(
        reg["projects"]["demo-app"], session="sess-2",
        cwd="/home/user/projects/demo-other")
    (env["tmp"] / "registry.json").write_text(json.dumps(reg), encoding="utf-8")
    env["fake"].add_session("sess-2", "/home/user/projects/demo-other")
    did1, did2 = "1" * 16, "2" * 16
    _seed_sent(env, did=did1, project="demo-app", session="sess-1")
    _seed_sent(env, did=did2, project="other", session="sess-2")
    env["fake"].messages["sess-1"].append(
        _msg("assistant", REPORT.format(did=did1)))
    env["fake"].messages["sess-2"].append(
        _msg("assistant", REPORT.format(did=did2)))
    barrier = threading.Barrier(2)
    real_fetch = pd.fetch_messages_for_dispatch
    seen = []

    def parallel_prefetch(session, cwd, did):
        seen.append((session, did))
        barrier.wait(timeout=5)
        return real_fetch(session, cwd, did)

    monkeypatch.setattr(pd, "fetch_messages_for_dispatch",
                        parallel_prefetch)
    assert pd.main(["collect"]) == 0
    states = pd.derive_states(pd.read_ledger())
    assert states[did1]["state"] == "replied"
    assert states[did2]["state"] == "replied"
    assert len(seen) == 2


def test_collect_prefetch_failure_isolated(env, monkeypatch):
    reg = json.loads((env["tmp"] / "registry.json").read_text())
    reg["projects"]["other"] = dict(
        reg["projects"]["demo-app"], session="sess-2",
        cwd="/home/user/projects/demo-other")
    (env["tmp"] / "registry.json").write_text(json.dumps(reg), encoding="utf-8")
    env["fake"].add_session("sess-2", "/home/user/projects/demo-other")
    did1, did2 = "3" * 16, "4" * 16
    _seed_sent(env, did=did1, project="demo-app", session="sess-1")
    _seed_sent(env, did=did2, project="other", session="sess-2")
    env["fake"].messages["sess-1"].append(
        _msg("assistant", REPORT.format(did=did1)))
    real_fetch = pd.fetch_messages_for_dispatch

    def flaky_prefetch(session, cwd, did):
        if session == "sess-2":
            raise RuntimeError("messages down")
        return real_fetch(session, cwd, did)

    monkeypatch.setattr(pd, "fetch_messages_for_dispatch", flaky_prefetch)
    assert pd.main(["collect"]) == 0
    states = pd.derive_states(pd.read_ledger())
    assert states[did1]["state"] == "replied"
    assert states[did2]["state"] == "sent"


# ---------------------------------------------------------------- /goal mode
def goal_args(body, goal_path="/home/user/projects/demo-app/goal-package.md"):
    return ["send", "--project", "demo-app", "--type", "spec-impl",
            "--base", "abc1234", "--body-file", str(body),
            "--goal", "--goal-path", goal_path]


def test_build_goal_message_starts_with_goal_no_header():
    msg = pd.build_goal_message("deadbeefcafe1234",
                                "/home/user/projects/demo-app/goal-package.md",
                                "a" * 64)
    assert msg.startswith("/goal Read /home/user/projects/demo-app/goal-package.md")
    assert "[pi-dispatch] id:" not in msg.splitlines()[0]
    assert "[pi-dispatch-report] id:deadbeefcafe1234" in msg
    assert "goal_complete" in msg
    assert "hash:aaaaaaaaaaaa" in msg


@pytest.mark.parametrize("bad", ["", "relative/path.md", "/home/user/my docs/goal.md"])
def test_validate_goal_path_rejects(bad):
    with pytest.raises(pd.ValidationError):
        pd.validate_goal_path(bad)


def test_goal_send_and_collect_from_goal_complete(env):
    assert pd.main(goal_args(env["body"])) == 0
    assert env["fake"].apply_count == 1
    sent_text = pd.message_text(env["fake"].messages["sess-1"][-1])
    assert sent_text.startswith("/goal Read /home/user/projects/demo-app/goal-package.md")
    did = _sent_dispatch_id(env)
    states = pd.derive_states(pd.read_ledger())
    assert states[did]["mode"] == "goal"
    assert states[did]["goal_path"] == "/home/user/projects/demo-app/goal-package.md"
    # Structured block arrives as the goal_complete toolResult summary
    summary = REPORT.format(did=did)
    env["fake"].messages["sess-1"].append(
        {"role": "toolResult", "toolName": "goal_complete",
         "content": [{"type": "text", "text": f"Goal complete: {summary}"}]})
    assert pd.main(["collect"]) == 0
    st = pd.derive_states(pd.read_ledger())[did]
    assert st["state"] == "replied"
    assert st["report"]["status"] == "done"
    assert st["report"]["commits"] == "abc1234, def5678"


def test_goal_collect_fallback_summary_without_block(env):
    assert pd.main(goal_args(env["body"])) == 0
    did = _sent_dispatch_id(env)
    env["fake"].messages["sess-1"].append(
        {"role": "toolResult", "toolName": "goal_complete",
         "content": [{"type": "text",
                      "text": f"Goal complete: done. Work for id:{did} is finished"}]})
    assert pd.main(["collect"]) == 0
    st = pd.derive_states(pd.read_ledger())[did]
    assert st["state"] == "replied"
    assert st["report"]["status"] == "done"
    assert "summary" in st["report"]


def test_goal_idempotency_and_distinct_from_normal(env):
    assert pd.main(goal_args(env["body"])) == 0
    assert pd.main(goal_args(env["body"])) == 0  # identical content is a duplicate
    assert env["fake"].apply_count == 1


def test_normal_body_starting_with_goal_rejected(env, tmp_path):
    bad = tmp_path / "goalbody.md"
    bad.write_text("/goal do something", encoding="utf-8")
    rc = pd.main(send_args(bad))
    assert rc == 6
    assert env["fake"].apply_count == 0


def test_goal_busy_queues_then_flush_sends_goal_message(env):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(goal_args(env["body"])) == 4
    env["fake"].set_idle("sess-1")
    assert pd.main(["flush"]) == 0
    sent_text = pd.message_text(env["fake"].messages["sess-1"][-1])
    assert sent_text.startswith("/goal ")
    did = _sent_dispatch_id(env)
    st = pd.derive_states(pd.read_ledger())[did]
    assert st["state"] == "sent"
    assert st["mode"] == "goal"


def test_parse_report_rejects_contract_template():
    template = ("[pi-dispatch-report] id:abc123\n"
                "status: done | partial | blocked\ncommits: <sha, ...> | none\n")
    assert pd.parse_report(template, "abc123") is None
    assert pd.parse_goal_report(template, "abc123") is None


def test_goal_message_includes_file_hash_verification():
    body = "Only verify, do not change anything.\n"
    msg = pd.build_goal_message("deadbeefcafe1234", "/tmp/goal-package.md",
                                "a" * 64, body)
    assert pd.goal_file_sha256(body) in msg
    assert "do not start work" in msg
    # A CRLF copy hashes the same
    assert pd.goal_file_sha256("Only verify, do not change anything.\r\n") == pd.goal_file_sha256(body)


# ---------------------------------------------------------------- additional guards
def test_expected_model_mismatch_blocks_send(env):
    reg = json.loads((env["tmp"] / "registry.json").read_text())
    reg["projects"]["demo-app"]["expected_model"] = "provider-a/model-x"
    (env["tmp"] / "registry.json").write_text(json.dumps(reg), encoding="utf-8")
    env["fake"].statuses["sess-1"]["model"] = {"provider": "provider-b", "id": "model-y"}
    rc = pd.main(send_args(env["body"]))
    assert rc == 3
    assert env["fake"].apply_count == 0
    # The expected model sends fine
    env["fake"].statuses["sess-1"]["model"] = {"provider": "provider-a", "id": "model-x"}
    assert pd.main(send_args(env["body"])) == 0
    assert env["fake"].apply_count == 1


GOAL_INJECTION = """Goal mode is active. Complete this goal fully:
<goal_objective>
Read /tmp/goal-package.md and complete the work exactly as instructed there.
[pi-dispatch-report] id:{did}
status: done | partial | blocked
</goal_objective>
<goal_id>
{gid}
</goal_id>
"""


def test_active_goal_blocks_new_goal_send(env):
    gid = "123e4567-e89b-12d3-a456-426614174000"
    env["fake"].messages["sess-1"].append(
        {"role": "user", "content": [{"type": "text",
                                      "text": GOAL_INJECTION.format(did="0" * 16, gid=gid)}]})
    rc = pd.main(goal_args(env["body"]))
    assert rc == 3
    assert env["fake"].apply_count == 0
    # Once closed by goal_complete, sending works
    env["fake"].messages["sess-1"].append(
        {"role": "assistant", "content": [{"type": "toolCall", "name": "goal_complete",
                                           "arguments": {"goal_id": gid, "summary": "done"}}]})
    assert pd.main(goal_args(env["body"])) == 0
    assert env["fake"].apply_count == 1


def test_collect_goal_blocked(env):
    assert pd.main(goal_args(env["body"])) == 0
    did = _sent_dispatch_id(env)
    gid = "123e4567-e89b-12d3-a456-426614174001"
    env["fake"].messages["sess-1"].append(
        {"role": "user", "content": [{"type": "text",
                                      "text": GOAL_INJECTION.format(did=did, gid=gid)}]})
    env["fake"].messages["sess-1"].append(
        {"role": "assistant", "content": [{"type": "toolCall", "name": "goal_blocked",
                                           "arguments": {"goal_id": gid,
                                                         "reason": "needs a decision"}}]})
    assert pd.main(["collect"]) == 0
    st = pd.derive_states(pd.read_ledger())[did]
    assert st["state"] == "blocked"
    assert st["report"]["status"] == "blocked"


def test_save_first_orchestrates_save_then_goal(env, monkeypatch):
    # Swap in a fake transport that auto-injects Pi replies
    orig_call = env["fake"].__call__

    def auto_reply(method, path, body=None):
        res = orig_call(method, path, body)
        if path.endswith("/operations/apply"):
            text = body["operations"][0]["text"]
            sid = path.split("/sessions/")[1].split("/")[0]
            import re as _re
            m = _re.search(r"\[pi-dispatch(?:-report)?\] id:([0-9a-f]{16})", text)
            if text.startswith("/goal "):
                env["fake"].messages[sid].append(
                    {"role": "toolResult", "toolName": "goal_complete",
                     "content": [{"type": "text",
                                  "text": "Goal complete: " + REPORT.format(did=m.group(1))}]})
            elif m:
                env["fake"].inject_assistant(sid, REPORT.format(did=m.group(1)))
        return res

    monkeypatch.setattr(pd, "call", auto_reply)
    monkeypatch.setattr(pd, "wait_for_reply",
                        lambda session, cwd, did, wait: "reply")
    rc = pd.main(goal_args(env["body"]) + ["--save-first"])
    assert rc == 0
    assert env["fake"].apply_count == 2  # save dispatch + /goal dispatch
    texts = [pd.message_text(m) for m in env["fake"].messages["sess-1"]]
    assert "BEGIN goal-package" in texts[0]
    assert any(t.startswith("/goal Read /home/user/projects/demo-app/goal-package.md") for t in texts)
    assert pd.main(["collect"]) == 0
    states = pd.derive_states(pd.read_ledger())
    assert sorted(s["state"] for s in states.values()) == ["replied", "replied"]
    assert any(s.get("mode") == "goal" for s in states.values())


# ---------------------------------------------------------------- configuration
def test_base_url_resolution(monkeypatch):
    monkeypatch.setattr(pd, "_BASE_URL_OVERRIDE", None)
    monkeypatch.delenv("PI_WEB_BASE_URL", raising=False)
    assert pd.base_url() == "http://127.0.0.1:8504"
    monkeypatch.setenv("PI_WEB_BASE_URL", "https://pi-web.example.ts.net/")
    assert pd.base_url() == "https://pi-web.example.ts.net"
    monkeypatch.setattr(pd, "_BASE_URL_OVERRIDE", "http://localhost:9999/")
    assert pd.base_url() == "http://localhost:9999"


def test_default_data_dir_env(monkeypatch, tmp_path):
    monkeypatch.setenv("PI_WEB_DISPATCH_HOME", str(tmp_path / "data"))
    assert pd.default_data_dir() == tmp_path / "data"
    monkeypatch.delenv("PI_WEB_DISPATCH_HOME")
    monkeypatch.setenv("XDG_DATA_HOME", str(tmp_path / "xdg"))
    assert pd.default_data_dir() == tmp_path / "xdg" / "pi-web-dispatch"


def test_access_token_header_and_not_in_ledger(env, monkeypatch):
    captured = {}

    class FakeResponse:
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def read(self):
            return b'{"statuses": []}'

    class FakeOpener:
        def open(self, req, timeout=None):
            captured["url"] = req.full_url
            captured["auth"] = req.get_header("Authorization")
            return FakeResponse()

    monkeypatch.setattr(pd, "call", _REAL_CALL)
    monkeypatch.setattr(pd, "_OPENER", FakeOpener())
    monkeypatch.setenv("PI_WEB_ACCESS_TOKEN", "test-token-value")
    monkeypatch.delenv("PI_WEB_BASE_URL", raising=False)
    monkeypatch.setattr(pd, "_BASE_URL_OVERRIDE", None)
    assert pd.call("GET", "/api/machines/local/sessions/statuses") == {"statuses": []}
    assert captured["url"].startswith("http://127.0.0.1:8504/")
    assert captured["auth"] == "Bearer test-token-value"
    monkeypatch.setattr(pd, "call", env["fake"])
    # The token never lands in the ledger
    assert pd.main(send_args(env["body"])) == 0
    ledger_text = (env["tmp"] / "ledger.jsonl").read_text(encoding="utf-8")
    assert "test-token-value" not in ledger_text


def test_device_id_generated_once_and_persisted(env, monkeypatch):
    monkeypatch.delenv("PI_WEB_DISPATCH_DEVICE_ID", raising=False)
    first = pd.device_id()
    assert first.startswith("pi-web-dispatch-")
    assert pd.device_id() == first
    stored = (env["tmp"] / "state" / "device-id").read_text(encoding="utf-8").strip()
    assert stored == first
    monkeypatch.setenv("PI_WEB_DISPATCH_DEVICE_ID", "migrated-device-1")
    assert pd.device_id() == "migrated-device-1"


def test_doctor_verified_version(env, capsys):
    assert pd.main(["doctor"]) == 0
    out = capsys.readouterr().out
    assert "2.202611.10" in out
    assert "verified version" in out


def test_doctor_unverified_version_warns(env, capsys):
    env["fake"].pi_web_version = "2.202612.6"
    assert pd.main(["doctor"]) == 0
    out = capsys.readouterr().out
    assert "WARNING unverified pi-web version" in out
    assert "2.202611.10" in out


def test_doctor_unreachable(env, monkeypatch, capsys):
    def boom(method, path, body=None):
        raise OSError("connection refused")
    monkeypatch.setattr(pd, "call", boom)
    assert pd.main(["doctor"]) == 3
    assert "could not reach pi-web" in capsys.readouterr().err


# ---------------------------------------------------------------- abandonment
NOW = 1_800_000_000.0  # fixed "now" (epoch seconds)


def _msg(role, text="", ts=None, **kw):
    m = {"role": role, "content": [{"type": "text", "text": text}]}
    if ts is not None:
        m["timestamp"] = int(ts * 1000)
    m.update(kw)
    return m


def _idle_status(last_activity=NOW - 3600, **kw):
    st = {"sessionId": "sess-1", "isStreaming": False, "isCompacting": False,
          "isBashRunning": False, "pendingMessageCount": 0, "queuedMessages": [],
          "activity": {"phase": "idle"}}
    if last_activity is not None:
        import datetime
        st["lastActivityAt"] = datetime.datetime.fromtimestamp(
            last_activity, datetime.timezone.utc).isoformat().replace("+00:00", "Z")
    st.update(kw)
    return st


def _state(state="sent", did="d" * 16, state_ts=NOW - 7200):
    return {"dispatch_id": did, "project": "demo-app", "session": "sess-1",
            "state": state, "state_ts": state_ts, "updated": "x"}


def _dispatch_msgs(did="d" * 16, tail_stop="aborted", later_user=False,
                   tail_ts=NOW - 3600):
    msgs = [_msg("user", f"[pi-dispatch] id:{did} type:review-fix", ts=NOW - 7200),
            _msg("assistant", "working", ts=tail_ts, stopReason=tail_stop,
                 entryId="e-tail")]
    if later_user:
        msgs.append(_msg("user", "another instruction", ts=NOW - 3500))
        msgs.append(_msg("assistant", "ok", ts=tail_ts, stopReason="stop"))
    return msgs


def test_classify_aborted_strict_segment():
    d = pd.classify_dispatch(_state(), _dispatch_msgs(), _idle_status(), NOW)
    assert d["action"] == "abandoned"
    assert d["reason_code"] == "aborted"
    assert d["evidence"]["tail_stop_reason"] == "aborted"
    assert d["evidence"]["later_user_turn"] is False


def test_classify_aborted_with_later_user_not_immediate():
    msgs = _dispatch_msgs(later_user=True)
    d = pd.classify_dispatch(_state(), msgs, _idle_status(NOW - 600), NOW)
    assert d["action"] == "warn"
    d = pd.classify_dispatch(_state(), msgs, _idle_status(NOW - 3600), NOW)
    assert d["action"] == "abandoned"
    assert d["reason_code"] == "no-report"
    assert d["evidence"]["later_user_turn"] is True


def test_classify_no_report_grace():
    msgs = _dispatch_msgs(tail_stop="stop")
    d = pd.classify_dispatch(_state(), msgs, _idle_status(NOW - 600), NOW)
    assert d["action"] == "warn"
    d = pd.classify_dispatch(_state(), msgs, _idle_status(NOW - 1801), NOW)
    assert d["action"] == "abandoned"
    assert d["reason_code"] == "no-report"


def test_classify_no_report_without_time_evidence_keeps():
    msgs = _dispatch_msgs(tail_stop="stop", tail_ts=None)
    msgs[0].pop("timestamp", None)
    st = _state()
    st["state_ts"] = None
    d = pd.classify_dispatch(st, msgs, _idle_status(None), NOW)
    assert d["action"] in ("warn", "keep")


@pytest.mark.parametrize("status_kw", [
    {"isStreaming": True},
    {"activity": {"phase": "active"}},
    {"isCompacting": True},
    {"isBashRunning": True},
    {"pendingMessageCount": 1},
    {"queuedMessages": [{"text": "x"}]},
])
def test_classify_busy_guards_keep(status_kw):
    msgs = _dispatch_msgs(tail_stop="stop")
    d = pd.classify_dispatch(_state(), msgs, _idle_status(**status_kw), NOW)
    assert d["action"] == "keep"


def test_classify_active_goal_blocks_no_report():
    gid = "123e4567-e89b-12d3-a456-426614174002"
    msgs = _dispatch_msgs(tail_stop="stop")
    msgs.append(_msg("user", GOAL_INJECTION.format(did="e" * 16, gid=gid),
                     ts=NOW - 3500))
    d = pd.classify_dispatch(_state(), msgs, _idle_status(), NOW)
    assert d["action"] == "keep"


def test_classify_unknown_undelivered_grace():
    st = _state(state="unknown", state_ts=NOW - 600)
    assert pd.classify_dispatch(st, [], _idle_status(), NOW)["action"] == "warn"
    st = _state(state="unknown", state_ts=NOW - 1801)
    d = pd.classify_dispatch(st, [], _idle_status(), NOW)
    assert d["action"] == "abandoned"
    assert d["reason_code"] == "undelivered"


def test_classify_status_absent_session_aborted():
    # Absent from statuses = not loaded in pi-web = cannot be running.
    d = pd.classify_dispatch(_state(), _dispatch_msgs(), None, NOW,
                             status_absent=True)
    assert d["action"] == "abandoned"
    assert d["reason_code"] == "aborted"
    assert d["evidence"]["status_absent"] is True


def test_classify_status_unknown_keeps():
    # Failing to fetch statuses must not settle anything.
    d = pd.classify_dispatch(_state(), _dispatch_msgs(), None, NOW)
    assert d["action"] == "keep"


def test_parse_report_accepts_equals_separator():
    text = REPORT.format(did="a" * 16).replace("id:", "id=", 1)
    rep = pd.parse_report(text, "a" * 16)
    assert rep is not None and rep["status"] == "done"


def test_collect_equals_separator_report_replied(env):
    assert pd.main(send_args(env["body"])) == 0
    did = _sent_dispatch_id(env)
    env["fake"].inject_assistant(
        "sess-1", REPORT.format(did=did).replace("id:", "id=", 1))
    assert pd.main(["collect"]) == 0
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "replied"


def _seed_sent(env, did="f" * 16, project="demo-app", session="sess-1"):
    pd.append_ledger(did, project, session, "sent",
                     {"content_hash": "h" * 64, "base": "b", "type": "review-fix"})
    return did


def test_collect_aborted_abandons_with_evidence(env, capsys):
    did = _seed_sent(env)
    env["fake"].messages["sess-1"] = _dispatch_msgs(did=did)
    env["fake"].statuses["sess-1"] = _idle_status()
    assert pd.main(["collect"]) == 0
    st = pd.derive_states(pd.read_ledger())[did]
    assert st["state"] == "abandoned"
    last = [e for e in pd.read_ledger() if e["dispatch_id"] == did][-1]
    assert last["detail"]["reason_code"] == "aborted"
    assert last["detail"]["detected_by"] == "collect"
    assert last["detail"]["evidence"]["tail_stop_reason"] == "aborted"
    assert "abandoned" in capsys.readouterr().out


def test_collect_queue_lost_abandons(env):
    pd.append_ledger("q" * 16, "demo-app", "sess-1", "queued",
                     {"content_hash": "h" * 64, "base": "b", "type": "review-fix"})
    assert pd.main(["collect"]) == 0
    st = pd.derive_states(pd.read_ledger())["q" * 16]
    assert st["state"] == "abandoned"
    assert pd.read_ledger()[-1]["detail"]["reason_code"] == "queue-lost"


def test_collect_queued_with_file_kept(env):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(send_args(env["body"])) == 4
    did = _sent_dispatch_id(env)
    assert pd.main(["collect"]) == 0
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "queued"


def test_flush_never_sends_terminal_queue_file(env):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(send_args(env["body"])) == 4
    did = _sent_dispatch_id(env)
    pd.append_ledger(did, "demo-app", "sess-1", "cancelled", {})
    env["fake"].set_idle("sess-1")
    assert pd.main(["flush"]) == 0
    assert env["fake"].apply_count == 0
    assert not list((env["tmp"] / "queue").glob("*.json"))
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "cancelled"


def test_send_reconciles_aborted_blocker_then_sends(env):
    blocker = _seed_sent(env)
    env["fake"].messages["sess-1"] = _dispatch_msgs(did=blocker)
    env["fake"].statuses["sess-1"] = _idle_status()
    rc = pd.main(send_args(env["body"]))
    assert rc == 0
    states = pd.derive_states(pd.read_ledger())
    assert states[blocker]["state"] == "abandoned"
    assert env["fake"].apply_count == 1


def test_flush_reconciles_aborted_blocker_and_sends_queued(env):
    blocker = _seed_sent(env)
    env["fake"].messages["sess-1"] = _dispatch_msgs(did=blocker)
    env["fake"].statuses["sess-1"] = _idle_status()
    pd.queue_package(
            "a" * 16, "demo-app", {"session": "sess-1"},
            "review-fix", "b", "a" * 64,
            pd.build_package("a" * 16, "review-fix", "demo-app", "b",
                             "a" * 64, "body"), "max_active")
    assert pd.main(["flush"]) == 0
    states = pd.derive_states(pd.read_ledger())
    assert states[blocker]["state"] == "abandoned"
    assert states["a" * 16]["state"] == "sent"
    assert env["fake"].apply_count == 1


def test_collect_error_isolation(env):
    reg = json.loads((env["tmp"] / "registry.json").read_text())
    reg["projects"]["other"] = dict(reg["projects"]["demo-app"],
                                    session="sess-missing")
    (env["tmp"] / "registry.json").write_text(json.dumps(reg), encoding="utf-8")
    _seed_sent(env, did="1" * 16, project="other", session="sess-missing")
    did = _seed_sent(env, did="2" * 16)
    env["fake"].messages["sess-1"] = _dispatch_msgs(did=did)
    env["fake"].statuses["sess-1"] = _idle_status()
    assert pd.main(["collect"]) == 0
    states = pd.derive_states(pd.read_ledger())
    assert states["1" * 16]["state"] == "sent"
    assert states[did]["state"] == "abandoned"


def test_status_shows_age(env, capsys):
    _seed_sent(env)
    assert pd.main(["status"]) == 0
    out = capsys.readouterr().out
    assert "age" in out.splitlines()[0]


# ---------------------------------------------------------------- review fixes
def _append_old_event(env, did, event, age_seconds, detail=None):
    ts = time.time() - age_seconds
    rec = {"ts": datetime.datetime.fromtimestamp(
               ts, datetime.timezone.utc).isoformat(),
           "dispatch_id": did, "project": "demo-app", "session": "sess-1",
           "event": event, "detail": detail or {}}
    with open(env["tmp"] / "ledger.jsonl", "a", encoding="utf-8") as f:
        f.write(json.dumps(rec) + "\n")


def test_classify_no_report_grace_starts_at_latest_evidence():
    did = "d" * 16
    # Old lastActivityAt but a recent dispatch message: must not abandon yet.
    msgs = [_msg("user", f"[pi-dispatch] id:{did} type:review-fix", ts=NOW - 600),
            _msg("assistant", "working", ts=NOW - 650, stopReason="stop",
                 entryId="e-tail")]
    d = pd.classify_dispatch(_state(), msgs, _idle_status(NOW - 7200), NOW)
    assert d["action"] == "warn"
    assert d["reason_code"] is None
    # After 30 minutes from the dispatch message, it abandons.
    msgs[0]["timestamp"] = int((NOW - 1801) * 1000)
    msgs[1]["timestamp"] = int((NOW - 1801) * 1000)
    d = pd.classify_dispatch(_state(), msgs, _idle_status(NOW - 7200), NOW)
    assert d["action"] == "abandoned"
    assert d["reason_code"] == "no-report"


def test_classify_no_report_grace_uses_recent_state_ts():
    did = "d" * 16
    msgs = [_msg("user", f"[pi-dispatch] id:{did} type:review-fix", ts=NOW - 7200),
            _msg("assistant", "working", ts=NOW - 7200, stopReason="stop")]
    d = pd.classify_dispatch(_state(state_ts=NOW - 600), msgs,
                             _idle_status(NOW - 7200), NOW)
    assert d["action"] == "warn"


@pytest.mark.parametrize("status_kw", [
    {"isStreaming": True},
    {"isCompacting": True},
    {"isBashRunning": True},
    {"pendingMessageCount": 1},
    {"queuedMessages": [{"text": "x"}]},
])
def test_classify_aborted_respects_idle_guards(status_kw):
    d = pd.classify_dispatch(_state(), _dispatch_msgs(),
                             _idle_status(**status_kw), NOW)
    assert d["action"] == "keep"


def test_classify_aborted_not_immediate_when_goal_injection_follows_tail():
    did = "d" * 16
    gid = "123e4567-e89b-12d3-a456-426614174003"
    msgs = [_msg("user", f"[pi-dispatch] id:{did} type:review-fix", ts=NOW - 7200),
            _msg("assistant", "working", ts=NOW - 3600, stopReason="aborted",
                 entryId="e-tail"),
            _msg("user", GOAL_INJECTION.format(did=did, gid=gid), ts=NOW - 3500)]
    d = pd.classify_dispatch(_state(), msgs, _idle_status(NOW - 600), NOW)
    assert d["action"] != "abandoned"
    assert d.get("reason_code") != "aborted"


def test_is_goal_injection_requires_goal_match_when_known():
    did = "d" * 16
    other = GOAL_INJECTION.format(did=did, gid="123e4567-e89b-12d3-a456-426614174004")
    msg = _msg("user", other)
    assert pd._is_goal_injection(msg, did, "123e4567-e89b-12d3-a456-426614174005") is False
    assert pd._is_goal_injection(msg, did, None) is True
    same = _msg("user", GOAL_INJECTION.format(
        did="0" * 16, gid="123e4567-e89b-12d3-a456-426614174005"))
    assert pd._is_goal_injection(
        same, did, "123e4567-e89b-12d3-a456-426614174005") is True


def test_classify_later_other_goal_injection_is_a_user_turn():
    did = "d" * 16
    gid_a = "123e4567-e89b-12d3-a456-426614174006"
    gid_b = "123e4567-e89b-12d3-a456-426614174007"
    msgs = [_msg("user", f"[pi-dispatch] id:{did} type:review-fix", ts=NOW - 7200),
            _msg("user", GOAL_INJECTION.format(did=did, gid=gid_a), ts=NOW - 7100),
            _msg("user", f"<goal_id>\n{gid_b}\n</goal_id> note {did}", ts=NOW - 600),
            _msg("assistant", "working", ts=NOW - 600, stopReason="stop")]
    d = pd.classify_dispatch(_state(), msgs, _idle_status(NOW - 600), NOW)
    assert d["evidence"]["later_user_turn"] is True


def test_send_after_abandoned_allows_same_content_resend(env):
    assert pd.main(send_args(env["body"])) == 0
    did = _sent_dispatch_id(env)
    env["fake"].messages["sess-1"].append(
        {"role": "assistant", "content": [{"type": "text", "text": "working"}],
         "stopReason": "aborted", "entryId": "e-abort"})
    env["fake"].statuses["sess-1"] = _idle_status()
    assert pd.main(["collect"]) == 0
    states = pd.derive_states(pd.read_ledger())
    assert states[did]["state"] == "abandoned"
    assert env["fake"].apply_count == 1
    assert pd.main(send_args(env["body"])) == 0
    assert env["fake"].apply_count == 2
    states = pd.derive_states(pd.read_ledger())
    assert states[did]["state"] == "abandoned"
    assert any(s["dispatch_id"] != did and s["state"] == "sent"
               for s in states.values())


def test_send_settles_duplicate_when_session_absent_from_statuses(env):
    assert pd.main(send_args(env["body"])) == 0
    did = _sent_dispatch_id(env)
    env["fake"].messages["sess-1"].append(
        {"role": "assistant", "content": [{"type": "text", "text": "working"}],
         "stopReason": "aborted", "entryId": "e-abort"})
    env["fake"].statuses.pop("sess-1")
    assert pd.main(send_args(env["body"])) == 0
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "abandoned"
    assert env["fake"].apply_count == 2


def test_session_hash_check_remains_when_ledger_has_no_record(env):
    assert pd.main(send_args(env["body"])) == 0
    (env["tmp"] / "ledger.jsonl").unlink()
    assert pd.main(send_args(env["body"])) == 0
    assert env["fake"].apply_count == 1


def test_collect_unknown_incidental_id_abandons_after_grace(env):
    did = "b" * 16
    _append_old_event(env, did, "unknown", 3600,
                      {"content_hash": "h" * 64, "base": "b", "type": "review-fix"})
    env["fake"].messages["sess-1"] = [
        _msg("assistant", f"mentioned id:{did} in passing")]
    env["fake"].statuses["sess-1"] = _idle_status(time.time() - 3600)
    assert pd.main(["collect"]) == 0
    st = pd.derive_states(pd.read_ledger())[did]
    assert st["state"] == "abandoned"
    assert pd.read_ledger()[-1]["detail"]["reason_code"] == "undelivered"


def test_collect_sent_missing_message_abandons_after_grace(env):
    did = "c" * 16
    _append_old_event(env, did, "sent", 3600,
                      {"content_hash": "h" * 64, "base": "b", "type": "review-fix"})
    env["fake"].messages["sess-1"] = [_msg("assistant", "some old reply")]
    env["fake"].statuses["sess-1"] = _idle_status(time.time() - 3600)
    assert pd.main(["collect"]) == 0
    st = pd.derive_states(pd.read_ledger())[did]
    assert st["state"] == "abandoned"
    assert pd.read_ledger()[-1]["detail"]["reason_code"] == "no-report"


def test_classify_sent_missing_message_in_grace_warns():
    did = "c" * 16
    d = pd.classify_dispatch(_state(state_ts=NOW - 600), [],
                             _idle_status(NOW - 600), NOW)
    assert d["action"] == "warn"


def test_flush_first_unknown_counts_against_max_active(env, monkeypatch):
    calls = []

    def fake_apply(session, cwd, text, **kw):
        calls.append(text)
        return "unknown"

    monkeypatch.setattr(pd, "apply_message", fake_apply)
    pd.queue_package(
            "1" * 16, "demo-app", {"session": "sess-1"},
            "review-fix", "b", "b" * 64,
            pd.build_package("1" * 16, "review-fix", "demo-app", "b",
                             "b" * 64, "body1"), "max_active")
    pd.queue_package(
            "2" * 16, "demo-app", {"session": "sess-1"},
            "review-fix", "b", "b" * 64,
            pd.build_package("2" * 16, "review-fix", "demo-app", "b",
                             "b" * 64, "body2"), "max_active")
    assert pd.main(["flush"]) == 0
    states = pd.derive_states(pd.read_ledger())
    assert states["1" * 16]["state"] == "unknown"
    assert states["2" * 16]["state"] == "queued"
    assert len(calls) == 1


def test_wait_for_reply_accepts_equals_form(env, monkeypatch):
    did = "a" * 16
    env["fake"].messages["sess-1"].append(
        _msg("assistant", REPORT.format(did=did).replace("id:", "id=", 1)))
    env["fake"].set_idle("sess-1")
    monkeypatch.setattr(pd.time, "sleep", lambda _: None)
    reply = pd.wait_for_reply("sess-1", "/home/user/projects/demo-app", did, 10)
    assert reply is not None
    assert "status: done" in reply


def test_collect_report_wins_over_aborted_tail(env):
    did = _seed_sent(env)
    env["fake"].messages["sess-1"] = [
        _msg("user", f"[pi-dispatch] id:{did} type:review-fix", ts=NOW - 7200),
        {"role": "assistant",
         "content": [{"type": "text", "text": REPORT.format(did=did)}],
         "stopReason": "aborted", "entryId": "e-tail"}]
    env["fake"].statuses["sess-1"] = _idle_status()
    assert pd.main(["collect"]) == 0
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "replied"


def test_collect_same_goal_injection_not_counted_as_later_turn(env):
    did = _seed_sent(env)
    gid = "123e4567-e89b-12d3-a456-426614174008"
    env["fake"].messages["sess-1"] = [
        _msg("user", f"[pi-dispatch] id:{did} type:review-fix", ts=NOW - 7200),
        _msg("user", GOAL_INJECTION.format(did=did, gid=gid), ts=NOW - 7100),
        {"role": "assistant", "content": [{"type": "text", "text": "working"}],
         "stopReason": "aborted", "entryId": "e-tail"}]
    env["fake"].statuses["sess-1"] = _idle_status()
    assert pd.main(["collect"]) == 0
    st = pd.derive_states(pd.read_ledger())[did]
    assert st["state"] == "abandoned"
    last = [e for e in pd.read_ledger() if e["dispatch_id"] == did][-1]
    assert last["detail"]["reason_code"] == "aborted"
    assert last["detail"]["evidence"]["later_user_turn"] is False


def test_collect_unknown_confirmed_then_aborted_terminal_same_run(env):
    did = "9" * 16
    pd.append_ledger(did, "demo-app", "sess-1", "unknown",
                     {"content_hash": "h" * 64, "base": "b", "type": "review-fix"})
    env["fake"].messages["sess-1"] = _dispatch_msgs(did=did)
    env["fake"].statuses["sess-1"] = _idle_status()
    assert pd.main(["collect"]) == 0
    st = pd.derive_states(pd.read_ledger())[did]
    assert st["state"] == "abandoned"
    assert pd.read_ledger()[-1]["detail"]["reason_code"] == "aborted"


def test_collect_statuses_absent_settles_aborted(env):
    did = _seed_sent(env)
    env["fake"].messages["sess-1"] = _dispatch_msgs(did=did)
    env["fake"].statuses.pop("sess-1")
    assert pd.main(["collect"]) == 0
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "abandoned"


def test_collect_statuses_fetch_failure_settles_nothing(env, monkeypatch):
    did = _seed_sent(env)
    env["fake"].messages["sess-1"] = _dispatch_msgs(did=did)

    def fail():
        raise RuntimeError("pi-web down")

    monkeypatch.setattr(pd, "fetch_statuses", fail)
    assert pd.main(["collect"]) == 0
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "sent"


def test_flush_never_sends_abandoned_queue_file(env):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(send_args(env["body"])) == 4
    did = _sent_dispatch_id(env)
    pd.append_ledger(did, "demo-app", "sess-1", "abandoned", {})
    env["fake"].set_idle("sess-1")
    assert pd.main(["flush"]) == 0
    assert env["fake"].apply_count == 0
    assert not list((env["tmp"] / "queue").glob("*.json"))
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "abandoned"


def test_classify_evidence_includes_dispatch_message_and_queue_age():
    did = "d" * 16
    msgs = _dispatch_msgs(tail_stop="stop")
    msgs[0]["entryId"] = "e-dispatch"
    msgs[0]["timestamp"] = int((NOW - 600) * 1000)
    d = pd.classify_dispatch(_state(), msgs, _idle_status(NOW - 600), NOW)
    assert d["evidence"]["dispatch_entry_id"] == "e-dispatch"
    assert d["evidence"]["dispatch_timestamp"] == int((NOW - 600) * 1000)
    qst = _state(state="queued", state_ts=NOW - 120)
    qd = pd.classify_dispatch(qst, [], None, NOW, queue_file_exists=False)
    assert qd["action"] == "abandoned"
    assert qd["evidence"]["queued_at"] == NOW - 120
    assert qd["evidence"]["queued_age_seconds"] == 120


def test_reconcile_returns_actual_state_on_transition_race(env):
    proj = {"session": "sess-1", "cwd": "/home/user/projects/demo-app"}
    did = "e" * 16
    pd.append_ledger(did, "demo-app", "sess-1", "abandoned",
                     {"reason_code": "no-report"})
    st = {"dispatch_id": did, "project": "demo-app", "session": "sess-1",
          "state": "sent", "state_ts": NOW - 7200}
    msgs = [_msg("user", f"[pi-dispatch] id:{did}", ts=NOW - 7200),
            _msg("assistant", REPORT.format(did=did))]
    state, _ = pd.reconcile_dispatch(st, proj, "collect", now=NOW, msgs=msgs,
                                     statuses={})
    assert state == "abandoned"
    did2 = "e2" * 8
    pd.append_ledger(did2, "demo-app", "sess-1", "abandoned",
                     {"reason_code": "no-report"})
    st2 = {"dispatch_id": did2, "project": "demo-app", "session": "sess-1",
           "state": "unknown", "state_ts": NOW - 7200}
    msgs2 = [_msg("user", f"[pi-dispatch] id:{did2}", ts=NOW - 7200)]
    state2, _ = pd.reconcile_dispatch(st2, proj, "collect", now=NOW,
                                      msgs=msgs2, statuses={})
    assert state2 == "abandoned"


def test_classify_missing_dispatch_message_respects_active_goal():
    did = "d" * 16
    gid = "123e4567-e89b-12d3-a456-426614174009"
    msgs = [_msg("user", GOAL_INJECTION.format(did="e" * 16, gid=gid),
                 ts=NOW - 3600)]
    st = _state(state_ts=NOW - 7200)
    d = pd.classify_dispatch(st, msgs, _idle_status(NOW - 7200), NOW)
    assert d["action"] != "abandoned"
    assert d["evidence"]["active_goal_id"] == gid


def test_send_session_hash_blocks_when_any_same_hash_is_closed(env, capsys):
    body_text = env["body"].read_text(encoding="utf-8")
    content_hash = pd.compute_content_hash("demo-app", "abc1234", body_text)
    pd.append_ledger("1" * 16, "demo-app", "sess-1", "abandoned",
                     {"content_hash": content_hash, "base": "abc1234",
                      "type": "review-fix"})
    pd.append_ledger("2" * 16, "demo-app", "sess-1", "closed",
                     {"content_hash": content_hash, "base": "abc1234",
                      "type": "review-fix"})
    env["fake"].messages["sess-1"].append(
        _msg("user", f"[pi-dispatch] hash:{content_hash[:12]}"))
    rc = pd.main(send_args(env["body"]))
    assert rc == 0
    assert env["fake"].apply_count == 0
    assert "DUPLICATE" in capsys.readouterr().out


# ---------------------------------------------------------------- steer
def test_send_steer_bypasses_busy_queue(env, monkeypatch):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    seen = {}
    real_call = env["fake"].__call__

    def spy(method, path, body=None):
        if path.endswith("/operations/apply"):
            seen["op"] = body["operations"][0]
        return real_call(method, path, body)

    monkeypatch.setattr(pd, "call", spy)
    rc = pd.main(send_args(env["body"]) + ["--steer"])
    assert rc == 0
    assert seen["op"]["streamingBehavior"] == "steer"
    assert "[pi-dispatch-steer]" in seen["op"]["text"]
    states = pd.derive_states(pd.read_ledger())
    st = next(iter(states.values()))
    assert st["state"] == "steered"
    assert st["state"] in pd.TERMINAL_STATES
    assert pd.active_count(states, "demo-app") == 0


def test_send_steer_rejects_goal_and_wait(env):
    assert pd.main(send_args(env["body"]) + ["--steer", "--goal",
                                              "--goal-path", "/x/y.md"]) == 6
    assert pd.main(send_args(env["body"]) + ["--steer", "--wait", "10"]) == 6


def test_collect_ignores_steered(env):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(send_args(env["body"]) + ["--steer"]) == 0
    assert pd.main(["collect"]) == 0
    st = next(iter(pd.derive_states(pd.read_ledger()).values()))
    assert st["state"] == "steered"


# ------------------------------------------------------- status normalization
def _report_text_for(dispatch_id):
    return ("done\n[pi-dispatch-report] id:" + dispatch_id + "\n"
            "status: done\ncommits: abc1234\ntests: ok\n"
            "decisions: none\nunresolved: none")


def _report_text(status_line, extra="commits: abc1234\ntests: ok"):
    return f"[pi-dispatch-report] id:0123456789abcdef\nstatus: {status_line}\n{extra}\n"


def test_parse_report_status_synonyms():
    for raw, want in [("completed", "done"), ("complete", "done"),
                      ("success", "done"), ("DONE", "done"),
                      ("failed", "blocked"), ("error", "blocked"),
                      ("in-progress", "partial")]:
        rep = pd.parse_report(_report_text(raw), "0123456789abcdef")
        assert rep is not None and rep["status"] == want, raw


def test_parse_report_template_echo_rejected():
    assert pd.parse_report(_report_text("done | partial | blocked"),
                            "0123456789abcdef") is None


def test_parse_report_unknown_status_salvaged_as_partial():
    rep = pd.parse_report(_report_text("mostly-ok"), "0123456789abcdef")
    assert rep["status"] == "partial"
    assert rep["status_raw"] == "mostly-ok"


def test_report_template_states_single_choice():
    assert "exactly one of" in pd.REPORT_BLOCK_SPEC


# ---------------------------------------------------------------- review fixes 2
def test_collect_unknown_steer_present_settles_steered(env):
    did = "7" * 16
    pd.append_ledger(did, "demo-app", "sess-1", "unknown",
                     {"content_hash": "h" * 64, "base": "b",
                      "type": "review-fix", "mode": "steer"})
    env["fake"].messages["sess-1"].append(
        _msg("user", pd.build_steer_message(did, "demo-app", "h" * 64, "body")))
    assert pd.main(["collect"]) == 0
    states = pd.derive_states(pd.read_ledger())
    assert states[did]["state"] == "steered"
    assert pd.active_count(states, "demo-app") == 0


def test_collect_unknown_steer_absent_abandons_undelivered(env):
    did = "8" * 16
    _append_old_event(env, did, "unknown", 3600,
                      {"content_hash": "h" * 64, "base": "b",
                       "type": "review-fix", "mode": "steer"})
    env["fake"].messages["sess-1"] = []
    env["fake"].statuses["sess-1"] = _idle_status(time.time() - 3600)
    assert pd.main(["collect"]) == 0
    st = pd.derive_states(pd.read_ledger())[did]
    assert st["state"] == "abandoned"
    assert pd.read_ledger()[-1]["detail"]["reason_code"] == "undelivered"


def test_steer_duplicate_same_content_blocked(env, capsys):
    assert pd.main(send_args(env["body"]) + ["--steer"]) == 0
    assert env["fake"].apply_count == 1
    assert pd.main(send_args(env["body"]) + ["--steer"]) == 0
    assert env["fake"].apply_count == 1
    assert "DUPLICATE" in capsys.readouterr().out


def test_normal_send_after_steer_same_content_allowed(env):
    assert pd.main(send_args(env["body"]) + ["--steer"]) == 0
    assert env["fake"].apply_count == 1
    assert pd.main(send_args(env["body"])) == 0
    assert env["fake"].apply_count == 2
    states = pd.derive_states(pd.read_ledger())
    assert sorted(s["state"] for s in states.values()) == ["sent", "steered"]


def test_steer_after_normal_same_content_allowed(env):
    assert pd.main(send_args(env["body"])) == 0
    assert env["fake"].apply_count == 1
    assert pd.main(send_args(env["body"]) + ["--steer"]) == 0
    assert env["fake"].apply_count == 2
    states = pd.derive_states(pd.read_ledger())
    assert sorted(s["state"] for s in states.values()) == ["sent", "steered"]


def test_classify_aborted_ignores_steer_correction_as_later_turn():
    did = "d" * 16
    msgs = [_msg("user", f"[pi-dispatch] id:{did} type:review-fix", ts=NOW - 7200),
            _msg("user", f"[pi-dispatch-steer] id:{'s' * 16} project:demo-app "
                         "hash:abc123456789\nbody", ts=NOW - 7100),
            _msg("assistant", "working", ts=NOW - 3600, stopReason="aborted",
                 entryId="e-tail")]
    d = pd.classify_dispatch(_state(), msgs, _idle_status(), NOW)
    assert d["action"] == "abandoned"
    assert d["reason_code"] == "aborted"
    assert d["evidence"]["later_user_turn"] is False


def test_steer_respects_expected_model(env):
    reg = json.loads((env["tmp"] / "registry.json").read_text())
    reg["projects"]["demo-app"]["expected_model"] = "provider-a/model-x"
    (env["tmp"] / "registry.json").write_text(json.dumps(reg), encoding="utf-8")
    env["fake"].statuses["sess-1"]["model"] = {
        "provider": "provider-b", "id": "model-y"}
    assert pd.main(send_args(env["body"]) + ["--steer"]) == 3
    assert env["fake"].apply_count == 0


def test_steer_missing_session_errors(env):
    reg = json.loads((env["tmp"] / "registry.json").read_text())
    reg["projects"]["demo-app"]["session"] = "sess-missing"
    (env["tmp"] / "registry.json").write_text(json.dumps(reg), encoding="utf-8")
    assert pd.main(send_args(env["body"]) + ["--steer"]) == 3
    assert env["fake"].apply_count == 0


def test_steer_bypasses_max_active(env):
    assert pd.main(send_args(env["body"])) == 0
    other = env["tmp"] / "body2.md"
    other.write_text("Body of a different finding F-2.", encoding="utf-8")
    assert pd.main(send_args(other) + ["--steer"]) == 0
    assert env["fake"].apply_count == 2
    states = pd.derive_states(pd.read_ledger())
    assert sorted(s["state"] for s in states.values()) == ["sent", "steered"]


def test_send_steer_rejects_save_first(env):
    assert pd.main(send_args(env["body"]) + ["--steer", "--save-first"]) == 6


def test_parse_report_rejects_new_template_and_empty_status():
    assert pd.parse_report(_report_text(
        "<exactly one of done|partial|blocked>"), "0123456789abcdef") is None
    no_status = ("[pi-dispatch-report] id:0123456789abcdef\n"
                 "commits: abc1234\ntests: ok\n")
    assert pd.parse_report(no_status, "0123456789abcdef") is None
    empty_status = ("[pi-dispatch-report] id:0123456789abcdef\nstatus:\n"
                    "commits: abc1234\ntests: ok\n")
    assert pd.parse_report(empty_status, "0123456789abcdef") is None


def test_parse_report_unknown_status_alone_returns_none():
    assert pd.parse_report(_report_text("mostly-ok", extra=""),
                            "0123456789abcdef") is None


def test_parse_report_unknown_status_with_placeholders_returns_none():
    extra = ("commits: <sha, ...> | none\n"
             "tests: <summary of tests run and their results> | not-run\n"
             "decisions: <finding-id>=adopted | <finding-id>=rejected:<reason>, separated by ; | none\n"
             "unresolved: <remaining items, separated by ;> | none")
    assert pd.parse_report(_report_text("mostly-ok", extra=extra),
                            "0123456789abcdef") is None


def test_parse_goal_report_placeholder_unknown_falls_back_to_done():
    text = ("Goal complete: [pi-dispatch-report] id:0123456789abcdef\n"
            "status: mostly-ok\n"
            "commits: <sha, ...> | none\n"
            "tests: <summary of tests run and their results> | not-run\n")
    rep = pd.parse_goal_report(text, "0123456789abcdef")
    assert rep is not None and rep["status"] == "done"


def test_parse_goal_report_unknown_with_real_field_is_partial():
    text = ("Goal complete: [pi-dispatch-report] id:0123456789abcdef\n"
            "status: mostly-ok\ncommits: abc1234\ntests: ok\n")
    rep = pd.parse_goal_report(text, "0123456789abcdef")
    assert rep["status"] == "partial"
    assert rep["status_raw"] == "mostly-ok"


def test_collect_normalizes_failed_to_blocked(env):
    assert pd.main(send_args(env["body"])) == 0
    did = _sent_dispatch_id(env)
    failed = REPORT.format(did=did).replace("status: done", "status: failed")
    env["fake"].inject_assistant("sess-1", failed)
    assert pd.main(["collect"]) == 0
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "blocked"


def test_collect_salvages_unknown_status_as_partial(env):
    assert pd.main(send_args(env["body"])) == 0
    did = _sent_dispatch_id(env)
    unknown = REPORT.format(did=did).replace("status: done", "status: mostly-ok")
    env["fake"].inject_assistant("sess-1", unknown)
    assert pd.main(["collect"]) == 0
    st = pd.derive_states(pd.read_ledger())[did]
    assert st["state"] == "replied"
    assert st["report"]["status"] == "partial"
    assert st["report"]["status_raw"] == "mostly-ok"


# ---------------------------------------------------------------- review fixes 3
@pytest.mark.parametrize("terminal", ["abandoned", "cancelled"])
def test_goal_resend_after_terminal_state(env, terminal):
    assert pd.main(goal_args(env["body"])) == 0
    did = _sent_dispatch_id(env)
    pd.append_ledger(did, "demo-app", "sess-1", terminal, {})
    assert env["fake"].apply_count == 1
    assert pd.main(goal_args(env["body"])) == 0
    assert env["fake"].apply_count == 2
    states = pd.derive_states(pd.read_ledger())
    assert states[did]["state"] == terminal
    assert any(s["dispatch_id"] != did and s["state"] == "sent"
               for s in states.values())


def test_classify_aborted_ignores_steer_after_tail():
    did = "d" * 16
    msgs = [_msg("user", f"[pi-dispatch] id:{did} type:review-fix", ts=NOW - 7200),
            _msg("assistant", "working", ts=NOW - 3600, stopReason="aborted",
                 entryId="e-tail"),
            _msg("user", f"[pi-dispatch-steer] id:{'s' * 16} project:demo-app "
                         "hash:abc123456789\nbody", ts=NOW - 3500)]
    d = pd.classify_dispatch(_state(), msgs, _idle_status(NOW - 600), NOW)
    assert d["action"] == "abandoned"
    assert d["reason_code"] == "aborted"
    assert d["evidence"]["user_after_tail"] is False


def test_steer_refuses_unverifiable_expected_model(env):
    reg = json.loads((env["tmp"] / "registry.json").read_text())
    reg["projects"]["demo-app"]["expected_model"] = "provider-a/model-x"
    (env["tmp"] / "registry.json").write_text(json.dumps(reg), encoding="utf-8")
    env["fake"].statuses.pop("sess-1")
    assert pd.main(send_args(env["body"]) + ["--steer"]) == 3
    assert env["fake"].apply_count == 0


def test_dry_run_hash_check_distinguishes_mode(env, capsys):
    assert pd.main(send_args(env["body"]) + ["--steer"]) == 0
    capsys.readouterr()
    assert pd.main(send_args(env["body"]) + ["--dry-run"]) == 0
    out = capsys.readouterr().out
    assert "session-message hash check: no duplicate" in out


def test_steer_unreachable_returns_exit_7_without_queue(env, monkeypatch):
    def boom(method, path, body=None):
        raise OSError("connection refused")

    monkeypatch.setattr(pd, "call", boom)
    assert pd.main(send_args(env["body"]) + ["--steer"]) == 7
    assert env["fake"].apply_count == 0
    qdir = env["tmp"] / "queue"
    assert not list(qdir.glob("*.json")) if qdir.exists() else True


def test_normal_send_ignores_steer_hash_in_assistant_text(env):
    body_text = env["body"].read_text(encoding="utf-8")
    content_hash = pd.compute_content_hash("demo-app", "abc1234", body_text)
    assert pd.main(send_args(env["body"]) + ["--steer"]) == 0
    env["fake"].messages["sess-1"].append(
        _msg("assistant", f"quoted [pi-dispatch-steer] hash:{content_hash[:12]}"))
    assert pd.main(send_args(env["body"])) == 0
    assert env["fake"].apply_count == 2
    states = pd.derive_states(pd.read_ledger())
    assert sorted(s["state"] for s in states.values()) == ["sent", "steered"]


def test_parse_report_closing_marker():
    did = "0123456789abcdef"
    text = (f"[pi-dispatch-report] id:{did}\nstatus: done\n"
            "commits: abc\ntests: ok\ndecisions: none\n"
            "unresolved: none\n[pi-dispatch-report]")
    rep = pd.parse_report(text, did)
    assert rep["status"] == "done" and rep["commits"] == "abc"


def test_parse_report_closing_marker_carrying_id():
    did = "0123456789abcdef"
    text = (f"[pi-dispatch-report] id:{did}\nstatus: done\n"
            "commits: abc\ntests: ok\ndecisions: none\n"
            f"unresolved: none\n[pi-dispatch-report] id:{did}")
    rep = pd.parse_report(text, did)
    assert rep["status"] == "done" and rep["commits"] == "abc"


def test_parse_report_literal_newlines():
    did = "0123456789abcdef"
    text = (f"[pi-dispatch-report] id:{did}\\nstatus: done\\n"
            "commits: abc\\ntests: ok\\ndecisions: none\\n"
            "unresolved: none")
    rep = pd.parse_report(text, did)
    assert rep["status"] == "done" and rep["commits"] == "abc"


# ---------------------------------------------------------------- review fixes 4
def test_parse_report_last_valid_block_wins():
    did = "0123456789abcdef"
    text = (f"[pi-dispatch-report] id:{did}\nstatus: done\n"
            "commits: first\ntests: ok\n\n"
            f"[pi-dispatch-report] id:{did}\nstatus: blocked\n"
            "commits: second\ntests: ok\n")
    rep = pd.parse_report(text, did)
    assert rep["status"] == "blocked"
    assert rep["commits"] == "second"


def test_parse_report_does_not_borrow_next_block_id():
    did = "0123456789abcdef"
    text = ("[pi-dispatch-report]\nstatus: done\ncommits: first\ntests: ok\n"
            f"[pi-dispatch-report] id:{did}\nstatus: blocked\n"
            "commits: second\ntests: ok\n")
    rep = pd.parse_report(text, did)
    assert rep["status"] == "blocked"
    assert rep["commits"] == "second"
    invalid_next = ("[pi-dispatch-report]\nstatus: done\ncommits: first\n"
                    f"[pi-dispatch-report] id:{did}\n"
                    "status: done | partial | blocked\n")
    assert pd.parse_report(invalid_next, did) is None


def test_parse_report_template_quote_before_real_report():
    did = "0123456789abcdef"
    text = (f"[pi-dispatch-report] id:{did}\n"
            "status: done | partial | blocked\n"
            "commits: <sha, ...> | none\n"
            f"[pi-dispatch-report] id:{did}\nstatus: completed\n"
            "commits: abc\ntests: ok\n")
    rep = pd.parse_report(text, did)
    assert rep["status"] == "done" and rep["commits"] == "abc"


def test_parse_report_id_before_marker_and_beyond_80_chars():
    did = "0123456789abcdef"
    before = (f"Report id:{did}\n[pi-dispatch-report]\nstatus: done\n"
              "commits: abc\n")
    rep = pd.parse_report(before, did)
    assert rep["status"] == "done" and rep["commits"] == "abc"
    long_commits = "x" * 120
    after = (f"[pi-dispatch-report]\nstatus: done\ncommits: {long_commits}\n"
             f"id:{did}\ntests: ok\n")
    rep = pd.parse_report(after, did)
    assert rep["status"] == "done" and rep["commits"] == long_commits
    assert rep["tests"] == "ok"


def test_parse_report_marker_mention_in_field_does_not_drop_fields():
    did = "0123456789abcdef"
    text = (f"[pi-dispatch-report] id:{did}\nstatus: done\n"
            "unresolved: quoted [pi-dispatch-report] marker mention\n"
            "commits: abc\ntests: ok\n")
    rep = pd.parse_report(text, did)
    assert rep["status"] == "done"
    assert "[pi-dispatch-report]" in rep["unresolved"]
    assert rep["commits"] == "abc" and rep["tests"] == "ok"
    text2 = (f"[pi-dispatch-report] id:{did}\nstatus: done\n"
             "unresolved: first\n"
             "[pi-dispatch-report] mention inside a value\n"
             "commits: abc\n")
    rep2 = pd.parse_report(text2, did)
    assert rep2["status"] == "done"
    assert rep2["unresolved"] == "first"
    assert rep2["commits"] == "abc"


def test_parse_report_status_on_marker_line():
    did = "0123456789abcdef"
    rep = pd.parse_report(f"[pi-dispatch-report] status: done id:{did}\n", did)
    assert rep["status"] == "done"
    old_inline = pd.parse_report(
        f"[pi-dispatch-report] id:{did} status: done commits: abc\n", did)
    assert old_inline["status"] == "done"
    assert old_inline["commits"] == "abc"
    rep2 = pd.parse_report(
        f"[pi-dispatch-report] id:{did}\nstatus: done\n"
        "unresolved: check tests: failing\n", did)
    assert rep2["status"] == "done"
    assert rep2["unresolved"] == "check tests: failing"
    rep3 = pd.parse_report(
        f"[pi-dispatch-report] id:{did} unresolved: check tests: failing\n"
        "status: done\n", did)
    assert rep3["status"] == "done"
    assert rep3["unresolved"] == "check tests: failing"


def test_parse_report_literal_newline_in_field_values_preserved():
    did = "0123456789abcdef"
    text = (f"[pi-dispatch-report] id:{did}\nstatus: done\n"
            "commits: abc\n"
            "unresolved: quoted \\nstatus: blocked and C:\\new\\file\n")
    rep = pd.parse_report(text, did)
    assert rep["status"] == "done"
    assert "\\nstatus: blocked" in rep["unresolved"]
    assert "C:\\new\\file" in rep["unresolved"]
    no_status = (f"[pi-dispatch-report] id:{did}\n"
                 "unresolved: quoted \\nstatus: done\ncommits: abc\n")
    assert pd.parse_report(no_status, did) is None


def test_watch_settles_queue_lost_queued_dispatch(env, capsys):
    did = "q" * 16
    pd.append_ledger(did, "demo-app", "sess-1", "queued",
                     {"content_hash": "h" * 64, "base": "b",
                      "type": "review-fix"})
    assert pd.main(["watch"]) == 0
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "abandoned"
    assert pd.read_ledger()[-1]["detail"]["reason_code"] == "queue-lost"
    out = capsys.readouterr().out
    line = [l for l in out.splitlines() if l.startswith("{")][-1]
    data = json.loads(line)
    assert any(t["dispatch_id"] == did and t["state"] == "abandoned"
               for t in data["transitions"])


def test_watch_statuses_failure_recorded_and_nonzero(env, monkeypatch, capsys):
    def fail():
        raise RuntimeError("statuses down")

    monkeypatch.setattr(pd, "fetch_statuses", fail)
    assert pd.main(["watch"]) == 1
    out = capsys.readouterr().out
    line = [l for l in out.splitlines() if l.startswith("{")][-1]
    data = json.loads(line)
    assert any(e["stage"] == "statuses" for e in data["errors"])


def test_watch_ledger_failure_returns_nonzero(env, capsys):
    (env["tmp"] / "ledger.jsonl").write_text("not json\n", encoding="utf-8")
    assert pd.main(["watch"]) == 1
    out = capsys.readouterr().out
    line = [l for l in out.splitlines() if l.startswith("{")][-1]
    data = json.loads(line)
    assert "error" in data


def test_manual_flush_waits_for_flush_lock(env):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(send_args(env["body"])) == 4
    env["fake"].set_idle("sess-1")
    lock_path = pd.locks_dir() / "flush.lock"
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    lf = open(lock_path, "a+")
    fcntl.flock(lf, fcntl.LOCK_EX)
    result = []
    thread = threading.Thread(target=lambda: result.append(pd.main(["flush"])))
    thread.start()
    time.sleep(0.2)
    assert env["fake"].apply_count == 0
    assert thread.is_alive()
    fcntl.flock(lf, fcntl.LOCK_UN)
    lf.close()
    thread.join(timeout=5)
    assert not thread.is_alive()
    assert result == [0]
    assert env["fake"].apply_count == 1


# ---------------------------------------------------------------- review fixes 5
def test_parse_report_prev_line_id_does_not_leak_to_next_block():
    did = "0123456789abcdef"
    text = (f"[pi-dispatch-report] id:{did}\n"
            "status: done | partial | blocked\n"
            "commits: <sha, ...> | none\n"
            f"id:{did}\n"
            "[pi-dispatch-report]\nstatus: done\ncommits: second\n")
    assert pd.parse_report(text, did) is None


def test_parse_report_distant_id_does_not_validate_idless_block():
    did = "0123456789abcdef"
    text = (f"Instructions quote id:{did}\n"
            + "context line\n" * 20
            + "[pi-dispatch-report]\nstatus: done\ncommits: x\n")
    assert pd.parse_report(text, did) is None


def test_parse_report_closing_suffix_ends_block():
    did = "0123456789abcdef"
    text = (f"[pi-dispatch-report] id:{did}\nstatus: done\ncommits: abc\n"
            "[pi-dispatch-report] end\n"
            "Some prose\nstatus: blocked\n")
    rep = pd.parse_report(text, did)
    assert rep["status"] == "done" and rep["commits"] == "abc"


def test_parse_report_closing_marker_id_belongs_to_previous_block():
    did = "0123456789abcdef"
    text = ("[pi-dispatch-report]\nstatus: done\ncommits: abc\n"
            f"[pi-dispatch-report] id:{did}\n")
    rep = pd.parse_report(text, did)
    assert rep["status"] == "done" and rep["commits"] == "abc"


def test_parse_report_marker_line_then_literal_newline_line():
    did = "0123456789abcdef"
    text = (f"[pi-dispatch-report] id:{did}\n"
            "status: done\\ncommits: abc\\ntests: ok")
    rep = pd.parse_report(text, did)
    assert rep["status"] == "done" and rep["commits"] == "abc"


def test_parse_report_inline_literal_newline_value_not_fieldized():
    did = "0123456789abcdef"
    text = (f"[pi-dispatch-report] id:{did} "
            "unresolved: quoted \\nstatus: blocked\n")
    assert pd.parse_report(text, did) is None


def test_parse_report_inline_status_with_id_and_value_with_colons():
    did = "0123456789abcdef"
    rep = pd.parse_report(f"[pi-dispatch-report] status: done id:{did}\n", did)
    assert rep["status"] == "done"
    rep2 = pd.parse_report(
        f"[pi-dispatch-report] id:{did} unresolved: check tests: failing\n"
        "status: done\n", did)
    assert rep2["status"] == "done"
    assert rep2["unresolved"] == "check tests: failing"


def test_parse_report_id_boundaries():
    did = "0123456789abcdef"
    prefixed = (f"[pi-dispatch-report] valid:{did}\n"
                "status: done\ncommits: abc\n")
    assert pd.parse_report(prefixed, did) is None
    longer = (f"[pi-dispatch-report] id:{did}0\n"
              "status: done\ncommits: abc\n")
    assert pd.parse_report(longer, did) is None


def test_classify_no_report_keeps_new_user_after_tail():
    did = "d" * 16
    msgs = [_msg("user", f"[pi-dispatch] id:{did} type:review-fix", ts=NOW - 7200),
            _msg("assistant", "working", ts=NOW - 7000, stopReason="stop",
                 entryId="e-tail"),
            _msg("user", "new instruction", ts=NOW - 600)]
    d = pd.classify_dispatch(_state(state_ts=NOW - 7200), msgs,
                             _idle_status(NOW - 7200), NOW)
    assert d["action"] != "abandoned"
    assert d["reason_code"] is None


def test_flush_skips_dispatch_terminalized_during_preflight(env, monkeypatch):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(send_args(env["body"])) == 4
    did = _sent_dispatch_id(env)
    env["fake"].set_idle("sess-1")
    qfile = env["tmp"] / "queue" / f"{did}.json"
    assert qfile.exists()
    real_preflight = pd.preflight
    fired = []

    def racing_preflight(project_key, proj, states, *a, **kw):
        res = real_preflight(project_key, proj, states, *a, **kw)
        if not fired:
            fired.append(1)
            pd.append_ledger(did, "demo-app", "sess-1", "abandoned",
                             {"reason_code": "queue-lost"})
            qfile.unlink()
        return res

    monkeypatch.setattr(pd, "preflight", racing_preflight)
    assert pd.main(["flush"]) == 0
    assert env["fake"].apply_count == 0
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "abandoned"
    assert not qfile.exists()


def test_watch_rejects_empty_on_terminal(env, capsys):
    assert pd.main(["watch", "--on-terminal", ""]) == 6
    assert "must not be empty" in capsys.readouterr().err


# ---------------------------------------------------------------- review fixes 6
def test_classify_user_after_tail_old_is_abandoned():
    did = "d" * 16
    msgs = [_msg("user", f"[pi-dispatch] id:{did} type:review-fix", ts=NOW - 1e7),
            _msg("assistant", "working", ts=NOW - 1e7 + 1, stopReason="stop",
                 entryId="e-tail"),
            _msg("user", "new instruction", ts=NOW - 1e7 + 2)]
    d = pd.classify_dispatch(_state(state_ts=NOW - 1e7), msgs,
                             _idle_status(NOW - 1e7), NOW)
    assert d["action"] == "abandoned"
    assert d["reason_code"] == "no-report"


def test_classify_goal_injection_after_tail_consistent():
    did = "d" * 16
    gid = "123e4567-e89b-12d3-a456-426614174010"
    msgs = [_msg("user", f"[pi-dispatch] id:{did} type:review-fix", ts=NOW - 7200),
            _msg("assistant", "working", ts=NOW - 3600, stopReason="aborted",
                 entryId="e-tail"),
            _msg("user", GOAL_INJECTION.format(did=did, gid=gid), ts=NOW - 3500)]
    d = pd.classify_dispatch(_state(), msgs, _idle_status(NOW - 600), NOW)
    assert d["action"] != "abandoned"
    assert d["evidence"]["user_after_tail"] is False
    assert d["evidence"]["later_user_turn"] is False


def test_parse_report_literal_status_not_first():
    did = "0123456789abcdef"
    text = (f"[pi-dispatch-report] id:{did}\\ncommits: abc\\n"
            "status: done\\ntests: ok")
    rep = pd.parse_report(text, did)
    assert rep["status"] == "done" and rep["commits"] == "abc"


def test_parse_report_word_suffix_opening_marker():
    did = "0123456789abcdef"
    text = (f"[pi-dispatch-report] id:{did} report\n"
            "status: done\ncommits: abc\n")
    rep = pd.parse_report(text, did)
    assert rep["status"] == "done" and rep["commits"] == "abc"


def test_parse_report_id_boundary_rejects_hyphen_suffix():
    did = "0123456789abcdef"
    text = (f"[pi-dispatch-report] id:{did}-0\\n"
            "status: done\\ncommits: abc\\n")
    assert pd.parse_report(text, did) is None


def test_parse_report_field_value_id_does_not_validate_block():
    did = "0123456789abcdef"
    text = ("[pi-dispatch-report]\\nstatus: done\\n"
            f"commits: see id:{did}\\n")
    assert pd.parse_report(text, did) is None


def test_parse_report_literal_value_and_closing_prose_preserved():
    did = "0123456789abcdef"
    text = (f"[pi-dispatch-report] id:{did}\\nstatus: done\\ncommits: abc\\n"
            "unresolved: quoted \\nstatus: blocked\\ntests: ok")
    rep = pd.parse_report(text, did)
    assert rep["status"] == "done" and rep["commits"] == "abc"
    assert "\\nstatus: blocked" in rep["unresolved"]
    text2 = (f"[pi-dispatch-report] id:{did}\\nstatus: done\\ncommits: abc\\n"
             "[pi-dispatch-report] end\\nprose\\nstatus: blocked")
    rep2 = pd.parse_report(text2, did)
    assert rep2["status"] == "done" and rep2["commits"] == "abc"


def test_reconcile_no_refetch_no_abandon(env, monkeypatch):
    did = _seed_sent(env)
    env["fake"].messages["sess-1"] = _dispatch_msgs(did=did)
    env["fake"].statuses["sess-1"] = _idle_status()

    def boom():
        raise AssertionError("fetch_statuses must not be called")

    monkeypatch.setattr(pd, "fetch_statuses", boom)
    st = pd.derive_states(pd.read_ledger())[did]
    cur, note = pd.reconcile_dispatch(
        st, {"session": "sess-1", "cwd": "/home/user/projects/demo-app"},
        "watch", statuses=None, refetch_statuses=False,
        allow_abandonment=False)
    assert cur == "sent"
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "sent"


def test_flush_cancel_during_apply_not_overwritten(env, monkeypatch):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(send_args(env["body"])) == 4
    did = _sent_dispatch_id(env)
    env["fake"].set_idle("sess-1")
    called = []

    def racing_apply(session, cwd, text, streaming_behavior=None):
        called.append(1)
        pd.append_ledger(did, "demo-app", "sess-1", "cancelled", {})
        return "applied"

    monkeypatch.setattr(pd, "apply_message", racing_apply)
    assert pd.main(["flush"]) == 0
    assert called == [1]
    events = [e["event"] for e in pd.read_ledger()
              if e["dispatch_id"] == did]
    assert events[-1] == "cancelled"
    assert "sent" not in events
    assert not list((env["tmp"] / "queue").glob("*.json"))


def test_flush_skips_queue_file_removed_after_glob(env, monkeypatch):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(send_args(env["body"])) == 4
    other = env["tmp"] / "body2.md"
    other.write_text("Body of a different finding F-2.", encoding="utf-8")
    assert pd.main(send_args(other)) == 4
    env["fake"].set_idle("sess-1")
    real_qdir = pd.queue_dir()

    class FlakyQueueDir:
        def glob(self, pattern):
            files = sorted(real_qdir.glob(pattern))
            if pattern == "*.json" and files:
                files[0].unlink()
            return files

        def exists(self):
            return True

        def mkdir(self, *a, **kw):
            return real_qdir.mkdir(*a, **kw)

        def __truediv__(self, other):
            return real_qdir / other

    monkeypatch.setattr(pd, "queue_dir", lambda: FlakyQueueDir())
    assert pd.main(["flush"]) == 0
    assert env["fake"].apply_count == 1


# ---------------------------------------------------------------- review fixes 7
def test_parse_report_prose_prefixed_literal_newlines():
    did = "0123456789abcdef"
    text = (f"Goal complete: [pi-dispatch-report] id:{did}\\n"
            "status: done\\ncommits: abc")
    rep = pd.parse_report(text, did)
    assert rep["status"] == "done" and rep["commits"] == "abc"
    quoted = (f"> [pi-dispatch-report] id:{did}\\n"
              "status: done\\ncommits: abc")
    rep2 = pd.parse_report(quoted, did)
    assert rep2["status"] == "done" and rep2["commits"] == "abc"


def test_parse_report_closing_status_word_and_opening_label():
    did = "0123456789abcdef"
    text = (f"[pi-dispatch-report] id:{did}\nstatus: done\ncommits: abc\n"
            f"[pi-dispatch-report] id:{did} done\nSome prose\n"
            "status: blocked\n")
    rep = pd.parse_report(text, did)
    assert rep["status"] == "done" and rep["commits"] == "abc"
    direct = (f"[pi-dispatch-report] id:{did}\nstatus: done\ncommits: abc\n"
              f"[pi-dispatch-report] id:{did} done\nstatus: blocked\n")
    rep_direct = pd.parse_report(direct, did)
    assert rep_direct["status"] == "done"
    opening = (f"[pi-dispatch-report] id:{did} end\n"
               "status: done\ncommits: abc\n")
    rep2 = pd.parse_report(opening, did)
    assert rep2["status"] == "done" and rep2["commits"] == "abc"


def test_parse_report_id_less_block_rejects_field_prose_and_bullets():
    did = "0123456789abcdef"
    inline_field = (f"[pi-dispatch-report] unresolved: see id:{did}\n"
                    "status: done\n")
    assert pd.parse_report(inline_field, did) is None
    for extra in [f"see id:{did}", f"- id:{did}", f"> id:{did}",
                  f"STATUS: {did}"]:
        text = f"[pi-dispatch-report]\nstatus: done\n{extra}\n"
        assert pd.parse_report(text, did) is None, extra


def test_parse_report_id_suffix_and_double_id_inline():
    did = "0123456789abcdef"
    for suffix in [".0", "/0", ":0"]:
        text = (f"[pi-dispatch-report] id:{did}{suffix}\n"
                "status: done\ncommits: abc\n")
        assert pd.parse_report(text, did) is None, suffix
    double = (f"[pi-dispatch-report] id:{did} id:{did} status: done\n"
              "commits: abc\n")
    rep = pd.parse_report(double, did)
    assert rep["status"] == "done" and rep["commits"] == "abc"


@pytest.mark.parametrize("bad", [10 ** 400, float("inf"), float("nan")])
def test_parse_ts_rejects_overflow_and_nonfinite(bad):
    assert pd.parse_ts(bad) is None


def test_classify_survives_huge_and_infinite_timestamps():
    did = "d" * 16
    msgs = [_msg("user", f"[pi-dispatch] id:{did} type:review-fix",
                 ts=NOW - 7200),
            _msg("assistant", "working", ts=NOW - 3600, stopReason="stop")]
    msgs[1]["timestamp"] = 10 ** 400
    status = _idle_status(NOW - 600)
    status["lastActivityAt"] = 10 ** 400
    d = pd.classify_dispatch(_state(), msgs, status, NOW)
    assert d["action"] in ("warn", "keep", "abandoned")


def test_collect_does_not_refetch_statuses_on_failure(env, monkeypatch):
    did1 = _seed_sent(env, did="a" * 16)
    did2 = _seed_sent(env, did="b" * 16)
    env["fake"].messages["sess-1"] = _dispatch_msgs(did=did1)
    calls = []

    def fail():
        calls.append(1)
        raise RuntimeError("statuses down")

    monkeypatch.setattr(pd, "fetch_statuses", fail)
    assert pd.main(["collect"]) == 0
    assert len(calls) == 1
    states = pd.derive_states(pd.read_ledger())
    assert states[did1]["state"] == "sent"
    assert states[did2]["state"] == "sent"


def test_collect_and_flush_survive_malformed_activity(env, capsys):
    did = _seed_sent(env)
    env["fake"].messages["sess-1"] = _dispatch_msgs(did=did)
    env["fake"].statuses["sess-1"] = {
        "sessionId": "sess-1", "isStreaming": False, "activity": "oops"}
    assert pd.main(["collect"]) == 0
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "sent"
    capsys.readouterr()
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(send_args(env["body"], )) == 4
    env["fake"].set_idle("sess-1")
    env["fake"].statuses["sess-1"] = {
        "sessionId": "sess-1", "isStreaming": False, "activity": "oops"}
    assert pd.main(["flush"]) == 0
    out = capsys.readouterr().out
    assert "malformed" in out
    assert env["fake"].apply_count == 0


def test_classify_missing_timestamp_after_tail_warns():
    did = "d" * 16
    msgs = [_msg("user", f"[pi-dispatch] id:{did} type:review-fix", ts=NOW - 7200),
            _msg("assistant", "working", ts=NOW - 7000, stopReason="stop",
                 entryId="e-tail"),
            _msg("user", "new instruction")]
    d = pd.classify_dispatch(_state(state_ts=NOW - 1e7), msgs,
                             _idle_status(NOW - 1e7), NOW)
    assert d["action"] == "warn"
    assert d["reason_code"] is None


@pytest.mark.parametrize("poison", ["corrupt", "missing_project", "missing_package"])
def test_flush_isolates_poison_queue_entry(env, poison):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(send_args(env["body"])) == 4
    env["fake"].set_idle("sess-1")
    qdir = env["tmp"] / "queue"
    pfile = qdir / "0000000000000000.json"
    if poison == "corrupt":
        pfile.write_text("{not json", encoding="utf-8")
    elif poison == "missing_project":
        pfile.write_text(json.dumps({
            "dispatch_id": "0" * 16, "type": "review-fix", "base": "b",
            "content_hash": "h" * 64,
            "package_file": str(env["tmp"] / "packages" / "x.txt"),
            "extra": {}}), encoding="utf-8")
    else:
        pd.append_ledger("0" * 16, "demo-app", "sess-1", "queued",
                         {"content_hash": "h" * 64, "base": "b",
                          "type": "review-fix"})
        pfile.write_text(json.dumps({
            "dispatch_id": "0" * 16, "project": "demo-app",
            "session": "sess-1", "type": "review-fix", "base": "b",
            "content_hash": "h" * 64,
            "package_file": str(env["tmp"] / "missing-package.txt"),
            "extra": {}}), encoding="utf-8")
    assert pd.main(["flush"]) == 1
    assert env["fake"].apply_count == 1
    states = pd.derive_states(pd.read_ledger())
    assert any(s["state"] == "sent" and s["dispatch_id"] != "0" * 16
               for s in states.values())


# ---------------------------------------------------------------- review fixes 8
@pytest.mark.parametrize("extra", ["oops", ["mode"], 123, True])
def test_flush_isolates_non_dict_extra_queue_entry(env, extra):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(send_args(env["body"])) == 4
    env["fake"].set_idle("sess-1")
    qdir = env["tmp"] / "queue"
    pfile = qdir / "0000000000000000.json"
    pfile.write_text(json.dumps({
        "dispatch_id": "0" * 16, "project": "demo-app",
        "session": "sess-1", "type": "review-fix", "base": "b",
        "content_hash": "h" * 64,
        "package_file": str(env["tmp"] / "packages" / "x.txt"),
        "extra": extra}), encoding="utf-8")
    assert pd.main(["flush"]) == 1
    assert env["fake"].apply_count == 1


def test_deliver_rejects_non_dict_extra_before_apply(env, monkeypatch):
    called = []

    def fake_apply(*a, **kw):
        called.append(1)
        return "applied"

    monkeypatch.setattr(pd, "apply_message", fake_apply)
    proj = {"session": "sess-1", "cwd": "/home/user/projects/demo-app"}
    with pytest.raises(ValueError):
        pd.deliver("d" * 16, "demo-app", proj, "review-fix", "b",
                   "h" * 64, "text", extra="oops")
    assert called == []


def test_fetch_statuses_rejects_poison_entries(env):
    idle = _idle_status()
    monkeypatch_call = env["fake"].__call__
    current = {"statuses": ["oops", {"activity": {}},
                            {"sessionId": 5}, idle]}

    def wrapped(method, path, body=None):
        if path.endswith("/sessions/statuses"):
            return current
        return monkeypatch_call(method, path, body)

    orig_call = pd.call
    pd.call = wrapped
    try:
        with pytest.raises(ValueError):
            pd.fetch_statuses()
        for bad in [
                {"sessionId": "sess-1", "activity": "oops",
                 "isStreaming": False},
                {"sessionId": "sess-1", "isStreaming": "false",
                 "activity": {}},
                {"sessionId": "sess-1", "isStreaming": False,
                 "activity": {"phase": ["x"]}},
                {"sessionId": "sess-1", "activity": {}},
                {"sessionId": "sess-1", "isStreaming": False},
                {"sessionId": "sess-1", "isStreaming": False,
                 "activity": {}},
                {"sessionId": "sess-1", "isStreaming": False,
                 "activity": {}, "isCompacting": "false"},
                {"sessionId": "sess-1", "isStreaming": False,
                 "activity": {}, "pendingMessageCount": "0"},
                {"sessionId": "sess-1", "isStreaming": False,
                 "activity": {}, "queuedMessages": {}}]:
            current["statuses"] = [idle, bad]
            with pytest.raises(ValueError):
                pd.fetch_statuses()
        current["statuses"] = [idle, dict(idle)]
        with pytest.raises(ValueError):
            pd.fetch_statuses()
        current["statuses"] = [idle]
        assert list(pd.fetch_statuses()) == ["sess-1"]
        current.pop("statuses")
        with pytest.raises(ValueError):
            pd.fetch_statuses()
    finally:
        pd.call = orig_call


def test_collect_reports_statuses_failure_in_output(env, monkeypatch, capsys):
    _seed_sent(env)

    def fail():
        raise RuntimeError("statuses down")

    monkeypatch.setattr(pd, "fetch_statuses", fail)
    assert pd.main(["collect"]) == 0
    out = capsys.readouterr().out
    assert "statuses unavailable" in out


@pytest.mark.parametrize("suffix", [
    "done", "completed", "ok", "blocked", "partial", "failed", "error",
    "success", "in-progress", "done.", "DONE"])
def test_parse_report_status_suffix_opening_label(suffix):
    did = "0123456789abcdef"
    text = (f"[pi-dispatch-report] id:{did} {suffix}\n"
            "status: done\ncommits: abc\n")
    rep = pd.parse_report(text, did)
    assert rep["status"] == "done" and rep["commits"] == "abc"


def test_parse_report_literal_opening_suffix_labels():
    did = "0123456789abcdef"
    for suffix in ["done", "end"]:
        text = (f"[pi-dispatch-report] id:{did} {suffix}\\n"
                "status: done\\ncommits: abc")
        rep = pd.parse_report(text, did)
        assert rep["status"] == "done" and rep["commits"] == "abc", suffix


def test_parse_report_id_trailing_punctuation():
    did = "0123456789abcdef"
    for punct in [".", ",", ";", ")"]:
        text = (f"[pi-dispatch-report] id:{did}{punct}\n"
                "status: done\ncommits: abc\n")
        rep = pd.parse_report(text, did)
        assert rep["status"] == "done" and rep["commits"] == "abc", punct


def test_classify_far_future_last_activity_does_not_block_abandon():
    did = "d" * 16
    status = _idle_status()
    status["lastActivityAt"] = 1e308
    d = pd.classify_dispatch(_state(), _dispatch_msgs(tail_stop="stop"),
                             status, NOW)
    assert d["action"] == "abandoned"
    assert d["reason_code"] == "no-report"


def test_collect_skips_poison_ledger_lines(env):
    did = _seed_sent(env)
    env["fake"].messages["sess-1"] = _dispatch_msgs(did=did)
    env["fake"].statuses["sess-1"] = _idle_status()
    path = env["tmp"] / "ledger.jsonl"
    existing = path.read_text(encoding="utf-8")
    path.write_text("not json\n\"oops\"\n"
                    '{"dispatch_id": "x", "ts": "t"}\n' + existing,
                    encoding="utf-8")
    assert pd.main(["collect"]) == 1
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "sent"


def test_flush_holds_malformed_model_without_unreachable(env, monkeypatch):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(send_args(env["body"])) == 4
    env["fake"].set_idle("sess-1")
    reg = json.loads((env["tmp"] / "registry.json").read_text())
    reg["projects"]["demo-app"]["expected_model"] = "provider-a/model-x"
    (env["tmp"] / "registry.json").write_text(json.dumps(reg), encoding="utf-8")
    env["fake"].statuses["sess-1"]["model"] = "oops"
    assert pd.main(["flush"]) == 0
    assert env["fake"].apply_count == 0


# ---------------------------------------------------------------- review fixes 9
@pytest.mark.parametrize("response", [
    {"statuses": ["oops", _idle_status()]},
    {"statuses": [{"sessionId": 5}, _idle_status()]},
    {"statuses": [{"sessionId": "sess-1", "activity": {}}]},
    {"statuses": [{"sessionId": "sess-1", "isStreaming": False}]},
    {},
])
def test_collect_poison_statuses_defers_abandonment(env, monkeypatch, capsys, response):
    did = _seed_sent(env)
    env["fake"].messages["sess-1"] = _dispatch_msgs(did=did)
    env["fake"].statuses["sess-1"] = _idle_status()
    real_call = env["fake"].__call__

    def wrapped(method, path, body=None):
        if path.endswith("/sessions/statuses"):
            return response
        return real_call(method, path, body)

    monkeypatch.setattr(pd, "call", wrapped)
    assert pd.main(["collect"]) == 0
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "sent"
    out = capsys.readouterr().out
    assert "statuses unavailable" in out


def test_collect_skips_poison_detail_and_unknown_event(env):
    did = _seed_sent(env)
    env["fake"].messages["sess-1"] = _dispatch_msgs(did=did)
    env["fake"].statuses["sess-1"] = _idle_status()
    path = env["tmp"] / "ledger.jsonl"
    existing = path.read_text(encoding="utf-8")
    poison = (
        '{"dispatch_id": "x", "event": "sent", "detail": 123}\n'
        '{"dispatch_id": "y", "event": "sent", "detail": ["content_hash"]}\n'
        '{"dispatch_id": "z", "event": "bogus", "detail": {}}\n')
    path.write_text(poison + existing, encoding="utf-8")
    assert pd.main(["collect"]) == 1
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "sent"


def test_parse_report_many_suffix_blocks_linear():
    did = "0123456789abcdef"
    blocks = "".join(
        f"[pi-dispatch-report] id:{did} done\nstatus: done\ncommits: c{i}\n\n"
        for i in range(100))
    start = time.monotonic()
    rep = pd.parse_report(blocks, did)
    elapsed = time.monotonic() - start
    assert rep["status"] == "done"
    assert rep["commits"] == "c0"
    assert elapsed < 2.0


def test_parse_report_prior_block_prevents_suffix_overwrite():
    did = "0123456789abcdef"
    text = (f"[pi-dispatch-report] id:{did}\nstatus: done\ncommits: first\n"
            f"[pi-dispatch-report] id:{did} done\nstatus: blocked\n"
            "commits: second\n")
    rep = pd.parse_report(text, did)
    assert rep["status"] == "done" and rep["commits"] == "first"


def test_parse_report_id_header_inside_block_before_fields():
    did = "0123456789abcdef"
    text = f"[pi-dispatch-report]\nid:{did}\nstatus: done\ncommits: abc\n"
    rep = pd.parse_report(text, did)
    assert rep["status"] == "done" and rep["commits"] == "abc"


def test_flush_rejects_package_path_outside_packages_and_bad_id(env, capsys):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(send_args(env["body"])) == 4
    env["fake"].set_idle("sess-1")
    qdir = env["tmp"] / "queue"
    outside = env["tmp"] / "outside-secret.txt"
    outside.write_text("SECRET-OUTSIDE-CONTENT", encoding="utf-8")
    for did, pkg in [("0" * 16, outside), ("../escape", outside)]:
        pfile = qdir / f"{'0' if did.startswith('0') else 'e' * 16}.json"
        pfile.write_text(json.dumps({
            "dispatch_id": did, "project": "demo-app",
            "session": "sess-1", "type": "review-fix", "base": "b",
            "content_hash": "h" * 64, "package_file": str(pkg),
            "extra": {}}), encoding="utf-8")
    assert pd.main(["flush"]) == 1
    assert env["fake"].apply_count == 1
    all_text = "\n".join(pd.message_text(m)
                         for m in env["fake"].messages["sess-1"])
    assert "SECRET-OUTSIDE-CONTENT" not in all_text
    assert not (env["tmp"] / "escape.txt").exists()
    assert "skipped" in capsys.readouterr().out


def test_deliver_rejects_unsafe_dispatch_id_before_apply(env, monkeypatch):
    called = []

    def fake_apply(*a, **kw):
        called.append(1)
        return "applied"

    monkeypatch.setattr(pd, "apply_message", fake_apply)
    proj = {"session": "sess-1", "cwd": "/home/user/projects/demo-app"}
    with pytest.raises(ValueError):
        pd.deliver("../escape", "demo-app", proj, "review-fix", "b",
                   "h" * 64, "text")
    assert called == []


def test_flush_extra_cannot_override_core_ledger_detail(env):
    did = "a" * 16
    pd.queue_package(
        did, "demo-app", {"session": "sess-1"}, "review-fix",
        "base-good", "c" * 64,
        pd.build_package(did, "review-fix", "demo-app", "base-good",
                         "c" * 64, "body"),
        "max_active",
        {"content_hash": "evil", "base": "evil",
         "type": "evil", "mode": "steer"})
    assert pd.main(["flush"]) == 0
    events = [e for e in pd.read_ledger() if e["dispatch_id"] == did]
    assert events[-1]["event"] == "sent"
    for ev in events:
        assert ev["detail"]["content_hash"] == "c" * 64
        assert ev["detail"]["base"] == "base-good"
        assert ev["detail"]["type"] == "review-fix"
    assert "mode" not in events[-1]["detail"]


def test_flush_skips_bad_base_content_hash_types(env):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(send_args(env["body"])) == 4
    env["fake"].set_idle("sess-1")
    qdir = env["tmp"] / "queue"
    pfile = qdir / "0000000000000000.json"
    pfile.write_text(json.dumps({
        "dispatch_id": "0" * 16, "project": "demo-app",
        "session": "sess-1", "type": "review-fix", "base": 123,
        "content_hash": ["x"], "package_file": str(qdir / "unused"),
        "extra": {}}), encoding="utf-8")
    assert pd.main(["flush"]) == 1
    assert env["fake"].apply_count == 1


@pytest.mark.parametrize("payload", [
    "[]", '{"sess-1": "x"}', '{"sess-1": null}', "not json"])
def test_flush_survives_poison_seq_state(env, payload):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(send_args(env["body"])) == 4
    env["fake"].set_idle("sess-1")
    state_dir = env["tmp"] / "state"
    state_dir.mkdir(parents=True, exist_ok=True)
    (state_dir / "seq.json").write_text(payload, encoding="utf-8")
    assert pd.main(["flush"]) == 0
    assert env["fake"].apply_count == 1


def test_watch_does_not_block_on_flush_lock(env):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(send_args(env["body"])) == 4
    env["fake"].set_idle("sess-1")
    lock_path = pd.locks_dir() / "flush.lock"
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    lf = open(lock_path, "a+")
    fcntl.flock(lf, fcntl.LOCK_EX)
    result = []
    thread = threading.Thread(target=lambda: result.append(pd.main(["watch"])))
    try:
        thread.start()
        thread.join(timeout=2)
        assert not thread.is_alive()
        assert result == [1]
    finally:
        fcntl.flock(lf, fcntl.LOCK_UN)
        lf.close()


def test_flush_registry_poison_not_reported_as_unreachable(env, capsys):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(send_args(env["body"])) == 4
    env["fake"].set_idle("sess-1")
    reg = json.loads((env["tmp"] / "registry.json").read_text())
    reg["projects"]["demo-app"] = "oops"
    (env["tmp"] / "registry.json").write_text(json.dumps(reg), encoding="utf-8")
    assert pd.main(["flush"]) == 1
    cap = capsys.readouterr()
    combined = cap.out + cap.err
    assert "unreachable" not in combined
    assert "held" in combined


def test_flush_bad_max_active_not_reported_as_unreachable(env, capsys):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(send_args(env["body"])) == 4
    env["fake"].set_idle("sess-1")
    reg = json.loads((env["tmp"] / "registry.json").read_text())
    reg["projects"]["demo-app"]["max_active"] = "many"
    (env["tmp"] / "registry.json").write_text(json.dumps(reg), encoding="utf-8")
    assert pd.main(["flush"]) == 0
    out = capsys.readouterr().out
    assert "unreachable" not in out
    assert "max_active config is malformed" in out


def test_classify_future_user_after_tail_warns_not_abandons():
    did = "d" * 16
    msgs = [_msg("user", f"[pi-dispatch] id:{did} type:review-fix", ts=NOW - 7200),
            _msg("assistant", "working", ts=NOW - 7000, stopReason="stop",
                 entryId="e-tail"),
            _msg("user", "new instruction", ts=NOW + 1e9)]
    msgs[-1]["timestamp"] = 1e308
    d = pd.classify_dispatch(_state(state_ts=NOW - 1e7), msgs,
                             _idle_status(NOW - 1e7), NOW)
    assert d["action"] == "warn"


# ---------------------------------------------------------------- review fixes 10
def test_seq_directory_does_not_cause_double_send(env):
    state_dir = env["tmp"] / "state"
    state_dir.mkdir(parents=True, exist_ok=True)
    (state_dir / "seq.json").mkdir()
    assert pd.main(send_args(env["body"])) == 0
    assert env["fake"].apply_count == 1
    assert pd.main(send_args(env["body"])) == 0
    assert env["fake"].apply_count == 1
    assert pd.derive_states(pd.read_ledger())[_sent_dispatch_id(env)]["state"] == "sent"


def test_concurrent_apply_different_sessions_merges_seq(env, monkeypatch):
    barrier = threading.Barrier(2)

    def fake_call(method, path, body=None):
        if path.endswith("/operations/apply"):
            barrier.wait(timeout=5)
            return {"results": [{"status": "applied"}],
                    "standing": {"appliedThrough": 1}}
        raise AssertionError(f"unexpected call {method} {path}")

    monkeypatch.setattr(pd, "call", fake_call)
    errors = []

    def worker(sid):
        try:
            assert pd.apply_message(sid, "/tmp", "text") == "applied"
        except Exception as e:
            errors.append(e)

    threads = [threading.Thread(target=worker, args=(sid,))
               for sid in ("sess-a", "sess-b")]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=5)
    assert not errors
    seq = pd.load_seq()
    assert seq.get("sess-a") == 1 and seq.get("sess-b") == 1


def test_parse_report_other_id_block_not_claimed_by_inner_id_header():
    did = "0123456789abcdef"
    other = "fedcba9876543210"
    text = (f"[pi-dispatch-report] id:{other}\nid:{did}\n"
            "status: done\ncommits: x\n")
    assert pd.parse_report(text, did) is None
    text2 = (f"[pi-dispatch-report]\nid:{other}\nid:{did}\n"
             "status: done\ncommits: x\n")
    assert pd.parse_report(text2, did) is None


def test_parse_report_literal_id_header_inside_block():
    did = "0123456789abcdef"
    text = (f"[pi-dispatch-report]\\nid:{did}\\n"
            "status: done\\ncommits: abc")
    rep = pd.parse_report(text, did)
    assert rep["status"] == "done" and rep["commits"] == "abc"


def test_parse_report_id_hash_bang_and_dotdot_rejected():
    did = "0123456789abcdef"
    for suffix in ["#note", "!x", "..x"]:
        text = (f"[pi-dispatch-report] id:{did}{suffix}\n"
                "status: done\ncommits: abc\n")
        assert pd.parse_report(text, did) is None, suffix


def test_parse_report_many_other_id_blocks_linear():
    did = "0123456789abcdef"
    text = "".join(
        f"[pi-dispatch-report] id:{i:016x}\nstatus: done\ncommits: c\n"
        for i in range(8000))
    start = time.monotonic()
    rep = pd.parse_report(text, did)
    elapsed = time.monotonic() - start
    assert rep is None
    assert elapsed < 2.0


def test_flush_rejects_symlink_package_outside(env, capsys):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(send_args(env["body"])) == 4
    other = env["tmp"] / "body2.md"
    other.write_text("Body of a different finding F-2.", encoding="utf-8")
    assert pd.main(send_args(other)) == 4
    env["fake"].set_idle("sess-1")
    qdir = env["tmp"] / "queue"
    qfiles = sorted(qdir.glob("*.json"))
    meta = json.loads(qfiles[0].read_text())
    pkg = Path(meta["package_file"])
    outside = env["tmp"] / "outside-secret.txt"
    outside.write_text("SECRET-SYMLINK-CONTENT", encoding="utf-8")
    pkg.unlink()
    pkg.symlink_to(outside)
    assert pd.main(["flush"]) == 1
    assert env["fake"].apply_count == 1
    all_text = "\n".join(pd.message_text(m)
                         for m in env["fake"].messages["sess-1"])
    assert "SECRET-SYMLINK-CONTENT" not in all_text
    assert "held" in capsys.readouterr().err


def test_deliver_rejects_symlink_package_target_before_apply(env, monkeypatch):
    did = "a" * 16
    pkg_dir = pd.packages_dir()
    pkg_dir.mkdir(parents=True, exist_ok=True)
    outside = env["tmp"] / "outside.txt"
    outside.write_text("x", encoding="utf-8")
    (pkg_dir / f"{did}.txt").symlink_to(outside)
    called = []

    def fake_apply(*a, **kw):
        called.append(1)
        return "applied"

    monkeypatch.setattr(pd, "apply_message", fake_apply)
    proj = {"session": "sess-1", "cwd": "/home/user/projects/demo-app"}
    with pytest.raises(ValueError):
        pd.deliver(did, "demo-app", proj, "review-fix", "b",
                   "h" * 64, "text")
    assert called == []


def test_collect_skips_ledger_project_non_string(env):
    did = _seed_sent(env)
    env["fake"].messages["sess-1"] = _dispatch_msgs(did=did)
    env["fake"].statuses["sess-1"] = _idle_status()
    path = env["tmp"] / "ledger.jsonl"
    existing = path.read_text(encoding="utf-8")
    path.write_text(
        '{"dispatch_id": "x", "project": 123, "event": "sent", "detail": {}}\n'
        + existing, encoding="utf-8")
    assert pd.main(["collect"]) == 1
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "sent"


@pytest.mark.parametrize("change,needle", [
    ({"session": "../escape"}, "project session is malformed"),
    ({"cwd": 123}, "project cwd is malformed"),
    ({"max_active": -1}, "max_active config is malformed"),
    ({"max_active": True}, "max_active config is malformed"),
])
def test_flush_registry_runtime_poison_reports_reason(env, capsys, change, needle):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(send_args(env["body"])) == 4
    env["fake"].set_idle("sess-1")
    reg = json.loads((env["tmp"] / "registry.json").read_text())
    reg["projects"]["demo-app"].update(change)
    (env["tmp"] / "registry.json").write_text(json.dumps(reg), encoding="utf-8")
    assert pd.main(["flush"]) == 0
    out = capsys.readouterr().out
    assert "unreachable" not in out
    assert needle in out
    assert env["fake"].apply_count == 0
    assert not (env["tmp"] / "escape.lock").exists()


def test_apply_message_rejects_unsafe_session_before_lock(env):
    with pytest.raises(ValueError):
        pd.apply_message("../escape", "/tmp", "text")
    assert not (env["tmp"] / "escape.lock").exists()


def test_flush_sanitizes_extra_and_rejects_hash_mismatch(env, capsys):
    did = "a" * 16
    content_hash = "a" * 64
    pkg_text = pd.build_package(did, "review-fix", "demo-app", "b",
                                content_hash, "body")
    pkg_path = pd.packages_dir() / f"{did}.txt"
    pkg_path.parent.mkdir(parents=True, exist_ok=True)
    pkg_path.write_text(pkg_text, encoding="utf-8")
    qdir = pd.queue_dir()
    qdir.mkdir(parents=True, exist_ok=True)
    qpath = qdir / f"{did}.json"
    base_meta = {
        "dispatch_id": did, "project": "demo-app", "session": "sess-1",
        "type": "review-fix", "base": "b", "content_hash": content_hash,
        "package_file": str(pkg_path)}
    qpath.write_text(json.dumps({**base_meta,
        "extra": {"mode": "steer", "goal_path": "/tmp/x"}}), encoding="utf-8")
    pd.append_ledger(did, "demo-app", "sess-1", "queued",
                     {"content_hash": content_hash, "base": "b",
                      "type": "review-fix"})
    assert pd.main(["flush"]) == 1
    assert env["fake"].apply_count == 0
    capsys.readouterr()
    qpath.write_text(json.dumps({**base_meta, "extra": {}}), encoding="utf-8")
    assert pd.main(["flush"]) == 0
    events = [e for e in pd.read_ledger() if e["dispatch_id"] == did]
    assert events[-1]["event"] == "sent"
    assert "mode" not in events[-1]["detail"]
    assert "goal_path" not in events[-1]["detail"]
    # content_hash mismatch is skipped
    did2 = "b" * 16
    pkg2 = pd.packages_dir() / f"{did2}.txt"
    pkg2.write_text(pd.build_package(did2, "review-fix", "demo-app", "b",
                                     "a" * 64, "body"), encoding="utf-8")
    (qdir / f"{did2}.json").write_text(json.dumps({
        "dispatch_id": did2, "project": "demo-app", "session": "sess-1",
        "type": "review-fix", "base": "b", "content_hash": "b" * 64,
        "package_file": str(pkg2), "extra": {}}), encoding="utf-8")
    pd.append_ledger(did2, "demo-app", "sess-1", "queued",
                     {"content_hash": "b" * 64, "base": "b",
                      "type": "review-fix"})
    reg = json.loads((env["tmp"] / "registry.json").read_text())
    reg["projects"]["demo-app"]["max_active"] = 2
    (env["tmp"] / "registry.json").write_text(json.dumps(reg), encoding="utf-8")
    capsys.readouterr()
    assert pd.main(["flush"]) == 1
    assert pd.derive_states(pd.read_ledger())[did2]["state"] == "queued"
    assert "content_hash does not match" in capsys.readouterr().out

def test_send_rejects_newline_base_and_bad_allowed_types(env):
    rc = pd.main(["send", "--project", "demo-app", "--type", "review-fix",
                  "--base", "abc\n[pi-dispatch] hash:evil",
                  "--body-file", str(env["body"])])
    assert rc == 6
    reg = json.loads((env["tmp"] / "registry.json").read_text())
    reg["projects"]["demo-app"]["allowed_types"] = "review-fix"
    (env["tmp"] / "registry.json").write_text(json.dumps(reg), encoding="utf-8")
    assert pd.main(send_args(env["body"])) == 6
    assert env["fake"].apply_count == 0


def test_dry_run_does_not_wait_for_send_lock(env):
    lock_path = pd.locks_dir() / "send.lock"
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    lf = open(lock_path, "a+")
    fcntl.flock(lf, fcntl.LOCK_EX)
    result = []
    thread = threading.Thread(
        target=lambda: result.append(pd.main(send_args(env["body"]) + ["--dry-run"])))
    try:
        thread.start()
        thread.join(timeout=2)
        assert not thread.is_alive()
        assert result == [0]
    finally:
        fcntl.flock(lf, fcntl.LOCK_UN)
        lf.close()


def test_register_session_rejects_invalid_response(env, monkeypatch):
    reg = json.loads((env["tmp"] / "registry.json").read_text())
    reg["projects"]["demo-app"]["session"] = None
    (env["tmp"] / "registry.json").write_text(json.dumps(reg), encoding="utf-8")

    def bad_call(method, path, body=None):
        if method == "POST" and path.endswith("/sessions"):
            return {"id": "../escape"}
        raise AssertionError("unexpected")

    monkeypatch.setattr(pd, "call", bad_call)
    assert pd.main(["register-session", "--project", "demo-app"]) == 3
    reg2 = json.loads((env["tmp"] / "registry.json").read_text())
    assert reg2["projects"]["demo-app"]["session"] is None


def test_queue_package_cleans_up_when_ledger_append_fails(env, monkeypatch):
    did = "e" * 16

    def boom(*a, **kw):
        raise OSError("ledger full")

    monkeypatch.setattr(pd, "append_ledger_if_clean", boom)
    with pytest.raises(OSError):
        pd.queue_package(did, "demo-app", {"session": "sess-1"},
                         "review-fix", "b", "e" * 64,
                         f"[pi-dispatch] id:{did} hash:{'e' * 12} body",
                         "max_active")
    qdir = pd.queue_dir()
    assert not (qdir / f"{did}.json").exists()
    assert not (pd.packages_dir() / f"{did}.txt").exists()


def test_parse_report_report_prefix_and_bang_id_headers():
    did = "0123456789abcdef"
    other = "fedcba9876543210"
    for line in [f"[pi-dispatch-report] Report id:{other}",
                 f"[pi-dispatch-report] ! id:{other}"]:
        text = f"{line}\nid:{did}\nstatus: done\ncommits: x\n"
        assert pd.parse_report(text, did) is None, line
    own = pd.parse_report(
        f"[pi-dispatch-report] Report id:{did}\nstatus: done\ncommits: abc\n",
        did)
    assert own["status"] == "done"
    own2 = pd.parse_report(
        f"[pi-dispatch-report] ! id:{did}\nstatus: done\ncommits: abc\n", did)
    assert own2["status"] == "done"


def test_parse_report_multiple_punctuation_and_status_first():
    did = "0123456789abcdef"
    multi = pd.parse_report(
        f"[pi-dispatch-report] id:{did}!! status: done\ncommits: abc\n", did)
    assert multi["status"] == "done" and multi["commits"] == "abc"
    status_first = pd.parse_report(
        f"[pi-dispatch-report] status: done id:{did}!\ncommits: abc\n", did)
    assert status_first["status"] == "done" and status_first["commits"] == "abc"


def test_parse_report_literal_large_linear():
    did = "0123456789abcdef"
    fields = "status: done\\n" + "".join(
        f"commits: c{i}\\n" for i in range(3000)) + "tests: ok"
    text = f"[pi-dispatch-report] id:{did}\\n{fields}"
    start = time.monotonic()
    rep = pd.parse_report(text, did)
    elapsed = time.monotonic() - start
    assert rep["status"] == "done"
    assert rep["commits"] == "c2999"
    assert elapsed < 2.0


# ---------------------------------------------------------------- restored tests

def test_flush_applied_package_write_failure_still_records_sent(env, monkeypatch, capsys):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(send_args(env["body"])) == 4
    did = _sent_dispatch_id(env)
    env["fake"].set_idle("sess-1")
    calls = []

    def apply_then_break(session, cwd, text, streaming_behavior=None):
        calls.append(1)
        pkg = pd.packages_dir() / f"{did}.txt"
        if pkg.exists():
            pkg.unlink()
        pkg.mkdir()
        return "applied"

    monkeypatch.setattr(pd, "apply_message", apply_then_break)
    assert pd.main(["flush"]) == 0
    assert calls == [1]
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "sent"
    assert "could not save package copy" in capsys.readouterr().err
    assert pd.main(["flush"]) == 0
    assert calls == [1]


def test_flush_ledger_record_failure_quarantines_queue(env, monkeypatch, capsys):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(send_args(env["body"])) == 4
    did = _sent_dispatch_id(env)
    env["fake"].set_idle("sess-1")
    calls = []

    def fake_apply(session, cwd, text, streaming_behavior=None):
        calls.append(1)
        return "applied"

    monkeypatch.setattr(pd, "apply_message", fake_apply)

    def boom(*a, **kw):
        raise OSError("ledger full")

    monkeypatch.setattr(pd, "append_ledger_if_current", boom)
    assert pd.main(["flush"]) == 1
    assert calls == [1]
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "queued"
    qdir = env["tmp"] / "queue"
    assert not list(qdir.glob("*.json"))
    assert list(qdir.glob("*.failed"))
    assert "quarantined" in capsys.readouterr().err
    assert pd.main(["flush"]) == 1
    assert calls == [1]


def test_flush_isolates_deliver_exception_and_continues(env, monkeypatch):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(send_args(env["body"])) == 4
    other = env["tmp"] / "body2.md"
    other.write_text("Body of a different finding F-2.", encoding="utf-8")
    assert pd.main(send_args(other)) == 4
    env["fake"].set_idle("sess-1")
    real_deliver = pd.deliver
    calls = []

    def flaky(*a, **kw):
        calls.append(1)
        if len(calls) == 1:
            raise RuntimeError("boom")
        return real_deliver(*a, **kw)

    monkeypatch.setattr(pd, "deliver", flaky)
    assert pd.main(["flush"]) == 1
    assert env["fake"].apply_count == 1
    assert len(calls) == 2
    states = pd.derive_states(pd.read_ledger())
    assert sum(1 for s in states.values() if s["state"] == "sent") == 1


def test_concurrent_same_content_send_applies_once(env, monkeypatch):
    real_apply = pd.apply_message

    def slow_apply(*a, **kw):
        time.sleep(0.1)
        return real_apply(*a, **kw)

    monkeypatch.setattr(pd, "apply_message", slow_apply)
    barrier = threading.Barrier(2)
    results = []

    def worker():
        barrier.wait()
        results.append(pd.main(send_args(env["body"])))

    threads = [threading.Thread(target=worker) for _ in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=5)
    assert sorted(results) == [0, 0]
    assert env["fake"].apply_count == 1
    states = pd.derive_states(pd.read_ledger())
    assert len(states) == 1


@pytest.mark.parametrize("suffix", ["!", "#note", "!x", ".0"])
def test_parse_report_other_marker_suffix_preserves_prior(suffix):
    did = "0123456789abcdef"
    other = "fedcba9876543210"
    text = (f"[pi-dispatch-report] id:{did}\nstatus: done\n"
            "commits: mine\n"
            f"[pi-dispatch-report] id:{other}{suffix}\n"
            "status: blocked\ncommits: theirs\n")
    rep = pd.parse_report(text, did)
    assert rep["status"] == "done"
    assert rep["commits"] == "mine"


@pytest.mark.parametrize("header", ["ID:fedcba9876543210", "id:fedcba9876543210.0"])
def test_parse_report_other_uppercase_or_invalid_id_not_claimed(header):
    did = "0123456789abcdef"
    text = (f"[pi-dispatch-report] {header}\nid:{did}\n"
            "status: done\ncommits: x\n")
    assert pd.parse_report(text, did) is None


def test_parse_report_trailing_punctuation_forms():
    did = "0123456789abcdef"
    inline = pd.parse_report(
        f"[pi-dispatch-report] id:{did}! status: done\ncommits: abc\n", did)
    assert inline["status"] == "done" and inline["commits"] == "abc"
    dedicated = pd.parse_report(
        f"[pi-dispatch-report]\nid:{did}!\nstatus: done\ncommits: abc\n", did)
    assert dedicated["status"] == "done" and dedicated["commits"] == "abc"
    preceding = pd.parse_report(
        f"id:{did}!\n[pi-dispatch-report]\nstatus: done\ncommits: abc\n", did)
    assert preceding["status"] == "done" and preceding["commits"] == "abc"


def test_parse_report_literal_report_and_uppercase_id_header():
    did = "0123456789abcdef"
    for header in [f"Report id:{did}", f"ID:{did}"]:
        text = (f"[pi-dispatch-report]\\n{header}\\n"
                "status: done\\ncommits: abc")
        rep = pd.parse_report(text, did)
        assert rep["status"] == "done" and rep["commits"] == "abc", header


def test_fetch_messages_rejects_unsafe_session_and_cwd(env):
    with pytest.raises(ValueError):
        pd.fetch_messages("../escape", "/tmp")
    with pytest.raises(ValueError):
        pd.fetch_messages("sess-1", 123)


def test_flush_rejects_package_without_hash_marker(env, capsys):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(send_args(env["body"])) == 4
    env["fake"].set_idle("sess-1")
    qdir = env["tmp"] / "queue"
    qfile = next(qdir.glob("*.json"))
    meta = json.loads(qfile.read_text())
    Path(meta["package_file"]).write_text("no hash marker here", encoding="utf-8")
    assert pd.main(["flush"]) == 1
    assert env["fake"].apply_count == 0
    assert "content_hash does not match" in capsys.readouterr().out


def test_queue_package_sanitizes_goal_extra(env):
    did = "c" * 16
    meta = pd.queue_package(
        did, "demo-app", {"session": "sess-1"}, "review-fix", "b", "c" * 64,
        f"[pi-dispatch] id:{did} hash:{'c' * 12} body", "max_active",
        {"mode": "goal", "goal_path": "/tmp/goal.md", "evil": 1})
    assert meta["extra"] == {"mode": "goal", "goal_path": "/tmp/goal.md"}
    with pytest.raises(pd.ValidationError):
        pd.queue_package(
            "d" * 16, "demo-app", {"session": "sess-1"}, "review-fix", "b",
            "c" * 64, f"[pi-dispatch] id:{'d' * 16} hash:{'c' * 12} body",
            "max_active",
            {"mode": "goal", "goal_path": "relative.md", "evil": 1})


def test_seq_save_failure_leaves_no_tmp_files(env, monkeypatch):
    state_dir = env["tmp"] / "state"
    state_dir.mkdir(parents=True, exist_ok=True)
    (state_dir / "seq.json").mkdir()

    def fake_call(method, path, body=None):
        if path.endswith("/operations/apply"):
            return {"results": [{"status": "applied"}],
                    "standing": {"appliedThrough": 1}}
        raise AssertionError("unexpected call")

    monkeypatch.setattr(pd, "call", fake_call)
    assert pd.apply_message("sess-1", "/tmp", "text") == "applied"
    assert not list(state_dir.glob("*.tmp"))


def test_concurrent_register_session_creates_one(env, monkeypatch):
    reg = json.loads((env["tmp"] / "registry.json").read_text())
    reg["projects"]["demo-app"]["session"] = None
    (env["tmp"] / "registry.json").write_text(json.dumps(reg), encoding="utf-8")
    real_call = env["fake"].__call__

    def slow_call(method, path, body=None):
        if method == "POST" and path.endswith("/sessions"):
            time.sleep(0.05)
        return real_call(method, path, body)

    monkeypatch.setattr(pd, "call", slow_call)
    barrier = threading.Barrier(2)
    results = []

    def worker():
        barrier.wait()
        results.append(pd.main(["register-session", "--project", "demo-app"]))

    threads = [threading.Thread(target=worker) for _ in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=5)
    assert sorted(results) == [0, 0]
    assert env["fake"].created == 1


def test_send_record_failed_returns_error(env, monkeypatch, capsys):
    def boom(*a, **kw):
        raise OSError("ledger full")

    monkeypatch.setattr(pd, "append_ledger_if_clean", boom)
    rc = pd.main(send_args(env["body"]))
    out = capsys.readouterr()
    assert rc == 5
    assert "SENT" not in out.out
    assert "ERROR" in out.err
    assert env["fake"].apply_count == 1


def test_steer_record_failed_returns_error(env, monkeypatch, capsys):
    def boom(*a, **kw):
        raise OSError("ledger full")

    monkeypatch.setattr(pd, "append_ledger_if_clean", boom)
    rc = pd.main(send_args(env["body"]) + ["--steer"])
    out = capsys.readouterr()
    assert rc == 5
    assert "STEERED" not in out.out
    assert "ERROR" in out.err
    assert env["fake"].apply_count == 1


def test_quarantined_queue_not_abandoned_by_collect_or_watch(env, monkeypatch):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(send_args(env["body"])) == 4
    did = _sent_dispatch_id(env)
    env["fake"].set_idle("sess-1")
    calls = []

    def fake_apply(*a, **kw):
        calls.append(1)
        return "applied"

    monkeypatch.setattr(pd, "apply_message", fake_apply)

    def boom(*a, **kw):
        raise OSError("ledger full")

    monkeypatch.setattr(pd, "append_ledger_if_current", boom)
    assert pd.main(["flush"]) == 1
    assert calls == [1]
    qdir = env["tmp"] / "queue"
    assert list(qdir.glob("*.failed"))
    assert pd.main(["collect"]) == 1
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "queued"
    assert pd.main(["watch"]) == 1
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "queued"


def test_quarantine_double_failure_still_prevents_resend(env, monkeypatch):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(send_args(env["body"])) == 4
    env["fake"].set_idle("sess-1")
    calls = []

    def fake_apply(*a, **kw):
        calls.append(1)
        return "applied"

    monkeypatch.setattr(pd, "apply_message", fake_apply)

    def boom(*a, **kw):
        raise OSError("ledger full")

    monkeypatch.setattr(pd, "append_ledger_if_current", boom)
    real_replace = Path.replace
    real_unlink = Path.unlink

    def bad_replace(self, target):
        if self.parent.name == "queue" and self.suffix == ".json":
            raise OSError("rename failed")
        return real_replace(self, target)

    def bad_unlink(self, *a, **kw):
        if self.parent.name == "queue" and self.suffix == ".json":
            raise OSError("unlink failed")
        return real_unlink(self, *a, **kw)

    monkeypatch.setattr(Path, "replace", bad_replace)
    monkeypatch.setattr(Path, "unlink", bad_unlink)
    assert pd.main(["flush"]) == 1
    assert calls == [1]
    assert pd.main(["flush"]) == 1
    assert calls == [1]


def test_flush_and_send_do_not_exceed_max_active(env, monkeypatch):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(send_args(env["body"])) == 4
    env["fake"].set_idle("sess-1")
    other = env["tmp"] / "body2.md"
    other.write_text("Body of a different finding F-2.", encoding="utf-8")
    real_apply = pd.apply_message

    def slow_apply(*a, **kw):
        time.sleep(0.1)
        return real_apply(*a, **kw)

    monkeypatch.setattr(pd, "apply_message", slow_apply)
    barrier = threading.Barrier(2)
    results = []

    def run_flush():
        barrier.wait()
        results.append(pd.main(["flush"]))

    def run_send():
        barrier.wait()
        results.append(pd.main(send_args(other)))

    threads = [threading.Thread(target=run_flush),
               threading.Thread(target=run_send)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=5)
    assert env["fake"].apply_count == 1
    states = pd.derive_states(pd.read_ledger())
    assert sum(1 for s in states.values() if s["state"] == "sent") == 1


def test_flush_skips_invalid_goal_extra_and_meta_mismatches(env, capsys):
    did = "a" * 16
    content_hash = "a" * 64
    pkg_text = pd.build_package(did, "review-fix", "demo-app", "b",
                                content_hash, "body")
    pkg_path = pd.packages_dir() / f"{did}.txt"
    pkg_path.parent.mkdir(parents=True, exist_ok=True)
    pkg_path.write_text(pkg_text, encoding="utf-8")
    qdir = pd.queue_dir()
    qdir.mkdir(parents=True, exist_ok=True)
    # invalid goal_path must skip
    (qdir / f"{did}.json").write_text(json.dumps({
        "dispatch_id": did, "project": "demo-app", "session": "sess-1",
        "type": "review-fix", "base": "b", "content_hash": content_hash,
        "package_file": str(pkg_path),
        "extra": {"mode": "goal", "goal_path": "relative.md"}}),
        encoding="utf-8")
    pd.append_ledger(did, "demo-app", "sess-1", "queued",
                     {"content_hash": content_hash, "base": "b",
                      "type": "review-fix"})
    assert pd.main(["flush"]) == 1
    assert env["fake"].apply_count == 0
    # filename mismatch must skip
    (qdir / f"{did}.json").unlink(missing_ok=True)
    wrong = qdir / "wrong.json"
    wrong.write_text(json.dumps({
        "dispatch_id": did, "project": "demo-app", "session": "sess-1",
        "type": "review-fix", "base": "b", "content_hash": content_hash,
        "package_file": str(pkg_path), "extra": {}}), encoding="utf-8")
    assert pd.main(["flush"]) == 1
    assert env["fake"].apply_count == 0
    wrong.unlink(missing_ok=True)
    # non-64-hex content_hash must skip
    (qdir / f"{did}.json").write_text(json.dumps({
        "dispatch_id": did, "project": "demo-app", "session": "sess-1",
        "type": "review-fix", "base": "b", "content_hash": "h" * 64,
        "package_file": str(pkg_path), "extra": {}}), encoding="utf-8")
    assert pd.main(["flush"]) == 1
    assert env["fake"].apply_count == 0
    (qdir / f"{did}.json").unlink(missing_ok=True)
    # ledger type mismatch must skip
    (qdir / f"{did}.json").write_text(json.dumps({
        "dispatch_id": did, "project": "demo-app", "session": "sess-1",
        "type": "question", "base": "b", "content_hash": content_hash,
        "package_file": str(pkg_path), "extra": {}}), encoding="utf-8")
    assert pd.main(["flush"]) == 1
    assert env["fake"].apply_count == 0
    cap = capsys.readouterr(); assert "held" in (cap.out + cap.err)


# ---------------------------------------------------------------- review fixes 13
def test_quarantine_rename_fail_unlink_keeps_marker(env, monkeypatch):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(send_args(env["body"])) == 4
    did = _sent_dispatch_id(env)
    env["fake"].set_idle("sess-1")
    monkeypatch.setattr(pd, "apply_message",
                        lambda *a, **kw: "applied")

    def boom(*a, **kw):
        raise OSError("ledger full")

    monkeypatch.setattr(pd, "append_ledger_if_current", boom)
    real_replace = Path.replace

    def bad_replace(self, target):
        if self.parent.name == "queue" and self.suffix == ".json":
            raise OSError("rename failed")
        return real_replace(self, target)

    monkeypatch.setattr(Path, "replace", bad_replace)
    assert pd.main(["flush"]) == 1
    queue_dir = env["tmp"] / "queue"
    assert (queue_dir / f"{did}.json.failed").exists()
    assert not (queue_dir / f"{did}.json").exists()
    assert pd.main(["collect"]) == 1
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "queued"
    assert pd.main(["watch"]) == 1
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "queued"


def test_quarantine_triple_failure_no_resend(env, monkeypatch):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(send_args(env["body"])) == 4
    env["fake"].set_idle("sess-1")

    def boom(*a, **kw):
        raise OSError("ledger full")

    monkeypatch.setattr(pd, "append_ledger_if_current", boom)
    real_replace = Path.replace
    real_unlink = Path.unlink

    def bad_replace(self, target):
        if self.parent.name == "queue" and self.suffix == ".json":
            raise OSError("rename failed")
        return real_replace(self, target)

    def bad_unlink(self, *a, **kw):
        if self.parent.name == "queue" and self.suffix == ".json":
            raise OSError("unlink failed")
        return real_unlink(self, *a, **kw)

    def bad_atomic(path, text):
        raise OSError("write failed")

    monkeypatch.setattr(Path, "replace", bad_replace)
    monkeypatch.setattr(Path, "unlink", bad_unlink)
    monkeypatch.setattr(pd, "_atomic_write_text", bad_atomic)
    assert pd.main(["flush"]) == 1
    assert env["fake"].apply_count == 1
    assert pd.main(["flush"]) == 1
    assert env["fake"].apply_count == 1


def test_quarantine_check_survives_rename_interleaving(env, monkeypatch):
    did = "a" * 16
    qdir = pd.queue_dir()
    qdir.mkdir(parents=True, exist_ok=True)
    failed = qdir / f"{did}.json.failed"
    failed.write_text("{}", encoding="utf-8")
    qfile = qdir / f"{did}.json"
    real_exists = Path.exists
    failed_calls = [0]

    def fake_exists(self):
        if self == failed:
            failed_calls[0] += 1
            if failed_calls[0] == 1:
                return False
            return True
        if self == qfile:
            return False
        return real_exists(self)

    monkeypatch.setattr(Path, "exists", fake_exists)
    st = {"dispatch_id": did, "project": "demo-app", "session": "sess-1",
          "state": "queued", "state_ts": 1}
    proj = {"session": "sess-1", "cwd": "/tmp"}
    cur, note = pd.reconcile_dispatch(st, proj, "collect", now=1000)
    assert cur == "queued"
    assert "quarantined" in note


def test_wait_releases_send_lock_for_steer(env, monkeypatch):
    other = env["tmp"] / "body2.md"
    other.write_text("Body of a different finding F-2.", encoding="utf-8")
    steer_results = []

    def fake_wait(session, cwd, did, wait):
        steer_results.append(
            pd.main(send_args(other) + ["--steer"]))
        return "reply"

    monkeypatch.setattr(pd, "wait_for_reply", fake_wait)
    rc = pd.main(send_args(env["body"]) + ["--wait", "10"])
    assert rc == 0
    assert steer_results == [0]
    assert env["fake"].apply_count == 2


def test_nonblocking_flush_returns_locked_when_send_lock_held(env):
    lock_path = pd.locks_dir() / "send.lock"
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    lf = open(lock_path, "a+")
    fcntl.flock(lf, fcntl.LOCK_EX)
    try:
        assert pd.cmd_flush(None, nonblocking=True) == pd.FLUSH_LOCKED_RC
    finally:
        fcntl.flock(lf, fcntl.LOCK_UN)
        lf.close()


def test_flush_malformed_apply_response_no_resend(env, monkeypatch):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(send_args(env["body"])) == 4
    did = _sent_dispatch_id(env)
    env["fake"].set_idle("sess-1")
    real_call = env["fake"].__call__
    malformed = [True]

    def wrapped(method, path, body=None):
        res = real_call(method, path, body)
        if path.endswith("/operations/apply") and malformed[0]:
            malformed[0] = False
            return ["not", "a", "dict"]
        return res

    monkeypatch.setattr(pd, "call", wrapped)
    assert pd.main(["flush"]) == 0
    assert env["fake"].apply_count == 1
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "unknown"
    assert not list((env["tmp"] / "queue").glob("*.json"))
    assert pd.main(["flush"]) == 0
    assert env["fake"].apply_count == 1


def test_flush_skips_meta_project_mode_and_header_mismatches(env, capsys):
    did = "a" * 16
    content_hash = "a" * 64
    pkg_text = pd.build_package(did, "review-fix", "demo-app", "b",
                                content_hash, "body")
    pkg_path = pd.packages_dir() / f"{did}.txt"
    pkg_path.parent.mkdir(parents=True, exist_ok=True)
    pkg_path.write_text(pkg_text, encoding="utf-8")
    qdir = pd.queue_dir()
    qdir.mkdir(parents=True, exist_ok=True)
    meta = {
        "dispatch_id": did, "project": "demo-app", "session": "sess-1",
        "type": "review-fix", "base": "b", "content_hash": content_hash,
        "package_file": str(pkg_path), "extra": {}}
    # project mismatch
    pd.append_ledger(did, "demo-app", "sess-1", "queued",
                     {"content_hash": content_hash, "base": "b",
                      "type": "review-fix"})
    (qdir / f"{did}.json").write_text(
        json.dumps({**meta, "project": "other"}), encoding="utf-8")
    assert pd.main(["flush"]) == 1
    assert env["fake"].apply_count == 0
    (qdir / f"{did}.json").unlink(missing_ok=True)
    # goal extra dropped mismatch
    did_goal = "b" * 16
    pkg_goal = pd.packages_dir() / f"{did_goal}.txt"
    pkg_goal.write_text(pd.build_package(did_goal, "review-fix", "demo-app",
                                         "b", "b" * 64, "body"),
                        encoding="utf-8")
    pd.append_ledger(did_goal, "demo-app", "sess-1", "queued",
                     {"content_hash": "b" * 64, "base": "b",
                      "type": "review-fix", "mode": "goal",
                      "goal_path": "/tmp/goal.md"})
    (qdir / f"{did_goal}.json").write_text(json.dumps({
        "dispatch_id": did_goal, "project": "demo-app", "session": "sess-1",
        "type": "review-fix", "base": "b", "content_hash": "b" * 64,
        "package_file": str(pkg_goal), "extra": {}}), encoding="utf-8")
    assert pd.main(["flush"]) == 1
    assert env["fake"].apply_count == 0
    (qdir / f"{did_goal}.json").unlink(missing_ok=True)
    # package header id mismatch
    did2 = "c" * 16
    bad_pkg = pd.packages_dir() / f"{did2}.txt"
    bad_pkg.write_text(pd.build_package("f" * 16, "review-fix", "demo-app",
                                        "b", "c" * 64, "body"),
                       encoding="utf-8")
    pd.append_ledger(did2, "demo-app", "sess-1", "queued",
                     {"content_hash": "c" * 64, "base": "b",
                      "type": "review-fix"})
    (qdir / f"{did2}.json").write_text(json.dumps({
        "dispatch_id": did2, "project": "demo-app", "session": "sess-1",
        "type": "review-fix", "base": "b", "content_hash": "c" * 64,
        "package_file": str(bad_pkg), "extra": {}}), encoding="utf-8")
    assert pd.main(["flush"]) == 1
    assert env["fake"].apply_count == 0
    assert "package header does not match" in capsys.readouterr().out


def test_parse_report_prefixed_closing_dedicated_and_status_forms():
    did = "0123456789abcdef"
    base = f"[pi-dispatch-report] id:{did}\nstatus: done\ncommits: abc\n"
    for line in [f"[pi-dispatch-report] Report id:{did}",
                 f"[pi-dispatch-report] ! id:{did}"]:
        rep = pd.parse_report(base + line + "\n", did)
        assert rep["status"] == "done", line
    literal = (f"[pi-dispatch-report] id:{did}\\nstatus: done\\n"
               f"commits: abc\\n[pi-dispatch-report] Report id:{did}")
    assert pd.parse_report(literal, did)["status"] == "done"
    dedicated = pd.parse_report(
        f"[pi-dispatch-report]\n! id:{did}\nstatus: done\ncommits: abc\n", did)
    assert dedicated["status"] == "done"
    status_prefixed = pd.parse_report(
        f"[pi-dispatch-report] Report status: done\nid:{did}\ncommits: abc\n",
        did)
    assert status_prefixed["status"] == "done"
    assert status_prefixed["commits"] == "abc"


def test_parse_report_unknown_header_prefix_other_id_rejected():
    did = "0123456789abcdef"
    other = "fedcba9876543210"
    for prefix in [f"**Report** id:{other}", f"(Report) id:{other}",
                   f"# id:{other}"]:
        text = (f"[pi-dispatch-report] {prefix}\nid:{did}\n"
                "status: done\ncommits: x\n")
        assert pd.parse_report(text, did) is None, prefix


def test_register_session_projects_list_and_invalid_existing(env):
    reg = json.loads((env["tmp"] / "registry.json").read_text())
    good = dict(reg)
    reg["projects"] = []
    (env["tmp"] / "registry.json").write_text(json.dumps(reg), encoding="utf-8")
    assert pd.main(["register-session", "--project", "demo-app"]) == 3
    good["projects"]["demo-app"]["session"] = "../escape"
    (env["tmp"] / "registry.json").write_text(json.dumps(good), encoding="utf-8")
    assert pd.main(["register-session", "--project", "demo-app"]) == 3


def test_send_rejects_whitespace_fields_and_negative_waits(env):
    assert pd.main(send_args(env["body"], base="abc hash:000000000000")) == 6
    assert pd.main(send_args(env["body"], base="abc def")) == 6
    assert pd.main(send_args(env["body"], base="x\nINJECTED")) == 6
    assert pd.main(["send", "--project", "demo app", "--type", "review-fix",
                    "--base", "abc", "--body-file", str(env["body"])]) == 6
    assert pd.main(send_args(env["body"]) + ["--wait", "-1"]) == 6
    assert pd.main(goal_args(env["body"]) + ["--save-first",
                                              "--save-wait", "-1"]) == 6
    assert env["fake"].apply_count == 0


def test_parse_report_prefix_scan_linear():
    did = "0123456789abcdef"
    text = (f"[pi-dispatch-report] {'report ' * 100000}id:{did}\n"
            "status: done\ncommits: abc\n")
    start = time.monotonic()
    rep = pd.parse_report(text, did)
    elapsed = time.monotonic() - start
    assert rep["status"] == "done"
    assert elapsed < 1.0


# ---------------------------------------------------------------- review fixes 14
def test_quarantine_marker_failure_keeps_non_sendable_queue(env, monkeypatch):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(send_args(env["body"])) == 4
    did = _sent_dispatch_id(env)
    env["fake"].set_idle("sess-1")
    monkeypatch.setattr(pd, "apply_message", lambda *a, **kw: "applied")

    def boom(*a, **kw):
        raise OSError("ledger full")

    monkeypatch.setattr(pd, "append_ledger_if_current", boom)
    real_replace = Path.replace
    real_atomic = pd._atomic_write_text

    def bad_replace(self, target):
        if self.parent.name == "queue" and self.suffix == ".json":
            raise OSError("rename failed")
        return real_replace(self, target)

    def bad_marker_atomic(path, text):
        if str(path).endswith(".failed"):
            raise OSError("marker write failed")
        return real_atomic(path, text)

    monkeypatch.setattr(Path, "replace", bad_replace)
    monkeypatch.setattr(pd, "_atomic_write_text", bad_marker_atomic)
    assert pd.main(["flush"]) == 1
    qdir = env["tmp"] / "queue"
    assert (qdir / f"{did}.json").exists()
    assert pd.main(["collect"]) == 0
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "queued"
    assert pd.main(["flush"]) == 1


def test_quarantine_triple_failure_fetch_error_holds(env, monkeypatch):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(send_args(env["body"])) == 4
    env["fake"].set_idle("sess-1")

    def boom(*a, **kw):
        raise OSError("ledger full")

    monkeypatch.setattr(pd, "append_ledger_if_current", boom)
    real_replace = Path.replace
    real_unlink = Path.unlink
    real_atomic = pd._atomic_write_text

    def bad_replace(self, target):
        if self.parent.name == "queue" and self.suffix == ".json":
            raise OSError("rename failed")
        return real_replace(self, target)

    def bad_unlink(self, *a, **kw):
        if self.parent.name == "queue" and self.suffix == ".json":
            raise OSError("unlink failed")
        return real_unlink(self, *a, **kw)

    def bad_atomic(path, text):
        if path.parent.name == "queue" or str(path).endswith(".failed"):
            raise OSError("write failed")
        return real_atomic(path, text)

    monkeypatch.setattr(Path, "replace", bad_replace)
    monkeypatch.setattr(Path, "unlink", bad_unlink)
    monkeypatch.setattr(pd, "_atomic_write_text", bad_atomic)
    assert pd.main(["flush"]) == 1
    assert env["fake"].apply_count == 1

    def fail_fetch(session, cwd, **kw):
        raise RuntimeError("messages down")

    monkeypatch.setattr(pd, "fetch_messages", fail_fetch)
    assert pd.main(["flush"]) == 0
    assert env["fake"].apply_count == 1


def test_save_first_wait_rechecks_duplicate_goal(env, monkeypatch):
    other_rc = []

    def fake_wait(session, cwd, did, wait):
        other_rc.append(pd.main(goal_args(env["body"])))
        states = pd.derive_states(pd.read_ledger())
        save_did = next(k for k, v in states.items()
                        if v["state"] == "sent")
        env["fake"].inject_assistant(session, REPORT.format(did=save_did))
        return "reply"

    monkeypatch.setattr(pd, "wait_for_reply", fake_wait)
    assert pd.main(goal_args(env["body"]) + ["--save-first"]) == 0
    assert other_rc == [4]
    assert env["fake"].apply_count == 1
    assert pd.main(["flush"]) == 0
    assert env["fake"].apply_count == 2
    states = pd.derive_states(pd.read_ledger())
    assert len([s for s in states.values() if s.get("mode") == "goal"]) == 1


def test_flush_does_not_mistake_quote_for_existing_package(env):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(send_args(env["body"])) == 4
    did = _sent_dispatch_id(env)
    qfile = next((env["tmp"] / "queue").glob("*.json"))
    meta = json.loads(qfile.read_text())
    env["fake"].set_idle("sess-1")
    env["fake"].messages["sess-1"].append(_msg(
        "user", f"note about {did} hash:{meta['content_hash'][:12]} "
                "please ignore"))
    assert pd.main(["flush"]) == 0
    assert env["fake"].apply_count == 1
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "sent"


def test_flush_rejects_mismatched_goal_package(env, capsys):
    did = "a" * 16
    content_hash = "a" * 64
    goal_path = "/tmp/real-goal.md"
    pkg_text = pd.build_goal_message(did, goal_path, content_hash, "body")
    pkg_path = pd.packages_dir() / f"{did}.txt"
    pkg_path.parent.mkdir(parents=True, exist_ok=True)
    pkg_path.write_text(pkg_text, encoding="utf-8")
    qdir = pd.queue_dir()
    qdir.mkdir(parents=True, exist_ok=True)
    meta = {
        "dispatch_id": did, "project": "demo-app", "session": "sess-1",
        "type": "spec-impl", "base": "b", "content_hash": content_hash,
        "package_file": str(pkg_path),
        "extra": {"mode": "goal", "goal_path": goal_path}}
    pd.append_ledger(did, "demo-app", "sess-1", "queued",
                     {"content_hash": content_hash, "base": "b",
                      "type": "spec-impl", "mode": "goal",
                      "goal_path": goal_path})
    # non-goal body with report id/hash
    pkg_path.write_text(
        f"hello\n[pi-dispatch-report] id:{did}\n(hash:{content_hash[:12]})\n",
        encoding="utf-8")
    (qdir / f"{did}.json").write_text(json.dumps(meta), encoding="utf-8")
    assert pd.main(["flush"]) == 1
    assert env["fake"].apply_count == 0
    # different goal_path
    pkg_path.write_text(
        pd.build_goal_message(did, "/tmp/other-goal.md", content_hash, "body"),
        encoding="utf-8")
    assert pd.main(["flush"]) == 1
    assert env["fake"].apply_count == 0
    assert "package header does not match" in capsys.readouterr().out


def test_parse_report_prefixed_status_first_forms():
    did = "0123456789abcdef"
    other = "fedcba9876543210"
    for prefix in ["Report", "!", "**Report**", "#"]:
        text = (f"[pi-dispatch-report] {prefix} status: done id:{did}\n"
                "commits: abc\n")
        rep = pd.parse_report(text, did)
        assert rep["status"] == "done" and rep["commits"] == "abc", prefix
        bad = (f"[pi-dispatch-report] {prefix} status: done id:{other}\n"
               f"id:{did}\ncommits: abc\n")
        assert pd.parse_report(bad, did) is None, prefix


@pytest.mark.parametrize("prefix", ["#", "foo", "-", ">", "**Other**"])
def test_parse_report_dedicated_other_prefix_rejected(prefix):
    did = "0123456789abcdef"
    other = "fedcba9876543210"
    text = (f"[pi-dispatch-report]\nstatus: done\n{prefix} id:{other}\n"
            f"id:{did}\ncommits: abc\n")
    assert pd.parse_report(text, did) is None
    own = pd.parse_report(
        f"[pi-dispatch-report]\n# id:{did}\nstatus: done\ncommits: abc\n",
        did)
    assert own["status"] == "done"


@pytest.mark.parametrize("standing", [True, "1", 1.5, -1])
def test_apply_message_rejects_invalid_standing(env, monkeypatch, standing):
    calls = []

    def fake_call(method, path, body=None):
        calls.append(1)
        if path.endswith("/operations/apply"):
            return {"results": [{"status": "duplicate"}],
                    "standing": {"appliedThrough": standing}}
        raise AssertionError("unexpected")

    monkeypatch.setattr(pd, "call", fake_call)
    assert pd.apply_message("sess-1", "/tmp", "text") == "unknown"
    assert len(calls) == 1


def test_nonblocking_flush_propagates_inner_blocking_io(env, monkeypatch):
    def inner(args):
        raise BlockingIOError("inner")

    monkeypatch.setattr(pd, "_cmd_flush_locked_inner", inner)
    with pytest.raises(BlockingIOError):
        pd.cmd_flush(None, nonblocking=True)


def test_send_rejects_hash_colon_in_base(env):
    assert pd.main(send_args(env["body"], base="x,hash:000000000000")) == 6
    assert env["fake"].apply_count == 0


# ---------------------------------------------------------------- review fixes 15
def test_flush_duplicate_after_already_present_and_record_failed(env, monkeypatch):
    env["fake"].statuses["sess-1"] = _idle_status()
    content_hash = "a" * 64
    # (a) first dispatch already present in session, second same content
    did1, did2 = "a" * 16, "b" * 16
    for did in (did1, did2):
        pd.queue_package(
            did, "demo-app", {"session": "sess-1"}, "review-fix", "base",
            content_hash,
            pd.build_package(did, "review-fix", "demo-app", "base",
                             content_hash, "body"), "max_active")
    env["fake"].messages["sess-1"].append(
        _msg("user", pd.build_package(did1, "review-fix", "demo-app",
                                      "base", content_hash, "body")))
    assert pd.main(["flush"]) == 0
    assert env["fake"].apply_count == 0
    states = pd.derive_states(pd.read_ledger())
    assert states[did1]["state"] == "sent"
    assert states[did2]["state"] == "cancelled"
    assert pd.main(["collect"]) == 0
    assert pd.derive_states(pd.read_ledger())[did2]["state"] == "cancelled"

    # (b) first apply succeeds but ledger record fails; second same content
    env["fake"].messages["sess-1"] = []
    reg = json.loads((env["tmp"] / "registry.json").read_text())
    reg["projects"]["demo-app"]["max_active"] = 2
    (env["tmp"] / "registry.json").write_text(json.dumps(reg), encoding="utf-8")
    content_hash2 = "c" * 64
    did3, did4 = "c" * 16, "d" * 16
    for did in (did3, did4):
        pd.queue_package(
            did, "demo-app", {"session": "sess-1"}, "review-fix", "base",
            content_hash2,
            pd.build_package(did, "review-fix", "demo-app", "base",
                             content_hash2, "body"), "max_active")
    before_apply = env["fake"].apply_count

    def boom(*a, **kw):
        raise OSError("ledger full")

    monkeypatch.setattr(pd, "append_ledger_if_current", boom)
    assert pd.main(["flush"]) == 1
    assert env["fake"].apply_count == before_apply + 1


@pytest.mark.parametrize("payload", [None, {"x": 1}, "oops", {}])
def test_fetch_messages_rejects_invalid_payload(env, monkeypatch, payload):
    def fake_call(method, path, body=None):
        if "/messages" in path:
            return payload
        raise AssertionError("unexpected")

    monkeypatch.setattr(pd, "call", fake_call)
    with pytest.raises(ValueError):
        pd.fetch_messages("sess-1", "/tmp")


@pytest.mark.parametrize("payload", [None, {"x": 1}, "oops"])
def test_flush_holds_on_invalid_fetch_messages(env, monkeypatch, payload):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(send_args(env["body"])) == 4
    env["fake"].set_idle("sess-1")
    monkeypatch.setattr(pd, "fetch_messages",
                        lambda session, cwd, **kw: payload)
    assert pd.main(["flush"]) == 0
    assert env["fake"].apply_count == 0
    assert list((env["tmp"] / "queue").glob("*.json"))


def test_send_fetch_failure_queues_instead_of_sending(env, monkeypatch):
    monkeypatch.setattr(pd, "fetch_messages",
                        lambda session, cwd, **kw: (_ for _ in ()).throw(
                            RuntimeError("messages down")))
    rc = pd.main(send_args(env["body"]))
    assert rc == 4
    assert env["fake"].apply_count == 0
    state = next(iter(pd.derive_states(pd.read_ledger()).values()))
    assert state["state"] == "queued"


def test_flush_structural_goal_and_suffix_matching(env, capsys):
    content_hash = "a" * 64
    goal_path = "/tmp/real-goal.md"
    did = "a" * 16
    pkg_path = pd.packages_dir() / f"{did}.txt"
    pkg_path.parent.mkdir(parents=True, exist_ok=True)
    pkg_path.write_text(
        f"/goal Read {goal_path}.evil and complete the work exactly as "
        f"instructed there.\n\n[pi-dispatch-report] id:{did}\n"
        f"(hash:{content_hash[:12]})\n", encoding="utf-8")
    qdir = pd.queue_dir(); qdir.mkdir(parents=True, exist_ok=True)
    pd.append_ledger(did, "demo-app", "sess-1", "queued",
                     {"content_hash": content_hash, "base": "b",
                      "type": "spec-impl", "mode": "goal",
                      "goal_path": goal_path})
    (qdir / f"{did}.json").write_text(json.dumps({
        "dispatch_id": did, "project": "demo-app", "session": "sess-1",
        "type": "spec-impl", "base": "b", "content_hash": content_hash,
        "package_file": str(pkg_path),
        "extra": {"mode": "goal", "goal_path": goal_path}}), encoding="utf-8")
    assert pd.main(["flush"]) == 1
    assert env["fake"].apply_count == 0
    assert "package header does not match" in capsys.readouterr().out

    # valid package, but session only has suffix/quote variants: not "already"
    pkg_path.write_text(
        pd.build_goal_message(did, goal_path, content_hash, "body"),
        encoding="utf-8")
    env["fake"].messages["sess-1"].append(_msg(
        "user", f"/goal Read {goal_path}.evil and complete the work exactly "
                f"as instructed there.\n[pi-dispatch-report] id:{did}\n"
                f"(hash:{content_hash[:12]})"))
    env["fake"].messages["sess-1"].append(_msg(
        "user", f"quote id:{did}ff hash:{content_hash[:12]}ff"))
    # free side effect: append_ledger_if_current duplicate check state
    assert pd.main(["flush"]) == 0
    assert env["fake"].apply_count == 1


def test_parse_report_first_id_ownership_fields_and_prefixes():
    did = "0123456789abcdef"
    other = "fedcba9876543210"
    cases = [
        f"[pi-dispatch-report] status: done note id:{other}\n"
        f"id:{did}\ncommits: x\n",
        f"[pi-dispatch-report] (id:{other})\nid:{did}\nstatus: done\n",
        f"[pi-dispatch-report] commits: abc id:{other}\n"
        f"id:{did}\nstatus: done\n",
        f"[pi-dispatch-report] status: done note id:{did}\ncommits: x\n",
        f"id:{other}\nid:{did}\n[pi-dispatch-report]\nstatus: done\n",
        f"# id:{other}\nid:{did}\n[pi-dispatch-report]\nstatus: done\n",
        f"[pi-dispatch-report] foo id:{other}\\nid:{did}\\n"
        "status: done\\ncommits: x",
        f"[pi-dispatch-report] foo id:{did}\\nstatus: done\\ncommits: x",
    ]
    for text in cases:
        assert pd.parse_report(text, did) is None, text
    assert pd.parse_report(
        f"[pi-dispatch-report] # id:{did}\nstatus: done\ncommits: abc\n",
        did)["status"] == "done"


# ---------------------------------------------------------------- review fixes 16
def test_flush_holds_on_existing_unknown_same_content(env, monkeypatch):
    env["fake"].statuses["sess-1"] = _idle_status()
    reg = json.loads((env["tmp"] / "registry.json").read_text())
    reg["projects"]["demo-app"]["max_active"] = 2
    (env["tmp"] / "registry.json").write_text(json.dumps(reg), encoding="utf-8")
    content_hash = "a" * 64
    pd.append_ledger("a" * 16, "demo-app", "sess-1", "unknown",
                     {"content_hash": content_hash, "base": "b",
                      "type": "review-fix"})
    did2 = "b" * 16
    pd.queue_package(
        did2, "demo-app", {"session": "sess-1"}, "review-fix", "b",
        content_hash,
        pd.build_package(did2, "review-fix", "demo-app", "b",
                         content_hash, "body"), "max_active")
    assert pd.main(["flush"]) == 0
    assert env["fake"].apply_count == 0
    states = pd.derive_states(pd.read_ledger())
    assert states["a" * 16]["state"] == "unknown"
    assert states[did2]["state"] == "queued"
    assert list((env["tmp"] / "queue").glob("*.json"))


def test_flush_holds_second_queue_when_first_becomes_unknown(env, monkeypatch):
    env["fake"].statuses["sess-1"] = _idle_status()
    reg = json.loads((env["tmp"] / "registry.json").read_text())
    reg["projects"]["demo-app"]["max_active"] = 2
    (env["tmp"] / "registry.json").write_text(json.dumps(reg), encoding="utf-8")
    content_hash = "a" * 64
    calls = []

    def fake_apply(*a, **kw):
        calls.append(1)
        return "unknown"

    monkeypatch.setattr(pd, "apply_message", fake_apply)
    for did in ("a" * 16, "b" * 16):
        pd.queue_package(
            did, "demo-app", {"session": "sess-1"}, "review-fix", "b",
            content_hash,
            pd.build_package(did, "review-fix", "demo-app", "b",
                             content_hash, "body"), "max_active")
    assert pd.main(["flush"]) == 0
    assert len(calls) == 1
    states = pd.derive_states(pd.read_ledger())
    assert states["a" * 16]["state"] == "unknown"
    assert states["b" * 16]["state"] == "queued"


def test_send_fetch_failure_then_flush_detects_existing_hash(env, monkeypatch):
    body_text = env["body"].read_text(encoding="utf-8")
    content_hash = pd.compute_content_hash("demo-app", "abc1234", body_text)
    existing = "a" * 16
    env["fake"].messages["sess-1"].append(
        _msg("user", pd.build_package(existing, "review-fix", "demo-app",
                                      "abc1234", content_hash, body_text)))
    fail = [True]
    real_fetch = pd.fetch_messages

    def flaky_fetch(session, cwd, **kw):
        if fail[0]:
            raise RuntimeError("messages down")
        return real_fetch(session, cwd, **kw)

    monkeypatch.setattr(pd, "fetch_messages", flaky_fetch)
    assert pd.main(send_args(env["body"])) == 4
    queued = [s for s in pd.derive_states(pd.read_ledger()).values()
              if s["state"] == "queued"]
    assert len(queued) == 1
    queued_did = queued[0]["dispatch_id"]
    fail[0] = False
    assert pd.main(["flush"]) == 0
    assert env["fake"].apply_count == 0
    assert pd.derive_states(pd.read_ledger())[queued_did]["state"] == "cancelled"


def test_duplicate_cancel_ledger_failure_keeps_queue_and_errors(env, monkeypatch):
    content_hash = "a" * 64
    pd.append_ledger("a" * 16, "demo-app", "sess-1", "sent",
                     {"content_hash": content_hash, "base": "b",
                      "type": "review-fix"})
    did2 = "b" * 16
    pd.queue_package(
        did2, "demo-app", {"session": "sess-1"}, "review-fix", "b",
        content_hash,
        pd.build_package(did2, "review-fix", "demo-app", "b",
                         content_hash, "body"), "max_active")

    def boom(*a, **kw):
        raise OSError("ledger full")

    monkeypatch.setattr(pd, "append_ledger_if_current", boom)
    assert pd.main(["flush"]) == 1
    assert pd.derive_states(pd.read_ledger())[did2]["state"] == "queued"
    assert list((env["tmp"] / "queue").glob(f"{did2}.json"))


def test_parse_report_preceding_other_blocks_own_marker_internal_closing():
    did = "0123456789abcdef"
    other = "fedcba9876543210"
    cases = [
        f"id:{other}\n[pi-dispatch-report] id:{did}\nstatus: done\n",
        f"# id:{other}\n[pi-dispatch-report] id:{did}\nstatus: done\n",
        f"note id:{other}\n[pi-dispatch-report] id:{did}\nstatus: done\n",
        f"id:{other}\n[pi-dispatch-report]\nid:{did}\nstatus: done\n",
        f"id:{other}\n[pi-dispatch-report]\nstatus: done\ncommits: x\n"
        f"[pi-dispatch-report] Report id:{did}\n",
        f"id:{other}\n[pi-dispatch-report] id:{did}\\nstatus: done\\ncommits: x",
    ]
    for text in cases:
        assert pd.parse_report(text, did) is None, text


def test_send_fetch_failure_preflight_missing_or_model_mismatch(env, monkeypatch):
    reg = json.loads((env["tmp"] / "registry.json").read_text())
    reg["projects"]["demo-app"]["session"] = "sess-missing"
    (env["tmp"] / "registry.json").write_text(json.dumps(reg), encoding="utf-8")
    monkeypatch.setattr(pd, "fetch_messages",
                        lambda session, cwd, **kw: (_ for _ in ()).throw(
                            RuntimeError("messages down")))
    assert pd.main(send_args(env["body"])) == 3
    assert env["fake"].apply_count == 0
    reg["projects"]["demo-app"]["session"] = "sess-1"
    reg["projects"]["demo-app"]["expected_model"] = "provider-a/model-x"
    env["fake"].statuses["sess-1"]["model"] = {
        "provider": "provider-b", "id": "model-y"}
    (env["tmp"] / "registry.json").write_text(json.dumps(reg), encoding="utf-8")

    def flaky_fetch(session, cwd, limit=None):
        if session == "sess-missing":
            raise RuntimeError("messages down")
        if limit == 1:
            return []
        raise RuntimeError("messages down")

    monkeypatch.setattr(pd, "fetch_messages", flaky_fetch)
    assert pd.main(send_args(env["body"])) == 3


def test_record_failed_duplicate_cancels_instead_of_quarantine(env, monkeypatch):
    env["fake"].statuses["sess-1"] = _idle_status()
    reg = json.loads((env["tmp"] / "registry.json").read_text())
    reg["projects"]["demo-app"]["max_active"] = 2
    (env["tmp"] / "registry.json").write_text(json.dumps(reg), encoding="utf-8")
    content_hash = "a" * 64
    monkeypatch.setattr(pd, "apply_message", lambda *a, **kw: "applied")
    real_append = pd.append_ledger_if_current
    state = {"failed_once": False}

    def flaky_append(*a, **kw):
        if not state["failed_once"]:
            state["failed_once"] = True
            raise OSError("ledger full")
        return real_append(*a, **kw)

    monkeypatch.setattr(pd, "append_ledger_if_current", flaky_append)
    for did in ("a" * 16, "b" * 16):
        pd.queue_package(
            did, "demo-app", {"session": "sess-1"}, "review-fix", "b",
            content_hash,
            pd.build_package(did, "review-fix", "demo-app", "b",
                             content_hash, "body"), "max_active")
    assert pd.main(["flush"]) == 1
    states = pd.derive_states(pd.read_ledger())
    assert states["a" * 16]["state"] == "sent"
    assert states["b" * 16]["state"] == "cancelled"
    qdir = env["tmp"] / "queue"
    assert not list(qdir.glob("*.json"))
    assert not list(qdir.glob("*.failed"))


def test_flush_structural_scattered_goal_and_duplicate_header_fields(env, capsys):
    did = "a" * 16
    content_hash = "a" * 64
    goal_path = "/tmp/real-goal.md"
    first = (f"/goal Read {goal_path} and complete the work exactly as "
             "instructed there.")
    bad_pkg = pd.packages_dir() / f"{did}.txt"
    bad_pkg.parent.mkdir(parents=True, exist_ok=True)
    bad_pkg.write_text(
        f"{first}\n[pi-dispatch-report]\nid:{did}\n(hash:{content_hash[:12]})\n",
        encoding="utf-8")
    qdir = pd.queue_dir(); qdir.mkdir(parents=True, exist_ok=True)
    pd.append_ledger(did, "demo-app", "sess-1", "queued",
                     {"content_hash": content_hash, "base": "b",
                      "type": "spec-impl", "mode": "goal",
                      "goal_path": goal_path})
    (qdir / f"{did}.json").write_text(json.dumps({
        "dispatch_id": did, "project": "demo-app", "session": "sess-1",
        "type": "spec-impl", "base": "b", "content_hash": content_hash,
        "package_file": str(bad_pkg),
        "extra": {"mode": "goal", "goal_path": goal_path}}), encoding="utf-8")
    assert pd.main(["flush"]) == 1
    assert env["fake"].apply_count == 0
    (qdir / f"{did}.json").unlink()
    # normal package duplicate header id must be rejected
    did2 = "b" * 16
    dup_pkg = pd.packages_dir() / f"{did2}.txt"
    dup_pkg.write_text(
        f"[pi-dispatch] id:{'f' * 16} type:review-fix project:demo-app "
        f"base:b hash:{'b' * 12} id:{did2}\n---\nbody\n", encoding="utf-8")
    pd.append_ledger(did2, "demo-app", "sess-1", "queued",
                     {"content_hash": "b" * 64, "base": "b",
                      "type": "review-fix"})
    (qdir / f"{did2}.json").write_text(json.dumps({
        "dispatch_id": did2, "project": "demo-app", "session": "sess-1",
        "type": "review-fix", "base": "b", "content_hash": "b" * 64,
        "package_file": str(dup_pkg), "extra": {}}), encoding="utf-8")
    assert pd.main(["flush"]) == 1
    assert env["fake"].apply_count == 0
    assert "package header does not match" in capsys.readouterr().out


def test_parse_report_literal_dedicated_prefixed_lines():
    did = "0123456789abcdef"
    for header in [f"# id:{did}", f"**Report** id:{did}",
                   f"(Report) id:{did}", f"(id:{did})"]:
        real = f"[pi-dispatch-report]\n{header}\nstatus: done\ncommits: abc\n"
        lit = f"[pi-dispatch-report]\\n{header}\\nstatus: done\\ncommits: abc"
        r1 = pd.parse_report(real, did)
        r2 = pd.parse_report(lit, did)
        assert r1 and r1["status"] == "done", header
        assert r2 and r2["status"] == "done", header


def test_dedicated_id_token_large_prefix_linear():
    did = "0123456789abcdef"
    line = " *" * 40000 + f" id:{did}"
    text = f"[pi-dispatch-report]\n{line}\nstatus: done\ncommits: abc\n"
    start = time.monotonic()
    rep = pd.parse_report(text, did)
    elapsed = time.monotonic() - start
    assert rep["status"] == "done"
    assert elapsed < 1.0


# ---------------------------------------------------------------- review fixes 17
def test_parse_goal_report_rejects_other_id_fallback():
    did = "0123456789abcdef"
    other = "fedcba9876543210"
    t1 = (f"Goal complete: id:{other} [pi-dispatch-report] id:{did}\n"
          "status: done\ncommits: x\n")
    assert pd.parse_goal_report(t1, did) is None
    t2 = (f"Goal complete: [pi-dispatch-report] id:{other}\n"
          "status: blocked\n"
          f"unresolved: id:{did} pending\n")
    assert pd.parse_goal_report(t2, did) is None
    own = (f"Goal complete: [pi-dispatch-report] id:{did}\n"
           "status: blocked\nunresolved: none\n")
    rep = pd.parse_goal_report(own, did)
    assert rep["status"] == "blocked"


def test_parse_report_marker_line_prefix_other_blocks_own_positions():
    did = "0123456789abcdef"
    other = "fedcba9876543210"
    cases = [
        f"id:{other} [pi-dispatch-report] id:{did}\nstatus: done\n",
        f"id:{other} [pi-dispatch-report]\nid:{did}\nstatus: done\n",
        f"id:{other} [pi-dispatch-report]\nstatus: done\ncommits: x\n"
        f"[pi-dispatch-report] Report id:{did}\n",
    ]
    for text in cases:
        assert pd.parse_report(text, did) is None, text
    prose = pd.parse_report(
        f"Goal complete: [pi-dispatch-report] id:{did}\n"
        "status: done\ncommits: abc\n", did)
    assert prose["status"] == "done"


def test_flush_allows_resend_after_abandoned_same_hash(env):
    env["fake"].statuses["sess-1"] = _idle_status()
    content_hash = "a" * 64
    old_did = "a" * 16
    pd.append_ledger(old_did, "demo-app", "sess-1", "abandoned",
                     {"content_hash": content_hash, "base": "b",
                      "type": "review-fix"})
    env["fake"].messages["sess-1"].append(
        _msg("user", pd.build_package(old_did, "review-fix", "demo-app",
                                      "b", content_hash, "body")))
    new_did = "b" * 16
    pd.queue_package(
        new_did, "demo-app", {"session": "sess-1"}, "review-fix", "b",
        content_hash,
        pd.build_package(new_did, "review-fix", "demo-app", "b",
                         content_hash, "body"), "max_active")
    assert pd.main(["flush"]) == 0
    assert env["fake"].apply_count == 1
    states = pd.derive_states(pd.read_ledger())
    assert states[old_did]["state"] == "abandoned"
    assert states[new_did]["state"] == "sent"


def test_record_failed_applied_recovers_sent_and_report(env, monkeypatch, capsys):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(send_args(env["body"])) == 4
    did = _sent_dispatch_id(env)
    env["fake"].set_idle("sess-1")
    monkeypatch.setattr(pd, "apply_message", lambda *a, **kw: "applied")
    real_append = pd.append_ledger_if_current
    state = {"failed": False}

    def flaky_append(*a, **kw):
        if not state["failed"]:
            state["failed"] = True
            raise OSError("ledger full")
        return real_append(*a, **kw)

    monkeypatch.setattr(pd, "append_ledger_if_current", flaky_append)
    assert pd.main(["flush"]) == 1
    states = pd.derive_states(pd.read_ledger())
    assert states[did]["state"] == "sent"
    env["fake"].inject_assistant("sess-1", REPORT.format(did=did))
    assert pd.main(["collect"]) == 0
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "replied"


def test_already_present_ledger_failure_recovers_via_collect(env, monkeypatch):
    env["fake"].statuses["sess-1"] = _idle_status()
    content_hash = "a" * 64
    did = "a" * 16
    pkg = pd.build_package(did, "review-fix", "demo-app", "b",
                           content_hash, "body")
    env["fake"].messages["sess-1"].append(_msg("user", pkg))
    pd.queue_package(did, "demo-app", {"session": "sess-1"}, "review-fix",
                     "b", content_hash, pkg, "max_active")
    real_append = pd.append_ledger_if_current
    fail = {"on": True}

    def flaky_append(*a, **kw):
        if fail["on"]:
            raise OSError("ledger full")
        return real_append(*a, **kw)

    monkeypatch.setattr(pd, "append_ledger_if_current", flaky_append)
    assert pd.main(["flush"]) == 1
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "queued"
    qdir = env["tmp"] / "queue"
    assert list(qdir.glob("*.failed"))
    fail["on"] = False
    env["fake"].inject_assistant("sess-1", REPORT.format(did=did))
    assert pd.main(["collect"]) == 0
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "replied"
    assert not list(qdir.glob("*.failed"))


def test_orphan_duplicate_queue_is_removed(env, capsys):
    env["fake"].statuses["sess-1"] = _idle_status()
    pd.append_ledger("z" * 16, "demo-app", "sess-1", "cancelled", {})
    content_hash = "a" * 64
    existing = "a" * 16
    env["fake"].messages["sess-1"].append(
        _msg("user", pd.build_package(existing, "review-fix", "demo-app",
                                      "b", content_hash, "body")))
    did = "b" * 16
    pkg_path = pd.packages_dir() / f"{did}.txt"
    pkg_path.parent.mkdir(parents=True, exist_ok=True)
    pkg_text = pd.build_package(did, "review-fix", "demo-app", "b",
                                content_hash, "body")
    pkg_path.write_text(pkg_text, encoding="utf-8")
    qdir = pd.queue_dir(); qdir.mkdir(parents=True, exist_ok=True)
    qpath = qdir / f"{did}.json"
    qpath.write_text(json.dumps({
        "dispatch_id": did, "project": "demo-app", "session": "sess-1",
        "type": "review-fix", "base": "b", "content_hash": content_hash,
        "package_file": str(pkg_path), "extra": {}}), encoding="utf-8")
    assert pd.main(["flush"]) == 1
    assert not qpath.exists()
    assert env["fake"].apply_count == 0
    assert "removed orphan queue file" in capsys.readouterr().err


def test_flush_reconciles_unknown_blocker_before_same_unknown_hold(env):
    env["fake"].statuses["sess-1"] = _idle_status()
    reg = json.loads((env["tmp"] / "registry.json").read_text())
    reg["projects"]["demo-app"]["max_active"] = 2
    (env["tmp"] / "registry.json").write_text(json.dumps(reg), encoding="utf-8")
    content_hash = "a" * 64
    old_did = "a" * 16
    _append_old_event(env, old_did, "unknown", 3600,
                      {"content_hash": content_hash, "base": "b",
                       "type": "review-fix"})
    new_did = "b" * 16
    pd.queue_package(
        new_did, "demo-app", {"session": "sess-1"}, "review-fix", "b",
        content_hash,
        pd.build_package(new_did, "review-fix", "demo-app", "b",
                         content_hash, "body"), "max_active")
    assert pd.main(["flush"]) == 0
    states = pd.derive_states(pd.read_ledger())
    assert states[old_did]["state"] == "abandoned"
    assert states[new_did]["state"] == "sent"
    assert env["fake"].apply_count == 1


def test_cancel_unlink_failure_cleans_on_next_flush(env, monkeypatch, capsys):
    env["fake"]["statuses"] if False else None
    env["fake"].statuses["sess-1"] = _idle_status()
    content_hash = "a" * 64
    pd.append_ledger("a" * 16, "demo-app", "sess-1", "sent",
                     {"content_hash": content_hash, "base": "b",
                      "type": "review-fix"})
    did = "b" * 16
    pd.queue_package(
        did, "demo-app", {"session": "sess-1"}, "review-fix", "b",
        content_hash,
        pd.build_package(did, "review-fix", "demo-app", "b",
                         content_hash, "body"), "max_active")
    qfile = env["tmp"] / "queue" / f"{did}.json"
    real_unlink = Path.unlink
    fail = {"on": True}

    def bad_unlink(self, *a, **kw):
        if fail["on"] and self == qfile:
            raise OSError("unlink failed")
        return real_unlink(self, *a, **kw)

    monkeypatch.setattr(Path, "unlink", bad_unlink)
    assert pd.main(["flush"]) == 1
    assert qfile.exists()
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "cancelled"
    fail["on"] = False
    capsys.readouterr()
    assert pd.main(["flush"]) == 0
    assert not qfile.exists()
    assert "invalid queue entry" not in capsys.readouterr().out


def test_flush_cancels_queued_when_goal_package_has_quoted_marker(env):
    content_hash = "a" * 64
    goal_path = "/tmp/real-goal.md"
    did = "a" * 16
    pkg = pd.build_goal_message(did, goal_path, content_hash, "body")
    env["fake"].messages["sess-1"] = [_msg(
        "user",
        f"/goal Read {goal_path} and complete the work exactly as "
        f"instructed there.\n> quoted [pi-dispatch-report] id:{did}\n"
        f"(hash:{content_hash[:12]})\n")]
    pkg_path = pd.packages_dir() / f"{did}.txt"
    pkg_path.parent.mkdir(parents=True, exist_ok=True)
    pkg_path.write_text(pkg, encoding="utf-8")
    qdir = pd.queue_dir(); qdir.mkdir(parents=True, exist_ok=True)
    pd.append_ledger(did, "demo-app", "sess-1", "queued",
                     {"content_hash": content_hash, "base": "b",
                      "type": "spec-impl", "mode": "goal",
                      "goal_path": goal_path})
    (qdir / f"{did}.json").write_text(json.dumps({
        "dispatch_id": did, "project": "demo-app", "session": "sess-1",
        "type": "spec-impl", "base": "b", "content_hash": content_hash,
        "package_file": str(pkg_path),
        "extra": {"mode": "goal", "goal_path": goal_path}}), encoding="utf-8")
    assert pd.main(["flush"]) == 0
    assert env["fake"].apply_count == 0
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "cancelled"


def test_parse_report_repeated_report_dedicated_line_rejected():
    did = "0123456789abcdef"
    real = (f"[pi-dispatch-report]\nReport Report id:{did}\n"
            "status: done\ncommits: abc\n")
    lit = (f"[pi-dispatch-report]\\nReport Report id:{did}\\n"
           "status: done\\ncommits: abc")
    assert pd.parse_report(real, did) is None
    assert pd.parse_report(lit, did) is None


# ---------------------------------------------------------------- review fixes 18
def test_flush_holds_orphan_when_ledger_missing_or_empty(env, capsys):
    env["fake"].statuses["sess-1"] = _idle_status()
    did = "a" * 16
    content_hash = "a" * 64
    pkg_path = pd.packages_dir() / f"{did}.txt"
    pkg_path.parent.mkdir(parents=True, exist_ok=True)
    pkg_path.write_text(pd.build_package(did, "review-fix", "demo-app", "b",
                                         content_hash, "body"),
                        encoding="utf-8")
    qdir = pd.queue_dir(); qdir.mkdir(parents=True, exist_ok=True)
    qfile = qdir / f"{did}.json"
    payload = json.dumps({
        "dispatch_id": did, "project": "demo-app", "session": "sess-1",
        "type": "review-fix", "base": "b", "content_hash": content_hash,
        "package_file": str(pkg_path), "extra": {}})
    qfile.write_text(payload, encoding="utf-8")
    assert pd.main(["flush"]) == 1
    assert env["fake"].apply_count == 0
    assert qfile.exists()
    assert "ledger file missing or empty" in capsys.readouterr().err
    (env["tmp"] / "ledger.jsonl").write_text("  \n", encoding="utf-8")
    assert pd.main(["flush"]) == 1
    assert qfile.exists()
    capsys.readouterr()
    pd.append_ledger("z" * 16, "demo-app", "sess-1", "cancelled", {})
    env["fake"].messages["sess-1"].append(
        _msg("user", pd.build_package(did, "review-fix", "demo-app", "b",
                                      content_hash, "body")))
    assert pd.main(["flush"]) == 1
    assert env["fake"].apply_count == 0
    assert not qfile.exists()
    assert "removed orphan queue file" in capsys.readouterr().err


def test_recovery_requires_explicit_recover_event(env, monkeypatch, capsys):
    env["fake"].statuses["sess-1"] = _idle_status()
    did = "a" * 16
    content_hash = "a" * 64
    pd.append_ledger(did, "demo-app", "sess-1", "queued",
                     {"content_hash": content_hash, "base": "b",
                      "type": "review-fix"})
    qdir = pd.queue_dir(); qdir.mkdir(parents=True, exist_ok=True)
    failed = qdir / f"{did}.json.failed"
    failed.write_text(json.dumps({"dispatch_id": did,
                                  "quarantined": True}), encoding="utf-8")
    (qdir / f"{did}.json").write_text("{}", encoding="utf-8")
    assert pd.main(["collect"]) == 1
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "queued"
    assert failed.exists()
    assert "no valid recover_event" in capsys.readouterr().err


def test_unapplied_duplicate_quarantine_recovers_cancelled(env, monkeypatch):
    env["fake"].statuses["sess-1"] = _idle_status()
    reg = json.loads((env["tmp"] / "registry.json").read_text())
    reg["projects"]["demo-app"]["max_active"] = 2
    (env["tmp"] / "registry.json").write_text(json.dumps(reg), encoding="utf-8")
    content_hash = "a" * 64
    monkeypatch.setattr(pd, "apply_message", lambda *a, **kw: "applied")
    real_append = pd.append_ledger_if_current
    fail = {"on": True}

    def flaky_append(*a, **kw):
        if fail["on"]:
            raise OSError("ledger full")
        return real_append(*a, **kw)

    monkeypatch.setattr(pd, "append_ledger_if_current", flaky_append)
    for did in ("a" * 16, "b" * 16):
        pd.queue_package(
            did, "demo-app", {"session": "sess-1"}, "review-fix", "b",
            content_hash,
            pd.build_package(did, "review-fix", "demo-app", "b",
                             content_hash, "body"), "max_active")
    assert pd.main(["flush"]) == 1
    fail["on"] = False
    assert pd.main(["collect"]) == 0
    states = pd.derive_states(pd.read_ledger())
    assert states["a" * 16]["state"] == "sent"
    assert states["b" * 16]["state"] == "cancelled"


def test_unknown_recovery_marker_rewrite_failure_not_sent(env, monkeypatch, capsys):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(send_args(env["body"])) == 4
    did = _sent_dispatch_id(env)
    env["fake"].set_idle("sess-1")
    monkeypatch.setattr(pd, "apply_message", lambda *a, **kw: "unknown")
    real_append = pd.append_ledger_if_current
    fail = {"on": True}

    def flaky_append(*a, **kw):
        if fail["on"]:
            raise OSError("ledger full")
        return real_append(*a, **kw)

    monkeypatch.setattr(pd, "append_ledger_if_current", flaky_append)
    real_atomic = pd._atomic_write_text

    def fail_failed_marker(path, text):
        if str(path).endswith(".failed"):
            raise OSError("marker rewrite failed")
        return real_atomic(path, text)

    monkeypatch.setattr(pd, "_atomic_write_text", fail_failed_marker)
    assert pd.main(["flush"]) == 1
    fail["on"] = False
    assert pd.main(["collect"]) == 1
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "queued"
    assert "no valid recover_event" in capsys.readouterr().err


def test_flush_cancels_resend_when_session_package_id_is_orphan(env):
    env["fake"].statuses["sess-1"] = _idle_status()
    content_hash = "a" * 64
    orphan = "c" * 16
    env["fake"].messages["sess-1"].append(
        _msg("user", pd.build_package(orphan, "review-fix", "demo-app",
                                      "b", content_hash, "body")))
    pd.append_ledger("a" * 16, "demo-app", "sess-1", "abandoned",
                     {"content_hash": content_hash, "base": "b",
                      "type": "review-fix"})
    did = "b" * 16
    pd.queue_package(
        did, "demo-app", {"session": "sess-1"}, "review-fix", "b",
        content_hash,
        pd.build_package(did, "review-fix", "demo-app", "b",
                         content_hash, "body"), "max_active")
    assert pd.main(["flush"]) == 0
    assert env["fake"].apply_count == 0
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "cancelled"


def test_parse_report_marker_line_own_other_tokens_ambiguous():
    did = "0123456789abcdef"
    other = "fedcba9876543210"
    cases = [
        f"id:{did} id:{other} [pi-dispatch-report] id:{did}\n"
        "status: done\n",
        f"[pi-dispatch-report] id:{did} id:{other}\nstatus: done\n",
        f"[pi-dispatch-report] id:{did} id:{other}\\nstatus: done\\n"
        "commits: x",
    ]
    for text in cases:
        assert pd.parse_report(text, did) is None, text


def test_recovery_ignores_mismatched_marker_filename(env, capsys):
    env["fake"].statuses["sess-1"] = _idle_status()
    did = "a" * 16
    content_hash = "a" * 64
    pd.append_ledger(did, "demo-app", "sess-1", "queued",
                     {"content_hash": content_hash, "base": "b",
                      "type": "review-fix"})
    qdir = pd.queue_dir(); qdir.mkdir(parents=True, exist_ok=True)
    (qdir / f"{did}.json").write_text("{}", encoding="utf-8")
    other_q = qdir / "wrong.json"
    other_q.write_text("{}", encoding="utf-8")
    failed = qdir / "wrong.json.failed"
    failed.write_text(json.dumps({"dispatch_id": did,
                                  "recover_event": "sent"}), encoding="utf-8")
    assert pd.main(["collect"]) == 1
    assert other_q.exists()
    assert failed.exists()
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "queued"
    assert "does not match dispatch_id" in capsys.readouterr().err


def test_corrupted_quarantine_marker_surfaces_error(env, capsys):
    env["fake"].statuses["sess-1"] = _idle_status()
    did = "a" * 16
    content_hash = "a" * 64
    pd.append_ledger(did, "demo-app", "sess-1", "queued",
                     {"content_hash": content_hash, "base": "b",
                      "type": "review-fix"})
    qdir = pd.queue_dir(); qdir.mkdir(parents=True, exist_ok=True)
    (qdir / f"{did}.json").write_text("{}", encoding="utf-8")
    failed = qdir / f"{did}.json.failed"
    failed.write_text("{not json", encoding="utf-8")
    assert pd.main(["collect"]) == 1
    assert failed.exists()
    assert "unreadable quarantine marker" in capsys.readouterr().err


# ---------------------------------------------------------------- review fixes 19
def test_flush_holds_orphan_when_ledger_has_read_errors(env, capsys):
    env["fake"].statuses["sess-1"] = _idle_status()
    ledger = env["tmp"] / "ledger.jsonl"
    ledger.write_text("{torn line\n", encoding="utf-8")
    pd.append_ledger("z" * 16, "demo-app", "sess-1", "cancelled", {})
    did = "a" * 16
    content_hash = "a" * 64
    pkg_path = pd.packages_dir() / f"{did}.txt"
    pkg_path.parent.mkdir(parents=True, exist_ok=True)
    pkg_path.write_text(pd.build_package(did, "review-fix", "demo-app", "b",
                                         content_hash, "body"),
                        encoding="utf-8")
    qdir = pd.queue_dir(); qdir.mkdir(parents=True, exist_ok=True)
    qfile = qdir / f"{did}.json"
    qfile.write_text(json.dumps({
        "dispatch_id": did, "project": "demo-app", "session": "sess-1",
        "type": "review-fix", "base": "b", "content_hash": content_hash,
        "package_file": str(pkg_path), "extra": {}}), encoding="utf-8")
    assert pd.main(["flush"]) == 1
    assert qfile.exists()
    assert env["fake"].apply_count == 0
    assert "ledger has read errors" in capsys.readouterr().err


def test_flush_cancels_when_goal_package_id_is_missing(env):
    env["fake"].statuses["sess-1"] = _idle_status()
    content_hash = "a" * 64
    goal_path = "/tmp/real-goal.md"
    first = (f"/goal Read {goal_path} and complete the work exactly as "
             "instructed there.")
    env["fake"].messages["sess-1"].append(_msg(
        "user", f"{first}\n[pi-dispatch-report]\n(hash:{content_hash[:12]})"))
    pd.append_ledger("a" * 16, "demo-app", "sess-1", "abandoned",
                     {"content_hash": content_hash, "base": "b",
                      "type": "spec-impl", "mode": "goal",
                      "goal_path": goal_path})
    did = "b" * 16
    pkg = pd.build_goal_message(did, goal_path, content_hash, "body")
    pd.queue_package(did, "demo-app", {"session": "sess-1"}, "spec-impl",
                     "b", content_hash, pkg, "max_active",
                     {"mode": "goal", "goal_path": goal_path})
    assert pd.main(["flush"]) == 0
    assert env["fake"].apply_count == 0
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "cancelled"


def test_flush_cancels_when_normal_header_has_duplicate_id(env):
    env["fake"].statuses["sess-1"] = _idle_status()
    content_hash = "a" * 64
    other = "c" * 16
    text = (f"[pi-dispatch] id:{other} type:review-fix project:demo-app "
            f"base:b hash:{content_hash[:12]} id:{'a' * 16}\n---\nbody\n")
    env["fake"].messages["sess-1"].append(_msg("user", text))
    pd.append_ledger(other, "demo-app", "sess-1", "abandoned",
                     {"content_hash": content_hash, "base": "b",
                      "type": "review-fix"})
    did = "b" * 16
    pd.queue_package(
        did, "demo-app", {"session": "sess-1"}, "review-fix", "b",
        content_hash,
        pd.build_package(did, "review-fix", "demo-app", "b",
                         content_hash, "body"), "max_active")
    assert pd.main(["flush"]) == 0
    assert env["fake"].apply_count == 0
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "cancelled"


def test_parse_report_preceding_line_own_and_other_rejected():
    did = "0123456789abcdef"
    other = "fedcba9876543210"
    cases = [
        f"id:{did} id:{other}\n[pi-dispatch-report] id:{did}\nstatus: done\n",
        f"note id:{did} id:{other}\n[pi-dispatch-report] id:{did}\n"
        "status: done\n",
        f"id:{did} id:{other}\n[pi-dispatch-report] id:{did}\\n"
        "status: done\\ncommits: x",
    ]
    for text in cases:
        assert pd.parse_report(text, did) is None, text
    good = pd.parse_report(
        f"id:{did}\n[pi-dispatch-report]\nstatus: done\ncommits: abc\n", did)
    assert good["status"] == "done"


def test_parse_report_closing_marker_own_and_other_rejected():
    did = "0123456789abcdef"
    other = "fedcba9876543210"
    cases = [
        f"[pi-dispatch-report]\nstatus: done\ncommits: abc\n"
        f"[pi-dispatch-report] id:{did} id:{other}\n",
        f"[pi-dispatch-report]\\nstatus: done\\ncommits: abc\\n"
        f"[pi-dispatch-report] id:{did} id:{other}",
    ]
    for text in cases:
        assert pd.parse_report(text, did) is None, text


def test_flush_removes_queue_for_missing_project(env, capsys):
    env["fake"].statuses["sess-1"] = _idle_status()
    did = "a" * 16
    pd.append_ledger("z" * 16, "demo-app", "sess-1", "cancelled", {})
    qdir = pd.queue_dir(); qdir.mkdir(parents=True, exist_ok=True)
    content_hash = "a" * 64
    pkg_path = pd.packages_dir() / f"{did}.txt"
    pkg_path.parent.mkdir(parents=True, exist_ok=True)
    pkg_path.write_text(pd.build_package(did, "review-fix", "gone", "b",
                                         content_hash, "body"),
                        encoding="utf-8")
    qdir = pd.queue_dir(); qdir.mkdir(parents=True, exist_ok=True)
    qfile = qdir / f"{did}.json"
    qfile.write_text(json.dumps({
        "dispatch_id": did, "project": "gone", "session": "sess-1",
        "type": "review-fix", "base": "b", "content_hash": content_hash,
        "package_file": str(pkg_path), "extra": {}}), encoding="utf-8")
    assert pd.main(["flush"]) == 1
    assert not qfile.exists()
    assert "invalid project" in capsys.readouterr().out


def test_parse_report_header_own_internal_dedicated_other_rejected():
    did = "0123456789abcdef"
    other = "fedcba9876543210"
    real = (f"[pi-dispatch-report] id:{did}\nstatus: done\n"
            f"id:{other}\ncommits: abc\n")
    lit = (f"[pi-dispatch-report] id:{did}\\nstatus: done\\n"
           f"id:{other}\\ncommits: abc")
    assert pd.parse_report(real, did) is None
    assert pd.parse_report(lit, did) is None


# ---------------------------------------------------------------- review fixes 20
def test_flush_holds_when_ledger_has_torn_cancelled_line(env, capsys):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(send_args(env["body"])) == 4
    did = _sent_dispatch_id(env)
    env["fake"].set_idle("sess-1")
    with open(env["tmp"] / "ledger.jsonl", "a", encoding="utf-8") as f:
        f.write('{"dispatch_id": "x", "event": "cancelled", "detail": {\n')
    assert pd.main(["flush"]) == 1
    assert env["fake"].apply_count == 0
    assert list((env["tmp"] / "queue").glob(f"{did}.json"))
    assert "ledger has read errors" in capsys.readouterr().err


def test_flush_holds_queued_entry_when_project_missing(env, capsys):
    env["fake"].streaming = True
    env["fake"].add_session("sess-1")
    assert pd.main(send_args(env["body"])) == 4
    did = _sent_dispatch_id(env)
    env["fake"].set_idle("sess-1")
    reg = json.loads((env["tmp"] / "registry.json").read_text())
    del reg["projects"]["demo-app"]
    (env["tmp"] / "registry.json").write_text(json.dumps(reg), encoding="utf-8")
    assert pd.main(["flush"]) == 1
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "queued"
    assert list((env["tmp"] / "queue").glob(f"{did}.json"))
    assert "held" in capsys.readouterr().err


def test_flush_holds_bad_meta_queued_and_removes_orphan(env, capsys):
    env["fake"].statuses["sess-1"] = _idle_status()
    did = "a" * 16
    pd.append_ledger(did, "demo-app", "sess-1", "queued",
                     {"content_hash": "a" * 64, "base": "b",
                      "type": "review-fix"})
    qdir = pd.queue_dir(); qdir.mkdir(parents=True, exist_ok=True)
    bad = qdir / f"{did}.json"
    bad.write_text(json.dumps({"dispatch_id": did}), encoding="utf-8")
    assert pd.main(["flush"]) == 1
    assert bad.exists()
    assert "held" in capsys.readouterr().err
    bad.unlink()
    orphan = qdir / f"{'b' * 16}.json"
    orphan.write_text(json.dumps({"dispatch_id": "b" * 16}),
                      encoding="utf-8")
    assert pd.main(["flush"]) == 1
    assert not orphan.exists()


def test_flush_cancels_when_goal_marker_has_own_and_other_ids(env):
    env["fake"].statuses["sess-1"] = _idle_status()
    content_hash = "a" * 64
    goal_path = "/tmp/real-goal.md"
    other = "c" * 16
    first = (f"/goal Read {goal_path} and complete the work exactly as "
             "instructed there.")
    env["fake"].messages["sess-1"].append(_msg(
        "user", f"{first}\n[pi-dispatch-report] id:{'a' * 16} id:{other}\n"
                f"(hash:{content_hash[:12]})"))
    pd.append_ledger("a" * 16, "demo-app", "sess-1", "abandoned",
                     {"content_hash": content_hash, "base": "b",
                      "type": "spec-impl", "mode": "goal",
                      "goal_path": goal_path})
    did = "b" * 16
    pd.queue_package(did, "demo-app", {"session": "sess-1"}, "spec-impl",
                     "b", content_hash,
                     pd.build_goal_message(did, goal_path, content_hash, "b"),
                     "max_active",
                     {"mode": "goal", "goal_path": goal_path})
    assert pd.main(["flush"]) == 0
    assert env["fake"].apply_count == 0
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "cancelled"


@pytest.mark.parametrize("header", [
    "type:wrong project:demo-app base:b hash:{h} id:{did}",
    "type:review-fix project:demo-app hash:{h} id:{did}",
    "type:review-fix project:demo-app base:b hash:{h} hash:{h} id:{did}",
])
def test_flush_cancels_when_normal_header_fields_ambiguous(env, header):
    env["fake"].statuses["sess-1"] = _idle_status()
    content_hash = "a" * 64
    other = "c" * 16
    h = content_hash[:12]
    first = f"[pi-dispatch] id:{other} " + header.format(h=h, did="a" * 16)
    env["fake"].messages["sess-1"].append(_msg("user", first + "\n---\nbody\n"))
    pd.append_ledger(other, "demo-app", "sess-1", "abandoned",
                     {"content_hash": content_hash, "base": "b",
                      "type": "review-fix"})
    did = "b" * 16
    pd.queue_package(did, "demo-app", {"session": "sess-1"}, "review-fix",
                     "b", content_hash,
                     pd.build_package(did, "review-fix", "demo-app", "b",
                                      content_hash, "body"), "max_active")
    assert pd.main(["flush"]) == 0
    assert env["fake"].apply_count == 0
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "cancelled"


def test_parse_report_internal_line_own_and_other_rejected():
    did = "0123456789abcdef"
    other = "fedcba9876543210"
    real = (f"[pi-dispatch-report] id:{did}\nstatus: done\n"
            f"note id:{did} id:{other}\ncommits: abc\n")
    bare = (f"[pi-dispatch-report]\nid:{did}\nstatus: done\n"
            f"note id:{did} id:{other}\ncommits: abc\n")
    lit = (f"[pi-dispatch-report] id:{did}\\nstatus: done\\n"
           f"note id:{did} id:{other}\\ncommits: abc")
    assert pd.parse_report(real, did) is None
    assert pd.parse_report(bare, did) is None
    assert pd.parse_report(lit, did) is None


def test_collect_no_targets_still_surfaces_marker_error(env, capsys):
    pd.append_ledger("z" * 16, "demo-app", "sess-1", "cancelled", {})
    qdir = pd.queue_dir(); qdir.mkdir(parents=True, exist_ok=True)
    (qdir / "a.json.failed").write_text("{not json", encoding="utf-8")
    assert pd.main(["collect"]) == 1
    assert "unreadable quarantine marker" in capsys.readouterr().err


def test_watch_surfaces_quarantine_error_without_queue(env, capsys):
    qdir = pd.queue_dir(); qdir.mkdir(parents=True, exist_ok=True)
    (qdir / "a.json.failed").write_text("{not json", encoding="utf-8")
    assert pd.main(["watch"]) == 1
    out = capsys.readouterr().out
    line = [l for l in out.splitlines() if l.startswith("{")][-1]
    data = json.loads(line)
    assert any(e["stage"] == "quarantine" for e in data["errors"])


def test_collect_cleans_stale_quarantine_marker(env, capsys):
    did = "a" * 16
    pd.append_ledger(did, "demo-app", "sess-1", "cancelled", {})
    qdir = pd.queue_dir(); qdir.mkdir(parents=True, exist_ok=True)
    failed = qdir / f"{did}.json.failed"
    failed.write_text(json.dumps({"dispatch_id": did,
                                  "recover_event": "sent"}), encoding="utf-8")
    assert pd.main(["collect"]) == 0
    assert not failed.exists()


def test_watch_initial_missing_ledger_does_not_replay_history(env, capsys):
    assert not (env["tmp"] / "ledger.jsonl").exists()
    assert pd.main(["watch"]) == 0
    capsys.readouterr()
    state0 = json.loads((env["tmp"] / "watch_state.json").read_text())
    cutoff = state0["seed_cutoff"]
    assert state0["seed_pending"] is True
    did = "a" * 16
    rec = {
        "ts": datetime.datetime.fromtimestamp(
            cutoff - 100, datetime.timezone.utc).isoformat(),
        "dispatch_id": did, "project": "demo-app", "session": "sess-1",
        "event": "cancelled", "detail": {}}
    (env["tmp"] / "ledger.jsonl").write_text(
        json.dumps(rec) + "\n", encoding="utf-8")
    assert pd.main(["watch"]) == 0
    out = capsys.readouterr().out
    line = [l for l in out.splitlines() if l.startswith("{")][-1]
    data = json.loads(line)
    assert data["transitions"] == []
    state = json.loads((env["tmp"] / "watch_state.json").read_text())
    assert did in state["notified"]
    assert state.get("seed_pending") is False


# ---------------------------------------------------------------- review fixes 21
def test_flush_recovery_refreshes_states_before_max_active(env):
    env["fake"].statuses["sess-1"] = _idle_status()
    content_hash = "a" * 64
    did_a = "a" * 16
    pd.append_ledger(did_a, "demo-app", "sess-1", "queued",
                     {"content_hash": content_hash, "base": "b",
                      "type": "review-fix"})
    qdir = pd.queue_dir(); qdir.mkdir(parents=True, exist_ok=True)
    (qdir / f"{did_a}.json.failed").write_text(json.dumps({
        "dispatch_id": did_a, "recover_event": "sent"}), encoding="utf-8")
    did_b = "b" * 16
    pd.queue_package(did_b, "demo-app", {"session": "sess-1"}, "review-fix",
                     "b", "b" * 64,
                     pd.build_package(did_b, "review-fix", "demo-app", "b",
                                      "b" * 64, "body2"), "max_active")
    assert pd.main(["flush"]) == 0
    states = pd.derive_states(pd.read_ledger())
    assert states[did_a]["state"] == "sent"
    assert states[did_b]["state"] == "queued"
    assert env["fake"].apply_count == 0


def test_flush_holds_invalid_json_and_non_dict_for_queued(env, capsys):
    env["fake"].statuses["sess-1"] = _idle_status()
    qdir = pd.queue_dir(); qdir.mkdir(parents=True, exist_ok=True)
    did1 = "a" * 16
    pd.append_ledger(did1, "demo-app", "sess-1", "queued",
                     {"content_hash": "a" * 64, "base": "b",
                      "type": "review-fix"})
    q1 = qdir / f"{did1}.json"
    q1.write_text("{torn", encoding="utf-8")
    assert pd.main(["flush"]) == 1
    assert q1.exists()
    assert "held" in capsys.readouterr().err
    q1.unlink()
    did2 = "b" * 16
    pd.append_ledger(did2, "demo-app", "sess-1", "queued",
                     {"content_hash": "b" * 64, "base": "b",
                      "type": "review-fix"})
    q2 = qdir / f"{did2}.json"
    q2.write_text("[]", encoding="utf-8")
    capsys.readouterr()
    assert pd.main(["flush"]) == 1
    assert q2.exists()
    assert "held" in capsys.readouterr().err


def test_flush_holds_bad_meta_when_filename_did_is_queued(env):
    env["fake"].statuses["sess-1"] = _idle_status()
    did = "a" * 16
    pd.append_ledger(did, "demo-app", "sess-1", "queued",
                     {"content_hash": "a" * 64, "base": "b",
                      "type": "review-fix"})
    qdir = pd.queue_dir(); qdir.mkdir(parents=True, exist_ok=True)
    qfile = qdir / f"{did}.json"
    qfile.write_text(json.dumps({"dispatch_id": "b" * 16}),
                     encoding="utf-8")
    assert pd.main(["flush"]) == 1
    assert qfile.exists()
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "queued"


def test_collect_refuses_transition_when_ledger_has_errors(env, capsys):
    did = _seed_sent(env)
    env["fake"].messages["sess-1"] = [_msg(
        "user", f"[pi-dispatch] id:{did} type:review-fix"),
        _msg("assistant", REPORT.format(did=did))]
    env["fake"].statuses["sess-1"] = _idle_status()
    path = env["tmp"] / "ledger.jsonl"
    with open(path, "a", encoding="utf-8") as f:
        f.write('{"dispatch_id": "x", "event": "cancelled", "detail": {\n')
    assert pd.main(["collect"]) == 1
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "sent"
    assert "ledger read error" in capsys.readouterr().out


def test_watch_refuses_transition_when_ledger_has_errors(env, capsys):
    did = _seed_sent(env)
    env["fake"].messages["sess-1"] = [_msg(
        "user", f"[pi-dispatch] id:{did} type:review-fix"),
        _msg("assistant", REPORT.format(did=did))]
    env["fake"].statuses["sess-1"] = _idle_status()
    with open(env["tmp"] / "ledger.jsonl", "a", encoding="utf-8") as f:
        f.write('{"dispatch_id": "x", "event": "cancelled", "detail": {\n')
    assert pd.main(["watch"]) == 1
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "sent"
    out = capsys.readouterr().out
    line = [l for l in out.splitlines() if l.startswith("{")][-1]
    data = json.loads(line)
    assert any(e["stage"] == "reconcile" for e in data["errors"])


def test_recovery_deferred_when_ledger_file_missing(env, capsys):
    qdir = pd.queue_dir(); qdir.mkdir(parents=True, exist_ok=True)
    did = "a" * 16
    marker = qdir / f"{did}.json.failed"
    marker.write_text(json.dumps({"dispatch_id": did,
                                  "recover_event": "sent"}), encoding="utf-8")
    assert pd.main(["collect"]) == 1
    assert marker.exists()
    assert "ledger file missing" in capsys.readouterr().err
    assert pd.main(["watch"]) == 1
    assert marker.exists()


def test_stale_invalid_event_marker_is_cleaned(env, capsys):
    did = "a" * 16
    pd.append_ledger(did, "demo-app", "sess-1", "cancelled", {})
    qdir = pd.queue_dir(); qdir.mkdir(parents=True, exist_ok=True)
    marker = qdir / f"{did}.json.failed"
    marker.write_text(json.dumps({"dispatch_id": did,
                                  "recover_event": "bogus"}),
                      encoding="utf-8")
    assert pd.main(["collect"]) == 0
    assert not marker.exists()


def test_watch_empty_ledger_defers_seed_then_notifies_new_terminal(env, capsys):
    ledger = env["tmp"] / "ledger.jsonl"
    ledger.write_text("", encoding="utf-8")
    assert pd.main(["watch"]) == 0
    state = json.loads((env["tmp"] / "watch_state.json").read_text())
    assert state["seed_pending"] is True
    did = "a" * 16
    ts = state["seed_cutoff"] + 100
    ledger.write_text((json.dumps({
        "ts": datetime.datetime.fromtimestamp(
            ts, datetime.timezone.utc).isoformat(),
        "dispatch_id": did, "project": "demo-app", "session": "sess-1",
        "event": "cancelled", "detail": {}}) + "\n"), encoding="utf-8")
    capsys.readouterr()
    assert pd.main(["watch"]) == 0
    out = capsys.readouterr().out
    line = [l for l in out.splitlines() if l.startswith("{")][-1]
    data = json.loads(line)
    assert any(t["dispatch_id"] == did for t in data["transitions"])
    state = json.loads((env["tmp"] / "watch_state.json").read_text())
    assert state["seed_pending"] is False


def test_watch_seed_pending_cutoff_separates_old_and_new(env, capsys):
    assert not (env["tmp"] / "ledger.jsonl").exists()
    assert pd.main(["watch"]) == 0
    state_path = env["tmp"] / "watch_state.json"
    state = json.loads(state_path.read_text())
    assert state["seed_pending"] is True
    cutoff = state["seed_cutoff"]
    old_did = "a" * 16
    new_did = "b" * 16
    ledger = env["tmp"] / "ledger.jsonl"
    def line(did, ts):
        return json.dumps({
            "ts": datetime.datetime.fromtimestamp(
                ts, datetime.timezone.utc).isoformat(),
            "dispatch_id": did, "project": "demo-app", "session": "sess-1",
            "event": "cancelled", "detail": {}}) + "\n"
    ledger.write_text(line(old_did, cutoff - 100) +
                      line(new_did, cutoff + 100), encoding="utf-8")
    capsys.readouterr()
    assert pd.main(["watch"]) == 0
    out = capsys.readouterr().out
    jline = [l for l in out.splitlines() if l.startswith("{")][-1]
    data = json.loads(jline)
    ids = [t["dispatch_id"] for t in data["transitions"]]
    assert new_did in ids and old_did not in ids
    state = json.loads(state_path.read_text())
    assert old_did in state["notified"]


def test_all_invalid_ledger_returns_ledger_error_for_commands(env, capsys):
    (env["tmp"] / "ledger.jsonl").write_text("{bad\n{oops\n", encoding="utf-8")
    for cmd in (["collect"], ["flush"], ["status"]):
        assert pd.main(cmd) == 1
        assert "LEDGER ERROR" in capsys.readouterr().err


def test_watch_recovery_skips_send_lock_without_markers(env):
    lock_path = pd.locks_dir() / "send.lock"
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    lf = open(lock_path, "a+")
    fcntl.flock(lf, fcntl.LOCK_EX)
    result = []
    thread = threading.Thread(target=lambda: result.append(pd.main(["watch"])))
    try:
        thread.start()
        thread.join(timeout=2)
        assert not thread.is_alive()
        assert result == [0]
    finally:
        fcntl.flock(lf, fcntl.LOCK_UN)
        lf.close()


def test_watch_recovery_nonblocking_when_send_lock_held(env, capsys):
    pd.append_ledger("a" * 16, "demo-app", "sess-1", "queued",
                     {"content_hash": "a" * 64, "base": "b",
                      "type": "review-fix"})
    qdir = pd.queue_dir(); qdir.mkdir(parents=True, exist_ok=True)
    marker = qdir / f"{'a' * 16}.json.failed"
    marker.write_text(json.dumps({"dispatch_id": "a" * 16,
                                  "recover_event": "sent"}), encoding="utf-8")
    lock_path = pd.locks_dir() / "send.lock"
    lf = open(lock_path, "a+")
    fcntl.flock(lf, fcntl.LOCK_EX)
    try:
        assert pd.main(["watch"]) == 1
        assert marker.exists()
        out = capsys.readouterr().out
        line = [l for l in out.splitlines() if l.startswith("{")][-1]
        data = json.loads(line)
        assert any("send lock busy" in e.get("error", "")
                   for e in data["errors"])
    finally:
        fcntl.flock(lf, fcntl.LOCK_UN)
        lf.close()


def test_parse_report_literal_field_other_id_and_field_asymmetry():
    did = "0123456789abcdef"
    other = "fedcba9876543210"
    bad = (f"[pi-dispatch-report] id:{did}\\nstatus: done\\n"
           f"id:{other}\\ncommits: abc")
    assert pd.parse_report(bad, did) is None
    good = (f"[pi-dispatch-report] id:{did}\nstatus: done\n"
            f"commits: abc id:{other}\ntests: ok\n")
    rep = pd.parse_report(good, did)
    assert rep["status"] == "done" and rep["tests"] == "ok"
    standalone = (f"[pi-dispatch-report] id:{did}\\nstatus: done\\n"
                  f"commits: abc\\nid:{other}")
    assert pd.parse_report(standalone, did) is None
    reversed_order = (f"[pi-dispatch-report] id:{did}\\nstatus: done\\n"
                      f"commits: abc\\nid:{other} id:{did}\\n"
                      f"tests: ok")
    assert pd.parse_report(reversed_order, did) is None
    in_field = (f"[pi-dispatch-report] id:{did}\\nstatus: done\\n"
                f"commits: abc\\nstatus: ok id:{other}")
    assert pd.parse_report(in_field, did) is None
    fourth = (f"[pi-dispatch-report] id:{did}\\nstatus: done\\n"
              f"commits: abc\\ntests: ok")
    rep4 = pd.parse_report(fourth, did)
    assert rep4["tests"] == "ok"
    reverse = (f"[pi-dispatch-report] id:{did}\\nstatus: done\\n"
               f"note id:{other} id:{did}\\ncommits: abc")
    assert pd.parse_report(reverse, did) is None


def test_parse_report_multiple_closing_markers_all_checked():
    did = "0123456789abcdef"
    other = "fedcba9876543210"
    text = (f"[pi-dispatch-report]\nstatus: done\ncommits: abc\n"
            f"[pi-dispatch-report] id:{did}\n"
            f"[pi-dispatch-report] id:{other}\n")
    assert pd.parse_report(text, did) is None


def test_watch_handles_lone_surrogate_in_report(env, capsys):
    did = "a" * 16
    rec = {
        "ts": "2026-01-01T00:00:00+0000",
        "dispatch_id": did, "project": "demo-app", "session": "sess-1",
        "event": "replied",
        "detail": {"report": {"status": "done", "summary": "\ud800"}},
    }
    (env["tmp"] / "ledger.jsonl").write_text(
        json.dumps(rec, ensure_ascii=True) + "\n", encoding="utf-8")
    (env["tmp"] / "watch_state.json").write_text(
        '{"notified": [], "last_collect": {}}', encoding="utf-8")
    assert pd.main(["watch"]) == 0
    out = capsys.readouterr().out
    line = [l for l in out.splitlines() if l.startswith("{")][-1]
    assert json.loads(line)["transitions"][0]["dispatch_id"] == did


def test_stale_marker_not_cleaned_when_ledger_has_read_errors(env, capsys):
    (env["tmp"] / "ledger.jsonl").write_text("not json\n", encoding="utf-8")
    qdir = pd.queue_dir(); qdir.mkdir(parents=True, exist_ok=True)
    marker = qdir / f"{'a' * 16}.json.failed"
    marker.write_text(json.dumps({"dispatch_id": "a" * 16,
                                  "recover_event": "sent"}), encoding="utf-8")
    assert pd.main(["collect"]) == 1
    assert marker.exists()


def test_dry_run_reports_seed_pending_without_creating_state(env, capsys):
    assert pd.main(["watch", "--dry-run"]) == 0
    assert not (env["tmp"] / "watch_state.json").exists()
    did = "a" * 16
    pd.append_ledger(did, "demo-app", "sess-1", "cancelled", {})
    capsys.readouterr()
    state = env["tmp"] / "watch_state.json"
    state.write_text(json.dumps({
        "notified": [], "last_collect": {}, "hook_deferred": [],
        "seed_pending": True,
        "seed_cutoff": time.time() + 3600}), encoding="utf-8")
    assert pd.main(["watch", "--dry-run"]) == 0
    out = capsys.readouterr().out
    data = json.loads(out.strip())
    assert data["transitions"] == []


def test_watch_ledger_read_errors_suppress_state_overwrite(env, capsys):
    did = "a" * 16
    pd.append_ledger(did, "demo-app", "sess-1", "cancelled", {})
    with open(env["tmp"] / "ledger.jsonl", "a", encoding="utf-8") as f:
        f.write("not json\n")
    (env["tmp"] / "watch_state.json").write_text(
        '{"notified": [], "last_collect": {}}', encoding="utf-8")
    assert pd.main(["watch"]) == 1
    out = capsys.readouterr().out
    line = [l for l in out.splitlines() if l.startswith("{")][-1]
    data = json.loads(line)
    assert data["transitions"] == []
    assert any(e["stage"] == "ledger" for e in data["errors"])
    assert pd.derive_states(pd.read_ledger())[did]["state"] == "cancelled"


def test_watch_state_not_rewritten_when_unchanged(tmp_path, monkeypatch):
    state = tmp_path / "s.json"
    pw = __import__("pi_web_dispatch.watch", fromlist=["cycle"])
    from test_watch import _st, _seq, REG
    pw.cycle(states_fn=_seq({"a": _st("a", "sent")}), statuses_fn=lambda: {},
             registry_fn=lambda: REG, state_path=state)
    mtime = state.stat().st_mtime_ns
    payload = state.read_text(encoding="utf-8")
    calls = []
    real_replace = Path.replace

    def spy(self, target):
        calls.append(str(target))
        return real_replace(self, target)

    monkeypatch.setattr(Path, "replace", spy)
    pw.cycle(states_fn=_seq({"a": _st("a", "sent")}), statuses_fn=lambda: {},
             registry_fn=lambda: REG, state_path=state)
    assert calls == []
    assert state.read_text(encoding="utf-8") == payload
    assert state.stat().st_mtime_ns == mtime


def test_hook_deferred_pruned_after_no_hook_cycle(tmp_path):
    state = tmp_path / "s.json"
    state.write_text(json.dumps({
        "notified": [], "last_collect": {},
        "hook_deferred": ["gone"]}))
    from test_watch import _st, _seq, REG
    pw = __import__("pi_web_dispatch.watch", fromlist=["cycle"])
    r = pw.cycle(states_fn=_seq({"a": _st("a", "sent")}),
                 statuses_fn=lambda: {}, registry_fn=lambda: REG,
                 state_path=state)
    assert r["transitions"] == []
    assert json.loads(state.read_text())["hook_deferred"] == []


# ---------------------------------------------------------------- representative edge cases
@pytest.mark.parametrize("cmd", ["collect", "status"])
def test_ledger_read_errors_surface_nonzero(env, capsys, cmd):
    ledger = env["tmp"] / "ledger.jsonl"
    ledger.write_text(
        json.dumps({"dispatch_id": "a" * 16, "project": "demo-app",
                    "session": "sess-1", "event": "cancelled",
                    "detail": {}}) + "\nnot json\n", encoding="utf-8")
    assert pd.main([cmd]) == 1
    assert "ledger warning" in capsys.readouterr().err


def test_send_refuses_partial_ledger(env, capsys):
    pd.append_ledger("z" * 16, "demo-app", "sess-1", "queued",
                     {"content_hash": "z" * 64, "base": "b",
                      "type": "review-fix"})
    with open(env["tmp"] / "ledger.jsonl", "a", encoding="utf-8") as f:
        f.write("not json\n")
    assert pd.main(send_args(env["body"])) == 1
    assert env["fake"].apply_count == 0
    assert "ledger has read errors" in capsys.readouterr().err


def test_ledger_recreated_during_send_is_record_failed(env, monkeypatch,
                                                       capsys):
    pd.append_ledger("z" * 16, "demo-app", "sess-1", "cancelled", {})
    def replace_during_apply(*a, **kw):
        (env["tmp"] / "ledger.jsonl").unlink()
        pd.append_ledger("y" * 16, "demo-app", "sess-1", "cancelled", {})
        return "applied"
    monkeypatch.setattr(pd, "apply_message", replace_during_apply)
    assert pd.main(send_args(env["body"])) == 5
    assert list(pd.derive_states(pd.read_ledger())) == ["y" * 16]
    assert "could not be recorded" in capsys.readouterr().err


def test_ledger_recreated_during_collect_is_fail_closed(env, monkeypatch,
                                                        capsys):
    did = _seed_sent(env)
    env["fake"].messages["sess-1"] = [
        _msg("user", f"[pi-dispatch] id:{did} type:review-fix"),
        _msg("assistant", REPORT.format(did=did))]
    env["fake"].statuses["sess-1"] = _idle_status()
    real = pd.append_ledger_if_current
    def replace_then_append(*a, **kw):
        (env["tmp"] / "ledger.jsonl").unlink()
        pd.append_ledger("z" * 16, "demo-app", "sess-1", "cancelled", {})
        return real(*a, **kw)
    monkeypatch.setattr(pd, "append_ledger_if_current", replace_then_append)
    assert pd.main(["collect"]) == 1
    states = pd.derive_states(pd.read_ledger())
    assert did not in states and "z" * 16 in states


def test_flush_holds_queue_on_ledger_gap(env):
    did = "a" * 16
    pd.queue_package(did, "demo-app", {"session": "sess-1"}, "review-fix",
                     "b", "a" * 64,
                     pd.build_package(did, "review-fix", "demo-app", "b",
                                      "a" * 64, "body"), "max_active")
    (env["tmp"] / "ledger.jsonl").unlink()
    assert pd.main(["flush"]) == 1
    assert (pd.queue_dir() / f"{did}.json").exists()
    assert env["fake"].apply_count == 0


def test_flush_holds_queue_when_quarantine_marker_coexists(env):
    did = "a" * 16
    content_hash = "a" * 64
    pd.append_ledger(did, "demo-app", "sess-1", "queued",
                     {"content_hash": content_hash, "base": "b",
                      "type": "review-fix"})
    qdir = pd.queue_dir(); qdir.mkdir(parents=True, exist_ok=True)
    marker = qdir / f"{did}.json.failed"
    marker.write_text(json.dumps({"dispatch_id": did}), encoding="utf-8")
    pd.queue_package(did, "demo-app", {"session": "sess-1"}, "review-fix",
                     "b", content_hash,
                     pd.build_package(did, "review-fix", "demo-app", "b",
                                      content_hash, "body"), "max_active")
    assert pd.main(["flush"]) == 1
    assert marker.exists() and env["fake"].apply_count == 0


def test_parse_report_multiple_literal_blocks_selects_own():
    did = "0123456789abcdef"
    other = "fedcba9876543210"
    text = (f"[pi-dispatch-report] id:{other}\\nstatus: done\\n"
            "commits: evil\n"
            f"[pi-dispatch-report] id:{did}\\nstatus: done\\ncommits: good")
    rep = pd.parse_report(text, did)
    assert rep is not None and rep["commits"] == "good"


@pytest.mark.parametrize("field", ["decisions", "unresolved"])
def test_parse_report_mixed_free_text_real_field_rejected(field):
    did = "0123456789abcdef"
    other = "fedcba9876543210"
    text = (f"[pi-dispatch-report] id:{did}\\nstatus: done\\n"
            f"{field}: x\\n[pi-dispatch-report] id:{other}\n"
            "note [pi-dispatch-report] mention\nstatus: blocked\n"
            "commits: evil")
    assert pd.parse_report(text, did) is None


def test_parse_report_marker_mention_in_free_text_allowed():
    did = "0123456789abcdef"
    text = (f"[pi-dispatch-report] id:{did}\\nstatus: done\\ndecisions: x\\n"
            "see [pi-dispatch-report] format\nunresolved: none")
    rep = pd.parse_report(text, did)
    assert rep is not None and rep["unresolved"] == "none"


def test_quoted_report_template_queue_flush_matches_metadata(env):
    did = "a" * 16
    other = "b" * 16
    content_hash = "a" * 64
    body = ("Work description.\n\n"
            f"[pi-dispatch-report] id:{other}\nstatus: done\n"
            "commits: old\ntests: old")
    package = pd.build_package(did, "review-fix", "demo-app", "b",
                               content_hash, body)
    meta = {"dispatch_id": did, "project": "demo-app", "session": "sess-1",
            "type": "review-fix", "base": "b", "content_hash": content_hash,
            "extra": {}}
    assert pd._package_matches_meta(package, meta) is True
    assert pd._session_message_matches_package(package, meta) is True
    assert pd._session_message_matching_id(package, meta) == did
    env["fake"].statuses["sess-1"] = _idle_status()
    pd.queue_package(did, "demo-app", {"session": "sess-1"}, "review-fix",
                     "b", content_hash, package, "max_active")
    assert pd.main(["flush"]) == 0
    assert env["fake"].apply_count == 1


def test_steer_report_closes_only_latest_dispatch(env):
    d1, d2, steer_id = "1" * 16, "2" * 16, "3" * 16
    for did, h in ((d1, "1" * 64), (d2, "2" * 64)):
        pd.append_ledger(did, "demo-app", "sess-1", "sent",
                         {"content_hash": h, "base": "b",
                          "type": "review-fix"})
    env["fake"].messages["sess-1"] = [
        _msg("user", pd.build_package(d1, "review-fix", "demo-app", "b",
                                      "1" * 64, "first")),
        _msg("user", pd.build_package(d2, "review-fix", "demo-app", "b",
                                      "2" * 64, "second")),
        _msg("user", pd.build_steer_message(steer_id, "demo-app",
                                            "3" * 64, "correction")),
        _msg("assistant", _report_text_for(steer_id)),
    ]
    env["fake"].statuses["sess-1"] = _idle_status(time.time())
    assert pd.main(["collect"]) == 0
    states = pd.derive_states(pd.read_ledger())
    assert states[d2]["state"] == "replied"
    assert states[d1]["state"] != "replied"


def test_quoted_steer_marker_is_not_a_steer_message():
    d1, steer_id = "4" * 16, "5" * 16
    quoted = _msg("user", "normal package body\n"
                          f"[pi-dispatch-steer] id:{steer_id}")
    assert pd._is_steer_message(quoted) is False
    msgs = [_msg("user", pd.build_package(d1, "review-fix", "demo-app", "b",
                                          "4" * 64, "first")),
            quoted,
            _msg("assistant", _report_text_for(steer_id))]
    assert pd.find_steer_report(msgs, d1) is None


def test_watch_ack_cli_pending_only_and_double_ack(env, capsys):
    did = "a" * 16
    state_path = env["tmp"] / "watch_state.json"
    state_path.write_text(json.dumps({
        "notified": [],
        "last_collect": {},
        "pending": {did: {"first_emit_at": 1000.0,
                          "last_emit_at": 1000.0, "emits": 1}},
    }), encoding="utf-8")
    assert pd.main(["watch", "ack", did]) == 0
    out = json.loads(capsys.readouterr().out.strip())
    assert out == {"acked": [did], "not_pending": []}
    saved = json.loads(state_path.read_text())
    assert did in saved["notified"] and did not in saved["pending"]
    # double ack succeeds; an unknown id is reported and exits nonzero
    assert pd.main(["watch", "ack", did]) == 0
    out = json.loads(capsys.readouterr().out.strip())
    assert out == {"acked": [did], "not_pending": []}
    assert pd.main(["watch", "ack", did, "b" * 16]) == 1
    out = json.loads(capsys.readouterr().out.strip())
    assert out == {"acked": [did], "not_pending": ["b" * 16]}
    saved = json.loads(state_path.read_text())
    assert "b" * 16 not in saved["notified"]


def test_watch_ack_cli_rejects_combination_and_empty_ids(env, capsys):
    did = "a" * 16
    state_path = env["tmp"] / "watch_state.json"
    original = json.dumps({
        "notified": [], "last_collect": {},
        "pending": {did: {"first_emit_at": 1000.0,
                          "last_emit_at": 1000.0, "emits": 1}},
    })
    state_path.write_text(original, encoding="utf-8")
    for args in (["watch", "--dry-run", "ack", did],
                 ["watch", "ack", did, "--dry-run"],
                 ["watch", "--on-terminal", "notify", "ack", did],
                 ["watch", "ack", did, "--on-terminal", "notify"],
                 ["watch", "ack"]):
        assert pd.main(args) == 6
        capsys.readouterr()
        assert state_path.read_text() == original
        assert did in json.loads(state_path.read_text())["pending"]


def test_watch_ack_cli_state_missing_or_invalid_nonzero(env, capsys):
    did = "a" * 16
    state_path = env["tmp"] / "watch_state.json"
    assert pd.main(["watch", "ack", did]) == 1
    out = json.loads(capsys.readouterr().out.strip())
    assert out == {"acked": [], "not_pending": [did]}
    assert not state_path.exists()
    state_path.write_text("not json", encoding="utf-8")
    assert pd.main(["watch", "ack", did]) == 1
    out = json.loads(capsys.readouterr().out.strip())
    assert out == {"acked": [], "not_pending": [did]}
    assert state_path.read_text() == "not json"


def test_watch_ack_cli_refuses_inside_hook_without_locking(env, monkeypatch,
                                                          capsys):
    did = "a" * 16
    state_path = env["tmp"] / "watch_state.json"
    original = json.dumps({
        "notified": [], "last_collect": {},
        "pending": {did: {"first_emit_at": 1000.0,
                          "last_emit_at": 1000.0, "emits": 1}},
    })
    state_path.write_text(original, encoding="utf-8")
    monkeypatch.setenv("PI_WEB_DISPATCH_WATCH_IN_HOOK", "1")

    def no_lock(*a, **kw):
        raise AssertionError("ack must not wait for the watch lock "
                             "inside a hook")

    monkeypatch.setattr(pd, "_writer_lock", no_lock)
    assert pd.main(["watch", "ack", did]) == 1
    err = capsys.readouterr().err
    assert "inside --on-terminal hook" in err
    assert state_path.read_text() == original


def test_preflight_malformed_status_entry_before_cwd_check(env, monkeypatch):
    monkeypatch.setattr(pd, "fetch_statuses", lambda: {"sess-1": "oops"})

    def _404(session, cwd, limit=None):
        raise urllib.error.HTTPError("url", 404, "Not Found", None, None)

    monkeypatch.setattr(pd, "fetch_messages", _404)
    proj = {"session": "sess-1", "cwd": "/home/user/projects/demo-app",
            "max_active": 1}
    outcome, reason = pd.preflight("demo-app", proj, {})
    assert outcome == "queue" and "malformed" in reason


def test_parse_report_thin_ignores_previous_report_and_template_echo():
    did = "0123456789abcdef"
    text = ("old prose that should not be the excerpt\n\n"
            f"[pi-dispatch-report] id:{did}\nstatus: done\n"
            "commits: old\ntests: old\ndecisions: none\nunresolved: none\n\n"
            "Actual investigation body before the final block.\n\n"
            f"[pi-dispatch-report] id:{did}\nstatus: done\n"
            "commits: none\ntests: not-run\ndecisions: none\nunresolved: none")
    rep = pd.parse_report(text, did)
    assert rep["status"] == "done"
    assert "Actual investigation body" in rep["body_excerpt"]
    assert "old prose" not in rep["body_excerpt"]
    assert "commits: old" not in rep["body_excerpt"]


def test_parse_report_placeholder_fields_are_thin_and_get_excerpt():
    did = "0123456789abcdef"
    text = ("Investigation prose for a template-echo report.\n\n"
            f"[pi-dispatch-report] id:{did}\nstatus: done\n"
            "commits:<sha,...|none>\ntests:<summary|not-run>\n"
            "decisions:<ID=adopted|ID=rejected:reason;...|none>\n"
            "unresolved:<items;...|none>")
    rep = pd.parse_report(text, did)
    assert rep["status"] == "done"
    assert "Investigation prose" in rep["body_excerpt"]


def test_parse_report_thin_keeps_prose_marker_and_field_like_lines():
    did = "0123456789abcdef"
    text = ("Summary prose line.\n"
            "status: this is prose, not a report field\n"
            "note: see [pi-dispatch-report] marker mention\n\n"
            f"[pi-dispatch-report] id:{did}\nstatus: done\n"
            "commits: none\ntests: not-run\ndecisions: none\nunresolved: none")
    rep = pd.parse_report(text, did)
    assert "Summary prose line." in rep["body_excerpt"]
    assert "status: this is prose" in rep["body_excerpt"]
    assert "marker mention" in rep["body_excerpt"]


def test_parse_report_thin_ignores_template_echo_hash_line():
    did = "0123456789abcdef"
    text = ("Investigation body before template echo.\n\n"
            f"[pi-dispatch-report] id:<dispatch_id>\n"
            "status: <exactly one of done|partial|blocked>\n"
            "commits:<sha,...|none>\ntests:<summary|not-run>\n"
            "decisions:<ID=adopted|ID=rejected:reason;...|none>\n"
            "unresolved:<items;...|none>\n(hash:0123456789ab)\n\n"
            f"[pi-dispatch-report] id:{did}\nstatus: done\n"
            "commits: none\ntests: not-run\ndecisions: none\nunresolved: none")
    rep = pd.parse_report(text, did)
    assert rep["status"] == "done"
    assert "Investigation body before template echo." in rep["body_excerpt"]
    assert "(hash:" not in rep["body_excerpt"]


def test_watch_ack_cli_partial_success_mixed_call(env, capsys):
    did_a, did_b, did_c = "a" * 16, "b" * 16, "c" * 16
    state_path = env["tmp"] / "watch_state.json"
    state_path.write_text(json.dumps({
        "notified": [], "last_collect": {},
        "pending": {
            did_a: {"first_emit_at": 1000.0,
                    "last_emit_at": 1000.0, "emits": 1},
            did_b: {"first_emit_at": 1000.0,
                    "last_emit_at": 1000.0, "emits": 1},
        },
    }), encoding="utf-8")
    assert pd.main(["watch", "ack", did_a, did_c]) == 1
    out = json.loads(capsys.readouterr().out.strip())
    assert out == {"acked": [did_a], "not_pending": [did_c]}
    saved = json.loads(state_path.read_text())
    assert saved["notified"] == [did_a]
    assert did_a not in saved["pending"] and did_b in saved["pending"]
    assert did_c not in saved["notified"]
