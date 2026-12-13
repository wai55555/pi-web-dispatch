"""Tests for pi-web-dispatch. No real pi-web traffic: `call` is replaced
with a fake transport."""
import json
import sys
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
            return {"messages": self.messages[sid]}
        if path.endswith("/operations/apply"):
            sid = path.split("/sessions/")[1].split("/")[0]
            if sid not in self.messages:
                raise RuntimeError("no such session")
            self.apply_count += 1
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
def test_build_package_header_and_footer():
    ch = pd.compute_content_hash("demo-app", "abc1234", "body text")
    pkg = pd.build_package("deadbeefcafe1234", "review-fix", "demo-app",
                           "abc1234", ch, "body text")
    lines = pkg.splitlines()
    assert lines[0].startswith("[pi-dispatch] id:deadbeefcafe1234")
    assert "type:review-fix" in lines[0]
    assert "project:demo-app" in lines[0]
    assert "base:abc1234" in lines[0]
    assert f"hash:{ch[:12]}" in lines[0]
    assert "body text" in pkg
    # The report-contract footer carries the structured block (incl. decisions)
    assert "[pi-dispatch-report] id:deadbeefcafe1234" in pkg
    assert "decisions:" in pkg
    assert "status: done | partial | blocked" in pkg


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
