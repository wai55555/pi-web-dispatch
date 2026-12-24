import json
from types import SimpleNamespace

from pi_web_dispatch import cli as pd
from pi_web_dispatch import watch as pw

REG = {"projects": {"demo": {"session": "sess-1"}}}


def _st(did, state):
    return {"dispatch_id": did, "project": "demo", "state": state,
            "session": "sess-1", "state_ts": 1}


def _seq(*snaps):
    it = iter(snaps)
    last = snaps[-1]
    return lambda: next(it, last)


def test_no_queued_no_flush(tmp_path):
    r = pw.cycle(states_fn=_seq({}), statuses_fn=lambda: {}, registry_fn=lambda: REG,
                 state_path=tmp_path / "s.json")
    assert r["queued"] == 0 and not r["flushed"]


def test_queued_flushes(tmp_path):
    calls = []
    r = pw.cycle(states_fn=_seq({"a": _st("a", "queued")}),
                 flush_fn=lambda: calls.append(1) or 0,
                 statuses_fn=lambda: {}, registry_fn=lambda: REG,
                 reconcile_fn=lambda st, p, by, statuses=None:
                 ("queued", "wait"),
                 state_path=tmp_path / "s.json")
    assert calls and r["flushed"]


def test_dry_run_no_side_effects(tmp_path):
    r = pw.cycle(dry_run=True, states_fn=_seq({"a": _st("a", "queued")}),
                 flush_fn=lambda: 1 / 0, state_path=tmp_path / "s.json")
    assert r["queued"] == 1 and not r["flushed"]


def test_collect_idle_only_and_transition(tmp_path):
    before = {"a": _st("a", "sent"), "b": _st("b", "sent")}
    after = {"a": dict(_st("a", "replied"), report={"status": "done"}),
             "b": _st("b", "sent")}
    seen = []

    def reconcile(st, proj, by, statuses=None):
        seen.append(st["dispatch_id"])
        return "replied", "ok"

    r = pw.cycle(states_fn=_seq(before, before, after),
                 statuses_fn=lambda: {"sess-1": {}},
                 reconcile_fn=reconcile, registry_fn=lambda: REG,
                 state_path=tmp_path / "s.json")
    assert r["transitions"][0]["state"] == "replied"


def test_unchanged_activity_skips_recollect(tmp_path):
    before = {"a": _st("a", "sent")}
    seen = []
    kw = dict(states_fn=_seq(before), registry_fn=lambda: REG,
              state_path=tmp_path / "s.json",
              statuses_fn=lambda: {"sess-1": {"lastActivityAt": "T1"}},
              reconcile_fn=lambda st, p, by, statuses=None:
              seen.append(1) or ("sent", "grace"))
    pw.cycle(**kw)
    pw.cycle(**kw)
    assert len(seen) == 1


def test_external_terminal_notified_once_with_command(tmp_path):
    snap = {"a": dict(_st("a", "replied"), report={"status": "done"})}
    (tmp_path / "s.json").write_text('{"notified": [], "last_collect": {}}')
    ran = []
    kw = dict(states_fn=_seq(snap), statuses_fn=lambda: {}, registry_fn=lambda: REG,
              state_path=tmp_path / "s.json", on_terminal="notify",
              run_fn=lambda cmd, payload: ran.append(json.loads(payload)))
    r1 = pw.cycle(**kw)
    r2 = pw.cycle(**kw)
    assert len(r1["transitions"]) == 1 and ran[0]["dispatch_id"] == "a"
    assert r2["transitions"] == [] and len(ran) == 1


def test_grace_expiry_recollects_unchanged_activity(tmp_path):
    sent = {"a": _st("a", "sent")}
    abandoned = {"a": _st("a", "abandoned")}
    seen = []

    def reconcile(st, proj, by, statuses=None):
        seen.append(st["dispatch_id"])
        return ("sent", "grace") if len(seen) == 1 else ("abandoned", "gone")

    times = iter([1000.0, 1000.0 + pd.GRACE_SECONDS + 1])
    kw = dict(states_fn=_seq(sent, sent, sent, sent, sent, abandoned),
              statuses_fn=lambda: {"sess-1": {"lastActivityAt": "T1"}},
              registry_fn=lambda: REG, reconcile_fn=reconcile,
              state_path=tmp_path / "s.json",
              now_fn=lambda: next(times))
    r1 = pw.cycle(**kw)
    assert len(seen) == 1 and r1["transitions"] == []
    r2 = pw.cycle(**kw)
    assert len(seen) == 2
    assert r2["transitions"][0]["state"] == "abandoned"


def test_reconcile_failure_retries_next_cycle(tmp_path):
    sent = {"a": _st("a", "sent")}
    replied = {"a": dict(_st("a", "replied"), report={"status": "done"})}
    calls = []

    def reconcile(st, proj, by, statuses=None):
        calls.append(st["dispatch_id"])
        if len(calls) == 1:
            raise RuntimeError("temporary failure")
        return "replied", "ok"

    kw = dict(states_fn=_seq(sent, sent, sent, sent, sent, replied),
              statuses_fn=lambda: {"sess-1": {"lastActivityAt": "T1"}},
              registry_fn=lambda: REG, reconcile_fn=reconcile,
              state_path=tmp_path / "s.json", now_fn=lambda: 1000.0)
    r1 = pw.cycle(**kw)
    assert len(calls) == 1
    assert any(e["stage"] == "reconcile" for e in r1["errors"])
    r2 = pw.cycle(**kw)
    assert len(calls) == 2
    assert r2["transitions"][0]["state"] == "replied"


def test_flush_error_does_not_stop_transition_notification(tmp_path):
    before = {"a": _st("a", "queued")}
    after = {"a": _st("a", "queued"),
             "b": dict(_st("b", "replied"), report={"status": "done"})}
    (tmp_path / "s.json").write_text('{"notified": [], "last_collect": {}}')
    ran = []

    def fail_flush():
        raise RuntimeError("corrupt queue file")

    r = pw.cycle(states_fn=_seq(before, before, after),
                 flush_fn=fail_flush,
                 statuses_fn=lambda: {}, registry_fn=lambda: REG,
                 reconcile_fn=lambda st, p, by, statuses=None:
                 ("queued", "wait"),
                 state_path=tmp_path / "s.json",
                 on_terminal="notify",
                 run_fn=lambda cmd, payload: ran.append(json.loads(payload)))
    assert any(e["stage"] == "flush" for e in r["errors"])
    assert [t["dispatch_id"] for t in r["transitions"]] == ["b"]
    assert ran and ran[0]["dispatch_id"] == "b"


def test_registry_error_does_not_stop_terminal_notification(tmp_path):
    (tmp_path / "s.json").write_text('{"notified": [], "last_collect": {}}')

    def fail_registry():
        raise RuntimeError("registry broken")

    after = {"b": dict(_st("b", "replied"), report={"status": "done"})}
    r = pw.cycle(states_fn=_seq({}, after),
                 statuses_fn=lambda: {}, registry_fn=fail_registry,
                 state_path=tmp_path / "s.json")
    assert any(e["stage"] == "registry" for e in r["errors"])
    assert r["transitions"][0]["dispatch_id"] == "b"


def test_missing_project_does_not_stop_other_dispatch(tmp_path):
    before = {"gone": dict(_st("gone", "sent"), project="missing"),
              "b": _st("b", "sent")}
    after = {"gone": dict(_st("gone", "sent"), project="missing"),
             "b": dict(_st("b", "replied"), report={"status": "done"})}
    seen = []

    def reconcile(st, proj, by, statuses=None):
        seen.append(st["dispatch_id"])
        return "replied", "ok"

    r = pw.cycle(states_fn=_seq(before, before, after),
                 statuses_fn=lambda: {"sess-1": {}},
                 registry_fn=lambda: REG, reconcile_fn=reconcile,
                 state_path=tmp_path / "s.json")
    assert seen == ["b"]
    assert any(e["stage"] == "get_project"
               and e["dispatch_id"] == "gone" for e in r["errors"])
    assert r["transitions"][0]["dispatch_id"] == "b"


def test_on_terminal_failure_recorded_and_retried(tmp_path):
    snap = {"a": dict(_st("a", "replied"), report={"status": "done"})}
    (tmp_path / "s.json").write_text('{"notified": [], "last_collect": {}}')
    outcomes = [SimpleNamespace(returncode=2, stderr="bad"),
                RuntimeError("timeout"),
                SimpleNamespace(returncode=0, stderr="")]
    calls = []

    def run(cmd, payload):
        calls.append(json.loads(payload))
        outcome = outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    kw = dict(states_fn=_seq(snap), statuses_fn=lambda: {},
              registry_fn=lambda: REG, state_path=tmp_path / "s.json",
              on_terminal="notify", run_fn=run)
    r1 = pw.cycle(**kw)
    assert r1["transitions"][0]["on_terminal_error"]
    assert any(e["stage"] == "on_terminal" for e in r1["errors"])
    assert json.loads((tmp_path / "s.json").read_text())["notified"] == []
    r2 = pw.cycle(**kw)
    assert "timeout" in r2["transitions"][0]["on_terminal_error"]
    assert json.loads((tmp_path / "s.json").read_text())["notified"] == []
    r3 = pw.cycle(**kw)
    assert "on_terminal_error" not in r3["transitions"][0]
    assert json.loads((tmp_path / "s.json").read_text())["notified"] == ["a"]
    r4 = pw.cycle(**kw)
    assert r4["transitions"] == []
    assert len(calls) == 3


def test_missing_state_seeds_existing_terminals(tmp_path):
    snap = {"a": dict(_st("a", "replied"), report={"status": "done"})}
    r = pw.cycle(states_fn=_seq(snap), statuses_fn=lambda: {},
                 registry_fn=lambda: REG, state_path=tmp_path / "s.json")
    assert r["transitions"] == []
    assert json.loads((tmp_path / "s.json").read_text())["notified"] == ["a"]


import pytest


@pytest.mark.parametrize("payload", [
    "not json",
    "{}",
    "[]",
    '{"notified": "a", "last_collect": {}}',
    '{"notified": [], "last_collect": []}',
])
def test_invalid_state_is_reported_without_replay_or_loss(tmp_path, payload):
    snap = {"a": dict(_st("a", "replied"), report={"status": "done"})}
    state = tmp_path / "s.json"
    state.write_text(payload)
    ran = []
    r = pw.cycle(states_fn=_seq(snap), statuses_fn=lambda: {},
                 registry_fn=lambda: REG, state_path=state,
                 on_terminal="notify",
                 run_fn=lambda cmd, p: ran.append(p))
    assert any(e["stage"] == "watch_state" for e in r["errors"])
    assert r["transitions"] == [] and ran == []
    assert state.read_text() == payload


def test_verified_and_closed_do_not_renotify(tmp_path):
    replied = {"a": dict(_st("a", "replied"), report={"status": "done"})}
    verified = {"a": _st("a", "verified")}
    closed = {"a": _st("a", "closed")}
    (tmp_path / "s.json").write_text('{"notified": [], "last_collect": {}}')
    kw = dict(statuses_fn=lambda: {}, registry_fn=lambda: REG,
              state_path=tmp_path / "s.json")
    r1 = pw.cycle(states_fn=_seq(replied, replied, replied), **kw)
    r2 = pw.cycle(states_fn=_seq(verified, verified, verified), **kw)
    r3 = pw.cycle(states_fn=_seq(closed, closed, closed), **kw)
    assert len(r1["transitions"]) == 1
    assert r2["transitions"] == [] and r3["transitions"] == []


def test_dry_run_creates_no_directories_or_lock(tmp_path, monkeypatch):
    monkeypatch.setattr(pd, "DATA_DIR", tmp_path / "data")
    r = pw.run_cycle(dry_run=True)
    assert r["dry_run"] is True and "skipped" not in r
    assert not (tmp_path / "data").exists()
