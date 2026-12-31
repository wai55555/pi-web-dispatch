import json
import shlex
import sys
import time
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
    assert json.loads((tmp_path / "s.json").read_text())["notified"] == []
    assert "a" in json.loads((tmp_path / "s.json").read_text())["pending"]
    assert pw.ack(["a"], state_path=tmp_path / "s.json") == {
        "acked": ["a"], "not_pending": []}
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


# ---------------------------------------------------------------- review fixes 5
def test_poison_project_string_isolated(tmp_path):
    (tmp_path / "s.json").write_text('{"notified": [], "last_collect": {}}')
    bad = dict(_st("bad", "sent"), project="badp", session=None)
    good = _st("good", "sent", )
    good = dict(_st("good", "sent"), project="goodp", session="sess-good")
    before = {"bad": bad, "good": good}
    after = {"bad": bad,
             "good": dict(good, state="replied",
                          report={"status": "done"})}
    reg = {"projects": {"badp": "not-a-dict",
                        "goodp": {"session": "sess-good"}}}
    seen = []

    def reconcile(st, proj, by, statuses=None):
        seen.append(st["dispatch_id"])
        return "replied", "ok"

    r = pw.cycle(states_fn=_seq(before, before, after),
                 statuses_fn=lambda: {"sess-good": {}},
                 registry_fn=lambda: reg, reconcile_fn=reconcile,
                 state_path=tmp_path / "s.json")
    assert seen == ["good"]
    assert any(e["stage"] == "get_project" and e["dispatch_id"] == "bad"
               for e in r["errors"])
    assert [t["dispatch_id"] for t in r["transitions"]] == ["good"]


def test_poison_status_entry_string_isolated(tmp_path):
    (tmp_path / "s.json").write_text('{"notified": [], "last_collect": {}}')
    bad = dict(_st("bad", "sent"), project="badp", session="sess-bad")
    good = dict(_st("good", "sent"), project="goodp", session="sess-good")
    before = {"bad": bad, "good": good}
    after = {"bad": bad,
             "good": dict(good, state="replied",
                          report={"status": "done"})}
    reg = {"projects": {"badp": {"session": "sess-bad"},
                        "goodp": {"session": "sess-good"}}}
    seen = []

    def reconcile(st, proj, by, statuses=None):
        seen.append(st["dispatch_id"])
        return "replied", "ok"

    r = pw.cycle(states_fn=_seq(before, before, after),
                 statuses_fn=lambda: {"sess-bad": "oops",
                                      "sess-good": {}},
                 registry_fn=lambda: reg, reconcile_fn=reconcile,
                 state_path=tmp_path / "s.json")
    assert seen == ["bad", "good"]
    assert any(e["stage"] == "status_entry" and e["dispatch_id"] == "bad"
               for e in r["errors"])
    assert any(c["dispatch_id"] == "bad"
               and "abandonment deferred" in c["note"]
               for c in r["collected"])
    assert [t["dispatch_id"] for t in r["transitions"]] == ["good"]


def test_poison_session_list_isolated(tmp_path):
    (tmp_path / "s.json").write_text('{"notified": [], "last_collect": {}}')
    bad = dict(_st("bad", "sent"), project="badp", session=["sess-1"])
    good = dict(_st("good", "sent"), project="goodp", session="sess-good")
    before = {"bad": bad, "good": good}
    after = {"bad": bad,
             "good": dict(good, state="replied",
                          report={"status": "done"})}
    reg = {"projects": {"badp": {"session": "sess-1"},
                        "goodp": {"session": "sess-good"}}}
    seen = []

    def reconcile(st, proj, by, statuses=None):
        seen.append(st["dispatch_id"])
        return "replied", "ok"

    r = pw.cycle(states_fn=_seq(before, before, after),
                 statuses_fn=lambda: {"sess-good": {}},
                 registry_fn=lambda: reg, reconcile_fn=reconcile,
                 state_path=tmp_path / "s.json")
    assert seen == ["good"]
    assert any(e["stage"] == "session" and e["dispatch_id"] == "bad"
               for e in r["errors"])
    assert [t["dispatch_id"] for t in r["transitions"]] == ["good"]


def test_poison_statuses_list_isolated(tmp_path):
    (tmp_path / "s.json").write_text('{"notified": [], "last_collect": {}}')
    sent = {"a": _st("a", "sent")}
    after = {"a": dict(_st("a", "replied"), report={"status": "done"})}

    def reconcile(st, proj, by, statuses=None):
        assert statuses is None
        return "replied", "ok"

    r = pw.cycle(states_fn=_seq(sent, sent, after),
                 statuses_fn=lambda: ["not", "a", "dict"],
                 registry_fn=lambda: REG, reconcile_fn=reconcile,
                 state_path=tmp_path / "s.json")
    assert any(e["stage"] == "statuses" for e in r["errors"])
    assert [t["dispatch_id"] for t in r["transitions"]] == ["a"]


def test_state_save_failure_stops_remaining_hooks(tmp_path, monkeypatch):
    state = tmp_path / "s.json"
    state.write_text('{"notified": [], "last_collect": {}}')

    def boom(*a, **kw):
        raise OSError("disk full")

    monkeypatch.setattr(pw, "_save_watch_state", boom)
    snap = {"a": dict(_st("a", "replied"), report={"status": "done"}),
            "b": _st("b", "blocked")}
    ran = []
    r = pw.cycle(states_fn=_seq(snap), statuses_fn=lambda: {},
                 registry_fn=lambda: REG, state_path=state,
                 on_terminal="notify",
                 run_fn=lambda cmd, p: ran.append(json.loads(p)["dispatch_id"]))
    assert ran == []
    assert [t["dispatch_id"] for t in r["transitions"]] == ["a", "b"]
    assert all(t["on_terminal_error"].startswith(
        "deferred: watch state save failed") for t in r["transitions"])
    save_errors = [e for e in r["errors"] if e["stage"] == "watch_state_save"]
    assert len(save_errors) == 1


def test_legacy_state_migrates_notified(tmp_path):
    state = tmp_path / "s.json"
    state.write_text('{"notified": ["old"], "last_collect": {"a": "T1"}}')
    before = {"old": dict(_st("old", "replied"), report={"status": "done"}),
              "a": _st("a", "sent")}
    seen = []

    def reconcile(st, proj, by, statuses=None):
        seen.append(st["dispatch_id"])
        return "sent", "grace"

    r = pw.cycle(states_fn=_seq(before, before, before),
                 statuses_fn=lambda: {"sess-1": {"lastActivityAt": "T1"}},
                 registry_fn=lambda: REG, reconcile_fn=reconcile,
                 state_path=state, now_fn=lambda: 1000.0)
    assert r["errors"] == []
    assert seen == ["a"]
    assert r["transitions"] == []
    saved = json.loads(state.read_text())
    assert saved["notified"] == ["old"]
    assert saved["last_collect"]["a"]["checked_at"] == 1000.0


def test_run_on_terminal_handles_utf8_payload_and_non_utf8_output(tmp_path):
    script = tmp_path / "hook.py"
    script.write_text(
        "import sys\n"
        "data = sys.stdin.read()\n"
        "assert '日本語' in data\n"
        "sys.stdout.buffer.write(b'\\xff\\xfe')\n"
        "sys.stderr.buffer.write(b'\\xff')\n",
        encoding="utf-8")
    cmd = f"{shlex.quote(sys.executable)} {shlex.quote(str(script))}"
    res = pw._run_on_terminal(
        cmd, json.dumps({"text": "日本語"}, ensure_ascii=False))
    assert res.returncode == 0


@pytest.mark.parametrize("checked", ["Infinity", "1e18"])
def test_nonfinite_or_future_checked_at_does_not_suppress(tmp_path, checked):
    state = tmp_path / "s.json"
    state.write_text(
        '{"notified": [], "last_collect": '
        f'{{"a": {{"activity": "T1", "checked_at": {checked}}}}}}}')
    sent = {"a": _st("a", "sent")}
    seen = []

    def reconcile(st, proj, by, statuses=None):
        seen.append(st["dispatch_id"])
        return "sent", "grace"

    kw = dict(states_fn=_seq(sent), registry_fn=lambda: REG,
              statuses_fn=lambda: {"sess-1": {"lastActivityAt": "T1"}},
              reconcile_fn=reconcile, state_path=state,
              now_fn=lambda: 1000.0)
    pw.cycle(**kw)
    assert len(seen) == 1
    pw.cycle(**kw)
    assert len(seen) == 1


def test_statuses_failure_still_collects_reports(tmp_path):
    sent = {"a": _st("a", "sent")}
    replied = {"a": dict(_st("a", "replied"), report={"status": "done"})}
    seen = []

    def failing_statuses():
        raise RuntimeError("statuses unavailable")

    def reconcile(st, proj, by, statuses=None):
        seen.append(statuses)
        return "replied", "ok"

    r = pw.cycle(states_fn=_seq(sent, sent, replied),
                 statuses_fn=failing_statuses,
                 registry_fn=lambda: REG, reconcile_fn=reconcile,
                 state_path=tmp_path / "s.json")
    assert seen == [None]
    assert any(e["stage"] == "statuses" for e in r["errors"])
    assert r["collected"][0]["state"] == "replied"
    assert r["transitions"][0]["dispatch_id"] == "a"


def test_dry_run_previews_transitions_without_running_hook(tmp_path):
    state = tmp_path / "s.json"
    state.write_text('{"notified": [], "last_collect": {}}')
    snap = {"a": dict(_st("a", "replied"), report={"status": "done"})}
    ran = []
    r = pw.cycle(dry_run=True, states_fn=_seq(snap), state_path=state,
                 on_terminal="notify",
                 run_fn=lambda cmd, p: ran.append(p))
    assert r["transitions"][0]["dispatch_id"] == "a"
    assert ran == []
    assert state.read_text() == '{"notified": [], "last_collect": {}}'


def test_empty_on_terminal_recorded_and_not_marked_notified(tmp_path):
    state = tmp_path / "s.json"
    state.write_text('{"notified": [], "last_collect": {}}')
    snap = {"a": dict(_st("a", "replied"), report={"status": "done"})}
    r = pw.cycle(states_fn=_seq(snap), statuses_fn=lambda: {},
                 registry_fn=lambda: REG, state_path=state, on_terminal="")
    assert any(e["stage"] == "on_terminal" for e in r["errors"])
    assert json.loads(state.read_text())["notified"] == []


# ---------------------------------------------------------------- review fixes 6
@pytest.mark.parametrize("entry", [
    {"activity": "oops"},
    {"activity": {"phase": ["busy"]}},
])
def test_poison_status_entry_nested_activity_isolated(tmp_path, entry):
    (tmp_path / "s.json").write_text('{"notified": [], "last_collect": {}}')
    bad = dict(_st("bad", "sent"), project="badp", session="sess-bad")
    good = dict(_st("good", "sent"), project="goodp", session="sess-good")
    before = {"bad": bad, "good": good}
    after = {"bad": bad,
             "good": dict(good, state="replied",
                          report={"status": "done"})}
    reg = {"projects": {"badp": {"session": "sess-bad"},
                        "goodp": {"session": "sess-good"}}}
    seen = []

    def reconcile(st, proj, by, statuses=None):
        seen.append(st["dispatch_id"])
        return "replied", "ok"

    r = pw.cycle(states_fn=_seq(before, before, after),
                 statuses_fn=lambda: {"sess-bad": entry, "sess-good": {}},
                 registry_fn=lambda: reg, reconcile_fn=reconcile,
                 state_path=tmp_path / "s.json")
    assert seen == ["bad", "good"]
    assert any(e["stage"] == "status_entry" and e["dispatch_id"] == "bad"
               for e in r["errors"])
    assert any(c["dispatch_id"] == "bad"
               and "abandonment deferred" in c["note"]
               for c in r["collected"])
    assert [t["dispatch_id"] for t in r["transitions"]] == ["good"]


def test_huge_int_checked_at_dropped_without_crash(tmp_path):
    state = tmp_path / "s.json"
    huge = "9" * 400
    state.write_text(
        '{"notified": [], "last_collect": '
        f'{{"a": {{"activity": "T1", "checked_at": {huge}}}}}}}')
    sent = {"a": _st("a", "sent")}
    seen = []

    def reconcile(st, proj, by, statuses=None):
        seen.append(st["dispatch_id"])
        return "sent", "grace"

    r = pw.cycle(states_fn=_seq(sent, sent, sent),
                 statuses_fn=lambda: {"sess-1": {"lastActivityAt": "T1"}},
                 registry_fn=lambda: REG, reconcile_fn=reconcile,
                 state_path=state, now_fn=lambda: 1000.0)
    assert seen == ["a"]
    assert r["errors"] == []


def test_invalid_last_collect_entry_does_not_suppress_notifications(tmp_path):
    state = tmp_path / "s.json"
    state.write_text(
        '{"notified": ["old"], "last_collect": {"bad": [], '
        '"good": {"activity": "T1", "checked_at": 1000}}}')
    before = {"old": dict(_st("old", "replied"), report={"status": "done"}),
              "new": _st("new", "replied")}
    r = pw.cycle(states_fn=_seq(before), statuses_fn=lambda: {},
                 registry_fn=lambda: REG, state_path=state,
                 now_fn=lambda: 1000.0)
    assert r["errors"] == []
    assert [t["dispatch_id"] for t in r["transitions"]] == ["new"]


def test_dry_run_invalid_state_shows_recovery_preview(tmp_path):
    state = tmp_path / "s.json"
    state.write_text("not json")
    snap = {"a": dict(_st("a", "replied"), report={"status": "done"})}
    r = pw.cycle(dry_run=True, states_fn=_seq(snap), state_path=state)
    assert any(e["stage"] == "watch_state" for e in r["errors"])
    assert r["transitions"][0]["dispatch_id"] == "a"
    assert state.read_text() == "not json"


def test_statuses_failure_passes_no_refetch_no_abandon(tmp_path):
    sent = {"a": _st("a", "sent")}
    replied = {"a": dict(_st("a", "replied"), report={"status": "done"})}
    calls = []

    def reconcile(st, proj, by, statuses=None,
                  refetch_statuses=True, allow_abandonment=True):
        calls.append((statuses, refetch_statuses, allow_abandonment))
        return "replied", "ok"

    def fail():
        raise RuntimeError("down")

    r = pw.cycle(states_fn=_seq(sent, sent, replied),
                 statuses_fn=fail, registry_fn=lambda: REG,
                 reconcile_fn=reconcile, state_path=tmp_path / "s.json")
    assert calls == [(None, False, False)]
    assert r["transitions"][0]["dispatch_id"] == "a"


def test_replied_with_blocked_report_notifies_blocked(tmp_path):
    state = tmp_path / "s.json"
    state.write_text('{"notified": [], "last_collect": {}}')
    snap = {"a": dict(_st("a", "replied"), report={"status": "blocked"})}
    r = pw.cycle(states_fn=_seq(snap), statuses_fn=lambda: {},
                 registry_fn=lambda: REG, state_path=state)
    assert r["transitions"][0]["state"] == "blocked"
    assert r["transitions"][0]["report"]["status"] == "blocked"


def test_entry_error_path_is_throttled(tmp_path):
    state = tmp_path / "s.json"
    state.write_text('{"notified": [], "last_collect": {}}')
    sent = {"a": _st("a", "sent")}
    seen = []

    def reconcile(st, proj, by, statuses=None):
        seen.append(st["dispatch_id"])
        return "sent", "grace"

    kw = dict(states_fn=_seq(sent), statuses_fn=lambda: {"sess-1": "oops"},
              registry_fn=lambda: REG, reconcile_fn=reconcile,
              state_path=state, now_fn=lambda: 1000.0)
    r1 = pw.cycle(**kw)
    r2 = pw.cycle(**kw)
    assert len(seen) == 1
    assert any(e["stage"] == "status_entry" for e in r1["errors"])
    assert r2["collected"] == []


def test_statuses_unavailable_path_is_throttled(tmp_path):
    state = tmp_path / "s.json"
    state.write_text('{"notified": [], "last_collect": {}}')
    sent = {"a": _st("a", "sent")}
    seen = []

    def reconcile(st, proj, by, statuses=None, **kw):
        seen.append(st["dispatch_id"])
        return "sent", "grace"

    def fail():
        raise RuntimeError("down")

    kw = dict(states_fn=_seq(sent), statuses_fn=fail,
              registry_fn=lambda: REG, reconcile_fn=reconcile,
              state_path=state, now_fn=lambda: 1000.0)
    pw.cycle(**kw)
    pw.cycle(**kw)
    assert len(seen) == 1


def test_watch_custom_flush_output_with_skip_text_is_not_misread(tmp_path):
    before = {"a": _st("a", "queued")}
    after = {"a": dict(_st("a", "replied"), report={"status": "done"})}
    out = []

    def flush_fn():
        print("another flush is running; skipped from project name")
        return 0

    r = pw.cycle(states_fn=_seq(before, before, after), flush_fn=flush_fn,
                 statuses_fn=lambda: {}, registry_fn=lambda: REG,
                 reconcile_fn=lambda st, p, by, statuses=None:
                 ("queued", "wait"),
                 state_path=tmp_path / "s.json")
    assert r["flushed"] is True
    assert not any(e["stage"] == "flush" for e in r["errors"])


def test_watch_invalid_session_not_reconciled(tmp_path):
    state = tmp_path / "s.json"
    state.write_text('{"notified": [], "last_collect": {}}')
    bad = dict(_st("a", "sent"), session="../escape")
    reg = {"projects": {"demo": {"session": "../escape"}}}
    seen = []

    def reconcile(st, proj, by, statuses=None):
        seen.append(st["dispatch_id"])
        return "sent", "grace"

    r = pw.cycle(states_fn=_seq({"a": bad}), statuses_fn=lambda: {},
                 registry_fn=lambda: reg, reconcile_fn=reconcile,
                 state_path=state)
    assert seen == []
    assert any(e["stage"] == "session" for e in r["errors"])


def test_verified_terminal_notified(tmp_path):
    state = tmp_path / "s.json"
    state.write_text('{"notified": [], "last_collect": {}}')
    snap = {"a": _st("a", "verified")}
    r = pw.cycle(states_fn=_seq(snap), statuses_fn=lambda: {},
                 registry_fn=lambda: REG, state_path=state)
    assert r["transitions"][0]["state"] == "verified"


def test_no_activity_uses_short_throttle(tmp_path):
    state = tmp_path / "s.json"
    state.write_text('{"notified": [], "last_collect": {}}')
    sent = {"a": _st("a", "sent")}
    seen = []
    times = iter([1000.0, 1030.0, 1100.0])

    def reconcile(st, proj, by, statuses=None):
        seen.append(st["dispatch_id"])
        return "sent", "grace"

    kw = dict(states_fn=_seq(sent), statuses_fn=lambda: {"sess-1": {}},
              registry_fn=lambda: REG, reconcile_fn=reconcile,
              state_path=state, now_fn=lambda: next(times))
    pw.cycle(**kw)
    pw.cycle(**kw)
    pw.cycle(**kw)
    assert len(seen) == 2


def test_statuses_unavailable_uses_short_throttle(tmp_path):
    state = tmp_path / "s.json"
    state.write_text('{"notified": [], "last_collect": {}}')
    sent = {"a": _st("a", "sent")}
    seen = []
    times = iter([1000.0, 1030.0, 1100.0])

    def reconcile(st, proj, by, statuses=None, **kw):
        seen.append(st["dispatch_id"])
        return "sent", "grace"

    def fail():
        raise RuntimeError("down")

    kw = dict(states_fn=_seq(sent), statuses_fn=fail,
              registry_fn=lambda: REG, reconcile_fn=reconcile,
              state_path=state, now_fn=lambda: next(times))
    pw.cycle(**kw)
    pw.cycle(**kw)
    pw.cycle(**kw)
    assert len(seen) == 2


def test_entry_error_with_activity_uses_short_throttle(tmp_path):
    state = tmp_path / "s.json"
    state.write_text('{"notified": [], "last_collect": {}}')
    sent = {"a": _st("a", "sent")}
    seen = []
    times = iter([1000.0, 1030.0, 1100.0])
    entry = {"lastActivityAt": "T1", "activity": "oops"}

    def reconcile(st, proj, by, statuses=None, **kw):
        seen.append(st["dispatch_id"])
        return "sent", "grace"

    kw = dict(states_fn=_seq(sent), statuses_fn=lambda: {"sess-1": entry},
              registry_fn=lambda: REG, reconcile_fn=reconcile,
              state_path=state, now_fn=lambda: next(times))
    pw.cycle(**kw)
    pw.cycle(**kw)
    pw.cycle(**kw)
    assert len(seen) == 2


def test_run_cycle_lock_setup_failure_returns_error(monkeypatch):
    def fail():
        raise OSError("cannot create data dir")

    monkeypatch.setattr(pw.pd, "_ensure_dirs", fail)
    r = pw.run_cycle()
    assert "error" in r
    assert r["transitions"] == []


def test_hook_total_budget_defers_remaining(tmp_path, monkeypatch):
    state = tmp_path / "s.json"
    state.write_text('{"notified": [], "last_collect": {}}')
    snap = {"a": dict(_st("a", "replied"), report={"status": "done"}),
            "b": _st("b", "blocked")}
    ran = []

    def run(cmd, payload):
        ran.append(json.loads(payload)["dispatch_id"])
        time.sleep(0.08)

    monkeypatch.setattr(pw, "ON_TERMINAL_TOTAL_BUDGET", 0.05)
    r1 = pw.cycle(states_fn=_seq(snap), statuses_fn=lambda: {},
                  registry_fn=lambda: REG, state_path=state,
                  on_terminal="notify", run_fn=run)
    assert ran == ["a"]
    assert r1["transitions"][1]["on_terminal_error"].startswith(
        "time budget exceeded")
    monkeypatch.setattr(pw, "ON_TERMINAL_TOTAL_BUDGET", 300)
    r2 = pw.cycle(states_fn=_seq(snap), statuses_fn=lambda: {},
                  registry_fn=lambda: REG, state_path=state,
                  on_terminal="notify", run_fn=run)
    assert ran == ["a", "b"]
    assert set(json.loads(state.read_text())["pending"]) == {"a", "b"}
    assert pw.ack(["a", "b"], state_path=state)["acked"] == ["a", "b"]
    assert json.loads(state.read_text())["notified"] == ["a", "b"]


def test_watch_state_save_fsyncs(tmp_path, monkeypatch):
    import os
    calls = []
    real_fsync = os.fsync

    def spy(fd):
        calls.append(fd)
        return real_fsync(fd)

    monkeypatch.setattr(os, "fsync", spy)
    state = tmp_path / "s.json"
    pw.cycle(states_fn=_seq({}), statuses_fn=lambda: {},
             registry_fn=lambda: REG, state_path=state)
    assert len(calls) >= 1


def test_hook_timeout_capped_by_remaining_budget(tmp_path, monkeypatch):
    state = tmp_path / "s.json"
    state.write_text('{"notified": [], "last_collect": {}}')
    snap = {"a": dict(_st("a", "replied"), report={"status": "done"})}
    seen = {}

    def fake_run(cmd, payload, timeout=None):
        seen["timeout"] = timeout
        return SimpleNamespace(returncode=0, stderr="")

    monkeypatch.setattr(pw, "ON_TERMINAL_TOTAL_BUDGET", 5)
    monkeypatch.setattr(pw, "ON_TERMINAL_TIMEOUT", 120)
    monkeypatch.setattr(pw, "_run_on_terminal", fake_run)
    r = pw.cycle(states_fn=_seq(snap), statuses_fn=lambda: {},
                 registry_fn=lambda: REG, state_path=state,
                 on_terminal="notify")
    assert r["transitions"][0]["dispatch_id"] == "a"
    assert 0 < seen["timeout"] <= 5


def test_fsync_failure_does_not_break_state_save(tmp_path, monkeypatch):
    state = tmp_path / "s.json"
    state.write_text('{"notified": [], "last_collect": {}}')
    snap = {"a": dict(_st("a", "replied"), report={"status": "done"})}
    ran = []

    def boom_fsync(fd):
        raise OSError("fsync failed")

    monkeypatch.setattr(pw.os, "fsync", boom_fsync)
    kw = dict(states_fn=_seq(snap), statuses_fn=lambda: {},
              registry_fn=lambda: REG, state_path=state,
              on_terminal="notify",
              run_fn=lambda cmd, p: ran.append(json.loads(p)["dispatch_id"]))
    r1 = pw.cycle(**kw)
    assert r1["transitions"] and ran == ["a"]
    assert "a" in json.loads(state.read_text())["pending"]
    assert pw.ack(["a"], state_path=state)["acked"] == ["a"]
    assert json.loads(state.read_text())["notified"] == ["a"]
    r2 = pw.cycle(**kw)
    assert r2["transitions"] == [] and ran == ["a"]


def test_notified_is_not_pruned_when_dispatch_temporarily_missing(tmp_path):
    state = tmp_path / "s.json"
    state.write_text('{"notified": ["a"], "last_collect": {}}')
    pw.cycle(states_fn=_seq({}), statuses_fn=lambda: {},
             registry_fn=lambda: REG, state_path=state)
    assert json.loads(state.read_text())["notified"] == ["a"]
    snap = {"a": dict(_st("a", "replied"), report={"status": "done"})}
    ran = []
    r = pw.cycle(states_fn=_seq(snap), statuses_fn=lambda: {},
                 registry_fn=lambda: REG, state_path=state,
                 on_terminal="notify",
                 run_fn=lambda cmd, p: ran.append(p))
    assert r["transitions"] == []
    assert ran == []


def test_deferred_hooks_are_rotated_so_later_transitions_run(tmp_path, monkeypatch):
    state = tmp_path / "s.json"
    state.write_text('{"notified": [], "last_collect": {}}')
    snap = {d: _st(d, "blocked") for d in ("a", "b", "c", "d")}
    ran = []

    def run(cmd, payload):
        did = json.loads(payload)["dispatch_id"]
        ran.append(did)
        if did == "d":
            return SimpleNamespace(returncode=0, stderr="")
        time.sleep(0.1)
        raise RuntimeError("timeout")

    monkeypatch.setattr(pw, "ON_TERMINAL_TOTAL_BUDGET", 0.15)
    kw = dict(states_fn=_seq(snap), statuses_fn=lambda: {},
              registry_fn=lambda: REG, state_path=state,
              on_terminal="notify", run_fn=run)
    for _ in range(3):
        pw.cycle(**kw)
    assert "d" in ran


def test_run_cycle_skipped_reports_warning(tmp_path, monkeypatch):
    monkeypatch.setattr(pw.pd, "DATA_DIR", tmp_path)
    lock_dir = tmp_path / "locks"
    lock_dir.mkdir(parents=True, exist_ok=True)
    lock_path = lock_dir / "watch.lock"
    import fcntl
    with open(lock_path, "a+") as lf:
        fcntl.flock(lf, fcntl.LOCK_EX)
        r = pw.run_cycle()
        assert r["skipped"] == "locked"
        assert "warning" in r




def test_terminal_payload_includes_body_excerpt(tmp_path):
    state = tmp_path / "s.json"
    state.write_text('{"notified": [], "last_collect": {}}')
    snap = {"a": dict(_st("a", "replied"),
                      report={"status": "done",
                              "body_excerpt": "investigation body"})}
    r = pw.cycle(states_fn=_seq(snap), statuses_fn=lambda: {},
                 registry_fn=lambda: REG, state_path=state)
    assert r["transitions"][0]["report"]["body_excerpt"] == "investigation body"


def _terminal_kw(tmp_path, now):
    snap = {"a": dict(_st("a", "replied"), report={"status": "done"})}
    return dict(states_fn=_seq(snap), statuses_fn=lambda: {},
                registry_fn=lambda: REG, now_fn=lambda: now,
                state_path=tmp_path / "s.json")


def test_unacked_terminal_renotifies_after_interval(tmp_path):
    (tmp_path / "s.json").write_text('{"notified": [], "last_collect": {}}')
    r1 = pw.cycle(**_terminal_kw(tmp_path, 1000.0))
    assert [t["dispatch_id"] for t in r1["transitions"]] == ["a"]
    assert "renotify" not in r1["transitions"][0]
    # without ack, no wake inside the interval
    r2 = pw.cycle(**_terminal_kw(
        tmp_path, 1000.0 + pw.RENOTIFY_INTERVAL_SECONDS - 1))
    assert r2["transitions"] == []
    # at/after the interval, renotify with markers
    r3 = pw.cycle(**_terminal_kw(
        tmp_path, 1000.0 + pw.RENOTIFY_INTERVAL_SECONDS))
    assert r3["transitions"][0]["renotify"] is True
    assert r3["transitions"][0]["emits"] == 2
    saved = json.loads((tmp_path / "s.json").read_text())
    assert saved["pending"]["a"]["emits"] == 2
    assert saved["pending"]["a"]["first_emit_at"] == 1000.0
    assert saved["pending"]["a"]["last_emit_at"] == \
        1000.0 + pw.RENOTIFY_INTERVAL_SECONDS


def test_ack_stops_renotify(tmp_path):
    (tmp_path / "s.json").write_text('{"notified": [], "last_collect": {}}')
    pw.cycle(**_terminal_kw(tmp_path, 1000.0))
    res = pw.ack(["a"], state_path=tmp_path / "s.json")
    assert res == {"acked": ["a"], "not_pending": []}
    r = pw.cycle(**_terminal_kw(
        tmp_path, 1000.0 + pw.RENOTIFY_INTERVAL_SECONDS * 10))
    assert r["transitions"] == []
    # repeated ack succeeds
    assert pw.ack(["a"], state_path=tmp_path / "s.json")["acked"] == ["a"]


def test_ack_unknown_id_does_not_mark_notified(tmp_path):
    (tmp_path / "s.json").write_text('{"notified": [], "last_collect": {}}')
    res = pw.ack(["a"], state_path=tmp_path / "s.json")
    assert res == {"acked": [], "not_pending": ["a"]}
    # the unnotified terminal is still reported
    r = pw.cycle(**_terminal_kw(tmp_path, 1000.0))
    assert [t["dispatch_id"] for t in r["transitions"]] == ["a"]


def test_invalid_pending_state_left_untouched(tmp_path):
    state = tmp_path / "s.json"
    payload = '{"notified": [], "last_collect": {}, "pending": []}'
    state.write_text(payload)
    snap = {"a": dict(_st("a", "replied"), report={"status": "done"})}
    r = pw.cycle(states_fn=_seq(snap), statuses_fn=lambda: {},
                 registry_fn=lambda: REG, state_path=state)
    assert any(e["stage"] == "watch_state" for e in r["errors"])
    assert state.read_text() == payload


def test_run_on_terminal_exports_hook_marker_env():
    cmd = (f"{shlex.quote(sys.executable)} -c "
           f"\"import os;print(os.environ.get('{pw.WATCH_HOOK_ENV}'))\"")
    res = pw._run_on_terminal(cmd, "{}")
    assert res.stdout.strip() == "1"


def test_ack_inside_hook_raises_without_changing_state(tmp_path, monkeypatch):
    did = "a" * 16
    state = tmp_path / "s.json"
    original = json.dumps({
        "notified": [], "last_collect": {},
        "pending": {did: {"first_emit_at": 1000.0,
                          "last_emit_at": 1000.0, "emits": 1}},
    })
    state.write_text(original, encoding="utf-8")
    monkeypatch.setenv(pw.WATCH_HOOK_ENV, "1")
    with pytest.raises(RuntimeError, match="inside --on-terminal hook"):
        pw.ack([did], state_path=state)
    assert state.read_text() == original


def test_deferred_hook_not_counted_as_emits_before_run(tmp_path, monkeypatch):
    state = tmp_path / "s.json"
    state.write_text('{"notified": [], "last_collect": {}}')
    snap = {"a": dict(_st("a", "replied"), report={"status": "done"}),
            "b": _st("b", "blocked")}
    ran = []

    def run(cmd, payload):
        did = json.loads(payload)["dispatch_id"]
        ran.append(did)
        if did == "a":
            time.sleep(0.08)

    monkeypatch.setattr(pw, "ON_TERMINAL_TOTAL_BUDGET", 0.05)
    kw = dict(states_fn=_seq(snap), statuses_fn=lambda: {},
              registry_fn=lambda: REG, state_path=state,
              on_terminal="notify", run_fn=run)
    r1 = pw.cycle(**kw)
    assert any(t["dispatch_id"] == "b"
               and t.get("on_terminal_error") for t in r1["transitions"])
    saved = json.loads(state.read_text())
    assert "a" in saved["pending"]
    assert "b" not in saved["pending"]
    monkeypatch.setattr(pw, "ON_TERMINAL_TOTAL_BUDGET", 300)
    r2 = pw.cycle(**kw)
    b_trans = [t for t in r2["transitions"] if t["dispatch_id"] == "b"]
    assert len(b_trans) == 1
    assert "renotify" not in b_trans[0] and "emits" not in b_trans[0]
    saved = json.loads(state.read_text())
    assert saved["pending"]["b"]["emits"] == 1


def test_manual_watch_preserves_hook_deferred_and_pending_timer(tmp_path):
    state = tmp_path / "s.json"
    state.write_text(json.dumps({
        "notified": [], "last_collect": {}, "hook_deferred": ["a"],
        "pending": {"a": {"first_emit_at": 1000.0,
                          "last_emit_at": 1000.0, "emits": 1}}}))
    snap = {"a": dict(_st("a", "replied"), report={"status": "done"})}
    r_manual = pw.cycle(states_fn=_seq(snap), statuses_fn=lambda: {},
                        registry_fn=lambda: REG, state_path=state,
                        now_fn=lambda: 1010.0)
    assert [t["dispatch_id"] for t in r_manual["transitions"]] == ["a"]
    assert r_manual["transitions"][0]["emits"] == 2
    assert r_manual["transitions"][0]["renotify"] is True
    saved = json.loads(state.read_text())
    assert saved["hook_deferred"] == ["a"]
    assert saved["pending"]["a"]["last_emit_at"] == 1000.0
    assert saved["pending"]["a"]["emits"] == 2
    ran = []
    r_hook = pw.cycle(states_fn=_seq(snap), statuses_fn=lambda: {},
                      registry_fn=lambda: REG, state_path=state,
                      on_terminal="notify", now_fn=lambda: 1010.0,
                      run_fn=lambda cmd, payload: ran.append(
                          json.loads(payload)["dispatch_id"]))
    assert ran == ["a"]
    assert [t["dispatch_id"] for t in r_hook["transitions"]] == ["a"]


def test_manual_watch_deferred_without_pending_is_ackable(tmp_path):
    state = tmp_path / "s.json"
    state.write_text(json.dumps({
        "notified": [], "last_collect": {}, "hook_deferred": ["a"]}))
    snap = {"a": dict(_st("a", "replied"), report={"status": "done"})}
    r_manual = pw.cycle(states_fn=_seq(snap), statuses_fn=lambda: {},
                        registry_fn=lambda: REG, state_path=state,
                        now_fn=lambda: 1000.0)
    assert [t["dispatch_id"] for t in r_manual["transitions"]] == ["a"]
    assert "renotify" not in r_manual["transitions"][0]
    saved = json.loads(state.read_text())
    assert saved["hook_deferred"] == ["a"]
    assert saved["pending"]["a"]["emits"] == 1
    assert pw.ack(["a"], state_path=state) == {
        "acked": ["a"], "not_pending": []}
    saved = json.loads(state.read_text())
    assert saved["notified"] == ["a"]
    assert saved["pending"] == {}
    assert saved["hook_deferred"] == []
    r_again = pw.cycle(states_fn=_seq(snap), statuses_fn=lambda: {},
                       registry_fn=lambda: REG, state_path=state,
                       now_fn=lambda: 2000.0)
    assert r_again["transitions"] == []


@pytest.mark.parametrize("value", ["0", "false", "FALSE", "no", "off"])
def test_ack_allowed_with_falsey_hook_env(tmp_path, monkeypatch, value):
    did = "a" * 16
    state = tmp_path / "s.json"
    state.write_text(json.dumps({
        "notified": [], "last_collect": {},
        "pending": {did: {"first_emit_at": 1000.0,
                          "last_emit_at": 1000.0, "emits": 1}}}))
    monkeypatch.setenv(pw.WATCH_HOOK_ENV, value)
    assert pw.ack([did], state_path=state)["acked"] == [did]


@pytest.mark.parametrize("value", ["1", "true", "YES", "on"])
def test_ack_refused_with_truthy_hook_env(tmp_path, monkeypatch, value):
    did = "a" * 16
    state = tmp_path / "s.json"
    state.write_text(json.dumps({
        "notified": [], "last_collect": {},
        "pending": {did: {"first_emit_at": 1000.0,
                          "last_emit_at": 1000.0, "emits": 1}}}))
    monkeypatch.setenv(pw.WATCH_HOOK_ENV, value)
    with pytest.raises(RuntimeError, match="inside --on-terminal hook"):
        pw.ack([did], state_path=state)
