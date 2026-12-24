import json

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
