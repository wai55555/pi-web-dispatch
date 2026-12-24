"""Automatic monitoring cycle: flush + collect + terminal detection.

Intended to be run periodically (e.g. every minute from cron, a systemd
timer, or an agent hook) so queued dispatches are sent as soon as a slot
frees and replies are collected without an agent polling.

- If anything is queued, flush runs (lane decisions stay inside flush).
- Sent/unknown dispatches whose session is idle (or absent from the
  status list) are collected; busy sessions are left alone because
  fetching their messages is expensive.
- Dispatches that reached a terminal state and have not been notified
  yet are reported as transitions in the JSON result, including ones
  terminalized by another process between cycles. With
  ``--on-terminal CMD``, CMD runs once per transition with the
  transition JSON on stdin.
- ``--dry-run`` performs no side effects.
"""
import fcntl
import io
import json
import subprocess
from contextlib import redirect_stdout
from pathlib import Path

from . import cli as pd

# Terminal for monitoring purposes. replied/blocked are not in
# TERMINAL_STATES (resend semantics) but are terminal here.
WATCH_TERMINAL = tuple(pd.TERMINAL_STATES) + ("replied", "blocked")


def _states():
    return pd.derive_states(pd.read_ledger())


def _state_path():
    return pd._p("watch_state.json")


def _load_json(path, default):
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except Exception:
        return default


def cycle(dry_run=False, on_terminal=None, flush_fn=None, states_fn=None,
          statuses_fn=None, reconcile_fn=None, registry_fn=None,
          state_path=None, run_fn=None):
    states_fn = states_fn or _states
    before = states_fn()
    queued = sum(1 for s in before.values() if s.get("state") == "queued")
    result = {"queued": queued, "flushed": False, "collected": [],
              "transitions": [], "dry_run": dry_run}
    if dry_run:
        return result
    state_path = Path(state_path or _state_path())
    wstate = _load_json(state_path, None)
    if wstate is None:
        # Seed existing terminals as notified so history is not replayed.
        wstate = {"notified": [d for d, s in before.items()
                               if s.get("state") in WATCH_TERMINAL],
                  "last_collect": {}}
    notified = set(wstate.get("notified") or [])
    last_collect = dict(wstate.get("last_collect") or {})
    if queued:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = (flush_fn or (lambda: pd.cmd_flush(None)))()
        result["flushed"] = True
        result["flush_rc"] = rc
        result["flush_output"] = buf.getvalue().strip()[-500:]
    try:
        statuses = (statuses_fn or pd.fetch_statuses)()
    except Exception:
        statuses = None
    if statuses is not None:
        registry = (registry_fn or pd.load_registry)()
        reconcile = reconcile_fn or pd.reconcile_dispatch
        current = states_fn()
        for st in sorted(current.values(),
                         key=lambda s: s.get("state_ts") or 0):
            if st.get("state") not in ("sent", "unknown"):
                continue
            proj = pd.get_project(registry, st["project"])
            session = st.get("session") or proj.get("session")
            entry = statuses.get(session)
            if entry is not None and pd.session_busy(entry):
                continue
            # Avoid refetching the whole session every cycle while a
            # report-less dispatch sits in its grace period.
            activity = (entry or {}).get("lastActivityAt")
            if activity is not None and \
                    last_collect.get(st["dispatch_id"]) == activity:
                continue
            if activity is not None:
                last_collect[st["dispatch_id"]] = activity
            try:
                cur, note = reconcile(st, proj, "watch", statuses=statuses)
            except Exception as e:
                cur, note = st["state"], f"warning: {type(e).__name__}: {e}"
            result["collected"].append(
                {"dispatch_id": st["dispatch_id"], "project": st["project"],
                 "state": cur, "note": note})
    after = states_fn()
    for did, st in after.items():
        if st.get("state") in WATCH_TERMINAL and did not in notified:
            t = {"dispatch_id": did, "project": st.get("project"),
                 "state": st["state"]}
            if st.get("report"):
                t["report"] = st["report"]
            result["transitions"].append(t)
            notified.add(did)
    if on_terminal:
        run = run_fn or (lambda cmd, payload: subprocess.run(
            cmd, shell=True, input=payload, text=True, timeout=120))
        for t in result["transitions"]:
            try:
                run(on_terminal, json.dumps(t, ensure_ascii=False))
            except Exception as e:
                t["on_terminal_error"] = f"{type(e).__name__}: {e}"
    wstate["notified"] = sorted(
        d for d in notified
        if after.get(d, {}).get("state") in WATCH_TERMINAL)
    wstate["last_collect"] = {
        d: a for d, a in last_collect.items()
        if after.get(d, {}).get("state") in ("sent", "unknown")}
    state_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = state_path.with_suffix(".tmp")
    tmp.write_text(json.dumps(wstate, ensure_ascii=False), encoding="utf-8")
    tmp.replace(state_path)
    return result


def run_cycle(dry_run=False, on_terminal=None):
    """One locked cycle; never raises, monitoring must not jam."""
    pd._ensure_dirs()
    lock_path = pd.locks_dir() / "watch.lock"
    with open(lock_path, "w") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return {"skipped": "locked", "transitions": []}
        try:
            return cycle(dry_run=dry_run, on_terminal=on_terminal)
        except Exception as e:
            return {"error": f"{type(e).__name__}: {e}", "transitions": []}
