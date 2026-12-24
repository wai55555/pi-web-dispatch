"""Automatic monitoring cycle: flush + collect + terminal detection.

Intended to be run periodically (e.g. every minute from cron, a systemd
timer, or an agent hook) so queued dispatches are sent as soon as a slot
frees and replies are collected without an agent polling.

- If anything is queued, flush runs (lane decisions stay inside flush).
  Flush is serialized with manual ``flush`` by a file lock.
- Queued dispatches with a missing queue file are settled (queue-lost), and
  sent/unknown dispatches whose session is idle (or absent from the status
  list) are collected; busy sessions are left alone because fetching their
  messages is expensive. Unchanged activity skips refetching only during
  the abandonment grace period, so grace expiry and failed collects are
  retried.
- Dispatches that reached a terminal state and have not been notified
  yet are reported as transitions in the JSON result, including ones
  terminalized by another process between cycles. With
  ``--on-terminal CMD``, CMD runs for each transition with the transition
  JSON on stdin. Notification is at-least-once: a non-zero exit or
  exception is recorded and retried on the next cycle, state is saved after
  each successful notification, and a crash between command completion and
  that save can re-run one command. Hook stdout/stderr is captured and not
  mixed into watch's JSON output.
- The state file is validated: a missing file is treated as the first run
  (existing terminals are seeded as notified), while an unreadable or
  malformed file is reported as an error and left untouched so notifications
  are neither lost nor replayed.
- ``--dry-run`` performs no side effects, including no directory/lock/state
  creation, and is not subject to the watch lock.
"""
import fcntl
import io
import json
import subprocess
import time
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


def _add_error(result, stage, error=None, exc=None, **extra):
    entry = {"stage": stage}
    entry.update({k: v for k, v in extra.items() if v is not None})
    if error is None and exc is not None:
        error = f"{type(exc).__name__}: {exc}"
    if error is not None:
        entry["error"] = error
    result["errors"].append(entry)


def _load_watch_state(path):
    """Return (status, state_or_error). status is missing | ok | invalid."""
    p = Path(path)
    if not p.exists():
        return "missing", None
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
    except Exception as e:
        return "invalid", f"unreadable watch state: {type(e).__name__}: {e}"
    if not isinstance(data, dict):
        return "invalid", "watch state is not a JSON object"
    notified = data.get("notified")
    last_collect = data.get("last_collect")
    if not isinstance(notified, list) or not all(
            isinstance(d, str) for d in notified):
        return "invalid", "watch state notified must be a list of dispatch ids"
    if not isinstance(last_collect, dict):
        return "invalid", "watch state last_collect must be an object"
    for did, entry in last_collect.items():
        if not isinstance(did, str) or not isinstance(entry, dict) \
                or not isinstance(entry.get("checked_at"), (int, float)):
            return "invalid", f"watch state last_collect entry invalid: {did!r}"
    return "ok", {"notified": list(notified), "last_collect": last_collect}


def _save_watch_state(path, notified, last_collect, after):
    data = {
        "notified": sorted(d for d in notified if d in after),
        "last_collect": {
            d: v for d, v in last_collect.items()
            if after.get(d, {}).get("state") in ("sent", "unknown")},
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
    tmp.replace(path)


def _run_on_terminal(cmd, payload):
    return subprocess.run(
        cmd, shell=True, input=payload, text=True, timeout=120,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE)


def cycle(dry_run=False, on_terminal=None, flush_fn=None, states_fn=None,
          statuses_fn=None, reconcile_fn=None, registry_fn=None,
          state_path=None, run_fn=None, now_fn=None):
    states_fn = states_fn or _states
    before = states_fn()
    queued = sum(1 for s in before.values() if s.get("state") == "queued")
    result = {"queued": queued, "flushed": False, "collected": [],
              "transitions": [], "dry_run": dry_run, "errors": []}
    if dry_run:
        return result
    state_path = Path(state_path or _state_path())
    load_status, loaded = _load_watch_state(state_path)
    state_valid = load_status != "invalid"
    if load_status == "invalid":
        _add_error(result, "watch_state", error=loaded)
        wstate = {"notified": [], "last_collect": {}}
    elif load_status == "missing":
        # First run: seed existing terminals as notified so history is not
        # replayed.
        wstate = {"notified": [d for d, s in before.items()
                               if s.get("state") in WATCH_TERMINAL],
                  "last_collect": {}}
    else:
        wstate = loaded
    notified = set(wstate.get("notified") or [])
    last_collect = dict(wstate.get("last_collect") or {})

    if queued:
        buf = io.StringIO()
        try:
            with redirect_stdout(buf):
                rc = (flush_fn or (lambda: pd.cmd_flush(None)))()
            result["flushed"] = True
            result["flush_rc"] = rc
        except Exception as e:
            _add_error(result, "flush", exc=e)
        if buf.getvalue().strip():
            result["flush_output"] = buf.getvalue().strip()[-500:]

    try:
        statuses = (statuses_fn or pd.fetch_statuses)()
    except Exception as e:
        statuses = None
        _add_error(result, "statuses", exc=e)

    registry = None
    if statuses is not None or queued:
        try:
            registry = (registry_fn or pd.load_registry)()
        except Exception as e:
            _add_error(result, "registry", exc=e)

    if registry is not None:
        reconcile = reconcile_fn or pd.reconcile_dispatch
        try:
            current = states_fn()
        except Exception as e:
            current = {}
            _add_error(result, "states", exc=e)
        now = (now_fn or time.time)()
        for st in sorted(current.values(),
                         key=lambda s: s.get("state_ts") or 0):
            state = st.get("state")
            if state not in ("sent", "unknown", "queued"):
                continue
            did = st.get("dispatch_id")
            try:
                proj = pd.get_project(registry, st.get("project"))
            except Exception as e:
                _add_error(result, "get_project", exc=e, dispatch_id=did,
                           project=st.get("project"))
                continue
            if state == "queued":
                try:
                    cur, note = reconcile(st, proj, "watch",
                                          statuses=statuses)
                except Exception as e:
                    _add_error(result, "reconcile", exc=e, dispatch_id=did)
                    cur, note = state, (
                        f"warning: {type(e).__name__}: {e}")
                result["collected"].append(
                    {"dispatch_id": did, "project": st.get("project"),
                     "state": cur, "note": note})
                continue
            if statuses is None:
                continue
            session = st.get("session") or proj.get("session")
            entry = statuses.get(session)
            if entry is not None and pd.session_busy(entry):
                continue
            # Avoid refetching the whole session every cycle while a
            # report-less dispatch sits in its grace period. Re-evaluate
            # once the grace window could have elapsed, and retry after
            # failures.
            activity = (entry or {}).get("lastActivityAt")
            prev = last_collect.get(did)
            if activity is not None and isinstance(prev, dict) \
                    and prev.get("activity") == activity:
                checked = prev.get("checked_at")
                if isinstance(checked, (int, float)) \
                        and now - checked < pd.GRACE_SECONDS:
                    continue
            try:
                cur, note = reconcile(st, proj, "watch",
                                      statuses=statuses)
            except Exception as e:
                last_collect.pop(did, None)
                _add_error(result, "reconcile", exc=e, dispatch_id=did)
                result["collected"].append(
                    {"dispatch_id": did, "project": st.get("project"),
                     "state": state,
                     "note": f"warning: {type(e).__name__}: {e}"})
                continue
            if activity is not None:
                last_collect[did] = {"activity": activity,
                                     "checked_at": now}
            else:
                last_collect.pop(did, None)
            result["collected"].append(
                {"dispatch_id": did, "project": st.get("project"),
                 "state": cur, "note": note})

    after_ok = True
    try:
        after = states_fn()
    except Exception as e:
        after = {}
        after_ok = False
        _add_error(result, "states", exc=e)

    if state_valid and after_ok:
        for did, st in after.items():
            if st.get("state") in WATCH_TERMINAL and did not in notified:
                t = {"dispatch_id": did, "project": st.get("project"),
                     "state": st.get("state")}
                if st.get("report"):
                    t["report"] = st["report"]
                result["transitions"].append(t)
        if on_terminal:
            run = run_fn or _run_on_terminal
            for t in result["transitions"]:
                did = t["dispatch_id"]
                try:
                    res = run(on_terminal, json.dumps(t, ensure_ascii=False))
                    rc = getattr(res, "returncode",
                                 res if isinstance(res, int) else 0)
                    if rc not in (None, 0):
                        stderr = (getattr(res, "stderr", "") or "").strip()[-300:]
                        raise RuntimeError(
                            f"on-terminal command exited {rc}"
                            + (f": {stderr}" if stderr else ""))
                except Exception as e:
                    t["on_terminal_error"] = f"{type(e).__name__}: {e}"
                    _add_error(result, "on_terminal", exc=e, dispatch_id=did)
                else:
                    notified.add(did)
                    _save_watch_state(state_path, notified, last_collect, after)
        else:
            for t in result["transitions"]:
                notified.add(t["dispatch_id"])
        _save_watch_state(state_path, notified, last_collect, after)
    return result


def run_cycle(dry_run=False, on_terminal=None):
    """One locked cycle; never raises, monitoring must not jam."""
    if dry_run:
        try:
            return cycle(dry_run=True, on_terminal=on_terminal)
        except Exception as e:
            return {"error": f"{type(e).__name__}: {e}", "dry_run": True,
                    "transitions": []}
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
