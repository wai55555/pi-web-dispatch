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
- Sessions whose status entry has no lastActivityAt, or collections
  deferred by statuses/entry errors, use a shorter 60-second throttle so
  newly arriving reports are detected sooner while still avoiding
  per-cycle refetching.
- Dispatches that reached a terminal state and have not been notified
  yet are reported as transitions in the JSON result, including ones
  terminalized by another process between cycles. With
  ``--on-terminal CMD``, CMD runs for each transition with the transition
  JSON on stdin. Notification is at-least-once: a non-zero exit or
  exception is recorded and retried on the next cycle, state is saved after
  each successful notification, and a crash between command completion and
  that save can re-run one command. Hook stdout/stderr is captured and not
  mixed into watch's JSON output.
- Terminal alerts are ack-based: transitions emitted enter ``pending``
  (first_emit_at/last_emit_at/emits) and only move to ``notified`` after
  ``pi-web-dispatch watch ack <dispatch_id>...``. Unacked alerts renotify
  every 600 seconds with ``renotify``/``emits`` markers and re-run
  ``--on-terminal``. Ack waits for the watch lock; ids not in pending are
  not marked notified, and a repeated ack succeeds.
- The state file is validated: a missing file is treated as the first run
  (existing terminals are seeded as notified), while an unreadable or
  malformed file is reported as an error and left untouched so notifications
  are neither lost nor replayed. Legacy ``last_collect`` activity strings are
  migrated without changing ``notified``; invalid individual ``last_collect``
  entries are discarded without suppressing notifications. To recover a
  corrupt file, edit it into valid JSON with ``notified`` listing
  already-notified ids (or restore a backup); do not delete it while
  unnotified terminals exist, and do not reset ``notified`` to ``[]``, because
  a missing file seeds all current terminals as notified and an empty list
  replays all terminal history.
- ``--dry-run`` performs no side effects, including no directory/lock/state
  creation, and is not subject to the watch lock. It reports queued count
  and a preview of currently terminal unnotified transitions only (it does
  not simulate collect/abandonment transitions); hooks are not run. With an
  invalid state file, it reports the error and previews all current terminal
  entries to help rebuild the notified list.
- Terminal hook processing has a per-cycle total budget
  (``ON_TERMINAL_TOTAL_BUDGET``, 300s); default subprocess hooks are capped
  to the remaining budget as well as each hook timeout, and remaining
  transitions are deferred to the next cycle with an error.
  Watch state writes fsync the temp file and parent directory before/after
  atomic replace when supported.
- Hooks inherit the full process environment (including
  ``PI_WEB_ACCESS_TOKEN`` if set), capture stdout/stderr in memory without a
  size limit, and use UTF-8 with replacement decoding plus a 120-second
  timeout. On timeout the hook's process group is killed and captured stderr
  is included in the error when available. Descendants that detach into a new
  session (e.g. ``setsid``) can survive the process-group kill, draining
  pipes after the kill can wait up to 5 seconds, and a hook whose descendants
  keep stdout/stderr open can be reported as timed out and retried every
  cycle even after the hook process itself exited successfully.
"""
import inspect
import io
import json
import math
import os
import signal
import subprocess
import time
import uuid
from contextlib import redirect_stdout
from pathlib import Path

from . import cli as pd

# Terminal for monitoring purposes. replied/blocked are not in
# TERMINAL_STATES (resend semantics) but are terminal here.
WATCH_TERMINAL = tuple(pd.TERMINAL_STATES) + ("replied", "blocked",
                                              "verified")
ON_TERMINAL_TIMEOUT = 120
ON_TERMINAL_TOTAL_BUDGET = 300
NO_ACTIVITY_THROTTLE_SECONDS = 60
SHORT_THROTTLE_SENTINELS = (
    "__no_activity__", "__statuses_unavailable__", "__status_entry_invalid__")
# Unacknowledged terminal alerts renotify at this interval. The hook wake
# happens only when transitions is non-empty, so each renotify wakes the
# agent once.
RENOTIFY_INTERVAL_SECONDS = 600
WATCH_HOOK_ENV = "PI_WEB_DISPATCH_WATCH_IN_HOOK"


def in_watch_hook():
    """True when running inside an --on-terminal hook subprocess."""
    value = (os.environ.get(WATCH_HOOK_ENV) or "").strip().lower()
    return value in ("1", "true", "yes", "on")


def _states():
    return pd.derive_states(pd.read_ledger())


def _state_path():
    return pd._p("watch_state.json")


def _ledger_ready():
    try:
        return pd.ledger_file_has_content()
    except Exception:
        return False


def _finite_number(value):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    try:
        return math.isfinite(value)
    except (OverflowError, TypeError, ValueError):
        return False


def _seed_eligible(st, cutoff):
    st_ts = st.get("state_ts")
    return (st.get("state") in WATCH_TERMINAL
            and _finite_number(cutoff)
            and _finite_number(st_ts)
            and st_ts + 1 <= cutoff)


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
    hook_deferred = data.get("hook_deferred", [])
    if not isinstance(hook_deferred, list) or not all(
            isinstance(d, str) for d in hook_deferred):
        return "invalid", "watch state hook_deferred must be a list of dispatch ids"
    seed_pending = data.get("seed_pending", False)
    if not isinstance(seed_pending, bool):
        return "invalid", "watch state seed_pending must be a boolean"
    seed_cutoff = data.get("seed_cutoff")
    if isinstance(seed_cutoff, bool) \
            or (seed_cutoff is not None
                and not isinstance(seed_cutoff, (int, float))):
        return "invalid", "watch state seed_cutoff must be numeric or null"
    if seed_cutoff is not None and not _finite_number(seed_cutoff):
        return "invalid", "watch state seed_cutoff must be finite"
    if seed_pending and seed_cutoff is None:
        return "invalid", "watch state seed_pending requires seed_cutoff"
    pending_raw = data.get("pending", {})
    if not isinstance(pending_raw, dict):
        return "invalid", "watch state pending must be an object"
    pending = {}
    for did, entry in pending_raw.items():
        if not isinstance(did, str):
            return "invalid", "watch state pending keys must be dispatch ids"
        if not isinstance(entry, dict):
            return "invalid", "watch state pending entry must be an object"
        first = entry.get("first_emit_at")
        last = entry.get("last_emit_at")
        emits = entry.get("emits")
        if not _finite_number(first) or not _finite_number(last):
            return "invalid", (
                "watch state pending timestamps must be finite numbers")
        if isinstance(emits, bool) or not isinstance(emits, int) \
                or emits < 1:
            return "invalid", (
                "watch state pending emits must be a positive integer")
        pending[did] = {"first_emit_at": float(first),
                        "last_emit_at": float(last), "emits": emits}
    normalized_lc = {}
    for did, entry in last_collect.items():
        if not isinstance(did, str):
            continue
        if isinstance(entry, dict):
            checked = entry.get("checked_at")
            if not isinstance(checked, (int, float)) \
                    or isinstance(checked, bool):
                continue
            try:
                checked_f = float(checked)
            except (OverflowError, ValueError):
                continue
            if not math.isfinite(checked_f):
                continue
            normalized_lc[did] = {"activity": entry.get("activity"),
                                  "checked_at": checked_f}
        elif entry is None or isinstance(entry, (str, int, float)):
            # Legacy format stored only the activity value; always re-check
            # once instead of suppressing collection.
            normalized_lc[did] = {"activity": entry, "checked_at": 0.0,
                                  "legacy": True}
    return "ok", {"notified": list(notified), "last_collect": normalized_lc,
                  "hook_deferred": list(hook_deferred),
                  "seed_pending": seed_pending,
                  "seed_cutoff": seed_cutoff,
                  "pending": pending}


def _throttle_limit(activity):
    if activity in SHORT_THROTTLE_SENTINELS:
        return NO_ACTIVITY_THROTTLE_SECONDS
    return pd.GRACE_SECONDS


def _write_watch_state(path, data, force=False):
    payload = json.dumps(data, ensure_ascii=True)
    if not force:
        try:
            if path.exists() and path.read_text(encoding="utf-8") == payload:
                return
        except Exception:
            pass
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(
        f"{path.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp")
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(payload)
            f.flush()
            try:
                os.fsync(f.fileno())
            except Exception:
                pass
        tmp.replace(path)
        try:
            dir_fd = os.open(str(path.parent), os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        except Exception:
            pass
    except Exception:
        try:
            tmp.unlink(missing_ok=True)
        except Exception:
            pass
        raise


def _save_watch_state(path, notified, last_collect, after,
                      hook_deferred=None, seed_pending=False,
                      seed_cutoff=None, pending=None, force=False):
    pending_map = pending if isinstance(pending, dict) else {}
    data = {
        "notified": sorted(notified),
        "last_collect": {
            d: v for d, v in last_collect.items()
            if after.get(d, {}).get("state") in ("sent", "unknown")},
        "hook_deferred": list(hook_deferred or []),
        "seed_pending": bool(seed_pending),
        "seed_cutoff": seed_cutoff,
        "pending": {
            d: {"first_emit_at": p.get("first_emit_at"),
                "last_emit_at": p.get("last_emit_at"),
                "emits": p.get("emits")}
            for d, p in pending_map.items()
            if d not in notified
            and _transition_state(after.get(d, {})) in WATCH_TERMINAL},
    }
    _write_watch_state(path, data, force=force)


def ack(dispatch_ids, state_path=None):
    """Move acknowledged terminal alerts from pending to notified.

    An id that is not pending (and not already notified) is not marked as
    notified, so a mistaken ack cannot bury an unnotified terminal. A
    repeated ack of an already-notified id succeeds. The caller must hold
    the watch lock; calling from inside an --on-terminal hook is refused
    immediately because the hook runs while the lock is held.
    """
    if in_watch_hook():
        raise RuntimeError(
            "watch ack cannot run from inside --on-terminal hook; "
            "ack after the hook returns")
    state_path = Path(state_path or _state_path())
    status, loaded = _load_watch_state(state_path)
    if status != "ok":
        return {"acked": [], "not_pending": list(dispatch_ids)}
    notified = set(loaded.get("notified") or [])
    pending = dict(loaded.get("pending") or {})
    hook_deferred = list(loaded.get("hook_deferred") or [])
    acked, not_pending = [], []
    for did in dispatch_ids:
        if did in pending:
            del pending[did]
            notified.add(did)
            acked.append(did)
        elif did in notified:
            acked.append(did)  # repeated ack succeeds
        else:
            not_pending.append(did)
    data = {
        "notified": sorted(notified),
        "last_collect": loaded.get("last_collect") or {},
        "hook_deferred": [d for d in hook_deferred
                          if d not in notified],
        "seed_pending": bool(loaded.get("seed_pending")),
        "seed_cutoff": loaded.get("seed_cutoff"),
        "pending": {d: p for d, p in pending.items()
                    if d not in notified},
    }
    _write_watch_state(state_path, data, force=True)
    return {"acked": acked, "not_pending": not_pending}


def _run_on_terminal(cmd, payload, timeout=None):
    timeout = ON_TERMINAL_TIMEOUT if timeout is None else timeout
    env = dict(os.environ)
    env[WATCH_HOOK_ENV] = "1"
    proc = subprocess.Popen(
        cmd, shell=True, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
        stderr=subprocess.PIPE, text=True, encoding="utf-8", errors="replace",
        start_new_session=True, env=env)
    try:
        out, err = proc.communicate(input=payload, timeout=timeout)
    except subprocess.TimeoutExpired:
        kill_failed = False
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except OSError:
            try:
                proc.kill()
            except Exception:
                kill_failed = True
        drain_failed = False
        try:
            out, err = proc.communicate(timeout=5)
        except Exception:
            out, err = "", ""
            drain_failed = True
        if kill_failed or drain_failed:
            note = ("hook process could not be killed or reaped; it may "
                    "still be running")
            err = (err + "\n" + note) if err else note
        raise subprocess.TimeoutExpired(cmd, timeout, output=out, stderr=err)
    except Exception:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except OSError:
            try:
                proc.kill()
            except Exception:
                pass
        try:
            proc.communicate(timeout=5)
        except Exception:
            pass
        raise
    return subprocess.CompletedProcess(proc.args, proc.returncode, out, err)


def _transition_state(st):
    state = st.get("state")
    report = st.get("report")
    if state == "replied" and isinstance(report, dict) \
            and report.get("status") == "blocked":
        return "blocked"
    return state


def _call_reconcile(reconcile, st, proj, detected_by, statuses,
                    allow_abandonment=True, refetch_statuses=True):
    kw = {"statuses": statuses}
    try:
        params = inspect.signature(reconcile).parameters
        accepts_var = any(
            p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
        if accepts_var or "refetch_statuses" in params:
            kw["refetch_statuses"] = refetch_statuses
        if accepts_var or "allow_abandonment" in params:
            kw["allow_abandonment"] = allow_abandonment
    except (TypeError, ValueError):
        pass
    return reconcile(st, proj, detected_by, **kw)


def cycle(dry_run=False, on_terminal=None, flush_fn=None, states_fn=None,
          statuses_fn=None, reconcile_fn=None, registry_fn=None,
          state_path=None, run_fn=None, now_fn=None):
    using_default_states = states_fn is None
    ledger_error = None
    ledger_fatal = None
    snapshot_ready = False
    runtime_ledger_errors = []
    if using_default_states:
        try:
            events, ledger_errors = pd.read_ledger_with_errors()
        except pd.LedgerReadError as e:
            events, ledger_errors = [], [str(e)]
            ledger_fatal = str(e)
        if ledger_errors:
            ledger_error = (f"ledger has {len(ledger_errors)} read error(s); "
                            "state transitions deferred")
        snapshot_ready = bool(events)
        before = pd.derive_states(events)

        def states_fn():
            try:
                ev, errs = pd.read_ledger_with_errors()
            except pd.LedgerReadError as e:
                runtime_ledger_errors.append(str(e))
                return {}
            if errs:
                runtime_ledger_errors.append(
                    f"ledger has {len(errs)} read error(s); "
                    "state transitions deferred")
            return pd.derive_states(ev)
    else:
        before = states_fn()
    queued = sum(1 for s in before.values() if s.get("state") == "queued")
    result = {"queued": queued, "flushed": False, "collected": [],
              "transitions": [], "dry_run": dry_run, "errors": []}
    now = None
    queue_files = []
    if using_default_states:
        queue_files, orphan_files, queue_error = pd.scan_queue_files(before)
        if queue_error:
            _add_error(result, "queue", error=queue_error)
        elif queue_files and not snapshot_ready:
            if ledger_fatal:
                reason = "ledger file unreadable"
            else:
                try:
                    exists = pd.ledger_path().exists()
                except Exception:
                    exists = None
                if exists is False:
                    reason = "ledger file missing"
                else:
                    reason = "ledger file empty or whitespace-only"
            _add_error(result, "queue",
                       error=f"{len(queue_files)} queue file(s) present but "
                       f"{reason}; queue held")
        elif orphan_files:
            _add_error(result, "queue",
                       error=f"{len(orphan_files)} orphan queue file(s) "
                       "without ledger record: "
                       + ", ".join(qf.name for qf in orphan_files))
    state_path = Path(state_path or _state_path())
    if ledger_fatal:
        result["error"] = ledger_fatal
        result["dry_run"] = dry_run
        if not dry_run:
            try:
                load_status, _ = _load_watch_state(state_path)
                if load_status == "missing":
                    _save_watch_state(state_path, set(), {}, {}, [], True,
                                      time.time(), force=True)
            except Exception as e:
                _add_error(result, "watch_state_save", exc=e)
        return result
    initial_ledger_error = bool(ledger_error)
    if ledger_error:
        _add_error(result, "ledger", error=ledger_error)
    ledger_ready = snapshot_ready if using_default_states else _ledger_ready()
    runtime_seen = 0

    def record_runtime_errors():
        nonlocal runtime_seen
        while runtime_seen < len(runtime_ledger_errors):
            _add_error(result, "ledger",
                       error=runtime_ledger_errors[runtime_seen])
            runtime_seen += 1

    if dry_run:
        if ledger_error:
            result["preview_deferred"] = (
                "ledger read errors; transition preview suppressed")
            return result
        load_status, loaded = _load_watch_state(state_path)
        if load_status == "invalid":
            _add_error(result, "watch_state", error=loaded)
            for did, st in before.items():
                wire_state = _transition_state(st)
                if wire_state in WATCH_TERMINAL:
                    t = {"dispatch_id": did, "project": st.get("project"),
                         "state": wire_state}
                    if st.get("report"):
                        t["report"] = st["report"]
                    result["transitions"].append(t)
            return result
        if load_status == "missing":
            notified = set() if not ledger_ready else {
                d for d, s in before.items()
                if s.get("state") in WATCH_TERMINAL}
        else:
            notified = set(loaded.get("notified") or [])
            if loaded.get("seed_pending") and ledger_ready \
                    and not initial_ledger_error:
                cutoff = loaded.get("seed_cutoff")
                for d, s in before.items():
                    if _seed_eligible(s, cutoff):
                        notified.add(d)
        for did, st in before.items():
            wire_state = _transition_state(st)
            if wire_state in WATCH_TERMINAL and did not in notified:
                t = {"dispatch_id": did, "project": st.get("project"),
                     "state": wire_state}
                if st.get("report"):
                    t["report"] = st["report"]
                result["transitions"].append(t)
        return result
    load_status, loaded = _load_watch_state(state_path)
    state_valid = load_status != "invalid"
    if load_status == "invalid":
        _add_error(result, "watch_state", error=loaded)
        wstate = {"notified": [], "last_collect": {},
                  "hook_deferred": [], "seed_pending": False,
                  "pending": {}}
    elif load_status == "missing":
        seed_pending = (using_default_states
                        and (not ledger_ready or initial_ledger_error))
        # First run: seed existing terminals as notified so history is not
        # replayed, unless the ledger file is temporarily absent/empty/errored.
        wstate = {"notified": [] if seed_pending else [
                      d for d, s in before.items()
                      if s.get("state") in WATCH_TERMINAL],
                  "last_collect": {}, "hook_deferred": [],
                  "seed_pending": seed_pending,
                  "seed_cutoff": time.time() if seed_pending else None,
                  "pending": {}}
    else:
        wstate = loaded
    notified = set(wstate.get("notified") or [])
    pending = dict(wstate.get("pending") or {})
    last_collect = dict(wstate.get("last_collect") or {})
    hook_deferred = list(wstate.get("hook_deferred") or [])
    seed_pending = bool(wstate.get("seed_pending"))
    seed_cutoff = wstate.get("seed_cutoff")
    if seed_pending and using_default_states and ledger_ready \
            and not initial_ledger_error and not runtime_ledger_errors:
        for d, s in before.items():
            if _seed_eligible(s, seed_cutoff):
                notified.add(d)
        seed_pending = False
        seed_cutoff = None
    if using_default_states and load_status == "missing" and seed_pending:
        try:
            _save_watch_state(state_path, notified, last_collect, {},
                              hook_deferred, seed_pending=True,
                              seed_cutoff=seed_cutoff, pending=pending,
                              force=True)
        except Exception as e:
            _add_error(result, "watch_state_save", exc=e)
    hook_invalid = on_terminal is not None and (
        not isinstance(on_terminal, str) or not on_terminal.strip())
    if hook_invalid:
        _add_error(result, "on_terminal",
                   error="on-terminal command must not be empty")
    if using_default_states:
        has_markers = False
        try:
            qdir = pd.queue_dir()
            has_markers = qdir.exists() and any(qdir.glob("*.json.failed"))
        except Exception as e:
            _add_error(result, "quarantine", exc=e)
        if has_markers:
            try:
                with pd._send_lock(nonblocking=True):
                    recovered_q, quarantine_errors = (
                        pd._recover_quarantined_dispatches())
                if recovered_q:
                    result["recovered"] = [
                        {"dispatch_id": d, "state": e} for d, e in recovered_q]
                for err in quarantine_errors:
                    _add_error(result, "quarantine", error=err)
            except BlockingIOError:
                _add_error(result, "quarantine",
                           error="send lock busy; quarantine recovery deferred")
            except Exception as e:
                _add_error(result, "quarantine", exc=e)

    if queued or queue_files:
        buf = io.StringIO()
        try:
            with redirect_stdout(buf):
                rc = (flush_fn or (
                    lambda: pd.cmd_flush(None, nonblocking=True)))()
            out = buf.getvalue().strip()
            if out:
                result["flush_output"] = out[-500:]
            if rc == pd.FLUSH_LOCKED_RC:
                result["flushed"] = False
                result["flush_skipped"] = "locked"
                _add_error(result, "flush",
                           error="flush skipped: another flush is running")
            else:
                result["flushed"] = True
                result["flush_rc"] = rc
                if rc not in (0, None):
                    _add_error(result, "flush",
                               error=f"flush exited with code {rc}")
        except Exception as e:
            _add_error(result, "flush", exc=e)
            if buf.getvalue().strip():
                result["flush_output"] = buf.getvalue().strip()[-500:]

    try:
        statuses = (statuses_fn or pd.fetch_statuses)()
    except Exception as e:
        statuses = None
        _add_error(result, "statuses", exc=e)
    else:
        if not isinstance(statuses, dict):
            _add_error(result, "statuses",
                       error="statuses response is not a JSON object")
            statuses = None

    registry = None
    if statuses is not None or queued or any(
            s.get("state") in ("sent", "unknown") for s in before.values()):
        try:
            registry = (registry_fn or pd.load_registry)()
        except Exception as e:
            _add_error(result, "registry", exc=e)
        else:
            if not isinstance(registry, dict):
                _add_error(result, "registry",
                           error="registry is not a JSON object")
                registry = None

    if registry is not None:
        reconcile = reconcile_fn or pd.reconcile_dispatch
        try:
            current = states_fn()
            record_runtime_errors()
            if not isinstance(current, dict):
                raise TypeError("states response is not an object")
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
            if not isinstance(proj, dict):
                _add_error(result, "get_project",
                           error="project config is not an object",
                           dispatch_id=did, project=st.get("project"))
                continue
            session = st.get("session") or proj.get("session")
            if session is not None and not pd._valid_session_id(session):
                _add_error(result, "session", error="session is malformed",
                           dispatch_id=did)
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
                # Still collect reports when statuses are unavailable, as
                # cmd_collect does; abandonment needs statuses and stays off.
                activity = "__statuses_unavailable__"
                prev = last_collect.get(did)
                if isinstance(prev, dict) and not prev.get("legacy") \
                        and prev.get("activity") == activity:
                    checked = prev.get("checked_at")
                    if isinstance(checked, (int, float)) \
                            and not isinstance(checked, bool) \
                            and math.isfinite(checked):
                        delta = now - checked
                        if 0 <= delta < _throttle_limit(activity):
                            continue
                try:
                    cur, note = _call_reconcile(
                        reconcile, st, proj, "watch", None,
                        allow_abandonment=False, refetch_statuses=False)
                except Exception as e:
                    last_collect.pop(did, None)
                    _add_error(result, "reconcile", exc=e, dispatch_id=did)
                    cur, note = state, (
                        f"warning: {type(e).__name__}: {e}")
                else:
                    last_collect[did] = {"activity": activity,
                                         "checked_at": now}
                result["collected"].append(
                    {"dispatch_id": did, "project": st.get("project"),
                     "state": cur, "note": note})
                continue
            entry = statuses.get(session)
            entry_error = None
            if entry is not None and not isinstance(entry, dict):
                entry_error = "status entry is not an object"
            elif entry is not None:
                activity_obj = entry.get("activity")
                if activity_obj is not None \
                        and not isinstance(activity_obj, dict):
                    entry_error = "status entry activity is not an object"
                elif isinstance(activity_obj, dict):
                    phase = activity_obj.get("phase")
                    if phase is not None and not isinstance(phase, str):
                        entry_error = (
                            "status entry activity phase is not a string")
            if entry_error:
                _add_error(result, "status_entry", error=entry_error,
                           dispatch_id=did)
                activity = "__status_entry_invalid__"
                prev = last_collect.get(did)
                if isinstance(prev, dict) and not prev.get("legacy") \
                        and prev.get("activity") == activity:
                    checked = prev.get("checked_at")
                    if isinstance(checked, (int, float)) \
                            and not isinstance(checked, bool) \
                            and math.isfinite(checked):
                        delta = now - checked
                        if 0 <= delta < _throttle_limit(activity):
                            continue
                try:
                    cur, note = _call_reconcile(
                        reconcile, st, proj, "watch", None,
                        allow_abandonment=False, refetch_statuses=False)
                except Exception as e:
                    last_collect.pop(did, None)
                    _add_error(result, "reconcile", exc=e, dispatch_id=did)
                    cur, note = state, (
                        f"warning: {type(e).__name__}: {e}")
                else:
                    last_collect[did] = {"activity": activity,
                                         "checked_at": now}
                result["collected"].append(
                    {"dispatch_id": did, "project": st.get("project"),
                     "state": cur,
                     "note": f"status entry malformed (abandonment deferred): "
                             f"{note}"})
                continue
            if entry is not None:
                try:
                    busy = pd.session_busy(entry)
                except Exception as e:
                    _add_error(result, "status_entry", exc=e,
                               dispatch_id=did)
                    continue
                if busy:
                    continue
            # Avoid refetching the whole session every cycle while a
            # report-less dispatch sits in its grace period. Re-evaluate
            # once the grace window could have elapsed, and retry after
            # failures. Invalid/future checked_at values never suppress.
            activity = entry.get("lastActivityAt") if entry else None
            no_activity = activity is None
            if activity is None:
                activity = "__no_activity__"
            prev = last_collect.get(did)
            if activity is not None and isinstance(prev, dict) \
                    and not prev.get("legacy") \
                    and prev.get("activity") == activity:
                checked = prev.get("checked_at")
                if isinstance(checked, (int, float)) \
                        and not isinstance(checked, bool) \
                        and math.isfinite(checked):
                    delta = now - checked
                    if 0 <= delta < _throttle_limit(activity):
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
            last_collect[did] = {"activity": activity,
                                 "checked_at": now}
            result["collected"].append(
                {"dispatch_id": did, "project": st.get("project"),
                 "state": cur, "note": note})

    after_ok = True
    try:
        after = states_fn()
        record_runtime_errors()
        if not isinstance(after, dict):
            raise TypeError("states response is not an object")
    except Exception as e:
        after = {}
        after_ok = False
        _add_error(result, "states", exc=e)
    ledger_error_active = initial_ledger_error or bool(runtime_ledger_errors)

    save_error_reported = False

    def persist(force=False):
        nonlocal save_error_reported
        try:
            _save_watch_state(state_path, notified, last_collect, after,
                              hook_deferred=hook_deferred,
                              pending=pending,
                              seed_pending=seed_pending,
                              seed_cutoff=seed_cutoff, force=force)
            return True
        except Exception as e:
            if not save_error_reported:
                _add_error(result, "watch_state_save", exc=e)
                save_error_reported = True
            return False

    if state_valid and after_ok and not ledger_error_active:
        if now is None:
            now = (now_fn or time.time)()
        transition_meta = {}
        for did, st in after.items():
            wire_state = _transition_state(st)
            if wire_state not in WATCH_TERMINAL or did in notified:
                continue
            pend = pending.get(did) if isinstance(pending.get(did), dict) else None
            retry = did in hook_deferred
            if pend is not None and not retry \
                    and now - (pend.get("last_emit_at") or 0) \
                    < RENOTIFY_INTERVAL_SECONDS:
                continue  # waiting for ack; do not wake until the interval
            t = {"dispatch_id": did, "project": st.get("project"),
                 "state": wire_state}
            if st.get("report"):
                t["report"] = st["report"]
            emits = (pend.get("emits") or 0) + 1 if pend else 1
            if emits > 1:
                t["renotify"] = True
                t["emits"] = emits
            result["transitions"].append(t)
            transition_meta[did] = (pend, emits)

        def mark_pending(did):
            pend, emits = transition_meta.get(did, (None, 1))
            pending[did] = {
                "first_emit_at": (pend or {}).get("first_emit_at") or now,
                "last_emit_at": now,
                "emits": emits,
            }

        if hook_invalid:
            pass
        elif not on_terminal:
            # Without --on-terminal the JSON consumer is responsible for
            # acking; transitions stay pending and renotify until acked.
            # Deferred hook retries remain in hook_deferred; a manual
            # delivery still creates/advances a pending entry so it can be
            # acked, but preserves the existing last_emit_at timer for the
            # hook retry (except for a brand-new pending entry).
            for t in result["transitions"]:
                did = t["dispatch_id"]
                if did in hook_deferred:
                    pend, emits = transition_meta.get(did, (None, 1))
                    pending[did] = {
                        "first_emit_at": (pend or {}).get("first_emit_at")
                        or now,
                        "last_emit_at": (pend or {}).get("last_emit_at")
                        if pend else now,
                        "emits": emits,
                    }
                    continue
                mark_pending(did)
        elif on_terminal:
            order = {d: i for i, d in enumerate(hook_deferred)}
            result["transitions"].sort(
                key=lambda t: order.get(t["dispatch_id"], len(order)))
            ordered_ids = [t["dispatch_id"] for t in result["transitions"]]
            deferred_front = []
            failed_ids = []
            hook_deferred = list(ordered_ids)
            if result["transitions"] and not persist(force=True):
                for t in result["transitions"]:
                    t["on_terminal_error"] = (
                        "deferred: watch state save failed")
                hook_deferred = list(ordered_ids)
            else:
                default_run = run_fn is None
                run = run_fn or _run_on_terminal
                hook_started = time.monotonic()
                for idx, t in enumerate(result["transitions"]):
                    did = t["dispatch_id"]
                    remaining = (ON_TERMINAL_TOTAL_BUDGET
                                 - (time.monotonic() - hook_started))
                    if remaining <= 0:
                        detail = ("time budget exceeded; deferred to next "
                                  "cycle")
                        t["on_terminal_error"] = detail
                        _add_error(result, "on_terminal", error=detail,
                                   dispatch_id=did)
                        deferred_front.append(did)
                        continue
                    mark_pending(did)
                    try:
                        payload = json.dumps(t, ensure_ascii=True)
                        if default_run:
                            res = run(on_terminal, payload,
                                      timeout=min(ON_TERMINAL_TIMEOUT,
                                                  remaining))
                        else:
                            res = run(on_terminal, payload)
                        rc = getattr(res, "returncode",
                                     res if isinstance(res, int) else 0)
                        if rc not in (None, 0):
                            stderr = (getattr(res, "stderr", "")
                                      or "").strip()[-300:]
                            raise RuntimeError(
                                f"on-terminal command exited {rc}"
                                + (f": {stderr}" if stderr else ""))
                    except Exception as e:
                        detail = f"{type(e).__name__}: {e}"
                        stderr = getattr(e, "stderr", None)
                        if stderr and str(stderr).strip():
                            detail += f": {str(stderr).strip()[-300:]}"
                        t["on_terminal_error"] = detail
                        _add_error(result, "on_terminal", error=detail,
                                   dispatch_id=did)
                        failed_ids.append(did)
                    else:
                        hook_deferred = [x for x in hook_deferred if x != did]
                        persist()
                hook_deferred = deferred_front + failed_ids
        if after_ok:
            pending_notified_terms = {
                did for did, st in after.items()
                if _transition_state(st) in WATCH_TERMINAL
                and did not in notified}
            hook_deferred = [
                d for d in hook_deferred if d in pending_notified_terms]
        persist()
    return result

def run_cycle(dry_run=False, on_terminal=None):
    """One locked cycle; never raises, monitoring must not jam."""
    if dry_run:
        try:
            return cycle(dry_run=True, on_terminal=on_terminal)
        except Exception as e:
            return {"error": f"{type(e).__name__}: {e}", "dry_run": True,
                    "transitions": []}
    try:
        pd._ensure_dirs()
        lock_path = pd.locks_dir() / "watch.lock"
        try:
            ctx = pd._writer_lock(lock_path, nonblocking=True)
            ctx.__enter__()
        except BlockingIOError:
            return {"skipped": "locked",
                    "warning": "another watch cycle is running; "
                               "flush/collect deferred",
                    "transitions": []}
        try:
            try:
                return cycle(dry_run=dry_run, on_terminal=on_terminal)
            except Exception as e:
                return {"error": f"{type(e).__name__}: {e}",
                        "transitions": []}
        finally:
            ctx.__exit__(None, None, None)
    except pd.LockPathError as e:
        return {"error": f"LOCK ERROR: {e}", "transitions": []}
    except Exception as e:
        return {"error": f"{type(e).__name__}: {e}", "transitions": []}
