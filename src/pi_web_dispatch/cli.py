#!/usr/bin/env python3
"""pi-web-dispatch: dispatch work from an external orchestrator to fixed Pi
sessions via pi-web, and collect structured reports mechanically.

The sender can be any agent, script, or scheduler; this tool has no
dependency on a particular orchestrator. See README.md and docs/design.md.

Usage:
  pi-web-dispatch send --project <key> --type review-fix --base <sha> --body-file pkg.md [--wait 600] [--dry-run]
  pi-web-dispatch send --project <key> --type spec-impl --base <sha> --body-file goal-package.md \
      --goal --goal-path /path/to/repo/goal-package.md
      (/goal mode: sends a headerless "/goal ..." message so the pi-goal
       extension fires. --body-file is the local copy of the goal package on
       the target machine; it is hashed and validated, not sent.
       Add --save-first to save the package to the target machine, confirm
       completion, and then send /goal, all in one command. Add --put-first
       to place the entry file and --put-file targets through the pi-web
       workspace file API, write a manifest last, and send a short /goal.)
  pi-web-dispatch collect
  pi-web-dispatch status
  pi-web-dispatch flush
  pi-web-dispatch register-session --project <key>
  pi-web-dispatch doctor

Configuration (environment variables; --base-url / --data-dir override):
  PI_WEB_BASE_URL        pi-web base URL (default http://127.0.0.1:8504)
  PI_WEB_ACCESS_TOKEN    optional pi-web access token, sent as
                         "Authorization: Bearer <token>"; never logged
  PI_WEB_DISPATCH_HOME   data directory (default: $XDG_DATA_HOME/pi-web-dispatch
                         or ~/.local/share/pi-web-dispatch)

Data files live in the data directory:
  registry.json / ledger.jsonl / queue/ / packages/ / locks/ / state/

Exit codes:
  0  ok (accepted, duplicate detected, dry-run, collect/status/flush/doctor/watch ok)
  1  watch cycle recorded errors (details in its JSON output), or watch ack
     returned 1 (not_pending ids, missing/invalid state, or ack inside a hook)
  2  --wait timed out (the dispatch itself was accepted; state stays "sent")
  3  configuration error (unknown project, unregistered/missing session,
     model mismatch, active /goal, doctor could not reach pi-web), an
     apply refused (non-delivery confirmed; restore or replace the
     session before resending), or a put-first placement failure
  4  queued (destination busy, or max_active reached, or pi-web unreachable)
  5  send outcome unknown (recorded as "unknown"; never resent automatically)
  6  package validation error (including put-first target/local file checks)
     or watch ack validation error (--dry-run/--on-terminal with ack, no ids)
  7  steer not sent because preflight failed (pi-web unreachable, unexpected
     fetch error, or malformed response; --steer is never queued)
"""
import argparse
import concurrent.futures
import contextlib
import datetime
import fcntl
import hashlib
import json
import stat
import math
import ntpath
import os
import posixpath
import re
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from pathlib import Path

from . import __version__

# ---------------------------------------------------------------- pi-web connection
DEFAULT_BASE_URL = "http://127.0.0.1:8504"
MACHINE = "local"
FLUSH_LOCKED_RC = 75
# pi-web versions this tool has actually been exercised against. The HTTP
# routes used here are pi-web's internal client protocol, not a documented
# public API, so other versions may or may not work; doctor reports this.
VERIFIED_PI_WEB_VERSIONS = ("2.202611.10",)

_BASE_URL_OVERRIDE = None
_OPENER = None


def base_url():
    """Resolve the pi-web base URL: --base-url, then PI_WEB_BASE_URL, then default."""
    return (_BASE_URL_OVERRIDE or os.environ.get("PI_WEB_BASE_URL")
            or DEFAULT_BASE_URL).rstrip("/")


def _opener():
    """Build the opener lazily. Standard proxy environment variables
    (HTTPS_PROXY etc.) are honored by urllib's default ProxyHandler."""
    global _OPENER
    if _OPENER is None:
        _OPENER = urllib.request.build_opener()
    return _OPENER


def call(method, path, body=None):
    """Call the pi-web API. Single entry point; tests replace this function."""
    data = json.dumps(body).encode() if body is not None else None
    headers = {"Content-Type": "application/json"}
    token = os.environ.get("PI_WEB_ACCESS_TOKEN")
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(base_url() + path, data=data, method=method,
                                 headers=headers)
    with _opener().open(req, timeout=120) as r:
        return json.loads(r.read().decode())


def raw_call(method, path, data=None, content_type=None):
    """Call the pi-web API with raw bytes; returns (status, body_bytes).

    Non-2xx HTTP responses are returned instead of raised so callers can
    inspect the status (for example a workspace file that already exists).
    Network errors still raise. Tests replace this function.
    """
    headers = {}
    if content_type:
        headers["Content-Type"] = content_type
    token = os.environ.get("PI_WEB_ACCESS_TOKEN")
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(base_url() + path, data=data, method=method,
                                 headers=headers)
    try:
        with _opener().open(req, timeout=120) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        try:
            body = e.read()
        except Exception:
            body = b""
        return e.code, body


# ---------------------------------------------------------------- data directory
def default_data_dir():
    home = os.environ.get("PI_WEB_DISPATCH_HOME")
    if home:
        return Path(home).expanduser()
    xdg = os.environ.get("XDG_DATA_HOME")
    base = Path(xdg).expanduser() if xdg else Path.home() / ".local" / "share"
    return base / "pi-web-dispatch"


DATA_DIR = default_data_dir()


def _p(name):
    return DATA_DIR / name


def registry_path():
    return _p("registry.json")


def ledger_path():
    return _p("ledger.jsonl")


def queue_dir():
    return _p("queue")


def list_queue_files(pattern="*.json"):
    qdir = queue_dir()
    if not qdir.exists():
        return []
    return sorted(qdir.glob(pattern))


def _open_lock_file(path, create=True):
    flags = ((os.O_RDWR | os.O_CREAT) if create else os.O_RDONLY)
    flags |= getattr(os, "O_NONBLOCK", 0) | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(path, flags, 0o600)
    except FileNotFoundError:
        raise
    except OSError as e:
        raise LockPathError(f"could not open lock file {path.name}: {e}") from e
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise LockPathError(
                f"lock path {path.name} is not a regular file")
        try:
            pst = os.stat(path)
        except OSError as e:
            raise LockPathError(
                f"lock file {path.name} disappeared during open: {e}") from e
        if (st.st_dev, st.st_ino) != (pst.st_dev, pst.st_ino):
            raise LockPathError(
                f"lock file {path.name} was replaced during open")
        return os.fdopen(fd, "r+")
    except Exception:
        try:
            os.close(fd)
        except Exception:
            pass
        raise


def _verify_lock_identity(lf, path):
    try:
        st = os.fstat(lf.fileno())
    except OSError as e:
        raise LockPathError(
            f"could not verify lock file {path.name}: {e}") from e
    try:
        pst = os.stat(path)
    except OSError as e:
        raise LockPathError(
            f"lock file {path.name} disappeared while locked: {e}") from e
    if (st.st_dev, st.st_ino) != (pst.st_dev, pst.st_ino):
        raise LockPathError(f"lock file {path.name} was replaced while locked")


def _acquire_lock_file(path, nonblocking=False):
    lf = _open_lock_file(path, create=True)
    flags = fcntl.LOCK_EX | (fcntl.LOCK_NB if nonblocking else 0)
    try:
        fcntl.flock(lf, flags)
        _verify_lock_identity(lf, path)
        return lf
    except BlockingIOError:
        try:
            fcntl.flock(lf, fcntl.LOCK_UN)
        except Exception:
            pass
        lf.close()
        raise
    except OSError as e:
        try:
            fcntl.flock(lf, fcntl.LOCK_UN)
        except Exception:
            pass
        lf.close()
        raise LockPathError(f"could not lock lock file {path.name}: {e}") from e
    except Exception:
        try:
            fcntl.flock(lf, fcntl.LOCK_UN)
        except Exception:
            pass
        lf.close()
        raise


@contextlib.contextmanager
def _writer_lock(path, nonblocking=False):
    lf = _acquire_lock_file(path, nonblocking=nonblocking)
    try:
        yield lf
    finally:
        try:
            _verify_lock_identity(lf, path)
        except LockPathError as e:
            print(f"warning: {e} (completed operation is kept)",
                  file=sys.stderr)
        try:
            fcntl.flock(lf, fcntl.LOCK_UN)
        except OSError as e:
            print(f"warning: could not unlock {path.name}: {e}",
                  file=sys.stderr)
        try:
            lf.close()
        except OSError as e:
            print(f"warning: could not close {path.name}: {e}",
                  file=sys.stderr)


def send_lock_present():
    try:
        return (locks_dir() / "send.lock").exists()
    except OSError as e:
        raise SendLockError(f"could not check send lock: {e}") from e


@contextlib.contextmanager
def _readonly_send_lock():
    """Yield whether a send lock was acquired, without creating files."""
    lock_path = locks_dir() / "send.lock"
    try:
        lf = _open_lock_file(lock_path, create=False)
    except FileNotFoundError:
        yield False
        return
    except LockPathError as e:
        raise SendLockError(str(e)) from e
    try:
        try:
            fcntl.flock(lf, fcntl.LOCK_EX | fcntl.LOCK_NB)
            _verify_lock_identity(lf, lock_path)
        except BlockingIOError:
            raise
        except LockPathError as e:
            raise SendLockError(str(e)) from e
        except OSError as e:
            raise SendLockError(f"could not lock send lock: {e}") from e
        try:
            yield True
        finally:
            verify_error = None
            try:
                _verify_lock_identity(lf, lock_path)
            except LockPathError as e:
                verify_error = e
            try:
                fcntl.flock(lf, fcntl.LOCK_UN)
            finally:
                lf.close()
            if verify_error is not None:
                raise SendLockError(str(verify_error))
    except BlockingIOError:
        lf.close()
        raise
    except SendLockError:
        lf.close()
        raise

def _safe_queue_files():
    try:
        return list_queue_files("*.json")
    except Exception:
        return None


def scan_queue_files(states=None):
    """Return (queue_files, orphan_files, error) via a read-only lock.

    The send lock avoids treating a queue file that send is about to record
    in the ledger as an orphan. States are re-read under the lock, with one
    short retry for a concurrent append; lock contention/opening and lock
    appearance during scanning are reported as deferred, including queue
    counts, rather than silently skipped. An empty queue returns immediately
    so status/watch do not fail just because a send is running.
    """
    qfiles = []
    try:
        try:
            qfiles = list_queue_files("*.json")
        except Exception as e:
            raise RuntimeError(
                f"could not list queue directory: {type(e).__name__}: {e}"
            ) from e
        if not qfiles:
            return [], [], None
        held = (getattr(_send_lock_state, "depth", 0) > 0
                and getattr(_send_lock_state, "lf", None) is not None)
        if held:
            try:
                _verify_lock_identity(
                    _send_lock_state.lf, locks_dir() / "send.lock")
            except LockPathError as e:
                raise SendLockError(str(e)) from e
        lock_ctx = (contextlib.nullcontext(True) if held
                    else _readonly_send_lock())
        with lock_ctx as locked:
            try:
                qfiles = list_queue_files("*.json")
            except Exception as e:
                raise RuntimeError(
                    f"could not list queue directory: {type(e).__name__}: {e}"
                ) from e
            if not qfiles:
                return [], [], None
            if not held and not locked and send_lock_present():
                latest = _safe_queue_files()
                if latest is not None:
                    qfiles = latest
                    if not qfiles:
                        return [], [], None
                return qfiles, [], (
                    f"{len(qfiles)} queue file(s) present but send lock "
                    "appeared during scan; orphan queue check deferred")
            def scan_read():
                try:
                    return read_ledger_with_errors()
                except BlockingIOError as e:
                    raise RuntimeError(
                        f"could not read ledger: {type(e).__name__}: {e}"
                    ) from e
            try:
                events, errors = scan_read()
            except LedgerReadError:
                time.sleep(0.01)
                events, errors = scan_read()
            if errors:
                time.sleep(0.01)
                events, errors = scan_read()
            if errors:
                latest = _safe_queue_files()
                if latest is not None:
                    qfiles = latest
                    if not qfiles:
                        return [], [], None
                return qfiles, [], (
                    f"{len(qfiles)} queue file(s) present but ledger has "
                    "read errors; orphan queue check deferred")
            if not held and not locked and send_lock_present():
                latest = _safe_queue_files()
                if latest is not None:
                    qfiles = latest
                    if not qfiles:
                        return [], [], None
                return qfiles, [], (
                    f"{len(qfiles)} queue file(s) present but send lock "
                    "appeared during scan; orphan queue check deferred")
            try:
                fresh = derive_states(events)
            except Exception as e:
                raise RuntimeError(
                    f"could not derive ledger states: "
                    f"{type(e).__name__}: {e}") from e
            orphans = [qf for qf in qfiles
                       if qf.name[:-5] not in fresh]
        return qfiles, orphans, None
    except BlockingIOError:
        latest = _safe_queue_files()
        if latest is not None:
            qfiles = latest
            if not qfiles:
                return [], [], None
        return qfiles, [], (
            f"{len(qfiles)} queue file(s) present but send lock busy; "
            "orphan queue check deferred")
    except SendLockError as e:
        latest = _safe_queue_files()
        if latest is not None:
            qfiles = latest
            if not qfiles:
                return [], [], None
        return qfiles, [], (
            f"{len(qfiles)} queue file(s) present but {e}; orphan queue "
            "check deferred")
    except LedgerReadError as e:
        latest = _safe_queue_files()
        if latest is not None:
            qfiles = latest
            if not qfiles:
                return [], [], None
        return qfiles, [], (f"{len(qfiles)} queue file(s) present but ledger "
                            f"unreadable; orphan queue check deferred: {e}")
    except Exception as e:
        latest = _safe_queue_files()
        if latest is not None:
            qfiles = latest
            if not qfiles:
                return [], [], None
            return qfiles, [], (
                f"{len(qfiles)} queue file(s) present but queue orphan scan "
                f"failed: {type(e).__name__}: {e}")
        if qfiles:
            return qfiles, [], (
                f"{len(qfiles)} queue file(s) present but queue orphan scan "
                f"failed: {type(e).__name__}: {e}")
        return qfiles, [], (f"queue orphan scan failed: "
                            f"{type(e).__name__}: {e}")

def packages_dir():
    return _p("packages")


def locks_dir():
    return _p("locks")


def seq_path():
    return _p("state") / "seq.json"


def device_id_path():
    return _p("state") / "device-id"


def _ensure_dirs():
    for d in (queue_dir(), packages_dir(), locks_dir(), seq_path().parent):
        d.mkdir(parents=True, exist_ok=True)


def _atomic_write_text(path, text):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(
        f"{path.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp")
    try:
        tmp.write_text(text, encoding="utf-8")
        os.replace(tmp, path)
    except Exception:
        try:
            tmp.unlink(missing_ok=True)
        except Exception:
            pass
        raise


def device_id():
    """Stable per-installation device id for the operations/apply protocol.

    Sequence numbers are tracked per device, so the id is generated once,
    stored in the data directory, and reused thereafter.
    PI_WEB_DISPATCH_DEVICE_ID overrides it (e.g. when migrating an existing
    installation that already has sequence state under another id).
    """
    override = os.environ.get("PI_WEB_DISPATCH_DEVICE_ID")
    if override:
        return override
    p = device_id_path()
    if p.exists():
        existing = p.read_text(encoding="utf-8").strip()
        if existing:
            return existing
    _ensure_dirs()
    with _writer_lock(locks_dir() / "device-id.lock"):
        try:
            if p.exists():
                existing = p.read_text(encoding="utf-8").strip()
                if existing:
                    return existing
            generated = f"pi-web-dispatch-{uuid.uuid4().hex[:16]}"
            tmp = p.with_name(
                f"device-id.{os.getpid()}.{uuid.uuid4().hex}.tmp")
            tmp.write_text(generated + "\n", encoding="utf-8")
            os.replace(tmp, p)
            return generated
        finally:
            pass


# ---------------------------------------------------------------- registry
def load_registry():
    p = registry_path()
    if not p.exists():
        raise ConfigError(f"registry not found: {p}")
    return json.loads(p.read_text(encoding="utf-8"))


def get_project(registry, key):
    if not isinstance(registry, dict):
        raise ConfigError("registry is not a JSON object")
    projects = registry.get("projects")
    if not isinstance(projects, dict):
        raise ConfigError("registry projects must be an object")
    proj = projects.get(key)
    if proj is None:
        raise ConfigError(f"project not in registry: {key}")
    return proj


def save_registry(registry):
    """Rewrite registry.json atomically with a unique temp file."""
    _ensure_dirs()
    _atomic_write_text(registry_path(),
                       json.dumps(registry, ensure_ascii=False, indent=2)
                       + "\n")


# ---------------------------------------------------------------- ledger
EVENTS = ("drafted", "queued", "sent", "replied", "verified",
          "blocked", "unknown", "cancelled", "closed", "abandoned", "steered")
# "abandoned" is the automatic terminal state settled by collect/flush/send
# when a report can no longer arrive; "cancelled" remains manual/user.
TERMINAL_STATES = ("closed", "cancelled", "abandoned", "steered")


@contextlib.contextmanager
def _ledger_lock():
    """Serialize ledger appends so concurrent collect runs cannot
    double-settle the same dispatch."""
    _ensure_dirs()
    with _writer_lock(locks_dir() / "ledger.lock"):
        yield


def _append_ledger_unlocked(dispatch_id, project, session, event, detail=None):
    rec = {
        "ts": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "dispatch_id": dispatch_id,
        "project": project,
        "session": session,
        "event": event,
        "detail": detail or {},
    }
    with open(ledger_path(), "a", encoding="utf-8") as f:
        f.write(json.dumps(rec, ensure_ascii=True) + "\n")
    return rec


def append_ledger(dispatch_id, project, session, event, detail=None):
    """Append one line to the ledger (append-only; no overwrite state file)."""
    with _ledger_lock():
        return _append_ledger_unlocked(dispatch_id, project, session, event, detail)


def append_ledger_if_clean(dispatch_id, project, session, event, detail=None,
                           require_history=False, history_snapshot=None):
    """Append under the ledger lock only when the ledger has no read errors.

    require_history makes a ledger that existed with content before an
    apply/queue operation but vanished or emptied at append time a failure,
    instead of silently starting a new ledger with only this record.
    """
    with _ledger_lock():
        if history_snapshot is not None \
                and not _ledger_snapshot_matches(history_snapshot):
            raise LedgerReadError(
                "ledger file was replaced or truncated during the operation")
        if require_history and not ledger_file_has_content():
            raise LedgerReadError(
                "ledger file vanished or emptied during the operation")
        _, errors = read_ledger_with_errors()
        if errors:
            raise LedgerReadError(
                "ledger has read errors; refusing to append")
        return _append_ledger_unlocked(
            dispatch_id, project, session, event, detail)


def append_ledger_if_current(dispatch_id, project, session, event, detail,
                             expected_states, require_history=False,
                             history_snapshot=None):
    """Append only if the dispatch is still in one of expected_states.

    Guards against two concurrent runs settling the same dispatch.
    Returns True if appended.
    """
    with _ledger_lock():
        if history_snapshot is not None \
                and not _ledger_snapshot_matches(history_snapshot):
            raise LedgerReadError(
                "ledger file was replaced or truncated during the operation")
        if require_history and not ledger_file_has_content():
            raise LedgerReadError(
                "ledger file vanished or emptied during the operation")
        events, errors = read_ledger_with_errors()
        if errors:
            raise LedgerReadError(
                "ledger has read errors; refusing state transition")
        cur = derive_states(events).get(dispatch_id, {}).get("state")
        if cur is None and None not in expected_states:
            raise LedgerReadError(
                "ledger record disappeared or was replaced during the "
                "operation")
        if cur not in expected_states:
            return False
        _append_ledger_unlocked(dispatch_id, project, session, event, detail)
        return True


def ledger_snapshot():
    """Capture ledger identity/content prefix for append-time verification.

    Returns None when the ledger is absent or whitespace-only (the accepted
    empty-baseline window). Concurrent appends are allowed when the captured
    prefix is unchanged; deletion/recreation or truncation is detected.
    """
    p = ledger_path()
    try:
        f = open(p, "rb")
    except FileNotFoundError:
        return None
    except OSError as e:
        raise LedgerReadError(
            f"could not read ledger: {type(e).__name__}: {e}") from e
    try:
        with f:
            data = f.read()
            st = os.fstat(f.fileno())
    except OSError as e:
        raise LedgerReadError(
            f"could not read ledger: {type(e).__name__}: {e}") from e
    if not data.strip():
        return None
    return {"dev": st.st_dev, "ino": st.st_ino, "size": len(data),
            "sha": hashlib.sha256(data).hexdigest()}


def _ledger_snapshot_matches(snapshot):
    p = ledger_path()
    try:
        f = open(p, "rb")
    except FileNotFoundError:
        return False
    except OSError as e:
        raise LedgerReadError(
            f"could not verify ledger: {type(e).__name__}: {e}") from e
    try:
        with f:
            st = os.fstat(f.fileno())
            if (st.st_dev, st.st_ino) != (snapshot["dev"], snapshot["ino"]):
                return False
            if st.st_size < snapshot["size"]:
                return False
            prefix = f.read(snapshot["size"])
            try:
                pst = os.stat(p)
            except OSError:
                return False
            if (pst.st_dev, pst.st_ino) != (st.st_dev, st.st_ino):
                return False
    except OSError as e:
        raise LedgerReadError(
            f"could not verify ledger: {type(e).__name__}: {e}") from e
    return hashlib.sha256(prefix).hexdigest() == snapshot["sha"]


def ledger_file_has_content():
    """True only when the ledger exists and contains non-whitespace text.

    Raises LedgerReadError on IO/decode failures so callers surface one
    unified ledger error instead of a traceback or treating the ledger as
    absent.
    """
    p = ledger_path()
    try:
        if not p.exists():
            return False
        return bool(p.read_text(encoding="utf-8").strip())
    except (OSError, UnicodeDecodeError) as e:
        raise LedgerReadError(
            f"could not read ledger: {type(e).__name__}: {e}") from e


def read_ledger_with_errors():
    p = ledger_path()
    try:
        exists = p.exists()
    except OSError as e:
        raise LedgerReadError(
            f"could not read ledger: {type(e).__name__}: {e}") from e
    if not exists:
        return [], []
    out = []
    errors = []
    try:
        raw_text = p.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as e:
        raise LedgerReadError(
            f"could not read ledger: {type(e).__name__}: {e}") from e
    for lineno, line in enumerate(
            raw_text.splitlines(), 1):
        line = line.strip()
        if not line:
            continue
        try:
            ev = json.loads(line)
        except Exception as e:
            errors.append(f"line {lineno}: {type(e).__name__}: {e}")
            continue
        if not isinstance(ev, dict) \
                or not isinstance(ev.get("dispatch_id"), str) \
                or not isinstance(ev.get("event"), str):
            errors.append(f"line {lineno}: missing dispatch_id/event")
            continue
        if ev["event"] not in EVENTS:
            errors.append(f"line {lineno}: unknown event {ev['event']!r}")
            continue
        detail = ev.get("detail")
        if detail is not None and not isinstance(detail, dict):
            errors.append(f"line {lineno}: detail is not an object")
            continue
        if "project" in ev and ev["project"] is not None \
                and not isinstance(ev["project"], str):
            errors.append(f"line {lineno}: project is not a string")
            continue
        out.append(ev)
    if errors:
        for err in errors:
            print(f"ledger warning: {err}", file=sys.stderr)
    if errors and not out:
        raise LedgerReadError(f"ledger has no valid events ({errors[0]})")
    return out, errors


def read_ledger():
    return read_ledger_with_errors()[0]

def parse_ts(value):
    """Parse a ledger ts / pi-web timestamp / epoch ms into epoch seconds.

    Ledger timestamps may carry +0900 / +0000 / +09:00 offsets and pi-web
    uses both ISO 8601 (Z) and epoch milliseconds; accept all of them.
    Returns None when unparsable.
    """
    if value is None:
        return None
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        try:
            parsed = value / 1000.0 if value > 1e11 else float(value)
        except (OverflowError, ValueError):
            return None
        return parsed if math.isfinite(parsed) else None
    text = str(value).strip()
    if not text:
        return None
    try:
        parsed = datetime.datetime.fromisoformat(
            text.replace("Z", "+00:00")).timestamp()
        return parsed if math.isfinite(parsed) else None
    except (ValueError, OverflowError):
        pass
    for fmt in ("%Y-%m-%dT%H:%M:%S%z", "%Y-%m-%dT%H:%M:%S.%f%z"):
        try:
            parsed = datetime.datetime.strptime(text, fmt).timestamp()
            return parsed if math.isfinite(parsed) else None
        except (ValueError, OverflowError):
            continue
    return None


def fmt_age(seconds):
    """Short age display, e.g. 12m / 3h05m / 2d03h."""
    if seconds is None:
        return "-"
    seconds = max(0, int(seconds))
    if seconds < 3600:
        return f"{seconds // 60}m"
    if seconds < 86400:
        return f"{seconds // 3600}h{seconds % 3600 // 60:02d}m"
    return f"{seconds // 86400}d{seconds % 86400 // 3600:02d}h"


def derive_states(events):
    """Derive each dispatch's current state from the event stream
    (the last event is the state).

    Returns: {dispatch_id: {state, project, session, content_hash, base, type, updated}}
    """
    states = {}
    for ev in events:
        did = ev["dispatch_id"]
        st = states.setdefault(did, {"dispatch_id": did})
        st["state"] = ev["event"]
        st["project"] = ev.get("project", st.get("project"))
        st["session"] = ev.get("session", st.get("session"))
        st["updated"] = ev.get("ts")
        st["state_ts"] = parse_ts(ev.get("ts"))
        st.setdefault("first_ts", st["state_ts"])
        det = ev.get("detail") or {}
        st["detail"] = det
        for k in ("content_hash", "base", "type", "mode", "goal_path",
                  "manifest_path", "placed_targets"):
            if k in det:
                st[k] = det[k]
        if ev["event"] == "replied":
            st["report"] = det.get("report")
    return states


def active_count(states, project):
    """Count of sent-but-unanswered dispatches for a project (for max_active)."""
    return sum(1 for s in states.values()
               if s.get("project") == project and s.get("state") in ("sent", "unknown"))


def _dispatch_mode(st):
    return st.get("mode") or "normal"


def find_duplicate(states, content_hash, mode=None):
    """Return a duplicate dispatch with the same content_hash, if any.

    When mode is given, only dispatches of that mode are considered. A steer
    correction is one-shot: an existing steer in any state other than
    abandoned/cancelled counts as a duplicate. Abandoned/cancelled steer
    records are ignored here, but the session hash check still blocks a steer
    if a steer message with that hash is already present in the session.
    """
    for s in states.values():
        if s.get("content_hash") != content_hash:
            continue
        if mode is not None and _dispatch_mode(s) != mode:
            continue
        state = s.get("state")
        if mode == "steer":
            if state not in ("abandoned", "cancelled"):
                return s
        elif state not in TERMINAL_STATES:
            return s
    return None


# ---------------------------------------------------------------- packages
SECRET_PATTERNS = [
    re.compile(r"ghp_[A-Za-z0-9]{20,}"),
    re.compile(r"github_pat_[A-Za-z0-9_]{20,}"),
    re.compile(r"sk-[A-Za-z0-9]{20,}"),
    re.compile(r"-----BEGIN[^-]*PRIVATE KEY"),
    re.compile(r"AKIA[A-Z0-9]{16}"),
]

# Keep the "exactly one of" wording on status: it guards against verbatim
# copying of the choice alternatives (observed failure); do not remove it.
REPORT_BLOCK_SPEC = """\
[pi-dispatch-report] id:{dispatch_id}
status: <exactly one of done|partial|blocked>
commits:<sha,...|none>
tests:<summary|not-run>
decisions:<ID=adopted|ID=rejected:reason;...|none>
unresolved:<items;...|none>"""


class ConfigError(Exception):
    pass


class LedgerReadError(ValueError):
    pass


class SendLockError(OSError):
    pass


class LockPathError(OSError):
    pass


class PlacementError(Exception):
    """Workspace file placement failed (put-first); the /goal is not sent."""


class ValidationError(Exception):
    pass


def compute_content_hash(project, base, body):
    """Content hash for idempotency, from project + base + body (no uuid)."""
    h = hashlib.sha256()
    h.update(project.encode("utf-8"))
    h.update(b"\n")
    h.update((base or "").encode("utf-8"))
    h.update(b"\n")
    h.update(body.encode("utf-8"))
    return h.hexdigest()


def _scan_secrets(text):
    for pat in SECRET_PATTERNS:
        if pat.search(text):
            raise ValidationError(
                f"possible secret detected in body: {pat.pattern}")


def validate_body(body, dtype, allowed_types):
    """Validate a package body; raise ValidationError on any problem."""
    if not isinstance(allowed_types, list) \
            or not all(isinstance(t, str) for t in allowed_types):
        raise ValidationError("allowed_types in registry must be a list of strings")
    if not isinstance(dtype, str) or any(c.isspace() for c in dtype) \
            or "hash:" in dtype or dtype not in allowed_types:
        raise ValidationError(
            f"type {dtype!r} is not allowed for this project (allowed: {sorted(allowed_types)})")
    if not body or not body.strip():
        raise ValidationError("body is empty")
    _scan_secrets(body)


def build_package(dispatch_id, dtype, project, base, content_hash, body):
    """Body first; only the report template and hash marker at the end.

    A fixed header occupies the most effective position (the head) while
    carrying nothing the model can act on, so it is omitted. The id stays
    in the report template and the hash in the trailing marker, keeping
    collection and the idempotency check unchanged. dtype/project/base
    are ledger-recording arguments and are not put in the package.
    """
    return (f"{body.rstrip()}\n\n"
            "End the report with:\n"
            + REPORT_BLOCK_SPEC.format(dispatch_id=dispatch_id)
            + f"\n(hash:{content_hash[:12]})\n")


def build_steer_message(dispatch_id, project, content_hash, body):
    """Interruption/correction message: instruction first, marker last.

    The [pi-dispatch-steer] id is kept for find_steer_report matching.
    """
    return ("[steer correction] This instruction corrects work in progress. "
            "It takes priority over the current work; switch immediately "
            "where they conflict. In the final report's structured block, "
            "use the id of the original dispatch being corrected, not "
            "this steer message's id.\n"
            + body.rstrip()
            + f"\n[pi-dispatch-steer] id:{dispatch_id} "
              f"(hash:{content_hash[:12]})\n")


def validate_goal_path(goal_path):
    """Validate the /goal target path: absolute, no whitespace or newlines."""
    if not goal_path:
        raise ValidationError("--goal requires --goal-path")
    if any(c.isspace() for c in goal_path):
        raise ValidationError(f"--goal-path must not contain whitespace: {goal_path!r}")
    if not (goal_path.startswith("/") or re.match(r"^[A-Za-z]:[\\/]", goal_path)):
        raise ValidationError(f"--goal-path must be an absolute path: {goal_path!r}")


def goal_file_sha256(body):
    """Hash of the goal-package body for identity checks (newlines normalized to LF)."""
    return hashlib.sha256(body.replace("\r\n", "\n").encode("utf-8")).hexdigest()


def build_goal_message(dispatch_id, goal_path, content_hash, body=""):
    """Build the standalone /goal message.

    The pi-goal extension fires on /goal at the very start of a message, so
    the usual [pi-dispatch] header is omitted. The report goes into the
    goal_complete summary as a structured block, not into final text
    (final text may not appear after goal_complete).
    """
    verify = ""
    if body:
        verify = (
            f"Before starting, verify that the sha256 of {goal_path} "
            f"(newlines normalized to LF) equals {goal_file_sha256(body)}. "
            "If the file is missing or does not match, do not start work; "
            "write status: blocked with the reason in the summary and stop.\n\n")
    return (
        f"/goal Read {goal_path} and complete the work exactly as instructed there.\n\n"
        + verify
        + "On completion, fill in the following block with values and include "
        "it at the end of the goal_complete summary (not in final text). If "
        "you cannot complete the work, write status: blocked with the reason "
        "in the summary and stop:\n"
        + REPORT_BLOCK_SPEC.format(dispatch_id=dispatch_id).replace("  ", "")
        + f"\n(hash:{content_hash[:12]})\n"
    )


PUT_TARGET_EXTENSIONS = (".md", ".txt", ".json", ".yaml", ".yml", ".toml", ".csv")


def validate_put_target(path):
    """Validate a put-first target path.

    Absolute, no whitespace, no dotfile/dot-folder component (covers .git
    and .env), and a text extension from a small allowlist.
    """
    if not isinstance(path, str) or not path:
        raise ValidationError("put target path is empty")
    if "\x00" in path or any(c.isspace() for c in path):
        raise ValidationError(f"put target must not contain whitespace: {path!r}")
    is_win = re.match(r"^[A-Za-z]:[\\/]", path) is not None
    if not is_win and not path.startswith("/"):
        raise ValidationError(f"put target must be an absolute path: {path!r}")
    body = path[2:] if is_win else path
    parts = [c for c in re.split(r"[\\/]+", body)
             if c not in ("", ".")]
    if not parts:
        raise ValidationError(f"put target must name a file: {path!r}")
    for comp in parts:
        if comp.startswith("."):
            raise ValidationError(
                f"put target must not contain a dotfile or dot-folder component: {path!r}")
    base = parts[-1]
    if "." not in base:
        raise ValidationError(f"put target must have an allowed extension: {path!r}")
    ext = "." + base.rsplit(".", 1)[1]
    if ext not in PUT_TARGET_EXTENSIONS:
        raise ValidationError(
            f"put target extension {ext!r} is not allowed "
            f"(allowed: {' '.join(PUT_TARGET_EXTENSIONS)}): {path!r}")
    return path


def _parse_put_file_spec(spec):
    """Split a --put-file LOCAL=ABSOLUTE_PATH spec.

    Local paths and targets may contain '='; choose the last '=' that
    yields an absolute target path. Reject ambiguous/unparseable specs.
    """
    if not isinstance(spec, str) or "=" not in spec:
        raise ValidationError(
            f"--put-file must be LOCAL=ABSOLUTE_PATH: {spec!r}")
    idx = len(spec)
    while True:
        idx = spec.rfind("=", 0, idx)
        if idx <= 0:
            break
        local, target = spec[:idx], spec[idx + 1:]
        if local and target and (
                target.startswith("/")
                or re.match(r"^[A-Za-z]:[\\/]", target)):
            return local, target
    raise ValidationError(
        f"--put-file must be LOCAL=ABSOLUTE_PATH with an absolute target: "
        f"{spec!r}")


def build_goal_put_first_message(dispatch_id, goal_path, manifest_path,
                                 content_hash):
    """Short /goal message for put-first: the files are already placed."""
    return (
        f"/goal Read {goal_path} and complete the work exactly as instructed there.\n\n"
        f"Before starting, read {manifest_path} and verify that every listed "
        "file exists with the recorded sha256 and byte count. If the manifest "
        "is missing, or any file is absent or does not match, do no work and "
        "finish blocked with the reason.\n\n"
        "On completion, fill in the following block with values and include "
        "it at the end of the goal_complete summary (not in final text). If "
        "you cannot complete the work, write status: blocked with the reason "
        "in the summary and stop:\n"
        + REPORT_BLOCK_SPEC.format(dispatch_id=dispatch_id).replace("  ", "")
        + f"\n(hash:{content_hash[:12]})\n"
    )


def _normalize_put_path(path):
    if re.match(r"^[A-Za-z]:[\\/]", path):
        return ntpath.normpath(path), "\\"
    return posixpath.normpath(path), "/"


def put_target_key(path):
    """Comparison key for duplicate target detection.

    Normalizes redundant separators/dot segments and folds case for Windows
    drive paths (case-insensitive filesystems).
    """
    norm, sep = _normalize_put_path(path)
    if sep == "\\" or re.match(r"^[A-Za-z]:", norm):
        return ntpath.normcase(norm).casefold()
    return norm


def _resolve_put_workspace(target, workspaces):
    """Resolve the longest registered workspace path containing target."""
    t_norm, sep = _normalize_put_path(target)
    best = None
    for ws in workspaces:
        wpath = ws.get("path")
        if not isinstance(wpath, str) or not wpath:
            continue
        r_norm, r_sep = _normalize_put_path(wpath)
        if r_sep != sep:
            continue
        prefix = r_norm if r_norm.endswith(r_sep) else r_norm + r_sep
        if not t_norm.startswith(prefix) or len(t_norm) <= len(prefix):
            continue
        rel = t_norm[len(prefix):]
        if not rel or rel.startswith(r_sep) or ".." in rel.split(r_sep):
            continue
        if best is None or len(r_norm) > len(best[0]):
            best = (r_norm, rel, ws)
    if best is None:
        raise ValidationError(
            f"put target is outside every registered workspace: {target!r}")
    rel = best[1].replace("\\", "/")
    return best[2], rel


def _json_body(body):
    try:
        return json.loads(body.decode("utf-8"))
    except Exception:
        return None


def _workspace_catalog():
    """Fetch all registered workspaces through the pi-web workspace API."""
    def get_json(path):
        try:
            status, body = raw_call("GET", path)
        except Exception as e:
            raise PlacementError(
                f"could not reach pi-web workspace API ({path}): "
                f"{type(e).__name__}: {e}") from e
        if status != 200:
            raise PlacementError(
                f"workspace API GET {path} returned HTTP {status}")
        data = _json_body(body)
        if data is None:
            raise PlacementError(f"workspace API GET {path} returned invalid JSON")
        return data

    projects = get_json(f"/api/machines/{MACHINE}/projects")
    if isinstance(projects, dict) and "projects" in projects:
        projects = projects.get("projects")
    if not isinstance(projects, list):
        raise PlacementError("workspace API projects response is malformed")
    workspaces = []
    for proj in projects:
        if not isinstance(proj, dict):
            raise PlacementError("workspace API project entry is malformed")
        pid = proj.get("id")
        if not isinstance(pid, str) or not pid:
            raise PlacementError("workspace API project entry has no id")
        data = get_json(
            f"/api/machines/{MACHINE}/projects/"
            f"{urllib.parse.quote(pid, safe='')}/workspaces")
        ws_list = data.get("workspaces") if isinstance(data, dict) else data
        if not isinstance(ws_list, list):
            raise PlacementError(
                f"workspace API workspaces response for project {pid} is malformed")
        for ws in ws_list:
            if not isinstance(ws, dict):
                raise PlacementError("workspace API workspace entry is malformed")
            wid = ws.get("id")
            wpath = ws.get("path")
            if not isinstance(wid, str) or not wid \
                    or not isinstance(wpath, str) or not wpath:
                raise PlacementError("workspace API workspace entry is malformed")
            workspaces.append({"projectId": pid, "workspaceId": wid,
                               "path": wpath})
    return workspaces


def _ws_file_path(ws, relative, overwrite=None):
    params = {"path": relative}
    if overwrite is not None:
        params["overwrite"] = "true" if overwrite else "false"
    q = urllib.parse.urlencode(params)
    return (f"/api/machines/{MACHINE}/projects/"
            f"{urllib.parse.quote(ws['projectId'], safe='')}/workspaces/"
            f"{urllib.parse.quote(ws['workspaceId'], safe='')}/file?{q}")


def _put_file_once(ws, relative, data, overwrite):
    try:
        return raw_call("PUT", _ws_file_path(ws, relative, overwrite),
                        data, content_type="application/octet-stream")
    except Exception as e:
        raise PlacementError(
            f"PUT failed for {relative}: {type(e).__name__}: {e}") from e


def _delete_workspace_file(ws, relative):
    q = urllib.parse.urlencode({"path": relative})
    path = (f"/api/machines/{MACHINE}/projects/"
            f"{urllib.parse.quote(ws['projectId'], safe='')}/workspaces/"
            f"{urllib.parse.quote(ws['workspaceId'], safe='')}/file?{q}")
    try:
        status, body = raw_call("DELETE", path)
    except Exception as e:
        raise PlacementError(
            f"DELETE failed for {relative}: {type(e).__name__}: {e}") from e
    if status != 200:
        raise PlacementError(
            f"DELETE for {relative} returned HTTP {status}: "
            f"{(body[:200] or b'').decode('utf-8', 'replace')}")


def _readback_info_identical(info, data, sha):
    if not isinstance(info, dict):
        return False
    size = info.get("size")
    if isinstance(size, bool) or not isinstance(size, int) \
            or size != len(data):
        return False
    content = info.get("content")
    if not isinstance(content, str):
        return False
    if info.get("truncated"):
        prefix = content.encode("utf-8")
        return len(prefix) <= len(data) and data.startswith(prefix)
    return hashlib.sha256(content.encode("utf-8")).hexdigest() == sha


def _readback_identical(ws, relative, data, sha):
    """Check an existing workspace file matches data. Aborts on read failure."""
    try:
        status, body = raw_call("GET", _ws_file_path(ws, relative))
    except Exception as e:
        raise PlacementError(
            f"readback failed for {relative}: {type(e).__name__}: {e}") from e
    if status != 200:
        raise PlacementError(
            f"readback GET for {relative} returned HTTP {status}")
    info = _json_body(body)
    if not isinstance(info, dict):
        raise PlacementError(f"readback for {relative} is malformed")
    return _readback_info_identical(info, data, sha)


def _place_workspace_file(ws, relative, data, target, overwrite_allowed):
    """Place one file; returns "created" | "already" | "overwritten"."""
    sha = hashlib.sha256(data).hexdigest()
    status, body = _put_file_once(ws, relative, data, False)
    if status == 200:
        info = _json_body(body)
        size = info.get("size") if isinstance(info, dict) else None
        if isinstance(size, bool) or not isinstance(size, int) \
                or size != len(data):
            raise PlacementError(
                f"PUT response size did not match for {target}: "
                f"expected {len(data)}, got {size!r}")
        created = info.get("created") is True if isinstance(info, dict) else False
        return "created" if created else "already"
    info = _json_body(body)
    already = status in (400, 409)
    if already and isinstance(info, dict):
        err = str(info.get("error") or info.get("code") or "").lower()
        already = status == 409 or "exist" in err or "already" in err
    else:
        already = status == 409
    if not already:
        raise PlacementError(
            f"PUT for {target} returned HTTP {status}: "
            f"{(body[:200] or b'').decode('utf-8', 'replace')}")
    if _readback_identical(ws, relative, data, sha):
        return "already"
    if not overwrite_allowed:
        raise PlacementError(
            f"existing file differs for {target}; use --put-overwrite to replace it")
    status, body = _put_file_once(ws, relative, data, True)
    if status != 200:
        raise PlacementError(
            f"overwrite PUT for {target} returned HTTP {status}: "
            f"{(body[:200] or b'').decode('utf-8', 'replace')}")
    info = _json_body(body)
    size = info.get("size") if isinstance(info, dict) else None
    if isinstance(size, bool) or not isinstance(size, int) \
            or size != len(data):
        raise PlacementError(
            f"overwrite PUT response size did not match for {target}: "
            f"expected {len(data)}, got {size!r}")
    return "overwritten"


def _resolve_put_first_files(entries, manifest_path, manifest_bytes):
    workspaces = _workspace_catalog()
    all_files = [(target, data, sha)
                 for target, data, sha in entries]
    manifest_sha = hashlib.sha256(manifest_bytes).hexdigest()
    all_files.append((manifest_path, manifest_bytes, manifest_sha))
    resolved = []
    for target, data, sha in all_files:
        ws, rel = _resolve_put_workspace(target, workspaces)
        resolved.append((target, data, sha, ws, rel))
    return resolved


def validate_put_first_preview(entries, manifest_path, manifest_bytes,
                               overwrite_allowed):
    """Dry-run validation: resolve workspaces and check existing files
    without PUT/DELETE (no placement side effects)."""
    resolved = _resolve_put_first_files(entries, manifest_path, manifest_bytes)
    for target, data, sha, ws, rel in resolved:
        try:
            status, body = raw_call("GET", _ws_file_path(ws, rel))
        except Exception as e:
            raise PlacementError(
                f"workspace check failed for {target}: "
                f"{type(e).__name__}: {e}") from e
        if status == 404:
            continue
        if status != 200:
            raise PlacementError(
                f"workspace check GET for {target} returned HTTP {status}")
        info = _json_body(body)
        if not isinstance(info, dict):
            raise PlacementError(
                f"workspace check response for {target} is malformed")
        if _readback_info_identical(info, data, sha):
            continue
        if not overwrite_allowed:
            raise PlacementError(
                f"existing file differs for {target}; use --put-overwrite to replace it")
    return resolved


def place_put_first_files(entries, manifest_path, manifest_bytes,
                          overwrite_allowed):
    """Place entry + referenced files + manifest, in that order.

    Returns the list of placed target paths. All targets are resolved
    against registered workspaces before any PUT, so a target outside every
    workspace aborts (ValidationError) with nothing placed. If a later PUT
    fails, files newly created by this run are deleted again; pre-existing
    files (identical or overwritten) are never deleted.
    """
    resolved = _resolve_put_first_files(entries, manifest_path,
                                        manifest_bytes)
    placed = []
    created = []
    try:
        for target, data, sha, ws, rel in resolved:
            outcome = _place_workspace_file(
                ws, rel, data, target, overwrite_allowed)
            placed.append(target)
            if outcome == "created":
                created.append((target, ws, rel))
    except Exception:
        for target, ws, rel in reversed(created):
            try:
                _delete_workspace_file(ws, rel)
            except Exception as e:
                print(f"warning: could not roll back placed file {target}: "
                      f"{type(e).__name__}: {e}", file=sys.stderr)
        raise
    return placed


_PUT_FIRST_ACTIVE_STATES = ("queued", "sent", "unknown")


def put_first_conflict(states, targets):
    """Return (dispatch_id, target) when an unfinished put-first dispatch
    already uses any of the target paths, else None.

    Overwriting files that another queued or running put-first dispatch
    still refers to would let its /goal execute this package instead.
    """
    wanted = {put_target_key(t) for t in targets if isinstance(t, str)}
    for did, st in states.items():
        if not isinstance(st, dict) \
                or st.get("state") not in _PUT_FIRST_ACTIVE_STATES:
            continue
        used = {}
        placed = st.get("placed_targets")
        if isinstance(placed, list):
            for t in placed:
                if isinstance(t, str):
                    used[put_target_key(t)] = t
        if isinstance(st.get("manifest_path"), str):
            used[put_target_key(st["manifest_path"])] = st["manifest_path"]
        overlap = wanted & set(used)
        if overlap:
            key = sorted(overlap)[0]
            return did, used[key]
    return None


def _read_local_text_bytes(path, label="file"):
    """Read a local put-first file as strict UTF-8 text bytes."""
    try:
        data = Path(path).read_bytes()
    except OSError as e:
        raise ValidationError(f"could not read {label} {path}: {e}") from e
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError as e:
        raise ValidationError(
            f"{label} {path} is not valid UTF-8: {e}") from e
    _scan_secrets(text)
    return data


# ---------------------------------------------------------------- pi-web helpers
def message_text(msg):
    """Extract plain text from a pi-web message object."""
    parts = []
    for p in msg.get("content", []) or []:
        if isinstance(p, dict) and p.get("type") == "text":
            parts.append(p.get("text", ""))
        elif isinstance(p, str):
            parts.append(p)
    return "".join(parts)


def fetch_messages(session, cwd, limit=None):
    if not _valid_session_id(session):
        raise ValueError("invalid session id")
    if not isinstance(cwd, str) or not cwd:
        raise ValueError("invalid cwd")
    params = {"cwd": cwd}
    if limit is not None:
        params["limit"] = limit
    q = urllib.parse.urlencode(params)
    res = call("GET", f"/api/machines/{MACHINE}/sessions/{session}/messages?{q}")
    if not isinstance(res, dict) or "messages" not in res \
            or not isinstance(res["messages"], list):
        raise ValueError("messages response is malformed")
    return res["messages"]


def fetch_messages_page(session, cwd, limit=400, before=None):
    """Fetch one page of messages, returning (messages, start, total).

    The messages API pages from the tail: limit returns the last messages
    and start/total give the page position. start defaults to 0 and total to
    the message count when the response omits them.
    """
    if not _valid_session_id(session):
        raise ValueError("invalid session id")
    if not isinstance(cwd, str) or not cwd:
        raise ValueError("invalid cwd")
    params = {"cwd": cwd, "limit": limit}
    if before is not None:
        params["before"] = before
    q = urllib.parse.urlencode(params)
    res = call("GET", f"/api/machines/{MACHINE}/sessions/{session}/messages?{q}")
    if not isinstance(res, dict) or "messages" not in res \
            or not isinstance(res["messages"], list):
        raise ValueError("messages response is malformed")
    msgs = res["messages"]
    start = res.get("start", 0)
    total = res.get("total", len(msgs))
    if start is None:
        start = 0
    if total is None:
        total = len(msgs)
    if isinstance(start, bool) or not isinstance(start, int) or start < 0:
        raise ValueError("messages response has invalid start")
    if isinstance(total, bool) or not isinstance(total, int) or total < 0:
        raise ValueError("messages response has invalid total")
    return msgs, start, total


MAX_MESSAGE_FETCH_PAGES = 1000


def _message_contains_id_token(messages, dispatch_id):
    pattern = re.compile(
        rf"(?<![A-Za-z0-9_-]){re.escape(dispatch_id)}(?![A-Za-z0-9_-])")
    return any(pattern.search(message_text(m)) for m in messages)


def fetch_messages_for_dispatches(session, cwd, dispatch_ids, limit=400):
    """Fetch from the tail, paging back once for several dispatch ids.

    Each page is fetched at most once per session. For each dispatch id,
    returns the accumulated history from the page where the id first
    appears (as a whole token) through the tail; if an id is never found,
    the full history is returned. A non-progressing page or too many pages
    raises ValueError instead of looping forever.
    """
    ids = list(dict.fromkeys(dispatch_ids))
    if not ids:
        return {}
    msgs, start, total = fetch_messages_page(
        session, cwd, limit=limit)
    results = {}
    remaining = set(ids)
    pages = 0
    max_pages = min(MAX_MESSAGE_FETCH_PAGES,
                    max(1, (total + limit - 1) // limit + 1))
    seen_starts = set()
    while True:
        for did in list(remaining):
            if _message_contains_id_token(msgs, did):
                results[did] = msgs
                remaining.remove(did)
        if not remaining or start <= 0:
            break
        if start in seen_starts:
            raise ValueError(
                "messages paging did not progress (repeated start)")
        if pages >= max_pages:
            raise ValueError(
                f"messages paging exceeded the page bound ({max_pages})")
        seen_starts.add(start)
        older, older_start, _ = fetch_messages_page(
            session, cwd, limit=limit, before=start)
        pages += 1
        if older_start < 0 or older_start >= start:
            raise ValueError(
                "messages paging did not progress (start did not decrease)")
        msgs = older + msgs
        start = older_start
    for did in remaining:
        results[did] = msgs
    return results


def fetch_messages_for_dispatch(session, cwd, dispatch_id):
    """Fetch from the tail, paging back until the dispatch id appears
    as a whole token.

    Returns the accumulated history (oldest first). If the id is never
    found, the full history is returned so classification is unchanged.
    """
    return fetch_messages_for_dispatches(
        session, cwd, [dispatch_id])[dispatch_id]


def fetch_statuses():
    res = call("GET", f"/api/machines/{MACHINE}/sessions/statuses")
    if not isinstance(res, dict):
        raise ValueError("statuses response is not a JSON object")
    if "statuses" not in res:
        raise ValueError("statuses response is missing the statuses key")
    items = res.get("statuses")
    if not isinstance(items, list):
        raise ValueError("statuses payload is not a list")
    out = {}
    bad = []
    for pos, s in enumerate(items):
        if not isinstance(s, dict):
            bad.append(f"item {pos}: not an object")
            continue
        sid = s.get("sessionId")
        if not isinstance(sid, str) or not sid:
            bad.append(f"item {pos}: missing or invalid sessionId")
            continue
        if not isinstance(s.get("isStreaming"), bool):
            bad.append(f"item {pos}: isStreaming is missing or not a boolean")
            continue
        if "activity" not in s or not isinstance(s.get("activity"), dict):
            bad.append(f"item {pos}: activity is missing or not an object")
            continue
        activity = s["activity"]
        phase = activity.get("phase")
        if not isinstance(phase, str):
            bad.append(f"item {pos}: activity.phase is missing or not a string")
            continue
        for key in ("isCompacting", "isBashRunning"):
            if key in s and not isinstance(s[key], bool):
                bad.append(f"item {pos}: {key} is not a boolean")
                break
        else:
            if "pendingMessageCount" in s and (
                    not isinstance(s["pendingMessageCount"], int)
                    or isinstance(s["pendingMessageCount"], bool)
                    or s["pendingMessageCount"] < 0):
                bad.append(f"item {pos}: pendingMessageCount is invalid")
                continue
            if "queuedMessages" in s \
                    and not isinstance(s["queuedMessages"], list):
                bad.append(f"item {pos}: queuedMessages is not a list")
                continue
        if bad and bad[-1].startswith(f"item {pos}:"):
            continue
        if sid in out:
            bad.append(f"item {pos}: duplicate sessionId {sid}")
            continue
        out[sid] = s
    if bad:
        raise ValueError("statuses contains malformed entries: "
                         + "; ".join(bad[:3]))
    return out


def session_busy(status_entry):
    if status_entry is None:
        return False
    if not isinstance(status_entry, dict):
        return True
    if status_entry.get("isStreaming"):
        return True
    activity = status_entry.get("activity")
    if activity is None:
        return False
    if not isinstance(activity, dict):
        return True
    phase = activity.get("phase")
    if phase is not None and not isinstance(phase, str):
        return True
    return phase not in (None, "idle")


# ---------------------------------------------------------------- seq state
def load_seq():
    p = seq_path()
    if not p.exists():
        return {}
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
    except Exception as e:
        print(f"seq warning: ignoring unreadable seq state at {p}: "
              f"{type(e).__name__}: {e}", file=sys.stderr)
        return {}
    if not isinstance(data, dict):
        print(f"seq warning: ignoring malformed seq state at {p} "
              "(not an object)", file=sys.stderr)
        return {}
    out = {}
    for sid, val in data.items():
        if isinstance(sid, str) and isinstance(val, int) \
                and not isinstance(val, bool) and val >= 0:
            out[sid] = val
        else:
            print(f"seq warning: ignoring malformed seq entry {sid!r} at {p}",
                  file=sys.stderr)
    return out


def save_seq(state):
    """Write seq state atomically with a unique temp file."""
    _ensure_dirs()
    _atomic_write_text(seq_path(), json.dumps(state))


@contextlib.contextmanager
def _seq_lock():
    _ensure_dirs()
    with _writer_lock(locks_dir() / "seq.lock"):
        yield


# ---------------------------------------------------------------- sending
_apply_response_state = threading.local()


def apply_message(session, cwd, text, streaming_behavior=None,
                  response_out=None):
    """Send one message via operations/apply.

    Returns "applied" | "refused" | "unknown". "refused" is the endpoint's
    explicit, deterministic non-delivery result (results[0].status ==
    "refused"); the saved seq is not advanced. On communication errors or
    repeated non-applied results, return "unknown" without resending (see
    docs/design.md). When response_out is a dict, the raw apply response is
    stored under "response".
    """
    if not _valid_session_id(session):
        raise ValueError("invalid session id")
    _ensure_dirs()
    lock_path = locks_dir() / f"{session}.lock"
    with _writer_lock(lock_path):
        try:
            state = load_seq()
            seq = int(state.get(session, 0))
            res = None
            for _ in range(4):
                cmid = uuid.uuid4().hex
                try:
                    res = call("POST",
                               f"/api/machines/{MACHINE}/sessions/{session}/operations/apply", {
                                   "cwd": cwd, "deviceId": device_id(), "ackedThrough": seq,
                                   "operations": [{"kind": "message", "seq": seq + 1,
                                                   "clientMessageId": cmid, "text": text,
                                                   "sentAt": int(time.time() * 1000),
                                                   **({"streamingBehavior": streaming_behavior}
                                                      if streaming_behavior else {})}],
                               })
                except Exception:
                    return "unknown"
                if not isinstance(res, dict):
                    return "unknown"
                results = res.get("results")
                if not isinstance(results, list) or not results \
                        or not isinstance(results[0], dict):
                    return "unknown"
                if results[0].get("status") == "refused":
                    _apply_response_state.response = res
                    if response_out is not None:
                        response_out["response"] = res
                    return "refused"
                if results[0].get("status") == "applied":
                    _apply_response_state.response = res
                    if response_out is not None:
                        response_out["response"] = res
                    try:
                        with _seq_lock():
                            current = load_seq()
                            current[session] = max(
                                int(current.get(session, 0) or 0), seq + 1)
                            save_seq(current)
                    except Exception as e:
                        print(f"seq warning: could not save seq state: "
                              f"{type(e).__name__}: {e}", file=sys.stderr)
                    return "applied"
                standing = res.get("standing")
                if standing is None:
                    break
                if not isinstance(standing, dict):
                    return "unknown"
                standing_val = standing.get("appliedThrough")
                if isinstance(standing_val, bool) \
                        or not isinstance(standing_val, int) \
                        or standing_val < 0:
                    return "unknown"
                standing_seq = standing_val
                if standing_seq == seq:
                    break
                seq = standing_seq
            return "unknown"
        finally:
            pass


def preflight(project_key, proj, states, steer=False):
    """Pre-send checks. Returns (outcome, reason) where outcome is one of
    "ok" | "queue" | "missing" | "model-mismatch" | "cwd-mismatch"
    (unreachability is raised as an exception). With steer=True, only the
    existence and model checks apply; busy/max_active are bypassed.
    """
    if not isinstance(proj, dict):
        return "queue", "project config is malformed"
    session = proj.get("session")
    if not session:
        raise ConfigError(
            f"project {project_key} has no registered session; "
            "create one with register-session (fixed-session policy: "
            "sessions are never created automatically)")
    runtime_error = _project_runtime_error(proj)
    if runtime_error:
        return "queue", runtime_error
    statuses = fetch_statuses()  # raises if unreachable; caller handles it
    entry = statuses.get(session)
    if entry is not None and not isinstance(entry, dict):
        return "queue", "session status entry is malformed"
    if isinstance(entry, dict):
        activity = entry.get("activity")
        if activity is not None and not isinstance(activity, dict):
            return "queue", "session status activity is malformed"
        if isinstance(activity, dict):
            phase = activity.get("phase")
            if phase is not None and not isinstance(phase, str):
                return "queue", "session status activity phase is malformed"
    # Even when the session is in statuses, verify messages can be fetched
    # with the registry cwd: a cwd mismatch yields 404 and would otherwise
    # dispatch into a state collect cannot read back.
    try:
        fetch_messages(session, proj["cwd"], limit=1)
    except urllib.error.HTTPError as e:
        if e.code == 404 and entry is not None:
            return "cwd-mismatch", (
                f"could not fetch session messages at registry cwd "
                f"{proj['cwd']} (404); the actual session cwd may differ "
                "from the registry cwd; fix the registry")
        if entry is None:
            return "missing", "session does not exist"
        raise
    except Exception:
        if entry is None:
            return "missing", "session does not exist"
        raise
    expected_model = proj.get("expected_model")
    if expected_model:
        if entry is None:
            if steer:
                return "model-mismatch", (
                    f"session is not in statuses; cannot verify expected_model "
                    f"({expected_model}); steer not sent")
        else:
            model = entry.get("model")
            if model is not None and not isinstance(model, dict):
                return "model-mismatch", "session model is malformed"
            model = model or {}
            actual = f"{model.get('provider')}/{model.get('id')}"
            if actual != expected_model:
                return "model-mismatch", (
                    f"session model differs from expected_model "
                    f"(expected {expected_model}, actual {actual}); "
                    "switch the model back or fix expected_model in the registry")
    if steer:
        return "ok", ""
    if session_busy(entry):
        return "queue", "destination session is busy"
    max_active = proj.get("max_active", 1)
    if isinstance(max_active, bool) or not isinstance(max_active, int) \
            or max_active < 1:
        return "queue", "max_active config is malformed"
    if active_count(states, project_key) >= max_active:
        return "queue", "max_active reached"
    return "ok", ""


def _valid_dispatch_id(dispatch_id):
    return (isinstance(dispatch_id, str)
            and re.fullmatch(r"[A-Za-z0-9_-]{1,64}", dispatch_id) is not None)


def _valid_session_id(session):
    return (isinstance(session, str) and bool(session)
            and re.fullmatch(r"[A-Za-z0-9_-]+", session) is not None)


def _project_runtime_error(proj):
    if not isinstance(proj, dict):
        return "project config is malformed"
    if not _valid_session_id(proj.get("session")):
        return "project session is malformed"
    cwd = proj.get("cwd")
    if not isinstance(cwd, str) or not cwd:
        return "project cwd is malformed"
    return None


def _sanitize_queue_extra(extra, strict=False):
    if extra is None:
        return {}
    if not isinstance(extra, dict):
        raise ValueError("queue extra metadata is not an object")
    out = {}
    if extra.get("mode") == "goal":
        goal_path = extra.get("goal_path")
        if isinstance(goal_path, str):
            try:
                validate_goal_path(goal_path)
            except ValidationError:
                goal_path = None
        else:
            goal_path = None
        if goal_path is None:
            if strict:
                raise ValueError("goal extra has invalid goal_path")
            raise ValidationError("goal extra has invalid goal_path")
        out = {"mode": "goal", "goal_path": goal_path}
        if "manifest_path" in extra or "placed_targets" in extra:
            manifest_path = extra.get("manifest_path")
            placed = extra.get("placed_targets")
            valid = (isinstance(manifest_path, str)
                     and isinstance(placed, list) and bool(placed)
                     and all(isinstance(t, str) for t in placed)
                     and placed[0] == goal_path
                     and placed[-1] == manifest_path
                     and manifest_path == goal_path + ".manifest.json")
            if valid:
                try:
                    validate_put_target(manifest_path)
                    for t in placed:
                        validate_put_target(t)
                except ValidationError:
                    valid = False
            if not valid:
                if strict:
                    raise ValueError("goal extra has invalid put-first metadata")
                raise ValidationError("goal extra has invalid put-first metadata")
            out["manifest_path"] = manifest_path
            out["placed_targets"] = list(placed)
    return out


def queue_package(dispatch_id, project_key, proj, dtype, base, content_hash, package_text, reason, extra=None, require_history=None, history_snapshot=None):
    """Store a package in the queue and record "queued" in the ledger."""
    if not _valid_dispatch_id(dispatch_id):
        raise ValueError("invalid dispatch id")
    if history_snapshot is None:
        try:
            history_snapshot = ledger_snapshot()
        except LedgerReadError:
            history_snapshot = None
    if require_history is None:
        started_with_history = history_snapshot is not None
    else:
        started_with_history = bool(require_history) \
            or history_snapshot is not None
    _ensure_dirs()
    pkg_path = packages_dir() / f"{dispatch_id}.txt"
    if pkg_path.is_symlink():
        raise ValueError("package path is a symlink")
    _atomic_write_text(pkg_path, package_text)
    safe_extra = _sanitize_queue_extra(extra)
    meta = {
        "dispatch_id": dispatch_id, "project": project_key,
        "session": proj.get("session"), "type": dtype, "base": base,
        "content_hash": content_hash, "package_file": str(pkg_path),
        "extra": safe_extra,
    }
    meta_path = queue_dir() / f"{dispatch_id}.json"
    _atomic_write_text(meta_path,
                       json.dumps(meta, ensure_ascii=False, indent=2))
    try:
        append_ledger_if_clean(
            dispatch_id, project_key, proj.get("session"), "queued",
            {**safe_extra, "content_hash": content_hash,
             "base": base, "type": dtype, "reason": reason},
            require_history=started_with_history,
            history_snapshot=history_snapshot)
    except Exception:
        try:
            meta_path.unlink(missing_ok=True)
        except Exception:
            pass
        try:
            pkg_path.unlink(missing_ok=True)
        except Exception:
            pass
        raise
    return meta


def deliver(dispatch_id, project_key, proj, dtype, base, content_hash, package_text,
            extra=None, streaming_behavior=None, event="sent",
            expected_states=None, require_history=None,
            history_snapshot=None, detected_by="send"):
    """Actually send, assuming preflight passed. Returns event | "unknown" |
    "state-changed" (when expected_states no longer matches after apply)."""
    if not _valid_dispatch_id(dispatch_id):
        raise ValueError("invalid dispatch id")
    if extra is not None and not isinstance(extra, dict):
        raise ValueError("dispatch extra metadata is not an object")
    pkg_target = packages_dir() / f"{dispatch_id}.txt"
    if pkg_target.is_symlink():
        raise ValueError("package path is a symlink")
    if history_snapshot is None:
        try:
            history_snapshot = ledger_snapshot()
        except LedgerReadError:
            history_snapshot = None
    if require_history is None:
        started_with_history = history_snapshot is not None
    else:
        started_with_history = bool(require_history) \
            or history_snapshot is not None
    _apply_response_state.response = None
    outcome = apply_message(proj["session"], proj["cwd"], package_text,
                            streaming_behavior=streaming_behavior)
    apply_response = {"response": getattr(_apply_response_state,
                                           "response", None)}
    if outcome == "refused":
        _ensure_dirs()
        try:
            _atomic_write_text(
                packages_dir() / f"{dispatch_id}.txt", package_text)
        except Exception as e:
            print(f"warning: could not save package copy for {dispatch_id}: "
                  f"{type(e).__name__}: {e}", file=sys.stderr)
        detail = {**(extra or {}), "content_hash": content_hash,
                  "base": base, "type": dtype,
                  "reason_code": "refused",
                  "evidence": {"apply_response": apply_response.get("response")},
                  "detected_by": detected_by}
        try:
            if expected_states is not None:
                if not append_ledger_if_current(
                        dispatch_id, project_key, proj["session"], "abandoned",
                        detail, expected_states=expected_states,
                        require_history=started_with_history,
                        history_snapshot=history_snapshot):
                    return "state-changed"
            else:
                append_ledger_if_clean(
                    dispatch_id, project_key, proj["session"], "abandoned",
                    detail, require_history=started_with_history,
                    history_snapshot=history_snapshot)
        except Exception as e:
            print(f"ERROR: dispatch {dispatch_id} was refused but could not "
                  f"be recorded in the ledger: {type(e).__name__}: {e}",
                  file=sys.stderr)
            return "record-failed-refused"
        return "refused"
    if outcome == "applied":
        _ensure_dirs()
        try:
            _atomic_write_text(
                packages_dir() / f"{dispatch_id}.txt", package_text)
        except Exception as e:
            print(f"warning: could not save package copy for {dispatch_id}: "
                  f"{type(e).__name__}: {e}", file=sys.stderr)
        detail = {**(extra or {}), "content_hash": content_hash,
                  "base": base, "type": dtype}
        try:
            if expected_states is not None:
                if not append_ledger_if_current(
                        dispatch_id, project_key, proj["session"], event,
                        detail, expected_states=expected_states,
                        require_history=started_with_history,
                        history_snapshot=history_snapshot):
                    return "state-changed"
            else:
                append_ledger_if_clean(
                    dispatch_id, project_key, proj["session"], event,
                    detail, require_history=started_with_history,
                    history_snapshot=history_snapshot)
        except Exception as e:
            print(f"ERROR: dispatch {dispatch_id} was applied but could not "
                  f"be recorded in the ledger: {type(e).__name__}: {e}",
                  file=sys.stderr)
            return "record-failed-applied"
        return event
    detail = {**(extra or {}), "content_hash": content_hash,
              "base": base, "type": dtype,
              "reason": "could not confirm the apply result (not resent)"}
    try:
        if expected_states is not None:
            if not append_ledger_if_current(
                    dispatch_id, project_key, proj["session"], "unknown",
                    detail, expected_states=expected_states,
                    require_history=started_with_history,
                    history_snapshot=history_snapshot):
                return "state-changed"
        else:
            append_ledger_if_clean(
                dispatch_id, project_key, proj["session"], "unknown", detail,
                require_history=started_with_history,
                history_snapshot=history_snapshot)
    except Exception as e:
        print(f"ERROR: dispatch {dispatch_id} apply outcome unknown and "
              f"could not be recorded in the ledger: "
              f"{type(e).__name__}: {e}", file=sys.stderr)
        return "record-failed-unknown"
    return "unknown"


# ---------------------------------------------------------------- report parsing
REPORT_MARKER = "[pi-dispatch-report]"


STATUS_SYNONYMS = {
    "done": "done", "completed": "done", "complete": "done",
    "success": "done", "succeeded": "done", "ok": "done",
    "partial": "partial", "in-progress": "partial", "in_progress": "partial",
    "blocked": "blocked", "failed": "blocked", "failure": "blocked",
    "error": "blocked",
}


_REPORT_FIELD_NAMES = ("status", "commits", "tests", "decisions", "unresolved")
_REPORT_FIELD_LINE_RE = re.compile(
    r"\s*(status|commits|tests|decisions|unresolved)\s*:\s*(.*)")
_REPORT_ID_TOKEN_RE = re.compile(
    r"(?<![A-Za-z0-9_])id[:=][A-Za-z0-9_-]+")
_CLOSING_SUFFIX_RE = re.compile(
    r"^(?:end|close|closed|finish|finished)[.!]?$", re.IGNORECASE)
_STATUS_SUFFIX_RE = re.compile(
    r"^(?:done|completed|complete|partial|blocked|failed|failure|error|ok|"
    r"success|succeeded|in-progress|in_progress)[.!]?$", re.IGNORECASE)
_LITERAL_SPLIT_RE = re.compile(
    r"\\n(?=(?:status|commits|tests|decisions|unresolved)\s*:|"
    r"(?i:[#*_()!\s]*(?:report\b[#*_()!\s]*)?id[:=][A-Za-z0-9_-]+)|"
    r"(?i:.{0,200}?\[pi-dispatch-report\])|"
    r"\[pi-dispatch-report\])")


def _report_id_re(dispatch_id):
    return (rf"(?<![A-Za-z0-9_-])id[:=]{re.escape(dispatch_id)}"
            rf"(?![.,;:)!?]*[^\s.,;:)!?])")


def _marker_rest(line):
    pos = line.find(REPORT_MARKER)
    if pos < 0:
        return None
    return line[pos + len(REPORT_MARKER):].strip()


_LEADING_ID_TOKEN_RE = re.compile(r"id[:=][A-Za-z0-9_-]+", re.IGNORECASE)


def _strip_leading_id_tokens(text):
    s = text.strip()
    pos = 0
    n = len(s)
    while pos < n:
        while pos < n and s[pos].isspace():
            pos += 1
        m = _LEADING_ID_TOKEN_RE.match(s, pos)
        if not m:
            break
        pos = m.end()
    return s[pos:].lstrip()


_HEADER_STOP_RE = re.compile(
    r"(?:id[:=]|(?:status|commits|tests|decisions|unresolved)\s*:)",
    re.IGNORECASE)
_HEADER_WORD_RE = re.compile(r"[A-Za-z][A-Za-z0-9_-]*")


def _strip_marker_header_prefix(rest):
    s = rest.strip()
    pos = 0
    n = len(s)
    while pos < n:
        while pos < n and (s[pos].isspace()
                           or s[pos] in "!.,;:)-(*#[]_`\"'~>|"):
            pos += 1
        if pos >= n:
            return ""
        if _HEADER_STOP_RE.match(s, pos):
            return s[pos:]
        m = _HEADER_WORD_RE.match(s, pos)
        if m:
            pos = m.end()
        else:
            pos += 1
    return ""



_REPORT_WORD_RE = re.compile(r"report\b", re.IGNORECASE)


def _strip_allowed_wrappers(rest):
    s = rest.strip()
    pos = 0
    n = len(s)
    wrappers = "*_#()!.,;: \t"
    while pos < n:
        start = pos
        while pos < n and s[pos] in wrappers:
            pos += 1
        if _REPORT_WORD_RE.match(s, pos):
            pos = _REPORT_WORD_RE.match(s, pos).end()
            continue
        if pos == start:
            break
    return s[pos:]


def _first_id_token(text):
    m = re.search(r"(?<![A-Za-z0-9_-])id[:=]([A-Za-z0-9_-]+)",
                  text, re.IGNORECASE)
    return m.group(1) if m else None


_CLOSING_OR_STATUS_WORD_RE = re.compile(
    r"^(?:(?:end|close|closed|finish|finished)[.!]?|"
    r"(?:done|completed|complete|partial|blocked|failed|failure|error|ok|"
    r"success|succeeded|in-progress|in_progress)[.!]?)\s+",
    re.IGNORECASE)


def _marker_line_has_id(line, dispatch_id):
    pos = line.find(REPORT_MARKER)
    if pos < 0:
        return False
    rest = line[pos + len(REPORT_MARKER):].strip()
    normalized = _strip_allowed_wrappers(rest)
    m = _CLOSING_OR_STATUS_WORD_RE.match(normalized)
    if m:
        normalized = _strip_allowed_wrappers(normalized[m.end():])
    id_re = _report_id_re(dispatch_id)
    if re.match(rf"^{id_re}", normalized, re.IGNORECASE):
        return True
    return bool(re.match(rf"^status\s*:\s*\S+\s+{id_re}",
                         normalized, re.IGNORECASE))


def _marker_line_header_id(line, dispatch_id):
    pos = line.find(REPORT_MARKER)
    if pos < 0:
        return None
    rest = line[pos + len(REPORT_MARKER):].strip()
    token = _first_id_token(rest)
    if token is None:
        return None
    if token != dispatch_id:
        return "other"
    normalized = _strip_allowed_wrappers(rest)
    m = _CLOSING_OR_STATUS_WORD_RE.match(normalized)
    if m:
        normalized = _strip_allowed_wrappers(normalized[m.end():])
    id_re = _report_id_re(dispatch_id)
    if re.match(rf"^{id_re}", normalized, re.IGNORECASE):
        return "own"
    if re.match(rf"^status\s*:\s*\S+\s+{id_re}",
                normalized, re.IGNORECASE):
        return "own"
    return "other"


_ID_TOKEN_MATCH_RE = re.compile(r"id[:=]([A-Za-z0-9_-]+)", re.IGNORECASE)


def _dedicated_id_token(line):
    s = line.strip()
    pos = 0
    n = len(s)
    wrappers = "*_#()! \t"
    seen_report = False
    while pos < n:
        start = pos
        while pos < n and s[pos] in wrappers:
            pos += 1
        m = _REPORT_WORD_RE.match(s, pos)
        if m:
            if seen_report:
                break
            seen_report = True
            pos = m.end()
            continue
        if pos == start:
            break
    m = _ID_TOKEN_MATCH_RE.match(s, pos)
    if not m:
        return None
    rest = s[m.end():].strip()
    if rest and re.fullmatch(r"[.,;:)!?]*", rest) is None:
        return None
    return m.group(1)


def _next_nonblank_is_field(lines, idx, end):
    for line in lines[idx + 1:end]:
        if not line.strip():
            continue
        if _dedicated_id_token(line) is not None:
            continue
        return bool(_REPORT_FIELD_LINE_RE.match(line))
    return False


def _is_report_marker_line(line):
    if not line.lstrip().startswith(REPORT_MARKER):
        return False
    rest = _marker_rest(line) or ""
    if not rest:
        return True
    normalized = _strip_marker_header_prefix(rest)
    if re.match(r"^id[:=][A-Za-z0-9_-]+", normalized, re.IGNORECASE):
        return True
    if re.match(r"^(?:status|commits|tests|decisions|unresolved)\s*:",
                normalized, re.IGNORECASE):
        return True
    after = _strip_leading_id_tokens(rest)
    if after != rest.strip():
        after = after.lstrip(".,;:)!? \t").strip()
        if not after or re.match(
                r"^(?:status|commits|tests|decisions|unresolved)\s*:", after) \
                or after.startswith("\\n") \
                or _CLOSING_SUFFIX_RE.fullmatch(after) \
                or _STATUS_SUFFIX_RE.fullmatch(after) \
                or re.fullmatch(r"[A-Za-z][A-Za-z0-9_-]{0,15}[.!]?", after):
            return True
    if re.match(r"^(?:status|commits|tests|decisions|unresolved)\s*:", rest):
        return True
    if re.fullmatch(r"[A-Za-z][A-Za-z0-9_-]{0,15}[.!]?", rest):
        return True
    return False


def _marker_is_closing(lines, marker_indices, pos):
    idx = marker_indices[pos]
    rest = _marker_rest(lines[idx]) or ""
    end = marker_indices[pos + 1] if pos + 1 < len(marker_indices) else len(lines)
    next_is_field = _next_nonblank_is_field(lines, idx, end)
    if not rest:
        return not next_is_field
    stripped = _strip_leading_id_tokens(
        _strip_marker_header_prefix(rest)).lstrip(".,;:)!? \t").strip()
    if re.match(r"^(?:status|commits|tests|decisions|unresolved)\s*:",
                stripped):
        return False
    if not stripped or _STATUS_SUFFIX_RE.fullmatch(stripped) \
            or _CLOSING_SUFFIX_RE.fullmatch(stripped) \
            or re.fullmatch(r"[A-Za-z][A-Za-z0-9_-]{0,15}[.!]?", stripped):
        return not next_is_field
    return False


def _marker_ctx_suffix(line):
    stripped = _strip_leading_id_tokens(
        _strip_marker_header_prefix(_marker_rest(line) or "")
    ).lstrip(".,;:)!? \t").strip()
    return bool(_STATUS_SUFFIX_RE.fullmatch(stripped)
                or _CLOSING_SUFFIX_RE.fullmatch(stripped))


def _attach_body_excerpt(report, lines, idx):
    """Attach the report body excerpt for thin reports only.

    Thin reports (commits/decisions/unresolved none, tests not-run or
    empty) are often investigation notes where the prose body is the real
    content; rich reports are left unchanged to avoid duplication.
    """
    def bare(value):
        # Models sometimes copy the trailing (hash:...) line into the last
        # field; drop it before comparing field values.
        value = re.sub(r"\(hash:[0-9a-fA-F]+\)", "", value or "").strip()
        if value.startswith("<") and value.endswith(">"):
            return ""  # verbatim template placeholder, not real content
        return value

    thin = (bare(report.get("commits", "none")) in ("none", "")
            and bare(report.get("decisions", "none")) in ("none", "")
            and bare(report.get("unresolved", "none")) in ("none", "")
            and bare(report.get("tests", "not-run")) in (
                "not-run", "none", ""))
    if not thin:
        return
    prefix_lines = list(lines[:idx])
    # Drop earlier report blocks and template echoes (from a marker line
    # through its report-like lines and standalone hash line) so they do
    # not occupy the excerpt, without discarding ordinary prose that merely
    # mentions a marker or starts with a field-like word. A real earlier
    # report resets the body boundary; a template echo (placeholders with
    # angle brackets) only removes its own lines so prose before it stays.
    hash_line_re = re.compile(r"^\(hash:[0-9a-fA-F]+\)$")
    filtered = []
    i = 0
    while i < len(prefix_lines):
        line = prefix_lines[i]
        if line.lstrip().startswith(REPORT_MARKER):
            block = [line]
            i += 1
            while i < len(prefix_lines):
                nxt = prefix_lines[i]
                stripped = nxt.strip()
                if (not stripped
                        or _REPORT_FIELD_LINE_RE.match(nxt)
                        or _dedicated_id_token(nxt) is not None
                        or nxt.lstrip().startswith(REPORT_MARKER)
                        or hash_line_re.match(stripped)):
                    block.append(nxt)
                    i += 1
                    continue
                break
            is_echo = any("<" in b for b in block)
            if not is_echo:
                filtered = []
            continue
        filtered.append(line)
        i += 1
    prefix_lines = filtered
    marker_line = lines[idx] if 0 <= idx < len(lines) else ""
    pos = marker_line.find(REPORT_MARKER)
    prefix = marker_line[:pos] if pos > 0 else ""
    if prefix.strip():
        prefix_lines.append(prefix)
    body = "\n".join(prefix_lines).strip()
    if body:
        report["body_excerpt"] = body[:600] + ("…" if len(body) > 600 else "")


def _parse_report_with_markers(lines, marker_indices, dispatch_id,
                               return_line=False):
    id_re = _report_id_re(dispatch_id)
    selected_line = None
    closing_flags = [_marker_is_closing(lines, marker_indices, pos)
                     for pos in range(len(marker_indices))]
    # Process markers once from left to right, keeping the last valid block.
    # A suffix-labeled marker acts as closing only after an earlier valid
    # report; otherwise it is an opening label.
    prior_valid = False
    result_report = None
    for pos in range(len(marker_indices)):
        if closing_flags[pos]:
            continue
        idx = marker_indices[pos]
        end_idx = (marker_indices[pos + 1]
                   if pos + 1 < len(marker_indices) else len(lines))
        block_lines = lines[idx:end_idx]
        if _marker_ctx_suffix(block_lines[0]) and prior_valid:
            continue
        marker_line = block_lines[0]
        marker_tokens = re.findall(
            r"(?<![A-Za-z0-9_-])id[:=]([A-Za-z0-9_-]+)",
            marker_line, re.IGNORECASE)
        if any(tok != dispatch_id for tok in marker_tokens):
            continue
        header_id = _marker_line_header_id(block_lines[0], dispatch_id)
        id_found = False
        block_other = False
        preceding_own = False
        if pos == 0:
            start = max(0, idx - 5)
        elif closing_flags[pos - 1]:
            start = max(marker_indices[pos - 1] + 1, idx - 5)
        else:
            start = idx
        for line in lines[start:idx]:
            tokens = re.findall(
                r"(?<![A-Za-z0-9_-])id[:=]([A-Za-z0-9_-]+)",
                line, re.IGNORECASE)
            if any(tok != dispatch_id for tok in tokens):
                block_other = True
                break
            if tokens and _dedicated_id_token(line) == dispatch_id:
                preceding_own = True
        if block_other:
            continue
        if header_id == "own":
            id_found = True
        elif header_id == "other":
            block_other = True
        for line in block_lines[1:]:
            if _REPORT_FIELD_LINE_RE.match(line):
                continue
            tokens = re.findall(
                r"(?<![A-Za-z0-9_-])id[:=]([A-Za-z0-9_-]+)",
                line, re.IGNORECASE)
            if any(tok != dispatch_id for tok in tokens):
                block_other = True
                break
            if tokens and _dedicated_id_token(line) == dispatch_id:
                id_found = True
        if block_other:
            continue
        if not id_found and preceding_own:
            id_found = True
        close_j = pos + 1
        prev_close_idx = None
        while close_j < len(marker_indices) and closing_flags[close_j]:
            next_close_idx = marker_indices[close_j]
            if prev_close_idx is not None and any(
                    line.strip()
                    for line in lines[prev_close_idx + 1:next_close_idx]):
                break
            close_line = lines[next_close_idx]
            close_tokens = re.findall(
                r"(?<![A-Za-z0-9_-])id[:=]([A-Za-z0-9_-]+)",
                close_line, re.IGNORECASE)
            if any(tok != dispatch_id for tok in close_tokens):
                block_other = True
                break
            if not id_found and _marker_line_has_id(
                    close_line, dispatch_id):
                id_found = True
            prev_close_idx = next_close_idx
            close_j += 1
        if block_other:
            continue
        if not id_found:
            continue
        report = {}
        marker_at = block_lines[0].find(REPORT_MARKER)
        rest = block_lines[0][marker_at + len(REPORT_MARKER):]
        rest = _strip_marker_header_prefix(rest)
        rest = re.sub(rf"{id_re}[.,;:)!?]*", "", rest,
                      flags=re.IGNORECASE).strip().lstrip(".,;:)!? \t").strip()
        # The segment after the marker ends at the next marker (which may
        # sit on the same physical line in a single-line report block).
        next_marker = rest.find(REPORT_MARKER)
        if next_marker >= 0:
            rest = rest[:next_marker].rstrip()
        while rest:
            inline = re.match(
                r"^(status|commits|tests|decisions|unresolved)\s*:\s*(.*)$",
                rest)
            if not inline:
                break
            name, value = inline.group(1), inline.group(2)
            field_idx = _REPORT_FIELD_NAMES.index(name)
            later_fields = _REPORT_FIELD_NAMES[field_idx + 1:]
            if not later_fields:
                report[name] = value.strip()
                break
            # Only the first occurrence of a later canonical field starts a
            # new field on the same line; free-text values containing an
            # earlier (or repeated) field name stay intact.
            nxt = re.search(
                r"\s+(?:" + "|".join(later_fields) + r")\s*:", value)
            if nxt:
                report[name] = value[:nxt.start()].strip()
                rest = value[nxt.start():].strip()
            else:
                report[name] = value.strip()
                break
        for line in block_lines[1:]:
            m = _REPORT_FIELD_LINE_RE.match(line)
            if m:
                key, value = m.group(1), m.group(2).strip()
                if key in ("unresolved", "decisions") or "\\n" not in value:
                    report[key] = value
                    continue
                segments = value.split("\\n")
                report[key] = segments[0].strip()
                for seg in segments[1:]:
                    tokens = re.findall(
                        r"(?<![A-Za-z0-9_-])id[:=]([A-Za-z0-9_-]+)",
                        seg, re.IGNORECASE)
                    if any(tok != dispatch_id for tok in tokens):
                        block_other = True
                        break
                    sm = _REPORT_FIELD_LINE_RE.match(seg)
                    if sm:
                        report[sm.group(1)] = sm.group(2).strip()
                if block_other:
                    break
        if block_other:
            continue
        raw = (report.get("status") or "").strip()
        if not raw or "|" in raw or "<" in raw:
            continue
        norm = STATUS_SYNONYMS.get(raw.lower())
        if norm:
            report["status"] = norm
            _attach_body_excerpt(report, lines, idx)
            result_report = report
            selected_line = idx
            prior_valid = True
            continue
        def filled(key):
            value = (report.get(key) or "").strip()
            return bool(value) and "|" not in value and "<" not in value
        if any(filled(k) for k in
               ("commits", "tests", "decisions", "unresolved")):
            report["status_raw"] = raw
            report["status"] = "partial"
            _attach_body_excerpt(report, lines, idx)
            result_report = report
            selected_line = idx
            prior_valid = True
            continue
    if return_line:
        return result_report, selected_line
    return result_report

def _parse_report_text(text, dispatch_id, return_line=False):
    lines = text.splitlines()
    marker_indices = [i for i, line in enumerate(lines)
                      if _is_report_marker_line(line)]
    report, selected_line = _parse_report_with_markers(
        lines, marker_indices, dispatch_id, return_line=True)
    if report is not None or (not marker_indices
                              and REPORT_MARKER not in text):
        return (report, selected_line) if return_line else report
    # Legacy shape: a marker may follow leading prose on the same line
    # (e.g. "Goal complete: [pi-dispatch-report] id:..."). Do not treat a
    # marker mentioned inside a report field value as a block start.
    marker_set = set(marker_indices)
    extra = [i for i, line in enumerate(lines)
             if i not in marker_set and REPORT_MARKER in line
             and not re.match(
                 r"\s*(status|commits|tests|decisions|unresolved)\s*:",
                 line)]
    if not extra:
        return (report, selected_line) if return_line else report
    report, selected_line = _parse_report_with_markers(
        lines, sorted(marker_indices + extra), dispatch_id,
        return_line=True)
    return (report, selected_line) if return_line else report

def _line_first_field(line):
    s = line[:300].strip()
    pos = s.find(REPORT_MARKER)
    if pos >= 0:
        s = _strip_marker_header_prefix(
            s[pos + len(REPORT_MARKER):].strip())
        s = _strip_leading_id_tokens(s)
    m = re.match(r"^(status|commits|tests|decisions|unresolved)\s*:", s)
    return m.group(1) if m else None


def _normalize_literal_line_with_offsets(line):
    s = line.lstrip()
    if not (REPORT_MARKER in line
            or re.match(r"^(status|commits|tests|decisions|unresolved)\s*:",
                        s)):
        return [(line, 0, len(line))]
    out = []
    last = 0
    n = len(line)
    while last <= n:
        first_nl = line.find("\\n", last)
        prefix_end = n if first_nl < 0 else first_nl
        prefix = line[last:prefix_end]
        if REPORT_MARKER in prefix:
            rest_after_marker = _strip_leading_id_tokens(
                _marker_rest(prefix) or "").lstrip(".,;:)!? \t").strip()
            if _CLOSING_SUFFIX_RE.fullmatch(rest_after_marker) \
                    or _STATUS_SUFFIX_RE.fullmatch(rest_after_marker):
                tail = line[last:]
                offset = last
                for part in tail.split("\\n"):
                    out.append((part, offset, offset + len(part)))
                    offset += len(part) + 2
                break
        m = _LITERAL_SPLIT_RE.search(line, last)
        if not m:
            out.append((line[last:], last, n))
            break
        segment = line[last:m.start()]
        first_field = _line_first_field(segment)
        if first_field in ("unresolved", "decisions"):
            out.append((line[last:], last, n))
            break
        out.append((segment, last, m.start()))
        last = m.end()
    return out


def _normalize_literal_line(line):
    return "\n".join(part for part, _start, _end in
                      _normalize_literal_line_with_offsets(line))


def _normalize_literal_report_with_map(text):
    out_lines = []
    line_map = []
    for raw_idx, line in enumerate(text.splitlines()):
        for part, start, end in _normalize_literal_line_with_offsets(line):
            out_lines.append(part)
            line_map.append((raw_idx, start, end))
    return "\n".join(out_lines), line_map


def _normalize_literal_report(text):
    return _normalize_literal_report_with_map(text)[0]


def _literal_segment_has_other_id(segment, dispatch_id, has_later_field):
    segments = segment.split("\\n")
    marker_positions = [i for i, seg in enumerate(segments)
                        if REPORT_MARKER in seg]
    if marker_positions:
        first = marker_positions[0]
        if first > 0:
            # Free-text tail: the marker starts the next block, not this one.
            segments = segments[:first]
        else:
            later_markers = [i for i in marker_positions if i > first]
            limit = later_markers[0] if later_markers else len(segments)
            segments = segments[first:limit]
    fields = [_line_first_field(seg) is not None for seg in segments]
    later_fields = [False] * (len(segments) + 1)
    for idx in range(len(segments) - 1, -1, -1):
        later_fields[idx] = later_fields[idx + 1] or fields[idx]
    for idx, seg in enumerate(segments):
        field = _line_first_field(seg)
        if field in ("unresolved", "decisions"):
            if not later_fields[idx + 1] and not has_later_field:
                break
        tokens = re.findall(
            r"(?<![A-Za-z0-9_-])id[:=]([A-Za-z0-9_-]+)",
            seg, re.IGNORECASE)
        if any(tok != dispatch_id for tok in tokens):
            return True
    return False


def _is_report_marker_candidate(line):
    return _is_report_marker_line(line) or (
        REPORT_MARKER in line
        and not _REPORT_FIELD_LINE_RE.match(line))


def _selected_literal_block_has_other_id(text, normalized_lines, line_map,
                                         selected_line, dispatch_id):
    block_end = selected_line + 1
    while block_end < len(normalized_lines) \
            and not _is_report_marker_candidate(normalized_lines[block_end]):
        block_end += 1
    field_suffix = [False] * (block_end + 1)
    for k in range(block_end - 1, selected_line - 1, -1):
        field_suffix[k] = (field_suffix[k + 1]
                           or bool(_REPORT_FIELD_LINE_RE.match(
                               normalized_lines[k])))
    raw_lines = text.splitlines()
    for j in range(selected_line, block_end):
        raw_idx, start, end = line_map[j]
        if not (0 <= raw_idx < len(raw_lines)):
            continue
        raw_line = raw_lines[raw_idx]
        if "\\n" not in raw_line:
            continue
        if _literal_segment_has_other_id(
                raw_line[start:end], dispatch_id, field_suffix[j + 1]):
            return True
    return False


def _preceding_literal_has_other_id(text, line_map, selected_line,
                                    dispatch_id):
    if not (0 <= selected_line < len(line_map)):
        return False
    selected_raw = line_map[selected_line][0]
    raw_lines = text.splitlines()
    start = max(0, selected_raw - 5)
    for raw_idx in range(start, selected_raw):
        if raw_idx >= len(raw_lines) or "\\n" not in raw_lines[raw_idx]:
            continue
        for seg in raw_lines[raw_idx].split("\\n"):
            tokens = re.findall(
                r"(?<![A-Za-z0-9_-])id[:=]([A-Za-z0-9_-]+)",
                seg, re.IGNORECASE)
            if any(tok != dispatch_id for tok in tokens):
                return True
    return False


def parse_report(text, dispatch_id):
    """Parse the structured report block; None if absent."""
    direct = _parse_report_text(text, dispatch_id)
    if "\\n" not in text:
        return direct
    normalized, line_map = _normalize_literal_report_with_map(text)
    norm_report, norm_selected = _parse_report_text(
        normalized, dispatch_id, return_line=True)
    report = direct if direct is not None else norm_report
    if report is None:
        return None
    norm_lines = normalized.splitlines()
    if norm_selected is not None:
        block_end = norm_selected + 1
        while block_end < len(norm_lines) \
                and not _is_report_marker_line(norm_lines[block_end]):
            block_end += 1
        for i in range(norm_selected, block_end):
            line = norm_lines[i]
            field_match = _REPORT_FIELD_LINE_RE.match(line)
            if not field_match \
                    or field_match.group(1) not in ("unresolved", "decisions"):
                continue
            mm = re.search(
                r"\\n(?:(?!\\n).)*?\[pi-dispatch-report\]", line)
            if not mm or not re.search(r"id[:=]", line[mm.start():],
                                       re.IGNORECASE):
                continue
            if any(_REPORT_FIELD_LINE_RE.match(norm_lines[k])
                   for k in range(i + 1, block_end)):
                # A mixed literal marker + real field would promote the next
                # block's fields into this report.
                return None
    for key in ("unresolved", "decisions"):
        value = report.get(key)
        if isinstance(value, str):
            m = re.search(
                r"\\n(?:(?!\\n).){0,200}?\[pi-dispatch-report\]"
                r"(?=(?:(?!\\n).)*?id[:=])", value, re.IGNORECASE)
            if m:
                report[key] = value[:m.start()]
            elif re.search(
                    r"\\n(?:(?!\\n).)+\[pi-dispatch-report\]"
                    r"(?=(?:(?!\\n).)*?id[:=])", value, re.IGNORECASE):
                # A literal next block beyond the supported prefix would
                # otherwise promote its fields into this report.
                return None
    guard_lines = []
    _, direct_line = _parse_report_text(text, dispatch_id,
                                        return_line=True)
    if direct is not None and direct_line is not None:
        candidates = [i for i, (raw_idx, _start, _end)
                      in enumerate(line_map) if raw_idx == direct_line]
        if candidates:
            guard_lines.append(candidates[0])
    if norm_selected is not None:
        guard_lines.append(norm_selected)
    for guard_line in dict.fromkeys(guard_lines):
        if not (0 <= guard_line < len(line_map)):
            continue
        norm_lines = normalized.splitlines()
        if _selected_literal_block_has_other_id(
                text, norm_lines, line_map, guard_line, dispatch_id):
            return None
        has_prior_marker = any(
            _is_report_marker_candidate(line)
            for line in norm_lines[:guard_line])
        if not has_prior_marker and _preceding_literal_has_other_id(
                text, line_map, guard_line, dispatch_id):
            return None
    return report

def parse_goal_report(text, dispatch_id):
    """Parse a report from goal_complete toolResult text.

    Uses the structured block if present; otherwise treats the whole
    "Goal complete" summary as a status: done report, so a reply that
    ignored the block format is still collected.
    """
    report = parse_report(text, dispatch_id)
    if report:
        return report
    if "Goal complete" in text:
        tokens = re.findall(
            r"(?<![A-Za-z0-9_-])id[:=]([A-Za-z0-9_-]+)", text,
            re.IGNORECASE)
        if tokens and all(tok == dispatch_id for tok in tokens):
            return {"status": "done", "summary": text.strip()[:2000]}
    return None

GOAL_ID_RE = re.compile(r"<goal_id>\s*([0-9a-fA-F-]{36})\s*</goal_id>")


def goal_dispatch_map(msgs):
    """Build {dispatch_id: goal_id} from Goal mode injection messages."""
    out = {}
    for m in msgs:
        if m.get("role") != "user":
            continue
        txt = message_text(m)
        gid = GOAL_ID_RE.search(txt)
        did = re.search(r"\[pi-dispatch-report\] id[:=]([0-9a-f]{16})", txt)
        if gid and did:
            out[did.group(1)] = gid.group(1)
    return out


def active_goal_id(msgs):
    """Return the goal_id of an unfinished /goal, or None.

    Goals closed by goal_complete / goal_blocked are excluded;
    a goal in goal_wait still counts as unfinished.
    """
    started = []
    closed = set()
    for m in msgs:
        role = m.get("role")
        if role == "user":
            gid = GOAL_ID_RE.search(message_text(m))
            if gid and gid.group(1) not in started:
                started.append(gid.group(1))
        elif role == "assistant":
            for part in m.get("content") or []:
                if isinstance(part, dict) and part.get("type") == "toolCall" \
                        and part.get("name") in ("goal_complete", "goal_blocked"):
                    gid = (part.get("arguments") or {}).get("goal_id")
                    if gid:
                        closed.add(gid)
        elif role == "toolResult" and m.get("toolName") in ("goal_complete", "goal_blocked"):
            gid = (m.get("details") or {}).get("goal_id")
            if gid:
                closed.add(gid)
    active = [g for g in started if g not in closed]
    return active[-1] if active else None


def find_report(msgs, dispatch_id):
    """Find a report in the message list. Normal dispatches report in
    assistant text; /goal dispatches report in the goal_complete
    toolResult, so both are checked."""
    report = None
    goal_id = goal_dispatch_map(msgs).get(dispatch_id)
    for m in msgs:
        role = m.get("role")
        if role == "assistant":
            report = parse_report(message_text(m), dispatch_id) or report
            # A goal ending in goal_blocked is collected as blocked
            for part in m.get("content") or []:
                if not (isinstance(part, dict) and part.get("type") == "toolCall"):
                    continue
                args = part.get("arguments") or {}
                if goal_id and args.get("goal_id") != goal_id:
                    continue
                if part.get("name") == "goal_blocked":
                    report = {"status": "blocked",
                              "summary": json.dumps(args, ensure_ascii=False)[:2000]}
                elif part.get("name") == "goal_complete" and not report:
                    summary = str(args.get("summary") or "")
                    report = parse_report(summary, dispatch_id) or {
                        "status": "done", "summary": summary[:2000]}
        elif role == "toolResult":
            report = parse_goal_report(message_text(m), dispatch_id) or report
    return report


STEER_HEADER_RE = re.compile(r"\[pi-dispatch-steer\] id[:=]([A-Za-z0-9_-]+)")


def _steer_message_id(text):
    """Steer id for an actual steer message, using anchored lines only."""
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    if not lines:
        return None
    stripped = text.lstrip()
    if stripped.startswith("[pi-dispatch-steer]"):
        m = STEER_HEADER_RE.search(lines[0])
        return m.group(1) if m else None
    if stripped.startswith("[steer correction]") \
            and lines[-1].startswith("[pi-dispatch-steer]"):
        m = STEER_HEADER_RE.search(lines[-1])
        return m.group(1) if m else None
    return None


def _message_dispatch_identity(text):
    """Best-effort dispatch id carried by a user package message."""
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    if not lines:
        return None
    if lines[0].startswith("[pi-dispatch] "):
        m = re.search(r"(?:^|\s)id[:=]([A-Za-z0-9_-]+)", lines[0])
        return m.group(1) if m else None
    m = re.search(r"\(hash:([0-9a-f]{12})\)\s*$", text)
    if m:
        ident = _trailing_identity_id(text, m.group(1))
        return ident if ident else None
    return None


def find_steer_report(msgs, dispatch_id):
    """Recover a report filed under a steer id owned by this dispatch.

    A steer correction applies only to the latest dispatch before it. If a
    different dispatch package appears before the steer, the original
    dispatch must not claim that steer/report. Quoted steer markers in body
    text are not steer messages, and a reply is considered only before the
    next user turn. Returns (report, steer_id) or None.
    """
    idx = _dispatch_message_index(msgs, dispatch_id)
    if idx is None:
        return None
    owner = dispatch_id
    found = None
    for i in range(idx + 1, len(msgs)):
        m = msgs[i]
        if m.get("role") != "user":
            continue
        text = message_text(m)
        steer_id = _steer_message_id(text)
        if steer_id is not None:
            if owner != dispatch_id:
                continue
            for later in msgs[i + 1:]:
                if later.get("role") == "user":
                    break
                if later.get("role") in ("assistant", "toolResult"):
                    report = parse_report(message_text(later), steer_id)
                    if report:
                        found = (report, steer_id)
            continue
        other = _message_dispatch_identity(text)
        if other is not None:
            owner = other
    return found


def wait_for_reply(session, cwd, dispatch_id, wait_seconds):
    """For --wait: poll until a structured-block reply arrives; reply text or None."""
    deadline = time.time() + wait_seconds
    while time.time() < deadline:
        time.sleep(5)
        try:
            statuses = fetch_statuses()
            entry = statuses.get(session)
            if entry is not None and session_busy(entry):
                continue
            msgs = fetch_messages(session, cwd, limit=400)
            if find_report(msgs, dispatch_id):
                for msg in msgs:
                    if msg.get("role") not in ("assistant", "toolResult"):
                        continue
                    txt = message_text(msg)
                    if (parse_report(txt, dispatch_id)
                            or parse_goal_report(txt, dispatch_id)):
                        return txt
        except Exception:
            continue
    return None


def build_save_body(body, goal_path):
    """Build the normal-dispatch body that saves the goal package on the target machine."""
    return (
        f"Save the following content exactly as-is to {goal_path}. "
        "Do no other work.\n"
        f"After saving, verify that the sha256 (newlines normalized to LF) "
        f"equals {goal_file_sha256(body)} and report the line count and byte "
        "count. If it does not match, report status: blocked.\n"
        "----- BEGIN goal-package -----\n"
        + body.rstrip("\n") + "\n"
        "----- END goal-package -----\n"
        "Save only the content between BEGIN and END (not the marker lines).\n"
    )


# ---------------------------------------------------------------- abandonment
# A dispatch whose report never arrives (session stopped, turn ended without
# a report, send never delivered) would otherwise occupy its project's
# max_active slot forever and block every queued dispatch behind it.
# classify_dispatch settles such dispatches into the terminal "abandoned"
# state, but only when the evidence is conclusive.
GRACE_SECONDS = 1800          # grace before no-report / undelivered abandonment
QUEUED_WARN_SECONDS = 3600    # warn when a queued dispatch waits this long


def _dispatch_message_index(msgs, dispatch_id):
    """Index of the dispatch's user message, or None if not present."""
    pat = re.compile(rf"id[:=]{re.escape(dispatch_id)}")
    for i, m in enumerate(msgs):
        if m.get("role") == "user" and pat.search(message_text(m)):
            return i
    return None


def _is_goal_injection(msg, dispatch_id, goal_id):
    """True for a /goal auto-continuation injection of the same dispatch
    (not counted as a later user turn)."""
    if msg.get("role") != "user":
        return False
    txt = message_text(msg)
    gid = GOAL_ID_RE.search(txt)
    if not gid:
        return False
    if goal_id:
        return gid.group(1) == goal_id
    return dispatch_id in txt


def _is_steer_message(msg):
    """True for an actual steer correction message, not a quoted marker."""
    if msg.get("role") != "user":
        return False
    return _steer_message_id(message_text(msg)) is not None


def _session_idle(status_entry, status_absent=False):
    # A session absent from statuses is not loaded in pi-web and cannot be
    # running. That is different from failing to fetch statuses at all
    # (status_absent=False with no entry), which must not settle anything.
    if status_absent:
        return True
    if not isinstance(status_entry, dict):
        return False
    if status_entry.get("isStreaming"):
        return False
    activity = status_entry.get("activity")
    if activity is None:
        return True
    if not isinstance(activity, dict):
        return False
    phase = activity.get("phase")
    return phase in (None, "idle") and (
        phase is None or isinstance(phase, str))


def _idle_guards_ok(status_entry, status_absent=False):
    """Safety conditions for no-report / undelivered abandonment."""
    if status_absent:
        return True
    if not _session_idle(status_entry):
        return False
    if status_entry.get("isCompacting") or status_entry.get("isBashRunning"):
        return False
    if status_entry.get("pendingMessageCount"):
        return False
    if status_entry.get("queuedMessages"):
        return False
    return True


def _find_refused_result(node):
    """Find an apply response with results[0].status == "refused" in a
    recorded ledger detail (retroactive detection for legacy unknowns)."""
    if isinstance(node, dict):
        results = node.get("results")
        if isinstance(results, list) and results \
                and isinstance(results[0], dict) \
                and results[0].get("status") == "refused":
            return node
        for v in node.values():
            found = _find_refused_result(v)
            if found is not None:
                return found
    elif isinstance(node, list):
        for v in node:
            found = _find_refused_result(v)
            if found is not None:
                return found
    return None


def classify_dispatch(st, msgs, status_entry, now, queue_file_exists=None,
                      status_absent=False):
    """Pure decision function: may this dispatch be abandoned?

    Returns {"action": "abandoned"|"warn"|"keep",
             "reason_code": str|None, "evidence": dict, "note": str}.
    The caller checks for a structured report first (replied wins).
    """
    did = st["dispatch_id"]
    state = st.get("state")
    entry_dict = status_entry if isinstance(status_entry, dict) else {}
    activity = entry_dict.get("activity")
    phase = activity.get("phase") if isinstance(activity, dict) else None
    evidence = {
        "phase": phase,
        "is_streaming": bool(entry_dict.get("isStreaming"))
                        if status_entry else None,
        "last_activity_at": entry_dict.get("lastActivityAt")
                            if status_entry else None,
        "status_absent": status_absent,
    }

    def keep(note):
        return {"action": "keep", "reason_code": None,
                "evidence": evidence, "note": note}

    def warn(note):
        return {"action": "warn", "reason_code": None,
                "evidence": evidence, "note": note}

    def abandoned(reason_code, note):
        return {"action": "abandoned", "reason_code": reason_code,
                "evidence": evidence, "note": note}

    def usable_ts(value):
        return value is not None and math.isfinite(value) \
            and value <= now + GRACE_SECONDS

    # A queued dispatch without a queue file was invalidated or cleaned up
    if state == "queued":
        if queue_file_exists is False:
            evidence["queue_file_exists"] = False
            evidence["queued_at"] = st.get("state_ts")
            if st.get("state_ts") is not None:
                evidence["queued_age_seconds"] = int(now - st["state_ts"])
            return abandoned("queue-lost", "queue file is gone; abandoning")
        return keep("queued")

    if state not in ("sent", "unknown"):
        return keep("state not subject to abandonment")

    idx = _dispatch_message_index(msgs, did)
    evidence["dispatch_message_index"] = idx
    if idx is not None:
        evidence["dispatch_entry_id"] = msgs[idx].get("entryId")
        evidence["dispatch_timestamp"] = msgs[idx].get("timestamp")

    # unknown and the id is nowhere in the session: undelivered check
    if state == "unknown" and idx is None:
        refused = _find_refused_result(st.get("detail"))
        if refused is not None:
            evidence["apply_response"] = refused
            return abandoned("refused",
                             "apply was refused; non-delivery confirmed")
        if not _idle_guards_ok(status_entry, status_absent):
            return keep("session not idle; undelivered check deferred")
        state_ts = st.get("state_ts")
        if not usable_ts(state_ts):
            return warn("unknown record time is unreadable; not abandoning")
        evidence["unknown_age_seconds"] = int(now - state_ts)
        if now - state_ts >= GRACE_SECONDS:
            return abandoned("undelivered",
                             "dispatch never reached the session and grace elapsed; abandoning")
        return warn(f"unknown unconfirmed, in grace period ({fmt_age(now - state_ts)})")

    if idx is None:
        # The dispatch message is no longer in the session history. Do not
        # warn forever: settle it after the grace period, measured from the
        # latest available evidence (last activity or the sent record time).
        evidence["active_goal_id"] = active_goal_id(msgs)
        if not _idle_guards_ok(status_entry, status_absent):
            return keep("awaiting reply (session not idle)")
        if active_goal_id(msgs) is not None:
            return keep("unfinished /goal in session; not abandoning")
        candidates = [parse_ts(status_entry.get("lastActivityAt"))
                      if isinstance(status_entry, dict) else None,
                      st.get("state_ts")]
        times = [t for t in candidates if usable_ts(t)]
        if not times:
            return warn("dispatch message not found; no time evidence; not abandoning")
        last_activity = max(times)
        evidence["idle_seconds"] = int(now - last_activity)
        if now - last_activity >= GRACE_SECONDS:
            return abandoned("no-report",
                             "dispatch message not found in session and grace elapsed; abandoning")
        return warn(f"dispatch message not found, in grace period "
                    f"(idle {fmt_age(now - last_activity)})")

    goal_id = goal_dispatch_map(msgs).get(did)
    later_user = any(
        m.get("role") == "user" and not _is_goal_injection(m, did, goal_id)
        and not _is_steer_message(m)
        for m in msgs[idx + 1:])
    tail_idx = next(
        (i for i in range(len(msgs) - 1, idx, -1)
         if msgs[i].get("role") == "assistant"),
        None)
    tail_assistant = msgs[tail_idx] if tail_idx is not None else None
    non_steer_user_after_tail = tail_idx is not None and any(
        m.get("role") == "user" and not _is_steer_message(m)
        for m in msgs[tail_idx + 1:])
    substantive_after_tail = [
        m for m in (msgs[tail_idx + 1:] if tail_idx is not None else [])
        if m.get("role") == "user" and not _is_steer_message(m)
        and not _is_goal_injection(m, did, goal_id)]
    user_after_tail = bool(substantive_after_tail)
    evidence["later_user_turn"] = later_user
    evidence["user_after_tail"] = user_after_tail
    evidence["active_goal_id"] = active_goal_id(msgs)
    evidence["tail_stop_reason"] = tail_assistant.get("stopReason") \
        if tail_assistant else None
    evidence["tail_stopped_by"] = tail_assistant.get("stoppedBy") \
        if tail_assistant else None
    evidence["tail_entry_id"] = tail_assistant.get("entryId") \
        if tail_assistant else None
    evidence["tail_timestamp"] = tail_assistant.get("timestamp") \
        if tail_assistant else None

    # Strict segment rule: the dispatch is the last user turn, no user
    # message (including a goal continuation) follows the tail, the tail
    # assistant message was aborted, and the session has nothing pending
    if (not later_user and not non_steer_user_after_tail
            and tail_assistant is not None
            and tail_assistant.get("stopReason") == "aborted"
            and _idle_guards_ok(status_entry, status_absent)):
        return abandoned("aborted", "session was stopped (aborted); abandoning")

    # Turn ended without a report (including abandonment after an abort
    # followed by later turns): abandon only after the grace period
    if not _idle_guards_ok(status_entry, status_absent):
        return keep("awaiting reply (session not idle)")
    if active_goal_id(msgs) is not None:
        return keep("unfinished /goal in session; not abandoning")
    if any(not usable_ts(parse_ts(m.get("timestamp")))
           for m in substantive_after_tail):
        return warn("user message after tail has no usable timestamp; "
                    "not abandoning yet")
    candidates = [parse_ts(status_entry.get("lastActivityAt"))
                  if isinstance(status_entry, dict) else None,
                  parse_ts(msgs[idx].get("timestamp")),
                  parse_ts(tail_assistant.get("timestamp"))
                  if tail_assistant else None,
                  st.get("state_ts")]
    candidates.extend(parse_ts(m.get("timestamp"))
                      for m in substantive_after_tail)
    times = [t for t in candidates if usable_ts(t)]
    if not times:
        return warn("last activity time unknown; not abandoning")
    last_activity = max(times)
    evidence["idle_seconds"] = int(now - last_activity)
    if now - last_activity >= GRACE_SECONDS:
        return abandoned("no-report",
                         "turn ended without a report and grace elapsed; abandoning")
    return warn(f"ended without report, in grace period (idle {fmt_age(now - last_activity)})")


def _ledger_state(dispatch_id, default):
    """Current ledger state, used when a conditional transition loses a race."""
    return derive_states(read_ledger()).get(dispatch_id, {}).get("state", default)


def reconcile_dispatch(st, proj, detected_by, now=None, msgs=None,
                       status_entry=None, statuses=None,
                       refetch_statuses=True, allow_abandonment=True):
    """Collect the report / settle one dispatch and advance the ledger.

    Returns (state, note). Callers isolate exceptions per dispatch.
    """
    now = time.time() if now is None else now
    did = st["dispatch_id"]
    session = st.get("session") or proj.get("session")
    cur = st["state"]
    notes = []

    if cur == "queued":
        qfile = queue_dir() / f"{did}.json"
        failed_file = qfile.with_name(qfile.name + ".failed")
        for _ in range(3):
            if failed_file.exists():
                return cur, "queue file is quarantined after apply; not abandoning"
            if qfile.exists():
                return cur, "queued"
        if failed_file.exists():
            return cur, "queue file is quarantined after apply; not abandoning"
        decision = classify_dispatch(st, [], None, now,
                                     queue_file_exists=False)
        if decision["action"] == "abandoned":
            if append_ledger_if_current(
                    did, st["project"], session, "abandoned",
                    {"reason_code": decision["reason_code"],
                     "evidence": decision["evidence"],
                     "detected_by": detected_by},
                    expected_states=("queued",)):
                return "abandoned", decision["note"]
            return _ledger_state(did, cur), "already settled by another run"
        return cur, decision["note"]

    if msgs is None:
        msgs = fetch_messages_for_dispatch(session, proj["cwd"], did)
    status_absent = False
    if statuses is None and refetch_statuses:
        try:
            statuses = fetch_statuses()
        except Exception:
            statuses = None  # fetch failure is not "absent"; settle nothing
    if statuses is not None:
        if status_entry is None:
            status_entry = statuses.get(session)
        status_absent = session not in statuses

    if cur == "unknown":
        # Confirm unknown->sent only when the id appears in a dispatch user
        # message or in a structured report. An incidental mention in other
        # text must not strand the dispatch in sent without its user message.
        user_has_id = any(
            m.get("role") == "user"
            and re.search(rf"id[:=]{re.escape(did)}", message_text(m))
            for m in msgs)
        if st.get("mode") == "steer":
            # A steer has no report contract. If the message is present it
            # reached the session and is terminal (no slot); otherwise fall
            # through to the normal undelivered grace path.
            if user_has_id:
                if append_ledger_if_current(
                        did, st["project"], session, "steered",
                        {"confirmed_by": detected_by},
                        expected_states=("unknown",)):
                    return "steered", "settled unknown->steered"
                return _ledger_state(did, cur), "already settled by another run"
            decision = classify_dispatch(
                st, msgs, status_entry, now, status_absent=status_absent)
            if decision["action"] == "abandoned":
                if not allow_abandonment \
                        and decision["reason_code"] != "refused":
                    return cur, decision["note"]
                if append_ledger_if_current(
                        did, st["project"], session, "abandoned",
                        {"reason_code": decision["reason_code"],
                         "evidence": decision["evidence"],
                         "detected_by": detected_by},
                        expected_states=("unknown",)):
                    return "abandoned", decision["note"]
                return _ledger_state(did, cur), "already settled by another run"
            return cur, decision["note"]
        if user_has_id or find_report(msgs, did):
            if append_ledger_if_current(
                    did, st["project"], session, "sent",
                    {"confirmed_by": detected_by},
                    expected_states=("unknown",)):
                cur = "sent"
                st = dict(st, state="sent")
                notes.append("settled unknown->sent")
            else:
                return (_ledger_state(did, cur),
                        "already settled by another run")
        else:
            decision = classify_dispatch(
                st, msgs, status_entry, now, status_absent=status_absent)
            if decision["action"] == "abandoned":
                if not allow_abandonment \
                        and decision["reason_code"] != "refused":
                    return cur, decision["note"]
                if append_ledger_if_current(
                        did, st["project"], session, "abandoned",
                        {"reason_code": decision["reason_code"],
                         "evidence": decision["evidence"],
                         "detected_by": detected_by},
                        expected_states=("unknown",)):
                    return "abandoned", decision["note"]
                return _ledger_state(did, cur), "already settled by another run"
            return cur, decision["note"]

    report = find_report(msgs, did)
    via_steer_id = None
    if not report:
        steer_found = find_steer_report(msgs, did)
        if steer_found:
            report, via_steer_id = steer_found
    if report:
        detail = {"report": report}
        if via_steer_id:
            detail["via_steer_id"] = via_steer_id
        if not append_ledger_if_current(
                did, st["project"], session, "replied",
                detail,
                expected_states=("sent", "unknown")):
            return _ledger_state(did, cur), "already settled by another run"
        cur = "replied"
        notes.append(f"status={report.get('status')} "
                     f"decisions={report.get('decisions')}")
        if report.get("status") == "blocked":
            if not append_ledger_if_current(
                    did, st["project"], session, "blocked",
                    detail,
                    expected_states=("replied",)):
                return _ledger_state(did, cur), "already settled by another run"
            cur = "blocked"
        return cur, " ".join(notes)

    decision = classify_dispatch(st, msgs, status_entry, now,
                                 status_absent=status_absent)
    if decision["action"] == "abandoned":
        if not allow_abandonment:
            return cur, decision["note"]
        if append_ledger_if_current(
                did, st["project"], session, "abandoned",
                {"reason_code": decision["reason_code"],
                 "evidence": decision["evidence"],
                 "detected_by": detected_by},
                expected_states=("sent", "unknown")):
            notes.append(decision["note"])
            return "abandoned", " ".join(notes)
        return _ledger_state(did, cur), "already settled by another run"
    notes.append(decision["note"])
    return cur, " ".join(notes)


def reconcile_project_blockers(registry, project_key, detected_by):
    """Settle the sent/unknown dispatches occupying a project's slot.

    Called by flush/send only when idle yet blocked by max_active.
    Returns [(dispatch_id, state, note), ...].
    """
    proj = get_project(registry, project_key)
    states = derive_states(read_ledger())
    try:
        statuses = fetch_statuses()
    except Exception:
        statuses = None
    results = []
    for st in states.values():
        if st.get("project") != project_key \
                or st.get("state") not in ("sent", "unknown"):
            continue
        try:
            state, note = reconcile_dispatch(
                st, proj, detected_by, statuses=statuses,
                refetch_statuses=False,
                allow_abandonment=statuses is not None)
        except Exception as e:
            state, note = st["state"], f"settle failed ({type(e).__name__}: {e})"
        results.append((st["dispatch_id"], state, note))
    return results



# ---------------------------------------------------------------- subcommands
_send_lock_state = threading.local()


@contextlib.contextmanager
def _send_lock(nonblocking=False):
    depth = getattr(_send_lock_state, "depth", 0)
    if depth:
        cur = getattr(_send_lock_state, "lf", None)
        if cur is None:
            # Intentionally suspended (e.g. --wait): a nested command must
            # acquire a real temporary lock rather than believing it is held.
            lf = _acquire_lock_file(locks_dir() / "send.lock",
                                    nonblocking=nonblocking)
            try:
                yield
            finally:
                try:
                    _verify_lock_identity(lf, locks_dir() / "send.lock")
                except LockPathError as e:
                    print(f"warning: {e} (completed operation is kept)",
                          file=sys.stderr)
                try:
                    fcntl.flock(lf, fcntl.LOCK_UN)
                finally:
                    lf.close()
            return
        try:
            _verify_lock_identity(cur, locks_dir() / "send.lock")
        except LockPathError:
            try:
                fcntl.flock(cur, fcntl.LOCK_UN)
            except Exception:
                pass
            try:
                cur.close()
            except Exception:
                pass
            _send_lock_state.lf = None
            _send_lock_state.depth = 0
            raise
        _send_lock_state.depth = depth + 1
        try:
            yield
        finally:
            _send_lock_state.depth = depth
        return
    _ensure_dirs()
    lf = _acquire_lock_file(locks_dir() / "send.lock",
                            nonblocking=nonblocking)
    _send_lock_state.depth = 1
    _send_lock_state.lf = lf
    try:
        yield
    finally:
        cur = getattr(_send_lock_state, "lf", None)
        if cur is not None:
            try:
                _verify_lock_identity(cur, locks_dir() / "send.lock")
            except LockPathError as e:
                print(f"warning: {e} (completed operation is kept)",
                      file=sys.stderr)
            try:
                fcntl.flock(cur, fcntl.LOCK_UN)
            except OSError as e:
                print(f"warning: could not unlock send lock: {e}",
                      file=sys.stderr)
            try:
                cur.close()
            except OSError as e:
                print(f"warning: could not close send lock: {e}",
                      file=sys.stderr)
        _send_lock_state.lf = None
        _send_lock_state.depth = 0


@contextlib.contextmanager
def _send_lock_suspended():
    lf = getattr(_send_lock_state, "lf", None)
    if lf is None:
        # Already suspended (or no lock): preserve the outer depth so the
        # outer suspension can reacquire consistently.
        yield
        return
    fcntl.flock(lf, fcntl.LOCK_UN)
    lf.close()
    _send_lock_state.lf = None
    try:
        yield
    finally:
        parent_exception = sys.exc_info()[0] is not None
        try:
            _ensure_dirs()
            newlf = _acquire_lock_file(locks_dir() / "send.lock")
            _send_lock_state.lf = newlf
        except Exception as e:
            _send_lock_state.lf = None
            _send_lock_state.depth = 0
            if parent_exception:
                print(f"warning: could not reacquire send lock: {e}",
                      file=sys.stderr)
            else:
                raise


def cmd_send(args):
    if getattr(args, "dry_run", False):
        return _cmd_send_locked(args)
    with _send_lock():
        return _cmd_send_locked(args)


def _cmd_send_locked(args):
    if any(c.isspace() for c in args.project):
        raise ValidationError("project must not contain whitespace")
    for label, value in (("project", args.project),
                         ("--base", args.base or ""),
                         ("--type", args.type or "")):
        if any(c.isspace() for c in value):
            raise ValidationError(f"{label} must not contain whitespace")
        if "hash:" in value:
            raise ValidationError(f"{label} must not contain 'hash:'")
    if getattr(args, "wait", 0) < 0:
        raise ValidationError("--wait must be non-negative")
    if getattr(args, "save_wait", 600) < 0:
        raise ValidationError("--save-wait must be non-negative")
    registry = load_registry()
    proj = get_project(registry, args.project)
    if not isinstance(proj, dict):
        raise ConfigError("project config is malformed")
    if proj.get("session"):
        runtime_error = _project_runtime_error(proj)
        if runtime_error:
            raise ConfigError(runtime_error)
    steer = getattr(args, "steer", False)
    save_first = getattr(args, "save_first", False)
    put_first = getattr(args, "put_first", False)
    put_specs = list(getattr(args, "put_file", None) or [])
    put_overwrite = getattr(args, "put_overwrite", False)
    if put_first:
        if not args.goal:
            raise ValidationError("--put-first must be combined with --goal")
        if save_first or steer:
            raise ValidationError(
                "--put-first cannot be combined with --save-first / --steer")
    elif put_specs or put_overwrite:
        raise ValidationError(
            "--put-file / --put-overwrite require --put-first")
    if steer and (args.goal or save_first
                  or getattr(args, "wait", 0)):
        raise ValidationError("--steer cannot be combined with --goal / --save-first / --wait")
    if save_first and not args.goal:
        raise ValidationError("--save-first must be combined with --goal")
    try:
        body_bytes = Path(args.body_file).read_bytes()
    except OSError as e:
        raise ValidationError(f"could not read --body-file: {e}") from e
    try:
        body_decoded = body_bytes.decode("utf-8")
    except UnicodeDecodeError as e:
        raise ValidationError(f"--body-file is not valid UTF-8: {e}") from e
    body = (body_decoded if put_first
            else body_decoded.replace("\r\n", "\n").replace("\r", "\n"))
    validate_body(body, args.type, proj.get("allowed_types", []))
    if args.goal:
        validate_goal_path(args.goal_path)
        if put_first:
            validate_put_target(args.goal_path)
    elif body.lstrip().startswith("/goal"):
        # A normal package puts the body first, so a body starting with
        # /goal would fire the pi-goal extension unintentionally.
        raise ValidationError(
            "body starts with /goal; a normal dispatch puts the body first "
            "and would fire the goal extension. Use --goal --goal-path <path>")

    put_entries = []
    put_manifest_path = ""
    put_manifest_bytes = b""
    put_placed_targets = []
    if put_first:
        manifest_path = args.goal_path + ".manifest.json"
        validate_put_target(manifest_path)
        seen_targets = {put_target_key(args.goal_path)}
        put_entries.append((args.goal_path, body_bytes,
                            hashlib.sha256(body_bytes).hexdigest()))
        for spec in put_specs:
            local, target = _parse_put_file_spec(spec)
            validate_put_target(target)
            target_key = put_target_key(target)
            if target_key in seen_targets:
                raise ValidationError(f"duplicate put target: {target!r}")
            data = _read_local_text_bytes(local, label="--put-file")
            sha = hashlib.sha256(data).hexdigest()
            seen_targets.add(target_key)
            put_entries.append((target, data, sha))
        if put_target_key(manifest_path) in seen_targets:
            raise ValidationError(f"duplicate put target: {manifest_path!r}")
        put_manifest_path = manifest_path
        manifest_obj = {"files": [
            {"path": target, "sha256": sha, "bytes": len(data)}
            for target, data, sha in put_entries]}
        put_manifest_bytes = (json.dumps(manifest_obj, ensure_ascii=False,
                                         indent=2) + "\n").encode("utf-8")
        put_placed_targets = ([target for target, _, _ in put_entries]
                              + [manifest_path])
        all_for_hash = ([(target, sha) for target, _, sha in put_entries]
                        + [(manifest_path,
                            hashlib.sha256(put_manifest_bytes).hexdigest())])
        hash_body = (body + "\n--put-first--\n"
                     + "\n".join(f"{t}\n{s}" for t, s in all_for_hash))
    else:
        hash_body = body + "\n--goal--\n" + args.goal_path if args.goal else body
    content_hash = compute_content_hash(args.project, args.base, hash_body)
    def ledger_gate():
        try:
            _, errors = read_ledger_with_errors()
        except LedgerReadError as e:
            if args.dry_run:
                print(f"DRY-RUN ERROR: ledger has read errors; preflight "
                      f"result would be unreliable: {e}", file=sys.stderr)
            else:
                print(f"SEND ERROR: ledger has read errors; refusing to "
                      f"send: {e}", file=sys.stderr)
            return False
        if errors:
            if args.dry_run:
                print("DRY-RUN ERROR: ledger has read errors; preflight "
                      "result would be unreliable", file=sys.stderr)
            else:
                print("SEND ERROR: ledger has read errors; refusing to send "
                      "until the ledger is repaired", file=sys.stderr)
            return False
        return True

    try:
        send_history_snapshot = ledger_snapshot()
    except LedgerReadError:
        send_history_snapshot = None
    try:
        gate_had_history = ledger_file_has_content()
    except LedgerReadError:
        gate_had_history = True
    if not ledger_gate():
        return 1
    if gate_had_history and send_history_snapshot is None:
        print("SEND ERROR: ledger history disappeared or became unreadable "
              "before send; refusing to apply", file=sys.stderr)
        return 1
    send_started_with_history = (gate_had_history
                                 or send_history_snapshot is not None)
    states = derive_states(read_ledger())
    send_mode = "steer" if steer else ("goal" if args.goal else "normal")
    hash_marker = f"hash:{content_hash[:12]}"

    def session_hash_match(m):
        if m.get("role") != "user":
            return False
        txt = message_text(m)
        if hash_marker not in txt:
            return False
        return _is_steer_message(m) if steer else not _is_steer_message(m)

    # Idempotency (ledger): do not resend identical unfinished content.
    # If the duplicate is sent/unknown but may already be finished,
    # settle it first; a freed slot allows the resend.
    dup = find_duplicate(states, content_hash, send_mode)
    if dup and dup.get("state") in ("sent", "unknown") and not args.dry_run:
        try:
            statuses = fetch_statuses()
            dup_session = dup.get("session") or proj.get("session")
            entry = statuses.get(dup_session)
            if dup_session not in statuses or _session_idle(entry):
                reconcile_project_blockers(registry, args.project, "send")
        except Exception:
            pass
        states = derive_states(read_ledger())
        dup = find_duplicate(states, content_hash, send_mode)
    if dup:
        print(f"DUPLICATE: identical to existing dispatch {dup['dispatch_id']} "
              f"(state={dup['state']}); not sending")
        return 0

    # --save-first: complete the save dispatch before sending /goal.
    # If saving is queued, fails, or is unfinished, /goal is not sent;
    # rerunning resumes (an already-saved package passes via duplicate
    # detection).
    if getattr(args, "save_first", False) and not args.dry_run:
        save_body = build_save_body(body, args.goal_path)
        _ensure_dirs()
        save_file = packages_dir() / f"save-{content_hash[:12]}.md"
        _atomic_write_text(save_file, save_body)
        import argparse as _ap
        save_args = _ap.Namespace(
            project=args.project, type=args.type, base=args.base,
            body_file=str(save_file), wait=getattr(args, "save_wait", 600),
            dry_run=False, goal=False, goal_path="", save_first=False, steer=False,
            save_wait=getattr(args, "save_wait", 600))
        rc = cmd_send(save_args)
        if rc != 0:
            print(f"ABORT: save dispatch did not complete; /goal not sent (rc={rc})",
                  file=sys.stderr)
            return rc
        collect_rc = cmd_collect(_ap.Namespace())
        if collect_rc != 0:
            abort = False
            try:
                _, collect_ledger_errors = read_ledger_with_errors()
                abort = bool(collect_ledger_errors)
            except LedgerReadError:
                abort = True
            if abort:
                print(f"ABORT: collect reported ledger errors (rc={collect_rc}); "
                      "/goal not sent", file=sys.stderr)
                return collect_rc
        save_hash = compute_content_hash(args.project, args.base, save_body)
        save_state = next((st for st in derive_states(read_ledger()).values()
                           if st.get("content_hash") == save_hash), None)
        if not save_state or save_state.get("state") != "replied" \
                or (save_state.get("report") or {}).get("status") != "done":
            print("ABORT: could not confirm the save report; /goal not sent. "
                  "Run collect and retry", file=sys.stderr)
            return 2
        print(f"SAVED: confirmed save to {args.goal_path}")
        states = derive_states(read_ledger())
        dup = find_duplicate(states, content_hash, send_mode)
        if dup:
            print(f"DUPLICATE: identical to existing dispatch "
                  f"{dup['dispatch_id']} (state={dup['state']}); not sending")
            return 0

    dispatch_id = uuid.uuid4().hex[:16]
    extra = {"mode": "goal", "goal_path": args.goal_path} if args.goal else {}
    if put_first:
        extra = {"mode": "goal", "goal_path": args.goal_path,
                 "manifest_path": put_manifest_path,
                 "placed_targets": list(put_placed_targets)}
    if steer:
        extra = {"mode": "steer"}
        package_text = build_steer_message(dispatch_id, args.project,
                                           content_hash, body)
    elif args.goal:
        if put_first:
            package_text = build_goal_put_first_message(
                dispatch_id, args.goal_path, put_manifest_path, content_hash)
        else:
            package_text = build_goal_message(dispatch_id, args.goal_path, content_hash, body)
    else:
        package_text = build_package(dispatch_id, args.type, args.project,
                                     args.base, content_hash, body)

    put_first_placed = False

    def ensure_put_first_placed():
        nonlocal put_first_placed
        if not put_first or args.dry_run or put_first_placed:
            return True
        try:
            conflict = put_first_conflict(
                derive_states(read_ledger()), put_placed_targets)
        except LedgerReadError as e:
            print(f"ERROR: put-first conflict check failed: {e}",
                  file=sys.stderr)
            return False
        if conflict:
            conflict_did, conflict_target = conflict
            print(f"ERROR: put-first target {conflict_target} is in use by "
                  f"unfinished dispatch {conflict_did}; wait for it to "
                  "finish before placing files", file=sys.stderr)
            return False
        try:
            place_put_first_files(put_entries, put_manifest_path,
                                  put_manifest_bytes, put_overwrite)
        except PlacementError as e:
            print(f"ERROR: put-first placement failed: {e}", file=sys.stderr)
            return False
        put_first_placed = True
        return True

    if args.dry_run:
        print(f"DRY-RUN project={args.project} session={proj.get('session')} "
              f"dispatch_id={dispatch_id} hash={content_hash[:12]}")
        try:
            outcome, reason = preflight(args.project, proj, states, steer=steer)
            print(f"preflight: {outcome} {reason}")
            # Also show the existing-message idempotency check
            if proj.get("session"):
                msgs = fetch_messages(proj["session"], proj["cwd"], limit=400)
                hit = any(session_hash_match(m) for m in msgs)
                print(f"session-message hash check: {'duplicate found' if hit else 'no duplicate'}")
        except Exception as e:
            print(f"preflight: unreachable ({e})")
        if put_first:
            try:
                conflict = put_first_conflict(
                    derive_states(read_ledger()), put_placed_targets)
            except LedgerReadError as e:
                print(f"ERROR: put-first conflict check failed: {e}",
                      file=sys.stderr)
                return 3
            if conflict:
                conflict_did, conflict_target = conflict
                print(f"ERROR: put-first target {conflict_target} is in use "
                      f"by unfinished dispatch {conflict_did}; wait for it "
                      "to finish before placing files", file=sys.stderr)
                return 3
            try:
                validate_put_first_preview(
                    put_entries, put_manifest_path, put_manifest_bytes,
                    put_overwrite)
            except PlacementError as e:
                print(f"ERROR: put-first placement failed: {e}",
                      file=sys.stderr)
                return 3
            print("put-first: targets verified (no files placed)")
        print("--- package head ---")
        print("\n".join(package_text.splitlines()[:6]))
        return 0

    if not proj.get("session"):
        raise ConfigError(
            f"project {args.project} has no registered session; "
            "create one with register-session")
    runtime_error = _project_runtime_error(proj)
    if runtime_error:
        raise ConfigError(runtime_error)

    # Idempotency (existing session messages): hash marker already present.
    # Only the tail is fetched; the ledger duplicate check stays primary and
    # the in-session marker search is a fallback, so a marker older than the
    # tail may be missed.
    try:
        msgs = fetch_messages(proj["session"], proj["cwd"], limit=400)
        if not isinstance(msgs, list):
            raise ValueError("messages response is not a list")
    except Exception as e:
        if steer:
            try:
                outcome, reason = preflight(args.project, proj, states,
                                            steer=True)
            except Exception as pe:
                print(f"ERROR: pi-web unreachable: {pe}; steer not sent "
                      "(not queued)", file=sys.stderr)
                return 7
            if outcome in ("missing", "model-mismatch", "cwd-mismatch"):
                suffix = ("not recreated automatically"
                          if outcome == "missing" else "nothing was sent")
                print(f"ERROR: {reason} (project {args.project}, "
                      f"session={proj['session']}); {suffix}",
                      file=sys.stderr)
                return 3
            print(f"ERROR: could not verify session messages for steer: "
                  f"{type(e).__name__}: {e}; steer not sent (not queued)",
                  file=sys.stderr)
            return 7
        try:
            outcome, reason = preflight(args.project, proj, states)
        except Exception:
            outcome, reason = None, None
        if outcome in ("missing", "model-mismatch", "cwd-mismatch"):
            suffix = ("not recreated automatically"
                      if outcome == "missing" else "nothing was sent")
            print(f"ERROR: {reason} (project {args.project}, "
                  f"session={proj['session']}); {suffix}", file=sys.stderr)
            return 3
        if not ledger_gate():
            return 1
        if not ensure_put_first_placed():
            return 3
        queue_package(dispatch_id, args.project, proj, args.type, args.base,
                      content_hash, package_text,
                      f"could not verify session messages: {e}", extra,
                      require_history=send_started_with_history,
                      history_snapshot=send_history_snapshot)
        print(f"QUEUED: dispatch {dispatch_id} queued "
              "(could not verify session messages)")
        return 4
    if any(session_hash_match(m) for m in msgs):
        if steer:
            # A steer message already in the session is never injected again,
            # even if the ledger has no matching record (ledger-loss barrier).
            print(f"DUPLICATE: a steer package with the same hash is already "
                  f"in the session (hash={content_hash[:12]})")
            return 0
        # Same content in an abandoned/cancelled dispatch of this mode may be
        # resent. Keep the session check when the ledger has no record of the
        # hash (e.g. ledger loss) or the matching dispatch is not in a
        # resendable state.
        same_hash = [s for s in states.values()
                     if s.get("content_hash") == content_hash
                     and _dispatch_mode(s) == send_mode]
        resendable = bool(same_hash) and all(
            s.get("state") in ("abandoned", "cancelled")
            for s in same_hash)
        if not resendable:
            print(f"DUPLICATE: a package with the same hash is already in the session"
                  f" (hash={content_hash[:12]})")
            return 0

    # Never stack a new /goal on a session with an unfinished one
    if args.goal:
        active = active_goal_id(msgs)
        if active:
            print(f"ERROR: destination session has an unfinished /goal "
                  f"(goal_id={active}); wait for it to finish or be cleared, "
                  "then retry", file=sys.stderr)
            return 3

    if steer:
        # Correction: bypass only busy/max_active, never missing session or
        # model mismatch, then steer immediately.
        try:
            outcome, reason = preflight(args.project, proj, states, steer=True)
        except Exception as e:
            print(f"ERROR: pi-web unreachable: {e}; steer not sent (not queued)",
                  file=sys.stderr)
            return 7
        if outcome in ("missing", "model-mismatch", "cwd-mismatch"):
            suffix = "not recreated automatically" if outcome == "missing" else "nothing was sent"
            print(f"ERROR: {reason} (project {args.project}, "
                  f"session={proj['session']}); {suffix}", file=sys.stderr)
            return 3
        try:
            fetch_messages(proj["session"], proj["cwd"], limit=1)
        except urllib.error.HTTPError as e:
            if e.code == 404:
                print(f"ERROR: could not fetch session messages at registry "
                      f"cwd {proj['cwd']} (404); the actual session cwd may "
                      "differ from the registry cwd; fix the registry before "
                      "retrying", file=sys.stderr)
                return 3
        except Exception:
            # 404 stops a steer; other errors in this extra check do not
            # block it (preflight already handled unreachable cases).
            pass
        if not ledger_gate():
            return 1
        result = deliver(dispatch_id, args.project, proj, args.type, args.base,
                         content_hash, package_text, extra,
                         streaming_behavior="steer", event="steered",
                         require_history=send_started_with_history,
                      history_snapshot=send_history_snapshot,
                      detected_by="send")
        if result == "record-failed-refused":
            msg = (f"ERROR: steer dispatch {dispatch_id} was refused but the "
                   "terminal state could not be recorded in the ledger; not "
                   "reported as steered")
            print(msg, file=sys.stderr)
            return 5
        if result in ("record-failed", "record-failed-applied",
                      "record-failed-unknown"):
            print(f"ERROR: steer dispatch {dispatch_id} was applied but could "
                  "not be recorded in the ledger; not reported as steered",
                  file=sys.stderr)
            return 5
        if result == "refused":
            print(f"REFUSED: steer dispatch {dispatch_id} was refused by "
                  "pi-web; non-delivery is confirmed. Restore or replace the "
                  "session before resending", file=sys.stderr)
            return 3
        if result == "unknown":
            print(f"UNKNOWN: could not confirm steer dispatch {dispatch_id}; "
                  "not resent. Settle it with collect", file=sys.stderr)
            return 5
        print(f"STEERED: dispatch {dispatch_id} (project={args.project}, "
              f"session={proj['session']}, hash={content_hash[:12]})")
        return 0

    try:
        outcome, reason = preflight(args.project, proj, states)
    except Exception as e:
        # Unreachable: do not send; leave it in the queue
        if not ledger_gate():
            return 1
        if not ensure_put_first_placed():
            return 3
        queue_package(dispatch_id, args.project, proj, args.type, args.base,
                      content_hash, package_text, f"pi-web unreachable: {e}",
                      extra, require_history=send_started_with_history,
                      history_snapshot=send_history_snapshot)
        print(f"QUEUED: dispatch {dispatch_id} queued (pi-web unreachable)")
        return 4
    if outcome in ("missing", "model-mismatch", "cwd-mismatch"):
        suffix = "not recreated automatically" if outcome == "missing" else "nothing was sent"
        print(f"ERROR: {reason} (project {args.project}, session={proj['session']}); "
              f"{suffix}", file=sys.stderr)
        return 3
    if outcome == "queue" and reason.startswith("max_active"):
        for bid, bstate, bnote in reconcile_project_blockers(
                registry, args.project, "send"):
            if bstate == "abandoned":
                print(f"abandoned occupying dispatch {bid} ({bnote})")
        states = derive_states(read_ledger())
        try:
            outcome, reason = preflight(args.project, proj, states)
        except Exception as e:
            if not ledger_gate():
                return 1
            if not ensure_put_first_placed():
                return 3
            queue_package(dispatch_id, args.project, proj, args.type, args.base,
                          content_hash, package_text,
                          f"pi-web unreachable: {e}", extra,
                          require_history=send_started_with_history,
                      history_snapshot=send_history_snapshot)
            print(f"QUEUED: dispatch {dispatch_id} queued (pi-web unreachable)")
            return 4
        if outcome in ("missing", "model-mismatch", "cwd-mismatch"):
            print(f"ERROR: {reason} (project {args.project}, "
                  f"session={proj['session']}); nothing was sent",
                  file=sys.stderr)
            return 3
    if outcome == "queue":
        if not ledger_gate():
            return 1
        if not ensure_put_first_placed():
            return 3
        queue_package(dispatch_id, args.project, proj, args.type, args.base,
                      content_hash, package_text, reason, extra,
                      require_history=send_started_with_history,
                      history_snapshot=send_history_snapshot)
        print(f"QUEUED: dispatch {dispatch_id} queued ({reason})")
        return 4

    if not ledger_gate():
        return 1
    if not ensure_put_first_placed():
        return 3
    result = deliver(dispatch_id, args.project, proj, args.type, args.base,
                     content_hash, package_text, extra,
                     require_history=send_started_with_history,
                      history_snapshot=send_history_snapshot,
                      detected_by="send")
    if result == "record-failed-refused":
        msg = (f"ERROR: dispatch {dispatch_id} was refused but the terminal "
               "state could not be recorded in the ledger; not reported as "
               "sent")
        if put_first:
            msg += ("; put-first files are placed but the ledger has no "
                    "record, so the target-conflict check cannot see them")
        print(msg, file=sys.stderr)
        return 5
    if result in ("record-failed", "record-failed-applied",
                  "record-failed-unknown"):
        msg = (f"ERROR: dispatch {dispatch_id} was applied but could not be "
               "recorded in the ledger; not reported as sent")
        if put_first:
            msg += ("; put-first files are placed but the ledger has no "
                    "record, so the target-conflict check cannot see them")
        print(msg, file=sys.stderr)
        return 5
    if result == "refused":
        print(f"REFUSED: dispatch {dispatch_id} was refused by pi-web; "
              "non-delivery is confirmed. Restore or replace the session "
              "before resending", file=sys.stderr)
        return 3
    if result == "unknown":
        print(f"UNKNOWN: could not confirm the send result for dispatch "
              f"{dispatch_id}; not resending. Run collect to settle it",
              file=sys.stderr)
        return 5
    print(f"SENT: dispatch {dispatch_id} (project={args.project}, "
          f"session={proj['session']}, hash={content_hash[:12]})")

    if args.wait:
        with _send_lock_suspended():
            reply = wait_for_reply(proj["session"], proj["cwd"],
                                   dispatch_id, args.wait)
        if reply is None:
            print("TIMEOUT: reply wait limit reached (state remains sent)", file=sys.stderr)
            return 2
        print(reply)
    return 0


def cmd_collect(args):
    with _send_lock():
        recovered, recovery_errors = _recover_quarantined_dispatches()
    for did, event in recovered:
        print(f"collect: recovered quarantined dispatch {did} as {event}")
    registry = load_registry()
    ledger_fatal = None
    try:
        ledger_events, ledger_errors = read_ledger_with_errors()
    except LedgerReadError as e:
        ledger_events, ledger_errors = [], [str(e)]
        ledger_fatal = str(e)
    ledger_had_errors = bool(ledger_errors)
    if ledger_fatal:
        print(f"LEDGER ERROR: {ledger_fatal}", file=sys.stderr)
    states = derive_states(ledger_events)
    queue_files, orphan_files, queue_error = scan_queue_files(states)
    queue_problem = False
    if queue_error:
        print(f"collect: ERROR: {queue_error}", file=sys.stderr)
        queue_problem = True
    elif queue_files and (ledger_fatal or not ledger_events):
        reason = "ledger unreadable" if ledger_fatal else (
            "ledger file is missing or empty")
        print(f"collect: ERROR: {len(queue_files)} queue file(s) present but "
              f"{reason}; cannot settle", file=sys.stderr)
        queue_problem = True
    elif orphan_files:
        print("collect: ERROR: orphan queue file(s) without ledger record: "
              + ", ".join(qf.name for qf in orphan_files), file=sys.stderr)
        queue_problem = True
    targets = [s for s in states.values()
               if s.get("state") in ("sent", "unknown", "queued")]
    if not targets:
        print("collect: no uncollected dispatches")
        return 1 if (recovery_errors or ledger_had_errors
                     or queue_problem) else 0
    statuses_error = None
    try:
        statuses = fetch_statuses()
    except Exception as e:
        statuses = None  # still collect reports; abandonment is deferred
        statuses_error = f"{type(e).__name__}: {e}"
    if statuses_error:
        print(f"collect: warning: statuses unavailable; abandonment deferred "
              f"({statuses_error})")
    now = time.time()
    rows = []
    had_ledger_error = False

    def prefetch_group(session, cwd, dispatch_ids):
        if len(dispatch_ids) == 1:
            did = dispatch_ids[0]
            return {did: fetch_messages_for_dispatch(session, cwd, did)}
        return fetch_messages_for_dispatches(session, cwd, dispatch_ids)

    prefetched = {}
    prefetch_targets = [s for s in targets
                        if s.get("state") in ("sent", "unknown")]
    groups = {}
    for st in prefetch_targets:
        did = st["dispatch_id"]
        try:
            proj = get_project(registry, st["project"])
            session = st.get("session") or proj.get("session")
            cwd = proj["cwd"]
        except Exception as e:
            prefetched[did] = e
            continue
        groups.setdefault((session, cwd), []).append(did)
    if groups:
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
            futures = {pool.submit(prefetch_group, key[0], key[1], dids):
                       dids for key, dids in groups.items()}
            for fut in concurrent.futures.as_completed(futures):
                dids = futures[fut]
                try:
                    result = fut.result()
                    if not isinstance(result, dict):
                        raise ValueError(
                            "messages prefetch result is not an object")
                except Exception as e:
                    for did in dids:
                        prefetched[did] = e
                else:
                    for did in dids:
                        if did in result:
                            prefetched[did] = result[did]
                        else:
                            prefetched[did] = ValueError(
                                "messages prefetch result is missing a dispatch")
    for st in sorted(targets, key=lambda s: s.get("state_ts") or 0):
        did = st["dispatch_id"]
        age = fmt_age(now - st["state_ts"]) if st.get("state_ts") else "-"
        try:
            proj = get_project(registry, st["project"])
            session = st.get("session") or proj.get("session")
            msgs = None
            if st["state"] in ("sent", "unknown"):
                if did in prefetched:
                    msgs = prefetched[did]
                    if isinstance(msgs, Exception):
                        raise msgs
                else:
                    msgs = fetch_messages_for_dispatch(
                        session, proj["cwd"], did)
            cur, note = reconcile_dispatch(
                st, proj, "collect", now=now, msgs=msgs, statuses=statuses,
                refetch_statuses=False,
                allow_abandonment=statuses is not None)
        except LedgerReadError as e:
            cur, note = st["state"], f"warning: ledger read error; transition deferred ({e})"
            had_ledger_error = True
        except Exception as e:
            # Isolate per-dispatch failures; one bad session must not
            # block collection for the rest.
            cur, note = st["state"], f"warning: fetch failed ({type(e).__name__}: {e})"
        if statuses_error and st["state"] in ("sent", "unknown"):
            note = f"statuses unavailable (abandonment deferred): {note}"
        rows.append((did, str(st.get("project")), cur, age, note))
    print(f"{'dispatch_id':<18} {'project':<16} {'state':<10} {'age':<7} note")
    for did, proj_key, state, age, note in rows:
        print(f"{did:<18} {proj_key:<16} {state:<10} {age:<7} {note}")
    return 1 if (recovery_errors or had_ledger_error
                 or ledger_had_errors or queue_problem) else 0


def cmd_status(args):
    ledger_fatal = None
    try:
        ledger_events, ledger_errors = read_ledger_with_errors()
    except LedgerReadError as e:
        ledger_events, ledger_errors = [], [str(e)]
        ledger_fatal = str(e)
    if ledger_fatal:
        print(f"LEDGER ERROR: {ledger_fatal}", file=sys.stderr)
    states = derive_states(ledger_events)
    open_states = {k: v for k, v in states.items()
                   if v.get("state") not in TERMINAL_STATES}
    queue_files, orphan_files, queue_error = scan_queue_files(states)
    queue_problem = False
    if queue_error:
        print(f"status: ERROR: {queue_error}", file=sys.stderr)
        queue_problem = True
    elif queue_files and ledger_fatal:
        print(f"status: ERROR: {len(queue_files)} queue file(s) present but "
              "ledger unreadable; queue held", file=sys.stderr)
        queue_problem = True
    elif orphan_files:
        print("status: ERROR: orphan queue file(s) without ledger record: "
              + ", ".join(qf.name for qf in orphan_files), file=sys.stderr)
        queue_problem = True
    if not open_states:
        print("status: no unfinished dispatches")
        return 1 if (ledger_errors or queue_problem) else 0
    now = time.time()
    print(f"{'dispatch_id':<18} {'project':<16} {'state':<10} {'mode':<6} "
          f"{'age':<7} {'base':<10} updated")

    def status_sort_key(st):
        ts = st.get("state_ts")
        if isinstance(ts, (int, float)) and not isinstance(ts, bool):
            try:
                return float(ts)
            except (OverflowError, ValueError):
                return 0.0
        return 0.0

    for st in sorted(open_states.values(), key=status_sort_key):
        age = fmt_age(now - st["state_ts"]) if st.get("state_ts") else "-"
        print(f"{st['dispatch_id']:<18} {str(st.get('project')):<16} "
              f"{str(st.get('state')):<10} {str(st.get('mode') or '-'):<6} "
              f"{age:<7} {str(st.get('base')):<10} {st.get('updated')}")
    return 1 if (ledger_errors or queue_problem) else 0


def _hash_token_search(text, hash12):
    return re.search(
        rf"(?<![0-9A-Za-z_-])hash:{re.escape(hash12)}(?![0-9A-Za-z_-])",
        text)


def _report_id_present(text, dispatch_id):
    id_re = _report_id_re(dispatch_id)
    for line in text.splitlines():
        s = line.strip()
        if s.startswith("[pi-dispatch-report]") and re.search(id_re, s):
            return True
    return False


def _has_report_marker_line(text):
    return any(line.strip().startswith("[pi-dispatch-report]")
               for line in text.splitlines())


def _goal_hash_present(text, hash12):
    target = f"(hash:{hash12})"
    return any(line.strip() == target for line in text.splitlines())


def _parse_header_fields_strict(first_line):
    fields = {}
    for key, value in re.findall(
            r"(?:^|\s)(id|type|project|base|hash):(\S*)", first_line):
        if key in fields:
            return None
        fields[key] = value
    return fields


def _trailing_identity_id(text, hash12):
    """Dispatch id from a body-first package's trailing identity.

    The package ends with the report template (carrying the id) and a
    final "(hash:<hash12>)" line. Returns the id, "" when the trailing
    identity is present but ambiguous, or None when it is absent or the
    hash does not match.
    """
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    if not lines or lines[-1] != f"(hash:{hash12})":
        return None
    markers = [i for i, line in enumerate(lines[:-1])
               if line.startswith("[pi-dispatch-report]")]
    if not markers:
        return None
    # Only the final template block immediately before the hash belongs to
    # this package; report templates quoted earlier in the body do not.
    ids = re.findall(
        r"(?<![A-Za-z0-9_-])id[:=]([A-Za-z0-9_-]+)",
        lines[markers[-1]], re.IGNORECASE)
    if not ids:
        return None
    unique = set(ids)
    return next(iter(unique)) if len(unique) == 1 else ""


def _package_matches_meta(package_text, meta):
    did = meta["dispatch_id"]
    mode = (meta.get("extra") or {}).get("mode")
    hash12 = meta["content_hash"][:12]
    first_line = package_text.splitlines()[0] if package_text else ""
    if mode == "goal":
        goal_path = (meta.get("extra") or {}).get("goal_path")
        expected = (f"/goal Read {goal_path} and complete the work exactly "
                    "as instructed there.")
        if not goal_path or first_line != expected:
            return False
        return (_report_id_present(package_text, did)
                and _goal_hash_present(package_text, hash12))
    if not first_line.startswith("[pi-dispatch] "):
        # Body-first package: identity is the trailing report-template
        # id plus the final hash marker.
        return _trailing_identity_id(package_text, hash12) == did
    fields = _parse_header_fields_strict(first_line)
    return (fields is not None
            and fields.get("id") == did
            and fields.get("type") == meta["type"]
            and fields.get("project") == meta["project"]
            and fields.get("base") == meta["base"]
            and fields.get("hash") == hash12
            and _hash_token_search(package_text, hash12) is not None)


def _session_message_matches_package(text, meta):
    did = meta["dispatch_id"]
    mode = (meta.get("extra") or {}).get("mode")
    hash12 = meta["content_hash"][:12]
    first_line = text.splitlines()[0] if text else ""
    if mode == "goal":
        goal_path = (meta.get("extra") or {}).get("goal_path")
        expected = (f"/goal Read {goal_path} and complete the work exactly "
                    "as instructed there.")
        if not goal_path or first_line != expected:
            return False
        return (_report_id_present(text, did)
                and _goal_hash_present(text, hash12))
    if not first_line.startswith("[pi-dispatch] "):
        return _trailing_identity_id(text, hash12) == did
    fields = _parse_header_fields_strict(first_line)
    return (fields is not None
            and fields.get("id") == did
            and fields.get("hash") == hash12
            and fields.get("type") == meta["type"]
            and fields.get("project") == meta["project"]
            and fields.get("base") == meta["base"]
            and _hash_token_search(text, hash12) is not None)


def _session_message_matching_id(text, meta):
    mode = (meta.get("extra") or {}).get("mode")
    hash12 = meta["content_hash"][:12]
    first_line = text.splitlines()[0] if text else ""
    if mode == "goal":
        goal_path = (meta.get("extra") or {}).get("goal_path")
        expected = (f"/goal Read {goal_path} and complete the work exactly "
                    "as instructed there.")
        if not goal_path or first_line != expected:
            return None
        if not _goal_hash_present(text, hash12):
            return None
        ids = []
        for line in text.splitlines():
            s = line.strip()
            if s.startswith("[pi-dispatch-report]"):
                ids.extend(re.findall(
                    r"(?<![A-Za-z0-9_-])id[:=]([A-Za-z0-9_-]+)",
                    s, re.IGNORECASE))
        unique = set(ids)
        return next(iter(unique)) if len(unique) == 1 else ""
    if not first_line.startswith("[pi-dispatch] "):
        return _trailing_identity_id(text, hash12)
    matches = re.findall(
        r"(?:^|\s)(id|type|project|base|hash):(\S*)", first_line)
    hashes = [value for key, value in matches if key == "hash"]
    if hash12 not in hashes:
        return None
    required = {"hash": hash12, "type": meta["type"],
                "project": meta["project"], "base": meta["base"]}
    values = {key: [] for key in required}
    for key, value in matches:
        if key in values:
            values[key].append(value)
    consistent = all(
        len(values[key]) == 1 and values[key][0] == expected
        for key, expected in required.items())
    ids = [value for key, value in matches if key == "id"]
    if consistent and len(ids) == 1 and ids[0]:
        return ids[0]
    return ""


def _cancel_duplicate_queue_entry(qf, did, meta,
                                  reason="duplicate content already dispatched"):
    ok = False
    try:
        try:
            cancel_snapshot = ledger_snapshot()
        except LedgerReadError as e:
            print(f"flush: ERROR: could not snapshot ledger for duplicate "
                  f"cancellation of {did}: {type(e).__name__}: {e}",
                  file=sys.stderr)
            return False
        if cancel_snapshot is None:
            print(f"flush: ERROR: ledger snapshot unavailable for duplicate "
                  f"cancellation of {did}; leaving queue", file=sys.stderr)
            return False
        cur = derive_states(read_ledger()).get(did, {}).get("state")
        if cur is None:
            print(f"flush: ERROR: duplicate cancellation for {did} has no "
                  "ledger record; leaving queue for inspection",
                  file=sys.stderr)
            return False
        if cur in ("cancelled", "closed", "abandoned",
                   "steered", "sent", "replied", "verified",
                   "blocked"):
            ok = True
        else:
            ok = append_ledger_if_current(
                did, meta["project"], meta.get("session"), "cancelled",
                {"reason": reason,
                 "content_hash": meta["content_hash"],
                 "mode": (meta.get("extra") or {}).get("mode") or "normal"},
                expected_states=("queued",),
                require_history=cancel_snapshot is not None,
                history_snapshot=cancel_snapshot)
            if not ok:
                cur = derive_states(read_ledger()).get(did, {}).get("state")
                ok = cur in ("cancelled", "closed", "abandoned", "steered",
                             "sent", "replied", "verified", "blocked")
    except Exception as e:
        print(f"flush: ERROR: could not record duplicate cancellation for "
              f"{did}: {type(e).__name__}: {e}", file=sys.stderr)
        return False
    if not ok:
        print(f"flush: ERROR: could not record duplicate cancellation for "
              f"{did}: ledger state did not allow cancellation",
              file=sys.stderr)
        return False
    try:
        qf.unlink(missing_ok=True)
    except Exception as e:
        print(f"flush: ERROR: could not remove duplicate queue file "
              f"{qf.name}: {type(e).__name__}: {e}", file=sys.stderr)
        return False
    return True

def _quarantine_queue_file(qf, dispatch_id, recover_event=None):
    """Neutralize a queue file after record-failed; always leave a marker if possible."""
    failed = qf.with_name(qf.name + ".failed")
    marker_data = {"dispatch_id": dispatch_id, "quarantined": True}
    if recover_event:
        marker_data["recover_event"] = recover_event
    marker_text = json.dumps(marker_data) + "\n"
    marker_ok = False
    try:
        if not failed.exists():
            _atomic_write_text(failed, marker_text)
        marker_ok = True
    except Exception:
        pass
    try:
        qf.replace(failed)
        try:
            _atomic_write_text(failed, marker_text)
        except Exception:
            pass
        return failed.name
    except Exception:
        pass
    if marker_ok:
        try:
            qf.unlink()
            return failed.name + " (marker kept)"
        except Exception:
            pass
    try:
        _atomic_write_text(qf, "{not valid json\n")
        return f"{qf.name} (invalidated)"
    except Exception:
        return None


def _recover_quarantined_dispatches():
    """Re-record applied/present/cancelled dispatches after ledger IO recovers."""
    qdir = queue_dir()
    try:
        if not qdir.exists():
            return [], []
        failed_files = sorted(qdir.glob("*.json.failed"))
    except Exception as e:
        msg = (f"could not list quarantine markers: "
               f"{type(e).__name__}: {e}")
        print(f"warning: {msg}", file=sys.stderr)
        return [], [msg]
    if not failed_files:
        return [], []
    try:
        if not ledger_file_has_content():
            msg = "ledger file missing or empty; quarantine recovery deferred"
            print(f"warning: {msg}", file=sys.stderr)
            return [], [msg]
        ledger_events, ledger_errors = read_ledger_with_errors()
    except LedgerReadError as e:
        msg = f"ledger unreadable; quarantine recovery deferred: {e}"
        print(f"warning: {msg}", file=sys.stderr)
        return [], [msg]
    if ledger_errors:
        msg = "ledger has read errors; quarantine recovery deferred"
        print(f"warning: {msg}", file=sys.stderr)
        return [], [msg]
    try:
        recovery_snapshot = ledger_snapshot()
    except LedgerReadError as e:
        msg = f"ledger snapshot unavailable; quarantine recovery deferred: {e}"
        print(f"warning: {msg}", file=sys.stderr)
        return [], [msg]
    if recovery_snapshot is None:
        msg = "ledger snapshot unavailable; quarantine recovery deferred"
        print(f"warning: {msg}", file=sys.stderr)
        return [], [msg]
    states = derive_states(ledger_events)
    recovered = []
    errors = []
    for failed in failed_files:
        try:
            data = json.loads(failed.read_text(encoding="utf-8"))
        except Exception as e:
            msg = (f"unreadable quarantine marker {failed.name}: "
                   f"{type(e).__name__}: {e}")
            print(f"warning: {msg}", file=sys.stderr)
            errors.append(msg)
            continue
        if not isinstance(data, dict):
            msg = f"invalid quarantine marker {failed.name}: not an object"
            print(f"warning: {msg}", file=sys.stderr)
            errors.append(msg)
            continue
        did = data.get("dispatch_id")
        if not isinstance(did, str) or not did:
            msg = f"invalid quarantine marker {failed.name}: missing dispatch_id"
            print(f"warning: {msg}", file=sys.stderr)
            errors.append(msg)
            continue
        if failed.name != f"{did}.json.failed":
            msg = (f"quarantine marker {failed.name} does not match "
                   f"dispatch_id {did}; not recovering")
            print(f"warning: {msg}", file=sys.stderr)
            errors.append(msg)
            continue
        st = states.get(did)
        if st is None:
            msg = (f"quarantine marker {failed.name} has no ledger record; "
                   "leaving for inspection")
            print(f"warning: {msg}", file=sys.stderr)
            errors.append(msg)
            continue
        if st.get("state") != "queued":
            try:
                failed.unlink(missing_ok=True)
            except Exception as e:
                msg = (f"could not clean stale quarantine marker "
                       f"{failed.name}: {type(e).__name__}: {e}")
                print(f"warning: {msg}", file=sys.stderr)
                errors.append(msg)
            continue
        event = data.get("recover_event")
        if event not in ("sent", "unknown", "steered", "cancelled"):
            msg = (f"quarantine marker {failed.name} has no valid "
                   "recover_event; leaving for inspection")
            print(f"warning: {msg}", file=sys.stderr)
            errors.append(msg)
            continue
        detail = {"content_hash": st.get("content_hash"),
                  "base": st.get("base"), "type": st.get("type"),
                  "recovered_from_quarantine": True}
        if st.get("mode"):
            detail["mode"] = st.get("mode")
        if st.get("goal_path"):
            detail["goal_path"] = st.get("goal_path")
        if event == "cancelled":
            detail["reason"] = "duplicate content already dispatched"
        try:
            if append_ledger_if_current(
                    did, st.get("project"), st.get("session"), event,
                    detail, expected_states=("queued",),
                    require_history=recovery_snapshot is not None,
                    history_snapshot=recovery_snapshot):
                failed.unlink(missing_ok=True)
                qf = failed.with_name(failed.name[:-len(".failed")])
                try:
                    qf.unlink(missing_ok=True)
                except Exception:
                    pass
                recovered.append((did, event))
        except Exception as e:
            msg = (f"could not recover quarantined dispatch {did}: "
                   f"{type(e).__name__}: {e}")
            print(f"warning: {msg}", file=sys.stderr)
            errors.append(msg)
    return recovered, errors


def cmd_flush(args, nonblocking=False):
    """Serialize queue sends across watch and manual flush runs."""
    _ensure_dirs()
    lock_path = locks_dir() / "flush.lock"
    try:
        ctx = _writer_lock(lock_path, nonblocking=nonblocking)
        ctx.__enter__()
    except BlockingIOError:
        print("flush: another flush is running; skipped")
        return FLUSH_LOCKED_RC
    try:
        return _cmd_flush_locked(args, nonblocking=nonblocking)
    finally:
        ctx.__exit__(None, None, None)


def _cmd_flush_locked(args, nonblocking=False):
    ctx = _send_lock(nonblocking=nonblocking)
    try:
        ctx.__enter__()
    except BlockingIOError:
        print("flush: another flush is running; skipped")
        return FLUSH_LOCKED_RC
    try:
        return _cmd_flush_locked_inner(args)
    finally:
        ctx.__exit__(None, None, None)


def _cmd_flush_locked_inner(args):
    try:
        qfiles = list_queue_files("*.json")
    except Exception as e:
        print(f"flush: ERROR: could not list queue directory: "
              f"{type(e).__name__}: {e}", file=sys.stderr)
        return 1
    ledger_events, ledger_errors = read_ledger_with_errors()
    if ledger_errors:
        print(f"flush: held (ledger has read errors: {ledger_errors[0]})",
              file=sys.stderr)
        for qf in qfiles:
            print(f"flush: {qf.name} held (ledger has read errors)")
        return 1
    recovered, recovery_errors = _recover_quarantined_dispatches()
    for did, event in recovered:
        print(f"flush: recovered quarantined dispatch {did} as {event}")
    if qfiles and not ledger_file_has_content():
        msg = "ledger file missing or empty; refusing queue changes"
        print(f"flush: held ({msg})", file=sys.stderr)
        for qf in qfiles:
            print(f"flush: {qf.name} held ({msg})", file=sys.stderr)
        return 1
    if recovery_errors:
        msg = f"quarantine recovery incomplete: {recovery_errors[0]}"
        for qf in qfiles:
            print(f"flush: {qf.name} held ({msg})", file=sys.stderr)
        if not qfiles:
            print("flush: queue is empty")
        return 1
    ledger_events, ledger_errors = read_ledger_with_errors()
    if ledger_errors:
        print(f"flush: held (ledger has read errors: {ledger_errors[0]})",
              file=sys.stderr)
        return 1
    registry = load_registry()
    states = derive_states(ledger_events)
    flush_had_error = bool(recovery_errors)
    if not qfiles:
        print("flush: queue is empty")
        return 1 if flush_had_error else 0
    blocked_content = set()
    for qf in qfiles:
        base_marker = qf.with_name(qf.name + ".failed")
        if base_marker.exists():
            print(f"flush: {qf.name} held (quarantine marker exists: "
                  f"{base_marker.name})", file=sys.stderr)
            flush_had_error = True
            continue
        try:
            meta = json.loads(qf.read_text(encoding="utf-8"))
        except FileNotFoundError:
            continue
        except Exception as e:
            file_did = qf.name[:-5] if qf.name.endswith(".json") else qf.name
            if states.get(file_did, {}).get("state") == "queued":
                print(f"flush: {qf.name} held (invalid JSON but ledger "
                      "state is queued)", file=sys.stderr)
                flush_had_error = True
                continue
            print(f"flush: skipped {qf.name} (invalid queue entry: "
                  f"{type(e).__name__}: {e})")
            flush_had_error = True
            try:
                qf.unlink(missing_ok=True)
            except Exception as ue:
                print(f"flush: ERROR: could not remove invalid queue file "
                      f"{qf.name}: {type(ue).__name__}: {ue}", file=sys.stderr)
                continue
            print(f"flush: removed invalid queue file {qf.name}",
                  file=sys.stderr)
            continue
        if not isinstance(meta, dict):
            file_did = qf.name[:-5] if qf.name.endswith(".json") else qf.name
            if states.get(file_did, {}).get("state") == "queued":
                print(f"flush: {qf.name} held (invalid queue entry but "
                      "ledger state is queued)", file=sys.stderr)
                flush_had_error = True
                continue
            print(f"flush: skipped {qf.name} (invalid queue entry: not an object)")
            flush_had_error = True
            try:
                qf.unlink(missing_ok=True)
            except Exception as ue:
                print(f"flush: ERROR: could not remove invalid queue file "
                      f"{qf.name}: {type(ue).__name__}: {ue}", file=sys.stderr)
                continue
            print(f"flush: removed invalid queue file {qf.name}",
                  file=sys.stderr)
            continue
        required = ("dispatch_id", "project", "type", "base",
                    "content_hash", "package_file")
        missing = [k for k in required if k not in meta]
        extra = meta.get("extra")
        did = meta.get("dispatch_id")
        if isinstance(did, str) and (
                queue_dir() / f"{did}.json.failed").exists():
            print(f"flush: {qf.name} held (quarantine marker exists: "
                  f"{did}.json.failed)", file=sys.stderr)
            flush_had_error = True
            continue
        bad_meta = (
            bool(missing)
            or not _valid_dispatch_id(did)
            or not isinstance(meta.get("project"), str)
            or not isinstance(meta.get("type"), str)
            or not isinstance(meta.get("base"), str)
            or not isinstance(meta.get("content_hash"), str)
            or not isinstance(meta.get("package_file"), str)
            or (extra is not None and not isinstance(extra, dict)))
        if not bad_meta:
            try:
                if not re.fullmatch(r"[0-9a-f]{64}",
                                    meta.get("content_hash") or ""):
                    bad_meta = True
                elif qf.name != f"{did}.json":
                    bad_meta = True
                else:
                    st = states.get(did) or {}
                    extra_mode = extra.get("mode") if isinstance(extra, dict) else None
                    if st:
                        if st.get("content_hash") not in (None, meta["content_hash"]):
                            bad_meta = True
                        elif st.get("base") not in (None, meta["base"]):
                            bad_meta = True
                        elif st.get("type") not in (None, meta["type"]):
                            bad_meta = True
                        elif st.get("project") not in (None, meta["project"]):
                            bad_meta = True
                        elif meta.get("session") is not None \
                                and st.get("session") not in (None, meta.get("session")):
                            bad_meta = True
                        elif (None if st.get("mode") == "normal"
                              else (st.get("mode") or None)) != extra_mode:
                            bad_meta = True
                        elif extra_mode == "goal" \
                                and st.get("goal_path") != extra.get("goal_path"):
                            bad_meta = True
                        elif extra_mode == "goal" \
                                and "manifest_path" in extra \
                                and st.get("manifest_path") != extra.get("manifest_path"):
                            bad_meta = True
                        elif extra_mode == "goal" \
                                and "placed_targets" in extra \
                                and st.get("placed_targets") != extra.get("placed_targets"):
                            bad_meta = True
            except Exception:
                bad_meta = True
        if not bad_meta:
            try:
                pkg_dir = packages_dir().resolve()
                raw_pkg = Path(meta["package_file"])
                expected_pkg = (pkg_dir / f"{did}.txt").resolve()
                actual_pkg = raw_pkg.resolve()
                if raw_pkg.is_symlink() \
                        or raw_pkg.parent.resolve() != pkg_dir \
                        or raw_pkg.name != f"{did}.txt" \
                        or actual_pkg != expected_pkg \
                        or (pkg_dir / f"{did}.txt").is_symlink():
                    bad_meta = True
            except Exception:
                bad_meta = True
        if not bad_meta:
            if isinstance(extra, dict) and extra.get("mode") == "goal":
                try:
                    _sanitize_queue_extra(extra, strict=True)
                except Exception:
                    bad_meta = True
        if bad_meta:
            file_did = qf.name[:-5] if qf.name.endswith(".json") else qf.name
            bad_dids = [file_did]
            if isinstance(meta.get("dispatch_id"), str):
                bad_dids.append(meta.get("dispatch_id"))
            bad_state = next((
                states.get(d, {}).get("state") for d in bad_dids
                if states.get(d, {}).get("state") == "queued"), None)
            if bad_state == "queued":
                print(f"flush: {qf.name} held (invalid queue entry but "
                      "ledger state is queued)", file=sys.stderr)
                flush_had_error = True
                continue
            print(f"flush: skipped {qf.name} (invalid queue entry: "
                  f"missing or malformed keys)")
            flush_had_error = True
            try:
                qf.unlink(missing_ok=True)
            except Exception as e:
                print(f"flush: ERROR: could not remove invalid queue file "
                      f"{qf.name}: {type(e).__name__}: {e}", file=sys.stderr)
                continue
            print(f"flush: removed orphan queue file {qf.name}",
                  file=sys.stderr)
            continue
        meta["extra"] = _sanitize_queue_extra(extra, strict=True)
        did_marker = (queue_dir() / f"{meta['dispatch_id']}.json.failed")
        if did_marker.exists():
            print(f"flush: {qf.name} held (quarantine marker exists: "
                  f"{did_marker.name})", file=sys.stderr)
            flush_had_error = True
            continue
        try:
            proj = get_project(registry, meta["project"])
        except Exception as e:
            if states.get(meta["dispatch_id"], {}).get("state") == "queued":
                print(f"flush: {qf.name} held (project "
                      f"{meta['project']!r} missing but ledger state is "
                      f"queued: {e})", file=sys.stderr)
                flush_had_error = True
                continue
            print(f"flush: skipped {qf.name} (invalid project "
                  f"{meta['project']!r}: {e})")
            flush_had_error = True
            try:
                qf.unlink(missing_ok=True)
            except Exception as ue:
                print(f"flush: ERROR: could not remove orphan project queue "
                      f"{qf.name}: {type(ue).__name__}: {ue}", file=sys.stderr)
                continue
            print(f"flush: removed orphan project queue file {qf.name}",
                  file=sys.stderr)
            continue
        if not isinstance(proj, dict):
            if states.get(meta["dispatch_id"], {}).get("state") == "queued":
                print(f"flush: {qf.name} held (invalid project config but "
                      "ledger state is queued)", file=sys.stderr)
                flush_had_error = True
                continue
            print(f"flush: skipped {qf.name} (invalid project "
                  f"{meta['project']!r}: project config is not an object)")
            flush_had_error = True
            try:
                qf.unlink(missing_ok=True)
            except Exception as ue:
                print(f"flush: ERROR: could not remove invalid project queue "
                      f"{qf.name}: {type(ue).__name__}: {ue}", file=sys.stderr)
                continue
            print(f"flush: removed invalid-project queue file {qf.name}",
                  file=sys.stderr)
            continue
        # Clean up queue leftovers for dispatches that already moved on.
        # A queue file in a terminal state (cancelled/abandoned included)
        # must never be sent.
        cur = states.get(meta["dispatch_id"], {}).get("state")
        if cur in ("sent", "replied", "verified", "blocked") + TERMINAL_STATES:
            try:
                qf.unlink(missing_ok=True)
            except Exception as e:
                print(f"flush: ERROR: could not remove queue file {qf.name}: "
                      f"{type(e).__name__}: {e}", file=sys.stderr)
                flush_had_error = True
            continue
        if cur == "unknown":
            print(f"flush: {meta['dispatch_id']} is unknown; not sending "
                  "(double-send prevention)")
            continue
        if cur is None:
            if ledger_errors:
                print(f"flush: {qf.name} held (ledger has read errors; "
                      "cannot verify orphan)", file=sys.stderr)
                flush_had_error = True
                continue
            flush_had_error = True
            try:
                qf.unlink(missing_ok=True)
            except Exception as e:
                print(f"flush: ERROR: could not remove orphan queue file "
                      f"{qf.name}: {type(e).__name__}: {e}", file=sys.stderr)
                continue
            print(f"flush: removed orphan queue file {qf.name} "
                  "(no ledger record)", file=sys.stderr)
            continue
        mode = (meta.get("extra") or {}).get("mode") or "normal"
        content_key = (meta["content_hash"], mode)
        def has_same_unknown():
            return any(
                s.get("dispatch_id") != did
                and s.get("content_hash") == meta["content_hash"]
                and _dispatch_mode(s) == mode
                and s.get("state") == "unknown"
                for s in states.values())
        if has_same_unknown():
            for bid, bstate, bnote in reconcile_project_blockers(
                    registry, meta["project"], "flush"):
                if bstate == "abandoned":
                    print(f"flush: abandoned occupying dispatch {bid} "
                          f"({bnote})")
            states = derive_states(read_ledger())
            if has_same_unknown():
                print(f"flush: {did} held (same content dispatch is unknown; "
                      "not sending)")
                continue
        same_sent = any(
            s.get("dispatch_id") != did
            and s.get("content_hash") == meta["content_hash"]
            and _dispatch_mode(s) == mode
            and s.get("state") in ("sent", "replied", "verified",
                                   "blocked", "closed")
            for s in states.values())
        if content_key in blocked_content or same_sent:
            print(f"flush: skipped {qf.name} (duplicate content already "
                  "dispatched)")
            if same_sent:
                if _cancel_duplicate_queue_entry(qf, did, meta):
                    states = derive_states(read_ledger())
                else:
                    flush_had_error = True
            else:
                if not _cancel_duplicate_queue_entry(
                        qf, did, meta,
                        reason="apply result could not be recorded; cancelled "
                               "to avoid resend"):
                    _quarantine_queue_file(qf, did,
                                           recover_event="cancelled")
                states = derive_states(read_ledger())
                flush_had_error = True
            continue
        try:
            outcome, reason = preflight(meta["project"], proj, states)
        except Exception as e:
            print(f"flush: {meta['dispatch_id']} held (unreachable: {e})")
            continue
        if outcome == "queue" and reason == "max_active reached":
            # Idle yet blocked by max_active: settle the occupying
            # dispatch first, then retry preflight.
            for bid, bstate, bnote in reconcile_project_blockers(
                    registry, meta["project"], "flush"):
                if bstate == "abandoned":
                    print(f"flush: abandoned occupying dispatch {bid} ({bnote})")
            states = derive_states(read_ledger())
            try:
                outcome, reason = preflight(meta["project"], proj, states)
            except Exception as e:
                print(f"flush: {meta['dispatch_id']} held (unreachable: {e})")
                continue
        if outcome != "ok":
            now = time.time()
            qst = states.get(meta["dispatch_id"], {})
            qage = now - qst["state_ts"] if qst.get("state_ts") else None
            blockers = [b for b in states.values()
                        if b.get("project") == meta["project"]
                        and b.get("state") in ("sent", "unknown")]
            binfo = "; ".join(
                f"occupying {b['dispatch_id']} state={b['state']} "
                f"age={fmt_age(now - b['state_ts']) if b.get('state_ts') else '-'}"
                for b in blockers)
            warn = "warning: " if qage is not None \
                and qage >= QUEUED_WARN_SECONDS else ""
            print(f"flush: {warn}{meta['dispatch_id']} held ({reason}, "
                  f"queued {fmt_age(qage)}"
                  + (f", {binfo}" if binfo else "") + ")")
            continue
        if (meta.get("extra") or {}).get("mode") == "goal":
            try:
                active = active_goal_id(
                    fetch_messages(proj["session"], proj["cwd"], limit=400))
            except Exception:
                active = None
            if active:
                print(f"flush: {meta['dispatch_id']} held (unfinished /goal in session)")
                continue
        # Another process (collect/abandon/cancel) may have settled this
        # dispatch while preflight was running. Re-read immediately before
        # sending and never resurrect a non-queued dispatch.
        latest_events, latest_errors = read_ledger_with_errors()
        if latest_errors:
            print(f"flush: {meta['dispatch_id']} held (ledger has read "
                  "errors)", file=sys.stderr)
            flush_had_error = True
            continue
        latest = derive_states(latest_events).get(
            meta["dispatch_id"], {}).get("state")
        if latest is None:
            print(f"flush: {meta['dispatch_id']} held (ledger record "
                  "missing before send; not sending)", file=sys.stderr)
            flush_had_error = True
            continue
        if latest != "queued":
            print(f"flush: {meta['dispatch_id']} state changed to {latest}; "
                  "not sending")
            if latest in ("sent", "replied", "verified", "blocked") + TERMINAL_STATES:
                try:
                    qf.unlink(missing_ok=True)
                except Exception as e:
                    print(f"flush: ERROR: could not remove queue file {qf.name}: "
                          f"{type(e).__name__}: {e}", file=sys.stderr)
                    flush_had_error = True
            continue
        try:
            flush_history_snapshot = ledger_snapshot()
        except LedgerReadError as e:
            print(f"flush: {meta['dispatch_id']} held (ledger unreadable "
                  f"before send: {e})", file=sys.stderr)
            flush_had_error = True
            continue
        flush_history = flush_history_snapshot is not None
        if not flush_history:
            print(f"flush: {meta['dispatch_id']} held (ledger disappeared "
                  "before send)", file=sys.stderr)
            flush_had_error = True
            continue
        try:
            package_text = Path(meta["package_file"]).read_text(encoding="utf-8")
        except Exception as e:
            print(f"flush: {meta['dispatch_id']} held (package unreadable: "
                  f"{type(e).__name__}: {e})")
            continue
        markers = re.findall(
            r"(?<![0-9A-Za-z_-])hash:([0-9A-Za-z]{12})(?![0-9A-Za-z_-])",
            package_text)
        if not markers or any(m != meta["content_hash"][:12]
                              for m in markers):
            print(f"flush: skipped {qf.name} (invalid queue entry: "
                  "content_hash does not match package)")
            flush_had_error = True
            continue
        if not _package_matches_meta(package_text, meta):
            print(f"flush: skipped {qf.name} (invalid queue entry: "
                  "package header does not match metadata)")
            flush_had_error = True
            continue
        try:
            msgs = fetch_messages(proj["session"], proj["cwd"], limit=400)
        except Exception as e:
            print(f"flush: {did} held (could not verify session messages: "
                  f"{type(e).__name__}: {e})")
            continue
        if not isinstance(msgs, list):
            print(f"flush: {did} held (invalid session messages response)")
            continue
        if isinstance(msgs, list):
            already = any(
                isinstance(m, dict) and m.get("role") == "user"
                and _session_message_matches_package(message_text(m), meta)
                for m in msgs)
            if already:
                try:
                    appended = append_ledger_if_current(
                        did, meta["project"], proj["session"], "sent",
                        {**(meta.get("extra") or {}),
                         "content_hash": meta["content_hash"],
                         "base": meta["base"], "type": meta["type"]},
                        expected_states=("queued",),
                        history_snapshot=flush_history_snapshot)
                except Exception as e:
                    print(f"flush: ERROR: {did} already in session but ledger "
                          f"record failed: {type(e).__name__}: {e}",
                          file=sys.stderr)
                    appended = False
                    try:
                        appended = append_ledger_if_current(
                            did, meta["project"], proj["session"], "sent",
                            {**(meta.get("extra") or {}),
                             "content_hash": meta["content_hash"],
                             "base": meta["base"], "type": meta["type"]},
                            expected_states=("queued",),
                            history_snapshot=flush_history_snapshot)
                    except Exception:
                        appended = False
                    if not appended:
                        _quarantine_queue_file(qf, did, recover_event="sent")
                        blocked_content.add(content_key)
                        flush_had_error = True
                        continue
                if appended:
                    try:
                        qf.unlink(missing_ok=True)
                    except Exception:
                        pass
                    print(f"flush: {did} already present in session; "
                          "recorded sent without resending")
                states = derive_states(read_ledger())
                continue
            matching_ids = set()
            for m in msgs:
                if isinstance(m, dict) and m.get("role") == "user":
                    pid = _session_message_matching_id(
                        message_text(m), meta)
                    if pid is not None:
                        matching_ids.add(pid)
            if matching_ids:
                resendable = all(
                    pid != did
                    and pid in states
                    and states[pid].get("content_hash")
                    == meta["content_hash"]
                    and _dispatch_mode(states[pid]) == mode
                    and states[pid].get("state") in ("abandoned", "cancelled")
                    for pid in matching_ids)
                if not resendable:
                    print(f"flush: skipped {qf.name} (same hash already "
                          "present in session under another dispatch)")
                    if not _cancel_duplicate_queue_entry(
                            qf, did, meta,
                            reason="same content already present in session"):
                        flush_had_error = True
                    else:
                        states = derive_states(read_ledger())
                    continue
        try:
            result = deliver(meta["dispatch_id"], meta["project"], proj,
                             meta["type"], meta["base"], meta["content_hash"],
                             package_text, meta.get("extra") or {},
                             expected_states=("queued",),
                             require_history=flush_history,
                             history_snapshot=flush_history_snapshot,
                             detected_by="flush")
        except Exception as e:
            print(f"flush: ERROR: {meta['dispatch_id']} deliver failed: "
                  f"{type(e).__name__}: {e}", file=sys.stderr)
            flush_had_error = True
            continue
        if result == "record-failed-refused":
            blocked_content.add(content_key)
            qname = _quarantine_queue_file(qf, meta["dispatch_id"],
                                           recover_event="cancelled")
            if qname is not None:
                print(f"flush: ERROR: {meta['dispatch_id']} refused but ledger "
                      f"record failed; quarantined queue file {qname}",
                      file=sys.stderr)
            else:
                print(f"flush: ERROR: {meta['dispatch_id']} refused but ledger "
                      "record failed and queue file could not be quarantined; "
                      "manual intervention required", file=sys.stderr)
            flush_had_error = True
            continue
        if result.startswith("record-failed"):
            event = ("sent" if result == "record-failed-applied"
                     else "unknown")
            recovered = False
            try:
                recovered = append_ledger_if_current(
                    did, meta["project"], proj["session"], event,
                    {**(meta.get("extra") or {}),
                     "content_hash": meta["content_hash"],
                     "base": meta["base"], "type": meta["type"],
                     "recovered_from_record_failed": True},
                    expected_states=("queued",),
                    history_snapshot=flush_history_snapshot)
            except Exception:
                recovered = False
            if recovered:
                try:
                    qf.unlink(missing_ok=True)
                except Exception:
                    pass
                states = derive_states(read_ledger())
                print(f"flush: ERROR: {meta['dispatch_id']} ledger record "
                      f"failed then recovered as {event}", file=sys.stderr)
                flush_had_error = True
                continue
            blocked_content.add(content_key)
            qname = _quarantine_queue_file(qf, meta["dispatch_id"],
                                           recover_event=event)
            if qname is not None:
                print(f"flush: ERROR: {meta['dispatch_id']} applied but "
                      f"ledger record failed; quarantined queue file {qname}",
                      file=sys.stderr)
            else:
                print(f"flush: ERROR: {meta['dispatch_id']} applied but "
                      "ledger record failed and queue file could not be "
                      "quarantined; manual intervention required",
                      file=sys.stderr)
            flush_had_error = True
            continue
        try:
            if result == "sent":
                qf.unlink(missing_ok=True)
                states = derive_states(read_ledger())
                print(f"flush: sent {meta['dispatch_id']}")
            elif result == "state-changed":
                qf.unlink(missing_ok=True)
                states = derive_states(read_ledger())
                print(f"flush: {meta['dispatch_id']} state changed while "
                      "sending; not recording sent")
            elif result == "refused":
                qf.unlink(missing_ok=True)
                states = derive_states(read_ledger())
                print(f"flush: {meta['dispatch_id']} refused (non-delivery "
                      "confirmed; restore or replace the session before "
                      "resending)")
            else:
                qf.unlink(missing_ok=True)
                states = derive_states(read_ledger())
                print(f"flush: {meta['dispatch_id']} became unknown "
                      "(not resent)")
        except Exception as e:
            print(f"flush: ERROR: post-send cleanup failed for "
                  f"{meta['dispatch_id']}: {type(e).__name__}: {e}",
                  file=sys.stderr)
            flush_had_error = True
            continue
    return 1 if flush_had_error else 0


def cmd_register_session(args):
    _ensure_dirs()
    with _writer_lock(locks_dir() / "registry.lock"):
        try:
            registry = load_registry()
            if not isinstance(registry, dict):
                raise ConfigError("registry is not a JSON object")
            proj = get_project(registry, args.project)
            if not isinstance(proj, dict):
                raise ConfigError("project config is malformed")
            if not isinstance(proj.get("cwd"), str) or not proj["cwd"]:
                raise ConfigError("project cwd is malformed")
            if proj.get("session"):
                if not _valid_session_id(proj["session"]):
                    raise ConfigError("registered session id is malformed")
                print(f"session already registered: {proj['session']}")
                return 0
            created = call("POST", f"/api/machines/{MACHINE}/sessions",
                           {"cwd": proj["cwd"]})
            if not isinstance(created, dict) \
                    or not _valid_session_id(created.get("id")):
                raise ConfigError("register-session returned an invalid "
                                  "session id")
            sid = created["id"]
            proj["session"] = sid
            try:
                save_registry(registry)
            except Exception as e:
                raise ConfigError(
                    f"session {sid} was created but could not be saved to "
                    f"the registry: {type(e).__name__}: {e}")
            print(f"REGISTERED: project={args.project} session={sid}")
            return 0
        finally:
            pass


# ---------------------------------------------------------------- doctor
def cmd_doctor(args):
    """Check connectivity and report the pi-web version.

    Only versions in VERIFIED_PI_WEB_VERSIONS have actually been exercised;
    anything else is reported as unverified rather than assumed compatible.
    """
    print(f"base-url: {base_url()}")
    print(f"data-dir: {DATA_DIR}")
    print(f"access-token: {'configured' if os.environ.get('PI_WEB_ACCESS_TOKEN') else 'not configured'}")
    try:
        status = call("GET", "/api/pi-web/status")
    except Exception as e:
        print(f"ERROR: could not reach pi-web at {base_url()} ({e})", file=sys.stderr)
        return 3
    web = (status.get("components") or {}).get("web") or {}
    version = web.get("runtimeVersion") or web.get("installedVersion") or "unknown"
    print(f"pi-web: reachable, version {version}")
    if version in VERIFIED_PI_WEB_VERSIONS:
        print("compatibility: verified version")
    else:
        print("compatibility: WARNING unverified pi-web version "
              f"(verified: {', '.join(VERIFIED_PI_WEB_VERSIONS)}). "
              "The HTTP routes used here are pi-web's internal client "
              "protocol, not a documented public API; test with a "
              "disposable session before relying on it.")
    return 0


# ---------------------------------------------------------------- entry point
def build_parser():
    ap = argparse.ArgumentParser(
        prog="pi-web-dispatch",
        description="Dispatch work from an external orchestrator to fixed "
                    "Pi sessions via pi-web, and collect structured reports.")
    ap.add_argument("--base-url", default=None,
                    help="pi-web base URL (default: $PI_WEB_BASE_URL or "
                         f"{DEFAULT_BASE_URL})")
    ap.add_argument("--data-dir", default=None,
                    help="data directory (default: $PI_WEB_DISPATCH_HOME or "
                         "$XDG_DATA_HOME/pi-web-dispatch)")
    ap.add_argument("--version", action="version",
                    version=f"pi-web-dispatch {__version__}")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("send", help="dispatch a work package")
    p.add_argument("--project", required=True)
    p.add_argument("--type", required=True, dest="type")
    p.add_argument("--base", default="")
    p.add_argument("--body-file", required=True)
    p.add_argument("--wait", type=int, default=0,
                   help="wait up to N seconds for the reply (default 0: do not wait)")
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--steer", action="store_true",
                   help="correction: bypass the busy/max_active queue and steer immediately")
    p.add_argument("--goal", action="store_true",
                   help="/goal mode: send a headerless /goal message")
    p.add_argument("--goal-path", default="",
                   help="absolute path of the goal package on the target "
                        "machine (required with --goal)")
    p.add_argument("--save-first", action="store_true",
                   help="save the goal package to the target machine and "
                        "confirm completion before sending /goal")
    p.add_argument("--put-first", action="store_true",
                   help="place goal files through the workspace file API "
                        "before sending /goal (requires --goal)")
    p.add_argument("--put-file", action="append", default=[],
                   metavar="LOCAL=ABSOLUTE_PATH",
                   help="additional local file placed at the absolute target "
                        "path with --put-first (repeatable)")
    p.add_argument("--put-overwrite", action="store_true",
                   help="allow --put-first to replace a differing existing file")
    p.add_argument("--save-wait", type=int, default=600,
                   help="--save-first save-completion wait limit in seconds (default 600)")
    p.set_defaults(func=cmd_send)

    p = sub.add_parser("collect", help="collect Pi replies and advance the ledger")
    p.set_defaults(func=cmd_collect)

    p = sub.add_parser("status", help="list unfinished dispatches")
    p.set_defaults(func=cmd_status)

    p = sub.add_parser("flush", help="send queued packages that can go now")
    p.set_defaults(func=cmd_flush)

    p = sub.add_parser("watch", help="one monitor cycle: flush, collect, "
                       "and run a command on terminal transitions")
    p.add_argument("--on-terminal", default=None,
                   help="command run per terminal transition (at-least-once; "
                        "transition JSON on stdin, 120s timeout)")
    p.add_argument("--dry-run", action="store_true",
                   help="report queued count and pending transitions without "
                        "side effects or running hooks")
    p.add_argument("command", nargs="?", choices=["ack"],
                   help="ack: mark terminal alerts as acknowledged")
    p.add_argument("dispatch_ids", nargs="*",
                   help="dispatch ids to ack with `watch ack`")
    p.set_defaults(func=cmd_watch)

    p = sub.add_parser("register-session",
                       help="create a fixed session and register it for a project")
    p.add_argument("--project", required=True)
    p.set_defaults(func=cmd_register_session)

    p = sub.add_parser("doctor",
                       help="check pi-web connectivity and version compatibility")
    p.set_defaults(func=cmd_doctor)
    return ap


def cmd_watch(args):
    from . import watch
    if getattr(args, "command", None) == "ack":
        if getattr(args, "dry_run", False):
            raise ValidationError("watch ack cannot be combined with --dry-run")
        if getattr(args, "on_terminal", None) is not None:
            raise ValidationError(
                "watch ack cannot be combined with --on-terminal")
        ids = list(getattr(args, "dispatch_ids", []) or [])
        if not ids:
            raise ValidationError("watch ack requires at least one dispatch id")
        if watch.in_watch_hook():
            print("ERROR: watch ack cannot run from inside --on-terminal "
                  "hook; ack after the hook returns", file=sys.stderr)
            return 1
        try:
            _ensure_dirs()
            lock_path = locks_dir() / "watch.lock"
            with _writer_lock(lock_path):
                result = watch.ack(ids)
        except Exception as e:
            print(f"ERROR: watch ack failed: {type(e).__name__}: {e}",
                  file=sys.stderr)
            return 1
        print(json.dumps(result, ensure_ascii=True))
        return 1 if result.get("not_pending") else 0
    if args.on_terminal is not None and not args.on_terminal.strip():
        raise ValidationError("--on-terminal must not be empty")
    result = watch.run_cycle(dry_run=args.dry_run,
                         on_terminal=args.on_terminal)
    print(json.dumps(result, ensure_ascii=True))
    if "error" in result or result.get("errors"):
        return 1
    return 0


def main(argv=None):
    global DATA_DIR, _BASE_URL_OVERRIDE
    args = build_parser().parse_args(argv)
    if getattr(args, "base_url", None):
        _BASE_URL_OVERRIDE = args.base_url
    if getattr(args, "data_dir", None):
        DATA_DIR = Path(args.data_dir).expanduser()
    try:
        return args.func(args)
    except ConfigError as e:
        print(f"CONFIG ERROR: {e}", file=sys.stderr)
        return 3
    except ValidationError as e:
        print(f"VALIDATION ERROR: {e}", file=sys.stderr)
        return 6
    except LedgerReadError as e:
        print(f"LEDGER ERROR: {e}", file=sys.stderr)
        return 1
    except LockPathError as e:
        print(f"LOCK ERROR: {e}", file=sys.stderr)
        return 1


def main_entry():
    sys.exit(main())


if __name__ == "__main__":
    sys.exit(main())
