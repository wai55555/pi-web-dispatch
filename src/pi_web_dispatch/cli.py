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
       completion, and then send /goal, all in one command.)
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
  0  ok (accepted, duplicate detected, dry-run, collect/status/flush/doctor ok)
  2  --wait timed out (the dispatch itself was accepted; state stays "sent")
  3  configuration error (unknown project, unregistered/missing session,
     model mismatch, active /goal, doctor could not reach pi-web)
  4  queued (destination busy, or max_active reached, or pi-web unreachable)
  5  send outcome unknown (recorded as "unknown"; never resent automatically)
  6  package validation error
"""
import argparse
import fcntl
import hashlib
import json
import os
import re
import sys
import time
import urllib.parse
import urllib.request
import uuid
from pathlib import Path

from . import __version__

# ---------------------------------------------------------------- pi-web connection
DEFAULT_BASE_URL = "http://127.0.0.1:8504"
MACHINE = "local"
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
    generated = f"pi-web-dispatch-{uuid.uuid4().hex[:16]}"
    tmp = p.with_suffix(".tmp")
    tmp.write_text(generated + "\n", encoding="utf-8")
    os.replace(tmp, p)
    return generated


# ---------------------------------------------------------------- registry
def load_registry():
    p = registry_path()
    if not p.exists():
        raise ConfigError(f"registry not found: {p}")
    return json.loads(p.read_text(encoding="utf-8"))


def get_project(registry, key):
    proj = registry.get("projects", {}).get(key)
    if proj is None:
        raise ConfigError(f"project not in registry: {key}")
    return proj


def save_registry(registry):
    """Rewrite registry.json atomically (tmp + os.replace)."""
    _ensure_dirs()
    tmp = registry_path().with_suffix(".json.tmp")
    tmp.write_text(json.dumps(registry, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, registry_path())


# ---------------------------------------------------------------- ledger
EVENTS = ("drafted", "queued", "sent", "replied", "verified",
          "blocked", "unknown", "cancelled", "closed")
TERMINAL_STATES = ("closed", "cancelled")


def append_ledger(dispatch_id, project, session, event, detail=None):
    """Append one line to the ledger (append-only; no overwrite state file)."""
    _ensure_dirs()
    rec = {
        "ts": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "dispatch_id": dispatch_id,
        "project": project,
        "session": session,
        "event": event,
        "detail": detail or {},
    }
    with open(ledger_path(), "a", encoding="utf-8") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    return rec


def read_ledger():
    p = ledger_path()
    if not p.exists():
        return []
    out = []
    for line in p.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line:
            out.append(json.loads(line))
    return out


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
        det = ev.get("detail") or {}
        for k in ("content_hash", "base", "type", "mode", "goal_path"):
            if k in det:
                st[k] = det[k]
        if ev["event"] == "replied":
            st["report"] = det.get("report")
    return states


def active_count(states, project):
    """Count of sent-but-unanswered dispatches for a project (for max_active)."""
    return sum(1 for s in states.values()
               if s.get("project") == project and s.get("state") in ("sent", "unknown"))


def find_duplicate(states, content_hash):
    """Return an unfinished dispatch with the same content_hash, if any (idempotency)."""
    for s in states.values():
        if s.get("content_hash") == content_hash and s.get("state") not in TERMINAL_STATES:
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

REPORT_BLOCK_SPEC = """\
  [pi-dispatch-report] id:{dispatch_id}
  status: done | partial | blocked
  commits: <sha, ...> | none
  tests: <summary of tests run and their results> | not-run
  decisions: <finding-id>=adopted | <finding-id>=rejected:<reason>, separated by ; | none
  unresolved: <remaining items, separated by ;> | none"""


class ConfigError(Exception):
    pass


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


def validate_body(body, dtype, allowed_types):
    """Validate a package body; raise ValidationError on any problem."""
    if dtype not in allowed_types:
        raise ValidationError(
            f"type {dtype!r} is not allowed for this project (allowed: {sorted(allowed_types)})")
    if not body or not body.strip():
        raise ValidationError("body is empty")
    for pat in SECRET_PATTERNS:
        if pat.search(body):
            raise ValidationError(f"possible secret detected in body: {pat.pattern}")


def build_package(dispatch_id, dtype, project, base, content_hash, body):
    """Assemble the fixed structure: header + body + report-contract footer."""
    header = (f"[pi-dispatch] id:{dispatch_id} type:{dtype} project:{project} "
              f"base:{base} hash:{content_hash[:12]}")
    footer = (
        "Report contract: the final report must include status "
        "(done/partial/blocked), commits, test results, and unresolved items, "
        "and must quote this id at the top.\n"
        "The final report must end with the following structured block:\n"
        + REPORT_BLOCK_SPEC.format(dispatch_id=dispatch_id)
    )
    return f"{header}\n---\n{body.rstrip()}\n---\n{footer}\n"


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
        + "On completion, include the following structured block, filled in "
        "with values and keeping the exact line format, in the goal_complete "
        "summary (not in final text). If you cannot complete the work or need "
        "a decision, write status: blocked with the reason in the summary "
        "and stop:\n"
        + REPORT_BLOCK_SPEC.format(dispatch_id=dispatch_id).replace("  ", "")
        + f"\n(hash:{content_hash[:12]})\n"
    )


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


def fetch_messages(session, cwd):
    q = urllib.parse.urlencode({"cwd": cwd})
    res = call("GET", f"/api/machines/{MACHINE}/sessions/{session}/messages?{q}")
    return res.get("messages", [])


def fetch_statuses():
    res = call("GET", f"/api/machines/{MACHINE}/sessions/statuses")
    return {s["sessionId"]: s for s in res.get("statuses", [])}


def session_busy(status_entry):
    if status_entry is None:
        return False
    if status_entry.get("isStreaming"):
        return True
    phase = (status_entry.get("activity") or {}).get("phase")
    return phase not in (None, "idle")


# ---------------------------------------------------------------- seq state
def load_seq():
    p = seq_path()
    if p.exists():
        try:
            return json.loads(p.read_text(encoding="utf-8"))
        except Exception:
            return {}
    return {}


def save_seq(state):
    """Write seq state atomically (tmp + os.replace). Caller holds the lock."""
    _ensure_dirs()
    tmp = seq_path().with_suffix(".json.tmp")
    tmp.write_text(json.dumps(state), encoding="utf-8")
    os.replace(tmp, seq_path())


# ---------------------------------------------------------------- sending
def apply_message(session, cwd, text):
    """Send one message via operations/apply. Returns "applied" | "unknown".

    Seq state is read/written under a per-session lock. On communication
    errors or repeated non-applied results, return "unknown" without
    resending (see docs/design.md).
    """
    _ensure_dirs()
    lock_path = locks_dir() / f"{session}.lock"
    with open(lock_path, "a+") as lf:
        fcntl.flock(lf, fcntl.LOCK_EX)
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
                                                   "sentAt": int(time.time() * 1000)}],
                               })
                except Exception:
                    return "unknown"
                results = res.get("results") or [{}]
                if results[0].get("status") == "applied":
                    state[session] = seq + 1
                    save_seq(state)
                    return "applied"
                standing = (res.get("standing") or {}).get("appliedThrough")
                if standing is None or int(standing) == seq:
                    break
                seq = int(standing)
            return "unknown"
        finally:
            fcntl.flock(lf, fcntl.LOCK_UN)


def preflight(project_key, proj, states):
    """Pre-send checks. Returns (outcome, reason) where outcome is one of
    "ok" | "queue" | "missing" | "model-mismatch"
    (unreachability is raised as an exception).
    """
    session = proj.get("session")
    if not session:
        raise ConfigError(
            f"project {project_key} has no registered session; "
            "create one with register-session (fixed-session policy: "
            "sessions are never created automatically)")
    statuses = fetch_statuses()  # raises if unreachable; caller handles it
    entry = statuses.get(session)
    if entry is None:
        # Not in statuses: confirm existence by fetching messages
        try:
            fetch_messages(session, proj["cwd"])
        except Exception:
            return "missing", "session does not exist"
    expected_model = proj.get("expected_model")
    if expected_model and entry is not None:
        model = entry.get("model") or {}
        actual = f"{model.get('provider')}/{model.get('id')}"
        if actual != expected_model:
            return "model-mismatch", (
                f"session model differs from expected_model "
                f"(expected {expected_model}, actual {actual}); "
                "switch the model back or fix expected_model in the registry")
    if session_busy(entry):
        return "queue", "destination session is busy"
    if active_count(states, project_key) >= int(proj.get("max_active", 1)):
        return "queue", "max_active reached"
    return "ok", ""


def queue_package(dispatch_id, project_key, proj, dtype, base, content_hash, package_text, reason, extra=None):
    """Store a package in the queue and record "queued" in the ledger."""
    _ensure_dirs()
    pkg_path = packages_dir() / f"{dispatch_id}.txt"
    pkg_path.write_text(package_text, encoding="utf-8")
    meta = {
        "dispatch_id": dispatch_id, "project": project_key,
        "session": proj.get("session"), "type": dtype, "base": base,
        "content_hash": content_hash, "package_file": str(pkg_path),
        "extra": extra or {},
    }
    (queue_dir() / f"{dispatch_id}.json").write_text(
        json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8")
    append_ledger(dispatch_id, project_key, proj.get("session"), "queued",
                  {"content_hash": content_hash, "base": base, "type": dtype,
                   "reason": reason, **(extra or {})})
    return meta


def deliver(dispatch_id, project_key, proj, dtype, base, content_hash, package_text, extra=None):
    """Actually send, assuming preflight passed. Returns "sent" | "unknown"."""
    outcome = apply_message(proj["session"], proj["cwd"], package_text)
    if outcome == "applied":
        _ensure_dirs()
        (packages_dir() / f"{dispatch_id}.txt").write_text(package_text, encoding="utf-8")
        append_ledger(dispatch_id, project_key, proj["session"], "sent",
                      {"content_hash": content_hash, "base": base, "type": dtype,
                       **(extra or {})})
        return "sent"
    append_ledger(dispatch_id, project_key, proj["session"], "unknown",
                  {"content_hash": content_hash, "base": base, "type": dtype,
                   "reason": "could not confirm the apply result (not resent)",
                   **(extra or {})})
    return "unknown"


# ---------------------------------------------------------------- report parsing
REPORT_MARKER = "[pi-dispatch-report]"


def parse_report(text, dispatch_id):
    """Parse the structured report block; None if absent."""
    if REPORT_MARKER not in text or f"id:{dispatch_id}" not in text:
        return None
    idx = text.rfind(REPORT_MARKER)
    block = text[idx:]
    report = {}
    for line in block.splitlines()[1:]:
        m = re.match(r"\s*(status|commits|tests|decisions|unresolved)\s*:\s*(.*)", line)
        if m:
            report[m.group(1)] = m.group(2).strip()
    # Only a single status value counts, so the contract template itself
    # (status: done | partial | blocked) is never mistaken for a reply
    if report.get("status") not in ("done", "partial", "blocked"):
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
    if "Goal complete" in text and f"id:{dispatch_id}" in text:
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
        did = re.search(r"\[pi-dispatch-report\] id:([0-9a-f]{16})", txt)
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
            msgs = fetch_messages(session, cwd)
            if find_report(msgs, dispatch_id):
                for msg in msgs:
                    if msg.get("role") not in ("assistant", "toolResult"):
                        continue
                    txt = message_text(msg)
                    if f"id:{dispatch_id}" in txt and (
                            parse_report(txt, dispatch_id)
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


# ---------------------------------------------------------------- subcommands
def cmd_send(args):
    registry = load_registry()
    proj = get_project(registry, args.project)
    body = Path(args.body_file).read_text(encoding="utf-8")
    validate_body(body, args.type, proj.get("allowed_types", []))
    if getattr(args, "save_first", False) and not args.goal:
        raise ValidationError("--save-first must be combined with --goal")
    if args.goal:
        validate_goal_path(args.goal_path)
    elif body.lstrip().startswith("/goal"):
        # With the header of a normal package, /goal is not at the start of
        # the message and the extension never fires. Use --goal instead.
        raise ValidationError(
            "body starts with /goal; in a normal dispatch the header comes "
            "first and /goal never fires. Use --goal --goal-path <path>")

    hash_body = body + "\n--goal--\n" + args.goal_path if args.goal else body
    content_hash = compute_content_hash(args.project, args.base, hash_body)
    states = derive_states(read_ledger())

    # Idempotency (ledger): do not resend identical unfinished content
    dup = find_duplicate(states, content_hash)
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
        save_file.write_text(save_body, encoding="utf-8")
        import argparse as _ap
        save_args = _ap.Namespace(
            project=args.project, type=args.type, base=args.base,
            body_file=str(save_file), wait=getattr(args, "save_wait", 600),
            dry_run=False, goal=False, goal_path="", save_first=False,
            save_wait=getattr(args, "save_wait", 600))
        rc = cmd_send(save_args)
        if rc != 0:
            print(f"ABORT: save dispatch did not complete; /goal not sent (rc={rc})",
                  file=sys.stderr)
            return rc
        cmd_collect(_ap.Namespace())
        save_hash = compute_content_hash(args.project, args.base, save_body)
        save_state = next((st for st in derive_states(read_ledger()).values()
                           if st.get("content_hash") == save_hash), None)
        if not save_state or save_state.get("state") != "replied" \
                or (save_state.get("report") or {}).get("status") != "done":
            print("ABORT: could not confirm the save report; /goal not sent. "
                  "Run collect and retry", file=sys.stderr)
            return 2
        print(f"SAVED: confirmed save to {args.goal_path}")

    dispatch_id = uuid.uuid4().hex[:16]
    extra = {"mode": "goal", "goal_path": args.goal_path} if args.goal else {}
    if args.goal:
        package_text = build_goal_message(dispatch_id, args.goal_path, content_hash, body)
    else:
        package_text = build_package(dispatch_id, args.type, args.project,
                                     args.base, content_hash, body)

    if args.dry_run:
        print(f"DRY-RUN project={args.project} session={proj.get('session')} "
              f"dispatch_id={dispatch_id} hash={content_hash[:12]}")
        try:
            outcome, reason = preflight(args.project, proj, states)
            print(f"preflight: {outcome} {reason}")
            # Also show the existing-message idempotency check
            if proj.get("session"):
                msgs = fetch_messages(proj["session"], proj["cwd"])
                hit = any(f"hash:{content_hash[:12]}" in message_text(m) for m in msgs)
                print(f"session-message hash check: {'duplicate found' if hit else 'no duplicate'}")
        except Exception as e:
            print(f"preflight: unreachable ({e})")
        print("--- package head ---")
        print("\n".join(package_text.splitlines()[:6]))
        return 0

    if not proj.get("session"):
        raise ConfigError(
            f"project {args.project} has no registered session; "
            "create one with register-session")

    # Idempotency (existing session messages): hash marker already present
    try:
        msgs = fetch_messages(proj["session"], proj["cwd"])
    except Exception:
        msgs = []
    if any(f"hash:{content_hash[:12]}" in message_text(m) for m in msgs):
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

    try:
        outcome, reason = preflight(args.project, proj, states)
    except Exception as e:
        # Unreachable: do not send; leave it in the queue
        queue_package(dispatch_id, args.project, proj, args.type, args.base,
                      content_hash, package_text, f"pi-web unreachable: {e}", extra)
        print(f"QUEUED: dispatch {dispatch_id} queued (pi-web unreachable)")
        return 4
    if outcome in ("missing", "model-mismatch"):
        suffix = "not recreated automatically" if outcome == "missing" else "nothing was sent"
        print(f"ERROR: {reason} (project {args.project}, session={proj['session']}); "
              f"{suffix}", file=sys.stderr)
        return 3
    if outcome == "queue":
        queue_package(dispatch_id, args.project, proj, args.type, args.base,
                      content_hash, package_text, reason, extra)
        print(f"QUEUED: dispatch {dispatch_id} queued ({reason})")
        return 4

    result = deliver(dispatch_id, args.project, proj, args.type, args.base,
                     content_hash, package_text, extra)
    if result == "unknown":
        print(f"UNKNOWN: could not confirm the send result for dispatch "
              f"{dispatch_id}; not resending. Run collect to settle it",
              file=sys.stderr)
        return 5
    print(f"SENT: dispatch {dispatch_id} (project={args.project}, "
          f"session={proj['session']}, hash={content_hash[:12]})")

    if args.wait:
        reply = wait_for_reply(proj["session"], proj["cwd"], dispatch_id, args.wait)
        if reply is None:
            print("TIMEOUT: reply wait limit reached (state remains sent)", file=sys.stderr)
            return 2
        print(reply)
    return 0


def cmd_collect(args):
    registry = load_registry()
    events = read_ledger()
    states = derive_states(events)
    targets = [s for s in states.values() if s.get("state") in ("sent", "unknown")]
    if not targets:
        print("collect: no uncollected dispatches")
        return 0
    # Fetch messages once per session
    msg_cache = {}
    rows = []
    for st in targets:
        proj = get_project(registry, st["project"])
        session = st.get("session") or proj.get("session")
        if session not in msg_cache:
            msg_cache[session] = fetch_messages(session, proj["cwd"])
        msgs = msg_cache[session]
        texts = [message_text(m) for m in msgs]
        did = st["dispatch_id"]
        cur = st["state"]
        note = ""
        if cur == "unknown":
            if any(f"id:{did}" in t for t in texts):
                append_ledger(did, st["project"], session, "sent",
                              {"confirmed_by": "collect"})
                cur = "sent"
                note = "settled unknown->sent"
            else:
                note = "not found in session"
                rows.append((did, st["project"], cur, note))
                continue
        report = find_report(msgs, did)
        if report:
            append_ledger(did, st["project"], session, "replied", {"report": report})
            cur = "replied"
            note = f"status={report.get('status')} decisions={report.get('decisions')}"
            if report.get("status") == "blocked":
                append_ledger(did, st["project"], session, "blocked", {"report": report})
                cur = "blocked"
        else:
            note = note or "awaiting reply"
        rows.append((did, st["project"], cur, note))
    print(f"{'dispatch_id':<18} {'project':<16} {'state':<9} note")
    for did, proj_key, state, note in rows:
        print(f"{did:<18} {proj_key:<16} {state:<9} {note}")
    return 0


def cmd_status(args):
    states = derive_states(read_ledger())
    open_states = {k: v for k, v in states.items()
                   if v.get("state") not in TERMINAL_STATES}
    if not open_states:
        print("status: no unfinished dispatches")
        return 0
    print(f"{'dispatch_id':<18} {'project':<16} {'state':<9} {'mode':<6} {'base':<10} updated")
    for st in sorted(open_states.values(), key=lambda s: s.get("updated") or ""):
        print(f"{st['dispatch_id']:<18} {str(st.get('project')):<16} "
              f"{str(st.get('state')):<9} {str(st.get('mode') or '-'):<6} "
              f"{str(st.get('base')):<10} {st.get('updated')}")
    return 0


def cmd_flush(args):
    registry = load_registry()
    states = derive_states(read_ledger())
    qfiles = sorted(queue_dir().glob("*.json")) if queue_dir().exists() else []
    if not qfiles:
        print("flush: queue is empty")
        return 0
    for qf in qfiles:
        meta = json.loads(qf.read_text(encoding="utf-8"))
        proj = get_project(registry, meta["project"])
        # Clean up queue leftovers for dispatches that already moved on
        cur = states.get(meta["dispatch_id"], {}).get("state")
        if cur in ("sent", "replied", "verified", "blocked", "closed"):
            qf.unlink()
            continue
        try:
            outcome, reason = preflight(meta["project"], proj, states)
        except Exception as e:
            print(f"flush: {meta['dispatch_id']} held (unreachable: {e})")
            continue
        if outcome != "ok":
            print(f"flush: {meta['dispatch_id']} held ({reason})")
            continue
        if (meta.get("extra") or {}).get("mode") == "goal":
            try:
                active = active_goal_id(fetch_messages(proj["session"], proj["cwd"]))
            except Exception:
                active = None
            if active:
                print(f"flush: {meta['dispatch_id']} held (unfinished /goal in session)")
                continue
        package_text = Path(meta["package_file"]).read_text(encoding="utf-8")
        result = deliver(meta["dispatch_id"], meta["project"], proj, meta["type"],
                         meta["base"], meta["content_hash"], package_text,
                         meta.get("extra") or {})
        if result == "sent":
            qf.unlink()
            states = derive_states(read_ledger())
            print(f"flush: sent {meta['dispatch_id']}")
        else:
            qf.unlink()
            print(f"flush: {meta['dispatch_id']} became unknown (not resent)")
    return 0


def cmd_register_session(args):
    registry = load_registry()
    proj = get_project(registry, args.project)
    if proj.get("session"):
        print(f"session already registered: {proj['session']}")
        return 0
    created = call("POST", f"/api/machines/{MACHINE}/sessions", {"cwd": proj["cwd"]})
    sid = created["id"]
    proj["session"] = sid
    save_registry(registry)
    print(f"REGISTERED: project={args.project} session={sid}")
    return 0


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
    p.add_argument("--goal", action="store_true",
                   help="/goal mode: send a headerless /goal message")
    p.add_argument("--goal-path", default="",
                   help="absolute path of the goal package on the target "
                        "machine (required with --goal)")
    p.add_argument("--save-first", action="store_true",
                   help="save the goal package to the target machine and "
                        "confirm completion before sending /goal")
    p.add_argument("--save-wait", type=int, default=600,
                   help="--save-first save-completion wait limit in seconds (default 600)")
    p.set_defaults(func=cmd_send)

    p = sub.add_parser("collect", help="collect Pi replies and advance the ledger")
    p.set_defaults(func=cmd_collect)

    p = sub.add_parser("status", help="list unfinished dispatches")
    p.set_defaults(func=cmd_status)

    p = sub.add_parser("flush", help="send queued packages that can go now")
    p.set_defaults(func=cmd_flush)

    p = sub.add_parser("register-session",
                       help="create a fixed session and register it for a project")
    p.add_argument("--project", required=True)
    p.set_defaults(func=cmd_register_session)

    p = sub.add_parser("doctor",
                       help="check pi-web connectivity and version compatibility")
    p.set_defaults(func=cmd_doctor)
    return ap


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


def main_entry():
    sys.exit(main())


if __name__ == "__main__":
    sys.exit(main())
