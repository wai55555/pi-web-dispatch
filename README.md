# pi-web-dispatch

**Dispatch work from an external orchestrator to fixed [Pi](https://pi.dev)
sessions via [PI WEB](https://github.com/Gang-of-Beads/pi-web), and collect
structured reports mechanically.**

English | [日本語](README.ja.md)

> **Unofficial tool.** pi-web-dispatch is not affiliated with PI WEB, Pi, or
> any orchestrator product. It is a third-party client that talks to a PI WEB
> instance you run yourself.

The sender can be any external orchestrator — for example Muse, Codex,
Claude Code, or Grok Build — or simply a script or a scheduler.
pi-web-dispatch has no dependency on a particular one, and is not affiliated
with any of them. What it adds over sending a raw message:

- **Fixed destinations.** Work is addressed by project key; a registry maps
  each project to one fixed Pi session and working directory. No sending to
  a session id typed from memory.
- **Preflight.** Before sending it checks that the session exists, is idle,
  is running the expected model (optional), is under the project's
  `max_active` limit, and that messages can be fetched with the registry
  cwd (a 404 for a listed session is a `cwd-mismatch` reported before
  dispatch, exit 3). If the destination is busy, the package is queued
  instead of interrupting.
- **Idempotency.** Identical content (project + base + body) is never sent
  twice while a previous dispatch is unfinished, checked against both the
  ledger and the session's existing messages. The ledger check is primary;
  the session-message hash search is a fallback that reads only the tail
  (`limit=400`), so a marker older than the tail may be missed.
- **A ledger.** Every dispatch is an append-only JSONL event stream
  (`queued → sent → replied / blocked / unknown …`). State is derived from
  events; there is no overwrite-style state file to corrupt.
- **Paged collection.** `collect` (and `watch`) reads the session message
  tail (`limit=400`) and pages back with `before=start` until the dispatch
  id is found as a whole token, returning the full accumulated history
  when the id is absent, so long fixed-session histories do not make
  collection slow. Paging is bounded (at most 1000 pages) and rejects
  non-progressing pages. `collect` prefetches sent/unknown targets in
  parallel (8 workers), grouping targets by session so each page is
  fetched once per session; ledger transitions stay serial and one
  session's prefetch failure is isolated to that dispatch.
- **A report contract.** Each package ends with a required structured block
  (`status / commits / tests / decisions / unresolved`) in a compact
  template that `collect` parses mechanically. The block's fields may be on separate lines or all
  on one line after the marker (fields are split by field name up to the
  next marker, honoring only the canonical order
  `status`/`commits`/`tests`/`decisions`/`unresolved` so an earlier field
  name inside a free-text value is not split off). Thin reports
  (`commits`/`decisions`/`unresolved` none, `tests` not-run/empty) include
  the prose before the block as `body_excerpt` (first 600 characters, with
  an ellipsis when truncated), excluding earlier report blocks/template
  echoes and standalone `(hash:...)` lines; verbatim `<...>` placeholder
  fields count as empty and hash markers in field values are ignored for
  the thin check. A reply without the
  block does not advance the state
  during the grace period; once the grace elapses it is settled as
  `abandoned` (no-report).
- **`/goal` mode.** For long spec-implementation work, dispatch a headerless
  `/goal <path>` message so the pi-goal extension actually fires, with
  file-identity (sha256) verification and report recovery from
  `goal_complete`. `--save-first` saves the goal package to the target
  machine, confirms completion, and only then sends `/goal`.
- **Abandonment settling.** If a session is stopped mid-dispatch, a turn
  ends without the structured report, a send never arrived, or a queued
  package lost its queue file, the dispatch would otherwise hold its
  `max_active` slot forever. `collect` (and `flush`/`send` when idle yet
  blocked) settles such dispatches into the terminal `abandoned` state
  once the evidence is conclusive — an aborted tail settles immediately,
  a missing report, missing dispatch message, or undelivered send after a
  30-minute grace period, and a `queued` dispatch whose queue file is gone
  immediately (`queue-lost`) — recording the reason and evidence in the
  ledger.
- **Steer corrections.** `send --steer` delivers a correction or stop
  instruction to a running session immediately, bypassing the queue via
  PI WEB's steer lane, instead of arriving after the work it was meant to
  stop has finished. It carries no report contract and occupies no
  `max_active` slot (terminal `steered` state). Missing-session and
  `expected_model` checks still apply (an `expected_model` that cannot be
  verified because the session is absent from statuses stops a steer). A
  registry cwd mismatch (messages 404) stops a steer with exit 3; a
  preflight failure (PI WEB unreachable, unexpected fetch error, or
  malformed response) stops it with exit 7.
- **Fail-closed guards.** Bodies containing secret-like patterns are
  rejected. A send whose outcome cannot be confirmed is recorded as
  `unknown` and never resent automatically; `collect` settles it by looking
  for the dispatch id in the session. A new `/goal` is never stacked on a
  session with an unfinished one.

## Trust boundary — read this first

PI WEB itself assumes trusted users on a private network: it has no user
accounts, and anyone who can reach it can start agents, open terminals, and
read and write files as that user. pi-web-dispatch inherits that boundary
exactly. **Anyone who can run this tool against your PI WEB can make your Pi
sessions do work, and `--save-first` additionally writes a file to the
target machine through the agent.** Keep PI WEB on localhost, a tailnet/VPN,
an SSH tunnel, or an authenticated reverse proxy — never directly on the
public internet — and consider enabling PI WEB's access token
(`PI_WEB_ACCESS_TOKEN` below) as a second layer.

## Compatibility: internal protocol, one verified version

The HTTP routes used here (`/api/machines/local/sessions/.../operations/apply`,
`/sessions/statuses`, `/sessions/:id/messages`, `/api/pi-web/status`) are
PI WEB's internal client protocol. They are **not a documented public API
and carry no stability guarantee**; a PI WEB update can change them.

Verified against PI WEB **2.202611.10** only. Other versions may work, but
have not been exercised. `pi-web-dispatch doctor` prints the version it
finds and warns when it is not a verified one. Before relying on a new
PI WEB version, test send / collect / goal against a disposable session.

## Install

Requires Python 3.11+. No runtime dependencies (standard library only).

```sh
git clone <this-repo> && cd pi-web-dispatch
pip install .
```

Or run it without installing: `PYTHONPATH=src python3 -m pi_web_dispatch.cli …`
(the module is also directly executable).

## Configure

Configuration is by environment variable, with `--base-url` / `--data-dir`
overrides on the command line:

| Variable | Meaning | Default |
|---|---|---|
| `PI_WEB_BASE_URL` | PI WEB base URL | `http://127.0.0.1:8504` |
| `PI_WEB_ACCESS_TOKEN` | PI WEB access token, sent as `Authorization: Bearer …`; never written to the ledger or logs | unset |
| `PI_WEB_DISPATCH_HOME` | data directory | `$XDG_DATA_HOME/pi-web-dispatch` or `~/.local/share/pi-web-dispatch` |
| `PI_WEB_DISPATCH_DEVICE_ID` | override the generated device id (migration use) | generated once, stored in the data directory |

Standard proxy variables (`HTTPS_PROXY` etc.) are honored by urllib.

The data directory holds `registry.json`, `ledger.jsonl`, `queue/`,
`packages/`, `locks/`, and `state/` (sequence numbers and the device id).
Start from [examples/registry.example.json](examples/registry.example.json):

```json
{
  "projects": {
    "demo-app": {
      "repo": "example/demo-app",
      "cwd": "/home/user/projects/demo-app",
      "session": null,
      "session_policy": "fixed",
      "allowed_types": ["review-fix", "spec-impl", "research", "question"],
      "max_active": 1
    }
  }
}
```

- `cwd` is the working directory **on the PI WEB machine**, as Pi sees it.
- `session: null` plus `register-session` creates the fixed session once and
  records its id. Sessions are never created automatically during `send`,
  and a missing session stops the dispatch instead of being recreated.
- `allowed_types` restricts which dispatch types a project accepts.
- `max_active` caps sent-but-unanswered dispatches per project (default 1:
  strictly serial).
- `expected_model` (optional, `"provider/model-id"`) stops a dispatch when
  the session is running a different model. The tool never switches models;
  the model follows the session's own settings.

## Quick start: paste this to your orchestrator

If your orchestrator can run shell commands — Muse, Codex, Claude Code, Grok Build, or similar — paste this prompt to it, filling in the placeholders:

```text
Set up pi-web-dispatch so you can dispatch work to my Pi sessions through PI WEB.

1. Clone https://github.com/wai55555/pi-web-dispatch and run `pip install .` in it.
2. My PI WEB is at <PI_WEB_BASE_URL> (for example http://127.0.0.1:8504, or a tailnet/VPN URL). If it requires an access token, ask me for it and pass it as PI_WEB_ACCESS_TOKEN; never print the token.
3. Run `pi-web-dispatch doctor` with PI_WEB_BASE_URL set, and show me the result.
4. Create the registry in the data directory from examples/registry.example.json, with one project: key <PROJECT_KEY>, cwd <WORKSPACE_PATH_ON_THE_PI_WEB_MACHINE>. Then run `pi-web-dispatch register-session --project <PROJECT_KEY>`.
5. Send a first test dispatch of type `question` asking the Pi session to report its working directory and current git branch, wait for the structured reply, and show it to me.

Rules: keep max_active at 1 unless I say otherwise. If a send outcome is unknown, never resend it; run `pi-web-dispatch collect` first. Before any long spec-implementation dispatch, show me the package you are about to send.
```

Prefer to set it up yourself? The same steps as shell commands:

```sh
git clone https://github.com/wai55555/pi-web-dispatch
cd pi-web-dispatch && pip install .
export PI_WEB_BASE_URL=http://127.0.0.1:8504   # your PI WEB URL
# export PI_WEB_ACCESS_TOKEN=...               # only if your PI WEB requires one
pi-web-dispatch doctor
mkdir -p ~/.local/share/pi-web-dispatch
cp examples/registry.example.json ~/.local/share/pi-web-dispatch/registry.json
# edit registry.json: project key and cwd (the path as Pi sees it)
pi-web-dispatch register-session --project demo-app
pi-web-dispatch send --project demo-app --type question --body-file question.md --wait 600
pi-web-dispatch collect
```

## Use

```sh
pi-web-dispatch --version                  # print the version
pi-web-dispatch doctor                     # connectivity + version check
pi-web-dispatch register-session --project demo-app

# Asynchronous by default: returns once PI WEB accepts the package
pi-web-dispatch send --project demo-app --type review-fix \
    --base <head-sha> --body-file finding.md

# Wait for the structured reply (interactive use)
pi-web-dispatch send --project demo-app --type question \
    --body-file question.md --wait 600

pi-web-dispatch collect    # collect replies, advance the ledger
pi-web-dispatch status     # unfinished dispatches
pi-web-dispatch flush      # send queued packages whose destination is idle
pi-web-dispatch watch      # one monitor cycle: flush + collect + terminals
```

A typical loop for an orchestrator or scheduler: `collect`, then `flush`,
then decide what to `send` next. There is no daemon; every command is a
one-shot process, and the ledger is the only memory between runs.

For hands-off operation, run `watch` periodically (e.g. every minute from
cron or a systemd timer): each cycle flushes queued dispatches (settling
queued entries whose queue file is gone; malformed queue entries including
non-object `extra`, unsafe ids, symlinked package files, or package paths
outside `packages/<dispatch_id>.txt` are held with an error when their
ledger state is still queued and cleaned up as announced orphans (with a
non-zero exit) when no ledger record exists; missing package files are held
without blocking later entries), collects replies from idle sessions, and
prints terminal
transitions as JSON. If another flush holds
the flush lock, watch skips that cycle's flush instead of blocking terminal
notifications and reports `flushed: false` with a `flush` error. If another
watch cycle holds the watch lock, run output reports `skipped: locked` with
a warning field and exits 0 (a benign overlap with a running cycle).
`watch --on-terminal
CMD` runs CMD for each transition with the transition JSON on stdin, so a
scheduler or agent hook only needs to wake up when something actually
finished. Terminal alerts are ack-based: emitted transitions stay in
`pending` (`first_emit_at`, `last_emit_at`, `emits`) until the relaying
side runs `pi-web-dispatch watch ack <dispatch_id>...`; without an ack
they renotify every 600 seconds with `renotify: true` and `emits`, and
`--on-terminal` runs again. Ack only after relaying the alert or
confirming it was processed; handing off a relay request without
relaying leaves it pending. Do not run `watch ack` from inside
`--on-terminal` (the hook runs while the watch lock is held; the hook
subprocess sets `PI_WEB_DISPATCH_WATCH_IN_HOOK`, and an inner ack fails
immediately without waiting on the lock; only truthy values `1`/`true`/
`yes`/`on` count, and an asynchronous relay that acks after the hook
returns must unset `PI_WEB_DISPATCH_WATCH_IN_HOOK` or set it to `0`/`false`).
`watch ack` waits for the watch lock outside hooks, does not mark ids that
are not pending as notified, and treats a repeated ack as success. `watch
ack` rejects `--dry-run`, `--on-terminal`, and an empty id list as
validation errors. It exits nonzero when any id is not pending or the
state file is missing/invalid; pending ids in the same call are still
acknowledged and written even when another id is not_pending (partial
success), while unknown ids are never marked notified. Sends and flushes are serialized by a shared send lock across idempotency
checks, preflight, and delivery. `--wait` releases the send lock while
waiting (including nested `--save-first` waits), and `--dry-run` skips the
lock. Sessions without `lastActivityAt` use a shorter 60-second collection
throttle. Flush is serialized with manual `flush` by a lock. Terminal
notifications are at-least-once: a non-zero hook exit or exception is
recorded and retried next cycle, state is saved after each successful
notification, and hook output is captured rather than mixed into the JSON.
A missing state file seeds existing terminals (unless the ledger file is
absent, empty, or whitespace-only, in which case seeding is deferred until it
has content so new terminals are not lost; only terminals with
`state_ts + 1 <= seed_cutoff` are seeded, and same-second/newer terminals are
replayed); a corrupt or malformed state file (including `seed_pending` with a
missing/non-finite cutoff) is reported and left untouched instead of replaying
or dropping notifications. While the ledger is missing/empty, flush holds
queue entries with a non-zero exit without deleting or sending them, and
queues with a coexisting `.failed` marker stay held until recovery succeeds.
The state file is only rewritten when its content changes (except the
pre-hook persistability probe, which always rewrites/fsyncs before running
hooks), and `notified` is retained unpruned: state grows linearly with
dispatch history and is fsynced per successful hook, an accepted
at-least-once tradeoff. Ledger read errors suppress watch transitions and
persistence, and `collect`/`flush` return non-zero with unified ledger error
messages (including IO/decode failures). To recover a corrupt file, repair it to valid JSON with
`notified` listing already-notified dispatch ids (and `last_collect` as an
object), or restore a backup; do not delete it while unnotified terminals
exist, because a missing file seeds all current terminals as notified, and
do not reset `notified` to `[]` because that replays all terminal history.
Legacy state files whose `last_collect` values are activity strings are
migrated without changing `notified`; invalid individual `last_collect`
entries are discarded without suppressing notifications. Hooks inherit the
full process environment (including `PI_WEB_ACCESS_TOKEN` if set), capture
stdout/stderr in memory without a size limit, use UTF-8 (replacement
decoding for output) and a 120-second per-hook timeout capped to the
remaining 300-second per-cycle hook budget, killing the hook's process
group; a killpg OSError falls back to proc.kill and drain still runs. Spawn time and post-timeout kill/drain (up to about 5 seconds) can
slightly exceed the nominal budget; failed/deferred transitions are rotated
for the next cycle, and if a state save fails after an individual hook
succeeds the remaining hooks still run for that cycle (at-least-once retry). Descendants that detach via `setsid` may survive, and descendants
that keep stdout/stderr open can delay completion until timeout even after
the hook exits successfully; such a hook is treated as failed and retried
every cycle. Stderr is included in timeout errors when it can be captured. `--dry-run` reports the queued count
and a preview of currently terminal, unnotified transitions without side
effects, state writes, or running hooks; it does not simulate collect or
abandonment transitions (with an invalid state file it previews all current
terminals to help rebuild `notified`, while ledger read errors suppress the
preview and report `preview_deferred`). An empty `--on-terminal` is rejected
at CLI validation before the cycle runs.
`status` is read-only and does not create data directories or lock files;
orphan queue files are reported there, by collect, and by watch, with lock
contention/appearance/open failure surfaced as a deferred check (including
queue counts) and an empty queue returning immediately. Orphan scanning
retries once for a concurrent torn append, treats non-regular lock paths and
lock-open/flock failures as dedicated deferred checks (writer locks also
verify the no-follow regular-file/inode identity, including watch.lock), and re-lists the queue
on lock failure so an emptied queue returns cleanly. `send` rechecks ledger
errors just before queueing/applying (including after `--save-first` waits),
captures an atomic ledger inode/content-prefix snapshot before the gate and
the gate-time history flag (history created and removed entirely while the
baseline was empty is outside this guard); if history existed but the
snapshot is missing/unreadable send refuses before apply, and deletion/
recreation/truncation between snapshot/gate/append is detected, and checks the queue
ledger append under the ledger lock, so a ledger corrupted during apply or
append cannot be extended with a successful-looking record; if a previously
populated ledger vanishes during the operation, the record is refused
(including flush's expected-state path) instead of creating a fresh ledger. When statuses cannot be fetched (including malformed entries or a missing
`statuses` key), reports are still collected without abandonment checks
(throttled within the grace period) and the failure is recorded. Cycle errors (statuses fetch
failure, bad queue/registry entries, failed hooks) appear in the JSON
`errors` array (or a top-level `error`) and make `watch` exit 1.

### `/goal` mode

Prerequisite: the pi-goal extension must be installed for the target
session. A normal package puts the body first, so a body starting with
`/goal` would fire the extension unintentionally; such a body in a
normal dispatch is therefore rejected as a validation error.

```sh
pi-web-dispatch send --project demo-app --type spec-impl \
    --base <head-sha> --body-file goal-package.md \
    --goal --save-first \
    --goal-path /home/user/projects/demo-app/goal-package.md
```

`--body-file` is your local copy of the goal package. With `--save-first`
the tool first dispatches a save instruction, waits for its structured
completion report, and only then sends `/goal`. The `/goal` message embeds
the LF-normalized sha256 of the local copy; the agent must verify the file
on the target machine matches before starting, and stop with
`status: blocked` if it does not. The report is collected from the
`goal_complete` summary (final text may not appear after `goal_complete`),
and a goal ending in `goal_blocked` is collected as `blocked`.

With `--put-first`, the files are placed directly through PI WEB's
workspace file API instead of being transcribed:

```sh
pi-web-dispatch send --project demo-app --type spec-impl \
    --base <head-sha> --body-file goal-package.md \
    --goal --put-first \
    --goal-path /home/user/projects/demo-app/goal-package.md \
    --put-file ./spec.md=/home/user/projects/demo-app/spec.md
```

Placement order is the entry file (`--body-file` to `--goal-path`), each
`--put-file LOCAL=ABSOLUTE_PATH`, then `<goal-path>.manifest.json` last as
the commit point; the manifest lists each placed file's `path`, raw-byte
`sha256`, and `bytes`. Targets must be absolute, contain no whitespace,
no dotfile or dot-folder component (`.git`, `.env`), and end in `.md`,
`.txt`, `.json`, `.yaml`, `.yml`, `.toml`, or `.csv`. Local files must be
strict UTF-8 text and pass the secret-pattern scan. A target outside every
registered workspace is a validation error (exit 6) with no placement or
dispatch; any placement failure aborts with exit 3 and sends no `/goal`.
Placement happens after preflight, and a target path still used by an
unfinished put-first dispatch blocks placement before any PUT. A local
path containing `=` is handled by splitting on the last `=` that yields an
absolute target (ambiguous specs are rejected). Duplicate targets are
compared after path normalization (case-insensitive for Windows drive
paths), and `--dry-run` validates target restrictions, workspace
resolution, target conflicts, and existing-file conflicts without placing
anything. An identical existing file (matching size and sha256, or a
truncated readback whose returned content matches the local prefix)
counts as already placed; a differing existing file aborts unless
`--put-overwrite` is given. If a later PUT fails, files newly created by
that run are deleted again (pre-existing files are never deleted).
The short `/goal` message instructs verifying every manifest file's sha256
and byte count before starting (mismatch or absence means no work and
`status: blocked`). `--put-first` requires `--goal` and cannot be combined
with `--save-first` or `--steer`. The ledger detail records
`manifest_path` and the placed targets. `--save-first` remains the
small-file fallback.

### Known limitations

- `flush`'s unfinished-`/goal` check and `--wait` polling read only the
  message tail (`limit=400`); a goal marker or report pushed out of the
  tail by a very long dispatch can be missed by those checks (collect
  pages back and still settles the dispatch).
- The put-first target-conflict check only sees unfinished
  (`queued`/`sent`/`unknown`) put-first dispatches in this ledger.
  Terminal states such as `blocked`/`abandoned`/`cancelled` do not prove
  the goal stopped, and goals started outside this tool or in another
  ledger are outside the check.
- If a put-first dispatch places files but its ledger append fails, those
  files are visible on the target machine but not to the target-conflict
  check; repair the ledger and inspect/remove the files as needed.
- Partial placement rollback deletes only files newly created by the
  failed run; a pre-existing file overwritten with `--put-overwrite` is
  not restored if a later file fails.

### Exit codes

| Code | Meaning |
|---|---|
| 0 | ok (accepted, duplicate detected, dry-run, collect/status/flush/watch/doctor ok) |
| 1 | errors recorded (`watch`/`status` cycle errors in JSON/stderr, including ledger read errors, orphan queue files, and queue-listing errors; `watch ack` returns 1 for not_pending ids, a missing/invalid watch state, or an ack invoked inside an `--on-terminal` hook; `send` refuses non-dry-run applies when the ledger has read errors and reports dry-run ledger errors; `collect`/`flush` ledger read errors, queue-listing/quarantine errors, held queue files while the ledger is missing/empty, announced orphan removal, and invalid/malformed queue entries held or skipped with an error, including held bad-meta entries whose dispatch is still queued) |
| 2 | `--wait` timed out; the dispatch was accepted and stays `sent` |
| 3 | configuration errors on the `send` / `--steer` / `doctor` paths (unknown project, unregistered or missing session, registry cwd mismatch, `expected_model` mismatch, active `/goal`, doctor unreachable), an apply refused by PI WEB on send/steer (non-delivery confirmed; restore or replace the session before resending), or a put-first placement failure or target conflict on send or `--dry-run` (no `/goal` sent; tail/paging bounds still apply to message reads) |
| 4 | queued (destination busy, `max_active` reached, or PI WEB unreachable) |
| 5 | send outcome unknown; recorded as `unknown`, never resent automatically |
| 6 | package validation error (including put-first target restrictions, local file UTF-8/secret checks, duplicate targets, ambiguous `--put-file` specs, and targets outside every registered workspace) or `watch ack` validation error (`--dry-run`/`--on-terminal` combined with ack, or an empty id list) |
| 7 | `--steer` not sent because preflight failed (PI WEB unreachable, unexpected fetch error, or malformed response; steer is never queued) |

## Design

See [docs/design.md](docs/design.md) for the state machine, the report
contract, and why unknown sends are never resent.

## Acknowledgements

Built on [PI WEB](https://github.com/Gang-of-Beads/pi-web) by the Gang of
Beads contributors (MIT). This tool contains no PI WEB code; it only speaks
HTTP to an instance you run. Thanks also to the Pi coding agent project.

## License

MIT. See [LICENSE](LICENSE).
