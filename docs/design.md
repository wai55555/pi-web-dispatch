# pi-web-dispatch design

pi-web-dispatch turns ad-hoc message sending into a reusable tool: an
external orchestrator (any agent, script, or scheduler) dispatches work
packages to fixed Pi sessions through PI WEB, and collects structured
reports mechanically. It was built for a review loop in which an
orchestrator reviews pull requests and sends fix instructions to Pi, but
nothing in the design is specific to that use.

## Goals and non-goals

Goals:

- Resolve destinations (project → Pi session / working directory) in one
  place, so work cannot go to the wrong session.
- Make a pre-send state check mandatory (is Pi busy? is a human using the
  session? is it running the expected model?).
- Fix the package format, and validate before sending.
- Record dispatches in a ledger and collect replies separately from sending,
  so neither depends on anyone's memory.
- Structurally prevent double sends, misdelivery, and resending a dispatch
  whose outcome is unknown.

Non-goals:

- The tool writes no code and nothing to GitHub; that is Pi's side of the work.
- It does not guarantee the correctness of Pi's replies; verification is the
  orchestrator's review step.
- It does not modify PI WEB. It speaks HTTP to an instance the user runs,
  using PI WEB's internal client protocol (see "Compatibility" in the README).

## PI WEB surface used

- Create session: `POST /api/machines/local/sessions` (body: `cwd`)
- Read messages: `GET /api/machines/local/sessions/<id>/messages?cwd=...`
  (optional `limit` returns the tail, optional `before` pages older; the
  response carries `messages`, `start`, and `total`)
- Send: `POST /api/machines/local/sessions/<id>/operations/apply`
  - body: `{cwd, deviceId, ackedThrough, operations: [{kind: "message",
    seq, clientMessageId, text, sentAt}]}`
  - `seq` is a per-device sequence number kept by this tool. If it drifts,
    the response's `standing.appliedThrough` resynchronizes it (up to 4 tries).
  - `results[0].status` may also be `refused` (for example an archived
    read-only session, observed with `httpStatus` 400 and error text):
    deterministic non-delivery, recorded as `abandoned`/`refused` without
    advancing the saved seq.
- Read statuses: `GET /api/machines/local/sessions/statuses`
  → `{sessionId, isStreaming, activity.phase, model}`
- Workspace file placement (put-first):
  `GET /api/machines/local/projects`, then
  `GET /api/machines/local/projects/<projectId>/workspaces`, then
  `PUT /api/machines/local/projects/<projectId>/workspaces/<workspaceId>/file?path=<relative>&overwrite=false`
  with raw bytes, and `GET .../file?path=<relative>` for readback. Success
  requires HTTP 200 with the response `size` equal to the byte length; an
  already-exists answer is verified by readback (same size and matching
  sha256, or a truncated readback).
- Version: `GET /api/pi-web/status` (used by `doctor`)

These routes are PI WEB's internal client protocol, not a documented public
API. Verified against PI WEB 2.202611.10 only.

## Layout

A single CLI (Python standard library only) plus data files in a data
directory (`--data-dir` / `PI_WEB_DISPATCH_HOME`, default
`$XDG_DATA_HOME/pi-web-dispatch` or `~/.local/share/pi-web-dispatch`):

```
<data-dir>/
  registry.json   destination table (maintained by hand)
  ledger.jsonl    dispatch ledger (append-only, one event per line)
  queue/          packages waiting to send (busy destination, etc.)
  packages/       copies of sent packages, per dispatch_id
  locks/          per-session exclusion locks
  state/          seq numbers and the generated device id
```

Subcommands:

- `send`: validate the package, run preflight, dispatch. Asynchronous by
  default: returns once PI WEB accepts the package. `--wait N` waits for the
  structured reply (interactive use).
- `collect`: check uncollected dispatches against the session's messages and
  advance the ledger. It reads the tail 400 and pages back with
  `before=start` until the dispatch id appears as a whole token (or the
  head is reached), returning the accumulated full history if the id is
  never found; watch's reconcile uses the same fetch when messages are not
  supplied. Paging rejects non-progressing pages (`start` not decreasing),
  repeated starts, and more than `MAX_MESSAGE_FETCH_PAGES` (1000) pages.
  `collect` prefetches messages for all sent/unknown targets with a thread
  pool of 8 workers, grouping targets by session so each page is fetched
  once per session; ledger transitions in reconcile stay serial and a
  prefetch failure is isolated per dispatch by the existing per-dispatch
  error handling so the rest of the collect continues. States are read
  before the parallel prefetch; a dispatch settled or changed while
  prefetch is in flight is protected by the conditional ledger appends
  (`append_ledger_if_current` expected states), so stale prefetch data
  cannot overwrite a concurrent transition (the row may show a stale note
  until the next cycle).
- `status`: list unfinished dispatches.
- `flush`: send queued packages whose destination is now idle.
- `register-session`: create a project's fixed session once and record it.
- `doctor`: connectivity and PI WEB version check.

There is no daemon. A scheduler or orchestrator loop runs `collect`, then
`flush`, then decides the next `send`. The ledger is the only memory between
runs.

Watch terminal alerts are ack-based: transitions emitted by `watch` enter
`pending` (first_emit_at/last_emit_at/emits) and move to `notified` only
after `pi-web-dispatch watch ack <dispatch_id>...`. Unacked alerts
renotify every 600 seconds with `renotify`/`emits` and re-run
`--on-terminal`; pending emits are only advanced when a hook actually
runs (deferred/never-run hooks keep their first-delivery count), and a
manual hook-less watch cycle preserves `hook_deferred` retries and their
pending timer while still creating/advancing a pending entry for
manually delivered deferred ids so they can be acked (markers match the
actual delivery count). Ack waits for the watch lock, ignores ids that
are not pending (without marking them notified; the CLI exits nonzero
when any id is not pending, and pending ids in a mixed call are still
acknowledged and written as a partial success), rejects
`--dry-run`/`--on-terminal`/no-id invocations as validation errors, and
treats a repeated ack as success. `ack` from inside an `--on-terminal`
hook is refused immediately (the hook subprocess has
`PI_WEB_DISPATCH_WATCH_IN_HOOK` set; only `1`/`true`/`yes`/`on` count as
true, and an asynchronous relay that acks after the hook returns must
unset it or set it to `0`/`false`) instead of deadlocking on the held
watch lock; ack only after the hook returns.

## Registry

```json
{
  "projects": {
    "<project-key>": {
      "repo": "<owner>/<name>",
      "cwd": "/path/on/the/pi-web/machine",
      "session": "<session-id or null>",
      "session_policy": "fixed",
      "allowed_types": ["review-fix", "spec-impl", "research", "question"],
      "max_active": 1,
      "expected_model": "provider/model-id"
    }
  }
}
```

- Dispatches are addressed by project key only; raw session ids are not a
  normal input. A project not in the registry cannot be sent to.
- `session_policy: fixed` with `max_active: 1` is the intended default: one
  fixed session per project, strictly serial. Sessions are created only by
  `register-session`, never implicitly during `send`, and a missing session
  stops the dispatch rather than being recreated — the fixed-session
  assumption breaking should be loud, not papered over.
- `expected_model` is optional. When set, a session running a different
  model stops the dispatch. The tool never switches models. If the session
  is absent from statuses, a normal send cannot verify the model and
  proceeds after the existence check, while `--steer` refuses because it
  cannot verify the model. Session ids are validated before being used in
  URLs or lock paths, and project cwd/max_active values are validated.

## Package format

A normal dispatch is a fixed structure: header, body, report-contract footer.

```
[pi-dispatch] id:<dispatch_id> type:<type> project:<key> base:<sha> hash:<hash12>
---
<body: background, target, rationale, acceptance criteria, prohibitions>
---
Report contract: ...
  [pi-dispatch-report] id:<dispatch_id>
  status: <exactly one of done|partial|blocked>
  commits:<sha,...|none>
  tests:<summary|not-run>
  decisions:<ID=adopted|ID=rejected:reason;...|none>
  unresolved:<items;...|none>
```

- `dispatch_id` is a random 16-hex id. The idempotency key is separate: a
  content hash over project + base + body.
- `decisions` is where Pi reports, per finding, whether a suggestion sent as
  a proposal was adopted or rejected with a reason.
- All fields may also sit on one line after the marker, for example
  `[pi-dispatch-report] id:<id> status: done commits: <sha> tests: ...
  decisions: ... unresolved: ...`. The segment after the marker is split by
  field name (`status|commits|tests|decisions|unresolved`), stopping at the
  next marker, so a single-line report produces the same fields as the
  multi-line form. Splitting honors only the canonical field order
  (status → commits → tests → decisions → unresolved): a field name
  earlier than or equal to the current field inside a value (for example
  `unresolved: status: unknown` or a repeated `commits:`) stays in that
  value, and each field is taken at its first occurrence in that order.
  Closing and id-bearing markers, literal-`\n` fallback,
  other-id rejection, template-echo rejection (status containing `|` or
  `<`), status synonyms, and unknown status with filled fields as partial
  all still apply. `decisions`/`unresolved` remain free text on a line of
  their own (earlier field names inside their value are not split off).
- `collect` advances a dispatch to `replied` only when this block is present
  with a single status value. The contract template itself
  (`status: <exactly one of done|partial|blocked>`, or the copied choice
  notation) is never mistaken for a reply. A thin report (commits,
  decisions, and unresolved all `none`; tests `not-run`, `none`, or empty)
  carries the first 600 characters of the prose before the block as
  `body_excerpt` (with `…` when longer); rich reports do not, to avoid
  duplication. A trailing `(hash:...)` marker copied into a field value is
  stripped before the thin check, verbatim `<...>` template placeholders
  count as empty, and earlier report blocks / template echoes (from a
  marker line through its report-like lines and standalone hash line) are
  removed so they do not occupy the excerpt; ordinary prose that merely
  mentions a marker or starts with a field-like word is preserved. The
  excerpt is stored in the ledger report and included in watch terminal
  payloads.
- Bodies containing secret-like patterns (common token/key shapes) are
  rejected before sending. Credentials do not belong in packages.

Parser boundaries (precise ownership rules): an id token naming another
dispatch anywhere on the marker line (before or after the marker) blocks the
block regardless of any own id elsewhere. A preceding-id lookup scans only
the up to 5 lines immediately before the marker line; any other-id token on
those lines blocks, a dedicated own-id line validates the block, and an own
id mention in prose does not validate it. Internal non-field lines (prose,
continuation lines, dedicated header lines) are all scanned: any other-id
token blocks the block, a dedicated own-id line validates it, and an own-id
mention in prose does not validate it. Field-line values are intentionally not
scanned for ownership token-by-token (so an other id inside a
commits/status value is ignored, while the same mention on a non-field
line blocks; asymmetric by design). Exception: a literal `\n` inside a
non-free-text field value (`status`/`commits`/`tests`, not `unresolved` or
`decisions`) is treated as a dedicated-line separator: each subsequent
literal segment is token-scanned for other ids (blocking the block, even
when the segment also parses as a field line) and, if it matches a field
line, updates that field; non-field literal continuation segments are
scanned and then discarded rather than appended to the value. The
literal-newline normalization fallback applies the same other-id rejection
to both the normalized and direct selected report block's raw segment range
(from the selected marker segment to the next marker candidate or end),
even when the initial non-normalized parse already succeeded. This covers
prose-/wrapper-prefixed marker lines of up to 200 characters (including a
prefixed second block on the same physical line) and multiple literal blocks without cross-block
contamination. Preceding literal id lines are also scanned when the selected
block has no prior marker candidate, matching the real-newline preceding
region. `unresolved`/`decisions`
free text is exempt only when it is the block tail; if a later field line
follows, the remaining segments are still scanned for other ids. A literal
next marker after free-text starts a separate block (the guard stops there)
and the leading free-text value is trimmed before that marker, preserving
intermediate literal continuation segments. The supported prefix is at most
200 characters; a longer prefixed next block is rejected rather than
promoting its fields into the current report. A mixed literal next marker
followed by real field lines is rejected, while a marker mention inside
free-text that is not a next-block boundary is preserved. Prose
outside the selected block and other ids in a tail free-text value do not
invalidate an otherwise valid literal report. A
closing marker line with any other-id token blocks the block; otherwise its
own id may validate the preceding block. Only physically consecutive pure
closing markers (blank lines allowed; any nonblank line such as prose ends
the chain) after a valid report are all checked, and any other-id token on
those blocks the block. Own-id validation accepts
allowed wrappers (`*`, `_`, `#`, `!`, parentheses, singular `Report`,
status-first `status: <value> id:<id>`, and closing/status suffix forms
`end id:<id>` / `done id:<id>`) and literal-newline equivalents; a
marker line with no id token (including prose prefixes such as
`Goal complete:`) still uses inline/dedicated ids in the block. A
`goal_complete` fallback to `done` is used only when all id tokens in the
summary are the target id. Line-start markers with id-like tokens are
recognized as block boundaries even when the id token has an invalid suffix.
Trailing punctuation after an id is tolerated only when it is not followed
by any non-space continuation, including repeated punctuation such as `!!`
before whitespace/end; `.0`/`/0`/`:0`, `#note`, `!x`, `..x`, and
hyphen/alphanumeric continuations are rejected. Free-text
`unresolved`/`decisions` values consume the rest of an inline line; placing
them before `status` in inline or literal form is not supported because a
literal `\nstatus:` inside a free-text value is intentionally not promoted
to a field. Literal-newline normalization is line-scoped and skips
free-text values, but a literal `\n` before a field name inside
`commits`/`tests` is treated as a field separator and can affect later
fields; literal dedicated lines with wrappers split the same way as real
newlines. Status-word/closing-suffix marker lines with following fields are
treated as opening markers only when no earlier valid report exists; when an
earlier valid report exists, they act as closing markers (so a second report
labeled `done` after the first is treated as closing). Marker boundaries are
recognized for line-start markers and legacy prose-prefixed opening markers
when no earlier valid report exists; prose-prefixed closing markers and
closing labels longer than 16 characters are not recognized as boundaries
and may be parsed as part of the surrounding block. When an earlier
real-newline report exists, a later literal-newline update is not
retroactively considered.

## Send flow

1. Validate the package (type allowed for the project, non-empty body, no
   secret-like patterns; a body starting with `/goal` is rejected in normal
   mode because the header prevents the extension from firing).
2. Idempotency check against the ledger, then against the destination
   session's existing messages (hash marker). Identical unfinished content
   is not sent again. The ledger check is primary; the in-session marker
   search is only a fallback and fetch-only tail reads (`limit=400`; `--wait`
   polls `limit=400`; preflight existence `limit=1`) mean a marker older
   than the tail may be missed. Collect/reconcile history reads are paged
   from the tail; their classification semantics remain unchanged.
3. Preflight: session registered and existing, expected model matches,
   session idle, unfinished count below `max_active`, and messages are
   fetchable with the registry cwd (`limit=1`). Malformed status entries
   are reported as queue before the cwd fetch check. A 404 for a session
   that is present in statuses is a `cwd-mismatch` (exit 3, nothing placed
   or sent); a session absent from statuses with a failed fetch is
   `missing`, and other fetch failures surface as unreachable. Busy or full
   means queue, not interrupt. `--steer` runs the same check before
   delivery (404 stops it; after preflight succeeds, a non-404 error in the
   extra check is ignored, while preflight itself exits 7 when PI WEB is
   unreachable), and flush holds queued entries whose preflight returns
   `cwd-mismatch`.
4. Take the per-session lock, read seq state, send via `operations/apply`.
   Seq drift resynchronizes from `standing.appliedThrough`. Seq state is
   written atomically (tmp + rename).
5. On `applied`, record `sent` in the ledger and keep a copy of the package.
6. If the outcome cannot be confirmed, record `unknown` and **do not
   resend**. The next `collect` settles it by looking for the dispatch id in
   the session. An unknown send may or may not have landed; resending risks
   doing the work twice, while the session transcript is ground truth.
7. If the endpoint explicitly refuses the apply (`results[0].status ==
   `refused``), non-delivery is confirmed: keep the package copy for audit
   and record terminal `abandoned` with `reason_code: refused`, the apply
   response as evidence, and `detected_by` (`send` or `flush`). `send` and
   steer print `REFUSED` and exit 3; `flush` deletes the queue file and
   reports refused. A refused dispatch frees `max_active` and does not block
   a same-content resend; `collect` also settles a legacy `unknown` whose
   recorded apply detail shows a refusal immediately, without the idle guard
   or the 30-minute grace.

PI WEB unreachable at send time queues the package instead of failing, so a
scheduler loop can simply retry on its next cycle.

`flush` rechecks the ledger immediately before sending and appends `sent`
only if the dispatch is still `queued` after `apply`; a dispatch cancelled
or abandoned concurrently is not resurrected in the ledger. Non-dry-run
`send` (including `--steer`, goal, and queue paths) also rechecks ledger
read errors immediately before queueing or applying, including after a
`--save-first` wait, and the queue append itself is checked under the ledger
lock; a ledger torn while waiting or applying refuses delivery, queue
package/meta files are removed on queue-append failure, and an applied
dispatch that cannot be recorded returns `record-failed-applied` (non-zero)
without appending to the broken ledger. If a ledger that had content before
the apply/queue operation vanishes, empties, or is recreated as a different
file by append time, the append is refused (including the flush
`expected_states` path and collect reconciliation, where a vanished dispatch
record is always an error rather than "already settled") rather than silently
starting a new ledger or losing another dispatch's records. Send captures a ledger inode/content-prefix snapshot before the gate and then
the gate-time history flag; if history existed but the snapshot is missing or
unreadable, send refuses before apply. A replacement between snapshot and gate
is detected by the append-time snapshot match. Concurrent appends on the same
ledger are allowed while deletion/recreation/truncation is detected (the
snapshot is taken atomically from one file descriptor). Flush also holds a queue entry whose ledger record disappeared at
the immediate pre-send re-read. The send history baseline is captured at the
initial ledger gate (not only at the deliver/queue entry), and an uncertain
capture failure is treated as history. If the ledger is absent/empty at the
gate, history that another process creates and removes entirely before the
append is outside this guard (documented accepted window); a pre-send flush
record that disappears is held and cleaned as an orphan on a later pass. `--dry-run` reports ledger read
errors with a non-zero exit instead of printing a misleading preflight. `status` is read-only (it does not create data directories or lock files)
and exits non-zero on ledger errors or queue files without ledger records;
the orphan check re-reads ledger states under a read-only/nonblocking send
lock. It reports lock contention/appearance, non-regular/FIFO lock paths,
lock-open and other flock failures as dedicated deferred checks with queue
counts, retries one concurrent torn read, and returns immediately when the
queue is empty so a long-running send does not make status/watch fail. All
writer locks (send/flush/watch/ledger/seq/session/device-id/registry) share
the same nonblocking no-follow open + regular-file/inode verification helper,
so FIFO, symlink, or replaced lock paths surface as one unified lock error
(never a traceback or a false lock acquisition). A suspended send lock closes
its old descriptor before reopening, nested suspension preserves the outer
depth, a reacquire failure resets the depth/state, and nested commands during
suspension acquire a real temporary lock. Writer/send locks verify the path inode again on exit, but a replacement
after completed work is reported as a warning and the committed side effects
are kept (read-only scan locks fail the scan instead); save-first aborts only
when collect reports ledger errors, not for unrelated queue/marker warnings. On
lock busy/open failure it re-lists the queue and returns cleanly if it has
become empty; generic scan failures include the current queue count even when the re-list
also fails, and are not misattributed as lock busy; if a re-list shows the
queue became empty the scan returns clean (accepted empty-queue suppression). Queue listing errors
are reported separately. `collect` continues
sent/unknown collection when queue listing fails and reports the queue error
at the end. Orphan queue files are surfaced by collect/watch/status rather
than silently idling; watch still attempts flush when queue files exist even
without a queued ledger state, so terminal leftovers can be cleaned, and
`flush` announces orphan removal (including invalid-JSON/non-object,
invalid-metadata, unknown/invalid-project, and valid orphan variants) and
returns non-zero instead of deleting silently with a success exit; the
removal message is printed only after unlink succeeds, and bad-meta/project
messages are neutral rather than claiming there was no ledger record. It refreshes
ledger states after already-present records, holds a same-content queued
entry while another same-hash/same-mode dispatch is `unknown` (first running
blocker reconciliation so expired unknowns cannot block forever), cancels
duplicate queued entries only when the cancellation ledger append succeeds
(otherwise keeps/errors), and treats orphan queue entries without a ledger
record as removable when cancelled. Hash-level session checks cancel a
queued send when the same hash is already present under another dispatch
id, unless every matching session package id has a same-hash/same-mode
ledger record that is abandoned/cancelled (legitimate resend); orphan or
unknown package owners (missing/duplicate ids in the session package) still
cancel. Applied dispatches whose ledger record failed are never
cancelled: flush retries recording `sent`/`unknown` immediately, otherwise
quarantines with an explicit `recover_event` marker, and collect/flush
(collect recovery under the send lock) recover it once ledger IO works again
so reports can be collected. Recovery only accepts explicit `recover_event`
values (`sent`, `unknown`, `steered`, `cancelled`), validates that the marker
filename matches its dispatch id, and surfaces corrupt/mismatched markers as
errors; un-applied duplicate quarantines carry `cancelled` intent. Orphan
queue files with no ledger record are removed without applying, including
already-present orphans, but only when the ledger was read without errors
and the removal is announced with a non-zero flush exit; if any ledger line
was corrupt/torn, all flush processing (sending, queue deletion, recovery)
is held and reported with a non-zero flush exit.
Recovery marker errors surface as non-zero collect/flush exits even when
there are no collect targets (watch also surfaces recovery errors in its
JSON errors), stale valid markers for settled/absent dispatch records are
cleaned without error, and recovery helper validation prevents deleting
unrelated queue files. Missing-project/bad-meta/package-mismatch queue entries are
held with an error (non-zero flush exit) when the ledger state is still
queued, and removed as true orphans when no queued ledger record exists;
unparseable invalid-JSON queue files are removed with an error. Quoted goal markers do not match an
already-present package; when the same hash is present but its owner id is
missing/ambiguous/duplicated, the queued send is cancelled (not sent) to
avoid double execution. `flush` and
`send` share the same reentrant send lock around preflight/delivery, so
`max_active` is respected across them; `--wait` temporarily releases that
lock while waiting (including nested `--save-first` waits), and a
nonblocking flush catches only send-lock acquisition contention to return
the locked sentinel (inner `BlockingIOError`s are not misclassified). After
a save-first wait and lock reacquisition, the outer send re-reads the ledger
and re-runs duplicate detection; flush also skips a queued dispatch when
another same-hash/same-mode dispatch is already sent/replied/etc. Before
sending, flush checks whether the session already contains a matching user
message (exact `[pi-dispatch] ` header with unique, token-bounded id/hash/
type/project/base fields for normal packages; exact `/goal Read <goal_path>
and complete the work exactly as instructed there.` first line plus a
report line starting with `[pi-dispatch-report]` and carrying the
token-bounded id and a standalone `(hash:<12>)` line for goal packages) and records `sent` instead
of resending; if
session messages cannot be fetched or the payload is not a list, the
dispatch is held rather than sent. `fetch_messages` requires a dict response
with a list `messages` key. Send fails/queues instead of proceeding when
session messages cannot be verified; a fetch failure preflights missing
sessions/model mismatches as configuration errors first. Goal package validation also requires
the first line `/goal Read <meta goal_path>` plus report id and hash. The already
applied message cannot be recalled, and when a cancellation races with an
in-flight apply the delivered message is not recorded as `sent` or collected
as a report. Malformed queue files are isolated per entry (skipped with an
error), package contents must carry a matching `hash:<12>` marker, package
paths must be non-symlink `packages/<dispatch_id>.txt`, and a missing package
file holds that entry without blocking later ones. If a package copy write
fails after `apply`, it is only a warning and the ledger record continues;
if the ledger append itself fails after `apply`, the queue file is
quarantined (`*.failed`, with a marker created even when rename falls back
to unlink or invalidation) and not resent, with a non-zero flush exit;
collect/watch do not settle a quarantined `.failed` dispatch as queue-lost,
and the failed-marker/queue checks are repeated to tolerate rename races.
Malformed `operations/apply` responses and invalid `standing.appliedThrough`
(anything other than a non-negative integer) are treated as `unknown`,
recorded, and their queue files removed rather than retried. `send` holds the
process-wide send lock from duplicate/idempotency checks through delivery
(reentrant for `--save-first`, released during `--wait`/nested waits, skipped
for `--dry-run`); non-`--wait` network requests hold the lock. Queue metadata
is validated against its filename, ledger
project/type/base/session/hash/mode/goal_path, 64-hex content hash, all
package hash markers, strict goal-only extra metadata, and the package
header's id/type/project/base/hash. Project/base/type fields reject
whitespace and `hash:`, `--wait`/`--save-wait` must be non-negative, and
registry/project shapes plus existing session ids are validated. Watch uses
a short 60-second throttle for no-activity and statuses/entry-error deferred
collections, catches lock-setup failures in `run_cycle` without raising,
and reports a locked-skip with a `warning` field (exit code stays 0: the
skip is a benign overlap with a running cycle). Hook processing enforces
a per-cycle 300-second total budget: default subprocess hooks are capped to
the remaining budget (spawn time and post-timeout kill/drain of up to about
5 seconds can slightly exceed the nominal budget; any `killpg` OSError on
timeout falls back to `proc.kill()`, non-timeout communicate failures also
attempt to kill the process group, and if kill or drain fails the timeout/
original error explicitly notes that the hook may still be running), failed/deferred
transitions are rotated to the front of the next cycle and persisted in
`hook_deferred` so later transitions are not starved, When transitions are about to run,
watch first probes persistability by rewriting/fsyncing state before any
hook runs (even if the content matches: this is the one exception to the
unchanged-content write skip), deferring all transitions equally if that
fails. A save failure after an individual hook succeeds does not stop the
remaining hooks: they all run in the same cycle and persist is retried after
each success, so the contract stays at-least-once without starving later
transitions. State writes use best-effort fsync of the temp file and
directory without failing the save. `notified` entries are retained even
when a dispatch is temporarily absent from a snapshot; this means the state
grows linearly with dispatch history and is rewritten/fsynced per successful
hook, an accepted at-least-once tradeoff (pruning can replay notifications
after temporary ledger loss). Initial seeding is deferred with
`seed_pending` when the ledger file is temporarily absent, empty, or
whitespace-only, and completed once the ledger snapshot has content: only
terminal entries with `state_ts + 1 <= seed_cutoff` (definitively older
than the cutoff, since ledger timestamps are second-granularity) are
seeded, so terminals in the ambiguous same-second or later region are
replayed rather than lost (`--dry-run` applies the same rule without
writing state). Validation rejects `seed_pending` states with missing or
non-finite `seed_cutoff` (including integers too large for `math.isfinite`)
instead of guessing; when an initial ledger
read error/fatal error occurs with no state file, watch still saves
`seed_pending` plus a cutoff so recovery does not replay or lose history.
When the ledger has partial read errors (including errors appearing in the
mid-cycle current/after re-reads), watch/collect refuse new state
transitions, suppress notifications and state persistence, and surface
non-zero errors; non-dry-run `send` (including `--steer`) refuses to apply
before preflight when the ledger has read errors, `collect` returns non-zero
for ledger errors even with no targets, `status` returns non-zero on ledger
errors, `--dry-run` suppresses its preview and records `preview_deferred`,
and throttle state is simply not persisted while ledger errors persist
(accepted tradeoff). When the ledger file is missing/empty or unreadable while queue files
exist, `collect`, `status`, and `watch` surface an explicit held-queue error
instead of silently idling or showing only a ledger error; queue directory listing/glob errors in collect/flush are
caught and reported as unified non-zero errors rather than tracebacks. `append_ledger_if_current` raises so no
transition is appended; all-invalid ledgers and IO/decoding failures surface
a unified ledger error instead of a traceback. Quarantine recovery is
deferred with an error while the ledger file is missing, empty, or has read
errors; stale markers are cleaned only when the ledger exists, has no read errors,
and still has a record for the dispatch; a marker whose ledger record vanished
is left for inspection with an error instead of being silently unlinked.
Stale markers are checked before `recover_event` validation so an
invalid-event stale marker does not wedge recovery. Recovery and duplicate
cancellation appends require an operation-start snapshot and defer/keep the
queue when it cannot be captured; reconciliation still fails closed on a
missing dispatch record but does not additionally verify the full history
identity (accepted scope). A marker with no ledger record
intentionally keeps flush fail-closed until manually inspected/removed, which
can hold unrelated queued entries in the meantime. While
the ledger is missing/empty/whitespace-only, flush holds all queue entries
with a non-zero exit and performs no deletions or sends; once recovery
reports any error, remaining queue processing is held (no orphan cleanup or
delivery), and a queue entry whose `.failed` quarantine marker coexists is
always held until recovery removes it. Watch recovery runs without the
flush lock path: it takes the send lock non-blockingly only when `.failed`
markers exist (marker discovery errors are reported as quarantine errors and
the cycle continues) and reports contention as an error. Flush re-reads the
ledger after recovery before deriving states so `max_active` reflects
recovered dispatches, and queue files whose invalid JSON/non-object/bad meta
is tied to a `queued` ledger dispatch (by filename id or meta id) are held
with a non-zero exit instead of unlinked. Watch state is rewritten only
when its content changed (except the pre-hook probe above), and
`hook_deferred` is pruned to still-unnotified terminals before saving while
an invalid on-terminal hook preserves the existing deferred order for the
next valid cycle. Quarantined `.failed` markers are
recorded even when rename falls back; if marker creation fails, the queue file is invalidated instead
of unlinked so it cannot be settled as queue-lost.

## State machine and ledger

The ledger is append-only JSONL; state is derived from events (the last
event for a dispatch is its state). There is no overwrite-style state file.

```
drafted → queued → sent → replied → verified → closed
branches: blocked (needs a decision), unknown (outcome unconfirmed),
          cancelled (manual/user), abandoned (automatic settling, below),
          steered (terminal steer correction, no slot)
```

- `replied`: `collect` found the structured report for the dispatch id.
- `verified` / `closed` are for the orchestrator's own bookkeeping after it
  has checked the actual artifacts (pushed head, test results). Pi's
  self-report alone never advances a dispatch that far. Watch treats
  `verified` as a terminal state for notification.
- `blocked` dispatches are never resent automatically; they go back to a
  human or to the orchestrator's judgement.

### Abandonment settling

A dispatch whose report can never arrive would otherwise occupy its
project's `max_active` slot forever, blocking every queued dispatch behind
it. `collect` settles such dispatches into the terminal `abandoned` state,
but only on conclusive evidence:

- **aborted**: the session is idle with nothing pending (not compacting,
  not running bash, no pending/queued messages), the dispatch is the last
  user turn (same-goal auto-continuation injections do not count), no user
  message follows the tail assistant message, the tail assistant message
  has `stopReason: aborted`, and there is no structured report. Settles
  immediately. A session absent from the statuses list is not loaded in
  PI WEB and cannot be running; failing to fetch statuses at all settles
  nothing. Malformed status entries (including missing `isStreaming`/`activity`/
  `activity.phase` or invalid guard fields) or a missing `statuses` key make
  the whole statuses fetch a failure (abandonment deferred, reports still
  collected) rather than treating sessions as absent. Timestamps far in the future are
  ignored; if only future/invalid timestamps remain, classify warns instead
  of abandoning (and may remain in warn until a valid timestamp appears),
  and a tail-after user message with an unusable timestamp also warns.
- **no-report**: the turn ended without the structured block (including
  work abandoned after an abort followed by later turns), or the dispatch
  message disappeared from the session. Requires an idle session with
  nothing pending, no unfinished `/goal`, and 30 minutes since the latest
  available evidence (last activity, dispatch message timestamp, tail
  assistant timestamp, or the dispatch state record). During the grace
  period `collect` warns. A report block written with
  `id=<dispatch_id>` instead of `id:<dispatch_id>` is still collected as a
  report.
- **undelivered**: an `unknown` dispatch whose id never appeared in a
  dispatch user message or structured report, idle, 30 minutes after the
  unknown record.
- **queue-lost**: a `queued` dispatch whose queue file is gone (it was
  invalidated or cleaned up). A queue file in a terminal state is never
  sent by `flush`.
- **refused**: an `operations/apply` result with `status: refused`
  (deterministic non-delivery). Settles immediately; no idle guard and no
  grace period apply, including for a legacy `unknown` whose recorded
  apply detail contains the refused result and whose message is absent
  from the session.

The ledger event carries `reason_code`, the measured `evidence`
(session phase, last activity, dispatch/tail message positions and stop
reason), and `detected_by`. `flush` and `send` run the same settling for
the occupying dispatch only when idle yet blocked by `max_active`, then
continue sending. Ledger appends are serialized with a lock, and
settling transitions are conditional on the current state, so concurrent
`collect` runs cannot double-settle.

## `/goal` mode

A normal package cannot start a goal: the `[pi-dispatch]` header means
`/goal` is not at the start of the message and the pi-goal extension never
fires. Goal mode therefore sends a headerless standalone message:

```
/goal Read <goal-path> and complete the work exactly as instructed there.

Before starting, verify that the sha256 of <goal-path> (newlines normalized
to LF) equals <hash>. If the file is missing or does not match, do not
start work; write status: blocked with the reason in the summary and stop.

On completion, fill in the following block with values and include it at
the end of the goal_complete summary (not in final text). ...
[pi-dispatch-report] id:<dispatch_id>
...
(hash:<hash12>)
```

Design points, each from an observed failure mode:

- The extension does not read the file; the path becomes the objective and
  the agent reads the file itself. So file identity must be verified by the
  agent against a hash the tool embeds — a forgotten save, a stale file, or
  a copy mismatch stops the goal before work starts, instead of relying on
  the sender's memory.
- The report goes into the `goal_complete` summary, because final assistant
  text may not appear after `goal_complete`. `collect` and `--wait` check
  assistant text and `goal_complete` tool results. A `Goal complete` text
  carrying the dispatch id but no structured block is still collected as
  `done` with its summary, so a format slip does not lose the report.
- Inability to complete is reported as `status: blocked` in the summary and
  ends the goal; otherwise the continuation loop would retry forever.
  A goal ending via `goal_blocked` is likewise collected as `blocked`.
- A new `/goal` is never sent to a session with an unfinished goal
  (including one in `goal_wait`); queued goal packages are held at `flush`
  the same way. Detection correlates Goal mode injections (`<goal_id>`)
  with `goal_complete` / `goal_blocked` calls.
- `--save-first` folds the two-step dance (save the goal package to the
  target machine, confirm, then send `/goal`) into one command. If saving
  is queued, fails, or its completion report cannot be confirmed, `/goal`
  is not sent; rerunning resumes, with the already-saved package passing
  via duplicate detection.
- `--put-first` places the files directly through the PI WEB workspace file
  API instead of transcribing them: the entry file (`--body-file` to
  `--goal-path`), each `--put-file LOCAL=ABSOLUTE_PATH`, then
  `<goal-path>.manifest.json` last as the commit point (the manifest lists
  each placed file's `path`, raw-byte `sha256`, and `bytes`). A local path
  containing `=` is handled by splitting on the last `=` that yields an
  absolute target (ambiguous specs are validation errors). Targets must
  be absolute, whitespace-free, have no dotfile/dot-folder component, and
  use `.md/.txt/.json/.yaml/.yml/.toml/.csv`; local files must be strict
  UTF-8 and pass the secret scan. Duplicate targets are compared after
  path normalization (collapsing `.`/redundant separators and folding case
  for Windows drive paths) so `a/./b.md`/`a/b.md` or case variants cannot
  both be placed. The longest registered workspace path containing a
  target wins; a target outside every workspace is a validation error
  (exit 6) with all targets resolved before any PUT so nothing is placed.
  Placement happens only after preflight (missing session or model
  mismatch aborts without placing anything), and an unfinished
  (queued/sent/unknown) put-first dispatch that already uses any target
  path (compared normalized) blocks a new placement before any PUT. If a
  later PUT fails, files newly created by this run are deleted again
  (DELETE workspace file); pre-existing files (identical or overwritten)
  are never deleted. Placement failure aborts (exit 3) without sending
  `/goal` and never falls back to save-first. An existing differing file
  aborts unless `--put-overwrite` is given; an identical readback with
  matching size and sha256 counts as already placed, and a truncated
  readback is accepted only when its returned content is a prefix of the
  local bytes. `--dry-run` validates target restrictions, workspace
  resolution, target conflicts, and existing-file conflicts without any
  PUT/DELETE. The `/goal` message is short and instructs verifying
  every manifest entry's sha256 and byte count before starting (mismatch or
  absence means no work and `status: blocked`). The content hash includes
  each placed target path and its sha256, and the ledger detail records
  `manifest_path` and the placed targets. `--put-first` requires `--goal`
  and cannot be combined with `--save-first` or `--steer`.
- The ledger records `mode: goal` and `goal_path`, preserved through
  queue → flush. The body file is hashed and validated but not sent; the
  content hash includes the goal path, so goal and normal dispatches of the
  same body are distinct.
- Prerequisite: the pi-goal extension is installed for the target session.
  The model follows the session's settings; `expected_model` is the guard.

## Known limitations

- **Flush active-goal check is tail-bounded.** `flush` checks for an
  unfinished `/goal` using only the message tail (`limit=400`). An active
  goal whose markers (goal injection/continuation) are older than the
  last 400 messages can be missed; the check is a performance trade-off
  and does not page back over the whole session.
- **`--wait` is tail-bounded.** `--wait` polls the message tail
  (`limit=400`); a very long-running dispatch that produces more than 400
  messages after the dispatch message (or after the report) can push the
  awaited report out of the tail, so interactive `--wait` may time out
  even though `collect` later finds the report by paging back.
- **Put-first target-conflict check scope.** The check blocks a new
  put-first placement when an unfinished (`queued`/`sent`/`unknown`)
  put-first dispatch in this ledger uses the same normalized target. It
  treats `replied`/`blocked`/`verified`/`closed`/
  `cancelled`/`abandoned`/`steered` as terminal and does not prove that a
  goal actually stopped (a goal may still be running outside the tool),
  and goals started outside this tool or recorded in another ledger are
  outside the check. `blocked`/`abandoned`/`cancelled` dispatches may
  therefore share target paths with a new throw; verify the target machine
  state before reusing paths.
- **Unrecorded put-first files.** If a put-first dispatch places files
  but the ledger append fails (for example a refused/applied result that
  could not be recorded, or a queue append failure), those files exist on
  the target machine but no ledger record is visible to the target-conflict
  check. The failure message says the terminal state was not recorded and
  warns that the target-conflict check cannot see those files; repair the
  ledger and inspect/remove the placed files as needed.
- **Partial placement rollback scope.** Rollback deletes only files newly
  created by the failed run. A pre-existing file that was successfully
  overwritten with `--put-overwrite` before a later failure is left
  overwritten (the original content is not restored).
- **Send-side reads are tail-bounded, collect paging is bounded.**
  Send-side idempotency checks and `flush` package checks read the tail
  (`limit=400`), so a session marker older than the tail may be missed;
  the ledger duplicate check remains primary. Collect paging back has a
  page bound (`MAX_MESSAGE_FETCH_PAGES`, 1000) and raises on
  non-progressing pages, so a misbehaving API cannot loop forever.

## Error handling

| Situation | Handling |
|---|---|
| PI WEB unreachable | Queue the package; retry next cycle (for `--steer`, or any preflight failure that cannot verify it: not sent, not queued, exit 7) |
| Session busy / human using it | Queue; do not interrupt |
| Session does not exist | Stop and report; never recreate automatically |
| Registry cwd differs from the session (messages 404) | `cwd-mismatch`: stop before dispatch (exit 3); put-first places nothing; steer stops; flush holds |
| Model differs from `expected_model` | Stop; nothing sent |
| Unfinished `/goal` in session | Stop (send) / hold (flush) |
| put-first placement failure | Abort with exit 3; no `/goal` sent; never fall back to save-first |
| `apply` not `applied` | Resync seq up to the limit, then `unknown` |
| `apply` result `refused` | Non-delivery confirmed: terminal `abandoned` (`refused`), no seq advance, exit 3 on send/steer, queue file deleted on flush |
| Send outcome unconfirmed | No resend; `collect` settles by dispatch id |
| Pi does not reply for a long time | State stays `sent` during the 30-minute grace; then `abandoned` (no-report); no automatic nudging |
| Reply lacks the structured block | State does not advance during the 30-minute grace; then `abandoned` (no-report) |
| Dispatch message missing from session history | `abandoned` (no-report) once idle and the grace elapses |
| Session stopped mid-dispatch (aborted) | `abandoned` (aborted) once idle; slot freed |
| `unknown` and dispatch never reached the session | `abandoned` (undelivered) after 30 minutes |
| Queue file missing for a `queued` dispatch | `abandoned` (queue-lost); terminal queue files are never sent |

Exit codes are part of the interface; see the README table.

## Steer corrections and status normalization

`send --steer` bypasses only the busy/`max_active` queue checks and
applies the message with `streamingBehavior: "steer"`, so a correction
joins the running turn at the next injection point (on an idle session it
is a normal prompt). Missing sessions and `expected_model` mismatches
still stop it; if `expected_model` is set but the session is absent from
statuses, the model cannot be verified and a steer is not sent. If
preflight cannot verify the steer (PI WEB unreachable, an unexpected
fetch error, or a malformed response), a steer is not sent and not queued
(exit 7). The message
carries no report contract — the correction is absorbed into the running
turn's final report — and the ledger event is the terminal `steered`
state, occupying no slot. `--goal`, `--save-first`, and `--wait` cannot
be combined with `--steer`. An `unknown` steer settles to `steered` when
its id is found in the session, or follows the normal undelivered path
when absent. Steer messages are not counted as later user turns (or as
user messages after an aborted tail) for abandonment. Idempotency
distinguishes modes: duplicate steer content is blocked (including when
only the session contains the steer message), steer content can still be
followed by a normal dispatch, and a steer is not blocked by an unfinished
normal dispatch of the same body. Abandoned/cancelled goal dispatches may
be resent when their mode matches, and session hash checks only consider
user messages. Secret checks match a normal send.

Report parsing normalizes `status` synonyms (`done`/`completed`/`complete`/
`success`/`succeeded`/`ok` → `done`, `partial`/`in-progress`/`in_progress`
→ `partial`, `blocked`/`failed`/`failure`/`error` → `blocked`); the
contract template copied verbatim (choice notation or `<...>`) is still
rejected. An unknown status with at least one non-placeholder, non-empty
other report field present is collected as `partial` with the original in
`status_raw`; placeholder values, empty values, or a missing/empty status
line do not qualify, so finished work is never settled as report-less over
a wording variant. `goal_complete` summaries use the same parser and fall
back to `done` when no valid structured block is present.

## Security scope

- Destinations are limited to projects in the registry.
- The tool writes nothing to GitHub and holds no credentials of its own.
  The optional PI WEB access token comes from the environment and is never
  written to the ledger or logs.
- The trust boundary is PI WEB's: trusted users on a private network.
  Anyone who can run this tool against a PI WEB instance can make its Pi
  sessions work, and `--save-first` writes a file on the target machine
  through the agent. See "Trust boundary" in the README.
- Threat model: the data directory is trusted against other local users.
  Registry/queue/package writes use unique atomic temp files where
  applicable; symlinks are rejected on package paths. Session ids, dispatch
  ids, project/type/base header fields, and allowed_types shapes are
  validated.
  Best-effort checks reject symlinks and use unique atomic temp files, but
  hardlinks, local TOCTOU races, and a compromised writable data directory
  are out of scope.
- Data files (registry, ledger, packages) stay on the orchestrator side;
  nothing is installed on the target machine by this tool itself.
