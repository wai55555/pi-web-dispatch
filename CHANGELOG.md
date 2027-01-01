# Changelog

All notable changes to this project are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.7.0] - 2027-01-01

### Added

- `watch ack <dispatch_id>...`: terminal alerts are now ack-based. Each
  transition enters `pending` (first_emit_at/last_emit_at/emits) and moves
  to `notified` only after `watch ack`; unacked alerts renotify every 600
  seconds with `renotify`/`emits` and re-run `--on-terminal`. Ack waits
  for the watch lock, refuses to mark ids that are not pending as
  notified, and treats a repeated ack as success.

### Changed

- The report template is slimmer: the placeholder text and the package
  and `/goal` lead-ins are shorter while field names, the marker, the
  standalone `(hash:...)` line, and the `status` single-choice wording are
  unchanged (the parser is untouched).

### Fixed

- Manual hook-less watch now creates/advances a pending entry for manually
  delivered deferred ids (keeping the hook-retry timer and hook_deferred)
  so the consumer can ack them; pending markers match actual delivery
  counts. `PI_WEB_DISPATCH_WATCH_IN_HOOK` only treats `1`/`true`/`yes`/
  `on` as true and asynchronous relays are told to unset it or set
  `0`/`false` before acking after the hook returns.
- Thin-report excerpts now drop earlier report blocks/template echoes line
  by line (including standalone `(hash:...)` lines) without discarding
  ordinary prose that merely mentions a marker or starts with a field-like
  word; verbatim `<...>` placeholders still count as empty.
- README/README.ja and the CLI docstring now list `watch ack` exit codes
  (1 for not_pending/missing-invalid state/hook-inner ack, 6 for ack
  validation errors), note partial ack success for mixed calls, describe
  steer exit 7 as any preflight failure (unreachable/unexpected fetch
  error/malformed response), and align the thin-report wording with the
  design.
- `watch ack` rejects `--dry-run` / `--on-terminal` combinations and an
  empty id list as validation errors (state untouched), exits nonzero when
  any id is not pending or the state file is missing/invalid (pending ids
  in a mixed call are still acknowledged and written as partial success,
  and unknown ids are never marked notified), and fails immediately without waiting on
  the watch lock when called from inside an `--on-terminal` hook
  (signalled via `PI_WEB_DISPATCH_WATCH_IN_HOOK`).
- Pending emit counts advance only when a hook actually runs: a transition
  deferred to a later cycle still has its first delivery without
  `renotify`/`emits`, and a hook-less manual watch preserves
  `hook_deferred` and its pending timer for the next hook cycle.
- Malformed status entries are reported as queue before the registry cwd
  check, and thin-report `body_excerpt` ignores earlier report blocks and
  template echoes (verbatim `<...>` placeholders count as empty).
- The thin-report check now strips a trailing `(hash:<hex>)` marker from
  field values before comparing them, so a report copying the hash line
  into `unresolved` still receives `body_excerpt`.
- Thin reports (`commits`/`decisions`/`unresolved` none and `tests`
  not-run or empty) now attach the first 600 characters of the prose body
  before the structured block as `body_excerpt` (with an ellipsis when
  truncated), while rich reports stay unchanged. The excerpt flows through
  the ledger report and the watch terminal payload.
- Preflight now verifies that messages can be fetched with the registry
  cwd (`limit=1`) even when the session appears in statuses. A 404 for a
  listed session is a `cwd-mismatch` and stops the send before dispatch
  (exit 3; put-first places nothing), while a session missing from
  statuses with a failed fetch remains `missing` and other fetch failures
  surface as unreachable. `--steer` checks the same before delivery (404
  stops it; after preflight succeeds, a non-404 error in the extra check
  is ignored, while preflight itself exits 7 when it cannot verify the
  steer (PI WEB unreachable, unexpected fetch error, or malformed
  response)), and flush holds mismatch queues.

## [0.6.0] - 2026-12-29

### Added

- `send --goal --put-first` places goal files directly through PI WEB's
  workspace file API (entry file, `--put-file` files, then
  `<goal-path>.manifest.json` last as the commit point) and sends a short
  `/goal` message that verifies every manifest file's sha256 and byte
  count. Targets must be absolute, whitespace-free, free of dotfile or
  dot-folder components, and use an allowed text extension; local files
  must be strict UTF-8 and pass the secret scan. Targets outside every
  registered workspace are validation errors (exit 6) with no placement;
  placement failures abort with exit 3 and no `/goal`. An identical existing
  file (matching size and sha256, or a truncated readback whose returned
  content matches the local prefix) counts as already placed; differing
  existing files require `--put-overwrite`. The content hash includes each placed
  target path and its sha256, and the ledger detail records
  `manifest_path` and the placed targets. `--save-first` remains the
  small-file fallback.

### Fixed

- `--put-first` now rolls back files newly created by a failed run (a
  later PUT failing deletes earlier files created by this run; pre-existing
  files are never deleted), compares truncated readbacks' returned prefix
  against the local bytes instead of accepting size alone, normalizes
  targets before duplicate detection (including Windows drive case),
  splits `--put-file` on the last `=` yielding an absolute target, and
  validates workspace resolution, restrictions, target conflicts, and
  existing-file conflicts in `--dry-run` without placing anything.
- The target-conflict check now also covers normalized target paths and
  is exercised for sent/unknown/mismatched-preflight cases; refused and
  other ledger-recording failures no longer claim the terminal state was
  recorded, and put-first record failures warn that the target-conflict
  check cannot see the placed files. Known limitations of the check and
  tail-bounded reads are documented.
- Paging now matches dispatch ids as whole tokens, deduplicates prefetch
  per session, guards against non-progressing pages and repeated starts,
  and caps paging at 1000 pages. The collect parallel-prefetch snapshot
  window stays safe through conditional ledger transitions and is
  documented.
- Single-line report fields only split on later canonical field names
  (`status`/`commits`/`tests`/`decisions`/`unresolved`), so a value
  containing an earlier or repeated field name stays intact.
- `--put-first` now places files only after preflight (a missing session or
  model mismatch aborts without placing anything) and refuses before
  placement when an unfinished (queued/sent/unknown) put-first dispatch
  already uses any of the same target paths, so a second send cannot
  overwrite the files or manifest that a queued first dispatch will run.
- `collect` now prefetches messages for all sent/unknown targets with a
  thread pool of 8 workers using the tail-paging fetch, so several slow
  sessions are fetched in parallel instead of sequentially. Ledger
  transitions in reconcile remain serial, and a prefetch failure is
  isolated per dispatch through the existing per-dispatch error handling
  without aborting the rest of the collect.
- `collect` and `watch` now page back from the message tail instead of
  reading full session history: `fetch_messages_page` returns
  `(messages, start, total)` (defaulting `start` to 0 and `total` to the
  message count when omitted), and `fetch_messages_for_dispatch` fetches
  the tail 400 and pages older with `before=start` until the dispatch id
  appears or the head is reached, returning the accumulated full history
  if the id is never found. Terminal judgement semantics are unchanged.
- A report whose fields all sit on one line after the marker (for example
  `[pi-dispatch-report] id:<id> status: done commits: <sha> tests: ...
  decisions: ... unresolved: ...`) now parses into the same fields as
  the multi-line form instead of being treated as no report and settled
  as abandoned/no-report after the grace period. Fields are split by field
  name within the segment after the marker, stopping at the next marker,
  preserving closing/id-bearing markers, literal-`\n` fallback, other-id
  rejection, template-echo rejection, status synonyms, and unknown status
  with filled fields as partial.
- Send-side message reads now request only the tail (`limit=400` for the
  idempotency marker search in send/dry-run and `--wait` polls, and
  `limit=400` for the flush unfinished-goal check), with `limit=1` for the
  preflight existence check, so fixed sessions with thousands of messages
  no longer time out on send/dry-run. The ledger duplicate check stays
  primary and the in-session marker search is a fallback, so a marker
  older than the tail may be missed. Collect/reconcile history reads are
  paged from the tail with the same classification semantics.
- An `operations/apply` response whose result status is `refused`
  (deterministic non-delivery, e.g. an archived read-only session) is now
  terminalized as `abandoned` with `reason_code: refused` and the apply
  response as evidence instead of `unknown`. `send`/steer print a
  `REFUSED` message and exit 3; `flush` deletes the queue file and
  reports refused. Refused dispatches occupy no `max_active` slot and do
  not block a same-content resend, and a legacy `unknown` dispatch whose
  recorded apply detail shows a refusal settles without the idle guard
  or 30-minute grace.

## [0.5.0] - 2026-12-26

### Changed

- Dispatch packages now put the body first: the fixed `[pi-dispatch]`
  header and `---` separators are gone, and only the report template
  plus a `(hash:...)` marker remain at the end. Steer messages likewise
  lead with the correction instruction and carry the
  `[pi-dispatch-steer]` marker at the end. Collection and the
  idempotency check read the trailing id/hash, so old-format packages
  already in a session still collect the same way.

### Fixed

- A steer correction now tells the agent to file the final report
  under the original dispatch id, and collect recovers a report filed
  under the steer id anyway, closing the original as replied with
  `via_steer_id` recorded instead of abandoning finished work after
  the grace period.

## [0.4.0] - 2026-12-25

### Added

- `watch`: one automatic monitoring cycle for periodic invocation
  (cron, systemd timer, agent hook). Flushes queued dispatches, collects
  sent/unknown dispatches whose session is idle, and reports terminal
  transitions as JSON; `--on-terminal CMD` runs CMD per transition with
  the transition JSON on stdin. Unnotified terminals are picked up even
  when another process settled them between cycles, and unchanged
  sessions are not refetched during the abandonment grace period.

### Fixed

- Report parsing now handles a closing `[pi-dispatch-report]` marker
  (including one carrying the dispatch id), same-line status fields,
  and report blocks written with literal `\n` instead of newlines
  (normalized only as a fallback). It picks the last valid block without
  borrowing an id from another block, instead of settling finished work
  as report-less.
- `watch` now retries failed or grace-expired collections, isolates
  flush/registry/project/statuses errors (including malformed entries) so
  terminal notifications continue, settles queue-lost queued dispatches,
  validates its state file instead of replaying or dropping history
  (migrating legacy activity-only `last_collect` values), serializes
  flush with manual runs, and treats terminal hook delivery as
  at-least-once. Hooks use UTF-8 with a 120-second process-group timeout,
  `--dry-run` previews pending transitions without side effects, empty
  `--on-terminal` is rejected, and reports are still collected when
  statuses are unavailable. It exits 1 when a cycle records errors.
- `flush` rechecks the ledger state immediately before sending, skips
  queue files removed after listing, and records `sent` only if the
  dispatch is still `queued` after apply, so a dispatch terminalized or
  cancelled concurrently is not resurrected.
- Report parsing keeps ids scoped to block marker/header lines and
  attached closing markers (including bounded id matches), recognizes
  closing-marker suffixes based on following fields, supports multiple
  inline fields while free-text values consume the remainder, and applies
  literal-newline normalization line-by-line only inside literal report
  fields. Free-text-first inline/literal ordering and literal escapes
  inside `commits`/`tests` remain documented limitations. New-user turns
  after the tail assistant are bounded by the same abandonment grace (or
  warn when their timestamp is unreadable), and malformed numeric
  timestamps no longer crash classification.
- `flush` isolates malformed queue entries (including non-object `extra`
  and field type errors) and missing package files per entry so later
  queued dispatches continue; `deliver` validates `extra` before apply.
  Malformed session statuses entries are filtered in `fetch_statuses`
  while malformed status activity/model is reported explicitly, and collect
  output notes when abandonment is deferred by a statuses failure. The
  cancel-during-apply limitation (message delivered but ledger remains
  cancelled and report is not collected) is documented.
- Ledger reads skip malformed lines (including non-object `detail` and
  unknown events) with line-numbered stderr warnings while processing valid
  lines (or fail clearly when no valid events remain). Numeric timestamps
  reject overflow/non-finite values and far future observations no longer
  suppress abandonment; tail-after user messages with unusable timestamps
  warn instead of abandoning. Watch reports a `replied` record whose report
  status is `blocked` as a `blocked` transition. Report parsing handles
  status-word opening labels linearly with prior-report context, allows
  trailing punctuation after ids, recovers id header lines inside blocks,
  and documents remaining marker/parser boundaries.
- Statuses responses with malformed entries, missing required
  `isStreaming`/`activity`, invalid guard fields, duplicate session ids, or
  a missing `statuses` key are treated as a fetch failure (abandonment
  deferred, reports still collected) instead of marking sessions absent.
  Queue metadata validates dispatch ids, non-symlink package paths,
  base/content-hash types, extra precedence/sanitization, and package hash
  markers; seq state is sanitized and seq saves are serialized with unique
  temp files so applied sends are not duplicated; watch skips flush instead
  of blocking on a held flush lock and reports the skip; malformed
  registry/session/cwd/model/max_active values report explicit reasons.
- Report parsing rejects other-id blocks claimed by inner id headers,
  supports literal-newline id headers (including `Report id:`/`ID:`),
  recognizes invalid-suffix other-id marker lines as block boundaries,
  allows trailing punctuation on inline/dedicated/preceding id forms,
  tightens id boundary punctuation, and avoids quadratic legacy marker
  scans.
- `send` serializes duplicate checks through delivery with a reentrant send
  lock (skipped for `--dry-run`, released during `--wait`/nested waits) and
  rechecks duplicates after save-first wait/lock reacquisition; strict
  `fetch_messages` payload validation queues/errors send when session
  messages cannot be verified and preflights missing/model mismatch first;
  `flush` shares that lock and returns a locked sentinel when nonblocking,
  isolates deliver exceptions and cleanup failures, tolerates post-apply
  package write failures, requires matching package hash markers, validates
  queue filenames/ledger project/type/base/session/hash/mode/goal_path,
  64-hex content hashes, package headers, strict goal-only extra metadata,
  and whitespace-free fields, quarantines/invalidates queue files with a
  persistent marker when ledger recording fails after apply, and recovers
  already-present session messages with structured header/goal matching
  without resending (and holds if session messages cannot be fetched).
  Quarantine marker failures keep or invalidate the queue file instead of
  unlinking it; malformed apply responses and non-integer `appliedThrough`
  become recorded `unknown` without resend; quarantined `.failed`
  dispatches are never queue-lost abandoned and checks tolerate rename
  races. Goal packages require the exact `/goal Read <goal_path> and complete the
  work exactly as instructed there.` first line, token-bounded report id and
  hash; normal packages require `[pi-dispatch] ` header and token-bounded
  fields. Flush holds same-content queues when another dispatch is `unknown`,
  cancels duplicate entries only after successful ledger cancellation,
  detects same-hash packages under other dispatch ids, blocks record-failed
  same-content follow-ups (cancel attempted before quarantine), and holds on
  invalid/missing message payloads. Goal/report matching is same-line
  marker/id and standalone hash-line based (quoted marker lines do not
  match as completion reports, while quoted goal markers in queued sends
  are cancelled to avoid double execution); duplicate normal header fields
  are rejected. `goal_complete`
  fallback requires all id tokens to be the target id; preceding other ids
  on the same marker line override later own ids; literal dedicated
  prefixed lines match real-newline forms and `Report` is singular.
  Applied dispatches with failed ledger records are retried/recovered as
  sent/unknown instead of cancelled, abandoned same-hash resends are
  allowed in flush only when session package ids map to abandoned/cancelled
  ledger records, unknown blockers are reconciled before holding, orphan
  queue entries without ledger records are removed without applying,
  recovery requires explicit validated `recover_event` markers (un-applied
  duplicates carry cancelled intent), same-marker-line other-id tokens block
  ownership, and watch lock-setup failures are reported as errors. Watch
  hook cycles cap subprocess hooks to the remaining total budget, rotate
  failed/deferred transitions across cycles, stop remaining hooks after a
  state-save failure, report locked skips with a warning, defer initial
  history seeding while the ledger file is absent, and retain notified ids
  unpruned (accepted linear-growth/at-least-once tradeoff). Ledger
  partial-read errors hold all flush processing and return non-zero;
  bad-meta/missing-project queue entries with queued ledger state are held
  with an error while true orphans are removed; recovery marker errors
  surface as non-zero collect/flush exits even with no targets and stale
  valid markers are cleaned; session same-hash matching cancels on
  missing/ambiguous/duplicate header fields or ambiguous goal ids; internal
  non-field lines are fully token-checked while field lines remain ignored
  (documented asymmetry); quoted goal markers cancel queued sends to avoid
  double execution; and README/design parser, timeout, exit-code and
  malformed-queue wording matches the implementation. Queue/ledger safety
  now holds flush entries while the ledger is absent/empty/whitespace-only,
  holds queues with coexisting quarantine markers or incomplete recovery,
  suppresses watch transitions/persistence on mid-cycle ledger errors, saves
  bootstrap `seed_pending` with `seed_cutoff` on initial ledger errors/fatal
  reads, validates finite cutoff (missing/invalid is an invalid state),
  seeds only `state_ts + 1 <= cutoff`, wraps ledger IO/decode errors as
  unified ledger errors, returns non-zero from collect on ledger errors,
  suppresses dry-run preview on ledger errors, continues remaining hooks
  after a post-hook state-save failure (at-least-once), preserves
  deferred order on invalid hook cycles, uses ASCII-safe JSON for ledger and
  watch state, and aligns closing-marker adjacency/suffix-own-id parsing and
  literal-segment normalization/drop semantics with docs. Non-dry-run send
  (including steer) refuses to apply when the ledger has read errors; status
  exits non-zero on ledger errors; collect/watch surface held queue files when
  the ledger is missing/empty; collect/flush wrap queue glob/listing errors as
  unified non-zero errors; huge seed_cutoff integers are invalid state; and
  literal other-id fallback scanning is limited to the selected report's raw
  marker line, handling prose/wrapper prefixes and multiple literal blocks,
  and exempts unresolved/decisions and prose/other blocks outside the selected
  block. Send rechecks ledger errors immediately before queueing/applying
  (including after save-first waits), dry-run reports ledger errors instead of
  a misleading preflight, status exits non-zero on ledger errors/orphans/queue
  listing failures and sorts by numeric state_ts, collect continues report
  collection when queue listing fails, and flush announces orphan removal with
  a non-zero exit. Send checks the ledger again at queue-append time under the
  ledger lock (cleaning queue/package files on failure) and before recording
  applied/unknown results, returning record-failed-applied instead of
  extending a broken ledger; dry-run distinguishes fatal ledger wording.
  Orphan queue detection re-reads states under a read-only/nonblocking send
  lock, reports lock contention as deferred, status is read-only and
  surfaces orphans/ledger fatal queue files, watch flushes leftover queue
  files even without queued ledger state, and all flush orphan variants
  report removal/non-zero only after successful unlink. Literal report
  scanning uses the selected block's raw segment range, handles multiple
  blocks on one physical line and initial-parse successes, and exempts
  free-text only at block tails. Literal guards now also cover the direct
  selected block, prefixed second blocks on the same physical line, and
  preceding literal id lines, with linear suffix scans. Send refuses to
  recreate a vanished ledger during apply/queue (record-failed), scan
  reports lock appearance/open failure with queue counts, retries one torn
  read, and returns early on an empty queue; flush orphan wording is neutral
  and invalid-JSON removals are announced. Flush expected-state appends
  require the pre-send ledger history, hold when the immediate pre-send
  ledger record disappeared, and send captures its history baseline at the
  ledger gate (uncertain capture = history). Orphan scan rejects non-regular/
  FIFO lock paths, maps flock/open failures to dedicated counted deferrals,
  re-lists on lock failure, includes counts on generic failures, and handles
  general prose-prefixed same-line blocks of up to 200 characters and
  free-text-then-next-marker literal forms (including prefixed next markers);
  the linearity test now uses 2000 id segments with a time bound. All writer
  locks share FIFO/non-regular rejection and post-flock inode verification,
  pre-send flush records that disappear are held, flush expected-state appends
  raise record-failed when the dispatch record is None, scan misclassification
  and counts are tightened, the suspended send lock closes its old descriptor,
  and timeout killpg OSError falls back to proc.kill (both-kill failure is
  noted). Collect/send/queue fail closed on recreated ledgers via universal
  None-record errors and inode/content-prefix snapshots; free-text trimming
  preserves intermediate segments and rejects >200-char prefixed next blocks;
  watch.lock uses the common no-follow inode-verified helper, suspended/nested
  send-lock state is consistent, quarantine markers without records are kept
  with errors, and duplicate cancellation no longer deletes record-less
  queues. Gate-time history is retained when snapshot capture fails (send
  refuses), flush already-in-session/recovery/cancel appends carry snapshots,
  mixed literal-free-text + real-field forms are rejected while marker
  mentions in free text are preserved, writer flock errors are unified,
  nested suspension preserves depth, locks are re-verified on exit, save-first
  aborts on ledger collect errors only (unrelated queue/marker warnings are
  kept), and hook drain/non-timeout communicate failures are noted. Exit lock
  verification warns without turning committed appends into failures; scan
  read locks fail on replacement; gate snapshot is taken before the history
  check; snapshot matching is fd based; recovery/cancel defer without a
  snapshot; mixed mention-line promotion is rejected while free-text marker
  mentions are preserved. Parser ownership rules: any other-dispatch id token on the marker
  line, in the bounded preceding region (up to 5 lines), on internal
  non-field lines, or on the closing marker blocks the block; field-line
  values remain ignored (documented asymmetry); literal prefixed dedicated
  lines parse like real newlines; dedicated-id scanning is linear.
  Statuses/entry deferred collections use the short 60-second throttle;
  inner `BlockingIOError`s are no longer confused with send-lock
  contention; and project/base/type `hash:` injection and
  prefix/dedicated-id parser forms are handled consistently. Queue/package cleanup on ledger failure, `register-session`
  response/shape validation, `verified` watch terminal, no-activity 60s
  throttling, malformed apply/lib shape handling, and negative wait
  validation are covered. Report parsing handles `Report`/markdown/`#`/`!`
  prefixed headers as a class, multiple trailing punctuation, and linear
  prefix/literal scans. Symlink/hardlink/TOCTOU threat-model limits are
  documented.

## [0.3.0] - 2026-12-22

### Added

- `send --steer`: deliver a correction to a running session immediately,
  bypassing the busy/`max_active` queue via PI WEB's
  `streamingBehavior: "steer"`. Recorded as the terminal `steered` state;
  no report contract and no `max_active` slot.

### Fixed

- Report `status` synonyms (`completed`, `failed`, …) are normalized
  instead of being discarded, and an unknown status with other report
  fields present is collected as `partial` (original kept in
  `status_raw`), so finished work is not settled as report-less. The
  contract template now states the status is exactly one value.

## [0.2.0] - 2026-12-19

### Added

- Abandonment settling: dispatches whose report can never arrive (session
  stopped mid-dispatch, turn ended without the structured report, send
  never delivered, queue file lost) are settled into the new terminal
  `abandoned` state with reason and evidence recorded in the ledger,
  instead of holding their project's `max_active` slot forever. Aborted
  tails settle immediately; missing reports and undelivered sends settle
  after a 30-minute grace period. `flush`/`send` settle the occupying
  dispatch when idle yet blocked, `collect` isolates per-dispatch
  failures, and `status`/`collect`/`flush` show dispatch ages and the
  occupying dispatch when held.
- Report blocks written with `id=<dispatch_id>` are now collected, not
  just `id:<dispatch_id>`; `--wait` returns them too.
- Abandonment grace is measured from the latest available evidence
  (last activity, dispatch message, tail assistant, or state record), so
  a just-sent dispatch is never settled as no-report. Aborted immediate
  settling also respects pending work and later user turns, and
  same-goal continuation injections are matched by goal id when known.
- Terminal `abandoned`/`cancelled` content may be resent, including when
  the duplicate's session is absent from statuses, but only if every
  ledger dispatch with the same content hash is abandoned/cancelled; a
  closed dispatch still blocks resending. `unknown` confirmation
  is restricted to dispatch user messages and reports, and a sent
  dispatch whose message has disappeared is settled after grace.
  `flush` refreshes states after an unknown outcome so `max_active` is
  enforced. Ledger transition races return the actual ledger state.
- Abandonment evidence records the dispatch message entry id/timestamp
  and queue-lost queued time/elapsed age.

## [0.1.0] - 2026-12-13

First public release.

### Added

- Idempotent dispatches: the same package (project + base + body) is not sent
  twice while the previous dispatch is unfinished, checked against both the
  ledger and the session's existing messages.
- Busy queue: when the destination session is streaming, work is queued
  instead of interrupting it, and `flush` sends queued packages once the
  session is idle. `max_active` keeps a project strictly serial by default.
- Append-only ledger: every dispatch is a JSONL event sequence
  (`queued → sent → replied / blocked / unknown …`); state is derived from
  events rather than overwritten in a state file.
- Structured report collection: `collect` reads Pi replies and extracts the
  report block; `status` lists unfinished dispatches.
- `/goal` mode: sends a headerless `/goal` message for the pi-goal extension,
  with `--save-first` writing the package to the target machine first and
  verifying it by sha256 before the goal is sent.
- `doctor`: connectivity and pi-web version compatibility check.
- English and Japanese READMEs, `docs/design.md`, and an example registry.

[Unreleased]: https://github.com/wai55555/pi-web-dispatch/compare/v0.7.0...HEAD
[0.7.0]: https://github.com/wai55555/pi-web-dispatch/compare/v0.6.0...v0.7.0
[0.6.0]: https://github.com/wai55555/pi-web-dispatch/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/wai55555/pi-web-dispatch/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/wai55555/pi-web-dispatch/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/wai55555/pi-web-dispatch/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/wai55555/pi-web-dispatch/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/wai55555/pi-web-dispatch/releases/tag/v0.1.0
