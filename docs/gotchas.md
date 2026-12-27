# Gotchas

Behaviour of gregoreo that is correct, deliberate, and still likely to surprise
you. Each entry says what you might expect, what happens instead, why, and
where the decision is recorded. The ADRs explain the reasoning in full; this
page exists so you meet these on purpose, not in an incident.

New entries are added whenever a change creates behaviour like this. A
reviewer who finds a surprising behaviour missing here treats it as a finding.

Each package keeps its own gotchas in `gregoreo/<package>/docs/gotchas.md`;
the entries about the checks, the log's formats and storage, and its
reading are in
[gregoreo/facts/docs/gotchas.md](../gregoreo/facts/docs/gotchas.md), and
those about admission, delivery inside `ingest` and compaction in
[gregoreo/ingest/docs/gotchas.md](../gregoreo/ingest/docs/gotchas.md), and
those about the pages, the answers and the followers of `query` in
[gregoreo/query/docs/gotchas.md](../gregoreo/query/docs/gotchas.md), and
those about the journal of `deliver` in
[gregoreo/deliver/docs/gotchas.md](../gregoreo/deliver/docs/gotchas.md), and
those about the requests that go through the gateway in
[gregoreo/gateway/docs/gotchas.md](../gregoreo/gateway/docs/gotchas.md). An
entry that spans packages stays here.

## Storage

### A fact can be gone from the log while its state lives on

- **You might expect:** if `/status` reports a problem, the fact that started it is
  in the log.
- **What happens:** a fact such as `DeliveryFailed` is written once, when the
  problem starts. Retention may delete its segment later; the state carries on
  in every snapshot since. Ask `/status`, not the log, for the current state.
- **Where:** ADR [0027](adr/0027-snapshot-at-the-start-of-each-segment.md),
  [0038](adr/0038-problems-are-facts.md).

### An idle shard's files outlive its TTL until its next write

- **You might expect:** once a segment is past the TTL, its file is deleted,
  whether or not the shard still writes.
- **What happens:** segment files are deleted only at a roll, and a shard that
  stopped writing doesn't roll, so its old segments stay on disk. What it
  answers is not affected: `latest` and `read_series` skip a sample older
  than the clock minus the TTL whenever they are asked, and the samples of a segment a disk
  limit deleted (within the TTL) leave memory with its `RetentionForced`, so neither `latest`
  nor a resend's duplicate check finds them. The store answers exactly
  what a store restarted at that moment would.
- **Why:** retention runs on the store's own write path, with no timer (the
  store has no thread): a segment, a TTL drop and an evicted sample all wait
  for the same roll. Reads apply the TTL themselves, with the predicate a
  start's eviction uses, so no answer depends on when the last roll was.
- **Watch out:** the log's own `LogWriter.read_series` is a plain read with
  no clock, so it does return those samples until the files go. Read through
  the store (`TimeSeriesStore.read_series`) unless you want what is on disk.
- **Where:** `TimeSeriesStore.latest`, `read_series`, `roll_and_retain`'s `_retain` and `_delete_segment` in
  `gregoreo/ingest/application/store.py`, ADR [0029](adr/0029-retention-ttl-per-tenant.md);
  the cases were found by the compaction time-lapse
  (`tests/test_compaction_store.py`) and fixed as ADR 0029's amendment
  records.

### Retention deletes a segment the start never read without reading it

- **You might expect:** a segment about to be deleted is read first, so damage
  in it stops the deletion.
- **What happens:** it depends on whether this process read the segment.
  - **One a local start skipped** (older than the hot tail, never read by a
    query since) is deleted by its `RetentionForced` unread. Damage inside
    it goes with it, unseen; so does the delete's catalog check (no
    definition or drop the catalog lacks), which now guards only segments
    this process read.
  - **One this process read** (the hot tail as it ages, or one a query
    read) is read once more for the catalog check. On damage the delete
    raises `WALCorrupted` before anything is deleted, and the store stops;
    the `RetentionForced` is already written and synced, and the next start
    completes the deletion by that fact without reading the segment again.
- **What "damage" means for a `.col` read here:** the delete decodes no block
  (`compacted.skim`): it checks the file's records and offsets, the physical
  hash, the layout, the index order, and the definitions and drops put back
  at their LSNs. Every torn or flipped byte stops it; a block forged past
  the hash (resealed) is deleted unseen.
- **Why:** reading an old segment at its deletion could refuse a log after a
  start had already repaired it, which breaks "a refused start leaves the
  medium as found"; damage older than the hot tail is `gregoreo verify`'s
  to find. The catalog guard holds by construction (WAL first, then the
  catalog, reconciled at every start). Not decoding blocks: retention runs
  on `ingest`'s one thread, and an 8 MiB segment's blocks took 1.66 s there
  (0.12 s skimmed).
- **Where:** `LogWriter.delete_segment`, `TimeSeriesStore._delete_segment`,
  `compacted.skim`; ADR [0042](adr/0042-local-recovery.md) ("Retention
  deletes an unread segment unread"), [0040](adr/0040-compacted-segments.md);
  `test_retention_deletes_a_damaged_older_segment_without_reading_it`,
  `test_a_corrupt_deleted_segment_stops_the_store_and_a_local_restart_deletes_it`,
  `test_skim_does_not_see_a_forged_block_body`.

### The scraping leaders' seed is trusted at start

- **You might expect:** a start checks the scraping leaders it starts from against
  the log that led to them, as every start did.
- **What happens:** the leaders come from the newest closed segment's
  snapshot and are trusted, like every other field of a snapshot; the
  changes after it are checked against them. The changes that led to that
  snapshot are in segments a start doesn't read. `gregoreo verify` compares
  every retained snapshot's leaders with the replay.
- **Where:** ADR [0034](adr/0034-ha-pairs-a-leader-per-cluster.md) (amendment),
  [0042](adr/0042-local-recovery.md).

### Memory holds the hot tail, even with no retention at all

- **You might expect:** a store opened without a TTL keeps every sample in
  memory, as it once did.
- **What happens:** at every roll the registry drops each series' samples
  older than the new hot tail, keeping only its newest sample. The log and
  `read_series` keep everything; memory doesn't. `latest` and the out-of-order
  guard are unaffected.
- **Why:** a restart replays only the hot tail, so live holds the same.
- **Where:** `SeriesRegistry.roll`, `Series.roll`, ADR [0042](adr/0042-local-recovery.md)
  ("Memory is the hot tail").

### A series' old newest sample stays in memory until the next roll

- **What happens:** a series keeps its newest sample past the hot tail (so
  `latest` still answers). When it gets a new sample, it holds both, the old
  one and the new one, until the next roll drops the old one. So the samples
  held are at most the hot tail's plus one per series, not the hot tail's
  exactly.
- **Where:** `Series` (its marks), ADR [0042](adr/0042-local-recovery.md); the
  time-lapse asserts the bound every simulated hour (`_held_bounded`,
  `tests/test_compaction_store.py`).

### Every TTL deletion writes a fact and an audit entry

- **You might expect:** only forced deletions (a disk limit) leave a trace.
- **What happens:** every deletion of a segment by retention is a
  `RetentionForced` record before its file goes, with `reason` `"ttl"` or
  `"max_disk_bytes"`, and one audit entry: one each per segment deleted.
  The name is older than the TTL reason. A log with a TTL therefore has
  more records than the same input without one, and LSNs after them shift.
- **Why:** each snapshot carries a manifest of the closed segments, which
  must follow from the snapshot plus the facts after it.
- **Where:** `TimeSeriesStore._forget`, ADR [0042](adr/0042-local-recovery.md)
  ("Every deletion is a fact"), [0029](adr/0029-retention-ttl-per-tenant.md)
  (amendment).

### A start never rolls, even when its active segment is full

- **What happens:** a start doesn't roll. A segment that facts
  filled (a roll's retention, a compaction's commit) stays the active one,
  past its size, until the next batch rolls it; so does a batch a crash left
  between its write and its roll. An idle shard's TTL pass waits for its
  next batch after a restart.
- **Why:** live rolls such a segment only at the next batch, and a restart
  must answer what live would (durable LSN, manifest, hot tail, resend
  decisions).
- **Where:** `TimeSeriesStore.__init__` (its last line), ADR
  [0042](adr/0042-local-recovery.md) ("A start never rolls"),
  [0029](adr/0029-retention-ttl-per-tenant.md) (amendment);
  `test_a_restart_after_facts_filled_the_segment_answers_as_live`.

### A sample's unit can be too big for a record, though the sample fits

- **You might expect:** a sample whose definition fits a record is
  written.
- **What happens:** a sample's decisions are part of its unit, and a unit
  never spans records. A new series with very long labels that fires at
  once (its definition, the sample, the phase change and an alert change
  naming a long group) can pass 64 KiB: the sample is refused as
  unencodable, and nothing of it is written or decided. The same series'
  next sample, deciding nothing, fits.
- **Where:** `encode_events` in `gregoreo/facts/infrastructure/event_log.py`,
  `admit` in `gregoreo/ingest/application/admission.py`.

### A dropped series' phase closing is in the audit, not in the WAL

- **You might expect:** every `SeriesPhaseChanged` the audit holds to be an
  entry of the WAL.
- **What happens:** only a sample's decisions are recorded. A drop's
  closings (`cause = series_dropped`), like its alert closings, are derived
  at the drop's LSN, audited in the drop's write, and derived again by a
  start that lost that write.
- **Where:** `closings` in `gregoreo/ingest/application/deciding.py`, ADR
  [0049](adr/0049-decisions-are-facts-in-the-wal.md).

### A sample's decisions are ordered by the identity string, not by name

- **You might expect:** check `a`'s decisions before check `a-b`'s, as
  the names sort.
- **What happens:** the WAL and the audit both order them by the identity
  as one string, `check@version`, and `"a-b@…" < "a@…"`, since `-` sorts
  before `@`. Sorting by the tuple `(check, version)` gives the other
  order, which both logs refuse.
- **Why:** one order in both logs, so every reader has one comparator.
- **Where:** `CanonicalOrder` in `gregoreo/facts/infrastructure/decision_codec.py`,
  `audit_order` in `gregoreo/ingest/application/deciding.py`.

## Operations

### A corrupted log exits 65, and `ingest` won't repair it

- **What happens:** `ingest` exits with 65 (`EX_DATAERR`) and one line on stderr.
  A torn tail (an interrupted last write) is repaired silently; corruption
  anywhere else is refused, so nothing is lost by guessing.
- **Exit codes:**

  | code | meaning |
  |---|---|
  | 0 | stopped by SIGTERM or SIGINT |
  | 2 | refused at start: bad arguments or config, or the data directory is locked by another `ingest` |
  | 65 | corrupted log |
  | 70 | the disk failed (EIO, ENOSPC), at start or while running; the same as fail-stop |
  | 1 | anything else |

- **Where:** ADR [0003](adr/0003-sync-every-record-and-torn-tail-recovery.md),
  [0039](adr/0039-the-disk-medium.md).

### `gregoreo verify` is the full check a start skips, and runs beside `ingest`

- **What happens:** `python -m gregoreo verify --data DIR [--config DIR]`
  reads every retained segment as a full-read start does and writes
  nothing: no lock, no sync, no file created or deleted, on any medium.
- **Exit codes:**

  | code | meaning |
  |---|---|
  | 0 | the log checks out; stdout: `verified N segments, LSN [START, END)`, followed without `--config` by `; check sections checked at the codec level only (no --config)`; with `--config`, one more line per check its replay quarantined: `<identity> quarantined at LSN <n>: <error type>: <message>` (a `DecisionMismatch` too: a check's problem, not damage) |
  | 65 | a mismatch, naming the segment and the check (`segment S: ...`) |
  | 75 | the log changed under every pass (a busy `ingest`): nothing found damaged, run it again later |
  | 2 | unusable arguments, an unreadable segment (EACCES), or no log: none of the log's files, or one caught mid-creation, which holds nothing acknowledged. A catalog and audit log whose segments are all gone is 65, as for `ingest` |
  | 70 | any other disk error (EIO) |
  | 1 | anything else, with a traceback: a bug |

- **Beside `ingest`, files go while it reads.** Retention deletes, a
  compaction retires a `.seg`, a restart of `ingest` deletes an aborted
  `.col` or a stale catalog generation. A pass opens every file before it
  reads any, and a file it opened stays readable after `ingest` unlinks it:
  a segment that goes after that was read whole, and is accepted, without
  reading anything again, when the manifest read afresh at the end says a
  fact deleted or retired it. One no fact explains (an operator's `rm`,
  of the active segment too) is 65 at once: `read, then gone, and no fact
  says it went`. If that fresh read meets a deletion in progress, the pass
  is read again. A `.col` committed during the pass (its fact read by the
  pass) is read late, once the whole replay is done, not trusted unread.
  A pass that failed while the log moved for another reason (a file gone
  between the listing and its open, a late `.col` deleted before it was
  opened) is read again, up to 3 passes, when a fresh local read of the
  manifest shows the log moved or accepts the directory as it is now. "The
  log changed under verify 3 times" means a busy `ingest` kept moving it
  that way: exit 75, not 65; run it again (the message names the last
  pass's refusal).
- **Without `--config`** no check's snapshot section is decoded by its check
  type (the snapshot codec still frames it as bytes), so a section only its
  check would refuse passes. The output says so: the success line ends
  `; check sections checked at the codec level only (no --config)`, and
  `VerifyReport.sections_restored` is False. Give the shard's config to
  check them.
- **The report:** `N` counts a segment whose deletion fact is durable and whose
  delete a crash cut short (the next start finishes it). `END` is where the
  valid records end: a torn tail, which the next start cuts, is accepted and
  not counted.
- **Refusals name the segment**, `segment S: ...`, for a start's refusals too.
- **Where:** `gregoreo/__main__.py`, `verify_log` in `gregoreo/verify/__init__.py`,
  ADR [0042](adr/0042-local-recovery.md) ("`gregoreo verify`");
  `tests/test_verify.py`.

### After a removal, the owed count is smaller than the decisions waiting

- **You might expect:** the banner's "N notifications owed" to be the sum
  of the decisions each alert page says wait behind the failing delivery.
- **What happens:** when a check is removed, or its version changes, while
  delivery fails, the banner counts one closing for that identity,
  however many alerts it closed (and one even when nothing was
  open). The page of each alert it closed names that one closing in its
  `blocked_by`, so three pages can name a decision each while the banner says 1.
  The page of an alert that had resolved before names nothing.
- **Why:** a closing supersedes all that is owed of its identity, so only the
  closing will go out. Counting the superseded ones would promise
  notifications that never do.
- **Where:** `Owed.decided` in `gregoreo/facts/domain/owed.py`,
  `ShardView.owed_decisions` in `gregoreo/query/domain/shard_view.py`.

### What `ingest` owes is not always what its audit says, in three cases

- **You might expect:** what `query` folds from the audit to be exactly what `ingest` owes
  (`store.owed`), as both keep it in `Owed`. (`deliver` owes less by design:
  [owed.md](../gregoreo/facts/docs/owed.md).)
- **What happens:** of a sound log, three cases break that. (An audit that lost
  entries is damage, and owes less without a word:
  [Entries lost from an audit log are noticed by nobody](../gregoreo/facts/docs/gotchas.md#entries-lost-from-an-audit-log-are-noticed-by-nobody).)
  - One given to a running store with `subscribe` (tests, embedding): `ingest` owes its
    notifications until a restart. The audit never holds them, as no fact defines the
    check, so `query` does not count them and `deliver` does not hand them on.
  - One that breaks the check contract by deciding otherwise on replay without raising:
    after a restart the store owes what the replay decided, and the audit holds what was
    decided live. So `deliver` can hand on an alert that `ingest` does not owe, or leave
    out one that it does. That is a defect of the check, or a release that changed its
    decisions without a new `EVALUATION_SEMANTICS`.
  - One whose definition was audited by a start that did not have it in its config. It takes two
    cuts and a config that comes back. A start brings `b` with a threshold of 0.5 and is cut when
    the definition is in the WAL and not in the audit. The next has `b` at 0.7, or no `b`: it
    audits that definition to catch up, with no alert, as it does not run `b` at 0.5, and is cut
    before it writes its fact about `b`. Then a start has `b` at 0.5 again and announces its firing
    alert at the definition's LSN, which the audit has passed. `ingest` owes that alert, and
    nobody is told of it: `deliver` and `query` never see it. Once it has been owed for 60
    seconds the gateway's `/status` is 503, with no problem listed. A restart does not end that,
    and neither does the alert's resolving. Removing the check or changing its definition does:
    the closing supersedes what is owed of the version.
- **Why:** the audit holds what the defined checks decided, when they decided it. Of
  the two decisions of the second kind nothing in the log says which was right. Where the
  decision is recorded in the WAL with its sample, a replay that differs is seen, and
  the check is quarantined (`DecisionMismatch`). It goes unseen for an alert that a definition
  announced, as that decision is only in the audit.
- **Why the third is not repaired:** a start works out what a definition announces from the checks
  of its config. The case goes when a start builds its checks from the definitions in the log. The
  option was to write the start's own facts before the catch-up: more steps in a start that is to
  be replaced.
- **Where:** `_decided` and `__init__` in `gregoreo/ingest/application/store.py`, `audited` in
  `gregoreo/facts/domain/owed.py`, `tests/test_owed_in_the_audit.py`.

### The journal holds a notification that the pages call "not sent"

- **You might expect:** once `deliver` has journaled a notification, `ingest` to
  count it as delivered.
- **What happens:** that is so only once `ingest` has acknowledged `deliver`'s report. Until then
  the notification is owed in `ingest`, and `query`'s pages say "not sent ✗", while the journal
  holds its line. As a rule that is a moment. It lasts while `ingest` is away, when the
  sync of the line failed, and when no record can hold the delivery. The status page says "owed"
  first, and "not sent ✗" only once a delivery failed or is overdue.
- **Why:** `deliver` sends first and reports after, and only a `Delivered` in the log counts for
  the others. The two processes each tell the truth about their own side.
- **Where:** ADR [0083](adr/0083-deliver-goes-on-from-what-is-owed.md),
  [gregoreo/deliver](../gregoreo/deliver/README.md).

### `query.application.facts` is not `gregoreo.facts`

- **You might expect:** a module named `facts` under `query` to be part of
  the shared language, or the shared language to live there.
- **What happens:** `gregoreo/query/application/facts.py` turns audit
  entries into the JSON rows `query`'s answers show; the shared language
  (the facts themselves, their formats and the log's one reading) is the
  package `gregoreo/facts/`, which every process imports.
- **Why:** both are about facts, one as the log holds them and one as
  `query` shows them; the module keeps its name, and an import says which
  by its full path (`gregoreo.query.application.facts`).
- **Where:** ADR [0065](adr/0065-one-directory-per-process.md),
  `tests/test_architecture.py` (rule 3: `query` imports `gregoreo.facts`
  and itself).

## Testing gregoreo

Surprises met while testing gregoreo itself. They matter to anyone writing a
test here, and to the Rust port, which is tested against this version.

### On macOS nothing runs, not even the tests

- **You might expect:** `uv run pytest` or `uv run python -m gregoreo ingest`
  on a Mac runs as it did before ADR 0052, perhaps with a few failures.
- **What happens:** `pytest` stops before collecting anything, exit code 2,
  with one line naming the `gates` service for the whole gate and the `dev`
  service for one test or a slow suite; every
  `python -m gregoreo` command exits 2 before it opens anything, with one
  line naming the `dev` service. The same on any system but Linux.
- **Why:** the log's durability rests on Linux's `fdatasync`, and no other
  platform's sync is kept. Without the refusal a Mac printed hundreds of
  `AttributeError: module 'os' has no attribute 'fdatasync'` among
  thousands of passing tests, which reads as a broken branch, and `ingest`
  left a 0-byte catalog behind before it failed.
- **What to do:** run in the container (docs/development.md, "What runs
  where"). `-m js`, `-m containers` and `-m lazyfs` need more than the image
  has, and run in CI.
- **Where:** `main` in `gregoreo/__main__.py`, `tests/conftest.py`, ADR
  [0052](adr/0052-linux-only.md).

### The container rebuilds its image on every run

- **You might expect:** `docker compose run` uses the image it built the
  first time, as it does by default: it builds only an image that is
  missing.
- **What happens:** the `gates` and `dev` services set `pull_policy: build`,
  so each run builds first; when nothing changed that is a second of cached
  layers. An image started any other way (`docker run linux-gates-gates`,
  an IDE's run configuration) is whatever was built last, which may be an
  older CPython.
- **Why:** without the rebuild, a bump of the base image or of uv was gated
  on the image built before the bump, and passed on the old CPython.
- **Where:** `compose.yaml`, `Dockerfile`.

### The container's copy step can print tar errors and still go on

- **What happens:** each run copies the read-only worktree into the
  container with `tar | tar`. Through a VM's bind mount (Podman or Docker
  Desktop on a Mac) tar may print `file changed as we read it` and exit 1 on
  every run, while the copy is whole. The run prints `tar exited N; the
  listings decide` and goes on.
- **Why tar's status is not trusted:** GNU tar exits 1 for "file changed"
  and also for "file removed before we read it", which an unreadable file
  gets through the same mount while the copy lacks it. So the entrypoint
  compares a listing of the worktree (minus the excludes) with one of the
  copy, names and types, and stops before the command on any difference,
  printing it. A mode-000 file in the worktree stops the run.
- **Limit:** contents are not compared; a file edited during the copy may be
  copied half old, half new.
- **Where:** the entrypoint in `compose.yaml`.

### Never bind-mount into /work: the entrypoint clears it

- **What happens:** a run with an extra mount at or under `/work` (`docker
  compose run -v ./gregoreo:/work/gregoreo dev ...`) is refused before its
  command: `refused: /work/gregoreo is mounted at or under /work, which this
  entrypoint clears`, exit 1.
- **Why:** the entrypoint starts by clearing `/work` (`rm -rf /work/*`) and
  then copies the worktree there. Through a writable bind mount the clearing
  deletes the host's files; once it deleted a worktree's `gregoreo/` until it
  was restored from git. The worktree is already in the container, read-only,
  at `/src`, and every run gets a fresh copy of it, so a change on the host
  needs no mount: run again.
- **How it is checked:** the entrypoint reads the kernel's mount table
  (`/proc/self/mountinfo`) before the clearing; `tests/test_compose_guard.py`
  runs that guard on mount tables of its own.
- **Where:** the entrypoint in `compose.yaml`.

### A seam can hide a call that skips the poison check

- **What happened:** the poison tests failed `FileOps.fsync`, the seam, and
  checked `append`, `read` and `recover` afterwards. `cut_tail`, also a
  truncate and a sync, never checked the poison, and no test called it on a
  poisoned handle. A test that fails `os.fdatasync` itself with EIO, and
  then tries every call, found it.
- **Rule:** a refusal test tries every public call of the refused object,
  not the ones the code was written to refuse.
- **Where:** `WriteAheadLog.cut_tail` in `gregoreo/facts/infrastructure/wal.py`,
  `tests/test_wal.py`, ADR [0039](adr/0039-the-disk-medium.md) ("fsyncgate").

### In a container, an orphan needs an init to be reaped

- **What happened:** `test_a_worker_dies_with_its_parent` (`-m process`)
  timed out in the `dev` service: the compaction worker had exited, but as
  a zombie, still answering `kill(pid, 0)`. Its parent was killed, so it
  was reparented to PID 1, which was the test command itself (the
  entrypoint `exec`s it), and nothing reaped it.
- **Rule:** a container that runs tests which kill parents needs an init as
  PID 1; the services set `init: true`. On a host, PID 1 is an init already.
- **Where:** `compose.yaml`, `tests/test_compactor.py`.

### A sleep is a lower bound, never a margin

- **What happened:** a kill meant to land before `ingest` bound slept up to
  20 ms after start, on the reasoning that a start takes longer. A loaded
  macOS CI runner (before ADR 0052) overslept it past the bind, and the test
  failed.
- **Rule:** a test must not depend on the scheduler being fast. Make the
  condition hold by construction (here: kill at once, with no sleep) instead
  of guessing a margin. Narrowing a margin only makes the flake rarer.
- **Where:** `tests/test_kill9.py`.

### `kill -9` does not lose unsynced data

- **What happens:** killing a process leaves the page cache alone, so data
  written but never fsynced survives. A missing fsync passes every kill test.
- **Rule:** power cuts are tested by the system-call sweep
  (`tests/test_disk_crashes.py`), which drops what wasn't synced, and by
  LazyFS. Kill tests cover the real process: its signals, its build child
  and recovery.
- **Where:** `tests/test_kill9.py`, ADR [0039](adr/0039-the-disk-medium.md).

### A fuzz test that fails in its own setup tests nothing

- **What happened:** a decoder fuzz test decompressed one record of a zstd
  stream that spans several records, so its setup raised before any decoder
  ran. That one failed loudly. Its first fix was quieter: streams of several
  records were skipped from zstd-level damage and fell through to a trivial
  one, so the test passed while no longer damaging what it was written for.
  A review caught it.
- **Rule:** build damaged inputs with the builder's own code (here
  `compacted.build`'s `_stream_records`), not with a second copy of its layout, and
  check that the damage actually reaches the decoder.
- **Where:** `tests/test_fuzz_decoders.py`.

### A crash sweep must pin which states are allowed, not only that recovery works

- **What happened:** a two-phase crash sweep accepted any checkpoint of the
  protocol after the second crash. A restart that lost a durable
  `SegmentCompacted` fact passed all 194 cuts. Now each phase may only reach
  checkpoints at or after what the previous phase proved durable.
- **Rule:** after a crash, the log must read as just before or just after the
  step that was cut, and never as earlier than what was already durable.
- **Where:** `tests/test_compaction_crashes.py`.

### A reference model can be wrong too

- **What happened:** the equivalence machine's model of check memory assumed a
  check with no section in the newest snapshot starts over. It doesn't when
  the check is quarantined, or when its identity was subscribed again with
  no roll since. Random seeds found it; the store was right.
- **Rule:** when a model and the store disagree, find out which one is wrong
  before changing either, and write the answer into the model's docstring.
- **Where:** `tests/test_snapshots.py`.

### Hypothesis can't `@example` a test that draws with `st.data()`

- **What happened:** the fuzz found a `.col` whose damaged block record a
  range read accepted and `expand` refused, in a test that draws its input
  with `st.data()`. Hypothesis refuses an explicit `@example` on such a test,
  so the found input can't be pinned there.
- **Rule:** pin the input as an `@example` on a sibling test that takes the
  same input as plain arguments, and check that it fails before the fix.
- **Where:** `tests/test_fuzz_decoders.py`
  (`test_any_col_records_read_selectively_exactly_or_are_corruption`, beside
  `test_a_damaged_col_reads_selectively_exactly_or_is_corruption`).

### A mutant that changes nothing observable is not a gap in the tests

- **What happened:** a mutant made a start warm a newly added check from the
  oldest retained segment instead of the hot tail. Every test stayed green:
  the check was an N-of-M over its last 3 samples, so warming it on more
  history ends in the same state. It is an equivalent mutant there, not a
  missed bug. (2026-12-13: N-of-M is removed, ADR
  [0043](adr/0043-one-check-type.md); the time-lapse's check (`_flap`) now
  waits 2 samples in a row, where the same reasoning holds: its state
  depends on its last few samples only.)
- **Another:** `count == debounce.n` in place of `count >= debounce.n` in
  `_held` ([`checks/series_phase_machine.py`](../gregoreo/facts/domain/checks/series_phase_machine.py))
  survives every test, and is equivalent: a `Samples(n)` window starts at
  1, grows by one a sample, and leaves its phase at the sample that
  reaches n, so its count never passes n. A gap restarts it at 1, and a
  restored count comes from a snapshot of the same definition (the same
  identity, so the same n). `>=` stays because it states the rule ("at
  least n") rather than relying on that argument.
- **Rule:** before adding a test for a surviving mutant, ask whether any
  input can tell it apart; if none can, record why
  rather than write a test that can't fail.
- **Where:** the time-lapse in `tests/test_compaction_store.py`
  (`_against_full_read`, whose comment says what each comparison catches).

### A mutant is killed only by a test that passes without it

- **What happened:** a mutation run reported every mutant killed. One fuzz
  test killed most of them, unrelated ones too. The mutated copy of the
  tree had brought along `.hypothesis/`, whose saved failing example
  (`text='b'`, a hostile label landing in the same group as the store's
  own `host="b"` series) failed that test with no mutant at all.
- **Rule:** run the unmutated copy green first. Copy no `.hypothesis/`. A
  kill counts only when the run's FAILED lines name a test (its log lines
  are not one). And a fuzzed text that is also a name or a group in the
  fixture changes the fixture's shape, not only its text: exclude such
  collisions by name, and say why.
- **Where:** `COLLIDING` in `tests/test_fragments.py`.

### A structural test proves a call is made, not that it is needed

- **What happened:** a test pins that every deleting crash sweep cuts the
  `fsync`, the `sync_directory` and the `unlink`, so the directory sync
  after an unlink is made. Once a start deleted unread segments by their
  facts, a store-level sweep with that sync removed passed: the next start
  re-deletes the resurrected segment, so the store never sees it. Only a
  sweep that reads the log itself, before any store repairs it, shows the
  harm (the log reads back samples a durable fact removed), and that is
  what any log-level reader in the window (`verify`, a tool) would see.
- **Rule:** for each durability call, keep a behavioural test that fails
  without it, observed below whatever repairs the damage. A structural
  test that the call happens is not that.
- **Where:** `tests/test_compaction_crashes.py`
  (`test_the_delete_sweep_catches_a_forgotten_unlink_sync`),
  `tests/test_disk_crashes.py`
  (`test_a_forgotten_unlink_sync_is_repaired_by_its_deletion_fact`),
  `tests/test_manifest_crashes.py`
  (`test_every_deleting_sweep_cuts_the_durability_calls`).

### The recovery benchmark measures a warm page cache

- **What happens:** `bench/recovery.py` builds a log, then starts it 5 times,
  each in a fresh child. Every start after the build finds the files in the
  page cache, so the times are the CPU work of reading and replaying, not
  the disk. A cold start widens the gap between a full read and a local one.
- **Watch out:** the working directory decides which `gregoreo` the child
  imports (`python -m` puts it first on `sys.path`, whatever `PYTHONPATH`
  says). Each JSON line names the file it imported; check it.
- **Where:** `bench/recovery.py`, ADR [0042](adr/0042-local-recovery.md)
  ("Measurements").

### Tests of damage older than the hot tail must use the full read

- **What happens:** a local start doesn't read segments older than the hot
  tail, so a test that damages one and expects a start to refuse passes
  nothing: the start succeeds. Such tests open with `full_read=True`
  (`open_full_read_store`), and helpers that list the whole log
  (`memory_events`, `disk_events`, `_logged` in `tests/test_quarantine.py`)
  read it fully. Where the local start behaves differently, a test pins
  that beside the full-read one. The `LiveAndRecovered` machine keeps a
  full read for its LSN-prefix check (`Seen`), because how a plain
  projection warms up depends on the start mode.
- **Where:** `tests/stores.py`, `tests/test_local_recovery.py`,
  `tests/test_quarantine.py`.

### Crash sweeps need a boundary before each roll, and at each deletion

- **What happens:** a start never rolls, so a crash after a batch is durable
  and before its roll restarts with the batch unrolled: the live store's
  state just before that roll. And one step can roll and then delete
  several segments, passing through valid states between. The manifest
  sweeps accept the model at each of those boundaries, not only before and
  after a step. They cannot tell an unrolled restart from one that rolled;
  `LocalEqualsFullRead` and
  `test_a_restart_after_facts_filled_the_segment_answers_as_live` hold "a
  start never rolls".
- **Where:** `tests/test_manifest_crashes.py` (`Models`).

### Snapshots and logs moved under tests that pinned them

- **What happens:** every snapshot grew (the manifest's count, a byte per
  series, 98 bytes per closed segment, 16 per held sample), and every TTL
  deletion now writes a fact. Tests that pinned byte offsets, LSNs or sizes
  broke. Derive offsets from the log (`rolled_log` in
  `tests/log_tools.py` reads them back from the medium), compare
  stores with and without retention after removing their `RetentionForced`
  records, and measure size limits again.
- **Also:** `LogWriter.delete_segment` refuses a segment still in the
  manifest, so a test deletes through `tests.stores.forget` or
  `delete_oldest`, which append the fact first; a reference log that keeps
  deleted segments (`KeepingLog`, `KeepAll`) reads through a `LogReader` with
  `keeps_segs=True`, a test seam.
- **Values:** a snapshot keeps newest samples' IEEE bits, NaN payloads
  included, and `Snapshot.__eq__` is false for any NaN (NaN != NaN):
  compare value bits.
- **Where:** `tests/stores.py`, `tests/log_tools.py`, `tests/test_log_writer.py`,
  `tests/test_snapshot_codec.py`.

### Some windows open only inside a roll

- **What happens:** the store rolls the registry before retention runs, so in
  its own flow no deletion lands between a series' new sample and the next
  roll. A test of what a deletion does there sets the disk limit from the
  sizes a twin store without one reaches, so the roll's own retention pass
  deletes exactly the segments it wants gone. And a roll reads exactly one
  file: the new segment's own `recover`, which learns where the empty file
  ends; tests that count a roll's reads allow it.
- **Where:** `tests/test_eviction.py`
  (`test_old_newest_then_new_sample_then_delete_live_equals_restart`,
  `test_a_roll_reads_no_segment`).

### Tests see internal state through the medium and through answers, never through a private name

- **You might expect:** a test that asks which segments a log has read, puts
  a store in a damaged state, or asks whether a compaction is open, looks at
  the log's or the store's own fields.
- **What happens instead:** private names are refused in tests (ADR 0070),
  and each question has a public form:
  - which files were read: `ReadSpy`, a medium that wraps another and counts
    `read`, `recover` and `follow` per file. It counts at the first record
    asked for, as the reads are generators, and a read of a handle opened
    before `reads.clear()` counts too;
  - a damaged state: `MemoryMedium.content` gives a file's records,
    `replace` writes them back changed, and a start meets the damage as it
    would on disk. Under a running store the open handles matter:
    [gregoreo/facts/docs/gotchas.md](../gregoreo/facts/docs/gotchas.md),
    "`MemoryMedium.replace` changes a file under its open handles";
  - whether `start`'s compaction is open: `compaction_write(start, [])`, an
    empty slice. It writes nothing, and answers True only for the open job.
- **Where:** `tests/medium_tools.py`, `tests/test_compaction_store.py`, ADR
  [0070](adr/0070-tests-use-public-api-only.md).

### The committed corpora are anonymized, so four series' bits differ from a raw capture

- **What you might expect:** `bench/corpus/*.jsonl.zst` is exactly what
  Prometheus received from node_exporter.
- **What happens instead:** `python -m bench corpus anonymize` replaced host
  labels (`instance`, uname, DMI, MAC) and moved every timestamp by one
  constant so the first sample is at 2026-01-01T00:00:00Z. The values of
  `node_time_seconds`, `node_boot_time_seconds`, `process_start_time_seconds`
  and `go_memstats_last_gc_time_seconds` are wall-clock seconds, so they were
  shifted by the same offset: their float bits, and so how well they compress,
  differ slightly from a raw capture. Every other value, every delta between
  timestamps and every sample count is bit-identical.
- **Why it does not matter for bytes:** both databases are fed the same
  anonymized input, so the size comparison between them is fair; the absolute
  bytes per sample can differ a little from a raw capture of the same machine.
  The replay moves the corpus to "now" anyway, so the fixed epoch changes no
  measurement.
- **Where it does matter:** the read-back of VictoriaMetrics' samples. The
  committed corpora were shifted in binary float, which left
  `process_start_time_seconds` one ulp off its three decimals
  (1767225592.5640001), and VictoriaMetrics gave every one of those values
  back changed (4,200 and 4,496). The series was then repaired
  (`python -m bench corpus round`, `round_series`: back to three decimals,
  refused beyond 2 ulp, recorded in `meta.rounded`), and the re-run
  measured it: VictoriaMetrics now gives every value back bit for bit. So
  those differences were the shift's, not the database's. The report still
  counts differences in the shifted series apart (`WALL_CLOCK_SECONDS`):
  `node_time_seconds` and `go_memstats_last_gc_time_seconds` keep the
  binary shift's bits, and the lossy verdict rests on the other series.
  The anonymizer now shifts in decimal (next entry).
- **And the files are dated anyway:** they carry no identifier and no
  absolute time, but the commit that added them is dated, so the gaps'
  wall-clock times can be bounded from the repository's history.
- **Where:** `bench/corpus_anonymize.py`, `bench/corpus/README.md`, ADR
  [0041](adr/0041-codec-corpus.md) ("Measurements").

### A shift of a float value must be decimal, not a binary float add

- **What you might expect:** moving a wall-clock value by an offset is
  `value + offset_ms / 1000`.
- **What happens instead:** both the offset in seconds and the sum are
  rounded to binary, so a value with three decimals can come out with
  seventeen significant digits: 1797177592.564 moved back by
  29,951,991.999 s becomes 1767225600.5649998, not 1767225600.565 (the
  committed corpora held values such as 1767225592.5640001 this way, until
  repaired). The value now has digits no exporter wrote: it compresses
  worse, and a database that gives back a short decimal's double instead
  (VictoriaMetrics changed every such value; repaired to the short
  decimal, every one came back bit for bit) is blamed
  for "losing" digits the shift invented.
- **What to do:** add in decimal and round once:
  `float(Decimal(repr(value)) + Decimal(offset_ms) / 1000)`. `repr` is the
  shortest decimal that reads back as the same double, the offset in
  milliseconds is exact, and the sum fits `decimal`'s 28 digits, so a short
  decimal stays short. A whole-second offset with a binary add would also
  be exact, but only if the epoch dropped its milliseconds too.
- **Where:** `bench/corpus_anonymize.py` (`_shift_value`).

### The corpus comparison replays the samples at "now", not when they were recorded

- **What you might expect:** `python -m bench corpus compare` replays a
  corpus at its own timestamps (2026-01-01 for the committed ones).
- **What happens instead:** `corpus_compare.shift` moves every timestamp by
  one constant so the newest sample lands a minute before `now`, the wall
  clock floored to the hour, and both databases get the same shifted
  samples. A window that would cross the start of a UTC month moves back to
  end before it (VictoriaMetrics partitions by month, and two partitions
  would be another number). The report records `now` and where the newest
  sample landed.
- **Why:** gregoreo's TTL counts from the wall clock and would refuse
  samples as old as the recording (pinning `now` to the corpus' own end was
  tried and refused with 400s), and VictoriaMetrics' retention would drop
  them too. One constant keeps every delta and delta-of-delta.
- **The cost:** two runs in different hours write different absolute
  timestamps, so the `.col` total can differ by a few bytes (absolute times
  sit in headers and varints). Runs within one hour are byte-repeatable.
- **Where:** `bench/corpus_compare.py`, ADR [0041](adr/0041-codec-corpus.md).

### Both sides of the corpus comparison divide by the samples sent, not by what they stored

- **What you might expect:** VictoriaMetrics' bytes per sample is its
  storage size over its own `vm_rows`, as its sizing guide computes it.
- **What happens instead:** both headlines divide by the corpus' sample
  count, the samples sent. `vm_rows` is printed beside it (`VM rows vs
  sent`), and gregoreo's run fails unless its `.col` indexes count exactly
  the corpus' samples.
- **Why:** a database that dropped or merged rows would look cheaper per
  stored row. The question is what it costs to keep this input; the same
  denominator on both sides answers it. On the committed corpora the two
  agree (VictoriaMetrics stores every row sent), so today the choice
  changes no number, only what a future difference would mean.
- **Where:** `bench/corpus_compare.py` (`render`, `measure_gregoreo`), ADR
  [0041](adr/0041-codec-corpus.md).

### The committed 15 s corpus has two holes in every series, from a sleeping laptop

- **What you might expect:** a 17.5-hour recording at 15 s spans 17.5
  hours, with a sample every 15 s.
- **What happens instead:** `node-15s.jsonl.zst` spans 18 h 23 min, and
  every series has the same two holes (about 38 and 16 minutes, listed in
  `meta.gaps`), where the recording machine slept. The count is still
  complete, 4,200 samples a series: the collector's duration runs on a
  monotonic clock, which stops while the machine sleeps.
- **Why it is kept:** a gap is real data (a restarted Prometheus leaves
  one), both databases get the same gaps, and it costs each codec two
  irregular delta-of-delta steps per series among 4,200 regular ones.
- **Where:** [`bench/corpus/README.md`](../bench/corpus/README.md), ADR
  [0041](adr/0041-codec-corpus.md).

### The corpus comparison heads with the full segments, not every segment

- **What you might expect:** `CORPUS.md`'s figures for a target cover every
  segment the replay made.
- **What happens instead:** the headline columns cover the full segments
  only, every segment but the last, and the all-segments columns sit beside
  them. The last segment is the only one cut by the corpus' end rather than
  by the segment size: at a target of 4,096 a committed corpus (4,200 or
  4,496 samples a series) leaves a last segment of 112 or 408 a series, and
  its small blocks would pass for the 4,096 the target asked for. The cut
  is made at measurement, so no corpus has to be cut to a multiple of a
  target; with a single segment the row says there is no full one.
- **Where:** `bench/corpus_compare.py` (`GregoreoRow`, `gregoreo_row`), ADR
  [0041](adr/0041-codec-corpus.md) ("Measurements").

### VictoriaMetrics gives some values back changed, so the byte comparison is lossless against lossy

- **What you might expect:** both databases in the corpus comparison give
  back exactly the floats they were sent, so their bytes per sample compare
  like for like.
- **What happens instead:** the read-back exports every sample from
  VictoriaMetrics and compares it bitwise with the corpus. Outside the
  series the anonymization shifted, 1.5 to 1.6% of the node_exporter values
  come back changed (43,660 of 2,692,200 at 15 s), all in series with many
  significant digits (accumulated seconds counters,
  `node_timex_frequency_adjustment_ratio`), by at most about one part in
  10^12. Timestamps all come back exactly. gregoreo's `.col` gives back
  every bit (its builder checks).
- **What it means:** the 2.3 times more bytes gregoreo stores is lossless
  storage set against lossy storage; how much of VictoriaMetrics' smaller
  size the rounding buys is not measured. Splitting timestamp bytes from
  value bytes on each side would tell where its advantage comes from.
- **What the read-back cannot see:** the JSON export writes every NaN as
  `null` and -0.0 as `0`, so a NaN payload (a stale marker against a plain
  NaN) and the sign of zero are counted as unchecked. The committed corpora
  hold neither.
- **Where:** `bench/corpus_compare.py` (`read_back`), ADR
  [0041](adr/0041-codec-corpus.md) ("Measurements").

### LazyFS reads a config path containing "-o" as a missing one

- **You might expect:** a work directory name is only a name, so any
  `tempfile.mkdtemp` directory can hold the LazyFS config.
- **What happens:** LazyFS (pinned commit 3edad01) applies
  `strcasestr(arg, "-o")` to the argument after `--config-path`, takes a
  match for a FUSE option, and falls back to the relative
  `config/default.toml`, then aborts with -6. The match ignores case
  (`-O`) and can be anywhere in the path, for example in a `TMPDIR`. A
  suffix starting with "o" in `lazyfs-<suffix>` (1 in 37 per directory)
  trips it: about 10% of runs of the `lazyfs` job, calculated as
  1 - (36/37)^4 over the 4 directories of a job, not measured. A different
  test fails each time.
- **The fix:** the driver starts LazyFS with the work directory as its
  working directory and passes the bare `lazyfs.toml`, so the argument
  never depends on a directory name. A test names a work directory
  `lazyfs-o0000000` and checks that the working directory plus the argument
  resolve to the config written.
- **Where:** `tests/lazyfs/driver.py`; `tests/test_lazyfs_driver.py`.

### The closure guard resolves references through mypy, and follows a test class's base by its simple name

- **You might expect:** `tests/test_code_style.py` matches a helper's name
  wherever it appears.
- **What happens instead:** it reads the targets mypy resolves
  (`mypy --export-ref-info`), so `self._run` in one class and another
  module's `_run` are told apart. An attribute mypy cannot resolve (an
  `Any` or untyped receiver) reaches nothing and is listed as unresolved,
  which a test refuses: a new untyped receiver fails the guard, not only
  the type gate. An annotation holds no reference.
- **And:** a method a class in `tests/` overrides is a hook, found by
  inheritance with each base matched by its simple name. A base given by a
  variable is followed only when the variable carries the class's name, as
  in `def logging(Handler): class Logged(Handler)`; rename it and the
  override is unseen, the hook reads as single-use, and the guard asks for
  a fold a test would break.
- **And:** the exemption ends with the override. When the last test class
  that overrides a method goes, a method with one caller is a finding, and
  the change of a test asks for a fold in the package.
- **And:** the exemption counts are pinned at the fixpoint, after every
  fold; a fold can still move them (a helper whose callers become one
  closure's turns from "two callers" into a fold of its own).
- **Where:** `tests/test_code_style.py`; ADR
  [0066](adr/0066-names-in-the-code-are-the-glossarys-terms.md)
  (both amendments of 2026-12-19).

### mypy's narrowing has edges the type gate meets

- **You might expect:** a check the code already makes is a check mypy
  sees.
- **What happens instead,** each met while the gate was set up (mypy
  2.5.0, ADR [0068](adr/0068-types-are-checked-at-the-strictest-level.md)):
  - narrowing does not reach a closure defined before it, nor one where
    the variable is assigned after the `def`. Arrange no reassignment after
    the closure, or bind a new local; else pass the value, with a comment;
  - a class pattern does not narrow a generic: `match entry: case
    Recorded(event=SampleAppended())` leaves `entry` a
    `Recorded[DomainEvent]`. `holds(entry, SampleAppended)` (a `TypeIs`)
    does;
  - `state.phase is SeriesPhase.FIRING` does not narrow `state` to
    `SeriesState.Firing`: match on the variant's class;
  - `row["kind"] == "x"` narrows a union of `TypedDict`s to the first
    member of that kind only, and `"key" in row` narrows only `@final`
    `TypedDict`s in a flat union (an alias nested inside the union blocks
    it);
  - a `TypedDict` built with `**` is refused when one of its `NotRequired`
    keys is in no `**` item: spell such a row out;
  - a field first assigned in a closure that `__init__` runs before it
    assigns the field breaks the field's inference: assign fields first;
  - a constrained type variable (`E: (A, B)`) takes no union of its
    constraints;
  - the zstd stubs type `decompressed_size` as `int`, though it is `None`
    for a streamed frame.
- **And:** ruff's B023 flags a loop variable a lambda catches even where
  the lambda runs at once; `functools.partial` binds it and says so.
- **Where:** `gregoreo/`, everywhere the gate checks.

### mypy's error count depends on the platform it runs on

- **You might expect:** the same tree and the same configuration give the
  same mypy result on every machine.
- **What happens instead:** mypy evaluates `sys.platform` checks for the
  platform it runs on and skips the branches for others, so a run on
  macOS checks the darwin branches and a run on Linux the linux ones. The
  count of errors at the gate's setup was 715 on macOS and 712 in the
  Linux container.
- **Why it matters:** the gate is the Linux run (AGENTS.md, "Gates"). A
  clean mypy on macOS does not prove a clean gate, nor the reverse.
- **Where:** ADR
  [0068](adr/0068-types-are-checked-at-the-strictest-level.md) (amended
  2026-12-20), [0052](adr/0052-linux-only.md).

### Drawn arguments are type-checked at run time, but a `NewType` only by its supertype

- **You might expect:** mypy to catch a strategy that draws a value its
  parameter's annotation does not describe.
- **What happens instead:** mypy never compares a strategy with an
  annotation, so it passes one that lies. The tests check at run time:
  `tests/conftest.py` wraps every collected `@given` test, and every state
  machine imports `rule` and `initialize` from `tests/drawn_types.py`, so
  such a draw fails the test with `DrawnTypeMismatch`. At run time a
  `NewType` is its supertype: `@given(st.integers())` for `series:
  SeriesId` passes, and only a value of another class (a `str`) is caught.
- **Watch out:**
  - a new state machine imports `rule` and `initialize` from
    `tests/drawn_types.py`, not from `hypothesis.stateful`;
    `test_no_test_file_draws_through_hypothesis_own_rule_or_initialize`
    refuses a test file that does not;
  - a `@given` test defined inside another test is not collected, so it is
    not checked;
  - an annotation that cannot be resolved at run time (a type imported
    only under `TYPE_CHECKING`) fails its own test with a `NameError`,
    whichever parameter it annotates: a fixture's or a `parametrize`
    argument's too, since every annotation is evaluated;
  - a generic class of the suite's own (or of any module but `builtins`,
    `collections.abc` and `collections`) is checked by its origin only:
    its arguments need not be its elements
    (`class TwinList[T](list[tuple[T, T]])`);
  - an annotation form the check does not know (`Never`, `LiteralString`,
    a type variable) fails with `TypeError: cannot check a drawn argument
    against …`: add it to `matches` and to its table in
    `tests/test_drawn_types.py`.
- **Where:** `tests/drawn_types.py` (what `matches` checks, and what is not
  checked), `tests/conftest.py`, ADR
  [0068](adr/0068-types-are-checked-at-the-strictest-level.md) (amended
  2026-12-22).

### The dead-code gate calls a method the standard library calls dead

- **You might expect:** vulture reports only code nothing runs.
- **What happens instead:** it reads `gregoreo/` alone and matches by name,
  so it reports `do_POST`, `daemon_threads` or `request_queue_size`, which
  `http.server` and `socketserver` look up by name; the keys of a
  `TypedDict` answer, which the code writes as string keys; and every name
  only a test calls, crash-model seams such as `MemoryMedium.crash`
  included. The reverse holds too: a whitelist entry counts as a use of
  that name anywhere, so an entry `dead` (a `TypedDict` key) hides any
  other unused `dead`.
- **Why it matters:** an entry kept after its use went would hide new dead
  code of the same name, so `tests/test_vulture_gate.py` takes each entry
  out in turn and fails when vulture no longer reports it. A parameter a
  signature needs but the body does not use is named with a leading
  underscore instead of entered (`_explain` in `send_error`): an entry
  `explain` would hide the `explain` functions.
- **And:** vulture also keeps a name quietly by configuration, and the
  gate's tests close those ways (its command alone does not). A `# noqa`
  on a definition's line, bare or with a `V` code, is honoured: a
  `# noqa: F841` written for ruff also silences vulture's "unused
  variable". A `[tool.vulture]` table in pyproject.toml
  (`ignore_names`, `exclude`) is read from the working directory. Every
  name in a module's `__all__` counts as used, so a dead function
  re-exported from a package passes. `from m import x as x` counts `x` as
  used. The tests run the gate on a copy with every `# noqa` comment
  stripped and every `__all__` blanked, refuse any vulture table, and
  refuse an import alias that repeats its name anywhere under `gregoreo/`
  (ruff's PLC0414 says so too, but not in an `__init__.py`), and any
  import alias at all in a package's `__init__.py`, where a renamed import
  is a re-export and vulture still counts the original name. Code that
  pretends to use a name (a string holding "# noqa" on the definition's
  line, a `_` variable holding it, a `getattr` literal, a type comment)
  still passes: that is a review's to catch (ADR 0069, "The threat
  model").
- **Where:** ADR [0069](adr/0069-dead-code-is-a-gate.md),
  `vulture_whitelist.py`, `tests/test_vulture_gate.py`.

### A pool's threads hold the interpreter's exit, even after `shutdown(wait=False)`

- **You might expect:** a test that gives up on its work with
  `future.result(timeout)` fails, and the run goes on.
- **What happens instead:** with a `ThreadPoolExecutor`, the `with` block
  waits for its threads with no limit, and the interpreter's exit joins them
  even after `shutdown(wait=False, cancel_futures=True)`. Work that never
  returns hangs the run after the `TimeoutError` was raised (probed: raised at
  1 s, the process still alive at 15 s).
- **Rule:** work a test waits for with a timeout runs on a daemon thread,
  which neither waits for: `in_background` in `tests/background.py`. The
  cost accepted: a worker that timed out is not stopped. It runs on beside
  the tests that follow until it returns, or until the process ends and cuts
  it without its `finally`.
- **Where:** `tests/background.py` and its callers.

### The dead-code gate never reports an unused variable with one leading underscore

- **You might expect:** an alias nothing uses, `_Scanner = AuditScanner`,
  fails the gate as `Scanner = AuditScanner` does.
- **What happens instead:** vulture takes a variable's one leading
  underscore to mean "unused on purpose" and says nothing. Two underscores
  (`__Scanner`), an attribute set on an instance (`self._x`), a function or
  a class named so are reported. No other gate reads the line either: ruff's
  unused-variable rule looks inside functions only, and `private_uses`
  refuses who takes the name, not the name.
- **Why it matters:** such an alias stood in `audit_log` for the tests alone,
  a second name for one thing. `tests/test_audit_log.py`
  (`test_no_name_lives_in_the_code_only_for_the_tests`) pins that it stays
  gone; any other one is a review's to catch.
- **Where:** ADR [0069](adr/0069-dead-code-is-a-gate.md),
  ADR [0070](adr/0070-tests-use-public-api-only.md).

### A caught `HTTPError` is an open answer, and whoever catches it closes it

- **You might expect:** `except OSError` around `urlopen` leaves nothing to
  clean up: the call raised, so there is no answer to close.
- **What happens instead:** an `HTTPError` is both the exception and the open
  answer, with its socket and its body. One that is caught and dropped warns
  at once (a `ResourceWarning`). One kept in a local of the function that
  caught it sits in a reference cycle (the error, its traceback, the frame
  that holds the error), so only the garbage collector frees it. pytest may
  then report it only at the end of the session: every test passed, and the
  exit code is 1.
- **Rule:** a poll that catches an `HTTPError` calls its `close()` before it
  polls again. The status and the message stay readable after that.
- **Where:** `eventually` in `tests/containers/conftest.py`, `_wait` in
  `bench/corpus_collect.py`, `wait_healthy` in `bench/stack.py`,
  `measure_vm` in `bench/corpus_compare.py`;
  `tests/unclosed_answers.py` finds what a poll left open.

### A socket a test leaves open fails another test

- **You might expect:** a test that fails before it closes its client is the
  one test reported.
- **What happens instead:** the socket stays open until its finaliser runs,
  often during a later test in the same process. The finaliser warns
  (`ResourceWarning`), a warning is an error here, and that later test fails
  too, or alone where the first one passed. Under pytest-xdist the bystander
  is some later test of the same worker, so it changes from run to run.
- **What happened:** `test_shutdown_ends_the_streams` failed on a race of its
  own, and `test_read_series_is_the_same_in_every_form_and_as_written`, in
  another file and with no socket in it, failed beside it.
- **Rule:** what a test opens is closed however the test ends:
  `contextlib.closing`, an `ExitStack`, or a fixture that closes what is left.
  When a test fails on an unclosed socket it never opened, look at the tests
  that ran before it in that worker; `python -X tracemalloc=25` makes the
  warning say where the socket was opened.
- **Where:** `SseClient` in `tests/test_query_http.py`; ADR
  [0076](adr/0076-the-gates-run-in-parallel.md).

### A record file a test leaves open warns of nothing

- **You might expect:** a forgotten record file is reported as a forgotten
  socket or `open()` file is, by a `ResourceWarning` when it is collected.
- **What happens instead:** a record file (`WriteAheadLog`) holds the bare
  number `os.open` returned. Python knows no owner for it, so collecting the
  object closes nothing and says nothing: only `close()` does. The open files
  add up over the tests of one process, until `select.select` refuses a
  descriptor of 1024 or more in a test that leaked nothing.
- **What happened:** the cases of a crash sweep left about 8,500 open, and two
  tests of the compactor failed in some parallel runs and not in others.
- **Rule:** close what `open` gave, in a `finally` or a `with`. A test that
  leaves a file open now fails by the file's name. To wait on a descriptor use
  `select.poll` or `selectors`, which have no such limit.
- **Where:** `_files_closed` in `tests/conftest.py`, `tests/test_leaks.py`;
  ADR [0076](adr/0076-the-gates-run-in-parallel.md).

### A check moved to a copy of the store asks less than it did

- **You might expect:** a time-lapse that compares in a forked child, on an
  exact copy of the stores, checks what it checked before, only sooner.
- **What happens instead:** a read is not without effect on the store it reads:
  it may fill a cache, or mark a segment as read, which has it checked when it
  is deleted. In a child that is lost, so the live store goes on as if nobody
  had read it. And whatever the test does to the live store before the fork,
  a write above all, may mend what the compare was to find.
- **What happened:** the first version passed with two planted defects the old
  one had caught, and most deleted segments were no longer checked. Every
  assertion was still there.
- **Rule:** fork first, then make the same calls on the live store, in the same
  order. A faster check is held to the old one by planted defects, not by a
  sound run that gives the same bytes.
- **What to do** when a time-lapse fails with "not forked beside the threads":
  an earlier test of the same worker left a thread running. Look for the
  thread's owner by the name in the message, not at the time-lapse.
- **Where:** `TimeLapse` in `tests/test_compaction_store.py`
  (`test_stores_compared_in_a_child_meet_the_same_calls`), `tests/forked.py`;
  ADR [0077](adr/0077-a-time-lapse-compares-in-a-forked-child.md).

### A forked child can collect its parent's garbage before its first line runs

- **You might expect:** a child that calls `gc.freeze()` as its first act leaves
  alone what the parent had not collected yet.
- **What happens instead:** `os.fork` runs Python code in the child before it
  returns: `threading` registers a hook that mends its locks. An allocation
  there may start a collection. The parent's finalisers then run in the child
  and again in the parent, a file's flush included.
- **How it shows:** now and then, by how many objects earlier tests of the same
  worker had left. `test_the_parents_garbage_is_not_collected_in_a_child` failed
  in one full run and passed in the next.
- **Rule:** turn the collector off before the fork. The child freezes, then
  turns it on again; the parent turns it on once the fork has returned.
- **Where:** `Forked.check` and `Forked._run` in `tests/forked.py`; ADR
  [0077](adr/0077-a-time-lapse-compares-in-a-forked-child.md).

### `tracemalloc`'s peak counts what earlier tests still hold

- **You might expect:** a test that starts `tracemalloc`, does its work and
  reads the peak has measured its work.
- **What happens instead:** where tracing was on already (`python -X
  tracemalloc`, used to find who left a socket open), `start()` changes
  nothing, and the peak counts everything allocated since the process began
  and still held. A bound of 1 MiB on refusing a zstd bomb failed at 54 MB,
  with nothing wrong in the refusal. Which tests came before decides the
  number, and under pytest-xdist that changes from run to run.
- **Rule:** measure from a baseline: reset the peak, read what is held now,
  do the work, and subtract. `traced_peak` does that, and leaves a run that
  was tracing still tracing.
- **Where:** `tests/traced_memory.py` and its callers.

### A count of steps also counts what the garbage collector runs

- **You might expect:** the number of steps the interpreter takes in a piece of
  work, by `sys.monitoring`, is the same at each run, unlike a time.
- **What happens instead:** a collection that comes due during the work runs
  finalisers and the callbacks of weak references, and their steps are counted
  too. The garbage is that of earlier tests of the same worker. `tests/stores.py`
  keeps its stores in two `WeakKeyDictionary`s, so each dead store costs two
  steps; what one test file left, collected at once, took 30,000.
- **How it shows:** a bound on operations fails in one full run and never alone.
  `test_a_start_costs_each_check_the_same_however_many_there_are` was off by
  1,032 where 1,000 is allowed, and a start itself is off by about 120.
- **Rule:** hold the collector off while anything is counted, with
  `uncollected`. Don't widen the bound: it would hide what it is there to find.
- **Where:** `tests/uncollected.py` and its callers.
