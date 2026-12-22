# Gotchas: ingest

Behaviour of `ingest` that is correct, deliberate, and still likely to
surprise you: admission, delivery as it runs inside `ingest` today, and
compaction, which `ingest` schedules and commits. Each entry says what you
might expect, what happens instead, why, and where the decision is
recorded. A gotcha that spans packages stays in the root
[gotchas](../../../docs/gotchas.md).

## Ingestion

### An older sample of a series is refused, and vmagent then drops it

- **You might expect:** samples that arrive late are stored in their place.
- **What happens:** each series is kept in time order. A sample older than the
  series' last one is refused (400 on remote write). vmagent does not retry a
  400, so those samples are lost.
- **What to do:** run vmagent with `-remoteWrite.queues=1`. With several queues,
  blocks held back by a 503 or a slow write are retried by several workers at
  once, and a newer block can overtake an older one.
- **Why:** checks replay deterministically only over ordered input. Late
  samples are planned through a watermark, a fact in the log saying how far
  a tenant's data time has reached, with its own ADR and benchmark (ADR
  [0044](../../../docs/adr/0044-the-check-language-and-the-config-compiler.md), "Decision
  4: the watermark").
- **Where:** [docs/features.md](../../../docs/features.md#pointing-prometheus-and-vmagent-at-gregoreo), ADR [0033](../../../docs/adr/0033-remote-write-ingestion.md).

### A resend older than the hot tail is refused as late

- **You might expect:** a sample sent again (a sender's retry) is accepted as a
  duplicate as long as it is retained, as it was before.
- **What happens:** a resend is a duplicate (204, nothing written) only if
  the registry still holds that sample: the hot tail (the newest closed
  segment and the active one) and each series' newest sample. A resend of an
  older sample is refused as out of order (`OutOfOrderSample`, a 400 on
  remote write), live and after a restart alike. The sample is still in the
  log and readable (`read_series`); only the resend is refused.
- **Why:** memory is bounded by the hot tail, not the TTL, and a restart
  replays only the hot tail; holding every retained sample to recognize
  old resends would make memory grow with the TTL again and make live and
  restart decide differently. Prometheus and vmagent resend within minutes,
  and the hot tail at 64 MiB covers hours.
- **Where:** `SeriesRegistry.roll`, `RecordScratchpad.record`'s `_is_duplicate` and `Series.value_at`,
  ADR [0042](../../../docs/adr/0042-local-recovery.md) ("The behaviour that changes for
  users"), [0029](../../../docs/adr/0029-retention-ttl-per-tenant.md) (amendment, local
  recovery).

### `held` shows a sample past the TTL that `latest` leaves out

- **You might expect:** `TimeSeriesStore.held` and `latest` agree on each
  series' newest sample.
- **What happens:** once a sample is older than the TTL, `latest` leaves it
  out at once, and `held` still gives it until the next roll. A restart
  evicts by the clock as it starts, so there `held` lacks it already: to
  compare a live store with a restart, compare what is within the TTL.
- **Why:** `latest` is bounded by the clock when it is read; memory is freed
  at a roll. `held` says what memory holds, or it could not show that an
  eviction happened. A resend of such a sample is refused as too old either
  way, held or not.
- **Where:** `TimeSeriesStore.held`, `SeriesRegistry.evict_before`, ADR
  [0042](../../../docs/adr/0042-local-recovery.md) ("Memory is the hot tail"),
  [0029](../../../docs/adr/0029-retention-ttl-per-tenant.md).

### One bad sample does not fail its batch

- **You might expect:** a batch (a scrape, a remote-write request) is accepted or
  refused as a whole.
- **What happens:** bad samples (out of order, an empty label value, labels the
  log can't encode) are rejected one by one and reported in the result. The
  rest of the batch is written.
- **Where:** [docs/features.md](../../../docs/features.md#group-commit), ADR [0013](../../../docs/adr/0013-group-commit-one-record-per-batch.md),
  [0037](../../../docs/adr/0037-labels-normalized-at-ingest.md).

### An integer threshold of `2**53 + 1` is refused, `2**53 + 2` loads

- **You might expect:** any integer threshold up to the largest float loads.
- **What happens:** the config refuses an integer threshold a float cannot
  hold exactly, naming the nearest float: `9007199254740993` is refused
  ("not exact as a float, the nearest is 9007199254740992.0"), while
  `9007199254740994` loads. Above `2**53` only some integers have a float
  of their own, so `10**308` is refused too, and is written `1e308`. A number
  with a fraction or an exponent says it is a float and is not refused.
- **Why:** the check holds its threshold as a float, the one value it
  compares and its version hashes. Rounding silently would decide on a
  number the file does not say.
- **Where:** `load_config` (`_build_check`), `Check.__init__`, ADR
  [0026](../../../docs/adr/0026-config-from-the-repo-identity-and-config-applied.md)
  (amendment 2026-12-20).

### The writer thread ending ends the process

- **You might expect:** a `SystemExit` or another `BaseException` raised on
  the writer thread (in a batch, a posted item, or while it reports a log
  failure) ends that thread only, and the server keeps answering.
- **What happens:** the writer is crash-only. Ending any way but `stop()`
  calls `on_fatal`, once, and the process exits (70). The first view is
  computed by `start()` on its caller's thread before the thread exists, so
  what it raises comes out of `start()` unchanged and no thread is started.
  Through `serve`, the exit is not at once: `serve`'s `on_fatal` shuts the
  server down and returns, the writer thread then closes the store, and the
  process exits only after the handlers' `close_timeout`. The dying batch's
  senders get no answer (no refusal is set, unlike after a log failure),
  and a close that hangs holds the exit. A known limit of the writer thread.
- **Why:** a server whose writer is gone would queue requests nobody writes.
  One way out (the process ends) and one way back (recovery from the WAL).
- **Where:** `Writer.start` in `gregoreo/ingest/infrastructure/writer.py`;
  ADR [0033](../../../docs/adr/0033-remote-write-ingestion.md) (amendment
  2026-12-22); `tests/test_writer.py`.

## Delivery

### A notification can arrive twice

- **What happens:** delivery is at least once. After a crash, transitions whose
  delivery wasn't recorded yet are sent again. A failing notifier stops the
  round at the first failure and is retried later; it never fails ingestion.
- **What to do:** deduplicate on `(check, series_id, lsn)`.
- **Where:** ADR [0006](../../../docs/adr/0006-at-least-once-delivery.md),
  [0009](../../../docs/adr/0009-delivered-records-in-the-wal.md).

### Decisions made during warm-up are not sent one by one

- **What happens:** a check warming up replays the hot tail to rebuild its
  state, and the transitions that replay decides are discarded, not
  delivered. A check added through config then announces where it ended up:
  each series it ends FIRING is sent once as OK -> FIRING at the
  `ConfigApplied`. A check added with `subscribe` (tests, embedding) announces
  nothing; only its decisions on new samples go out.
- **Where:** ADR [0006](../../../docs/adr/0006-at-least-once-delivery.md),
  [0026](../../../docs/adr/0026-config-from-the-repo-identity-and-config-applied.md).

## Replay

### Renaming `DecisionMismatch` would change how an old log replays

- **You might expect:** an exception's class name to be code only, free
  to rename like any other identifier.
- **What happens:** a quarantine's fact (`CheckQuarantined`) records its
  error as a value, `ErrorValue`, whose `type` is the exception's class
  name. Replay matches that string once: a recorded decision at the
  quarantine's own sample stays live only when the quarantine's error is
  not `DecisionMismatch.__name__` (`inert`). Rename the class, and a log
  written before the rename holds the old name, so its mismatch
  quarantines replay as if they were apply failures.
- **Why:** a fact holds values, never exception objects (they are read
  back by other processes); the class name is the error's value. ADR
  [0066](../../../docs/adr/0066-names-in-the-code-are-the-glossarys-terms.md)
  renames classes and keeps `DecisionMismatch` as it is.
- **Where:** [`application/deciding.py`](../application/deciding.py)
  (`inert`), `ErrorValue` in
  [`facts/domain/events.py`](../../facts/domain/events.py).

## Compaction

### A damaged `.seg` older than the hot tail holds up compaction, not the start

- **What happens:** the start doesn't read it, so it starts. The compactor's
  child reads it and fails on every retry, a WARNING per retry delay naming
  the segment; every newer segment waits behind it (head-of-line) until
  retention deletes it. The same for a `.seg` replaced by another of the
  same size whose records all read: the build succeeds, the seal refuses
  its `.col` (its chain hash is not the manifest's), and the job is aborted.
- **What to do:** a WARNING that names the same segment again and again is a
  reason to run `gregoreo verify`.
- **Where:** ADR [0042](../../../docs/adr/0042-local-recovery.md), [0040](../../../docs/adr/0040-compacted-segments.md)
  ("Who builds, who writes, who commits").

### A compaction cancelled by retention answers False, not an error

- **You might expect:** retention waits for a segment's compaction to finish, or
  the compaction fails loudly when its segment disappears.
- **What happens:** retention deletes the segment anyway, with the `.col` being
  written. The store's next `compaction_write` or `compaction_commit` for that
  segment returns False, and the caller drops the job. The store raises
  nothing; `ingest`'s Compactor logs the dropped job as a WARNING, as it logs
  every job it gives up, and starts the next segment at once (see "A failed
  compaction is retried quietly" below).
- **Why:** a disk limit exists for when the disk is filling up; a slow builder
  must not hold it back. Retention may run between any two steps of a job, so
  a cancellation is ordinary, not an error.
- **Where:** `TimeSeriesStore._delete_segment` and the compaction methods in
  `gregoreo/ingest/application/store.py`, `gregoreo/ingest/infrastructure/compactor.py`,
  ADR [0040](../../../docs/adr/0040-compacted-segments.md) ("Who builds, who writes, who
  commits").

### A failed compaction is retried quietly, and an idle tenant retries only when it writes

- **You might expect:** a compaction that fails stops `ingest`, shows on
  `/status`, or is retried on a timer until it works.
- **What happens:** a build that raises, a child that dies, a build past the
  10-minute timeout (its child is killed), a pool that can't be started, or
  a job cancelled by retention: each logs one WARNING (logger
  `gregoreo.ingest.infrastructure.compactor`) and nothing else. No fact in the log,
  no `/status` problem, no fail-stop. The `.seg` stays, valid, and is tried
  again once 60 s have passed, at the next trigger: a batch, or another
  job's end. No timer retries it, so a tenant that went idle retries when it
  writes again. If retention deleted the segment meanwhile, there is
  nothing to retry: the next segment starts at once, with no delay.
- **A segment that fails every time holds up all the others:** compaction
  goes oldest first, so every newer segment waits behind it and stays a
  `.seg`. The cost is the whole backlog's disk, not one segment's, until
  retention deletes the stuck segment; with no TTL and no disk limit, that
  is never. Each WARNING (one per retry delay) names the stuck segment and
  the backlog it holds up (`N segments (B bytes) not compacted`): a count
  that keeps growing there means a builder bug or a damaged `.seg` to look
  at. Skipping it was rejected: every closed segment but the newest is a
  `.col`, and a `.seg` left among them would break that rule (ADR [0040](../../../docs/adr/0040-compacted-segments.md),
  head-of-line blocking).
- **Why:** the `.seg` is whole, so a failed compaction loses nothing; a
  fail-stop would turn a disk-saving chore into an outage. The writer does
  only what an item on its queue asks (no timer), and the delay keeps a
  segment that fails every time from a hot loop of spawns. A failure of the
  writer's own appends or sync to the `.col` is different: that is the log's
  disk failing, and it is fail-stop (exit 70) like any other.
- **Where:** `gregoreo/ingest/infrastructure/compactor.py` (`TIMEOUT_S`,
  `RETRY_AFTER_S`, `maybe_start` and its `_given_up`), ADR [0040](../../../docs/adr/0040-compacted-segments.md) ("Who builds, who
  writes, who commits": the protocol, and work reaching the writer as
  posted items, never a timer);
  `test_a_segment_that_always_fails_holds_back_the_backlog_with_a_warning_per_delay`.

### `ingest` runs a second Python process

- **What happens:** from its first compaction on, `ingest` has a child process
  (`python -c "from multiprocessing.spawn import spawn_main; ..."`, beside
  multiprocessing's resource tracker). It reads closed segments and builds
  their `.col`; it never writes. It stays for the next job, and exits with
  `ingest`: on SIGTERM, after a fail-stop, and after a `kill -9` too (it waits
  on its parent and exits once it's gone). A build stuck past the timeout is
  killed, and a new child is spawned for the next job. The child ignores
  Ctrl-C (SIGINT reaches the whole foreground process group): `ingest` stops
  on it and kills the child as it closes, so a build in flight never turns
  into an error on the writer's side.
- **Why:** building a `.col` is CPU work in Python; on a thread of `ingest` it
  would hold the GIL against the writer, which would make alerts late. A
  fork would copy `ingest` mid-flight; spawn starts a clean interpreter.
- **Where:** `gregoreo/ingest/infrastructure/compactor.py` (`spawn_pool`), ADR
  [0040](../../../docs/adr/0040-compacted-segments.md) ("Who builds, who writes, who commits").

### The newest closed segment is never compacted

- **What happens:** every closed segment except the newest becomes `.col`. The
  newest stays a plain `.seg`, because it is the hot tail checks read.
- **Where:** ADR [0040](../../../docs/adr/0040-compacted-segments.md) ("What is compacted, and when").

## Testing

### A failed write to standard output fails again at the interpreter's exit

- **What happened:** the build child wrote its frame to `sys.stdout.buffer`,
  flushed it, and reported a failed flush with one line and status 1. For a
  frame that fits in the buffer it ended with 120 and three lines: the bytes
  stay in the buffer after the failed flush, and the interpreter flushes
  `sys.stdout` once more at its exit. A large frame bypasses the buffer, so
  a test with a large frame alone passed.
- **Rule:** a process whose exit status is a contract writes its output
  through a file object of its own on the same descriptor. A test of a write
  that fails (`/dev/full`) covers a size below the buffer's and one above.
- **Where:** `gregoreo/ingest/infrastructure/build_child.py` (`main`),
  `tests/test_build_child.py` (`test_a_build_that_cannot_be_written_is_a_failed_build`).

### A process pool's worker outlives a parent that was killed

- **What happened:** with a plain `ProcessPoolExecutor`, a `kill -9` of the
  parent (or `os._exit`, which fail-stop uses) left the worker and
  multiprocessing's resource tracker running, orphaned, waiting for work
  for ever. The worker holds its own end of the call queue, so it never
  sees EOF. Every restart of `ingest` would have leaked one. It was found by
  hand while writing the Compactor; no test had killed a parent with a
  live pool.
- **Rule:** a test that kills a process with children checks that the
  children go too. The pool's initializer waits on the parent's sentinel
  and exits with it.
- **Where:** `gregoreo/ingest/infrastructure/compactor.py` (`exit_with_parent`),
  `tests/test_compactor.py` (`test_a_worker_dies_with_its_parent`, `-m process`).
