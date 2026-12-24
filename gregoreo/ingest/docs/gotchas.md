# Gotchas: ingest

Behaviour of `ingest` that is correct, deliberate, and still likely to
surprise you: admission, configuration, delivery as it runs inside `ingest`
today, and compaction, which `ingest` schedules and commits. Each entry says
what you might expect, what happens instead, why, and where the decision is
recorded. A gotcha that spans packages stays in the root
[gotchas](../../../docs/gotchas.md).

## Ingestion

### An older sample of a series is refused, and vmagent then drops it

- **You might expect:** samples that arrive late are stored in their place.
- **What happens:** each series is kept in time order. A sample older than the
  series' last one is refused (400 on remote write). vmagent does not retry a
  400, so those samples are lost.
- **What to do:** run vmagent with `-remoteWrite.queues=1`. With several queues,
  blocks held back by a dropped connection or a slow write are sent by several
  workers at once, and a newer block can overtake an older one.
- **Why:** checks replay deterministically only over ordered input. Late
  samples are planned through a watermark, a fact in the log saying how far
  a shard's data time has reached, with its own ADR and benchmark (ADR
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
  log can't encode) are refused one by one and reported in the result. The
  rest of the batch is written.
- **Where:** [docs/features.md](../../../docs/features.md#group-commit), ADR [0013](../../../docs/adr/0013-group-commit-one-record-per-batch.md),
  [0037](../../../docs/adr/0037-labels-normalized-at-ingest.md).

### Only `\n` ends a line of the text format

- **You might expect:** a text body may end its lines in any way an editor
  knows, a bare `\r` included.
- **What happens:** a line ends at `\n` only (`\r\n` works, its `\r` is
  stripped as whitespace). Samples separated by a bare `\r` are one line, and
  that line is refused: `a 1 5\rb 2 5` is a 400 naming line 1, and neither
  sample is written. With labels on the last sample only, `a 1 5\rb{x="1"} 2 5`,
  it is refused for the blank inside the metric name. If such a body starts
  with `#`, all of it is one comment: 204, and nothing is written.
- **Why:** the format ends a line at `\n`, and a label value may hold any other
  line separator as it is. Python's `str.splitlines()` also cuts at a lone
  `\r`, `\v`, `\f`, U+001C to U+001E, U+0085, U+2028 and U+2029, so
  `m{a="x<U+2028>y"} 1 5` was cut in two: an error for the first half, and for
  the second a sample of a series named `y"}` that nobody sent.
- **Where:** `TextParser.parse`.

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

### A log failure ends the process with no answer to anyone

- **You might expect:** the request whose write failed hears a 503, and
  `ingest` closes its store before it exits.
- **What happens:** what `append_batch` or a compaction step raises is one
  critical line, then `os._exit(70)`. The sender in hand and those that wait
  see a dropped connection, and nothing is closed. They resend; what was
  durable already is a duplicate.
- **Why:** an answer and a `close()` can each hang on the disk that failed,
  and a process that hangs in its exit looks alive to its supervisor.
- **An error while decoding is not one:** it cannot have touched the store.
  It is a traceback on stderr and a dropped connection, and `ingest` goes on.
- **Where:** `log_failure_exits` in
  `gregoreo/ingest/adapters/remote_write/http_ingest.py`;
  ADR [0072](../../../docs/adr/0072-ingest-has-one-thread.md);
  `tests/test_serve_loop.py`, `tests/test_one_thread.py`.

### One client holds up everyone

- **You might expect:** a client that is slow, or connects and says nothing,
  costs only itself.
- **What happens:** `ingest` serves one HTTP request at a time. A silent
  connection is dropped after 5 s (`REQUEST_TIMEOUT`), and nobody else is
  served until then; ten in a row cost 50 s. A client that keeps sending,
  however slowly, is not dropped: every other request, the clients of the
  ingest port, the alerts and `/health` wait until it is done. A slow client of
  the port itself holds up nobody.
- **A sender that gave up is still served.** Its request waits in the backlog
  and is written like any other, and its resend is a duplicate. No request is
  turned away with a 503, so an overloaded `ingest` spends time on requests
  nobody waits for.
- **A stop waits too.** SIGTERM lets the request in hand finish. If that
  takes longer than the supervisor's grace period (10 s in Docker), the stop
  becomes a kill, which recovery handles.
- **What to do:** keep `ingest` on localhost, its default, or put something in
  front of it that reads whole requests before it passes them on.
- **Why:** the timeout bounds a silence, not a request. A limit on a whole
  request would have to admit 32 MiB on the slowest link.
- **Where:** `REQUEST_TIMEOUT` in
  `gregoreo/ingest/adapters/remote_write/http_ingest.py`, ADR
  [0072](../../../docs/adr/0072-ingest-has-one-thread.md) ("One request holds
  up everyone").

### `/health` does not answer while a request is served

- **You might expect:** `/health` answers at once as long as the process is
  up.
- **What happens:** it waits for the request in hand like any other. With the
  2000 samples Prometheus sends at most by default that is well under 0.1 s. A
  32 MiB text body took about 8 s, a remote write of 1.4 million samples about
  half a minute (one internal run, orders of magnitude only).
- **What to do:** give a probe a timeout longer than the longest request your
  senders make, or it restarts a healthy `ingest` in the middle of a write.
- **What it tells you:** no answer for longer than that means `ingest` is
  stuck, on a disk that hangs for example.
- **Where:** ADR [0072](../../../docs/adr/0072-ingest-has-one-thread.md)
  ("`/health` is silent while a request is written").

### A request within the limits can need more memory than the machine has

- **You might expect:** a body under `MAX_BODY` and `MAX_DECOMPRESSED` is safe
  to accept.
- **What happens:** the limits bound bytes, not samples. A remote write of
  3.25 million samples in a 30 MB body needed over 3 GB, and the kernel
  killed `ingest` on a machine of 3.7 GB. The sender resends the request after
  the restart, and it happens again. A 17 MiB text body that is one label
  value also ended `ingest` by SIGKILL, in a VM of 3.7 GB; the cause was not
  established, memory in the text parser is likely.
- **What to do:** keep the senders' batches small. Prometheus' default, 2000
  samples, is far below this.
- **Where:** `MAX_BODY` and `MAX_DECOMPRESSED` in
  `gregoreo/ingest/adapters/remote_write/http_ingest.py`, ADR
  [0072](../../../docs/adr/0072-ingest-has-one-thread.md) ("Known limit").

### An acknowledgement on the port does not say that anything was written

- **You might expect:** a sample `ingest` will not take, such as one older than
  the retention time, ends the stream or gets some error, as a 400 does over HTTP.
- **What happens:** its frame is acknowledged like any other. The refusal is a
  line inside the acknowledgement, and a frame whose every sample is refused is
  acknowledged with nothing written. A client that only counts acknowledgements
  loses those samples in silence.
- **What to do:** read the refusals of every acknowledgement.
- **Why:** acknowledged means settled: the client never has to send the fact
  again. A refusal is permanent, so it is settled too, and the other facts of the
  stream are not held back by it.
- **Where:** [port.md](../../facts/docs/port.md) ("ACKNOWLEDGED"),
  `Stream.take` in `gregoreo/ingest/application/stream.py`.

### Part of a frame can be in the log

- **You might expect:** a frame of the port is written whole or not at all, as it is
  acknowledged as a whole.
- **What happens:** a frame is written as records of up to 64 KiB, each synced before
  the next, and a full frame is 9 of them. If `ingest` is killed in between, the
  first samples of the frame are in the log and the rest are not. Checks have
  decided on the first ones, and an alert may have fired. No acknowledgement was sent.
- **What to do:** report the whole frame again on a new stream. The samples already
  written are not written twice.
- **Why:** a request over HTTP was never atomic either. A frame that is would need a
  mark in the WAL where it ends, and a recovery that takes back what comes before a
  missing one.
- **Where:** [port.md](../../facts/docs/port.md) ("Frames"), ADR
  [0079](../../../docs/adr/0079-the-ingest-port-is-a-stream-of-facts.md).

### Code 7, out of order, can mean "already written"

- **You might expect:** a refused sample is not in the log.
- **What happens:** a client reports its samples again after a lost connection. Those
  `ingest` still holds in memory are accepted as duplicates. An older one gets code 7,
  though it was written the first time. It cannot be told from a sample that is
  really late.
- **Example:** a frame has samples of one series at 1000 and at 2000, and both are
  written, but the acknowledgement is lost. Two segments roll before the client is back. Reported again,
  2000 is accepted, as each series' newest sample is always held, and 1000 is refused
  with code 7.
- **What to do:** do not count code 7 as a loss for facts that are reported again.
- **Why:** `ingest` holds the hot tail and each series' newest sample, not all it ever
  wrote, as over HTTP
  ([above](#a-resend-older-than-the-hot-tail-is-refused-as-late)).
- **Where:** [port.md](../../facts/docs/port.md) ("When the stream ends"),
  `SeriesRegistry`.

### A send on the port fails, and the reason is still there to be read

- **You might expect:** once a send fails (a broken pipe, a reset), the connection has
  nothing more to say.
- **What happens:** a frame that does not follow the page ends the stream. `ingest` sends
  the last acknowledgements and STREAM_ENDED, then closes with the client's later frames
  unread. A client that had more frames on their way sees its send fail first. What
  `ingest` said can still be read, up to the end or a reset.
- **What to do:** after a failed send, read to the end before you open a new stream.
- **What goes wrong otherwise:** the client does not learn which frame ended the stream. It
  reports all that is not acknowledged again, that frame first, and so ends every new
  stream too, for ever. In a gateway that is the stream of every request.
- **Where:** [port.md](../../facts/docs/port.md) ("When the stream ends"),
  `Connection.send` in `gregoreo/ingest/adapters/port/port_server.py`.

### The socket's file is there, and nobody listens

- **You might expect:** the file given to `--socket` exists only while `ingest`
  runs.
- **What happens:** it stays after a stop, as after a crash. A connect to it is
  refused, and the next start replaces it.
- **Why:** a stop that removed it by its name could remove the socket of another
  `ingest` started there since, and a start has to cope with a crash's file
  anyway.
- **Where:** `listen` in `gregoreo/ingest/adapters/port/port_server.py`.

### Two `ingest`s started at one moment can share a stale socket's path

- **You might expect:** the second `ingest` given the same `--socket` always
  exits with 2, as it does when the first one is serving.
- **What happens:** if a stale file is there and both start at the same moment,
  both can find it stale. The later one takes the name. The first one goes on,
  serving a socket nobody can reach.
- **Why:** a start tells a stale socket by connecting to it, and between that
  and its own `listen` another start can do the same. It takes a wrong config:
  with one data directory, its lock lets only one of them get that far. The log
  is safe either way. A lock file beside the socket would close the gap, at the
  cost of one more file.
- **Where:** `listen` in `gregoreo/ingest/adapters/port/port_server.py`.

## Configuration

### A leftover `tenant.json`, or a config that can't be read, stops every command

- **You might expect:** a file `ingest` doesn't use to be ignored, and settings
  it can't open to mean the defaults, as a missing `shard.json` does.
- **What happens:** `ingest`, `query`, `verify` and `explain` exit 2 when the
  directory given to `--config` holds the name `tenant.json`: an empty file, a
  directory or a symlink to nothing, and also beside a good `shard.json`. They
  exit 2 as well when `shard.json` is a symlink to nothing, or when the
  directory has no search permission; the error may then name `tenant.json`,
  the first name looked for, though no such file is there.
- **Why:** every key is optional, so the start would succeed on the defaults,
  and the default TTL of 15 days would delete, at the next roll, what a longer
  one kept.
- **What is not refused:** a missing `shard.json` (the defaults), and any other
  name, `Tenant.json` and `tenant.json.bak` among them.
- **Watch out:** the rule covers the settings only. A `checks` directory that
  can't be listed still loads as no checks.
- **What to do:** rename `tenant.json` to `shard.json`; the keys are the same.
- **Where:** `load_config` in `gregoreo/ingest/application/config.py`, ADR
  [0074](../../../docs/adr/0074-shard-not-tenant.md).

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

### A failed compaction is retried quietly

- **You might expect:** a compaction that fails stops `ingest` or shows on
  `/status`.
- **What happens:** a build that raises, a child that dies or cannot start, a
  build past the 10-minute timeout (its child is killed), or a job cancelled by
  retention: each logs one WARNING (logger
  `gregoreo.ingest.infrastructure.compactor`) and nothing else. No fact in the log,
  no `/status` problem, no fail-stop. The `.seg` stays, valid, and is tried
  again once 60 s have passed, in an idle shard too. If retention deleted the
  segment meanwhile, there is nothing to retry: the next segment starts at
  once, with no delay.
- **The WARNING is one line:** of what a failed child wrote on its standard
  error it quotes the last line that is not blank, and the end of that line
  when it is longer than 512 bytes. A traceback's last line is the error
  itself; the rest of the traceback is not kept. With `PYTHONVERBOSE` set the
  last line is the interpreter's clean-up, not the reason: unset it to see why.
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
  fail-stop would turn a disk-saving chore into an outage. The delay keeps a
  segment that fails every time from a hot loop of children. A failure of
  `ingest`'s own appends or sync to the `.col` is different: that is the log's
  disk failing, and it is fail-stop (exit 70) like any other.
- **Where:** `gregoreo/ingest/infrastructure/compactor.py` (`TIMEOUT_S`,
  `RETRY_AFTER_S`, `step` and its `_given_up`), ADR [0040](../../../docs/adr/0040-compacted-segments.md) ("Who builds, who
  writes, who commits");
  `test_a_segment_that_always_fails_holds_back_the_backlog_with_a_warning_per_delay`.

### Compaction can make no progress on an overloaded machine

- **You might expect:** a slow machine compacts late, but compacts.
- **What happens:** the oldest closed segment is always the next one. When
  children start more slowly than segments fill, the backlog grows to the
  TTL, and retention then deletes each segment before its child opens it: a
  WARNING per build, and no `.col` at all.
- **Measured** with 1 KiB segments, a 2 s TTL and 6 CPUs under 12 busy loops:
  1 run of 3 gave up 56 builds in a row and made no `.col` in 30 s; with the
  sender paused, 0 of 4. Few runs, so only an indication, and far from real
  sizes: a 64 MiB segment under a TTL of days leaves a child's start, a
  fraction of a second, no part to play.
- **Why it is accepted:** a segment lost this way was due for deletion, so no
  sample anyone wanted is lost. The cost is disk, a `.seg`'s size instead of
  a `.col`'s, bounded by the TTL. Choosing a younger segment would leave a
  `.seg` among the `.col`s.
- **Where:** `LogWriter.compactable`, `Compactor.step`; `tests/test_kill9.py`
  pauses its sender for this reason; ADR
  [0072](../../../docs/adr/0072-ingest-has-one-thread.md) ("Compaction under a
  sustained overload").

### `ingest` runs a second Python process while it compacts

- **What happens:** each build is a child process
  (`python -m gregoreo.ingest.infrastructure.build_child ...`), one at a time.
  It reads one closed segment, writes its `.col` to its standard output, and
  exits; it writes nothing on disk. It ends with `ingest`: killed on SIGTERM
  and past its timeout, and by the kernel after a fail-stop or a `kill -9`.
  It ignores Ctrl-C (SIGINT reaches the whole foreground process group), so
  a build in flight never looks like a failed one while `ingest` stops.
- **Why:** building a `.col` is CPU work in Python; on `ingest`'s one thread
  it would hold up every request, which would make alerts late.
- **Where:** `gregoreo/ingest/infrastructure/build_child.py`, `child_build` in
  `gregoreo/ingest/infrastructure/compactor.py`, ADR
  [0040](../../../docs/adr/0040-compacted-segments.md) ("Who builds, who writes, who commits").

### Where `prctl` is forbidden, nothing is ever compacted

- **You might expect:** a sandbox that forbids `prctl` (a seccomp profile)
  costs only the child's tie to its parent.
- **What happens:** the child asks the kernel to die with its parent
  (`PR_SET_PDEATHSIG`) before it builds. If that fails, so does the build,
  every time: a WARNING per retry delay that names `prctl`, and every closed
  segment stays a `.seg` until retention deletes it.
- **Why:** the `.seg` is whole, so nothing is lost and the WARNING says why. A
  child without the tie could be left behind by a `kill -9`, one per restart,
  with nothing to show for it.
- **The tie is to a thread, not to the process:** the kernel sends the signal
  when the parent's *thread* that started the child ends. `ingest` has one
  thread, so it is the same moment. A program that starts a build from a
  short-lived thread loses the child when that thread ends.
- **Where:** `main` in `gregoreo/ingest/infrastructure/build_child.py`.

### Without a writable temporary directory, nothing is ever compacted

- **You might expect:** `ingest` needs to write only in `--data`.
- **What happens:** each build's standard error goes to a temporary file. In a
  container with a read-only root and no `/tmp` no build starts: a WARNING
  every 60 s, `compaction of segment N could not start its build
  (FileNotFoundError(2, "No usable temporary directory found in [...]"))`, and
  every closed segment stays a `.seg`. No data is at risk; the cost is disk.
- **When the directory is full** a failing build cannot write its reason: the
  WARNING says the child exited with 120, and gives none.
- **What to do:** mount a small writable `/tmp`, or set `TMPDIR`.
- **Where:** `child_build` in `gregoreo/ingest/infrastructure/compactor.py`,
  ADR [0072](../../../docs/adr/0072-ingest-has-one-thread.md) ("Compaction").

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

### A compaction's child stopped before its exec stops `ingest` too

- **What happened:** a process test sent SIGSTOP to the build child as soon as
  it saw it, and now and then `ingest` ignored SIGTERM until the test's timeout.
- **Why:** `subprocess` starts the child with `vfork`, which holds the parent in
  the kernel until the child runs its own program. For that moment `ingest`
  serves nothing, and a signal waits. It is not lost: once the child went on,
  `ingest` exited 0 every time. The moment is short, and only a stop aimed at
  the new child makes it long. `fork` has no such wait, and copies `ingest`'s
  page tables at every compaction instead.
- **Rule:** a test that stops or counts the child takes it for the child only
  once `/proc/<pid>/cmdline` names `build_child`; until then it shows `ingest`'s.
- **Where:** `child_build` in `gregoreo/ingest/infrastructure/compactor.py`,
  `tests/test_one_thread.py` (`_held_compaction`).

### Two samples of one series can fall in one millisecond

- **What happened:** a process test stamped each request with the time now, and
  now and then `ingest` answered 400 instead of 204.
- **Why:** a request over loopback takes about a fifth of a millisecond, and a
  timestamp counts whole ones. The second sample is not later than the first,
  so it is refused, as it should be.
- **Rule:** a test's timestamps rise by construction (one start plus a counter),
  never by the clock.
- **Where:** `tests/test_one_thread.py` (`_send`).
