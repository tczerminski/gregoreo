# 32. Writes and alerting, and queries, are separate processes with separate SLAs

- Status: Accepted (direction); refined by
  [0040](0040-compacted-segments.md) (the format and read API it will
  read); amended 2026-12-13: `serve` is now `ingest`, and the split goes
  down to the data structures (planned); amended 2026-12-14: the query
  process exists, and explains alerts
  ([0045](0045-query-process-and-explain.md)); PromQL is still planned;
  amended by [0065](0065-one-directory-per-process.md): `deliver` exists, minimal, and follows the
  audit into a journal; the refinement of 2026-12-12 (the read API
  `query` would build on) overtaken by 0045; the amendment of 2026-12-13
  on memory corrected 2026-12-20: the held samples have one user, the
  duplicate check, and the memory budget rules them out at GiB segments;
  amended 2026-12-25 by [0038](0038-problems-are-facts.md):
  `DeliveryFailing` is now `DeliveryFailed`;
  amended 2026-12-25: `ingest` sends nothing;
  amended 2026-12-25 by [0083](0083-deliver-goes-on-from-what-is-owed.md): `deliver` reports what went out;
  amended 2026-12-25 by [0085](0085-a-checks-definition-is-a-fact.md): `query` takes no `--config`;
  amended 2026-12-28 by [0090](0090-checks-are-defined-with-a-command.md): a person reports too, with a tool
- Date: 2026-12-11
- Refines: [0020](0020-sharding-kubernetes-native-operator.md) (a shard
  runs two roles), [0022](0022-python-prototype-correctness-first-rust-later.md)
  (one reason is the GIL of the prototype, but not the only one)

## Context

gregoreo must work with Grafana dashboards, so it needs the Prometheus
HTTP query API (`/api/v1/query`, `/api/v1/query_range`, labels, series)
and PromQL. The aim is all of PromQL, starting with the popular part
(`rate`, `increase`, aggregations with `by`, `histogram_quantile`,
binary operators with label matching).

The read side differs from the write side in what it costs and in what it
has to promise:

- A dashboard query can be expensive. A `query_range` over 30 days and a
  thousand series is seconds of CPU and a lot of reading. In one Python
  process it holds the GIL for that time, and `append_batch` waits. The
  checks run in the write path (ADR 0001), so alerts would wait too. The
  Rust rewrite removes the GIL but not the contention for CPU, memory and
  disk reads.
- Alerting does not need PromQL. Every check is evaluated as the sample
  arrives; nothing on the alerting path queries the store.
- The promises differ. A write must never be lost once acknowledged, and
  the time from sample to decision is the project's thesis. A dashboard can
  be a few seconds stale, and a heavy query can be refused.

## Options

1. **One process, queries in it** (today's shape). Simple, one deployable,
   the smallest footprint. A heavy query delays alerts, and one SLA must
   cover both sides, so it is either too strict for queries or too loose
   for alerts.
2. **One process, queries on a thread pool with priorities.** Still one
   interpreter (the GIL) and one memory space: a query that runs out of
   memory takes alerting down with it.
3. **Two processes, one repo** (chosen). `gregoreo ingest` writes and
   alerts; `gregoreo query` serves dashboards and the query API. The same
   package and codecs, the role chosen at start.
4. **Two projects in two repos.** The segment and catalog codecs would
   have to be a versioned library shared between releases. The project has
   no runtime dependencies and keeps no legacy formats, so this adds a
   compatibility problem it otherwise doesn't have. It is worth revisiting
   only if the reader is written in another language.

## Decision

- **Two processes in one repo**: `gregoreo ingest` (writes + alerting) and
  `gregoreo query` (dashboards, the Prometheus-compatible query API, and
  later the MCP that explains alerts).
- **Separate SLAs.**

  | | `ingest`: writes + alerting | `query`: dashboards + API |
  |---|---|---|
  | Durability | an acknowledged write is never lost | n/a: it reads a projection of the log |
  | Latency | p99 from sample to decision | p99 per `query` and `query_range` |
  | Freshness | n/a | data visible within a bound after the write is acknowledged |
  | Overload | never drops writes silently; backpressure | may refuse a heavy query (429, timeout) |
  | Availability | high; a restart is a recovery from the WAL | lower; restarted and scaled without touching alerts |

- **The reader is one more projection of the log.** It reads closed
  segments, which are immutable, and the active segment read-only up to the
  last complete record. The CRC and the hash chain already tell a complete
  record from a torn one, so the reader needs no lock and no request to
  `ingest`.
- **It reads through a port**: "the series matching a selector, with their
  points in `[start - lookback, end]`". The local disk is the first
  implementation; cold storage (closed segments in remote storage) is the
  next. The PromQL engine does not change between them.
- **The segment and catalog formats become a contract** between the two
  processes. Both ship from one commit, so there is still no compatibility
  across releases. The header carries the format version, and a reader
  refuses a version it doesn't know.

## Consequences

- A heavy, failing or out-of-memory query cannot delay or stop alerting.
- `ingest` keeps no query code. The PromQL engine (parser, AST, evaluator,
  function registry) lives in the query role and grows there.
- Two processes cost more memory than one. The footprint is still compared
  stack against stack ([performance = total footprint]): VictoriaMetrics +
  vmalert + Grafana also run as separate components.
- Retention deletes segments that a reader may have open. On Linux an open
  file outlives `unlink`, so a query in flight finishes, and the next one
  doesn't see the deleted range. The same question comes back for objects
  in cold storage.
- Asking why an alert was not sent is nice to have. The architecture does
  not change for it: no near-miss events, nothing extra on the write path.

## Refinement (2026-12-12): what the query process will read

Overtaken by [0045](0045-query-process-and-explain.md): `query` did not
build on `read_series`; it built its own readers, a `LogFollower` under a
`SeriesCache` for charts, checked in tests against a fresh read
(`LogSeries`). The format below holds; the read API named here is history.

ADR [0040](0040-compacted-segments.md). Closed segments but the newest are
now `.col` files: columnar per series, with an index of each block's
series, time range and value range, read from the file's end, so a
dashboard query reads and decodes only the blocks it needs. The read API
it will build on exists in-process: `TenantLog.read_series(series_ids,
start_ts, end_ts)` (lazy, the log's view) and
`TimeSeriesStore.read_series(matcher, start_ts, end_ts)` (a list, TTL
applied). A consistent view for a reader in another process, across a
commit or a retention delete, is still this process's design problem; the
commit order leaves it open on purpose (the `.seg` is deleted last). The
compaction itself runs in a child of `ingest`, for the GIL reason this ADR
gives for queries.

[performance = total footprint]: 0014-alerting-cost-against-a-real-stack.md

## Amendment (2026-12-13): `serve` is now `ingest`, and the split goes down to the data structures

**The rename.** The write process's command and role, `serve`, is now
`ingest`: the roles are `ingest` (write + alerting), `verify`, and the
planned `query`, `compact`, `downsample` and `audit` (below). There is no `serve` alias; the project has no users and keeps no
legacy names, so `python -m gregoreo serve` is an unknown command (argparse,
exit 2). This ADR's filename keeps `serve` so that links to it keep working.

Why: `serve` is generic, since every process serves something (the query
process serves too). `ingest` names what this process does: it ingests and
decides, in the same step, which is the thesis that checks run in the write
path. Options were:

- **`write`.** Says half of it: the checks, the decisions and the
  delivery are not writing.
- **`evaluate`.** Rejected: it suggests periodic, vmalert-style evaluation
  of rules over stored data, the opposite of the thesis.
- **`ingest`** (chosen).
- **`watch`.** Rejected: in a CLI it reads like a file watcher.

The HTTP function `http_ingest.serve(store, host, port, ...)` keeps its
name: it serves HTTP, in the plain sense. The process is `ingest`; the
function it calls to answer requests is still `serve`.

**The direction (planned, not built).** Reads and writes are split not only
into processes but into separate data structures:

- The writer's RAM is O(series + checks), with no historical samples. It
  keeps what deciding a sample needs (series state, check state) and
  nothing for answering range reads. The hot tail of the WAL stays on disk
  (and in the page cache), not in `ingest`'s memory.
- The query side is a separate, read-optimized application. Its indexes are
  derived: built from the WAL, the `.col` files and cold storage, and
  rebuilt from them, so the WAL stays the one source of truth.
- Compaction becomes its own process (`compact`). `ingest` stays the single
  WAL writer: it records `SegmentCompacted`, so every change to the set of
  segments is still a fact in the one log. From then on `ingest` knows
  segments and the facts about them, not how a `.col` encodes samples.
  Two things it does with a `.col` today stay to be placed. The check at
  start of each segment's form and size needs only the manifest (ADR
  0042), not the format. Deleting a `.col` by retention reads its
  definitions and drops first (`compacted.skim`, for the catalog check,
  ADR 0040): whether `ingest` keeps that much of the format, or `compact`
  hands it over, is open.
- Downsampling is its own process too (`downsample`, ADR 0019's amendment
  of 2026-12-13). It reads `.col` and writes derived tiers that `query`
  reads.
- The audit log is built by its own process too (`audit`, ADR 0031's
  amendments of 2026-12-13). Every event, decisions included, goes into the
  WAL. The audit process copies the events, without samples, into
  hash-linked chunks.
- Delivery is its own process too (`deliver`, the amendment below), and
  every process that has something to record reports it to `ingest`, the
  single writer.

**What `ingest` keeps in memory (the target).** Only what deciding the
next sample needs, and no samples:

| state | why | size |
|---|---|---|
| each check's state per series: phase, when its window started | fire, resolve or wait | per check and matched series |
| firing count per alert group | the first series in and the last out move the alert | per group |
| the registry: labels to `series_id` | map an incoming sample to its series; a new one is `SeriesDefined` | per series, the largest item (the labels) |
| routing: series to the checks that observe it | not every check for every sample | per series and match |
| each series' newest sample (time and value) | refuse an older one; a resend of the newest is a duplicate, not a conflict | about 17 bytes per series |
| HA: leader per cluster, newest sample per replica | leader election (ADR 0034) | per cluster and replica |
| pending notifications | delivery in LSN order | what is not delivered yet |
| WAL position and the running hash of the active segment | append, and the hash chain | constant |
| config and quarantines | the rules and their problems | per check |
| HTTP requests in flight | merged into `append_batch` (one at a time since 2026-12-22, ADR 0072) | bounded by the queue (by one request since) |

That is O(series + checks), with no term for samples or time. `ingest`'s
memory grows with cardinality. `query`'s grows with range and step. Two
different curves are one more reason for two processes with their own
limits. A check is an automaton with an accumulator: it keeps a summary
that is enough for the next decision, not the samples behind it. That is
the same idea as state in stream processing. The snapshot at a segment's
start is built from this list too.

Today the registry also keeps the hot tail's samples (about 410 MiB at
64 MiB segments, ADR 0042). One thing uses them: writing. A resent batch
is accepted as duplicates because the registry finds each resent sample,
at any time it holds, with the same value (`RecordBatch.record`'s
`_is_duplicate`, through `Series.value_at`; ADR 0033, "Idempotent
retries"). `read_series` does not: it reads the log on disk, never the
held samples, so moving it to `query` frees none of them. `latest` reads
only each series' newest. (Corrected 2026-12-20: this paragraph first
named `read_series` as a second user.) With
only each series' newest sample in memory, a resend of a sample older than
its series' newest is refused as late: `OutOfOrderSample`, a 400 for the
whole request. A sender whose queue fell behind resends batches that span
several scrapes, so this would refuse retries that are accepted today, as
a resend older than the hot tail's start already is (ADR 0042, "The
behaviour that changes for users"). The options were the hot tail's
`(series, time) -> value` kept in memory (what costs the 410 MiB), a read
of the hot tail on disk for a sample at or below its series' newest time
(a read on the write path, only for resends), a bounded window per series,
or a digest of each request. Decided 2026-12-13 (the memory budget, at
least 8 to 16 GB for `ingest`): the hot tail in memory costs about 3.2
times the hot tail's two segments on disk (410 MiB against 128 MiB; 6.4
times one 64 MiB segment; about 6.4 GiB at 1 GiB segments), which GiB
segments cannot afford, so the samples stay on disk. Still open, to be
decided on data in the writer's own project, between two forms. The first, a
bounded window per series (each series' last k samples, about 256 MB per
million series at k = 16, rebuilt from the on-disk hot tail at a start),
where a resend older than the window is refused as late. The second, a digest of
each request kept in an LRU and stored in the batch's WAL record, so a
resend is recognised without decoding it; it works only if senders resend
identical bytes, which the real-sender containers must show first. The
read of the hot tail on disk is not among the two forms still considered. Reason:
it puts a read on the write path, for every resend, where a window or a digest
answers from memory.
Once the samples leave memory, the largest remaining item is the labels. A Rust version
could keep only a 16-byte hash of the labels to `series_id` in memory, with
the labels on disk in the definitions index, read back only to rule out a
collision. The Python version keeps the plain map, for readability
(ADR 0022).

Today none of this exists: one process holds the registry's samples and the
compaction runs in a child of it (ADR 0040). The ADR's decision above, two
processes with separate SLAs, stands; this is the shape it is heading for.

## Amendment (2026-12-13): `ingest` is the single writer, and the other processes report events to it (planned)

Nothing here is built yet. Today `ingest` delivers notifications itself,
and compaction runs in a child of it (ADR 0040).

**Delivery is its own process, `deliver`.** It takes over everything about
getting an alert to a person: notifiers, routing, and later schedules,
escalations and acknowledgements. It reads the decisions from the WAL's
tail, the active segment included, so this needs decisions to be WAL
events first (ADR 0031's amendment of 2026-12-13).

Why, above all: the clock. Checks in `ingest` run on data time only: they
take time from the samples, so replay gives the same decisions (ADR 0005).
The wall clock may decide only which facts are written to the log (ADR
0044, "Decision 5"); a check sees wall time only as a fact's content.
Delivery and everything planned after it run on the wall clock: "nobody
acknowledged in 10 minutes, page the next person" is a timer. Timers are
not allowed in the checks. In one process, the two clocks would mix. With
`deliver` apart, the checks in `ingest` stay deterministic and every
wall-clock timer lives in `deliver`. Also:

- **Failures stay apart.** A slow webhook, TLS, retries or a hung pager
  service cannot touch the write path.
- **Adapter dependencies stay apart.** A Slack, PagerDuty or mail adapter
  may bring libraries, which an adapter gets only when enabled in config.
  A separate process is the strongest isolation: a bug or a leak in one
  cannot stop `ingest`.
- **Memory.** Pending notifications and notifier state leave `ingest`.

Note (2026-12-13): timers live in `deliver`, but the check side never
runs one. `deliver` reports wall-clock ticks to `ingest` as events ("the
wall clock read T", for example every 10 s per tenant), and escalation is
a check over delivery facts timed by those ticks, not a timer in
`deliver` (ADR [0044](0044-the-check-language-and-the-config-compiler.md),
"Decision 5: wall-clock ticks"). In three layers:

- **Principle:** the wall clock may decide only which facts are written
  to the log: admitting a sample at the gate (ADR 0029), a TTL
  `SeriesDropped`, a wall-clock tick from `deliver`. Every decision
  computed from the log (check phases, alerts, notifications) reads no
  clock; a check sees wall time only as the content of a fact, such as
  the `at` of a `SeriesDropped`, never as a clock reading. The read-side
  retention bound and RAM eviction read the clock too, but they are
  storage, not decisions.
- **Today:** the TTL series drop is still decided inside `ingest` at a
  roll, by the wall clock, and it can resolve a firing alert
  (`Cause.SERIES_DROPPED`); the same pass deletes segments by the TTL,
  and `ingest` evicts RAM by the clock. A temporary exception.
- **Target (planned, 2026-12-13):** TTL series drops, segment deletion
  and RAM eviction move to `compact`, which reports the drops to
  `ingest` to record as `SeriesDropped`, as with `deliver`'s ticks; the
  read-side bound goes to `query`. `ingest` keeps the admission gate and
  the `at` stamp on the facts it writes; otherwise the wall clock lives
  only in the edge processes, `deliver` for human time and `compact` for
  storage time (ADR 0044, "Decision 5").

Replay and backtest of escalation stay deterministic. The principle:
anything that influences a decision is a fact in the log, the wall clock
included.

The costs:

- **A new record in the active segment needs a wake-up signal** (a pipe, a
  socket, inotify or kqueue). That adds milliseconds, and the detection
  latency benchmark must then measure up to the moment `deliver` sends, not
  up to the moment a check decides.
- **Decisions as WAL events come first.**

**The single writer.** `ingest` stays the only process that writes the WAL.
The other processes report events to it, each saying in the past tense
what has already happened:

| process | reads | reports | fact in the WAL |
|---|---|---|---|
| `compact` | closed `.seg` | "the `.col` for segment N is built, hash H" | `SegmentCompacted` |
| `deliver` | decisions from the WAL's tail | "notification X sent", "the notifier is down", later "a person acknowledged" | `Delivered`, `DeliveryFailing`, later an acknowledgement |
| `audit` | closed segments | "consumed up to LSN L" | its progress, which retention waits for |
| a cold-storage adapter | closed `.col` | "segment N uploaded" | the upload, before the local copy is deleted |
| `downsample` | `.col` | nothing: its tiers are derived (until tiered retention needs its progress) | — |
| `query`, `verify` | everything | nothing: they only read | — |

**Two logs in; events or derived files out.** Every process reads only the
WAL (its segments, a `.col` being a segment in another form), the audit, or
both. `deliver` reads the WAL's tail, because the audit lags. `query` reads
both: the audit answers "why did it fire" past the TTL. A cold-storage
adapter ships both. `verify` checks both. What a process produces is either
an event reported to `ingest` or a derived file, which can always be
rebuilt from the logs: tiers, query indexes, a `.col` before its
`SegmentCompacted`. No process asks another one anything, beyond reporting
to `ingest`. So each can be restarted, replaced or rewritten in Rust on its
own. The audit itself is built from the WAL. It exists because it
outlives the TTL and reads on its own, so everything comes from the WAL in
the end.

An event from another process is not yet a fact in the log. `ingest`
accepts it as a fact or refuses it, checked against what the log already
holds, as it does with samples. A sample older than its series' newest
one did happen, but the log does not take it. Likewise, "the `.col` for
segment N is built" is true. If retention has deleted N in the meantime,
`ingest` records no `SegmentCompacted`, the reply says why, and `compact`
deletes the orphaned `.col`. "Notification X sent" is always accepted.
Three rules follow:

1. **Accept or refuse, with a reason.** The decision is taken against the
   log's state, in its one order, so no two facts in the log contradict
   each other.
2. **Idempotent.** Each event carries a key (the segment, the notification),
   because its sender resends after a crash or a timeout. A resend is
   "already written".
3. **`ingest` being down delays the fact, never the work.** `deliver` keeps
   sending, and reports later. Retention waits to delete.

Such events are rare, a few a minute against thousands of samples a
second, so they share the writer's queue with the batches at no cost to
throughput. `ingest` knows each event's preconditions, not the other
processes' formats. For `SegmentCompacted` it records the hash it is sent.
It does not read the `.col`.

Options were:

- **A log per process** (`deliver.log`, `compact.log`). Rejected: there is
  no single order then. "Was it acknowledged before the escalation?" would
  mean merging logs and clocks, against the one-WAL rule.
- **Several writers to one WAL** (locks, `O_APPEND`). Rejected: the LSNs
  and the hash chain would have to be agreed between processes, which is
  distributed consensus on one machine.
- **One writer that accepts events from the others** (chosen). It gives
  one order, one chain and one place where facts are checked, and "live
  equals restart" covers all of it. The cost is a local channel (a socket
  or an admin endpoint), and that `ingest` knows the preconditions of the
  others' events.

## Amendment (2026-12-14): the query process exists, and its first job is explaining alerts

ADR [0045](0045-query-process-and-explain.md). `python -m gregoreo query
--data DIR [--host 127.0.0.1] [--port 9091] [--cache-bytes N]` runs, read-only, beside `ingest`: it opens every file
with `DiskMedium(..., read_only=True)`, writes nothing, takes no lock, and
starts whether `ingest` runs or not. Its first job is not PromQL but
explaining the shard: it folds `audit.log` into a `ShardView` (checks,
alert episodes, deliveries, problems, a timeline), follows the WAL's
series in memory for charts (`SeriesCache`), and serves the evidence
contract as a JSON API, a server-rendered page and a live stream (SSE).
`gregoreo explain` is the same fold in-process, for a terminal.

What this decision's design said, and what holds now:

- **"The reader is one more projection of the log", "no lock and no
  request to `ingest`"**: built. Both followers read by offset and believe
  damage or an `OSError` only on a second look at the same place; a
  reader that slept past a retention folds the log again from the files.
- **"It reads through a port"**: built for charts (`SeriesLog`: a
  selector, an LSN, a window), with the local disk as the first
  implementation. The PromQL engine, the Prometheus query API and cold
  storage behind the port are still planned.
- **The SLA table**: the query side may be stale by a poll (200 ms) and
  says when it is behind (`reader.caught_up`); a damaged file stops its
  following, never `ingest`.
- **Two logs in, derived files out**: `query` reads the audit and the WAL
  (segments, `.col`, the catalog) and produces only answers. Its memory
  (the view, the series cache's hot tail and LRU) is derived and rebuilt
  at every start.

The rest of this ADR's direction (the writer's RAM without samples,
`compact`, `downsample`, `audit` and `deliver` as processes) is unchanged
and still planned.

Amended 2026-12-21: `RecordBatch` is `RecordScratchpad`, ADR 0066.

## Amendment (2026-12-22): the single writer is a permanent invariant

"`ingest` stays the only process that writes the WAL" was written as the
direction of 2026-12-13. Decided: it is an invariant of gregoreo, not a
stage of its design. No second writer is added for any process, plugin,
tool or cluster mode; whatever needs a fact in the WAL submits it through
the ingest port.

Why now: replication of the WAL per shard is next, and it tempts a second
writer (a follower appending what a leader sent, a repair tool patching a
segment). Two writers of one log need an agreement on order between them,
and every reader would then have to trust that agreement as well as the
log. With one writer the order is the WAL's own, and a reader trusts only
the log.

What it means under replication: each node runs its own `ingest`, which
writes its own WAL; the nodes agree on what to write before it is written,
and none writes another's log. ("Node", not "replica": in the glossary a
replica is a member of a sender's HA cluster.) A tool that repairs damage
reports it as a fact through the port, as the scrubber's findings will be.

## Amended 2026-12-25: `ingest` sends nothing

"Delivery leaves `ingest`" was the direction of 2026-12-13. Decided: it has left.
`ingest` has no notifier and no delivery round. It decides, records and owes; a
notification stops being owed when a client of the ingest port reports it delivered
(ADR [0082](0082-delivered-names-its-notifications.md)), or when a closing or a
quarantine supersedes it.

Options:

- **Keep the round until `deliver` reports.** Rejected: the round had only a notifier that
  refused (ADR [0039](0039-the-disk-medium.md)). It would send nothing meanwhile, and two
  senders of what is owed would have to agree on who sends.
- **Keep the port, with nothing behind it.** Rejected: a real notifier there would hold up
  a batch for as long as a receiver takes, on `ingest`'s one thread (ADR
  [0072](0072-ingest-has-one-thread.md)).
- **Remove both (this).** Every delivery enters the log by one way, a report.

The cost, until a process reports: every alert stays owed, and every snapshot carries it,
some 109 bytes each. `deliver` journals and does not report yet. `/status` answers 200
for the first 60 seconds, as an owed alert is no problem by itself, and 503 from then on, as
the oldest one does not go out (ADR [0038](0038-problems-are-facts.md)).

## Amended 2026-12-25: `deliver` reports what went out

The cost named above has ended: `deliver` reports each notification it sent through the ingest
port (ADR [0083](0083-deliver-goes-on-from-what-is-owed.md)). An alert is owed until then, so
snapshots carry only what did not go out yet, and `/status` stays 200 while `deliver` works.

## Amended 2026-12-28: a person reports too

The table of who reports what, of 2026-12-13, has only processes in it. Checks come through the
ingest port as well (ADR [0089](0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md)),
and who decides about them is a person. Their client is a tool, `gregoreo checks` (ADR
[0090](0090-checks-are-defined-with-a-command.md)): it reads the audit, reports a bundle, and ends. The facts
in the WAL are `CheckDefined` and `CheckRemoved`. The rules of the table hold for it: `ingest` accepts or
refuses with a reason, a bundle sent again is written once, and nobody but `ingest` writes the WAL.
