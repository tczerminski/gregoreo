# Remote write ingestion, with HA pairs: design

- Date: 2026-12-11
- Status: approved by the user (2026-12-11)
- Reverses part of ADR 0015, which rejected remote write over dependencies.
  This design keeps zero runtime dependencies.

## Intent

gregoreo replaces the VictoriaMetrics + vmalert stack. The scrapers that
already exist, Prometheus and vmagent, must be able to point their
`remote_write` at gregoreo without changing anything on their side. Today
gregoreo only accepts Prometheus' text format at `/api/v1/import/prometheus`,
and neither scraper sends that.

The user's scrapers run in **HA pairs**: two replicas scrape the same targets
and both send their samples. In gregoreo the checks run in the write path, so
two replicas interleaved are not a cosmetic problem. Every sample counts
toward a decision. For example, with replicas 3 s apart and a 15 s scrape, a
`debounce: 3` check fires after about 18 s instead of 45 s, on values taken
from two different sources. HA deduplication is therefore part of this
project, not a later extra.

## Terms: cluster, replica, leader

These three words carry the HA design, so they mean exactly this here.

- **Cluster (HA cluster): a group of interchangeable scrapers.**
  - It is a set of scrapers (Prometheus or vmagent) with the same scrape
    config, scraping the same targets, so that one of them is enough. It
    names *the source of a stream*, not a machine.
  - It is the value of the cluster label (default `gregoreo_cluster`), set as an
    `external_labels` entry, and it is **the same on every member**: for
    example `gregoreo_cluster="prod-eu"`.
  - gregoreo **keeps** it on the series, so it is part of the series'
    identity. Two different clusters scraping a target of the same name give
    two series, because they are two sources.
- **Replica: one member of a cluster.**
  - It is one scraper process: one Prometheus, one vmagent, one pod.
  - It is the value of the replica label (default `__replica__`), and it is
    **different on every member**: `__replica__="a"` and `__replica__="b"`, or
    the pod names `prometheus-0` and `prometheus-1`.
  - gregoreo **removes** it before the series is identified. That is what
    makes the two replicas' copies of a target the same series.
- **Leader: the one replica of a cluster whose samples gregoreo accepts right
  now.**
  - The other replicas' samples are dropped as duplicates, answered 204.
  - The leader changes only by the failover rule below, and every change is a
    `HaLeaderChanged` fact in the log.

Example: an HA pair of two Prometheus servers.

```yaml
# prometheus-0                       # prometheus-1
global:                              global:
  external_labels:                     external_labels:
    gregoreo_cluster: prod-eu            gregoreo_cluster: prod-eu    # same: one cluster
    __replica__: prometheus-0            __replica__: prometheus-1    # differs: two replicas
```

Both send `node_cpu{instance="web-1", gregoreo_cluster="prod-eu", __replica__=…}`.
gregoreo stores the single series `node_cpu{instance="web-1",
gregoreo_cluster="prod-eu"}`, fed by the leader, say `prometheus-0`.

What these words do **not** mean here:

- **Not a Kubernetes cluster.** Service discovery often gives targets a
  `cluster` label naming the Kubernetes cluster. That is a property of the
  target, not of who scraped it. This is why the default cluster label is
  `gregoreo_cluster` and not `cluster` (see the HA rule).
- **Not gregoreo's own replicas or shards** (ADR 0020). This design is about
  the senders being redundant. gregoreo itself is still one process per store.
- **Not VictoriaMetrics' `-replicationFactor`**, which copies data between
  storage nodes.

## Goals

1. **`POST /api/v1/write`**: Prometheus remote write 1.0, which is protobuf
   `WriteRequest` in the snappy block format. This is the path Prometheus,
   vmagent and VictoriaMetrics all use.
2. **Hand-written decoders** for the protobuf wire format (only the fields
   remote write uses) and for snappy's block format. Runtime stays
   standard-library only.
3. **Many requests at once, one writer** (the user's approach B):
   - HTTP threads read and decode requests.
   - One writer thread takes every request that is waiting, makes one
     `append_batch` of them with one sync, and answers each request with its
     own result.
   - Group commit (ADR 0013) stretches across requests.
4. **HA pairs** (the user's choice: a leader per cluster, as Mimir's HA
   tracker does):
   - For each cluster, gregoreo accepts samples only from the current leader
     replica. It removes the replica label, so both replicas' series are one
     series.
   - When the leader is silent longer than `failover_timeout`, the other
     replica becomes leader.
   - **A change of leader is a domain fact.** It is recorded in the WAL and
     in the audit (user, 2026-12-11).
5. **A retry is idempotent.** Prometheus resends a batch after a timeout or a
   5xx. A sample identical to one already written (same series, timestamp and
   value) is accepted with no new event, and the answer is 2xx. Today it would
   be rejected as out of order, and Prometheus would count it as a failure.
6. **The benchmark compares whole stacks through remote write**: the same
   client sends to VictoriaMetrics and to gregoreo, both at `/api/v1/write`.
   This applies ADR 0014's rule: the same input path into both stacks.
7. **Tested like SQLite (ADR 0024).** The user calls this an absolute
   necessity. See Testing below.

## Goal added on 2026-12-11: vmagent's zstd protocol

vmagent's own protocol is the same `WriteRequest` protobuf, compressed with
zstd instead of snappy. Per VictoriaMetrics it carries up to ~4× less
traffic. gregoreo accepts it, with the same limits and the same answers.

- The project moves to **Python 3.14**, the latest stable release, so that
  `compression.zstd` comes from the standard library (PEP 784) and runtime
  dependencies stay at zero. The user chose this.
- Hand-written zstd was rejected: an order of magnitude more code than
  snappy, and slow in pure Python. A `zstandard` dependency was rejected
  because it breaks the zero-dependency rule.
- The probe `?get_vm_proto_version=1` is answered `200` with `1`.
- A damaged zstd frame is answered 400, never a 5xx.
- The size limit is enforced while decoding.

## Non-goals

- **Remote write 2.0** (`io.prometheus.write.v2.Request`). It is refused with
  415, which the spec defines as the answer for an unsupported message, so a
  sender can fall back.
- **Native histograms, exemplars and metadata.**
  - Native histograms can't be stored: gregoreo keeps float samples only. They
    are rejected per entry and reported in the answer.
  - Exemplars and metadata are skipped.
  - Classic histograms (`_bucket` series) are plain floats and work as they
    are.
- ~~vmagent's own protocol~~. Moved into Goals on 2026-12-11, at the
  user's request; see "vmagent's zstd protocol" below.
- **Auth, TLS, and tenants in the URL** (`/insert/<tenant>/…`). One process
  serves one store, as today.
- **HA for anything but remote write.** The text import endpoint goes through
  the same writer, but it gets no HA filter unless the builder finds that free.

## Anti-goals (a failure even if it technically works)

- Checks deciding on samples from two replicas of one cluster at the same
  time.
- A retried batch that was already written counting as a failure in
  Prometheus (a 4xx), or being written twice.
- A start, or a recovery, whose result depends on which replica happened to
  speak first. The leader must come from the log, not from timing.
- A small body that makes gregoreo allocate gigabytes. Snappy states the
  uncompressed length up front, and that length is checked against a limit
  before any allocation.
- A runtime dependency.
- Requests that never get answered, or that are answered before their samples
  are durable and checked. "Answered 2xx" keeps meaning what it means today
  (ADR 0015).

## Constraints found in the code

- `append_batch` (store.py) validates every sample, makes the batch durable
  (`pack_events` cuts it into records of at most 64 KiB, and **each record is
  synced before the next**: about 2,600 samples per record and sync), then
  dispatches to checks and delivers. Then `deliver()` may write `Delivered`,
  roll the segment, write a snapshot and run retention. A rejected sample leaves no trace. The store is single-writer, and
  every store call must come from one thread.
- A sample is accepted only if its timestamp is strictly later than the
  series' last one (registry.py, series.py). This is what currently turns a
  retry into rejections. The registry keeps every retained sample in memory
  (`Series.samples`, sorted, trimmed only by TTL eviction).
- Checks ignore NaN (checks/base.py), so Prometheus' staleness markers (a NaN
  with a special bit pattern) already do no harm.
- Every segment starts with a snapshot (ADR 0027). Any state that decides what
  gets written, such as the HA leaders, must be in the snapshot, or it would
  be lost when retention deletes the segment that recorded it. Today
  `EventLog.recover()` hands over only the newest snapshot, and nothing
  compares a snapshot with the log replayed after it (`restore_last_timestamps`
  takes the max). The only "disagree" check is catalog against segment.
- `append_batch` passes the audit only decisions, no facts. HA facts change
  that call.
- The audit (ADR 0031) holds every domain fact except raw data. `AUDITED` maps
  each event type to its encoder, and a type without one raises.
- The configuration is a directory of strict JSON files (config.py,
  `tenant.json`, ADR 0026).
- The HTTP server is `http.server.HTTPServer`: one request at a time, port
  8428 (VictoriaMetrics' port, on purpose).

## Approaches considered

### Requests in parallel (the user picked B)

- **A. Threads plus a lock on the store.** Each request is its own
  `append_batch`. It is the simplest, but it costs one sync per request.
- **B. Decoding threads, one writer thread that merges what is waiting
  (chosen).**
  - Syncs are shared across requests.
  - Decoding overlaps the sync, because `fsync` and socket reads release the
    GIL.
  - The store stays deterministic for any batch it is given. Only how
    requests are grouped into batches depends on timing, and the tests prove
    that grouping changes nothing (below).
- **C. asyncio in one thread.** The sync blocks the loop. Moving the sync to
  an executor turns it into B.

### HA pairs (the user picked 1)

- **1. A leader per cluster, recorded in the log (chosen).**
  - Checks see one coherent stream, and debounce counts real scrapes.
  - The cost is a gap in data of up to `failover_timeout` when the leader
    dies.
- **2. A time window per series** (VictoriaMetrics' `dedup.minScrapeInterval`).
  - There is no gap.
  - But a series jumps between replicas, so checks still see values from two
    sources, and the window has to match every job's scrape interval.
- **3. Nothing at ingest; every check copes with replicas.** Rejected: every
  check would need to know about replicas.

## Design

### The endpoint

`POST /api/v1/write`:

- **Content-Encoding:** `snappy`.
- **Content-Type:** `application/x-protobuf`, with no `proto=` parameter or
  with `proto=prometheus.WriteRequest`.
- **Remote write 2.0:** any other `proto=` gets **415**.

Answers:

| Case | Status | Body |
|---|---|---|
| Every sample written, a duplicate of one already written, or dropped as a non-leader's | 204 | — |
| The body can't be decoded (snappy, protobuf), or some samples are rejected (out of order, a conflicting value at the same timestamp, a native histogram, a label the log can't encode) | 400, after writing every valid sample | one line per reason, like the text endpoint |
| The body or its declared uncompressed length is over the limit | 413 | — |
| The writer's queue is full, or the log failed | 503 | — |

Why these codes:

- Prometheus never retries a 4xx. It retries a 5xx, and it may not retry a
  429 (that depends on its config).
- **400** therefore means "this will never succeed, don't resend". The valid
  samples are already in, the same rule as ADR 0015.
- **503** means "resend later". Retries are safe because a duplicate is
  idempotent (below).

The existing `GET /health` and `POST /api/v1/import/prometheus` stay, and the
text import goes through the same writer thread.

### The decoders (infrastructure)

**`snappy.decompress(data, limit) -> bytes`** decodes the block format, not
the framed one:

- First it reads the preamble: the uncompressed length as a varint. If that is
  over `limit`, it raises before allocating anything.
- Then it decodes literals and copies with 1-, 2- and 4-byte offsets.
- It raises a `ValueError` on any of these:
  - an offset of 0;
  - an offset before the start of the output;
  - a length past the end;
  - trailing bytes;
  - a result that is not the declared length.

**`remote_write.decode(data) -> list[TimeSeries]`** is a protobuf wire-format
reader for exactly the fields remote write 1.0 uses:

- `WriteRequest.timeseries = 1`
- `TimeSeries.labels = 1`, `samples = 2`, `exemplars = 3`, `histograms = 4`
- `Label.name = 1`, `value = 2`
- `Sample.value = 1` (a double), `timestamp = 2` (an int64)

Rules:

- **Unknown fields are skipped by wire type, as protobuf requires.** This
  covers `metadata = 3` on `WriteRequest`.
- **Errors:**
  - a wrong wire type for a known field, a truncated varint or length, or a
    non-UTF-8 label raises `ValueError`;
  - a series with no samples is not an error, but a series with no
    `__name__` is rejected per series.
- **Repeated fields:** packed and unpacked forms are both accepted where
  protobuf allows both.
- **Field order is any order.** Protobuf allows that too.

### The writer (infrastructure)

- The server becomes a `ThreadingHTTPServer`. A handler decodes its request,
  puts `(samples, reply)` on a **bounded** queue, and waits for its reply.
  When the queue is full the handler answers 503 at once.
- One writer thread owns the store, and no other thread calls it. In a loop,
  it:
  1. takes every request that is waiting, at least one and up to a cap on
     total samples;
  2. concatenates their samples in queue order;
  3. calls `append_batch` once;
  4. splits `BatchResult` back by offsets;
  5. answers each request.
- Every other store call made today from the serving path, such as
  `deliver()`, also runs on the writer thread.
- Shutdown drains the queue: it answers 503 to anything still waiting and
  then closes the store.

### Idempotent retries (domain)

In `registry.batch().record`, a sample whose series already has a retained
sample at that exact timestamp (a bisect into `Series.samples`, not only the
last one):

- **with the identical value** (bit for bit, so a NaN equals a NaN with the
  same bits) is **accepted as a duplicate**. It makes no event and no record,
  and `BatchResult` reports it as accepted, with the LSN of the original
  sample if it is cheap to have, and otherwise None with a duplicate flag
  (the builder's call);
- **with a different value** is rejected as a conflict, a new error that
  names both values.

Why any retained timestamp, not only the last one: a queue that is behind
sends up to `max_samples_per_send` (2000) samples covering several scrapes, so
a resent batch holds several timestamps of one series. Checking only the last
would reject all but the newest, a 400, and Prometheus would count the batch
as failed: the anti-goal.

- A sample older than the retained window (evicted by TTL) and not newer than
  the last one is still rejected as out of order.
- A sample between two retained ones, at a timestamp that isn't there, is
  out of order as today.
- Consequence for ADR 0032: the `serve` process must keep the retained
  samples in memory, or an index of (timestamp, value), for this check.

### HA: a leader per cluster (domain, recorded in the WAL)

**Configuration in `tenant.json`, strict like the rest:**

```json
"ha": {"cluster_label": "gregoreo_cluster", "replica_label": "__replica__", "failover_timeout": "30s"}
```

- The replica label's default follows Mimir's HA tracker (`__replica__`).
  The cluster label's default is `gregoreo_cluster`, not Mimir's `cluster`: see
  the rule for a cluster label without a replica label, below.
- With no `ha` key, HA is off.

**The rule.** Time comes from the sample timestamps, not the wall clock. This
is the same principle as ADR 0005, and it makes the rule a pure function of
the log.

- A sample with **neither** label passes through untouched.
- A sample with the replica label but **no cluster label** is rejected (a
  400 reason: "replica label without a cluster label"). Passing it would keep
  two series, one per replica: the anti-goal. It is a misconfigured sender,
  so it should be loud.
- A sample with the cluster label but **no replica label** is rejected too
  (a 400 reason: "cluster label without a replica label") — the user's
  choice (a), 2026-12-11. So while HA is on, every accepted sample that
  carries the cluster label came through the HA filter, and replay rebuilds
  `last_seen` from exactly the samples the live path counted: the max
  timestamp of accepted samples whose series carries the cluster label C.
  Options considered: (b) let it through and mark HA series in the log (a
  flag in the series definition: a catalog format change, more decoders and
  refusals); (c) let it through and count it toward `last_seen` (a sender
  outside the pair would keep a dead leader from ever being replaced).
  Cost of (a): the cluster label's name must be one no target uses; with
  Kubernetes discovery adding `cluster` to targets, and target labels
  winning over `external_labels` in Prometheus, the default is
  `gregoreo_cluster`, not `cluster` nor `__cluster__`: gregoreo's own
  namespace (the user, 2026-12-11), and not `__`, which Prometheus reserves
  for internal labels while this one stays in the data (ADR 0034). A misconfiguration is a loud 400, not a
  silent merge.
- For a sample with both labels, cluster C, replica R and timestamp t:
  1. **C has no leader.** R is elected: a `HaLeaderChanged(C, previous=None,
     leader=R, at=t)` event. The sample is accepted.
  2. **R is C's leader.** The sample is accepted, and C's `last_seen`
     becomes `max(last_seen, t)`.
  3. **R is not the leader and `t > last_seen + failover_timeout`.** R takes
     over: a `HaLeaderChanged(C, previous=L, leader=R, at=t)` event. The
     sample is accepted.
  4. **Otherwise.** The sample is dropped as a non-leader's. It leaves no
     event, and it counts as accepted in the answer, so Prometheus doesn't
     retry it.
- Before the sample reaches the registry, the replica label is removed: one
  series for both replicas.

**Only accepted samples count.** The HA step is decided together with
`registry.batch().record`: a sample the registry then rejects (out of order,
too old, too far ahead, a conflict, unencodable) elects no leader, takes over
nothing and moves no `last_seen`, and its tentative leader change is undone,
as `batch.undo()` undoes a definition today. Replay sees only accepted
samples, so live has to count the same ones.

**Where it runs.** In the store's decide step, in batch order, before
`registry.batch().record`. A leader change and the samples it lets in go into
the same WAL record, so either both are durable or neither is. It follows the
existing order: decide (record), make durable (log), then change state
(dispatch).

**Durable state.** `HaLeaderChanged` is a new event: a new `EntryType` inside
the `EVENTS` record, so it shares the record with the samples it lets in (not
a new `RecordType`).

**The HA configuration is a fact in the log**, like `ConfigApplied` (ADR 0026):
`cluster_label`, `replica_label`, `failover_timeout`, on or off. It decides
what gets written, so replay must use the configuration that was in force
then, not today's `tenant.json`. A change is recorded when the store opens
with a different one, and audited.

More on durable state:

- It is applied on replay.
- The leader table `{cluster: (leader, last_seen)}` and the HA configuration
  go into the snapshot at each segment start, so they survive retention.
- **Recovery seeds HA state from the snapshot at the start of the oldest
  retained segment**, not from the newest snapshot alone, so the first
  `HaLeaderChanged` in that segment can be checked against the leader it
  replaces. This changes the `EventLog` port: `recover()` also gives that
  first snapshot's HA section (the builder decides the exact shape). Replay
  then checks, at every later segment start, that the snapshot's leader table
  equals the replayed one, a new comparison (none exists today).
- `last_seen` is not in any record. On replay it is rebuilt from the accepted
  samples that carry the cluster label after the replica label is removed.
  So the cluster label has to stay on the series, which it does: only the
  replica label is removed.

**Audit.** A new `AuditKind` for `HaLeaderChanged` holds the cluster, the
previous and new leader, `at`, and the record's LSN. It reads on its own.
This is how "why did this alert resolve at 03:12" gets the answer "replica a
stopped and b took over 30 s later".

**Checks are unaware of HA.** They see one series per target, as if there
were one scraper.

### Recovery checks to add (each with a refusal test that leaves the medium unchanged)

- A `HaLeaderChanged` whose `previous` is not the leader at that point in the
  log.
- A `HaLeaderChanged` for a cluster that already has that leader.
- A snapshot's leader table or HA configuration that disagrees with the log
  replayed up to that segment start (a new comparison, see above).
- Any malformed new record or snapshot field. These are covered by the
  decoders' refusals.

## Testing (ADR 0024; mandatory)

**Decoders**
- Hypothesis fuzz tests of `snappy.decompress` and `remote_write.decode`.
  Every input either decodes or raises `ValueError`, and never anything else.
  No hang, and no allocation past the limit.
- Differential tests:
  - snappy against `cramjam`, and the protobuf decoder against the official
    `protobuf` package with Prometheus' `.proto`;
  - both run on random valid inputs, including unknown fields, any field
    order, and packed and unpacked forms;
  - both libraries go in the **dev** group only.
- Hand-written refusal cases for every snappy and protobuf error, for 100%
  branch coverage without the fuzz file.
- Snappy bombs: a huge declared length is refused before allocating.

**Writer and endpoint**
- **The equivalence machine (the central property).** Take any sequence of
  requests, and any partition of it into consecutive groups merged by the
  writer. Compared with sending them one by one, these are equal:
  - the data events in order: series defined, samples appended, HA leader
    changes, HA configuration;
  - the transitions decided by the checks (with their causing samples) and
    their audit entries;
  - the answer to every request.

  Not compared, because they legitimately depend on grouping: `Delivered`
  records and their audit entries (one per delivery round), record
  boundaries, roll points and where snapshots fall. Instead, the set of
  transitions delivered by the end is equal.
- Real-thread tests: many concurrent clients and one writer. Every request is
  answered once, and none is answered before its samples are durable.
- A full queue answers 503.
- **Fail-stop:** a failure in the log answers 503 to every waiting request and
  then **exits the process** with a non-zero status. It doesn't keep serving.
  A merged batch spanning several records can fail after some are durable and
  dispatched, so memory is half applied, and only recovery from the WAL makes
  it consistent again. The supervisor (Kubernetes, ADR 0020) restarts the
  process, and Prometheus resends, which is idempotent. A test asserts the
  503s, the exit, and that a restart plus a resend yields each sample once.
- Status codes against the table above, with a real `remote_write`-shaped
  client.

**Idempotency**
- A batch written, crashed and resent (the crash sweeps with
  `for_each_failure`) ends with each sample in the WAL exactly once and 204 on
  resend.
- A conflict at the same timestamp is rejected and leaves no trace.

**HA**
- A state machine over two or three replicas per cluster, with random
  silences and clock offsets. Its invariants:
  - every accepted sample comes from the leader at its time;
  - a leader change happens exactly when the rule says;
  - recovery from any crash point (`for_each_failure`) and from any snapshot
    gives the same leaders and the same series as a run that never crashed;
  - the retention machine still holds with HA records that age out.
- Fuzzing of the new record and snapshot fields, "exact re-encode or
  `WalCorrupted`".
- A refusal test for each new recovery check.

**Real senders (testcontainers, added by the user 2026-12-11)**
- Real Prometheus and vmagent containers, with pinned images, write to a
  real gregoreo in the test process.
- What they check, always on what is on disk (a fresh store reopened on
  the directory, so recovery's CRC, hash chain and catalog checks run too),
  never only on the running store's memory:
  - the WAL's samples equal exactly what Prometheus scraped: the same
    timestamps and values, taken from Prometheus' own TSDB through its API
    as the oracle. For vmagent the oracle is a counter that grows by 1 per
    scrape, which must show no gap and no repeat;
  - the WAL holds exactly the expected events (definitions, configuration,
    leader changes, transitions, deliveries), and the audit agrees with it;
  - a restart in the middle of the stream loses and duplicates nothing;
  - samples land, with their labels;
  - a check fires from them;
  - retries after 503 are idempotent, and the sender counts no failed
    samples;
  - Prometheus' answer to a 415 for a 2.0 message is documented;
  - vmagent's protocol probe falls back to plain remote write;
  - an HA pair of Prometheus servers gives one stream, and stopping the
    leader container fails over;
  - a misconfigured replica is rejected loudly.
- Why: the unit and differential tests check gregoreo against the spec and
  reference libraries. Only real senders show their retry, resharding and
  probe behaviour.
- They are marked `containers`, run in their own CI job on Linux, are
  skipped without Docker, and stay outside the 100% gate, like the fuzz
  file.

**Coverage:** 100% branch, with and without the fuzz file and the container
tests.

## Documentation

- **ADR 0033: remote write ingestion.**
  - Records that it reverses ADR 0015's rejection of remote write, which now
    gets a "refined by 0033" status.
  - Covers the endpoint, the decoders written by hand, the status codes and
    idempotent retries.
- **ADR 0034: HA pairs, a leader per cluster, recorded in the log; label
  names.** Written with this design (the user asked for the naming decision
  to be explicit): terms, options, the rejection of a lone label, and why
  `gregoreo_cluster` (kept, data) but `__replica__` (removed, protocol). The
  implementation updates it if anything changes.
- **The writer thread** (one writer, merged requests, why not asyncio): a
  section of ADR 0033, or the next free ADR number if it grows. ADR 0035 is
  taken by the label naming rule.
- **ADR 0035: label names** (written with this design): labels gregoreo
  defines that stay in the data are prefixed `gregoreo_`; labels never stored
  are `__x__`.
- **README:**
  - the Status section;
  - how to point Prometheus and vmagent at gregoreo, including HA's
    `external_labels`.
- **`docs/event-storming.md` and the Miro board** (always, unasked):
  - an "Ingest" process: remote write → writer → HA policy → append_batch;
  - a `HaLeaderChanged` event in the audit process.
- `docs/checks.md` if a check's behavior visibly changes. It shouldn't.

## Benchmark

- `bench/stack.py` drives both stacks through `/api/v1/write`, with requests
  encoded by a bench-only encoder (`protobuf` and `cramjam` in the bench
  group).
- The text-format path stays as one run, for comparison.
- One HA run: two senders with the same series and different replica labels.
  - In gregoreo, the HA filter is in the measurement.
  - In VictoriaMetrics, deduplication is set the way an HA pair would be set
    up there. That keeps the comparison whole-stack.

## Left to the builder

- The queue bound, and the cap on samples per merged batch (sensible defaults,
  as constants with why-comments).
- The limits on body size and decompressed size. Prometheus' batches are
  small (`max_samples_per_send` 2000), so tens of MiB is plenty.
- How vmagent's probe for its own protocol is answered (likely a 400 or 404
  on `?get_vm_proto_version=1`). Check vmagent's behavior and pin it in a
  test.
- What `BatchResult` reports for a duplicate.
- Whether the text endpoint gets the HA filter for free.
- Task order. Natural seams:
  1. decoders;
  2. endpoint and writer;
  3. idempotent duplicates;
  4. HA domain, record and snapshot;
  5. HA in the store, audit and docs;
  6. benchmark.

## Later

- Remote write 2.0, and native histograms once there is a place to keep them.
- The HA filter on the text endpoint, if it was not free.
- Fail-stop after any log I/O error everywhere, not only in the writer. This
  is already a follow-up from dropping series.
