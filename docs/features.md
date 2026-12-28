# What gregoreo does today, in detail

The [README](../README.md) says what gregoreo is and why. This page is the
reference behind it: what each part does, how it behaves at the edges, and
how to run it. Each section names the ADR that decides it; the reasoning,
with the options not taken, is there ([docs/adr](adr/README.md)).
Surprising-but-deliberate behaviour is collected in
[docs/gotchas.md](gotchas.md), and terms in [docs/glossary.md](glossary.md).

## Storage

### Write-ahead log

The single source of truth. CRC-checked records addressed by their byte
offset (LSN), synced on every append, and a recovery that tells a torn
write (truncated) from corruption (fatal). ADR
[0001](adr/0001-wal-is-the-source-of-truth.md),
[0002](adr/0002-wal-record-format.md),
[0003](adr/0003-sync-every-record-and-torn-tail-recovery.md).

### Group commit

`store.append_batch(samples)` writes many samples (a scrape, a remote-write
request) as one record with one sync; `append()` is a batch of one. Each
sample still gets its own LSN, the offset of its entry inside the record.
Bad samples (out of order, an empty label value, labels the log can't
encode) are refused one by one and reported in the result; the rest are
written. Checks see a batch's samples once it is durable. One request is one
batch: requests of different senders share no sync. ADR
[0013](adr/0013-group-commit-one-record-per-batch.md),
[0072](adr/0072-ingest-has-one-thread.md).

### Series definitions

Samples refer to a numeric series ID introduced once by a definition entry;
label sets are canonical, samples are strictly ordered in time per series.
ADR [0004](adr/0004-series-definitions-and-ids.md).

### Segments, snapshots and retention

Over a storage medium port: `DiskMedium`, a data directory of WAL files, in
production, and `MemoryMedium`, a model that can crash, for the tests (ADR
[0023](adr/0023-core-first-over-a-storage-medium.md),
[0039](adr/0039-the-disk-medium.md)). The log is cut into segments, each
beginning with a snapshot of the store's state; a restart starts from the
newest one, and every series lives on in a catalog (ADR
[0025](adr/0025-segments-and-series-catalog.md),
[0027](adr/0027-snapshot-at-the-start-of-each-segment.md); what a restart
reads: [Local recovery](#local-recovery) below).

A shard keeps its data for a TTL (`Retention(ttl_ms)`; `load_config`
defaults to 15 days, while a store opened without a `Retention` keeps
everything in its log, while memory holds the hot tail). At every segment
roll:

- closed segments whose newest sample is older than `wall clock - TTL` are
  deleted (never the newest closed one);
- samples that old leave memory;
- samples older than the TTL, or more than a margin in the future (10 min
  by default, `future_margin` in shard.json), are refused at ingestion.

An optional disk limit (`max_disk_bytes`) deletes earlier. Every deletion,
by the TTL or the limit, is a `RetentionForced` fact in the log (and the
audit) before its file goes. Retention never changes a decision of a check
that runs, and a new one sees nothing older than its definition (ADR [0029](adr/0029-retention-ttl-per-tenant.md)).

Series can be dropped, by an operator (`store.drop_series(matcher, note)`)
or by retention once they are quiet past the TTL; an alert a dropped series
held open is closed with cause `dropped series`. The catalog shrinks with
them: it is a sequence of generation files, `series.<LSN>.catalog`, and once
a drop's segment is gone the next generation is written without its series.
Series IDs are never reused (ADR [0030](adr/0030-dropping-series.md)).

### Segment compaction

Every closed segment but the newest is rewritten as a compacted segment,
`wal/<start>.col`: each series' samples together in blocks (timestamps as
delta-of-delta, values as decimals at one exponent per block, then zstd),
an index of each block's series and time range, and every other record kept
as it was. It is lossless: it expands back to the segment's records byte
for byte, at the same LSNs, so the hash chain and recovery are unchanged.

Real node_exporter data went from about 25 bytes per sample in the WAL to
1.1 bytes in a `.col`, with 8 MiB segments (ADR
[0040](adr/0040-compacted-segments.md), "Measurements").

`ingest` builds each `.col` in a child process, so its one thread never
does the CPU work; it appends the `.col` in slices between frames, then
commits it with a `SegmentCompacted` fact (synced and audited) and deletes
the `.seg`. A crash at any point leaves one form recovery accepts. The
newest closed segment and the active one, the hot tail, stay plain WAL:
a start replays only the hot tail. A failed build is a WARNING and a
retry, never an outage.

Reads over a time range, whatever form each segment is in:
`store.read_series(matcher, start_ts, end_ts)` returns
`(series_id, labels, sample)` for live series, the TTL applied; a `.col` is
read through its index, decoding only the blocks in range (ADR 0040).

### Local recovery

A restart reads only local state: the catalog, the hot tail (the newest
closed segment and the active one) and its snapshots. Every older segment
is checked against a **manifest** of the closed segments, which every
snapshot carries, by name, form (`.seg` or `.col`) and size, without being
read; a segment missing, extra, of the other form or of another size is
refused (exit 65). So start time and memory no longer grow with the TTL: at
40 closed 1 MiB segments a start went from 6.0 s to 0.17 s, and its peak RSS
from 266 to 36 MiB (ADR [0042](adr/0042-local-recovery.md),
"Measurements").

**Memory is the hot tail**: at every roll the series registry drops each
series' samples older than the hot tail, keeping its newest sample, which
the snapshot also carries, so `latest` answers after a restart as it did
live. The log and `read_series` keep everything retained. A resend of a
sample older than the hot tail (other than its series' newest) is refused
as late (400), where it used to be a duplicate. A start never rolls: the
live store and a restart at the same moment answer the same.

What a start doesn't read (an older segment's records, a `.col`'s hash, the
catalog and snapshots below the hot tail), `gregoreo verify` checks
([below](#verify-the-full-check-a-start-skips)). Data directories from
before this are refused (exit 65); no older format is read (ADR 0042).

A start repairs what a crash can leave: a torn tail, an unfinished segment, a
catalog one write behind. A log that lost acknowledged data is refused instead
(exit 65), before anything is changed on the disk; what is refused, and what
can still be lost unseen, is in ADR
[0078](adr/0078-a-log-that-lost-data-is-refused.md).

## Ingestion

### HTTP endpoints

`POST /api/v1/write` takes Prometheus remote write 1.0 (protobuf in
snappy), what Prometheus and vmagent send; both formats are decoded by
hand, so still standard library only (ADR
[0033](adr/0033-remote-write-ingestion.md)). vmagent's own protocol (the
same request in zstd) is read too.

`POST /api/v1/import/prometheus` takes Prometheus' text format
(`name{label="v"} value [timestamp_ms]`), the path and format
VictoriaMetrics accepts (ADR [0015](adr/0015-http-ingestion-prometheus-text.md)).

Both are the `gateway`'s, a process of its own, which reports the samples to `ingest`
through the ingest port (ADR [0080](adr/0080-the-gateway.md)). So slow senders and large
bodies do not hold up the process that writes the log. The gateway has one thread and
serves one request at a time: it is answered once `ingest` has written its samples and run
the checks. Others wait in the listen backlog.

| Answer | When |
|---|---|
| 204 | written (or accepted as already written: a resent request is a duplicate, so a sender's retry is idempotent) |
| 400 | some samples or lines were refused; the body lists them, and the rest is written |
| 503 | some samples may not be written: there is no `ingest`, it stopped or did not answer within 10 seconds, or retention dropped a series that the request reports |
| 413 | the body is over 32 MiB, or it declares more than 64 MiB once decompressed |
| 415 | remote write 2.0 |

A 503 means resend, and no sample with a timestamp is written twice. A text line without
one gets a new time, and is a second sample. No answer, a dropped connection, means resend
too: the body ended before its `Content-Length`, or the client was silent for 5 s.

Limits and refusals:

- One request holds up every other, `/health` included, for as long as it
  takes to arrive and be written. What a probe must allow for:
  [gotchas](../gregoreo/gateway/docs/gotchas.md#health-does-not-answer-while-a-request-is-served).
- Both endpoints need a `Content-Length`, refuse two that differ or a
  `Transfer-Encoding` (400) and a body over 32 MiB (413).
- A request with a header line that is none (a blank before the colon, no colon, a folded
  line, a bare CR, a NUL) is refused whole (400):
  [gotchas](../gregoreo/gateway/docs/gotchas.md#one-bad-header-line-refuses-the-whole-request).
- Remote write 2.0 gets 415. Prometheus 3.17 does not fall back on it but
  drops the batches, so a Prometheus set to 2.0 must be set back to 1.0
  (ADR 0033, "What the real senders do").
- Native histograms are refused.
- Both endpoints turn labels into a series by one rule: an empty value is
  no label, a label name sent twice or no `__name__` is refused (ADR
  [0037](adr/0037-labels-normalized-at-ingest.md)).
- **The text format is read as Prometheus reads it**, but for a short list of differences.
  `1_0`, `-nan`, `1e400`, a timestamp with a sign or bytes that are not UTF-8 are a refused
  line. The other lines are written. ADR 0080 lists where the gateway differs from Prometheus.
- **`/health`** says whether `ingest` can be written to.

How to run it, and what to expect when `ingest` is slow or down:
[gregoreo/gateway/README.md](../gregoreo/gateway/README.md).

### The ingest port

`ingest` takes samples, reports of deliveries, and bundles of checks' definitions and removals, on a Unix domain socket, made at
`--socket PATH`, and in no other way. The gateway is a client of it, and any process of the same user can
be. A client opens a connection and sends frames of samples, the first time with a series' labels,
then by the id it was told. It does not wait for one frame to be acknowledged before it sends the
next. An acknowledgement says up to which sample everything is settled: synced to the log with the
checks' decisions, or refused, with a code per refused sample. Before it, the client is told what
changed in `ingest`'s open problems and in what it still owes.

- The protocol, enough to write a client in any language:
  [port.md](../gregoreo/facts/docs/port.md). Why it is so: ADR
  [0079](adr/0079-the-ingest-port-is-a-stream-of-facts.md).
- Clients are served in turn, a frame each. One that is slow, silent or does not
  read its acknowledgements holds up nobody else.
- Bytes that do not follow the protocol end that client's stream, with a code, and
  nothing of the bad frame is written.
- No acknowledgement means resend on a new connection. A sample already written is
  not written twice.
- The socket is mode 0600, for the user `ingest` runs as. Its directory should be one
  that only this user can write.
- A delivery or a failed one is reported by the notification's name. One that is not owed is
  refused, and so is one too large for the log, which stays owed. `deliver` reports
  what it sent this way.
- Definitions and removals of checks come in a bundle, which passes as a whole or not at all, in one
  record and one sync. [`gregoreo checks`](#defining-checks-gregoreo-checks) reports them.

### Pointing Prometheus and vmagent at gregoreo

`python -m gregoreo gateway` listens on port 8428, VictoriaMetrics' port. In
Prometheus:

```yaml
remote_write:
  - url: http://gregoreo:8428/api/v1/write
```

In vmagent:

```sh
vmagent -remoteWrite.url=http://gregoreo:8428/api/v1/write -remoteWrite.queues=1
```

vmagent sends its own protocol, the same request compressed with zstd
instead of snappy (up to about 4x fewer bytes), and gregoreo reads it with
Python's standard library. `-remoteWrite.forcePromProto` makes it send
snappy instead.

`-remoteWrite.queues=1` keeps each series in time order. With several
queues (the default is two per CPU), blocks held back by a dropped connection
or a slow write are sent by several workers at once, so a newer block of a series
can arrive before an older one. gregoreo keeps a series in time order and
refuses the older one (400); vmagent then drops that block, and the samples
are lost (ADR 0033, "What the real senders do"). That is a decided, known
limitation for now: series stay in strict order; storing late samples
without evaluating them is the candidate for later. Prometheus needs
nothing: it sends each series through one shard, in order.

### Scraping clusters

A scraping cluster is two or more Prometheus or vmagent instances scraping
the same targets: each of them, a scraper replica, sends every sample.
Checks decide on every sample, so gregoreo keeps one stream per cluster:
only the scraping leader's samples are accepted, and when the leader is
silent for longer than `failover_timeout` another replica takes over (ADR
[0034](adr/0034-ha-pairs-a-leader-per-cluster.md),
[0073](adr/0073-scraping-clusters-not-ha-pairs.md)).
Time is the samples' timestamps, so a restart leads exactly as the live
store did. Turn it on in `shard.json`:

```json
{
  "scrapers": {
    "cluster_label": "gregoreo_cluster",
    "replica_label": "__replica__",
    "failover_timeout": "30s"
  }
}
```

`{}` means these defaults; with no `scrapers` key every sample passes as it
is. Each replica sends the same cluster value and its own replica value. In
Prometheus, as external labels:

```yaml
global:
  external_labels:
    gregoreo_cluster: prod-eu   # the same on every replica
    __replica__: prometheus-0   # its own on each: prometheus-1, ...
```

In vmagent, as labels it adds to everything it sends:

```sh
vmagent -remoteWrite.url=http://gregoreo:8428/api/v1/write \
  -remoteWrite.label=gregoreo_cluster=prod-eu \
  -remoteWrite.label=__replica__=vmagent-0   # its own on each: vmagent-1, ...
```

The replica label is removed before the series is stored, so the
replicas' copies are one series; the cluster label stays on it. A
non-leader's samples are dropped and answered 204, so it doesn't resend
them. A sample with only one of the two labels is a 400: a misconfigured
replica is loud, not silently merged. Every leader change and every
scrapers' config is a fact in the WAL and in the audit log. Label names: ADR
[0035](adr/0035-label-names-gregoreo-prefix-and-dunder.md).

## Checks and alerts

### Projections

Materialized views fed every event right after it is durable, rebuilt from
the log on startup. A
projection with `observes(labels)` (every check has one) is routed: when a
series is defined the store asks it once, and from then on hands it that
series' samples only if it said yes. A sample costs the checks that track
its series, not every check in the store (ADR
[0011](adr/0011-route-samples-per-series.md)).

### Checks

Projections that decide. Each tracks the series matching its labels
(including series that appear later, with no reload) and keeps a
per-series state of OK, PENDING or FIRING as plain data. Every state change
is a transition that names the LSN of the sample that caused it, so any
decision can be reproduced by replaying the log up to that point. There
is one kind of check (ADR [0043](adr/0043-one-check-type.md), ADR
[0066](adr/0066-names-in-the-code-are-the-glossarys-terms.md)); new expressiveness
comes from operators feeding it, never from a new kind:

- `Check` (`"type": "threshold"`) fires once the value has stayed
  above a threshold for `debounce`, and resolves once it has stayed at or
  below it for `resolve_debounce`. Each is a count of samples
  (`Samples(n)`: the n-th sample in a row, the one that opens the wait
  counted as the first, so `Samples(1)` is no debounce) or a duration
  (`Duration(ms)`), and either is per series. Durations are data time
  (sample timestamps), never the wall clock (ADR
  [0005](adr/0005-data-time-in-checks.md)). With `max_gap`, a sample
  arriving after a longer silence restarts any running wait at that
  sample, its count at 1: the silence can't count towards a debounce. A
  gap never changes the state by itself. Internally each series runs
  the series phase machine (`SeriesPhaseMachine`), an explicit state
  machine with one extra phase, RESOLVING, which is still FIRING from the
  outside:

  ```mermaid
  stateDiagram-v2
      direction LR
      OK --> PENDING: above
      PENDING --> FIRING: above, held ≥ debounce
      PENDING --> OK: below
      FIRING --> RESOLVING: below
      RESOLVING --> OK: below, held ≥ resolve_debounce
      RESOLVING --> FIRING: above
  ```

Rates, aggregation across series, ratios and absence are not checks yet:
they are planned as operators feeding this one type (ADR
[0044](adr/0044-the-check-language-and-the-config-compiler.md)).

**NaN means no data.** A NaN sample says nothing about any threshold, so
every check skips it: state, windows (count and start) and `last_seen`
stay as they were, so a NaN neither counts nor breaks a wait, and for the
gap rule a stretch of NaNs is the same as silence. The registry
still stores NaN samples; this only concerns checks.

**One alert per check.** A check evaluates every series on its own (state,
`debounce`/`resolve_debounce` windows), but tells the world about one
alert: it fires when its first series fires and resolves when its last
firing series stops.
`independent_by: ["cluster"]` makes it one alert per value of the listed
labels. Explained with marble diagrams in [gregoreo/facts/docs/checks.md](../gregoreo/facts/docs/checks.md) (ADR
[0028](adr/0028-a-check-is-one-alert.md)).

**Unique check names.** Decisions identify a check by name, so a name has one definition in
force: another one replaces it. `subscribe()` takes
no check, only plain projections, and refuses one that is quarantined.

### Notifications, at least once

Decisions are derived data and are not written to the log, but their
delivery is: replay derives them again, and the audit log keeps each one
with the sample that caused it. Recording decisions as WAL events is
planned ([ADR 0031's amendment](adr/0031-audit-log.md#amendment-2026-12-13-every-event-goes-into-the-wal-the-audit-is-built-by-its-own-process-planned)).
Alert decisions wait in `store.owed`, in LSN order, until
somebody reports that they went out. `ingest` sends nothing itself: whoever sends
reports through the ingest port, with a `Receipt` for each message: to whom, how
(channel), where (target) and the receiving system's reference. The store then appends a
`Delivered` domain event: each notification that went out, by its name (check,
version, group, LSN), with the time and its receipts, none if it
went to nobody. `deliver` does so for each notification it journals. A restart owes every decision that no `Delivered` names, except
those superseded: by a later closing of the check, or by its quarantine, which
takes its alerts from the LSN it failed at on. Projections that are not
Observers see `Delivered` like any event, so escalations and alert history
can be built as projections (ADR
[0006](adr/0006-at-least-once-delivery.md),
[0017](adr/0017-delivered-is-a-domain-event.md),
[0082](adr/0082-delivered-names-its-notifications.md)).

If the process dies after a sample is durable but before its decision was
reported delivered, the restart rebuilds the decision from the log and still owes it.
A reported failure leaves the notification owed and is a fact
(`DeliveryFailed`) when no delivery problem is open. A notification leaves
`store.owed` only once the record that names it is synced, so it can arrive
twice but is never lost: consumers deduplicate by
`(check, version, group, lsn)`. A log without any `Delivered` record has
delivered nothing yet, so everything in it is owed. A check that is defined
sends nothing about the past: it judges the samples after its definition (ADR
[0089](adr/0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md)).

### Quarantine

A projection (a check included) whose `apply()` raises is taken out of
dispatch and listed in `store.quarantined` with the LSN of the record and
the error; `append()` succeeds and the other checks carry on. Decisions it
made from earlier records are still delivered; whatever the failing record
produced is dropped, since its state may be half updated. Replay hits the
same record, so the projection is quarantined at the same LSN again and the
store always starts.

A quarantine is a fact in the log (`CheckQuarantined`, ADR
[0038](adr/0038-problems-are-facts.md)) and is audited: a restart
quarantines the check at the LSN the fact names, so even an environmental
error (out of memory, say) that does not repeat leaves the same state. The
check's open alerts stay open, quarantined, since nothing closes them; they close
when the check is removed or changed. A delivery reported as failed is a fact too
(`DeliveryFailed`, then `DeliveryRestored`), and what failed stays owed.
Errors in the series registry stay fatal: they mean the log itself
is inconsistent (ADR [0007](adr/0007-quarantine.md)).

### Audit log

`audit.log`, next to the segments, keeps every domain fact but raw data
past retention, and gregoreo never deletes it: every FIRING and OK with
what decided it (the sample's labels and value, or the drop's reason, note
and series), checks' definitions and removals, drops (an operator's with every
series' labels, a TTL sweep as a count and an ID range), forced deletions,
deliveries, scraping leader changes with the sample that caused each (its stored
labels and value) and scrapers' configs.
Written after the WAL, one synced
record per write (several, if its entries are over 65,535 bytes), before the
caller hears; a crash in between is caught up at the next start. `store.audit()` reads it, in order (ADR
[0031](adr/0031-audit-log.md)).

## Operating it

### Configuration

`--config` is the shard's config repo (ADR
[0026](adr/0026-config-from-the-repo-identity-and-config-applied.md)):
reviewed, in git. It holds the shard's settings and no check. It is strict: an
unknown key or a wrong type refuses the config and names the file.

Only `ingest` reads it, at a start. `query` and `explain` need none.

`shard.json`, every key optional:

| Key | Default | Meaning |
|---|---|---|
| `retention` | `"15d"` | the TTL, as `<int><ms\|s\|m\|h\|d>` |
| `max_disk_bytes` | none | delete the oldest closed segments earlier, above this size |
| `segment_size` | 67108864 (64 MiB) | bytes at which the active segment rolls |
| `future_margin` | `"10m"` | how far ahead of the wall clock a sample may be |
| `scrapers` | none: every sample passes as it is | [Scraping clusters](#scraping-clusters) |

A directory that holds `tenant.json`, the file's former name, is refused
(ADR [0074](adr/0074-shard-not-tenant.md)).

A directory with anything by the name `checks` is refused too, an empty directory
included. The refusal says to define them with [`gregoreo checks define`](#defining-checks-gregoreo-checks).

### Checks

A shard runs the checks that its log defines, and a fresh one runs none: its status page says "no
checks yet", and `/status` says nothing about it. A client of the ingest port defines, replaces and
removes them on a running shard, in bundles that pass whole or not at all (ADR
[0088](adr/0088-the-port-takes-bundles-and-no-fact-is-accepted-twice.md),
[0089](adr/0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md)). Each
definition is a fact of the log (`CheckDefined`), as each removal is (`CheckRemoved`), so a restart
changes no check, whatever its config. `query` and `explain` take the definitions from there too (ADR
[0085](adr/0085-a-checks-definition-is-a-fact.md),
[0086](adr/0086-a-checks-removal-is-a-fact-that-cites-its-definition.md)). An edited check is another
check, with a definition of its own, and the alerts decided before the edit are still explained by the
rule that decided them.

[`gregoreo checks`](#defining-checks-gregoreo-checks) reports them, from a check's file.
At most 100,000 checks can be defined at once, in at most 33,554,432 bytes together.
One bundle's definitions may bring at most 1,000,000 pairs of a check and a series that it takes.

A definition is JSON in one spelling, its *canonical* form, with every key there. It is shown
indented here:

```json
{
  "type": "threshold",
  "semantics": 1,
  "name": "cpu_high",
  "matcher": {
    "job": "api"
  },
  "threshold": 0.9,
  "debounce": {
    "samples": 3
  },
  "resolve_debounce": {
    "ms": 30000
  },
  "max_gap": 60000,
  "independent_by": [
    "cluster"
  ]
}
```

| Key | Meaning |
|---|---|
| `type` | `"threshold"`, the only one (ADR [0043](adr/0043-one-check-type.md)) |
| `semantics` | the *evaluation semantics number*, 1 (ADR [0056](adr/0056-evaluation-semantics-number.md)) |
| `name` | the check's name, at most 255 bytes of UTF-8: the ingest port has no room for more |
| `matcher` | an object of label names to values |
| `threshold` | a finite float; a sample above it is "above" |
| `debounce` | the wait before firing: `samples`, a count per series from 1 to 2^32 - 1, or `ms`, a time; null fires on the first sample above |
| `resolve_debounce` | the wait before resolving, in the same two forms; null resolves on the first sample at or below |
| `max_gap` | milliseconds: a sample after a longer silence restarts a running wait; null for no limit |
| `independent_by` | at most 8 label names: one alert per combination of their values. The key is left out if there are none |

`canonical` in `gregoreo/facts/domain/checks/definition.py` writes these bytes of a `Check`, and
`check_of` reads them.

### Defining checks: `gregoreo checks`

```sh
uv run python -m gregoreo checks define checks/cpu_high.json --data data --socket run/port
uv run python -m gregoreo checks list --data data
uv run python -m gregoreo checks remove cpu_high --data data --socket run/port
```

`define` takes files, `remove` names, one or more: all of a command passes or nothing does. `ingest` has to
run for both. `list` reads the audit alone, and `--json` prints it as JSON. The form of a check's file, what is printed, and what happens when others change the same
checks: [gregoreo/define/README.md](../gregoreo/define/README.md) (ADR
[0090](adr/0090-checks-are-defined-with-a-command.md)).

A check judges from its definition on. What is in the log already is not read again (ADR
[0089](adr/0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md)):

| Case | What happens |
|---|---|
| a new check without a debounce, a series over the threshold | it fires at the next sample of the series |
| a new check with a debounce of ten minutes, a series over the threshold for an hour | it fires after ten more minutes of data |
| the threshold changed while the alert is open, no debounce | the alert closes at the definition, and a new one opens at the next sample over the new threshold |
| the same with a debounce | the alert closes at the definition. For as long as the debounce nothing is open, then a new alert opens: a second page |

Known limits:

- A sample at which about 640 checks open their alerts at once is refused, and so is each later one of
  the series until fewer of them open. The number is for names of 10 bytes, and falls with longer ones
  ([gotcha](../gregoreo/ingest/docs/gotchas.md#many-checks-that-open-at-one-sample-can-refuse-every-sample-of-its-series)).
- A new check is told of every live series that it takes, before the next sample is taken in. A bundle that
  would bring more than 1,000,000 pairs of a check and a series is refused, so a check that takes more series than
  that cannot be defined. The bound is of the pairs and not of the time: on a shard of 100,000 series
  a large bundle may last longer than the ten seconds that the command waits, and be written all the same
  ([gotcha](../gregoreo/ingest/docs/gotchas.md#a-bundle-of-checks-that-take-every-series-holds-up-the-shard)).
- A release that raises the evaluation semantics runs no check defined before it: its first start
  quarantines them, and what they decided and nobody reported delivered is owed no more. So let `deliver`
  empty what is owed before the change, and define the checks again after it
  ([gotcha](../gregoreo/facts/docs/gotchas.md#a-release-that-bumps-evaluation_semantics-quarantines-every-check-until-a-client-defines-it-anew)).

Exit codes:

| Code | Meaning |
|---|---|
| 0 | it is so now, what was so already included. Also for a check that is quarantined at once: it is defined, and a line on stderr says what is wrong with it |
| 2 | unusable arguments, `--data` and `--socket` included, also when this user may not use them |
| 65 | refused: a file that is no check, a name with no check in force, a refusal of `ingest`, a check that somebody else changed meanwhile, or a damaged audit |
| 70 | a disk error at `--data`, or `ingest` cannot read the bundle, which is a bug |
| 75 | no answer of `ingest` within 10 s. The line on stderr says whether nothing was written, or that this is not known: then look with `list` before running the command again ([why](../gregoreo/define/README.md#after-a-75)) |
| 130 | Ctrl-C, with the same line |

An output that fails changes no exit code.

### Running `ingest`

```sh
mkdir -p config data run
cat > config/shard.json <<'JSON'
{
  "retention": "15d"
}
JSON
uv run python -m gregoreo ingest --config config --data data --socket run/port
```

- **Two directories.** `--config` is the config repo above. `--data` is
  where the log lives: `wal/<start>.seg` segments, `wal/<start>.col`
  compacted segments, `series.<lsn>.catalog` and `audit.log`. Both must
  exist; nothing is created for a typo. Other files in `--data` are ignored
  and never deleted. One `ingest` per data directory: a second one is
  refused (an `flock` on the directory, no lock file).
- **The ingest port.** It is served on a Unix socket made at `--socket`, of
  107 bytes at most, in a directory that exists. The file stays after a stop, and
  the next start replaces it. A socket another process listens on, a symlink, or
  anything else than a socket is refused. HTTP is the
  [gateway](../gregoreo/gateway/README.md#running-it)'s, which connects there.
- **Output.** One line on stderr once it serves, `gregoreo listening on
  PATH`, plus a WARNING
  with its traceback when a compaction fails (it names
  the segment and the backlog behind it). From its first compaction on,
  `ingest` has a child process that builds compacted segments; it exits
  with `ingest`.
- **It sends nothing.** Alerts are decided and written to the audit with
  their deciding samples, and stay owed until `deliver` reports them
  delivered (ADR
  [0032](adr/0032-serve-and-query-are-separate-processes.md)). Every
  snapshot carries all that is owed, which grows while `deliver` does not run
  ([gotcha](../gregoreo/ingest/docs/gotchas.md#what-is-owed-grows-while-nobody-reports)).

Exit codes:

| Code | Meaning |
|---|---|
| 0 | after SIGTERM or SIGINT: the frame in hand is finished, the log closes |
| 2 | it can't start with what it was given: a usage error, a missing or invalid `--config` (one with `checks` in it included), a missing, unreadable or unwritable `--data`, a data directory in use, a `--socket` that cannot be used; one line on stderr. Nothing is created, with one exception: the file of `--socket` is made before the log is opened, so it stays whenever the start is refused after it, with 65 and 70 too |
| 70 | after a log failure (fail-stop; a supervisor restarts it and recovery replays the log), also when the log can't be opened for a disk error such as ENOSPC |
| 65 | `EX_DATAERR`: the log is corrupted. A restart can't fix it, so tell the supervisor not to restart on 65 (systemd: `RestartPreventExitStatus=65`) and look at the data directory (ADR [0039](adr/0039-the-disk-medium.md)). A log that lost acknowledged data is refused with it too (ADR [0078](adr/0078-a-log-that-lost-data-is-refused.md)). At `segment N, the active one, is gone from the medium`, put the file back in `wal/` before any restart: the next start would accept the log without it |
| 1 | anything else, with a traceback |

### `GET /status`

The gateway answers it. Next to `/health` (can `ingest` be written to), it says whether
gregoreo is doing its job: 200 with no open problem, 503 with at least one (a quarantined
check, a delivery that keeps failing; ADR [0038](adr/0038-problems-are-facts.md)) or when
the oldest notification owed does not go out, and 503 with `"unknown"` when `ingest` does not
answer. `ingest` is asked at each request, so the answer is never old. An alert that is owed is
no problem by itself. `owed` says how many
there are, the fact of the oldest, and for how many seconds that has been the oldest; at 60
`/status` is 503, with `problems` empty if nothing else is wrong
([the gateway's README](../gregoreo/gateway/README.md#what-a-503-of-status-means)). A
delivery problem closes at the next accepted delivery, also in an idle store (ADR 0038).

```json
{
  "status": "degraded",
  "problems": [
    {
      "id": 917005,
      "kind": "check_quarantined",
      "subject": "high_latency@3f9a1c",
      "since": {
        "lsn": 917005,
        "at": "2026-12-11T14:02:11Z"
      },
      "cause": {
        "lsn": 917004,
        "series": "latency{host=\"a\"}",
        "timestamp": 1765461731000,
        "value": 0.42
      },
      "error": "ZeroDivisionError: float division by zero",
      "impact": "the check is blind; 2 open alerts quarantined",
      "remedy": {
        "text": "fix the check and deploy a new definition, or re-arm it",
        "actions": [
          {
            "action": "rearm_check",
            "check": "high_latency@3f9a1c",
            "available": false
          }
        ]
      }
    }
  ],
  "owed": {
    "count": 2,
    "oldest_lsn": 917001,
    "waited_seconds": 12
  }
}
```

### `verify`: the full check a start skips

A start reads only the hot tail ([Local recovery](#local-recovery));
`verify` reads every retained segment, its records, its chain hash, each
`.col`'s physical hash, the catalog, every snapshot (the checks' definitions in
force, which it reads from the log, included), each removal or redefinition of a check
against the definition it cites, and
each check's saved state in the newest snapshot (older snapshots' are
framed by the codec and covered by the chain hash). Then it reads the hot tail
as the next start will, so that it calls no log sound that a start refuses. It changes
nothing: no lock, no sync, no file created or deleted. Run it beside
`ingest`, after a disk incident or a restore, or on a timer:

```sh
uv run python -m gregoreo verify --data data
```

| Code | Meaning |
|---|---|
| 0 | `verified N segments, LSN [START, END)` on stdout; then one line per removal or redefinition of a check whose cited definition is beyond retention: `<identity> removed at LSN <n>: its definition at LSN <m> is beyond retention`, or `<identity> defined at LSN <n>: the definition it replaced at LSN <m> is beyond retention`; and one per check its replay quarantined: `<identity> quarantined at LSN <n>: <error type>: <message>` (a `DecisionMismatch` too: a check's problem, not damage) |
| 65 | any mismatch: one line on stderr naming the segment and the check. A data directory that kept its catalog but lost every segment is 65 too, as for `ingest` |
| 75 | `EX_TEMPFAIL`: a busy `ingest` moved the log under every pass. Nothing was found damaged; run it again later |
| 2 | unusable arguments: `--data` missing, not a directory, unreadable (a segment included), or holding no log yet (none of its files, or one caught mid-creation) |
| 70 | any other disk error |
| 1 | anything else, with a traceback |

Beside a busy `ingest`, a segment deleted or retired after `verify` opened
it is accepted when the log's facts say so, without reading again; a pass
the log moved under in another way is read again, at most three times, then
75 (ADR [0042](adr/0042-local-recovery.md)).

### The shard explorer: `query` and `explain`

`query` explains one shard from its audit: which checks run (live), which
are blind (quarantined), which were taken away (removed), which alerts are open and
which problems, and for each alert why, from the facts that decided it,
with a chart of the series that did. It reads the files `ingest` writes,
read-only and without a lock, so it runs beside `ingest` (or without it),
and nothing it does can delay an alert (ADR
[0045](adr/0045-query-process-and-explain.md), refining
[0032](adr/0032-serve-and-query-are-separate-processes.md)):

```sh
uv run python -m gregoreo query --data data
```

It prints `gregoreo listening on 127.0.0.1:9091`; open that address for
the page. A check's definition comes from the log, for each version there
ever was, removed ones too (ADR [0085](adr/0085-a-checks-definition-is-a-fact.md));
one of other evaluation semantics is shown as it is stored, and no rule is told from it.
`--cache-bytes` bounds the decoded older segments kept for charts (256 MiB by default;
the two newest segments are always in memory, about 16 bytes a sample).
`--host` and `--port` choose where it listens: 127.0.0.1 by default, since
there is no authentication.

- **The page**, server-rendered HTML, live over Server-Sent Events. The
  status page: problems, then the open alerts across its width, then
  checks by section beside the shard's own timeline (scraping leaders, drops, retention, compaction). A page per check: its
  series, each with its history strip by LSN, firing ones first; its
  episodes, open ones first, then closed ones newest first; its
  definitions; its own facts, newest first: when it was defined, what each
  later definition changed (`0.9 → 0.8`), when it was removed and defined
  again, each with the time it was said. The timeline has a page of
  its own below any LSN (`/timeline?before=LSN`), where a failing
  delivery's banner links once newer facts pushed its row off the status
  page. With no delivery problem open, the status page still says what is owed: a quiet
  line, "1 notification owed", and once the oldest has been the same one for 60 seconds a banner,
  "delivery overdue", which the header counts as a problem (ADR
  [0084](adr/0084-query-judges-what-is-owed-by-its-own-watch.md)). The series, the episodes and
  the facts are each 50 rows a page (on a wide screen series beside
  episodes, then definitions beside facts), a pager always shown (`page 1 of 2`,
  `1–50 of 51`, the page in the URL:
  `?series_page=2&episodes_page=1&facts_page=1`). A page's wrong address (no such check, a
  page past the last, a malformed page number) is a page with the way
  back, not JSON. A page per alert, as of the LSN it was
  rendered at: its cards (why it opened, its status, who knows, each
  ending with the LSN of the fact it states), "not sent ✗" when a decision of it is
  owed or its latest was never delivered whole (as on its check's page; the
  status page says "owed" until the delivery is overdue or has failed), a chart in data time with
  each decision's word at its dot (`fired`, `closed`) and each decision's
  time on a tick of its time axis (close times share one), dated where
  the day changes, a dot and a label at the point pointed at (or picked
  by the arrow keys) saying its series, value and moment, and at a
  decision its transition, LSN and cause, a time strip of states and events, the series phase machine around each edge as a marble diagram, and
  its episode timeline beside the definition it opened
  under. An open alert's page shows "newer facts · reload" once a fact of
  its episode lands. Every page is headed by its path (`status › check ›
  group › opening`, the group only for a check that groups by labels),
  smaller on a phone, and fills the screen's width in as many columns as
  fit. Every time is said in the reader's zone, labelled (`11:40:00
  UTC+01:00 data`), or in UTC by a `local | UTC` toggle that is kept, the
  other zone in its tooltip; with no script the page says UTC, labelled.
  No text or tooltip says a moment as the epoch's milliseconds.
  htmx and its SSE extension are vendored and pinned by sha256; the page
  runs no inline script and no eval.
- **The API**, the same answers as JSON: `/api/shard`, `/api/checks/{name}`,
  `/api/alerts/{check}/{group_key}/{opening_lsn}` (an episode's evidence),
  `/api/timeline?before=LSN&limit=N`, `/api/series?check=&group_key=&opening_lsn=`
  (its chart), and `/events` (the stream: `delta`, `reset`, `reader` and `overdue`,
  [each explained](../gregoreo/query/README.md#ports-and-adapters)). Every JSON answer carries `lsn`, the
  last audit entry folded. `/api/shard`'s `reader` says how `query`
  follows the shard:

  ```json
  {
    "reader": {
      "caught_up": true,
      "audit_problem": null,
      "series_problem": null,
      "poller_failure": null
    }
  }
  ```

- **`explain`**, the same answers in a terminal, in-process, no server:

  ```sh
  uv run python -m gregoreo explain cpu_high --data data                 # its episodes, newest first
  uv run python -m gregoreo explain cpu_high --data data --group host=a  # that group's newest episode
  uv run python -m gregoreo explain cpu_high --data data --group host=a --json
  ```

  `--group` takes the key the listing shows or the group's labels;
  `--opened LSN` picks an older episode. Exit 1 for a check or episode the
  audit doesn't hold, 2 for unusable arguments, 65 for an audit that
  can't be followed.

Every claim is a fact or names one: each row carries its LSN and its place
in `audit.log`, and a claim computed from facts (`quarantined_since`,
`blocked_by`) says `"derived": true` and names its fact. Problems are
`/status`'s rows without `impact` and `remedy`, which are `ingest`'s live
queue state. Pending (a series over its threshold, waiting for its
debounce) is not shown until a fact records it. What surprises:
[gregoreo/query/docs/gotchas.md](../gregoreo/query/docs/gotchas.md#a-removed-check-keeps-its-history).

### Handing notifications on: `deliver`

```sh
uv run python -m gregoreo deliver --data data --journal journal.jsonl --socket run/port
```

`deliver` follows `audit.log` in `--data` read-only, without a lock, as
`query` does, and appends each notification owed (an alert's transition or a
check's closing) to the journal, one compact JSON line each, synced line by line. One that was
superseded or delivered by the time it is read is left out. It polls every
200 ms, hands on at most 100 notifications at a time, and reports them to `ingest` through
the socket at `--socket`. Until `ingest` has acknowledged them it hands on nothing more, nor
while `audit.log` cannot be read to its end (EIO): it reads on at the next poll. A restart
goes on from the oldest one owed: what was acknowledged is not repeated, nothing is
skipped, and what went out unacknowledged is told again (ADR
[0083](adr/0083-deliver-goes-on-from-what-is-owed.md)). When the journal fails, `deliver` reports
that too, and `/status` shows it as `delivery_failed`. A stop can take almost 20 s with an
`ingest` that does not answer. The journal's lines:
[gregoreo/deliver/docs/journal.md](../gregoreo/deliver/docs/journal.md).

Exit codes, with one line on stderr for each but 0:

| Code | Meaning |
|---|---|
| 0 | after SIGTERM or SIGINT, once the poll in progress is done and what is unacknowledged was reported once more |
| 2 | unusable arguments: a `--data` that is missing, not a directory or not ours to read, a journal that can't be opened (its directory missing, a directory, no permission), a `--socket` that is over 107 bytes or no socket, a missing argument; the journal is opened last, so a refused start creates no journal |
| 65 | `audit.log` can't be followed (damage): what came before it was journaled and reported, and a restart can't repair it |
| 70 | the journal failed while running (a write, a sync, receipts no report can hold): fail-stop, and the next start goes on from the oldest owed; or `ingest` ended the stream because of a frame, which is a bug; also any other error opening `--data` (EIO), as for `query` |

### As a library

The same composition as `ingest`, with one check, printing what is owed:

```python
import time

from gregoreo.facts.domain.bundle import Bundle
from gregoreo.facts.domain.checks import Check, canonical
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest import open_store
from gregoreo.ingest.application.config import load_config

check = Check("cpu_high", {"__name__": "cpu"}, 0.9)

with (
    DiskMedium("data", base_of) as medium,
    open_store(medium, load_config("config")) as store,
):
    # A check comes as a client's report. One that is in force already writes nothing.
    report = Bundle.Report(Bundle.FactKind.CHECK_DEFINED, 0, canonical(check))
    store.report_bundle(Bundle(store.log_id, 0, (report,)))
    # Timestamps are ms; one older than the TTL, or 10 min ahead, is refused.
    store.append({"__name__": "cpu", "host": "a"}, timestamp=int(time.time() * 1000), value=0.95)
    for notification in store.owed:
        print(notification)
```

## Not there yet

Absence-of-data alerts, rates, aggregation across series and ratios (the
check language and its watermark, ADR
[0044](adr/0044-the-check-language-and-the-config-compiler.md)). The
watermark decides that a series is absent while the shard's data time
moves on; a wholly silent shard moves no data time, so noticing it needs
the wall-clock ticks of the same ADR. Also not there: a
notification adapter to another host (`deliver` journals on its own host only), archive plugins, cold storage
for compacted segments and the audit log, decisions recorded as WAL
events (ADR [0031](adr/0031-audit-log.md)), PromQL and the Prometheus
query API in `query`, the MCP server that explains alerts to agents, the
`compact`, `downsample` and `audit` processes (ADR
[0032](adr/0032-serve-and-query-are-separate-processes.md)), sharding.

## Layout

One package per process (ADR [0065](adr/0065-one-directory-per-process.md)),
each with its own README:

```
gregoreo/
├── facts/             # the shared language: events, the checks, the log's formats and its one reading
├── ingest/            # the write path: TimeSeriesStore, SeriesRegistry, the log's writer, the serve loop, the ingest port
├── query/             # the shard explorer: ShardView, Explorer, SeriesCache, LiveShard, the page, explain
├── compact/           # the planned compaction process (compaction runs inside ingest today)
├── deliver/           # follows the audit, journals each notification owed and reports it; compose.py wires it
├── gateway/           # takes HTTP (remote write, text), reports to ingest through its port: IngestStream; compose.py wires it
├── verify/            # the read-only full check of a log, a tool, not a process
├── define/            # defines, removes and lists checks through the ingest port, a tool too
├── __init__.py        # a docstring; imports nothing from gregoreo
└── __main__.py        # python -m gregoreo ingest | verify | explain | query | deliver | gateway | checks
bench/                 # benchmarks, not part of the package
docs/bench/            # the latest master's benchmark charts, committed by CI; recovery's measured runs
```

[facts](../gregoreo/facts/README.md), [ingest](../gregoreo/ingest/README.md),
[query](../gregoreo/query/README.md), [compact](../gregoreo/compact/README.md),
[deliver](../gregoreo/deliver/README.md), [gateway](../gregoreo/gateway/README.md),
[verify](../gregoreo/verify/README.md), [define](../gregoreo/define/README.md).

How to test, benchmark and develop it: [docs/development.md](development.md).
