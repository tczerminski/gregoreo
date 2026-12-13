<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/logo-dark.svg">
    <img alt="gregoreo" src="docs/assets/logo-light.svg" width="360">
  </picture>
</p>

<p align="center"><strong>Every write, watched.</strong><br>A time-series database with a built-in check engine that evaluates alerts at write time.</p>

[![CI](https://github.com/tczerminski/gregoreo/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/tczerminski/gregoreo/actions/workflows/ci.yml)
[![Benchmark](https://github.com/tczerminski/gregoreo/actions/workflows/bench.yml/badge.svg?branch=master)](https://github.com/tczerminski/gregoreo/actions/workflows/bench.yml)
[![branch coverage: 100%, enforced](https://img.shields.io/badge/branch%20coverage-100%25%2C%20enforced-brightgreen)](docs/adr/0024-tested-like-sqlite.md)
[![tested like SQLite](https://img.shields.io/badge/tested%20like-SQLite-0f80cc)](#testing)
[![Python 3.14](https://img.shields.io/badge/python-3.14-3776ab)](pyproject.toml)
[![runtime dependencies: 0](https://img.shields.io/badge/runtime%20dependencies-0-brightgreen)](pyproject.toml)
[![Ruff](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ruff/main/assets/badge/v2.json)](https://github.com/astral-sh/ruff)

Alerting you can replay and explain — to people and to agents.

gregoreo is a time series database in Python that runs alerting checks
inside the write path, rather than in a separate system that polls the
database.

A typical monitoring stack has four parts:

- a time series database;
- a rule engine that queries it every N seconds;
- Alertmanager;
- configuration management to ship the rule files around.

In that stack an alert is the result of a stateless query. Nothing records
*why* it fired. A week later the data and the rules have both changed, and
no one can say why it did or didn't fire.

gregoreo is built differently. Every check is a materialized view over the
stream of incoming samples, updated the moment the data arrives. There is
no timer and no polling. Every decision is a fact in the log:

- the sample that caused it;
- the version of the check;
- the point in the log where it happened;
- when it was delivered, and to whom.

Replaying the log rebuilds every decision exactly.

> An alert is a materialized view over metrics, so let the database compute it.

That history is what makes an alert explainable. A person on call, or an AI
agent working for them, can ask "why did this fire?" or "why did nobody get
paged?" and get back facts to cite, not a guess. Agents are the most
demanding readers of such answers: an agent with no evidence makes one up.
So the history is meant to be read by agents as well as by people. Agents
will first get access through a planned MCP server that can explain alerts.
Operating the system comes later.

The name comes from the Greek γρηγορέω, "to keep watch".

This is an experiment and a showcase, not a product. The goal is to measure
the idea honestly (time to detection, CPU cost, behaviour under a traffic
spike) and to name the places where it breaks.

## The big picture

The direction, set by [ADR 0032](docs/adr/0032-serve-and-query-are-separate-processes.md),
is two processes from one repo, with separate SLAs: one writes and alerts
(checks judge every sample as it arrives, so a heavy dashboard query can
never delay an alert), the other serves dashboards and the Prometheus query
API from the same segments, read-only. Neither is a command yet: today one
process, the library with its HTTP ingest (`http_ingest.serve`), does the
writes, the alerting and the ingestion, and nothing serves queries. A dashed
border is planned, not built yet. Each process in detail, as an
event storm: [docs/event-storming.md](docs/event-storming.md).

```mermaid
flowchart LR
  scrapers([Prometheus / vmagent]):::actor --> ingest[append_batch]:::command
  subgraph ingest [writes + alerting, strict SLA, one process today]
    ingest --> wal[WAL: segments + catalog]:::aggregate
    wal --> checks{{"checks judge every sample in the write path"}}:::policy
    checks --> decisions[AlertTransition]:::event
    decisions --> deliver[deliver]:::command
    wal --> retention{{"retention: TTL, disk limit, series drops"}}:::policy
    wal --> compaction{{"compact closed segments to .col, in a child process"}}:::policy
    decisions --> auditlog[audit.log]:::aggregate
  end
  deliver --> receiver([pager, chat, webhook]):::actor
  subgraph query [dashboards + API, looser SLA: planned second process]
    reader[segment reader]:::planned --> promql[PromQL engine]:::planned
    downsampler{{"downsample closed segments"}}:::planned --> blocks[aggregate blocks]:::planned
    blocks --> promql
    explain[MCP: explain an alert]:::planned
  end
  wal -. read-only .-> reader
  wal -. closed segments .-> downsampler
  cold[(cold storage)]:::planned -.-> reader
  auditlog -. read-only .-> explain
  promql --> grafana([Grafana]):::actor
  explain --> agent([AI agent]):::actor
  classDef event fill:#ff9f43,stroke:#b35900,color:#000
  classDef command fill:#54a0ff,stroke:#1e5fa8,color:#000
  classDef policy fill:#c8a2ff,stroke:#6a3fb0,color:#000
  classDef aggregate fill:#feca57,stroke:#a07800,color:#000
  classDef read fill:#7bed9f,stroke:#2e8b57,color:#000
  classDef actor fill:#fff7c2,stroke:#a09000,color:#000
  classDef planned fill:#ffffff,stroke:#666,stroke-dasharray:5 5,color:#000
```

## Status

Early. What exists today:

- **Write-ahead log** — the single source of truth. CRC-checked records
  addressed by their byte offset (LSN), synced on every append, and a
  recovery that tells a torn write (truncated) from corruption (fatal).
- **Group commit** — `store.append_batch(samples)` writes many samples (a
  scrape, a remote-write request) as one record with one sync; `append()`
  is a batch of one. Each sample still gets its own LSN, the offset of its
  entry inside the record. Bad samples (out of order, an empty label value,
  labels the log can't encode) are rejected one by one and reported in the
  result; the rest are written. Checks see a batch's samples once it is
  durable.
- **HTTP ingestion** — `POST /api/v1/write` takes Prometheus remote write
  1.0 (protobuf in snappy), what Prometheus and vmagent send; both formats
  are decoded by hand, so still standard library only (ADR 0033).
  `POST /api/v1/import/prometheus` takes Prometheus' text format
  (`name{label="v"} value [timestamp_ms]`), the path and format
  VictoriaMetrics accepts. Requests are served in parallel and merged by one
  writer thread into `append_batch` calls, each answered after the checks
  have run: 204, 400 listing what was rejected (the rest is written), or
  503 to resend later (the queue is full, or the log failed, after which
  the process exits). A resent request is accepted as already written, so a sender's
  retry is idempotent. vmagent's own protocol (the same request in zstd) is
  read too. Remote write 2.0 gets 415; Prometheus 3.17 does not fall back
  on it but drops the batches, so a Prometheus set to 2.0 must be set back
  to 1.0 (ADR 0033, "What the real senders do"). Native histograms are
  rejected. Both endpoints need a `Content-Length` and refuse a body over
  32 MiB (413). Both turn labels into a series by one rule: an empty value
  is no label, a label name sent twice or no `__name__` is refused
  (ADR 0037). See
  `gregoreo.infrastructure.http_ingest.serve`.
- **`GET /status`** — next to `/health` (is the process up), it says whether
  gregoreo is doing its job: 200 with no open problem, 503 with at least
  one (a quarantined check, a delivery that keeps failing; ADR 0038). The
  writer publishes the view after every batch, so it answers while the
  writer is stuck, may be one batch old, and says so: `durable_lsn` ahead of
  `as_of_lsn` means a notifier is blocking the writer. Delivery rounds run
  only within a write (a batch) and at start, so after the notifier
  recovers, an idle store keeps answering 503 until the next write: a known
  behaviour (ADR 0038).

  ```json
  {"status": "degraded", "durable_lsn": 918273, "as_of_lsn": 918273,
   "problems": [{"id": 917005, "kind": "check_quarantined",
                 "subject": "high_latency@3f9a1c",
                 "since": {"lsn": 917005, "at": "2026-12-11T14:02:11Z"},
                 "cause": {"lsn": 917004, "series": "latency{host=\"a\"}",
                           "timestamp": 1765461731000, "value": 0.42},
                 "error": "ZeroDivisionError: float division by zero",
                 "impact": "the check is blind; 2 open alerts frozen",
                 "remedy": {"text": "fix the check and deploy a new definition, or re-arm it",
                            "actions": [{"action": "rearm_check",
                                         "check": "high_latency@3f9a1c",
                                         "available": false}]}}]}
  ```
- **Series definitions** — samples refer to a numeric series ID introduced
  once by a definition entry; label sets are canonical, samples are
  strictly ordered in time per series.
- **Projections** — materialized views fed every event right after it is
  durable, rebuilt from the log on startup, and warmed up from history when
  added at runtime. A projection with `observes(labels)` (every check has
  one) is routed: when a series is defined the store asks it once, and
  from then on hands it that series' samples only if it said yes. A sample
  costs the checks that track its series, not every check in the store.
- **Checks** — projections that decide. Each tracks the series matching its
  labels (including series that appear later, with no reload) and keeps a
  per-series state of OK, PENDING or FIRING as plain data. Every state change
  is a transition that names the LSN of the sample that caused it, so any
  decision can be reproduced by replaying the log up to that point. A new
  check type only defines its initial state and how one sample moves it.
  Two types exist:
  - `ThresholdCheck` — fires once the value has stayed above a threshold
    for `for_duration`, and resolves once it has stayed at or below it for
    `resolve_for`. Durations are data time (sample timestamps), never the
    wall clock. With `max_gap`, a sample arriving after a longer silence
    restarts any running clock: the silence can't count towards a duration.
    A gap never changes the state by itself. Internally it is an explicit
    automaton with one extra phase, RESOLVING, which is still FIRING from the
    outside:

    ```mermaid
    stateDiagram-v2
        direction LR
        OK --> PENDING: above
        PENDING --> FIRING: above, held ≥ for_duration
        PENDING --> OK: below
        FIRING --> RESOLVING: below
        RESOLVING --> OK: below, held ≥ resolve_for
        RESOLVING --> FIRING: above
    ```
  - `NOfMCheck` — fires while at least n of the last m samples are above a
    threshold. It has no gap rule yet.
- **NaN means no data** — a NaN sample says nothing about any threshold,
  so every check skips it: state, clocks and `last_seen` stay as they were,
  and for the gap rule a stretch of NaNs is the same as silence. The
  registry still stores NaN samples; this only concerns checks.
- **One alert per check** — a check evaluates every series on its own
  (state, `for`/`resolve` clocks), but tells the world about one alert: it
  fires when its first series fires and resolves when its last firing
  series stops. `independent_by: ["cluster"]` makes it one alert per value
  of the listed labels. Explained with marble diagrams in
  [docs/checks.md](docs/checks.md) (ADR 0028).
- **Unique check names** — decisions identify a check by name, so a
  second check with a name already taken (including by a quarantined check)
  is rejected, both at construction and in `subscribe()`.
- **Notifications, at least once** — decisions are derived data and are not
  written to the log, but their delivery is. Alert decisions wait in
  `store.pending`, in LSN order, until the notifier accepts them. The
  notifier returns a `Receipt` for each notification it sent: to whom, how
  (channel), where (target) and the receiving system's reference. After each
  round the store appends a `Delivered` domain event: every delivery (which
  alert decision, to whom, how, where, when) and the LSN up to which
  everything went out. On restart the highest position says where delivery
  resumes. Projections that are not Observers see `Delivered` like any
  event, so escalations and alert history can be built as projections
  (ADR 0017). If
  the process dies after a sample is durable but before its decision was
  delivered, the restart rebuilds the decision from the log and delivers it.
  A failing notifier is logged and never fails `append()`; the backlog goes
  out on the next append or on `store.deliver()`. Delivery only passes an
  LSN once every decision at that LSN was delivered, so a notification can
  arrive twice but is never lost: consumers deduplicate by
  `(check, version, group, lsn)`. A log without any `Delivered` record has
  delivered nothing yet, so everything in it is owed. A check warming up
  from history sends nothing about the past.

- **Segments, snapshots and retention** — over a storage medium port:
  `DiskMedium`, a data directory of WAL files, in production, and
  `MemoryMedium`, a model that can crash, for the tests (ADR 0023, 0039).
  The log is cut into
  segments, each beginning with a snapshot of the store's state; a
  restart starts from the newest one, and every series lives on in a
  catalog (ADR 0025, 0027; what a restart reads: "Local recovery" below). A tenant keeps its data for a TTL
  (`Retention(ttl_ms)`; `load_config` defaults to 15 days, while a store
  opened without a `Retention` keeps everything in its log, while memory
  holds the hot tail): at every segment roll,
  closed segments whose newest sample is older than `wall clock - TTL`
  are deleted (never the newest closed one), samples that old leave
  memory, and samples older than the TTL or more than a margin in the
  future (10 min by default, `future_margin` in tenant.json) are refused
  at ingestion. An optional disk limit
  (`max_disk_bytes`) deletes earlier. Every deletion, by the TTL or the
  limit, is a `RetentionForced` fact in the log (and the audit) before its
  file goes. Retention never changes a decision of a check
  that runs throughout; a check that starts (new, or warming up) sees only
  the retained window (ADR 0029). Series can be dropped, by an operator
  (`store.drop_series(matcher, note)`) or by retention once they are quiet
  past the TTL; an alert a dropped series held open is closed with cause
  `series_dropped`. The catalog shrinks with them: it is a sequence of
  generation files, `series.<LSN>.catalog`, and once a drop's segment is
  gone the next generation is written without its series. Series IDs are
  never reused (ADR 0030).

- **Segment compaction** — every closed segment but the newest is
  rewritten as a compacted segment, `wal/<start>.col`: each series'
  samples together in blocks (timestamps as delta-of-delta, values as
  decimals at one exponent per block, then zstd), an index of each block's
  series and time range, and every other record kept as it was. It is
  lossless: it expands back to the segment's records byte for byte, at
  the same LSNs, so the hash chain and recovery are unchanged. Real
  node_exporter data went from about 25 bytes per sample in the WAL to
  1.1 bytes in a `.col`, with 8 MiB segments (ADR 0040, "Measurements"). `ingest` builds each
  `.col` in a child process, so the writer thread never does the CPU
  work; the writer appends it in slices between batches, then commits it
  with a `SegmentCompacted` fact (synced and audited) and deletes the
  `.seg`. A crash at any point leaves one form recovery accepts. The
  newest closed segment and the active one, the hot tail, stay plain WAL:
  checks warm up from the hot tail only. A failed build is a WARNING and a
  retry, never an outage. Reads over a time range, whatever form each
  segment is in: `store.read_series(matcher, start_ts, end_ts)` returns
  `(series_id, labels, sample)` for live series, the TTL applied; a `.col`
  is read through its index, decoding only the blocks in range
  (ADR 0040).

- **Local recovery** — a restart reads only local state: the catalog, the
  hot tail (the newest closed segment and the active one) and its
  snapshots. Every older segment is checked against a **manifest** of the
  closed segments, which every snapshot carries, by name, form (`.seg` or
  `.col`) and size, without being read; a segment missing, extra, of the
  other form or of another size is refused (exit 65). So start time and
  memory no longer grow with the TTL: at 40 closed 1 MiB segments a start
  went from 6.0 s to 0.17 s, and its peak RSS from 266 to 36 MiB (ADR
  0042, "Measurements"). **Memory is the hot tail**: at every roll the
  series registry drops each series' samples older than the hot tail,
  keeping its newest sample, which the snapshot also carries, so `latest`
  answers after a restart as it did live. The log and `read_series` keep
  everything retained. A resend of a sample older than the hot tail
  (other than its series' newest) is refused as late (400), where it used
  to be a duplicate. A start never rolls: the live store and a restart
  at the same moment answer the same. What a start doesn't read (an older
  segment's records, a `.col`'s hash, the catalog and snapshots below the
  hot tail), `gregoreo verify` checks (below). Data directories from
  before this are refused (exit 65); no older format is read (ADR 0042).

- **Audit log** — `audit.log`, next to the segments, keeps every domain
  fact but raw data past retention, and gregoreo never deletes it: every
  FIRING and OK with what decided it (the sample's labels and value, or
  the drop's reason, note and series), configs and removed checks, drops
  (an operator's with every series' labels, a TTL sweep as a count and an
  ID range), forced deletions, deliveries, HA leader changes with the
  sample that caused each (its stored labels and value) and HA
  configurations. Written after the WAL, one
  synced record per write, before the caller hears; a crash in between is
  caught up at the next start. `store.audit()` reads it, in order
  (ADR 0031).

- **Quarantine** — a projection (a check included) whose `apply()` raises
  is taken out of dispatch and listed in `store.quarantined` with the LSN of
  the record and the error; `append()` succeeds and the other checks carry
  on. Decisions it made from earlier records are still delivered; whatever
  the failing record produced is dropped, since its state may be half
  updated. Replay hits the same record, so the projection is quarantined at
  the same LSN again and the store always starts. A quarantine is a fact in
  the log (`CheckQuarantined`, ADR 0038) and is audited: a restart
  quarantines the check at the LSN the fact names, so even an environmental
  error (out of memory, say) that does not repeat leaves the same state. The
  check's open alerts stay open, frozen, since nothing resolved; they close
  when a config drops the check. A notifier that keeps failing is a fact too
  (`DeliveryFailing`, then `DeliveryRestored`), and delivery still never
  skips. Errors in the series registry stay fatal: they mean the log itself
  is inconsistent.

### Running gregoreo

```sh
mkdir -p config/checks data
echo '{"retention": "15d"}' > config/tenant.json
echo '{"type": "threshold", "name": "cpu_high", "matcher": {"__name__": "cpu"}, "threshold": 0.9}' \
  > config/checks/cpu_high.json
uv run python -m gregoreo ingest --config config --data data   # [--host 127.0.0.1] [--port 8428]
```

- **Two directories.** `--config` is the tenant's config repo
  (`tenant.json`, one check per file in `checks/`; ADR 0026): reviewed, in
  git. `--data` is where the log lives: `wal/<start>.seg` segments,
  `wal/<start>.col` compacted segments, `series.<lsn>.catalog` and
  `audit.log`. Both must exist; nothing is
  created for a typo. Other files in `--data` are ignored and never
  deleted. One `ingest` per data directory: a second one is refused (an
  `flock` on the directory, no lock file).
- **Output.** One line on stderr once bound, `gregoreo listening on
  HOST:PORT` (`--port 0` picks a free port and names it), plus a WARNING
  when delivery starts failing, and one when a compaction fails (it names
  the segment and the backlog behind it). From its first compaction on,
  `ingest` has a child process that builds compacted segments; it exits
  with `ingest`.
- **Exit codes.** 0 after SIGTERM or SIGINT (the writer drains, the log
  closes). 2 when it can't start with what it was given: a usage error, a
  missing or invalid `--config`, a missing, unreadable or unwritable
  `--data`, a data directory in use, a port in use; one line on stderr,
  nothing created. 70 after a log failure (fail-stop; a supervisor restarts
  it and recovery replays the log), also when the log can't be opened for
  a disk error such as ENOSPC. 65 (`EX_DATAERR`) when the log is
  corrupted: a restart can't fix it, so tell the supervisor not to restart
  on 65 (systemd: `RestartPreventExitStatus=65`) and look at the data
  directory (ADR 0039). 1, with a traceback, for anything else.
- **`verify`: the full check a start skips.** A start reads only the hot
  tail ("Local recovery" above); `verify` reads every retained segment, its
  records, its chain hash, each `.col`'s physical hash, the catalog, every
  snapshot, and with `--config` each check's saved state in the newest
  snapshot (older snapshots' are framed by the codec and covered by the
  chain hash; without `--config` the newest's are only framed too, and the
  output says so), and
  changes nothing: no lock, no sync, no file created or deleted. Run it beside
  `ingest`, after a disk incident or a restore, or on a timer:

  ```sh
  uv run python -m gregoreo verify --data data [--config config]
  ```

  Exit codes: 0, with `verified N segments, LSN [START, END)` on stdout,
  followed without `--config` by `; check sections checked at the codec
  level only (no --config)`.
  65 on any mismatch, one line on stderr naming the segment and the check.
  75 (`EX_TEMPFAIL`) when a busy `ingest` moved the log under every pass:
  nothing was found damaged, run it again later.
  2 for unusable arguments: `--data` missing, not a directory, unreadable
  (a segment included), or holding no log yet (none of its files, or one
  caught mid-creation); a bad `--config`. A data directory that kept its
  catalog but lost every segment is 65, as for `ingest`. 70 for any other
  disk error. 1, with a traceback, for anything else. Beside a busy
  `ingest`, a segment deleted or retired after `verify` opened it is
  accepted when the log's facts say so, without reading again; a pass the
  log moved under in another way is read again, at most three times,
  then 75 (ADR 0042).
- **No notifier yet, on purpose.** `ingest` runs with a notifier that
  refuses every delivery. Alerts are decided, written to the log and the
  audit, and stay pending; `/status` answers 503 with `delivery_failing`.
  Nothing is marked delivered to nobody, so once a real notifier exists,
  everything still owed goes out (ADR 0039).

As a library, the same composition:

```python
import time

from gregoreo import open_tenant_store
from gregoreo.config import load_config
from gregoreo.domain import Receipt
from gregoreo.infrastructure.disk_medium import DiskMedium
from gregoreo.infrastructure.tenant_log import base_of


class Print:
    def notify(self, transition):
        print(transition)
        return [Receipt(recipient="me", channel="stdout", target="terminal")]


# A fresh Config per store: its checks keep their alert state (ADR 0039).
with (
    DiskMedium("data", base_of) as medium,
    open_tenant_store(medium, load_config("config"), Print()) as store,
):
    # Timestamps are ms; one older than the TTL, or 10 min ahead, is refused.
    store.append({"__name__": "cpu", "host": "a"}, timestamp=int(time.time() * 1000), value=0.95)
```

Not there yet: absence-of-data alerts (a wall-clock based system alert, not
a check), a gap rule for `NOfMCheck`, a real notifier, archive plugins,
cold storage for compacted segments and the audit log, the query process,
sharding.

### Pointing Prometheus and vmagent at gregoreo

`python -m gregoreo ingest` listens on port 8428, VictoriaMetrics' port. In Prometheus:

```yaml
remote_write:
  - url: http://gregoreo:8428/api/v1/write
```

In vmagent:

```sh
vmagent -remoteWrite.url=http://gregoreo:8428/api/v1/write -remoteWrite.queues=1
```

vmagent sends its own protocol, the same request compressed with zstd instead
of snappy (up to about 4x fewer bytes), and gregoreo reads it with Python's
standard library. `-remoteWrite.forcePromProto` makes it send snappy instead.

`-remoteWrite.queues=1` keeps each series in time order. With several queues
(the default is two per CPU), blocks held back by a 503 or a slow write are
retried by several workers at once, so a newer block of a series can arrive
before an older one. gregoreo keeps a series in time order and refuses the
older one (400); vmagent then drops that block, and the samples are lost
(ADR 0033, "What the real senders do"). That is a decided, known limitation
for now: series stay in strict order; storing late samples without
evaluating them is the candidate for later. Prometheus needs nothing: it
sends each series through one shard, in order.

### HA pairs of scrapers

Two Prometheus or vmagent instances scraping the same targets send every
sample twice. Checks decide on every sample, so gregoreo keeps one stream per
pair: per cluster, only the leader replica's samples are accepted, and when
the leader is silent for longer than `failover_timeout` another replica takes
over (ADR 0034). Time is the samples' timestamps, so a restart leads exactly
as the live store did. Turn it on in `tenant.json`:

```json
"ha": {"cluster_label": "gregoreo_cluster", "replica_label": "__replica__", "failover_timeout": "30s"}
```

`{}` means on with these defaults; no `ha` key means off. Each member of a
pair sends the same cluster value and its own replica value. In Prometheus,
as external labels:

```yaml
global:
  external_labels:
    gregoreo_cluster: prod-eu   # the same on both members
    __replica__: prometheus-0   # prometheus-1 on the other
```

In vmagent, as labels it adds to everything it sends:

```sh
vmagent -remoteWrite.url=http://gregoreo:8428/api/v1/write \
  -remoteWrite.label=gregoreo_cluster=prod-eu \
  -remoteWrite.label=__replica__=vmagent-0   # vmagent-1 on the other
```

The replica label is removed before the series is stored, so both members'
copies are one series; the cluster label stays on it. A non-leader's samples
are dropped and answered 204, so it doesn't resend them. A sample with only
one of the two labels is a 400: a misconfigured member is loud, not silently
merged. Every leader change and every HA configuration is a fact in the WAL
and in the audit log.

## Layout

```
gregoreo/
├── domain/            # Labels, Sample, Series, events, SeriesRegistry, Projection
│   └── checks/        # Check, SeriesCheck, ThresholdCheck, NOfMCheck, AlertTransition
├── infrastructure/    # WriteAheadLog, DiskMedium, TenantLog (segments, catalog, audit), compaction (.col), HTTP ingestion, decoders
├── application/       # TimeSeriesStore (the write path), Notifier, Refusing
└── __main__.py        # python -m gregoreo ingest | verify
bench/                 # benchmarks, not part of the package
docs/bench/            # the latest master's benchmark charts, committed by CI; recovery's measured runs
```

## Benchmarks

Charts from the latest master, regenerated by CI on every change
([`bench.yml`](.github/workflows/bench.yml), ADR 0016). They come from a
shared GitHub runner, so the absolute numbers are noisy; each footer names
the commit and machine. Full reports:
[push vs poll](docs/bench/push-poll/SUMMARY.md),
[gregoreo vs VictoriaMetrics + vmalert](docs/bench/stack/STACK.md). The
published stack report and its charts are still a run fed the text format,
until CI on master regenerates them over remote write (ADR 0014).

![Detection latency, gregoreo vs VictoriaMetrics + vmalert](docs/bench/stack/charts/stack-latency.svg)
![CPU of the whole stack, gregoreo vs VictoriaMetrics + vmalert](docs/bench/stack/charts/stack-cpu.svg)
![Memory of the whole stack, gregoreo vs VictoriaMetrics + vmalert](docs/bench/stack/charts/stack-memory.svg)
![Anomalies a poller never fires for](docs/bench/push-poll/charts/missed.svg)
![Push latency vs poll latency, in-process model](docs/bench/push-poll/charts/latency.svg)
![Group commit: WAL append cost per sample](docs/bench/push-poll/charts/group-commit.svg)

### Running it

`bench/` compares checks evaluated in the write path (push) with a
Prometheus-like evaluator that polls the store every T seconds (poll). Both
run the same `ThresholdCheck` over the same seeded data; only the evaluation
model differs.

```sh
uv run python -m bench run --preset quick   # about a minute; a smoke test
uv run python -m bench run --preset full    # about half an hour
uv run python -m bench validate bench/results/<run>   # one minute in real time
uv run python -m bench charts bench/results/<run>     # re-render charts and SUMMARY.md
```

Each run writes `bench/results/<UTC timestamp>/`: `results.csv` (one row per
configuration), `timeline.csv` (per second, spike and storm), `meta.json`
(commit, sync method, Python, OS, CPU, preset, seed, caps), `charts/` (SVG
and 2x PNG, plus 16:9 slide variants) and `SUMMARY.md`.

Data time is virtual: nothing sleeps, and latency is data-time delay plus
the measured processing time. `validate` checks that against a real-time
run; it also shows that a process sleeping between scrapes processes
several times slower than the busy loop, so push's microsecond latencies
are lower bounds. Read the caveats in `SUMMARY.md` before quoting a number.

Poll there runs in gregoreo's own process, so it models *when* a poller
looks (latency, misses), not what polling costs. For cost, `stack` runs the
real competitor: VictoriaMetrics and vmalert as native processes (pinned,
checksum-verified binaries, downloaded to `bench/.tools/` on first use),
against gregoreo as its own process. Both are fed the same scrapes the way
production feeds them: Prometheus remote write (snappy, at most 2,000 samples
per request, one request at a time) to `/api/v1/write`:

```sh
uv run python -m bench stack --preset quick   # about 15.5 minutes
uv run python -m bench stack --preset full    # about 1 h 40 min
uv run python -m bench stack --preset quick --ha             # fed by an HA pair
uv run python -m bench stack --preset quick --protocol text  # the text format, as before
uv run python -m bench stack-report bench/results/stack-<run>
```

`--ha` sends every scrape twice, from replicas `__replica__="r0"` and `"r1"`
of one `gregoreo_cluster`. gregoreo runs with HA pairs on and keeps the
leader's samples; VictoriaMetrics runs its own HA setup, the replica label
dropped on ingestion and `-dedup.minScrapeInterval` set to the scrape
interval. It reports the whole stack (CPU, RSS, disk, detection latency)
first, and storage alone and alerting alone as a breakdown, in `STACK.md`
(ADR 0014).

What a start costs, by how many closed segments the log holds (the numbers
in ADR 0042, "Measurements"; their raw lines in
[docs/bench/recovery](docs/bench/recovery/)):

```sh
uv run python -m bench.recovery --closed 40 --series 200 --repeat 5
```

It prints one JSON line: start time, time to the first acknowledged write,
peak RSS and bytes read, median and spread, and the `gregoreo` it imported
(the working directory decides which checkout that is).

## Testing

gregoreo is a database whose WAL is the source of truth: a bug in it loses
acknowledged samples or alert history for good, and nobody notices until an
incident isn't alerted. So it is tested the way [SQLite is](https://www.sqlite.org/testing.html),
adapted to a Python prototype ([ADR 0024](docs/adr/0024-tested-like-sqlite.md)).
Correctness first, speed later ([ADR 0022](docs/adr/0022-python-prototype-correctness-first-rust-later.md)).

- **100% branch coverage, enforced.** Every `pytest` runs coverage with
  `branch = true` and `fail_under = 100`, on Linux and macOS in CI. Branch,
  not line: an `if` whose `else` never ran is an untested decision. Below
  100, a new untested branch would hide among old ones. The gate holds
  without the fuzz tests too, so coverage comes from behaviour tests, not
  from random inputs that happen to pass through. The handful of
  `# pragma: no cover` lines each say why (the other OS's sync call, an
  exhaustive `match`).
- **A failure at every write.** `tests/faults.for_each_failure` runs a
  scenario on an in-memory medium that fails at write 1, then 2, 3, ... —
  once cleanly and once leaving a torn, half-written record — and after
  each checks what a restart sees: nothing acknowledged is lost, and the
  log always opens again. SQLite's anomaly loop, for every scenario
  that writes durably: appends, deliveries, rolls, retention, drops,
  catalog compaction, the audit log.
- **Every decoder fuzzed.** Each decoder of bytes from disk or from the
  network (snappy, protobuf, zstd) has a Hypothesis test: any bytes, damaged or random, give either exactly what
  was written (it re-encodes to the same bytes) or `WalCorrupted`, never
  another exception. The first run found two real bugs.
- **A power cut at every system call.** On disk, every system call goes
  through an injectable `FileOps`. A model of it with a page cache for file
  data and directory entries cuts the power at call 1, 2, 3, ... of a run
  with rolls, retention and drops; recovery must keep every acknowledged
  sample. It found a real bug: recovery trusted unsynced page-cache data
  (ADR 0039).
- **Real processes killed, and a real page cache dropped.** `ingest` is
  killed with `kill -9` at random points, and on Linux run over LazyFS,
  which drops unsynced data like a power cut. Every acknowledged batch must
  come back, unless retention deleted it.
- **Recovery refuses, and refusing changes nothing.** Each check recovery
  makes (a record of another log, a broken hash chain, a catalog that
  disagrees with the segments, an audit that leads the log, ...) has a
  test that it refuses to start, and that the files on the medium are
  byte for byte what they were before. An operator can always look at
  the evidence.
- **Equivalence state machines.** Hypothesis drives random sequences of
  writes, crashes, rolls, restarts and retention, and checks that a store
  recovered from a snapshot is indistinguishable from one replayed from
  the whole log: the same state, the same alerts, the same audit, the same
  bytes on disk. Another holds a local start (the hot tail only) to a
  full-read start and to the live store at every step, a resend at the
  hot tail's boundary included; `gregoreo verify` is held to the full read
  by a differential over drawn damage.
- **Checked against references and real senders.** The hand-written
  remote write decoders are compared with `protobuf` and `cramjam` on the
  same inputs. In a separate CI job, real Prometheus and vmagent containers
  write to gregoreo, and the WAL read back must equal what the sender
  scraped, with every acknowledged sample in it. One of them has
  Prometheus send a real node_exporter's metrics while gregoreo compacts,
  and prints the bytes per sample of each segment as WAL and as `.col`
  (`tests/containers/test_compacted_size.py`; no number asserted).
- **The same randomness in CI.** CI loads a derandomized Hypothesis
  profile, so a run is reproducible and coverage doesn't depend on luck;
  locally the tests keep exploring new inputs.

What isn't there, and why: MC/DC (no maintained tool measures it for
Python; mutation testing is the occasional stronger check) and
out-of-memory injection (Python has no reliable hook, and the prototype
doesn't promise to survive it).

## Design decisions

Why gregoreo is shaped this way, including the options it didn't take, is in
[docs/adr](docs/adr/README.md), one record per decision.

Behaviour that is deliberate but likely to surprise you (late samples refused,
an old resend refused as late, checks warming up from the hot tail only, what
a start trusts without reading, notifications that can arrive twice, exit
codes) is collected in [docs/gotchas.md](docs/gotchas.md), each entry
with what to expect, why, and the ADR behind it. gregoreo's own terms
(segment, hot tail, fact, check identity, ...) are defined, each with a
link to where it is decided, in [docs/glossary.md](docs/glossary.md).

## Development

Requires Python 3.14 and [uv](https://docs.astral.sh/uv/).

```sh
uv run pytest
uv run ruff check
uv run ruff format
```

CI runs the tests, the linter and a formatting check on every push to `master` and on pull requests; the tests run
on Linux and macOS, which make writes durable differently (`fdatasync` and
`F_FULLFSYNC`).

### Testing

`uv run pytest` runs the unit tests with the 100% branch coverage gate
(ADR 0024). Tests against real Prometheus and vmagent containers
(`tests/containers`, ADR 0024 "Real senders") are left out of it: they need
a container runtime and take about seven minutes. Run them with:

```sh
uv run pytest -m containers --no-cov
```

They skip, with the reason, when no runtime answers. With Docker nothing is
to set. With Podman, point testcontainers at its socket and turn off Ryuk,
testcontainers' reaper container, which often fails on Podman:

```sh
export DOCKER_HOST="unix://$(podman machine inspect --format '{{.ConnectionInfo.PodmanSocket.Path}}')"
export TESTCONTAINERS_RYUK_DISABLED=true
```

The containers reach gregoreo on the host as `host.containers.internal`
under Podman and `host.docker.internal` under Docker; `GREGOREO_IT_HOST`
overrides the name. CI runs them in their own job, on Linux with Docker,
with `GREGOREO_IT_REQUIRE_RUNTIME=1`, which turns a missing runtime from a
skip into a failure.

Three more markers are left out of the plain run too:

- `process` starts and `kill -9`s real `python -m gregoreo ingest`
  processes (about 10 s): `uv run pytest -m process --no-cov`. CI runs it
  on Linux and macOS.
- `lazyfs` runs `ingest` over LazyFS in a Linux container and cuts the power
  15 times (about 30 s warm, a few minutes for the first image build):
  `uv run pytest -m lazyfs --no-cov`, with `DOCKER_HOST` set as above
  for Podman; see [tests/lazyfs/README.md](tests/lazyfs/README.md). CI runs it
  on Linux.
- `timelapse` runs the long compaction and retention time-lapses: a
  simulated week over 36 series, and 200 drawn scripts (about 12 min):
  `uv run pytest -m timelapse --no-cov`. The plain run keeps the short ones.
  CI runs it nightly and on demand, in
  [.github/workflows/nightly.yml](.github/workflows/nightly.yml).
