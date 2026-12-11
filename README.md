# gregoreo

[![CI](https://github.com/tczerminski/gregoreo/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/tczerminski/gregoreo/actions/workflows/ci.yml)
[![Benchmark](https://github.com/tczerminski/gregoreo/actions/workflows/bench.yml/badge.svg?branch=master)](https://github.com/tczerminski/gregoreo/actions/workflows/bench.yml)
[![branch coverage: 100%, enforced](https://img.shields.io/badge/branch%20coverage-100%25%2C%20enforced-brightgreen)](docs/adr/0024-tested-like-sqlite.md)
[![tested like SQLite](https://img.shields.io/badge/tested%20like-SQLite-0f80cc)](#testing)
[![Python 3.13](https://img.shields.io/badge/python-3.13-3776ab)](pyproject.toml)
[![runtime dependencies: 0](https://img.shields.io/badge/runtime%20dependencies-0-brightgreen)](pyproject.toml)
[![Ruff](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ruff/main/assets/badge/v2.json)](https://github.com/astral-sh/ruff)

A time series database in Python where alerting checks are part of the write
path instead of a separate system polling it.

A typical monitoring stack is a time series database, a separate rule engine
that queries it every N seconds, Alertmanager, and configuration management
to ship rule files around. gregoreo explores a different shape: every check
is a materialized view over the stream of incoming samples, updated the
moment the data arrives — no timer, no polling.

> An alert is a materialized view over metrics, so let the database compute it.

The name comes from the Greek γρηγορέω, "to keep watch".

This is an experiment and a showcase, not a product. The goal is to measure
the idea honestly — time to detection, CPU cost, behaviour under a traffic
spike — and to name the places where it breaks.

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
  subgraph serve [writes + alerting, strict SLA, one process today]
    ingest --> wal[WAL: segments + catalog]:::aggregate
    wal --> checks{{"checks judge every sample in the write path"}}:::policy
    checks --> decisions[AlertTransition]:::event
    decisions --> deliver[deliver]:::command
    wal --> retention{{"retention: TTL, disk limit, series drops"}}:::policy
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
  entry inside the record. Bad samples (out of order, labels the log can't
  encode) are rejected one by one and reported in the result; the rest are
  written. Checks see a batch's samples once it is durable.
- **HTTP ingestion** — `POST /api/v1/import/prometheus` takes Prometheus'
  text format (`name{label="v"} value [timestamp_ms]`), the path and format
  VictoriaMetrics accepts; one request is one `append_batch`, answered after
  the checks have run (204, or 400 listing rejected lines and samples). See
  `gregoreo.infrastructure.http_ingest.serve`; standard library only.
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

- **Segments, snapshots and retention** — over a storage medium port
  (in memory today; the disk medium is next). The log is cut into
  segments, each beginning with a snapshot of the store's state; a
  restart starts from the newest one, and every series lives on in a
  catalog (ADR 0025, 0027). A tenant keeps its data for a TTL
  (`Retention(ttl_ms)`; `load_config` defaults to 15 days, while a store
  opened without a `Retention` keeps everything): at every segment roll,
  closed segments whose newest sample is older than `wall clock - TTL`
  are deleted (never the newest closed one), samples that old leave
  memory, and samples older than the TTL or more than a margin in the
  future (10 min by default, `future_margin` in tenant.json) are refused
  at ingestion. An optional disk limit
  (`max_disk_bytes`) deletes earlier and records each such deletion as a
  `RetentionForced` event. Retention never changes a decision of a check
  that runs throughout; a check that starts (new, or warming up) sees only
  the retained window (ADR 0029). Series can be dropped, by an operator
  (`store.drop_series(matcher, note)`) or by retention once they are quiet
  past the TTL; an alert a dropped series held open is closed with cause
  `series_dropped`. The catalog shrinks with them: it is a sequence of
  generation files, `series.<LSN>.catalog`, and once a drop's segment is
  gone the next generation is written without its series. Series IDs are
  never reused (ADR 0030).

- **Audit log** — `audit.log`, next to the segments, keeps every domain
  fact but raw data past retention, and gregoreo never deletes it: every
  FIRING and OK with what decided it (the sample's labels and value, or
  the drop's reason, note and series), configs and removed checks, drops
  (an operator's with every series' labels, a TTL sweep as a count and an
  ID range), forced deletions and deliveries. Written after the WAL, one
  synced record per write, before the caller hears; a crash in between is
  caught up at the next start. `store.audit()` reads it, in order
  (ADR 0031).

- **Quarantine** — a projection (a check included) whose `apply()` raises
  is taken out of dispatch and listed in `store.quarantined` with the LSN of
  the record and the error; `append()` succeeds and the other checks carry
  on. Decisions it made from earlier records are still delivered; whatever
  the failing record produced is dropped, since its state may be half
  updated. Replay hits the same record, so the projection is quarantined at
  the same LSN again and the store always starts. Quarantine is derived
  state, not written to the log. This determinism holds for deterministic
  failures — a bug, or data a check can't handle. An environmental error
  (out of memory, say) may not happen again on replay, and then the state
  after a restart differs from the state before it. Errors in the series
  registry stay fatal: they mean the log itself is inconsistent.

```python
from gregoreo import open_store
from gregoreo.domain import Receipt
from gregoreo.domain.checks import ThresholdCheck


class Print:
    def notify(self, transition):
        print(transition)
        return [Receipt(recipient="me", channel="stdout", target="terminal")]


cpu_high = ThresholdCheck(
    "cpu_high", {"__name__": "cpu"}, threshold=0.9, for_duration=30, resolve_for=30, max_gap=60
)
with open_store("wal.bin", projections=[cpu_high], notifier=Print()) as store:
    store.append({"__name__": "cpu", "host": "a"}, timestamp=100, value=0.95)  # OK -> PENDING
    store.append({"__name__": "cpu", "host": "a"}, timestamp=130, value=0.97)  # PENDING -> FIRING
```

Not there yet: absence-of-data alerts (a wall-clock based system alert, not
a check), a gap rule for `NOfMCheck`, segments on disk (they run over a
memory medium), archive plugins, cold storage for closed segments and the
audit log, compression, remote write, sharding.

## Layout

```
gregoreo/
├── domain/            # Labels, Sample, Series, events, SeriesRegistry, Projection
│   └── checks/        # Check, SeriesCheck, ThresholdCheck, NOfMCheck, AlertTransition
├── infrastructure/    # WriteAheadLog, WalEventLog (events <-> records), HTTP ingestion
└── application/       # TimeSeriesStore (the write path), Notifier
bench/                 # benchmarks, not part of the package
docs/bench/            # the latest master's benchmark charts, committed by CI
```

## Benchmarks

Charts from the latest master, regenerated by CI on every change
([`bench.yml`](.github/workflows/bench.yml), ADR 0016). They come from a
shared GitHub runner, so the absolute numbers are noisy; each footer names
the commit and machine. Full reports:
[push vs poll](docs/bench/push-poll/SUMMARY.md),
[gregoreo vs VictoriaMetrics + vmalert](docs/bench/stack/STACK.md).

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
against gregoreo as its own process, both fed the same scrapes over HTTP:

```sh
uv run python -m bench stack --preset quick   # about 13 minutes
uv run python -m bench stack --preset full    # about 1 h 40 min
uv run python -m bench stack-report bench/results/stack-<run>
```

It reports the whole stack (CPU, RSS, disk, detection latency) first, and
storage alone and alerting alone as a breakdown, in `STACK.md` (ADR 0014).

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
- **Every decoder fuzzed.** Each decoder of bytes from disk has a
  Hypothesis test: any bytes, damaged or random, give either exactly what
  was written (it re-encodes to the same bytes) or `WalCorrupted`, never
  another exception. The first run found two real bugs.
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
  bytes on disk.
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

## Development

Requires Python 3.13 and [uv](https://docs.astral.sh/uv/).

```sh
uv run pytest
uv run ruff check
uv run ruff format
```

CI runs the tests, the linter and a formatting check on every push to `master` and on pull requests; the tests run
on Linux and macOS, which make writes durable differently (`fdatasync` and
`F_FULLFSYNC`).
