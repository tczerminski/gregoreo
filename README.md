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
[![mypy: strict, 0 errors, enforced](https://img.shields.io/badge/mypy-strict%2C%200%20errors%2C%20enforced-brightgreen)](docs/adr/0068-types-are-checked-at-the-strictest-level.md)
[![tested like SQLite](https://img.shields.io/badge/tested%20like-SQLite-0f80cc)](#how-it-is-tested)
[![Python 3.14](https://img.shields.io/badge/python-3.14-3776ab)](pyproject.toml)
[![runtime dependencies: 0](https://img.shields.io/badge/runtime%20dependencies-0-brightgreen)](pyproject.toml)
[![Ruff](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ruff/main/assets/badge/v2.json)](https://github.com/astral-sh/ruff)

**Alerting you can replay and explain, to people and to agents.**

A typical monitoring stack is assembled from independent parts: a database
for metrics, a rule engine that queries it, and a chain that routes,
groups, silences and pages, often split between a router and a paging
service from another vendor, each with its own rules. Each part keeps its
own state, its own log and its own retention. That costs money and moving
parts, and the failures live at the seams: an alert lost between two parts
is in neither part's log. Finding out why something did or didn't fire
means reading several systems, often owned by different people and
different companies, and waiting on their answers; a week later the data
and the rules have changed, and no one can say.

gregoreo is a time-series database in Python that puts the whole chain in
one system with one log: it runs the checks inside the write path. Every
check is a materialized view over the stream of samples, updated the
moment a sample arrives: no timer, no polling. Every decision is recorded
with the sample that caused it, the version of the check and its position
in the log; when and to whom it was delivered is a fact in the log.
Replaying the log rebuilds every decision exactly, and an audit log
derived from it keeps each one past retention. Each decision a sample
causes is recorded in the log itself too, in that sample's record ([ADR
0049](docs/adr/0049-decisions-are-facts-in-the-wal.md)).

> An alert is a materialized view over metrics, so let the database compute it.

That history is what makes an alert explainable, in one place. "Why did
this fire?" or "why did nobody get paged?" is one command, `gregoreo
explain`, or one page in the shard explorer, and the answer is facts to
cite, not a guess. The `query` process answers it from its own
read-optimized structures in memory, built from the log and checked
against a fresh read of it: an answer is a lookup, not a scan of the
history. Building them is the cost, paid once at start, and it grows with
the history. The shard explorer shows the chain end to end on one page: the
samples, the check's decision with its position in the log, the group and
the delivery. Each tool in a typical
stack shows only its own part, and none shows what never left it, such as
a decision that was never delivered. The same history is built to be read
by agents: an agent with no evidence makes one up, so a support bot or an
on-call agent gets the same facts, through a planned MCP server, and
operates the system later.

**One log, open to extension.** Everything gregoreo knows is a fact in
that log, so a new part of the monitoring chain is a plugin that reads it,
not another system to integrate. This is mostly planned: output adapters
(notification adapters, cold storage) as optional parts named in config
([ADR 0032](docs/adr/0032-serve-and-query-are-separate-processes.md)),
process plugins over the log and the audit
([ADR 0019](docs/adr/0019-retention-wal-truth-within-retention-history-to-plugins.md)),
and sandboxed plugins at a check's decision points. Each one reads the same
versioned facts, and its work is explained by the same history.

The name comes from the Greek γρηγορέω, "to keep watch". This is an
experiment and a showcase, not a product: the goal is to measure the idea
honestly and to name the places where it breaks.

## Two versions: Python for people, Rust for production

This repository is the Python version: the reference model and the
oracle. It is the best-tested and best-commented version, deliberately not
optimized, and not meant for production use
([ADR 0022](docs/adr/0022-python-prototype-correctness-first-rust-later.md)).
The production version is planned in Rust: data-oriented, fast, and tested
against the Python version as its oracle
([ADR 0036](docs/adr/0036-target-language-rust.md)). So the numbers below
are only the ones that carry over to Rust: bytes, I/O, counts of outcomes,
scaling. Latency, CPU and memory against other engines come back with the
Rust version; in this one they would measure the interpreter, not the
design ([ADR 0046](docs/adr/0046-measure-what-transfers.md)).

## Proof in numbers

Measured, not estimated. Each row links its report; the reports carry the
machine, the caveats and every configuration.

| What | gregoreo | Compared with | Source |
|---|---|---|---|
| Anomalies alerted, 10,000 series, 100 checks | 466 of 466 | vmalert every 60 s: 305 of 466 | [STACK.md at `b8cd80e`](https://github.com/tczerminski/gregoreo/blob/b1f7113/docs/bench/stack/STACK.md) |
| Anomalies shorter than 60 s that never fire | 0 of 120 (all anomalies) | a poller every 60 s: 91% | [push vs poll at `b8cd80e`](https://github.com/tczerminski/gregoreo/blob/b1f7113/docs/bench/push-poll/SUMMARY.md) |
| WAL syncs per scrape of N samples (up to 64 KiB) | 1: one record per batch | one per sample: N | [ADR 0013](docs/adr/0013-group-commit-one-record-per-batch.md) |
| Bytes read at a start with 40 closed segments | 2.2 MB, flat from 4 to 40 closed segments | the full read before: 84.6 MB | [ADR 0042](docs/adr/0042-local-recovery.md#measurements), [raw runs](docs/bench/recovery/2026-12-13.txt), 2026-12-13 |
| Bytes per sample, real node_exporter data, 8 MiB segments | 1.135 in a `.col` | 25.11 in the WAL | [ADR 0040](docs/adr/0040-compacted-segments.md#measurements), 2026-12-12 |
| Bytes per sample on the same samples as VictoriaMetrics, real node_exporter data, segments sized for one full block per series | 1.050 (15 s scrape), 0.947 (1 s) in a `.col`, every bit given back | VictoriaMetrics: 0.459, 0.407, with 1.62% and 1.50% of all values given back changed outside the shifted series | [ADR 0041](docs/adr/0041-codec-corpus.md#measurements), [raw reports](docs/bench/codec-corpus/2026-12-13/), 2026-12-13 |

What the numbers say, plainly:

- **One sync per scrape, not per sample.** A scrape is one WAL record and
  one sync (group commit), up to 64 KiB a record, so syncs follow scrapes,
  not samples.
- **A start reads the hot tail only.** Bytes read stay flat as closed
  history grows, so start time and memory don't grow with the TTL.
- **It stores more bytes, losslessly.** On the same samples, a `.col`
  takes about 2.3 times VictoriaMetrics' storage. VictoriaMetrics gave
  1.5 to 1.6% of all the values back changed (at most one part in 10^12), so
  this compares lossless with lossy storage. Why its codec is smaller is
  not measured yet: splitting timestamp bytes from value bytes on each
  side would tell
  ([ADR 0041](docs/adr/0041-codec-corpus.md#measurements)).
- **The anomaly counts are from `b8cd80e`.** CI on master regenerates the
  reports, so the rows above link the run they quote; the
  [latest report](docs/bench/stack/STACK.md) may differ.

## Why write-path alerting

A poller looks at the data every T seconds. Two things follow from that,
and neither is fixed by tuning:

- **It misses what happens between looks.** An anomaly shorter than the
  interval fires only if a tick lands inside it. In the push vs poll run, a
  poller every 60 s never fired for 91% of anomalies shorter than 60 s;
  checks in the write path see every sample, and missed none
  ([report](docs/bench/push-poll/SUMMARY.md)).
- **It can't say why.** A poller's decision is a query over data that has
  since changed. gregoreo records each decision with the sample that
  caused it, in an audit log derived from the log, so "why did it fire, or
  not fire?" is answered by reading a record, not by re-running a query
  ([ADR 0001](docs/adr/0001-wal-is-the-source-of-truth.md),
  [ADR 0031](docs/adr/0031-audit-log.md)).

## Quick start

Requires Linux, Python 3.14 and [uv](https://docs.astral.sh/uv/): gregoreo
supports Linux only ([ADR 0052](docs/adr/0052-linux-only.md)). Keep the data directory on
ext4 ([ADR 0058](docs/adr/0058-ext4-is-the-recommended-filesystem.md)),
recommended for gregoreo's write pattern: many small synced appends and no
parallel writes. Nothing checks it. On macOS or
any other system, `python -m gregoreo` refuses to start, with one line naming
the command that runs it in containers; with [Docker](https://docs.docker.com/get-docker/),
define the check as said below and replace the last two lines with

```sh
docker compose up
```

It runs `ingest`, `gateway`, `query` and `deliver`, a container each
([ADR 0081](docs/adr/0081-compose-runs-a-container-per-process.md)). `ingest` reads `config`,
so make it first, as below: where it is missing, compose makes an empty one, and `ingest`
runs with the defaults and does not say so. They keep their data in volumes, which outlive the containers. `deliver`'s journal is there too:
`docker compose exec deliver cat /journal/journal.jsonl`. A command that the sections
below run on `--data data` runs there as
`docker compose run --rm --no-deps query explain cpu_high --data /data`.
How to run the tests in a container, and which suites need CI:
[docs/development.md](docs/development.md).

```sh
git clone https://github.com/tczerminski/gregoreo.git && cd gregoreo
mkdir -p config data run
cat > config/shard.json <<'JSON'
{
  "retention": "15d"
}
JSON
cat > cpu_high.py <<'PY'
import sys

from gregoreo.facts.domain.bundle import Bundle
from gregoreo.facts.domain.checks import Check, canonical
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest import open_store
from gregoreo.ingest.application.config import load_config

config, data = sys.argv[1:]
check = Check("cpu_high", {"__name__": "cpu"}, 0.9)
report = Bundle.Report(Bundle.FactKind.CHECK_DEFINED, 0, canonical(check))
with DiskMedium(data, base_of) as medium, open_store(medium, load_config(config)) as store:
    print(store.report_bundle(Bundle(store.log_id, 0, (report,))))
PY
uv run python - config data < cpu_high.py   # before ingest runs: prints the definition's LSN
uv run python -m gregoreo ingest --config config --data data --socket run/port
uv run python -m gregoreo gateway --socket run/port   # in a second terminal
```

`ingest` writes the log and runs the checks that the log defines, each from its definition on. A
check is no file of `config`, and a start defines none
([ADR 0089](docs/adr/0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md)):
definitions come from a client of the ingest port. No command of gregoreo sends one yet (planned:
`gregoreo checks define`), so `cpu_high.py` above opens the log itself, which it can only while no
`ingest` runs. With Docker it is, before the `up`,
`docker compose run --rm -T --entrypoint python ingest - /config /data < cpu_high.py`.

`ingest` listens on the Unix socket `run/port` only.
`gateway` takes the HTTP of the senders and prints
`gregoreo listening on 127.0.0.1:8428`. In a third terminal, send one sample above the
threshold and ask for the status:

```sh
curl --data-binary "cpu{host=\"a\"} 0.95 $(date +%s)000" http://127.0.0.1:8428/api/v1/import/prometheus
curl http://127.0.0.1:8428/status
```

The check fired. The sample is in the log, and the decision in `data/audit.log` with that
sample. `ingest` sends nothing itself: the notification is *owed* until `deliver` reports
through the port that it went out. Under `docker compose up` it runs already, so `count` is 0
and there is nothing more to start. Here it does not run yet. `/status` says so, with 200 at
first, and with 503 and `"degraded"` once the oldest one has waited for 60 seconds:

```json
{
  "status": "ok",
  "problems": [],
  "owed": {
    "count": 1,
    "oldest_lsn": 401,
    "waited_seconds": 4
  }
}
```

In a fourth terminal, start `deliver`. It writes the notification to a journal on the host
([its README](gregoreo/deliver/README.md)) and reports it, and `/status` is 200 with a `count` of
0:

```sh
uv run python -m gregoreo deliver --data data --journal journal.jsonl --socket run/port
```

To feed it real metrics, point Prometheus at it with remote write:

```yaml
remote_write:
  - url: http://127.0.0.1:8428/api/v1/write
```

or vmagent with
`-remoteWrite.url=http://127.0.0.1:8428/api/v1/write -remoteWrite.queues=1`
(one queue keeps each series in time order;
[why](docs/features.md#pointing-prometheus-and-vmagent-at-gregoreo)).
Configuration, exit codes, `verify` and the library API:
[docs/features.md](docs/features.md#operating-it).

## Explain an alert

The quick start's check fired. Ask why, from
the audit, read-only, with `ingest` still running or not:

```sh
uv run python -m gregoreo explain cpu_high --data data
```

```
check cpu_high (live), audit read to LSN 524
e3b0c44298fc1c14  {}  opened at LSN 401 by sample, open
```

Each line is an alert (an *episode*): its group's key, its group, what
opened it. Explain one. The rule that decided it comes from the log too, so no
config is given, and it is still told after the check was changed or removed
([ADR 0085](docs/adr/0085-a-checks-definition-is-a-fact.md)):

```sh
uv run python -m gregoreo explain cpu_high --data data --group e3b0c44298fc1c14
```

```
alert cpu_high{}, opened at LSN 401, open
identity    cpu_high@8b615c7d2c33f3ed
group key   e3b0c44298fc1c14
audit       read to LSN 524
opened      LSN 401, data time 2026-12-27T20:16:13.000Z, by sample cpu{host="a"} = 0.95
            under cpu_high@8b615c7d2c33f3ed: {"type": "threshold", "semantics": 1, "name": "cpu_high", "matcher": {"__name__": "cpu"}, "threshold": 0.9, "debounce": null, "resolve_debounce": null, "max_gap": null}
closed      not yet
definition
  cpu_high@8b615c7d2c33f3ed  {"type": "threshold", "semantics": 1, "name": "cpu_high", "matcher": {"__name__": "cpu"}, "threshold": 0.9, "debounce": null, "resolve_debounce": null, "max_gap": null}
facts
  LSN 401  transition (cause)  data time 2026-12-27T20:16:13.000Z  identity="cpu_high@8b615c7d2c33f3ed" from="ok" to="firing" cause="sample" inputs=[{"labels": {"__name__": "cpu", "host": "a"}, "value": 0.95, "timestamp": 1798402573000}] drop=null
deliveries
  LSN 524  wall time 2026-12-27T20:16:17.804Z  journal via journal to journal.jsonl for the decision at LSN 401 (firing)
pending     recorded from the next release
```

Every line is a fact from the audit, with its LSN, or a claim derived
from one that names it: while a delivery problem is open, a `blocked` line says
which decisions wait and names the fact that opened the problem.
`--json` prints the same answer as JSON. The same answers, live in a
browser, as a status board: the shard's open problems first, with how
many notifications are owed, each check's state and history, and per alert
whether it was sent or not sent, why it fired, who knows, a chart of the
series that decided, and the series phase machine sample by sample:

```sh
uv run python -m gregoreo query --data data   # http://127.0.0.1:9091
```

<!-- SCREENSHOT: the shard explorer's alert page for cpu_high, to be added -->

The page, the API (`/api/shard`, `/api/alerts/…`) and `explain` show one
answer, built once from the facts, which is the shape a planned MCP server
will give agents ([ADR 0045](docs/adr/0045-query-process-and-explain.md);
[docs/features.md](docs/features.md#the-shard-explorer-query-and-explain)).

### Four processes on one host

`gateway` takes samples and reports them to `ingest`, which writes; `query`
answers and `deliver` hands notifications on, over the same data directory. The
two readers open it read-only, without a lock, beside `ingest`.

`deliver` appends one JSON line per notification owed (an alert's transition or a check's
removal) to `journal.jsonl` and reports it to `ingest` through the port. Started again, it goes on
from the oldest that nobody was told of
([gregoreo/deliver/README.md](gregoreo/deliver/README.md)). The end-to-end
path, held by the `-m process` tests: a sample enters the `gateway` by remote
write, its check decides in the write path, `query` shows the alert with
the LSN it opened at, `deliver`'s journal holds the notification with
that same LSN, and `ingest` owes it no more.

## Architecture

One repository, several processes, each with its own job and its own SLA
([ADR 0032](docs/adr/0032-serve-and-query-are-separate-processes.md)). One
WAL is the source of truth; everything else is derived from it and can be
rebuilt.

| Role | Does | Today |
|---|---|---|
| `ingest` | writes, runs the checks; the only WAL writer, recording the events other processes report | a command (it sends no notification) |
| `gateway` | takes HTTP from the senders and reports their samples to `ingest` through its port | a command, the only HTTP way in ([ADR 0080](docs/adr/0080-the-gateway.md)) |
| `verify` | reads every retained segment and checks it, read-only, beside `ingest` | a command |
| `compact` | rewrites closed segments as `.col` | runs in a child of `ingest`; its own process is planned |
| `query` | the shard explorer: explains alerts from the audit, with charts, as a page, an API and a live stream; later dashboards and the Prometheus query API, from its own read-optimized indexes | a command, read-only beside `ingest` ([ADR 0045](docs/adr/0045-query-process-and-explain.md)); PromQL planned |
| `downsample` | reads closed `.col`, writes derived tiers (5 min, 1 h) that `query` reads | planned ([ADR 0019](docs/adr/0019-retention-wal-truth-within-retention-history-to-plugins.md#amendment-2026-12-13-downsampling-is-derived-data-on-the-read-side)) |
| `audit` | copies the WAL's events (no samples) into hash-linked audit chunks | `ingest` writes `audit.log` today; its own process is planned ([ADR 0031](docs/adr/0031-audit-log.md#amendment-2026-12-13-every-event-goes-into-the-wal-the-audit-is-built-by-its-own-process-planned)) |
| `deliver` | sends notifications, routing, later schedules, escalations, acknowledgements; reports wall-clock ticks as facts; the wall clock decides only which facts are written, never inside a check | a command, read-only beside `ingest`: follows the audit and journals each notification on the host ([ADR 0065](docs/adr/0065-one-directory-per-process.md)), and reports it to `ingest` ([ADR 0083](docs/adr/0083-deliver-goes-on-from-what-is-owed.md)); notification adapters to other hosts planned ([ADR 0032](docs/adr/0032-serve-and-query-are-separate-processes.md#amendment-2026-12-13-ingest-is-the-single-writer-and-the-other-processes-report-events-to-it-planned)) |

The split goes down to the data structures: the planned writer holds only
what deciding a sample needs (series and check state; the hot tail of the
WAL stays on disk), and the read side builds its own indexes from the WAL, the `.col`
files and cold storage
([ADR 0032, amendment of 2026-12-13](docs/adr/0032-serve-and-query-are-separate-processes.md#amendment-2026-12-13-serve-is-now-ingest-and-the-split-goes-down-to-the-data-structures)).
A heavy dashboard query can never delay an alert. A dashed border is
planned; each process in detail, as an event storm:
[docs/event-storming.md](docs/event-storming.md). In the code, one package
per process, each with its own README
([ADR 0065](docs/adr/0065-one-directory-per-process.md)):
[facts](gregoreo/facts/README.md) (the language they share),
[ingest](gregoreo/ingest/README.md), [query](gregoreo/query/README.md),
[compact](gregoreo/compact/README.md), [deliver](gregoreo/deliver/README.md),
[gateway](gregoreo/gateway/README.md) and the read-only tool
[verify](gregoreo/verify/README.md).

```mermaid
flowchart LR
  scrapers([Prometheus / vmagent]):::actor -->|remote write| gateway[gateway]:::command
  gateway -->|frames, on a Unix socket| append[append_batch]:::command
  subgraph ingest [ingest: writes + alerting, strict SLA]
    append --> wal[WAL: segments + catalog]:::aggregate
    wal --> checks{{"checks judge every sample in the write path"}}:::policy
    checks --> decisions[AlertTransition]:::event
    decisions --> owed[Owed: decided, not reported delivered]:::aggregate
    decisions --> auditlog["audit.log: written by ingest today, its own audit process planned"]:::aggregate
    wal --> retention{{"retention: TTL, disk limit, series drops"}}:::policy
    wal --> compaction{{"compact closed segments to .col: a child process today, its own compact process planned"}}:::policy
  end
  auditlog -->|read-only, no lock| deliver[deliver: hands on what is owed]:::command
  deliver --> journal[journal on the host]:::aggregate
  deliver -.->|Delivered, through the port| append
  deliver -.-> receiver([pager, chat, webhook]):::actor
  verify[verify: reads every segment, read-only]:::command -.-> wal
  subgraph downsample [downsample: planned process]
    ds{{"aggregate closed .col into tiers"}}:::planned --> tiers[derived tiers]:::planned
  end
  wal -.->|closed .col| ds
  subgraph query [query: the shard explorer, later dashboards + API, looser SLA]
    view[ShardView: the audit folded]:::read --> evidence[evidence: why each alert]:::read
    series[SeriesCache: the WAL's series, for charts]:::read --> evidence
    reader[segment reader]:::planned --> promql[PromQL engine]:::planned
    mcp[MCP: explain an alert]:::planned
  end
  auditlog -->|read-only, no lock| view
  wal -->|read-only, no lock| series
  wal -.->|read-only| reader
  tiers -.-> promql
  cold[(cold storage)]:::planned -.-> reader
  evidence --> page([operator: page, API, gregoreo explain]):::actor
  evidence -.-> mcp
  promql --> grafana([Grafana]):::actor
  mcp --> agent([AI agent]):::actor
  classDef event fill:#ff9f43,stroke:#b35900,color:#000
  classDef command fill:#54a0ff,stroke:#1e5fa8,color:#000
  classDef policy fill:#c8a2ff,stroke:#6a3fb0,color:#000
  classDef aggregate fill:#feca57,stroke:#a07800,color:#000
  classDef read fill:#7bed9f,stroke:#2e8b57,color:#000
  classDef actor fill:#fff7c2,stroke:#a09000,color:#000
  classDef planned fill:#ffffff,stroke:#666,stroke-dasharray:5 5,color:#000
```

## What it does today

Each line in detail in [docs/features.md](docs/features.md).

- **WAL with group commit**: CRC-checked records, synced before an
  acknowledgement; one record and one sync per batch
  ([ADR 0003](docs/adr/0003-sync-every-record-and-torn-tail-recovery.md),
  [0013](docs/adr/0013-group-commit-one-record-per-batch.md)).
- **Remote write ingestion** from Prometheus and vmagent, decoded by hand
  with the standard library, plus the Prometheus text format, in a process of
  its own, the `gateway` ([ADR 0033](docs/adr/0033-remote-write-ingestion.md),
  [0080](docs/adr/0080-the-gateway.md)).
- **The ingest port**, the only way into `ingest`: a stream of samples over a Unix domain
  socket, by series id after the first time, acknowledged once durable
  ([protocol](gregoreo/facts/docs/port.md),
  [ADR 0079](docs/adr/0079-the-ingest-port-is-a-stream-of-facts.md)).
- **One check type, threshold with debounce** (`"type": "threshold"`):
  `debounce` and `resolve_debounce`, each a count of samples per series or
  a duration in data time, never the wall clock
  ([ADR 0043](docs/adr/0043-one-check-type.md),
  [0005](docs/adr/0005-data-time-in-checks.md),
  [gregoreo/facts/docs/checks.md](gregoreo/facts/docs/checks.md)). Rates, aggregation across series and
  absence are planned as a check language
  ([ADR 0044](docs/adr/0044-the-check-language-and-the-config-compiler.md)).
- **Scraping clusters**: two or more scrapers of the same targets, one leader
  per cluster, failover in data time
  ([ADR 0034](docs/adr/0034-ha-pairs-a-leader-per-cluster.md),
  [0073](docs/adr/0073-scraping-clusters-not-ha-pairs.md)).
- **Audit log**: every decision with the sample that caused it, never
  deleted ([ADR 0031](docs/adr/0031-audit-log.md)).
- **Retention**: a TTL per shard, a disk limit, series drops, each
  deletion a fact first ([ADR 0029](docs/adr/0029-retention-ttl-per-tenant.md),
  [0030](docs/adr/0030-dropping-series.md)).
- **Segment compaction** to a lossless columnar `.col`
  ([ADR 0040](docs/adr/0040-compacted-segments.md)).
- **Local recovery**: a start reads only the hot tail, so start time and
  memory don't grow with the TTL ([ADR 0042](docs/adr/0042-local-recovery.md)).
- **`verify`**: the full read a start skips, read-only, beside `ingest`
  ([ADR 0042](docs/adr/0042-local-recovery.md)).
- **Problems as facts**: a quarantined check or a failing delivery shows
  in `GET /status`, and so does an alert that nobody delivers
  ([ADR 0038](docs/adr/0038-problems-are-facts.md)); `query`'s status page says both
  ([ADR 0084](docs/adr/0084-query-judges-what-is-owed-by-its-own-watch.md)).
- **Explain an alert**: `gregoreo explain` in a terminal, and `gregoreo
  query`'s page, API and live stream, read-only beside `ingest`: every
  alert with the facts that decided it and a chart of its series
  ([ADR 0045](docs/adr/0045-query-process-and-explain.md)).

## How it is tested

The WAL is the source of truth, so a bug in it loses acknowledged samples
or alert history for good. gregoreo is tested the way
[SQLite is](https://www.sqlite.org/testing.html)
([ADR 0024](docs/adr/0024-tested-like-sqlite.md)):

- 100% branch coverage, enforced, and reached without the fuzzer;
- crash sweeps: a failure at every write, and a power cut at every system
  call against a model page cache; real processes killed with `kill -9`,
  and run over LazyFS;
- every decoder of disk or network bytes fuzzed;
- refusal tests: each check recovery makes refuses a damaged log and
  leaves its files byte for byte as they were;
- mutants: a sync left out on purpose must be caught by the crash sweeps
  ([ADR 0039](docs/adr/0039-the-disk-medium.md));
- equivalence state machines: a restart from a snapshot equals a replay of
  the whole log, and a local start equals a full read;
- time-lapses over simulated weeks of compaction and retention;
- real Prometheus and vmagent in containers, checked against what they
  scraped;
- types checked by mypy at its strictest, over the code, the tests and the
  benchmarks, with every warning an error and no `assert` in the code
  ([ADR 0068](docs/adr/0068-types-are-checked-at-the-strictest-level.md)).

Details and how to run each suite: [docs/development.md](docs/development.md#how-it-is-tested).

## Benchmarks

The benchmarks run in CI on every change to master
([`bench.yml`](.github/workflows/bench.yml),
[ADR 0016](docs/adr/0016-benchmarks-in-ci-charts-in-the-readme.md)) and
keep their full reports for tracking:
[push vs poll](docs/bench/push-poll/SUMMARY.md),
[gregoreo vs VictoriaMetrics + vmalert](docs/bench/stack/STACK.md). Their
timings are Python's and stay internal; the README shows only what
transfers ([ADR 0046](docs/adr/0046-measure-what-transfers.md)). How to
run them: [docs/development.md](docs/development.md#running-the-benchmarks).
Compacted storage against VictoriaMetrics on the same real samples (bytes
per sample, from committed node_exporter corpora):
[ADR 0041](docs/adr/0041-codec-corpus.md#measurements).

![Anomalies a poller never fires for](docs/bench/push-poll/charts/missed.svg)

## Further reading

- [docs/features.md](docs/features.md): what each part does, at the edges,
  and how to run it.
- [docs/adr](docs/adr/README.md): why gregoreo is shaped this way, one
  record per decision, with the options not taken.
- [docs/glossary.md](docs/glossary.md): gregoreo's ubiquitous language.
- [docs/gotchas.md](docs/gotchas.md): behaviour that is deliberate but
  likely to surprise you.
- [docs/event-storming.md](docs/event-storming.md): the domain model, one
  diagram per process.
- [docs/development.md](docs/development.md): tests, benchmarks, CI.
