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

gregoreo stores metrics and evaluates alert rules on them. The rules, called checks, run inside the
write path: a sample is judged when it is written, and no timer polls the database.

A usual monitoring stack has a database, a rule engine that queries it, and one or more services that
route and send the pages. Each keeps its own state, its own log and its own retention. An alert that is
lost between two of them is in neither log. To find out why something fired, or why nobody was paged,
somebody reads several systems, and a week later the data and the rules have changed.

gregoreo keeps all of it in one log, the WAL (write-ahead log). A sample is a fact in it. So are the
definition of each check, each decision with the sample that caused it, and each delivery. A fact has a
position in the log, its LSN (log sequence number), and is cited by it. From that log gregoreo can
tell why an alert fired, under which rule, and who was told, also after the rule was changed or removed.
`gregoreo explain` prints it in a terminal and a web page shows it. An MCP server that gives the
same answers to AI agents is planned.

The name comes from the Greek γρηγορέω, "to keep watch". This is an experiment, and no product: it is to
measure the idea honestly and to name the places where it breaks.

## Quick start

gregoreo runs on Linux only ([ADR 0052](docs/adr/0052-linux-only.md)). It needs Python 3.14 and
[uv](https://docs.astral.sh/uv/). On macOS or any other system, use Docker: the steps are the same, and
the commands are in [With Docker](#with-docker).

### Start it and define a check

```sh
git clone https://github.com/tczerminski/gregoreo.git && cd gregoreo
mkdir -p config checks data run
cat > config/shard.json <<'JSON'
{
  "retention": "15d"
}
JSON
cat > checks/cpu_high.json <<'JSON'
{
  "type": "threshold",
  "name": "cpu_high",
  "matcher": {
    "__name__": "cpu"
  },
  "threshold": 0.9
}
JSON
uv run python -m gregoreo ingest --config config --data data --socket run/port
```

`ingest` writes the log in `data` and runs the checks. It listens on a Unix socket, `run/port`, and on
nothing else. In a second terminal, start the `gateway`, which takes samples over HTTP and passes them
on through that socket:

```sh
uv run python -m gregoreo gateway --socket run/port
```

No check runs yet. `ingest` does not read the file in `checks`: a check is defined with a command, while
`ingest` runs. In a third terminal:

```sh
uv run python -m gregoreo checks define checks/cpu_high.json --data data --socket run/port
```

```
defined cpu_high@8b615c7d2c33f3ed at LSN 198
```

The definition is a fact in the log at LSN 198. The hex digits are the check's version, a hash of its
definition. Restarted, `ingest` runs the check from the log.

### Open an alert

Send one sample above the threshold, then ask for the status:

```sh
curl --data-binary "cpu{host=\"a\"} 0.95 $(date +%s)000" http://127.0.0.1:8428/api/v1/import/prometheus
curl http://127.0.0.1:8428/status
```

```json
{
  "status": "ok",
  "problems": [],
  "owed": {
    "count": 1,
    "oldest_lsn": 401,
    "waited_seconds": 3
  }
}
```

(The answer comes in one line.) The alert opened at LSN 401, and one notification is owed: nobody was
told of it yet. If that lasts for 60 seconds, `/status` answers 503 and `"degraded"`. `ingest` sends
nothing itself. That is the job of `deliver`, which you start in a fourth terminal:

```sh
uv run python -m gregoreo deliver --data data --journal journal.jsonl --socket run/port
```

It writes the notification to the file `journal.jsonl`, one JSON line each, and reports it to `ingest`.
`/status` then has a `count` of 0. Senders to chat or pager services are planned.

### Ask why it fired

```sh
uv run python -m gregoreo explain cpu_high --data data
```

```
check cpu_high (live), audit read to LSN 524
e3b0c44298fc1c14  {}  opened at LSN 401 by sample, open
```

Each line is one alert, and begins with the key of its group. Ask for that one:

```sh
uv run python -m gregoreo explain cpu_high --data data --group e3b0c44298fc1c14
```

```
alert cpu_high{}, opened at LSN 401, open
identity    cpu_high@8b615c7d2c33f3ed
group key   e3b0c44298fc1c14
audit       read to LSN 524
opened      LSN 401, data time 2026-12-28T05:02:32.000Z, by sample cpu{host="a"} = 0.95
            under cpu_high@8b615c7d2c33f3ed: {"type": "threshold", "semantics": 1, "name": "cpu_high", "matcher": {"__name__": "cpu"}, "threshold": 0.9, "debounce": null, "resolve_debounce": null, "max_gap": null}
closed      not yet
definition
  cpu_high@8b615c7d2c33f3ed  {"type": "threshold", "semantics": 1, "name": "cpu_high", "matcher": {"__name__": "cpu"}, "threshold": 0.9, "debounce": null, "resolve_debounce": null, "max_gap": null}
facts
  LSN 401  transition (cause)  data time 2026-12-28T05:02:32.000Z  identity="cpu_high@8b615c7d2c33f3ed" from="ok" to="firing" cause="sample" inputs=[{"labels": {"__name__": "cpu", "host": "a"}, "value": 0.95, "timestamp": 1798434152000}] drop=null
deliveries
  LSN 524  wall time 2026-12-28T05:02:38.683Z  journal via journal to journal.jsonl for the decision at LSN 401 (firing)
pending     recorded from the next release
```

The answer names the sample, the rule that judged it and the delivery, each with its LSN. `explain` only
reads files, so it works with `ingest` stopped too. `--json` prints the answer as JSON.

The same in a browser, live, with a chart of the series that decided:

```sh
uv run python -m gregoreo query --data data   # http://127.0.0.1:9091
```

### Change the check while it runs

Nothing is restarted for this. Set `"threshold"` to 0.8 in `checks/cpu_high.json` and define the check
again:

```sh
uv run python -m gregoreo checks define checks/cpu_high.json --data data --socket run/port
```

```
redefined cpu_high@f315d0163eb974bd at LSN 662, in place of cpu_high@8b615c7d2c33f3ed
```

The new definition closed the alert that the old one had opened. In `journal.jsonl` that is a line
`check_removed`, as for a check that is removed: a version of it ended. Ask again with
`explain cpu_high --data data`:

```
check cpu_high (live), audit read to LSN 826
e3b0c44298fc1c14  {}  opened at LSN 401 by sample, closed at LSN 662 by defined check
```

Now send the sample once more, with the first `curl` above. The new definition judges it and opens an
alert of its own:

```
check cpu_high (live), audit read to LSN 1071
e3b0c44298fc1c14  {}  opened at LSN 948 by sample, open
e3b0c44298fc1c14  {}  opened at LSN 401 by sample, closed at LSN 662 by defined check
```

`checks list` shows what is in force, and `checks remove` ends a check and closes its alerts:

```sh
uv run python -m gregoreo checks list --data data
uv run python -m gregoreo checks remove cpu_high --data data --socket run/port
```

```
cpu_high@f315d0163eb974bd at LSN 662
removed cpu_high@f315d0163eb974bd at LSN 1209
```

### With Docker

Make the directories and the two files as above, then:

```sh
docker compose up
```

This starts `ingest`, `gateway`, `query` and `deliver`, a container each. The `gateway` answers on port 8428
and the web page is on 9091, so both `curl` commands work as they are. `deliver` runs from the
start, so `/status` soon says that nothing is owed. The other commands are, in a second terminal:

```sh
docker compose run --rm define define /checks/cpu_high.json
docker compose run --rm define list
docker compose run --rm define remove cpu_high
docker compose run --rm --no-deps query explain cpu_high --data /data
docker compose exec deliver cat /journal/journal.jsonl
```

`define` may print the build of the image first: compose looks each time whether the tree has changed.

The log and the journal are in volumes, which outlive the containers. If `config` is missing, compose makes
an empty directory, and `ingest` runs with its defaults.

### Feed it real metrics

Point Prometheus at the `gateway` with remote write:

```yaml
remote_write:
  - url: http://127.0.0.1:8428/api/v1/write
```

or vmagent, with one queue, which keeps each series in time order
([why](docs/features.md#pointing-prometheus-and-vmagent-at-gregoreo)):

```
-remoteWrite.url=http://127.0.0.1:8428/api/v1/write -remoteWrite.queues=1
```

Put the data directory on ext4
([ADR 0058](docs/adr/0058-ext4-is-the-recommended-filesystem.md)); nothing checks it. All options, exit
codes and the library API are in [docs/features.md](docs/features.md#operating-it).

## What a check judges

A check compares each sample of the series it selects with a threshold. It can wait before it opens an
alert, and before it closes one: for a number of samples, or for a time (a debounce). That time is
read from the samples and never from the clock of the machine, so a replay of the log decides the same
([ADR 0005](docs/adr/0005-data-time-in-checks.md)).

A check judges only samples written after its definition
([ADR 0089](docs/adr/0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md)). This
has consequences that you will meet:

- If a series is over the threshold already, the alert opens at its next sample, or after the whole
  debounce. A series that has stopped opens nothing.
- A changed check is a new check. The definition closes the open alert, and a new one opens at the next
  sample over the new threshold. With a debounce of ten minutes there are ten minutes without an
  alert, and then a second page.
- A definition is refused if somebody else changed the same check meanwhile. The command says so and
  changes nothing.

There are limits to know:

- One sample can open the alerts of about 640 checks, with names of 10 bytes. At more, the sample is
  refused, and so is each later one of its series until fewer checks open
  ([why](gregoreo/ingest/docs/gotchas.md#many-checks-that-open-at-one-sample-can-refuse-every-sample-of-its-series)).
- `ingest` has one thread, and a new check is told of every series it takes before the next sample goes in.
  One command may bring at most 1,000,000 pairs of a check and a series, and is refused with more: define
  fewer checks at once, or give a check a narrower matcher. On a shard of 100,000 series a large
  bundle can still need longer than the 10 seconds that the command waits. It then says that it does not
  know the outcome, and `checks list` tells it once `ingest` is done
  ([more](gregoreo/ingest/docs/gotchas.md#a-bundle-of-checks-that-take-every-series-holds-up-the-shard)).
- A release that changes how checks are evaluated does not run the checks of the release before. Let
  `deliver` empty what is owed before you upgrade, and define the checks again after it
  ([more](gregoreo/facts/docs/gotchas.md#a-release-that-bumps-evaluation_semantics-quarantines-every-check-until-a-client-defines-it-anew)).

There is one type of check, the threshold. Rates, aggregation across series and alerts on missing data are
planned as a check language
([ADR 0044](docs/adr/0044-the-check-language-and-the-config-compiler.md)). The form of a definition:
[docs/features.md](docs/features.md#checks-1).

## Why in the write path

A rule engine that polls looks at the data every T seconds. An anomaly shorter than T fires only if a
look falls inside it. In the benchmark, a poller every 60 seconds never fired for 91% of the anomalies
shorter than that. Checks in the write path see every sample, and missed none
([report](docs/bench/push-poll/SUMMARY.md)).

![Anomalies a poller never fires for](docs/bench/push-poll/charts/missed.svg)

A poller also cannot say later why it decided. Its decision was a query over data that has changed
since. gregoreo writes each decision into the record of the sample that caused it
([ADR 0049](docs/adr/0049-decisions-are-facts-in-the-wal.md)), and copies it to an audit log that is kept
after the samples are deleted ([ADR 0031](docs/adr/0031-audit-log.md)).

## Architecture

Each process has one job. `ingest` alone writes the log, and everything else is derived from it
and can be rebuilt ([ADR 0032](docs/adr/0032-serve-and-query-are-separate-processes.md)). The others read
its files without a lock, so a slow query or a hung receiver does not hold up an alert. What they
have to tell `ingest` goes through its port.

| Process | What it does | State |
|---|---|---|
| [`ingest`](gregoreo/ingest/README.md) | takes reports through its port, writes the log, runs the checks | runs |
| [`gateway`](gregoreo/gateway/README.md) | takes samples over HTTP and reports them to `ingest`; answers `/status` | runs |
| [`query`](gregoreo/query/README.md) | explains alerts: a page, an API, a live stream | runs; PromQL, dashboards and an MCP server are planned |
| [`deliver`](gregoreo/deliver/README.md) | hands notifications on and reports what went out | runs, and writes to a journal on its host; senders to other services, routing and escalation are planned |
| [`compact`](gregoreo/compact/README.md) | rewrites closed segments of the log as compressed columns, `.col` | runs in a child of `ingest`; a process of its own is planned |
| `audit` | copies the facts of the log, without samples, to a log that is never deleted | done by `ingest`; a process of its own is planned |
| `downsample` | makes coarser series for long ranges | planned |

Two tools belong to them. [`gregoreo checks`](gregoreo/define/README.md) defines, lists and removes checks: it
reads what is in force from the audit log and reports the change to `ingest`
([ADR 0090](docs/adr/0090-checks-are-defined-with-a-command.md)). [`verify`](gregoreo/verify/README.md) reads the
whole log and checks it, also while `ingest` runs.

In the diagram, a dashed border is planned.

```mermaid
flowchart LR
  scrapers([Prometheus / vmagent]):::actor -->|remote write| gateway[gateway]:::command
  person([a person]):::actor -->|define, remove| tool[gregoreo checks]:::command
  gateway -->|samples| port
  tool -->|a bundle of definitions and removals| port
  subgraph ingest [ingest: writes and alerting, one thread]
    port[ingest port, a Unix socket]:::command --> wal[WAL: segments + catalog]:::aggregate
    wal --> checks{{"checks judge every sample"}}:::policy
    checks --> decisions[AlertTransition]:::event
    decisions --> owed[Owed: decided, not reported delivered]:::aggregate
    decisions --> auditlog[audit.log]:::aggregate
    wal --> retention{{"retention: TTL, disk limit, series drops"}}:::policy
    wal --> compaction{{"compaction of closed segments to .col"}}:::policy
  end
  auditlog -->|what is in force| tool
  auditlog --> deliver[deliver: hands on what is owed]:::command
  deliver --> journal[journal on the host]:::aggregate
  deliver -->|deliveries| port
  deliver -.-> receiver([pager, chat, webhook]):::planned
  wal --> verify[verify: reads every segment]:::command
  subgraph query [query: read-only]
    view[ShardView: the audit folded]:::read --> evidence[evidence: why each alert]:::read
    series[SeriesCache: series for the charts]:::read --> evidence
    promql[PromQL engine]:::planned
    mcp[MCP: explain an alert]:::planned
  end
  auditlog --> view
  wal --> series
  wal -.-> downsample[downsample: coarser series]:::planned
  downsample -.-> promql
  wal -.-> promql
  evidence --> page([operator: page, API, gregoreo explain]):::actor
  evidence -.-> mcp
  promql -.-> grafana([Grafana]):::planned
  mcp -.-> agent([AI agent]):::planned
  classDef event fill:#ff9f43,stroke:#b35900,color:#000
  classDef command fill:#54a0ff,stroke:#1e5fa8,color:#000
  classDef policy fill:#c8a2ff,stroke:#6a3fb0,color:#000
  classDef aggregate fill:#feca57,stroke:#a07800,color:#000
  classDef read fill:#7bed9f,stroke:#2e8b57,color:#000
  classDef actor fill:#fff7c2,stroke:#a09000,color:#000
  classDef planned fill:#ffffff,stroke:#666,stroke-dasharray:5 5,color:#000
```

Each process in detail, as an event storm: [docs/event-storming.md](docs/event-storming.md). In the code each
has a package of its own, and they share only [facts](gregoreo/facts/README.md), the language and the
formats of the log ([ADR 0065](docs/adr/0065-one-directory-per-process.md)).

### The ingest port

There is one way into `ingest`: a Unix socket that takes a stream of reports. A client reports samples,
deliveries, or a bundle of checks to define and remove. `ingest` accepts a report and writes it as a fact,
or refuses it with a reason, and acknowledges only what is synced to disk. Samples are judged one by one.
A bundle passes as a whole or not at all, in one record. Reported again after a lost answer, nothing is
written twice.

The `gateway`, `deliver` and `gregoreo checks` are its clients. The
[page of the protocol](gregoreo/facts/docs/port.md) is enough to write another one in any language
([ADR 0079](docs/adr/0079-the-ingest-port-is-a-stream-of-facts.md),
[0088](docs/adr/0088-the-port-takes-bundles-and-no-fact-is-accepted-twice.md)).

## What it does today

[docs/features.md](docs/features.md) has each of these in detail.

- It takes Prometheus remote write and the Prometheus text format, from Prometheus and vmagent
  ([ADR 0033](docs/adr/0033-remote-write-ingestion.md), [0080](docs/adr/0080-the-gateway.md)).
- A request is acknowledged after it is synced, in one record and one sync up to 64 KiB
  ([ADR 0003](docs/adr/0003-sync-every-record-and-torn-tail-recovery.md),
  [0013](docs/adr/0013-group-commit-one-record-per-batch.md)).
- Checks are defined, changed and removed while it runs, and stay in force over a restart
  ([ADR 0085](docs/adr/0085-a-checks-definition-is-a-fact.md)).
- Of two or more scrapers of the same targets it takes one, and fails over to another
  ([ADR 0034](docs/adr/0034-ha-pairs-a-leader-per-cluster.md),
  [0073](docs/adr/0073-scraping-clusters-not-ha-pairs.md)).
- A notification is owed until its delivery is reported. It can arrive twice, but it is not lost
  ([ADR 0006](docs/adr/0006-at-least-once-delivery.md), [0083](docs/adr/0083-deliver-goes-on-from-what-is-owed.md)).
- A check that raises an error is taken out, and the others go on. That, a failing delivery and a
  notification that nobody delivers are seen at `/status`
  ([ADR 0038](docs/adr/0038-problems-are-facts.md)).
- Data is deleted by age or by a disk limit, each time with a fact in the log first
  ([ADR 0029](docs/adr/0029-retention-ttl-per-tenant.md),
  [0030](docs/adr/0030-dropping-series.md)). The audit log is never deleted.
- Closed segments are compacted without loss ([ADR 0040](docs/adr/0040-compacted-segments.md)).
- A start reads the newest part of the log only, so it does not get slower with the retention time
  ([ADR 0042](docs/adr/0042-local-recovery.md)).

## Numbers

Each row links its report, which has the machine, the configuration and the caveats.

| What | gregoreo | Compared with | Source |
|---|---|---|---|
| Anomalies alerted, 10,000 series, 100 checks | 466 of 466 | vmalert every 60 s: 305 of 466 | [STACK.md at `b8cd80e`](https://github.com/tczerminski/gregoreo/blob/b1f7113/docs/bench/stack/STACK.md) |
| Anomalies shorter than 60 s that never fire | 0 of 120 (all anomalies) | a poller every 60 s: 91% | [push vs poll at `b8cd80e`](https://github.com/tczerminski/gregoreo/blob/b1f7113/docs/bench/push-poll/SUMMARY.md) |
| WAL syncs per scrape of N samples (up to 64 KiB) | 1: one record per batch | one per sample: N | [ADR 0013](docs/adr/0013-group-commit-one-record-per-batch.md) |
| Bytes read at a start with 40 closed segments | 2.2 MB, flat from 4 to 40 closed segments | the full read before: 84.6 MB | [ADR 0042](docs/adr/0042-local-recovery.md#measurements), [raw runs](docs/bench/recovery/2026-12-13.txt), 2026-12-13 |
| Bytes per sample, real node_exporter data, 8 MiB segments | 1.135 in a `.col` | 25.11 in the WAL | [ADR 0040](docs/adr/0040-compacted-segments.md#measurements), 2026-12-12 |
| Bytes per sample on the same samples as VictoriaMetrics, real node_exporter data, segments sized for one full block per series | 1.050 (15 s scrape), 0.947 (1 s) in a `.col`, every bit given back | VictoriaMetrics: 0.459, 0.407, with 1.62% and 1.50% of all values given back changed outside the shifted series | [ADR 0041](docs/adr/0041-codec-corpus.md#measurements), [raw reports](docs/bench/codec-corpus/2026-12-13/), 2026-12-13 |

The anomaly counts are of the commit `b8cd80e`, and the rows link that run. CI makes the
[latest report](docs/bench/stack/STACK.md) on master, which may differ.

gregoreo takes about 2.3 times the storage of VictoriaMetrics on the same samples. It gives back every
bit, and VictoriaMetrics gave back 1.5 to 1.6% of the values changed, by at most one part in 10^12. So
this compares lossless storage with lossy. Why the other codec is smaller is not measured yet
([ADR 0041](docs/adr/0041-codec-corpus.md#measurements)).

There are no times here, and no CPU or memory against other engines. This version is in Python, and they
would measure the interpreter ([ADR 0046](docs/adr/0046-measure-what-transfers.md)). The
benchmarks run in CI and keep their full reports: [push vs poll](docs/bench/push-poll/SUMMARY.md),
[gregoreo vs VictoriaMetrics + vmalert](docs/bench/stack/STACK.md).
[How to run them](docs/development.md#running-the-benchmarks).

## Python first, Rust later

This repository is the reference: written to be read, tested and commented first, not optimized, and not
meant for production ([ADR 0022](docs/adr/0022-python-prototype-correctness-first-rust-later.md)). A
version for production is planned in Rust, and will be tested against this one
([ADR 0036](docs/adr/0036-target-language-rust.md)). The numbers above are those that should
carry over.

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
