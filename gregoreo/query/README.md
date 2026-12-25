# query

The read side (ADR 0032, ADR 0045, ADR 0065): the shard explorer. It
explains one shard from its audit, with a chart of the series that
decided each alert, as a page, a JSON API and a live stream; `explain` is
its tool, the same answers in a terminal. It writes nothing and takes no
lock, so it runs beside `ingest`, or without it, and nothing it does can
delay an alert.

## What it holds

- `domain/`: the audit folded into a read model (`shard_view.py`,
  `ShardView`) and its episodes (`episodes.py`). What is owed is not a rule of
  its own: the view folds the facts' `Owed`, as `ingest` does
  ([owed.md](../facts/docs/owed.md)). Whether an alert was sent is one
  (`ShardView.unsent`), and every page says it by that one.
- `application/`: the explorer that keeps a `ShardView` up to date
  (`explorer.py`, `Explorer`), the evidence contract every answer is
  built from (`evidence.py`), the series kept in memory for charts
  (`series_cache.py`, `SeriesCache`, over the `LogFeed` port in
  `series_feed.py`), a chart's rule (`chart.py`, over the `SeriesLog`
  port), the live shard a `query` process serves (`live_shard.py`,
  `LiveShard`), and the page: fragments, pages, cards, strips, marble
  diagrams and SVG.
- `infrastructure/`: the log followed read-only for the series cache
  (`series_follower.py`, `LogFollower`) and read fresh as the cache's
  oracle in tests (`series_log.py`, `LogSeries`).
- `adapters/http/`: the HTTP server (`query_http.py`, `serve_query`) and
  the static files, vendored ones pinned by sha256 (`static_files.py`,
  `static/`).
- `adapters/cli/`: `explain`'s text (`explain_cli.py`).
- `__init__.py`: the composition roots, `open_explorer`,
  `open_series_log`, `open_series_cache` and `open_live_shard`.
- `docs/`: the routes and their refusals ([api.md](docs/api.md)), and the
  gotchas about the pages, the answers and the followers
  ([gotchas.md](docs/gotchas.md)).

Terms are defined in the [glossary](../../docs/glossary.md), decisions in
the [ADRs](../../docs/adr/README.md), the shared language and the log's
formats in [gregoreo/facts](../facts/README.md).

## Reads and writes

It reads `audit.log` (through `AuditFollower`) and the WAL's segments and
catalog (through `LogFollower`, and `.col` for older charts), all through a
read-only `DiskMedium` in `--data`: no lock, nothing created, written or
synced. It reads the config from `--config` only for the checks'
definitions; `ingest`'s `Config` is passed in, and the explorer asks of it
only its `checks` (`ConfiguredChecks`). It writes nothing but its answers.

## Ports and adapters

- In: HTTP, read-only (`GET` only): the page, the API and the stream
  ([api.md](docs/api.md)); and `explain` in a terminal, in-process.
- Out: none. Planned: the Prometheus query API for Grafana and an MCP
  server that explains alerts to agents, both from the same answers.

## SLA and failure behaviour

An answer is as fresh as the last poll: the audit and the log are followed,
so `query` is stale by at most a poll, and folds the whole audit at start,
a bounded chunk per tick. A damaged audit or log is not an exit: it keeps
what it folded and says why it stopped following in `/api/shard`'s
`reader`. The exit codes and output:
[The shard explorer](../../docs/features.md#the-shard-explorer-query-and-explain).

## Running and testing

```sh
uv run python -m gregoreo query --data data --config config   # http://127.0.0.1:9091
uv run python -m gregoreo explain cpu_high --data data
```

Its tests run in the gates (AGENTS.md, "Gates"):
`docker compose --profile dev run --rm gates`; as a real process in
`-m process`, and the page's scripts and layout under node in `-m js`
([docs/development.md](../../docs/development.md)).
