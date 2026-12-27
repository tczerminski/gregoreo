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
  (`ShardView.unsent`), and every page says it by that one; the status page
  says "owed" of an unsent alert while what is owed waits.
- `application/`: the explorer that keeps a `ShardView` up to date
  (`explorer.py`, `Explorer`), which definitions are interpreted
  (`definitions.py`, `interpreted`), the evidence contract every answer is
  built from (`evidence.py`), the series kept in memory for charts
  (`series_cache.py`, `SeriesCache`, over the `LogFeed` port in
  `series_feed.py`), a chart's rule (`chart.py`, over the `SeriesLog`
  port), the live shard a `query` process serves (`live_shard.py`,
  `LiveShard`), the watch that says when what is owed is overdue
  (`board_watch.py`, `BoardWatch`, over the facts' `OwedWatch`), which samples an alert's check judged
  (`judged_samples.py`), and the page: fragments, pages, cards, strips, marble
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
synced. It does not read the config, and neither does `explain`: the checks' definitions are in
the audit, those of changed and removed checks too
([ADR 0085](../../docs/adr/0085-a-checks-definition-is-a-fact.md)). It writes
nothing but its answers.

## Ports and adapters

- In: HTTP, read-only (`GET` only): the page, the API and the stream
  ([api.md](docs/api.md)); and `explain` in a terminal, in-process.
  The stream's events, each named by an audit position:

  | Event | Sent when | The client's position |
  |---|---|---|
  | `delta` | entries were folded | moves to the last of them |
  | `reset` | the client's position is unknown, or too old for the deltas kept | moves to the view's |
  | `reader` | once a client caught up, then at each change of the reader state | stays |
  | `overdue` | the oldest notification owed turned overdue and is still the oldest, and on connect while it is overdue | stays |

  `page_renderers` (`fragments.py`) makes their data, HTML fragments, and gives them to
  `open_live_shard` as options. It takes the overdue word as a function asked at each render
  (`lambda: live.overdue`): without it, a delta or a reset says "waiting" of what is overdue.
- Out: none. Planned: the Prometheus query API for Grafana and an MCP
  server that explains alerts to agents, both from the same answers.

## SLA and failure behaviour

An answer is as fresh as the last poll: the audit and the log are followed,
so `query` is stale by at most a poll, and folds the whole audit at start,
a bounded chunk per tick. A damaged audit or log is not an exit: it keeps
what it folded and says why it stopped following in `/api/shard`'s
`reader`.

With a `deliver` that does not run, the status page says "delivery overdue" once the oldest
notification owed has been the same one for 60 seconds, as this `query` saw it
([ADR 0084](../../docs/adr/0084-query-judges-what-is-owed-by-its-own-watch.md)). It can
[differ from `/status`](docs/gotchas.md#the-status-page-and-status-can-call-a-delivery-overdue-at-different-moments),
starts again with the process, and
[is not judged while the audit cannot be read](docs/gotchas.md#a-status-page-that-cannot-read-the-audit-does-not-call-a-delivery-overdue).

The exit codes and output:
[The shard explorer](../../docs/features.md#the-shard-explorer-query-and-explain).

## Running and testing

```sh
uv run python -m gregoreo query --data data   # http://127.0.0.1:9091
uv run python -m gregoreo explain cpu_high --data data
```

Its tests run in the gates (AGENTS.md, "Gates"):
`docker compose --profile dev run --rm gates`; as a real process in
`-m process`, and the page's scripts and layout under node in `-m js`
([docs/development.md](../../docs/development.md)).
