# 32. Writes and alerting, and queries, are separate processes with separate SLAs

- Status: Accepted (direction; the query process is not built yet);
  refined by [0040](0040-compacted-segments.md) (the format and read API
  it will read)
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
3. **Two processes, one repo** (chosen). `gregoreo serve` writes and
   alerts; `gregoreo query` serves dashboards and the query API. The same
   package and codecs, the role chosen at start.
4. **Two projects in two repos.** The segment and catalog codecs would
   have to be a versioned library shared between releases. The project has
   no runtime dependencies and keeps no legacy formats, so this adds a
   compatibility problem it otherwise doesn't have. It is worth revisiting
   only if the reader is written in another language.

## Decision

- **Two processes in one repo**: `gregoreo serve` (writes + alerting) and
  `gregoreo query` (dashboards, the Prometheus-compatible query API, and
  later the MCP that explains alerts).
- **Separate SLAs.**

  | | `serve`: writes + alerting | `query`: dashboards + API |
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
  `serve`.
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
- `serve` keeps no query code. The PromQL engine (parser, AST, evaluator,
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
compaction itself runs in a child of `serve`, for the GIL reason this ADR
gives for queries.

[performance = total footprint]: 0014-alerting-cost-against-a-real-stack.md
