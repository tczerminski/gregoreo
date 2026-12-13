# 19. The WAL is the truth within retention; older history goes out through plugins

- Status: Accepted (direction); the window refined by
  [0029](0029-retention-ttl-per-tenant.md); refined by
  [0031](0031-audit-log.md): the history of decisions, drops, configs and
  deliveries is kept by the audit log, not a plugin
- Date: 2026-12-10
- Answers: the retention question left open in ADR 0018
- Refined by: [0029](0029-retention-ttl-per-tenant.md) — the window is a
  TTL per tenant, compared with the wall clock at every segment roll, with
  an optional disk limit; plugins and their positions are not implemented
  yet, and neither is downsampling, which is derived data on the read
  side and holds nothing back (amendment 2026-12-13 below)
- Amended 2026-12-13 (planned): downsampling is derived data on the read
  side; cold storage is read back by `query` and `downsample`, so "never
  reads it back" holds for archive plugins only; retention waits for every
  consumer's recorded progress, not only plugins'

## Context

ADR 0018 noted that retention will test the one-file rule. Once old WAL
segments are dropped, whatever kept their history (an audit file, say) would
become its only copy. gregoreo is meant to be one box for alerting, not an
archive for years of data. Some users will still need that history: for
audits, capacity planning, or a long-term TSDB.

## Decision

- **The WAL is the source of truth for the retention period, and only for
  it.** Inside the window, every answer comes from the log. Data past the
  window is no longer gregoreo's to keep.
- **History leaves through plugins.** An archive plugin consumes the log, like
  a projection with a side effect, and writes events wherever it wants:
  object storage, Parquet files, a long-term TSDB, a SIEM for `Delivered`.
  gregoreo ships the interface, not the destinations.
- **Retention never drops what a plugin hasn't archived.** Each plugin's
  position is recorded in the WAL, the same mechanism as `Delivered`'s
  position: at least once, so a plugin must be idempotent. A segment is
  dropped only when it is past the window *and* every plugin has archived
  it.
- **Derived files stay as ADR 0018 says.** A plugin's destination is outside
  gregoreo and is not one of its sources of truth. gregoreo never reads it
  back.

## Options

- **Keep everything forever in the WAL.** Simple, but disk and replay time
  would grow without bound, which is the opposite of one box that is cheap
  to run.
- **A built-in archive format.** gregoreo would choose for everyone and own
  a second storage engine.
- **Plugins (chosen).** The core stays small, and history goes wherever the
  user already keeps it.

## Consequences

- Notifiers and archive plugins are the same idea: a consumer of the log
  whose progress is recorded in the log. The plugin interface should make
  that one mechanism, not two.
- **A plugin that is down stalls retention, so the disk grows.** The
  alternative is to drop the data and lose history silently. The stall has
  to be visible, as a system alert like the one for absent data.
- **Still to decide:** how plugins are loaded, for example
  `importlib.metadata` entry points, which are in the standard library.
  Also whether a plugin can catch up from a snapshot when it starts after
  segments were already dropped.
- ADR 0018's retention concern is answered: a notification audit file
  stays derived and is bounded by retention. Long-term audit history is an
  archive plugin's job.

## Amendment (2026-12-13): downsampling is derived data on the read side

The refinement above planned a downsampler inside gregoreo that holds
retention back, with blocks that outlive the raw segments and so become a
source of truth of their own. That plan is replaced. Nothing here is built
yet.

How this refines the Decision above:

- **"Data past the window is no longer gregoreo's to keep"** stands, with
  the window as ADR 0029 made it: the TTL. Raw data lives as long as
  retention keeps it, locally or, with a cold-storage adapter, in cold
  storage. The TTL bounds it wherever it is.
- **"gregoreo never reads it back"** holds for archive plugins only. Cold
  storage is not an archive plugin: it is where closed segments live
  within the TTL when an adapter is configured, and `query` and
  `downsample` read them back from there. An archive plugin's destination
  stays outside gregoreo.
- **"Retention never drops what a plugin hasn't archived"** widens to every
  consumer of closed segments whose progress is recorded in the WAL:
  `compact`, `downsample`, the `audit` process (ADR 0031's amendment of
  2026-12-13) and the cold-storage upload, as well as archive plugins.

**Downsampling is derived data, built by its own process.** A separate
`downsample` process, beside `ingest`, `verify`, `query`, `compact` and
`audit` (ADR 0032), reads closed segments' `.col` files, locally or in cold storage.
It writes tiers of aggregates, for example 5 min and 1 h. Each window holds
min, max, sum, count and last, plus a counter-aware form for `rate()` over
counters. `query` reads the tiers. `ingest` never knows they exist. The tiers
are a derived file in the sense of ADR 0018: rebuilt from the raw segments
at any time while those exist, so the process can be stopped, restarted or
replaced with no fact in the WAL. By default the tiers go with the raw
data they came from, so they can always be rebuilt. Under tiered retention
(below) a tier outlives its raw data: past the replay window it can no
longer be rebuilt and needs the durability the audit has. How it gets it
is decided with tiered retention. The tiers live in their own files, not inside `.col`. A
`.col` is optimized for its size alone. Its index already holds a
block's count, min and max (up to 4096 samples, about 17 hours at 15 s),
which serves the longest ranges at no cost.

Options for where downsampling runs were:

- **Inside `compact`.** One pass over the samples, but it ties the two
  jobs' formats, schedules and failures together. A change of tiers would
  mean rebuilding `.col` files.
- **Inside `query`, on demand.** No extra files, but every long-range
  query pays for decoding again.
- **Its own process** (chosen). It follows the rule that each role gets a
  process optimized for its one job, with its own SLA. A downsampler that
  lags slows long-range dashboards and nothing else.

**Downsampling never deletes raw data.** Raw data lives as long as
retention keeps it: the TTL, 15 days by default (ADR 0029), in cold
storage when an adapter is configured, locally otherwise. A long TTL is
affordable: at the measured 1.135 bytes per sample a year of 10,000 series
scraped every 15 s is about 24 GB. Downsampling is for reading speed: a
year at 15 s is 2.1 million points per series for a chart a thousand
pixels wide. It is not for saving storage.

**Tiered retention is an option, per tenant, not the default.** It keeps
raw data shorter than the aggregates. If raw data is kept for a replay
window of N days and only aggregates after that,
what is lost past N days is the counterfactual replay: running checks with
other rules over the old samples. The record of past decisions is not lost,
because the audit log keeps it:

- each alert transition's entry already carries the sample that decided
  it, as labels, value and time (ADR 0031); with decisions as WAL events
  the `audit` process resolves each decision's reference to that sample
  when it copies the event, so the entries still read on their own
  (ADR 0031's amendment of 2026-12-13);
- the samples that open and abandon a debounce window are planned to join
  it, so that "why now", "why it resolved" and "why it did not fire" can be
  answered without raw data.

With tiered retention, two things change, and both are decided with it:

- The audit log is already the only copy of *why* past the TTL, since TTL
  retention deletes segments today. With tiered retention it is so past
  the replay window, while the aggregates live on, so it has to go to cold
  storage as durably as the segments do.
- A segment can be deleted only after the downsampler has consumed it.
  That progress then has to be a fact recorded through `ingest`, the single
  WAL writer, as `SegmentCompacted` is.

Why: checks never read stored data. They decide each sample as it is
written, from state in memory, so nothing on the read side can change an
alert. Options were:

- **A downsampler in `ingest`, holding retention back** (the old plan).
  Rejected: it puts a read-side structure in the writer and makes
  aggregates a second source of truth.
- **No downsampling at all.** Rejected for long ranges: storage is cheap,
  but reading and decoding millions of points per series is not.
- **Derived aggregates, built outside the writer** (chosen).

**Cold storage is optional.** With no cold-storage adapter configured,
every segment stays local, as a `.col` after compaction. Only the configured
retention deletes: the TTL, `max_disk_bytes` and series drops, as today.
`query` and `downsample` then read the local `.col`, through the same port
a remote store implements. Only with an adapter does the local disk hold no
more than the hot tail, the newest closed segment and the active one. Even
then a segment leaves the local disk only once its upload is a fact in the
WAL, recorded through `ingest`. A crash between the upload and the
deletion leaves an extra copy, never a hole. Options were keeping only the
hot tail locally whatever the config (without an adapter, history would be
deleted silently) or this.
