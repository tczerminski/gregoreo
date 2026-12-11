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
  yet, and neither is the downsampler for dashboards, which stays inside
  gregoreo (later) and will hold retention back the same way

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
