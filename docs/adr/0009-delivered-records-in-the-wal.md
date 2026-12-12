# 9. Delivery position is a DELIVERED record in the WAL; the store is one file

- Status: Accepted; "not a domain event" and the position-only record superseded by 0017; the one-file rule refined by 0018 (derived files allowed)
- Date: 2026-12-09
- Commits: 2601968, d3e256b

## Context

ADR 0008 kept the delivery position in a side file. Operational simplicity is
a first-order goal: one file to run, copy and back up. The model is SQLite: a whole
database in one ordinary file is much of why it's used everywhere.

## Decision

- After each delivery round that moves the position, the store appends
  `DELIVERED(up_to)` (record type 2, payload `i64`). On restart the last one
  says where delivery resumes; a log without one has delivered nothing, so
  everything is owed.
- DELIVERED is an application record, not a domain event: the store reads it,
  the registry and projections never see it (live, on replay, during warm-up).
- It is synced like any record (ADR 0003).
- One position per round, not a record per transition.
- No compatibility with logs from before delivery: there is no production
  data, so no "first start on an old log" case and no marker record.
- The store's whole durable state is the one WAL file: no temp files, no
  rename, no side files. A future feature that wants a file (snapshots,
  segments, indexes) needs its own ADR weighing that cost. (Refined by
  0018, 0025 and 0031; the single file itself is gone, ADR 0039.)

## Consequences

- One durability mechanism; delivery joins the decision trace in the log.
- One synced record per delivery round (a storm of 500 alerts: one record).
- Log readers must skip a record type that isn't data.
