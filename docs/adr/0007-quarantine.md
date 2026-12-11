# 7. A projection whose apply raises is quarantined

- Status: Accepted; refined by [0038](0038-problems-are-facts.md)
- Date: 2026-12-09
- Commits: 931ecd7

## Context

A projection's `apply` runs after the record is durable. If it raises, the
write has happened but the projection is now behind or half updated.

## Options

- Fail the append: the caller sees an error for data that was stored, and one
  buggy check stops ingestion for everyone.
- Stop the store: replay hits the same record, so it never starts again.
- Skip the record and carry on: later decisions come from a state nobody can
  explain.
- Quarantine: take the projection out of dispatch, keep it listed with the
  LSN and the error.

## Decision

Quarantine. Decisions the check made from earlier records are still
delivered; whatever the failing record produced is dropped. Replay hits the
same record and quarantines at the same LSN, so the store always starts. The
registry is not a projection: an error there means the log is inconsistent,
and stays fatal.

## Consequences

Deterministic for deterministic bugs. An environmental error (out of memory)
may not repeat on replay, so live and restarted state can differ; a
quarantined check stays out until replaced.
