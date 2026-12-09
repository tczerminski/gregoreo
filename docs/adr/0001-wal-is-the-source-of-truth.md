# 1. The WAL is the single source of truth; checks are projections in the write path

- Status: Accepted
- Date: 2026-12-07
- Commits: 5628a1c, d45a795

## Context

A typical monitoring stack is a TSDB, a rule engine that polls it (Prometheus
rules, vmalert), Alertmanager, and config management to ship rule files. That
costs detection latency (an alert waits for the next evaluation), operational
friction (several processes, configs and versions), and makes "why did this
alert fire?" hard to answer.

## Options

1. A TSDB plus a separate rule engine that queries it on an interval.
2. Checks inside the database, evaluated in the write path as each sample
   becomes durable, with every piece of state derived from one log.

## Decision

Option 2. The write-ahead log is the only source of truth. Everything else
(the series registry, check state, decisions) is a projection rebuilt by
replaying the log. A projection's `apply` is deterministic and free of side
effects; acting on a decision (notifying) happens outside it.

## Consequences

- Decisions are made as data arrives and point at the exact record (LSN) they
  were made from.
- Restart = replay; there is no other state to back up or restore.
- Every sample pays for the checks in the write path. Whether that beats
  polling is a claim, measured by the benchmark (`bench/`, ADR 0012).
- Replaying from zero doesn't scale forever: snapshots and segments are an
  open question (and would add files, see ADR 0009).
