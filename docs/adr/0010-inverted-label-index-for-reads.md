# 10. latest() answers from an inverted label index

- Status: Accepted
- Date: 2026-12-09
- Commits: 1f2f095, 11cee5c

## Context

The benchmark's polling evaluator asks the store for the latest sample of
every series matching a rule. A full scan charged poll for work no real TSDB
does, flattering push.

## Decision

The registry keeps postings: label pair -> series IDs in ID order, updated
only when a series is defined. `latest(matcher)` intersects the postings,
smallest first. Read side only.

## Consequences

Memory per label pair, nothing per sample. Poll's query became ~24% of its
evaluation time. The write path doesn't use it (it routes per series, ADR 0011).
