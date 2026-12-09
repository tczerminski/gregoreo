# 4. Series are defined once in the log; samples carry a numeric ID

- Status: Accepted
- Date: 2026-12-07
- Commits: 5628a1c

## Context

Writing all labels with every sample makes records large and repetitive.

## Decision

A new series produces a DEFINITION record (ID and labels) before its first
sample; SAMPLE records carry only `series_id | timestamp | value` (24 bytes).
The registry is rebuilt from the definitions on replay. IDs are `max + 1`.
Label names and values are length-prefixed with `u8`.

## Consequences

- A sample can't be decoded without the definitions before it.
- `max + 1` is O(N) per new series: a spike of 9,000 new series spends most
  of its time there (benchmark). Kept deliberately, measured and reported; a
  counter rebuilt on replay is the fix. IDs are unique only because series are
  never deleted.
- `u8` caps labels at 255 bytes; Prometheus has no such limit, so `u16` may be
  needed (open question).
