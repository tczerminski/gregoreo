# 3. Sync every record; a torn tail is cut off, anything else is corruption

- Status: Accepted; the macOS sync removed, Linux only (0052)
- Date: 2026-12-07
- Commits: 5628a1c, aa9d453, d3e256b

## Context

"Append returned" has to mean "durable", and recovery needs a rule to decide
what an invalid record means.

## Decision

- Every append is synced before it returns: `F_FULLFSYNC` on macOS (plain
  `fsync` doesn't flush the drive's cache there), `fdatasync` elsewhere. CI
  runs both. (Amended 2026-12-20: since ADR 0052 gregoreo runs on Linux
  only, `fdatasync` alone.)
- Hence at most the last record can be torn. On recovery, an invalid record
  with no valid record after it is a torn tail and is truncated (it was never
  acknowledged); an invalid record followed by a valid one is corruption, and
  the store refuses to start.
- The directory is synced once, when the log file is created, so the file
  itself survives a crash.

## Options rejected

- Periodic or background sync: "durable" would become "durable within N ms",
  and several unsynced records could reach the disk out of order, which breaks
  the torn-tail rule.
- Skipping the sync for records that could be lost harmlessly (DELIVERED,
  ADR 0009): a later synced record after an unsynced one breaks the same rule.
- Batches limited to one OS page: a page is not the disk's atomic write unit.

## Consequences

- The sync is most of an append. (Amended 2026-12-20, the Linux reading
  added.) Measured first on macOS, before ADR 0052: ~96% (2.33 of 2.44 ms
  with `F_FULLFSYNC` on an M3 Pro, benchmark of 2026-12-09), kept as
  history. The measurement that holds is the published Linux run
  (`fdatasync`, `docs/bench/push-poll/SUMMARY.md`), where the sync is still
  the larger part; Python timings stay internal (ADR 0046). Group commit is
  the planned way out, as ONE record per batch under one CRC (ADR 0013, not
  implemented).
