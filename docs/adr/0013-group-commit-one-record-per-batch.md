# 13. Group commit: one WAL record per explicit batch

- Status: Accepted, implemented 2026-12-09; refined 2026-12-11 (a resent
  batch is idempotent)
- Date: 2026-12-07 (direction), 2026-12-09 (design and implementation)

## Context

One sync per sample makes the sync nearly the whole cost of an append
(ADR 0003: 2.12 of 2.24 ms with `F_FULLFSYNC` on macOS, measured before
ADR 0052; amended 2026-12-20: on Linux, `fdatasync`, the sync is still most
of an append). Batching amortizes it. Left
open on 2026-12-07: when a batch closes, and how series definitions travel
with it.

## Options

How samples and syncs relate:

- Several records per sync: records within one write can reach the disk out
  of order, breaking "nothing valid follows a torn record".
- Batches sized to an OS page: a page is not an atomic disk write; pages tear.
- One record per batch: many samples under one CRC (as Prometheus' WAL does).

What closes a batch:

- The caller, explicitly: `append_batch(samples)` for a scrape or a
  remote-write request.
- A background window: concurrent `append` calls wait for a shared sync
  every X ms or N samples (classic database group commit). Needs threads and
  concurrent writers, which gregoreo doesn't have, and makes record contents
  depend on timing.

What a bad sample in a batch does:

- Fail the whole batch: simplest, atomic, but one stale sample loses a scrape.
- Reject it alone, write the rest, report it (as Prometheus does).

## Decision

- **One record per batch** (`EVENTS`, type 3): definitions and samples of the
  batch as a sequence of typed entries, one CRC, one sync. A single `append`
  is a batch of one, so there is one write path. The single-event record
  types 0 and 1 are retired (no logs with them exist, ADR 0009).
- **The caller closes the batch** (`append_batch`). Chosen on
  2026-12-09.
- **Bad samples are rejected one by one** and reported in `BatchResult`
  (index and error); the rest are written. Chosen on 2026-12-09.
  Validation happens before anything is written: order against the stored
  series *and* earlier samples of the batch (`RecordBatch`), and whether the
  log can encode it. A definition the log refuses is undone, so later samples
  of the batch can't refer to it and its ID isn't used up. (Refined on
  2026-12-11, for remote write's retries, see ADR 0033: a resent batch is
  idempotent at the sample level. A sample whose series already has one at
  that time, retained in memory or earlier in the batch, with the same value
  bit for bit, is accepted as a duplicate: no record, no event, no check
  sees it, its LSN is None and `BatchResult.duplicates` lists it. With
  another value it is rejected as `SampleConflict`, naming both. Any
  retained time, not only the newest: a resent batch spans several scrapes.
  A time retention evicted is out of order, as before.)
- **An event's LSN is the file offset of its entry**, inside the record.
  Unique, increasing, pointing at exactly its bytes, so `(check, series,
  lsn)` still identifies a transition. Rejected: the record's LSN for every
  event (two samples of one series in a batch would share it), or record
  LSN + index (a second number for every consumer).
- **A batch larger than `MAX_PAYLOAD_SIZE` (64 KiB, ~2,600 samples) is cut,
  between samples, into several records, each synced** before the next is
  written. Kept the cap rather than raising it: recovery trusts no length
  above it, and a few syncs per very large batch are still a few, not one per
  sample.
- **Checks see the samples once their record is durable**, record by record,
  in batch order; transitions are delivered once per batch.

## Consequences

- One sync per batch instead of per sample.
- Push detection latency now includes writing the rest of the batch: a sample
  waits for its whole batch (or part) to be encoded and synced.
- A crash tears at most the last record: a whole batch is lost, or the last
  part of a split one. A batch is atomic only up to 64 KiB.
- Recovery and replay decode several events per record.
- Measured on macOS before ADR 0052, kept as history (amended 2026-12-20;
  run 20261209T122708Z, commit 4d7ab4f, `F_FULLFSYNC` on an M3 Pro, steady,
  push, K=1), append wall time per sample. What transfers is the count: one
  sync per batch instead of one per sample:

  | | N=100 | N=1,000 | N=10,000 |
  |---|---|---|---|
  | WAL, sync per sample | 2.37 ms | - | - |
  | WAL, sync per scrape | 66 µs | 15 µs | 6.0 µs |
  | memory, no sync | 4.0 µs | 4.1 µs | 4.8 µs |

  At N=100 push's utilization drops from 0.24 to 0.0066 (36x). At N=10,000
  durability costs about 1.2 µs per sample over memory.
- Push latency with group commit is the batch's wall time: 7.9 ms (N=100),
  16 ms (N=1,000), 54 ms (N=10,000) at K=1; with K=100 at N=10,000 it is
  ~1 s, because the checks, not the WAL, then take a core (utilization 1.03,
  memory mode 1.07).
- A single `append` is a batch of one and pays its machinery: about 1 µs
  more per sample in memory (3.0 -> 4.0 µs). A fast path for one sample is an
  option if that matters.

Amended 2026-12-21: `RecordBatch` is `RecordScratchpad`, ADR 0066.
