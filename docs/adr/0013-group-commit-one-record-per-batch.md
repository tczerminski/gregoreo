# 13. Group commit: one WAL record per explicit batch

- Status: Accepted, implemented 2026-12-09
- Date: 2026-12-07 (direction), 2026-12-09 (design and implementation)

## Context

One sync per sample makes the sync nearly the whole cost of an append
(ADR 0003: 2.12 of 2.24 ms with `F_FULLFSYNC`). Batching amortizes it. Left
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
- **The caller closes the batch** (`append_batch`). Chosen by the user on
  2026-12-09.
- **Bad samples are rejected one by one** and reported in `BatchResult`
  (index and error); the rest are written. Chosen by the user on 2026-12-09.
  Validation happens before anything is written: order against the stored
  series *and* earlier samples of the batch (`RecordBatch`), and whether the
  log can encode it. A definition the log refuses is undone, so later samples
  of the batch can't refer to it and its ID isn't used up.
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
- Benchmark: see the group commit rows (mode `wal-batch`) in the results and
  the numbers below.
