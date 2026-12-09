# 13. Group commit as one WAL record per batch

- Status: Accepted, not implemented
- Date: 2026-12-07

## Context

One sync per sample makes the sync nearly the whole cost of an append
(ADR 0003). Batching amortizes it.

## Options

- Several records per sync: records within one write can reach the disk out
  of order, breaking "nothing valid follows a torn record".
- Batches sized to an OS page: a page is not an atomic disk write; pages tear.
- One record per batch: many samples under one CRC (as Prometheus' WAL does).

## Decision

One record per batch, at most `MAX_PAYLOAD_SIZE`.

## Open

When a batch closes (N samples, a time budget, end of scrape) and how series
definitions travel with it. Out of scope for the push-vs-poll benchmark, which
measures one sync per sample on purpose.
