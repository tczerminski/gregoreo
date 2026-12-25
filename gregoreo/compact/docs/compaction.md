# Compaction today

Compaction is one job per closed segment: build the `.col`, write it,
commit it. Until `compact` runs as its own process, the three parts live in
two other packages (ADR 0040, "Who builds, who writes, who commits"):

- **The build**, in `gregoreo/facts/infrastructure/compacted.py`
  (`build_from_path`): it reads the closed `.seg` by path, builds the
  `.col` records and proves them lossless. It runs in a child process of
  `ingest`, one per build (`gregoreo/ingest/infrastructure/build_child.py`),
  so `ingest`'s one thread never does the CPU work.
- **The scheduling**, in `gregoreo/ingest/infrastructure/compactor.py`
  (`Compactor`): it starts the build for the segment the store names, and
  reads the child's output as it comes.
- **The write and the commit**, on `ingest`'s one thread, between
  frames (`Compaction`, in `gregoreo/ingest/infrastructure/compaction.py`,
  for the `.col` itself): the records appended in slices, then the `SegmentCompacted`
  fact (synced and audited), then the `.seg` deleted.

## The Compactor's states

`ingest`'s loop calls `Compactor.step()` once a round, after at most one frame of
each client, and at least twice a second. A step takes one row at most, so a frame
waits behind one slice, never a whole `.col`. The table is
`Compactor.TRANSITIONS`; an event a state has no row for is refused (ADR
[0072](../../../docs/adr/0072-ingest-has-one-thread.md)).

| From | On | To |
|---|---|---|
| `IDLE` | a compactable segment, its retry delay over: its child started | `BUILDING` |
| `IDLE` | the child cannot start | `IDLE`, a WARNING |
| `BUILDING` | the build is complete, and `compaction_begin` is True | `WRITING` |
| `BUILDING` | the build failed or ran past its timeout, or `compaction_begin` is False | `IDLE`, a WARNING |
| `BUILDING` | `ingest` stops: the build is killed | `IDLE` |
| `WRITING` | a slice written | `WRITING` |
| `WRITING` | nothing left to write: the commit | `IDLE` |
| `WRITING` | the store cancelled the job (retention, or a hash that is not the builder's) | `IDLE`, a WARNING |
| `WRITING` | `ingest` stops: the `.col` stays half written, and the next start's recovery deletes it | `IDLE` |

```mermaid
stateDiagram-v2
    [*] --> IDLE
    IDLE --> BUILDING: started
    IDLE --> IDLE: given_up (no child)
    BUILDING --> WRITING: built
    BUILDING --> IDLE: given_up (failed, timed out, cancelled)
    BUILDING --> IDLE: closed
    WRITING --> WRITING: slice_written
    WRITING --> IDLE: committed
    WRITING --> IDLE: given_up (cancelled)
    WRITING --> IDLE: closed
```

What the store raises in a step is no row: the log failed, and `ingest`
exits with 70.

## The boundary

`ingest` knowing the build, in `compactor.py` and `build_child.py`, is two of
the six allow-listed exceptions to "`ingest` does not know the `.col`
format" (ADR [0065](../../../docs/adr/0065-one-directory-per-process.md), amended
2026-12-23). When `compact` is its own process, the build and its
scheduling move here, and the commit reaches `ingest` as a reported fact
through the ingest port.

## Gotchas

The gotchas of compaction as it runs today (a damaged `.seg` holds it up,
a failed build is retried quietly, the newest closed segment is never
compacted) are `ingest`'s: [gotchas](../../ingest/docs/gotchas.md#compaction).
