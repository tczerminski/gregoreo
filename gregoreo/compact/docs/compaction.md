# Compaction today

Compaction is one job per closed segment: build the `.col`, write it,
commit it. Until `compact` runs as its own process, the three parts live in
two other packages (ADR 0040, "Who builds, who writes, who commits"):

- **The build**, in `gregoreo/facts/infrastructure/compacted.py`
  (`build_from_path`): it reads the closed `.seg` by path, builds the
  `.col` records and proves them lossless. It runs in a one-worker spawn
  pool, a child of `ingest`, so the writer thread never does the CPU work.
- **The scheduling**, in `gregoreo/ingest/infrastructure/compactor.py`
  (`Compactor`): it starts the build for the segment the store names, and
  posts the answer to the writer.
- **The write and the commit**, on `ingest`'s writer thread, between
  batches: the records appended in slices, then the `SegmentCompacted`
  fact (synced and audited), then the `.seg` deleted.

`ingest` knowing the build, in `compactor.py` and `build_child.py`, is two of
the three allow-listed exceptions to "`ingest` does not know the `.col`
format" (ADR 0065). When `compact` is its own process, the build and its
scheduling move here, and the commit reaches `ingest` as a reported fact
through the ingest port.

The gotchas of compaction as it runs today (a damaged `.seg` holds it up,
a failed build is retried quietly, the newest closed segment is never
compacted) are `ingest`'s: [gotchas](../../ingest/docs/gotchas.md#compaction).
