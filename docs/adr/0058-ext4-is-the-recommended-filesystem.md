# 0058: ext4 is the recommended filesystem

Status: Accepted, 2026-12-17

## Context

gregoreo supports Linux only (ADR 0052). The filesystem under the data
directory decides how much each durability promise costs, and what it
means: the WAL's acknowledgement rests on `fdatasync` of the segment and
`fsync` of its directory (ADR 0001, ADR 0039).

gregoreo's write pattern is narrow:

- **Many small synced appends.** Every acknowledged batch is one record
  appended to the tenant's WAL, followed by one `fdatasync` (group commit,
  ADR 0013). A busy shard syncs often, and each sync carries little data.
- **No parallel writes.** `ingest` is the only process that writes the WAL
  (ADR 0032), a tenant's WAL is append-only, and a group commit turns
  concurrent requests into one sequential append. Closed segments are
  written once, by compaction, and never rewritten.

Options:

1. **ext4.** The most widely deployed Linux filesystem, with the most
   exercised `fsync` semantics. Its journal (jbd2) handles frequent small
   commits well, and its fast commits (Linux 5.10 or later) log a small
   logical record per commit instead of whole metadata blocks, which suits
   many small syncs.
2. **XFS.** Strong for large files and parallel I/O. Neither is
   gregoreo's load.
3. **Copy-on-write filesystems (btrfs, ZFS).** Every overwrite moves
   blocks, a sync has historically cost more, and their checksums repeat
   the CRCs gregoreo already keeps on every record and block.
4. **Network filesystems (NFS and others).** Weaker guarantees for `fsync`
   and for locks: the WAL's promise would not hold.

## Decision

ext4 is the recommended filesystem for the data directory. The reason is
the write pattern above: many small synced appends and no parallel writes.

gregoreo does not check the filesystem. A check at start, refusing
anything but ext4, was considered and is not made for now. The tests,
LazyFS and the development container run on tmpfs, overlayfs, FUSE and
XFS, so a refusal would need a seam that those runs use, and the
recommendation costs nothing meanwhile.

## Consequences

- The README's quick start states the recommendation and its reason.
- Running on another filesystem is not refused. The durability promises
  are tested over LazyFS, not over every filesystem; on a network or
  copy-on-write filesystem they are untested.
- What would change the decision: a measurement showing another
  filesystem syncs gregoreo's load with fewer journal or device writes, or
  a deployment that needs a refusal rather than a recommendation (then the
  check at start, with its test seam, gets its own ADR).
- No numbers are claimed here. Comparing ext4 with and without fast
  commits, by journal and device writes counted with `blktrace`, is left
  for the Rust version, which is the one tuned for speed (ADR 0036).
