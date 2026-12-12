# 23. Core first, over a storage medium port

- Status: Accepted; refined by [0039](0039-the-disk-medium.md) (the disk
  medium, and two more crash-test levels below the model)
- Date: 2026-12-10

## Context

Retention and snapshots (segments, a catalog, truncation) are the next
feature. Built straight on files, every test needs a directory, and the
crashes that matter (a power cut between "record durable" and "act on it")
can only be provoked by killing processes.

## Decision

- **The core is written in memory, over a `Medium` port.** A `Medium` is a
  flat set of named `RecordFile`s. `RecordFile` is the surface
  `WriteAheadLog` already has (`recover`, `read`, `append`, `end`, `close`),
  so the WAL is a `RecordFile` unchanged. A disk medium comes later.
  (It came: `DiskMedium`, ADR 0039. The WAL gained a base, taken from
  the file name.)
- **LSN arithmetic is identical across media.** An LSN is a byte offset,
  header included; a file may start at a `base`, its first record's LSN.
- **The memory medium models crashes.** `crash()` returns what a restart
  sees (everything appended is durable, torn tails stay torn, old handles
  die), `tear(name)` leaves a torn record, `fail_after(n)` makes the n-th
  append raise `SimulatedCrash` before storing anything. (Refined by
  [0024](0024-tested-like-sqlite.md): `fail_after(n, torn=True)` leaves a
  torn record instead, and after the failure the medium is dead, so no
  write can follow it.) Recovery follows the disk rules: a torn record that
  is last is cut, one followed by a valid record is `WalCorrupted`.
- **Contract tests run against both** the memory file and `WriteAheadLog`, so
  the disk medium has to prove it behaves like the model.

## Options

- **A plain list as the memory log.** Simple, but it hides the bugs we care
  about: acting before the record is durable, or trusting a half-written
  record. Nothing in it can fail or tear.
- **Temp directories in every test.** Real, but slow, and a torn write still
  has to be faked by hand each time.
- **Mocking the WAL per test.** Each test would encode its own idea of
  recovery, and they would drift from the real one.

## Consequences

- The model can be wrong about the disk; the shared contract tests are what
  keep it honest, and must grow with every rule the core relies on.
- `WriteAheadLog` is not modified; it is only checked against the protocol.
  (Superseded by 0039: it gained a base, system calls through `FileOps`,
  `O_APPEND` with a size check, and a handle poisoned by a failed fsync.)
