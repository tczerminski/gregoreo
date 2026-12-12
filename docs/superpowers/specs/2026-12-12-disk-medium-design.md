# The disk medium: segments, snapshots and retention on real files

Status: draft for the user's approval, 2026-12-12. The builder check is done and its answers are below.

## Why

Segments, segment snapshots, the series catalog, retention, dropping
series and the audit log all live in `TenantLog` over the `Medium` port.
Today the only medium is `MemoryMedium` (ADR 0023: "a disk medium comes
later"). So `serve` runs on something else: `open_store` is `WalEventLog`
over one `WriteAheadLog` file. That file has no segments, no snapshots,
no retention, no audit and no series catalog. Everything those ADRs
promise is proven on the model and absent in production.

The next projects need real files: compacted segments (draft spec
`2026-12-12-segment-compaction-design.md`) and then cold storage. The
user's decision (2026-12-12): build the disk medium first, as its own
project.

## Goals

1. **`TenantLog` runs on disk** through a `DiskMedium`, with the same
   behaviour as on `MemoryMedium`. Contract tests prove it.
2. **One write path.** `open_store`, `WalEventLog` and the single-file
   mode are removed (user's decision). `serve` always runs on `TenantLog`.
3. **A real entry point:** `python -m gregoreo serve`. It puts together
   the config, the log on disk and the HTTP server.
4. **Crash safety on a real filesystem.** A process killed at any moment
   (`kill -9`) recovers to a state the memory model also allows.

## Non-goals

- **Compacted segments and cold storage.** They come next.
- **More than one tenant per process.** That stays as today; sharding is
  ADR 0020.
- **The query process (ADR 0032).**
- **Windows.** POSIX semantics (rename, directory fsync) only. macOS and
  Linux are in CI.
- **Performance work** (ADR 0022). The benchmarks are rerun only because
  what they measure changes.

## Anti-goals

- **A file whose existence isn't durable.** Creating or deleting a file
  without syncing its directory can lose a whole segment, or bring back a
  deleted one, after a power cut.
- **A disk medium that differs from the model.** Any behaviour the
  contract tests don't pin down is a bug waiting to happen.
- **Two log implementations kept in step.** This is why the single file
  goes.

## Approaches

- **Chosen: a `DiskMedium` as a directory of `WriteAheadLog` files.**
  This is what the `Medium` port was shaped for (ADR 0023). `WriteAheadLog`
  is already a disk `RecordFile` with the same rules as the memory one.
- **Rejected: one big file with segments inside.** Retention couldn't
  delete files, and freeing space in the middle of a file is a filesystem
  feature we would have to rebuild.
- **Rejected: an embedded engine (SQLite, LMDB).** It would be a second
  source of truth beside the WAL, and its crash model is not ours to test.
- **Rejected: `mmap` for writes.** When bytes become durable is then up to
  the kernel, not to an explicit sync, which breaks "acknowledged means
  durable".

## Design

Calls marked *(my call)* were settled without the user and are listed
for review.

### `WriteAheadLog` gains a base

A segment's first record has LSN `base`, and an LSN is a byte offset with
the header included (ADR 0023). `WriteAheadLog(path, base=0)` keeps all
its rules: recover, cut a torn tail, sync each append.

**The base lives in the file's name, not in the file** *(my call, after
the builder check)*. Segments are already named by their start
(`wal/<start:020d>.seg`). `DiskMedium` derives the base from the name,
and refuses an `open(name, base)` whose base disagrees. The other option
was a small header in the file. It was rejected because the disk size
would then differ from the model's on every file: `size()` feeds
`max_disk_bytes`, and the shared contract asserts `size() == end`. Either
the contract or the meaning of `size()` would have to change, and both
are exactly the divergence the anti-goals forbid. A compacted segment
(the next project) is a different format, with its own header that holds
its start, so it doesn't need the name.

### `DiskMedium`

`DiskMedium(directory)` implements `Medium`:

- **`names()`** lists the record files under the directory, sorted, with
  names as `TenantLog` uses them. Names hold a subdirectory: `wal/...seg`,
  plus `series.<lsn>.catalog` and `audit.log`. A name maps to a path
  relative to the directory.
- **`open(name, base)`** opens or creates a `WriteAheadLog`. Creating a
  file syncs its directory, and creates and syncs `wal/` itself the first
  time.
- **`delete(name)`** unlinks the file and syncs its directory.
- **`size(name)`** returns the file's size in bytes.

**One writer per data directory** *(my call)*. `DiskMedium` takes an
exclusive `flock` on the data directory itself, and holds it for as long
as it is open. That creates no lock file. A second `serve` on the same
directory refuses to start, which gets a test. The lock is on the writer
only, so a future compaction child or query process can still read. The
alternative, a lock file, would have been a new file.

Files that are not record files are refused or ignored. *(The builder
decides which, with a test.)* An unknown file in the data directory
should not crash `serve`.

### What stays the model's job

`MemoryMedium` keeps its crash model (`crash`, `tear`, `fail_after`) for
the fast exhaustive sweeps. The disk is proven two ways:

- **Contract tests.** The same suite runs over `MemoryMedium` and
  `DiskMedium`: names, open with base, reopen, append, read, recover, a
  torn tail, delete, size, and a closed handle refusing. It is extended
  from the existing `tests/test_medium_contract.py`.
- **A crash sweep at the system-call level** *(the user agreed,
  2026-12-12)*. `DiskMedium` makes its system calls (`open`, `write`,
  `fsync`, `unlink`, directory sync, `flock`) through an injectable
  file-operations object. In tests that object keeps unsynced data
  apart, and on a simulated crash drops it, the way a power cut drops
  the page cache. `for_each_failure` then sweeps every system call. This
  is cheap and runs everywhere. It proves our calls, not the
  filesystem's behaviour.
- **LazyFS in a container, Linux only** *(the user agreed, 2026-12-12)*.
  LazyFS is a FUSE filesystem with its own page cache that can drop
  unsynced data on command. Jepsen uses it. A container on Podman (and a
  Linux-only CI job) runs the store over LazyFS, drops the cache at
  random points, and recovers. This catches what the sweep above can't:
  how a real filesystem treats an unsynced directory entry. It is the
  plan's last task. The builder checks LazyFS's current control
  interface and image before planning it. dm-log-writes was rejected: it
  needs root and loop devices, and its cost is not worth the difference.
- **Crash tests by killing a process.** A child process runs a store on a
  `DiskMedium`, writing batches, rolling, running retention and dropping
  series, and is killed with SIGKILL at random points. A real test kills
  the process, but cannot cut the power, so it doesn't drop the page
  cache. That limit is accepted and noted in the ADR. After each kill,
  recovery must succeed, and the recovered state must be one that a
  `MemoryMedium` run of the same operations allows: every acknowledged
  batch present, and nothing that was never written. *(My call: N kills
  per CI run, with seeds, kept within the CI time budget.)*

### The entry point

`python -m gregoreo serve --config <dir> --data <dir> [--host] [--port]`.

- **Two directories.** `--config` is the tenant's config directory as
  `load_config` reads it (`tenant.json`, `checks/*.json`; ADR 0026 calls
  it the config repo). `--data` is where the log lives. *(My call:
  separate, because the config is a git repo you review, and data must
  never land in it. Options were one directory with a `wal/` inside it,
  which mixes data with config, or this.)*
- **Same config semantics.** The config's checks, HA and retention go to
  `TimeSeriesStore` and `TenantLog` (`segment_size`, the retention TTL,
  `max_disk_bytes`) exactly as the container tests' `open_memory_store`
  path does today.
- **The notifier.** It always refuses: `notify()` raises *(the user's
  decision, 2026-12-12, option B)*. There is no real notifier in the code
  yet. The default `Silent` would write every alert transition as
  `Delivered` to nobody, and that is permanent: after a real notifier is
  plugged in, those alerts would never go out. With a refusing notifier,
  alerts stay pending, and `/status` shows `delivery_failing` (ADR 0038).
  Nothing is lost, and everything goes out once a real notifier exists.
  That notifier is its own project. The rejected options were refusing to
  start when there are checks (then `serve` is useless with checks) and a
  minimal webhook now (routing comes later in the vision).
- **Exit codes** as today: 70 on a log failure (fail-stop).
- **Composition root.** `open_store` is replaced by one that takes a
  `Medium` (`open_tenant_store(medium, config, notifier, ...)` or similar;
  the name is the builder's). `open_memory_store` becomes that root with a
  `MemoryMedium`.

### Removing the single file

- Remove `open_store`, `WalEventLog`, its tests, and the "disk" variant of
  the container tests.
- Behaviour that only `WalEventLog` had either moves to `TenantLog` or is
  dropped, each with a line in the ADR.
- `bench/runner.py` and `bench/stack_node.py` move to the new root on a
  `DiskMedium` in a temporary directory.
- Rerun the remote-write benchmark (ADR 0014's 2026-12-11 section)
  *(my call)*:
  - one run with the default config (64 MiB segments, 15-day TTL), to
    compare with 2026-12-11;
  - one run with small segments and a short TTL, labelled as such, so the
    cost of rolls, snapshots and retention shows.
  
  Record both and say what changed.

## Testing (ADR 0024)

- **Coverage.** 100% branch coverage with and without the fuzz file.
- **Contract tests over both media,** as above.
- **Crash tests by killing a process,** as above. They are tagged so that
  CI runs them, but they are not part of the plain coverage run if they
  are slow. *(The builder decides the marker. CI must run them on Linux
  and macOS.)*
- **Directory durability.** A test with a fault-injecting directory sync
  (monkeypatched `sync_directory`) shows that create and delete call it,
  and that a failure fails the store, and fails it before anything
  depends on the file.
- **Refusal tests.** Each new refusal has one, and each leaves the
  directory unchanged: a base mismatch, and an unknown file if that is
  refused.
- **The entry point.** Start a real process on port 0 with a config
  directory and a data directory. Write over remote write. Kill it. Start
  it again. Read back.
- **Container tests** (Prometheus and vmagent) run on the new composition
  root over a `DiskMedium` in a temporary directory, still inside the
  test process *(my call)*. About 26 uses depend on in-process hooks: the
  request log, `before_submit`, `after_write`, the `answer` override, a
  `Recorder` notifier and `on_fatal`. The real `python -m gregoreo serve`
  process is covered by the end-to-end test above. The in-memory variant
  of the container tests goes; the unit suites cover `MemoryMedium`.

## Documentation

- **A new ADR, "the disk medium".** It refines ADR 0023 and supersedes the
  single-file mode. It records the base decision, the directory sync
  rule, the two directories, what killing a process can't test, and the
  benchmark rerun.
- **README:** how to run `serve`.
- **event-storming and Miro:** only if the flow changes. The medium is
  below the domain.

## Left to the builder

- Whether an unknown file in the data directory is ignored or refused.
- The name of the composition root.
- The crash-test harness (`multiprocessing` or `subprocess`), the number
  of kills, and the marker.

## Corrections after build

Added 2026-12-12, after Tasks 1 to 5. The text above is kept as approved;
[ADR 0039](../../adr/0039-the-disk-medium.md) records what was built.

- **LazyFS does not model directory entries.** The claim above that it
  "catches what the sweep above can't: how a real filesystem treats an
  unsynced directory entry" is wrong. LazyFS caches file data only: its
  `create`, `unlink` and `mkdir` pass straight through, and it has no
  `fsyncdir`. A mutant that skips the directory sync after a create passed
  all 15 cuts. A missing directory sync is caught only by the system-call
  sweep (`CachingOps`, which models directory entries). LazyFS's teeth are
  shown by a segment-only fsync mutant that the acknowledgement rule
  catches.
- **The system-call sweep found a real bug**, which the spec did not
  foresee: `recover()` read unsynced page-cache data, the store built on
  it, and a power cut then left a gap between segments. `recover()` now
  syncs each non-strict file it read, once per file per start.
- **Unknown files are ignored and never deleted** (the builder's choice
  left open above). `open()` refuses names outside `TenantLog`'s set.
- **The root is synced once when `DiskMedium` opens**, besides the
  directory syncs listed above. A failed fsync poisons the WAL handle
  (fsyncgate).
- **Exit codes are more than "70 on a log failure":** 2 for usage, bad
  directories, a directory in use or a port in use; 70 also for an
  `OSError` while the store opens; 65 (`EX_DATAERR`) for `WalCorrupted`
  while the store opens (the user's decision, 2026-12-12); 1 otherwise.
- **The crash test's rule** is "every acknowledged batch present, or
  missing only as a prefix that retention deleted", not "every
  acknowledged batch present": the kill test runs retention, which
  deletes acknowledged data by design.
- **Not tested:** a second `serve` during a fail-stop drain. It would need
  a filesystem that fills up on command; by construction the `flock` is
  held until `os._exit(70)`.
