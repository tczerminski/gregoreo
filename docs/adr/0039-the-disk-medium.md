# 39. The disk medium: a directory of WAL files, one composition root, `python -m gregoreo ingest`

- Status: Accepted; the macOS sync and CI removed, Linux only (0052);
  amended 2026-12-17: `cut_tail` refuses a poisoned handle too; amended
  2026-12-22 by [0072](0072-ingest-has-one-thread.md): no writer to drain;
  amended 2026-12-25 by [0038](0038-problems-are-facts.md):
  `DeliveryFailing` is now `DeliveryFailed`;
  amended 2026-12-25 by [0032](0032-serve-and-query-are-separate-processes.md): `Refusing` is gone
- Date: 2026-12-12
- Refines: [0023](0023-core-first-over-a-storage-medium.md) (the disk
  medium it promised, and the crash model it is tested against),
  [0024](0024-tested-like-sqlite.md) (two more test levels below the
  memory model; the container tests' "two logs" are one)
- Supersedes: the single-file mode (`open_store`, `WalEventLog`) that
  ADRs 0009, 0018, 0024, 0029, 0031, 0034 and 0038 describe. Those ADRs
  keep their text, with a note.

## Context

Segments, snapshots, the series catalog, retention, drops and the audit log
live in `TenantLog` over the `Medium` port (ADR 0023). Until now the only
medium was `MemoryMedium`. `ingest` ran on something else: `open_store` was
`WalEventLog` over one `WriteAheadLog` file, with no segments, no
snapshots, no retention, no audit and no catalog. Everything ADRs 0025 to
0031 promise was proven on the model and absent in production, and two log
implementations had to be kept in step. The next projects (compacted
segments, then cold storage) need real files.

## Options

- **A directory of `WriteAheadLog` files behind `Medium` (chosen).** What
  the port was shaped for (ADR 0023): `WriteAheadLog` is already a disk
  `RecordFile` with the memory one's rules.
- **One big file with segments inside.** Retention could not delete
  files, and freeing space in the middle of a file is a filesystem feature
  gregoreo would have to rebuild.
- **An embedded engine (SQLite, LMDB).** A second source of truth beside
  the WAL, with a crash model that is not ours to test.
- **`mmap` for writes.** When bytes become durable is then the kernel's
  choice, not an explicit sync's, which breaks "acknowledged means
  durable".

POSIX only (create, unlink, directory fsync, `flock`): macOS and Linux run
in CI; Windows is out of scope.

## Decision

### `DiskMedium` is a directory of `WriteAheadLog` files

`DiskMedium(directory, base_of)` implements `Medium` over the data
directory. A name is a path relative to it: `wal/<start:020d>.seg`,
`series.<lsn:020d>.catalog` and `audit.log`. Each file is a
`WriteAheadLog(path, base)`, with every rule it already had: sync each
append, cut a torn tail, refuse anything else (ADR 0003).

- **The base is in the file name, not in a header.** A segment's first
  LSN is its start, and segments were already named by it. `TenantLog`
  provides `base_of(name)`, and `DiskMedium` refuses an `open(name, base)`
  whose base disagrees with the name (`ValueError`, before any system
  call), also for a new file.
  - Why: on disk, `size(name)` must equal the record bytes,
    `end - base`, exactly as on `MemoryMedium`. `size()` feeds
    `max_disk_bytes` (ADR 0029), and the shared contract test asserts it.
  - The other option was a small header holding the base. Then every
    file's size would differ from the model's, and either the contract or
    the meaning of `size()` would have to change: the divergence between
    media that this ADR exists to prevent. A compacted segment (the next
    project) is another format, with a header of its own that can hold
    its start.
  - `read(start < base)` is `WalCorrupted`, as on the model.
- **Files are opened with `O_APPEND`, and `append` checks the size before
  every write.** `FileOps`, the injectable system-call surface (below),
  has `write(fd, data)` and no positioned write, so the old `pwritev` at
  the LSN became an append.
  - The risk: after a short write or a failed sync, an `O_APPEND` write
    would land at an offset its LSN doesn't name. Recovery would cut it
    as a torn tail, and an acknowledged record would be lost.
  - So `append` asserts `fstat_size(fd) == end - base` first, and after a
    failed append the handle refuses further appends until `recover()`.
    The cost is one `fstat` per append, next to the sync.
  - Options were a `pwrite` method on `FileOps` (small to add later) or
    this, which matches an append-only log.
- **Every create and every unlink is followed by a sync of its directory.**
  A file whose directory entry isn't durable can vanish after a power cut
  (a whole segment, or the catalog) or come back (a segment retention
  deleted).
  - The WAL syncs the parent directory after it creates a file;
    `delete()` unlinks, then syncs the parent.
  - The root is synced twice per medium at most. First, when `DiskMedium`
    opens, right after the lock: a dead process may have created
    `audit.log` or a catalog without syncing the root. The other option
    was to rely on `TenantLog`'s open order to cover it implicitly.
    Second, on the first `wal/` open in the medium, which makes `wal/` (an
    existing one is fine), then syncs `wal/` and the root, since `wal/`
    may be a new entry in it. `wal/` itself is synced there once per
    medium, and after that by each create or unlink inside it.
  - Files are synced with `F_FULLFSYNC` on macOS, `fdatasync` on Linux
    (`wal.sync`), as before.
  - Directories are synced with `F_FULLFSYNC` on macOS too, `fsync` on
    Linux (`wal.sync_directory`), on an fd opened `O_RDONLY | O_DIRECTORY
    | O_CLOEXEC`. A plain `fsync` on macOS hands the entry to the drive but
    leaves it in the drive's cache. That was fine while a directory sync
    only made a create durable, but retention's unlinks and a catalog
    generation's delete now rely on it too: a deleted segment that comes
    back after a power cut beside a newer catalog generation is a store
    that can't start. `O_DIRECTORY` makes a file where a directory should be
    (a stray `wal`) an error instead of a file synced in its place.
- **One writer: an `flock` on the data directory.** `DiskMedium` opens the
  directory `O_RDONLY | O_DIRECTORY` and takes `flock(LOCK_EX | LOCK_NB)`
  on that fd for as long as it is open. A second open raises
  `DirectoryLocked`; `ingest` turns it into exit 2.
  - No lock file is created. The option was a lock file, which would be
    one more file in the data directory, and one a crash can leave behind.
  - The lock is only on writers. A future compaction child or query
    process can still read.
  - The kernel releases it when the process dies, also on `kill -9` or
    `os._exit(70)`.
- **Stray files are ignored and never deleted.** `names()` lists only the
  three name patterns above. An editor's swap file, `.DS_Store` or another
  tool's leftover is invisible to it, so `ingest` neither crashes on it nor
  deletes it. `open()` refuses a name outside the set (`ValueError`), so
  such a file can't be written either, and `../x` can't escape the
  directory. The option was refusing to start on one, which would make a
  `.DS_Store` an outage.
- **A closed handle refuses every call.** `close()` on a `WriteAheadLog`
  marks it closed before closing the fd, a second `close()` does nothing,
  and `end`, `append`, `read`, `recover` and `cut_tail` raise
  `RuntimeError("WAL closed")`. Why: a closed fd's number is reused by the
  next open in the process, which may be another segment or the medium's
  lock, so a use after close would act on that file. `MemoryRecordFile`
  refuses the same way, and the shared contract tests say so. The option
  was setting the fd to -1, which only fails the calls that reach the
  system.
- **A missing data directory is an error, not something to create.**
  `DiskMedium` raises `FileNotFoundError` or `NotADirectoryError`, and
  creates nothing. A typo in `--data` must not start an empty store.

### fsyncgate: a failed fsync poisons the handle

Any failed `fsync` (in `append`, or in the truncate of `recover` or
`cut_tail`) poisons that `WriteAheadLog` handle. After it, `append`,
`read`, `recover` and `cut_tail` raise "a sync failed; only a new process
may reopen this file".

- Why: on Linux, a failed fsync may mark the dirty pages clean. A retried
  fsync then succeeds with nothing written, and the process believes data
  is durable that is not (PostgreSQL's "fsyncgate", 2018; PostgreSQL now
  panics on it).
- Rejected: retrying the sync (exactly the bug above) and recovering in
  place in the same process (it reads the page cache, which may hold what
  the disk lost).
- The writer fail-stops on the error anyway (exit 70); the poison makes
  sure nothing in the process writes through that handle in the meantime.

### The bug the crash sweep found: `recover()` trusted the page cache

- **What happened.** A writer is killed between its write and its fsync
  (a plain `kill -9` does it), or its fsync fails. The record is in the
  page cache, not on disk. The restart's `recover()` reads it as part of
  the log, and the store builds on it. Its segment was full, so the store
  rolled at once, and nothing ever synced the old segment again. A power
  cut then left a gap between the two segments: `WalCorrupted('segment 0
  ends at 166, not 293')`, a store that cannot start.
- **The fix.** `recover()` syncs each non-strict file it read, once per
  file per start. The torn-tail path already synced through its truncate.
- **Strict (closed) segments are skipped.** Every append to them was
  synced, and the restart that last found one active synced it before
  rolling past it. On macOS `F_FULLFSYNC` flushes the drive's cache even
  when nothing is dirty, so syncing every closed segment at each start
  would cost real time for nothing.
- **A stale catalog generation is read for its header only.** An older
  generation left by a crash before its delete is checked for its log id
  and then deleted; reading it to its end would sync it, a drive flush on
  macOS for a file about to go. `strict=True` was the other option: no
  sync, but it reads the whole file and refuses the start over damage in
  a file of which only the header matters. A partial newer generation is
  still read to its end, since only its end shows it has no
  `CATALOG_END`; that one sync happens on the start after a crash in a
  compaction, not on every start.
- Rejected: syncing only before a roll. It covers the case that was found
  and leaves the others (a read-back that acts on the record without a
  roll) open.
- Its limit: if the kernel already marked the pages clean after a failed
  fsync, a later fsync has nothing to write. No userspace fix of this
  kind covers that, short of `O_DIRECT` reads.

### One composition root: `open_tenant_store(medium, config, notifier, clock=None, *, projections=())`

It builds `TenantLog(medium, config.segment_size)` and a
`TimeSeriesStore` with the config's retention, HA and checks.
`open_memory_store` delegates to the same private builder, which owns the
`MalformedState` → `WalCorrupted` translation and closes the log on any
failure.

- **`open_store` and `WalEventLog` are removed.** There is one write path.
  Nothing is deployed, so there is no migration. What only `WalEventLog`
  did, and where it went:

  | `WalEventLog` behaviour | Fate |
  |---|---|
  | One file at a path (`wal.bin`) | Dropped: the data directory holds `wal/*.seg`, `series.<lsn>.catalog` and `audit.log` |
  | The file was created if missing | Dropped: `DiskMedium` refuses a missing directory; `ingest` exits 2 |
  | Never rolls, no segments | Dropped: a very large `segment_size` gives the same on `TenantLog` |
  | No snapshots, a full replay from no state | Dropped for real logs. The `EventLog` port still allows None (the benchmark's memory log, test fakes), so the store's None paths stay |
  | `next_series_id()` always 0 | Dropped: `TenantLog` derives it from the catalog |
  | No audit log | Dropped: every store keeps `audit.log`, which ends ADR 0031's single-file exception |
  | `encode` without the catalog-size check | Dropped: `TenantLog.encode` checks it |
  | The torn tail cut in `finish_recovery`, after the reader passed | Already in `TenantLog`; nothing moved |
  | No retention (`open_store` passed none) | Moved to the root: `open_tenant_store` always applies `config.retention` |
  | No lock: two processes could open one file | Replaced by the `flock` |
  | A default `Silent` notifier | Dropped: a notifier is required, `ingest` passes `Refusing` |
  | No `MalformedState` translation | Now in the one builder, for every root |
  | Appends accepted before `finish_recovery` with no torn tail (ADR 0038) | Gone with the class; `TenantLog` refuses |

- **Whoever opens the medium closes it.** Closing the store closes the
  log's files, not the medium:
  `with DiskMedium(...) as m, open_tenant_store(m, ...) as s:`. The option
  was an ownership flag, which would need a `close` on the `Medium` port,
  and `MemoryMedium` has none.
- **A `Config`'s checks are stateful.** `SeriesCheck` keeps its alert
  state in the instance, so two stores opened with one `Config` object
  share it, and the second store's replay corrupts the first's state (a
  test hit this as a `KeyError` on reopen). Each store needs a fresh
  `Config` from `load_config`. `ingest` loads it once per process, so
  production is fine today. It is a latent hazard for an in-process
  reopen, or for a config reload that reuses check objects. The guard,
  when one is needed: `Config` holds check *specs* (the parsed JSON) or
  *factories*, and each store builds its own instances. Documented in the
  docstrings for now.
- **A notifier of None is refused** (`TypeError`, before anything is
  built). There is no default: the obvious default, `Silent`, is
  permanent (below).

### `ingest`'s notifier is `Refusing` (decided, option B)

There is no real notifier in the code yet. `Refusing.notify()` raises
`NotifierUnavailable("no notifier is configured")`.

- **Why not `Silent`.** It would write every alert transition as
  `Delivered` to nobody, and a `Delivered` is permanent: once a real
  notifier is plugged in, those alerts would never go out.
- **With `Refusing`, alerts stay pending**, delivery never skips (ADR
  0006), and `/status` shows `delivery_failing` (ADR 0038). Nothing is
  lost; everything goes out once a real notifier exists.
- Rejected: refusing to start when the config has checks (then `ingest`
  is useless with checks), and a minimal webhook now (routing comes later
  in the vision, and would be built twice).
- **Logging.** A failed delivery round logs "notifier failed; N
  transition(s) stay pending" with its traceback at WARNING when it writes
  `DeliveryFailing` (an outage starts), and on the first failed round of
  each process (a restart into an outage already open in the log writes no
  new `DeliveryFailing`, but the operator must still hear of it). Every
  other failed round logs at DEBUG. Rejected: a traceback every round (with
  `Refusing` that is every batch once an alert is pending) and rate
  limiting by time (a clock the store otherwise doesn't need).

### `python -m gregoreo ingest --config DIR --data DIR [--host 127.0.0.1] [--port 8428]`

`load_config(--config)`, then `DiskMedium(--data, base_of)`, then
`open_tenant_store(medium, config, Refusing())`, then `serve` (the HTTP
server and the writer). One tenant per process.

- **Config and data are separate directories.** `--config` is the
  tenant's config repo (ADR 0026): reviewed, in git. Data must never land
  in it. The option was one directory with a `wal/` inside, mixing the
  two. So `--data` equal to `--config` or inside it (paths resolved, so a
  symlink can't hide it) exits 2 before anything is opened.
- **`--config` must exist and be a directory.** `load_config` reads a
  missing directory as an empty config, so without the check a typo would
  ingest the defaults with no checks.
- **Its only output is one line on stderr once bound:** `gregoreo
  listening on HOST:PORT`, flushed; with `--port 0` it names the port
  chosen. (The store's own WARNING lines, above, also go to stderr.)
- **Exit codes:**
  - **0** after SIGTERM or SIGINT. The handler starts a thread that calls
    `server.shutdown()`, so `ingest` returns normally: the writer drains,
    the store closes, then the medium. Rejected: `SystemExit` from the
    handler (it can cut `ingest`'s cleanup short) and `shutdown()` inline
    (it deadlocks on the `serve_forever` thread).
  - **2** when `ingest` can't start with what it was given, before it
    binds, with one line on stderr and nothing created: argparse's usage
    errors; a missing, unreadable or invalid `--config`; `--data` inside
    `--config`; `data directory in use: PATH`; a port in use (`cannot
    listen on HOST:PORT: ...`); and an `OSError` while the medium or the
    store opens whose errno says the path can't work as given: `ENOENT`,
    `ENOTDIR` (`--data` a file, or a file named `wal` in it), `EACCES`,
    `EPERM`, `EROFS`. Writability is found by trying the first create,
    not by `os.access`. A file named `wal` is refused by `names()`, which
    recovery calls before it creates anything.
  - **70** (`EX_SOFTWARE`) after a log failure at runtime: fail-stop
    through the writer, so a supervisor restarts the process and recovery
    replays the log. Also for every other `OSError` while the medium or
    the store opens (`EIO`, `ENOSPC`), wherever it is met first, the
    root's sync included: that is the disk failing, as under a batch, and
    wants the same supervisor policy.
  - **The boundary is the errno, not the call.** Before, any `OSError`
    from the medium's open was 2 and any from the store's open was 70,
    so the same EIO gave 2 or 70 by which call met it, and a read-only
    mount or a stray `wal` file gave 70: a supervisor restarting into the
    same refusal forever. The option was keeping the split by call and
    adding exceptions to it.
  - **65** (`EX_DATAERR`) when recovery finds the log corrupted
    (`WalCorrupted` while the store opens: a bad CRC, a gap between
    segments, segments without a catalog), with one line on stderr naming
    the data directory and the damage. Decided on 2026-12-12.
    A restart can't repair a corrupted log, so the supervisor must stop
    and page a human. Options were 1 with the traceback (what it was: a
    supervisor that restarts on any nonzero exit loops forever) or 70
    (the same loop, by design, since 70 means "restart me"). A code of its
    own lets a supervisor list it as "don't restart", e.g. systemd's
    `RestartPreventExitStatus=65`.
  - **1**, with Python's traceback, for anything else.

### Four test levels, and what each can and cannot see

1. **Contract tests over both media** (`tests/test_medium_contract.py`).
   The same suite runs over `MemoryMedium`, a bare `WriteAheadLog` and a
   `DiskMedium` segment at base 1000: names, open with a base, reopen,
   append, read, recover, torn tails, strict mode, cut, delete, size,
   refusals. They pin the behaviour; they crash nothing.
2. **A power-cut sweep over every system call**
   (`tests/test_disk_crashes.py`, `tests/disk_faults.py`). `DiskMedium`
   and `WriteAheadLog` make every system call through `FileOps`.
   `CachingOps` is an in-memory POSIX filesystem with a page cache for
   **file data and for directory entries**: a create, unlink or mkdir is
   durable only after its directory is synced. `for_each_syscall_failure`
   cuts the power at call 1, 2, 3, ... (282 calls, with rolls, TTL deletes
   and a catalog generation), once cleanly and once torn, and checks the
   acknowledgement rule sample by sample. This is the level that **found
   the `recover()` bug** above, and the only one that sees a forgotten
   directory sync: three mutants (no sync after a create, after the `wal/`
   mkdir, after an unlink) each fail it. It proves our calls against the
   POSIX rules, not a real filesystem's behaviour.
   **The two-phase sweep** (`test_a_power_cut_inside_the_restart_after_a_power_cut_recovers`)
   puts the cut inside a recovery, which the sweep above never does (it
   starts from an empty directory, and its checks restart unfaulted).
   Phase 1 cuts the scenario once at a chosen point, cleanly and torn: the
   last batch's write (a torn tail), a new segment's snapshot (a newest
   segment without a whole snapshot), the directory sync after a TTL
   unlink and after a catalog generation's unlink (the file comes back),
   and a new generation before its end (a partial generation). Phase 2
   loads what the cut left into a `CachingOps` (`seed=`), and cuts the
   restart plus two batches that roll at every call, under the same rule:
   recovery's truncate and sync, `finish_recovery`'s deletes and the first
   roll after it. Each point first checks that an unfaulted restart makes
   the repair it needs. Chosen points, not every call of phase 1: the
   product is minutes, these are the cuts that leave a recovery something
   to repair. A restart that forgets its fsyncs fails it. It found no bug.
   Its limit: what phase 1 left is all durable when phase 2 starts (a power
   cut), so `recover()`'s own sync of page-cache data is not under test
   there; that is a kill's case, level 3.
3. **`kill -9` of real `ingest` processes** (`tests/test_kill9.py`, marker
   `process`, Linux and macOS in CI). 20 seeded kills, some during startup
   and recovery, with small segments and a 2 s TTL so retention deletes
   all the time, and one threshold check that fires on every host, so the
   kills also land among alert transitions, their audit, `DeliveryFailing`
   and check-state snapshots (the final `ingest` reports 503,
   `delivery_failing`). The LazyFS run below uses the same config. The **acknowledgement rule**: every acknowledged batch is
   present, or missing only as a prefix that retention deleted (stamped
   before `now - TTL`, and older than every acknowledged batch still
   found); nothing present was never sent; the in-flight batch may go
   either way. **It cannot drop the page cache:** the kernel keeps what
   the killed process wrote, so a missing fsync is invisible to it.
4. **LazyFS in a Linux container** (`tests/lazyfs/`, marker `lazyfs`,
   Linux CI only). LazyFS is a FUSE filesystem with its own page cache for
   file data. The driver freezes `ingest` (SIGSTOP), clears LazyFS's cache,
   then kills it: a power cut on a real kernel path. 15 cuts per run, the
   same acknowledgement rule. A mutant that syncs a segment only at
   rotation (the classic "sync on roll, not on append" bug) fails it with
   "acknowledged batch N is gone", so LazyFS plus the rule have teeth.

**What LazyFS does not catch.** It was expected to catch what the sweep
above can't: how a real filesystem treats an unsynced directory entry. It
does not. LazyFS models file data only: its `create`, `unlink`
and `mkdir` pass straight through to the underlying filesystem, and it has
no `fsyncdir` (FUSE turns the missing handler into success). A directory
entry is durable the moment it is made, so a missing directory sync can't
show up there; a mutant that skips it passed all 15 cuts. **A forgotten
directory sync is caught only by the `CachingOps` sweep** (level 2).
`tests/lazyfs/README.md` records how to bring the directory mutant back if
LazyFS ever models directory entries.

**Still untested: a second `ingest` during a fail-stop drain.** After a log
failure, `ingest` drains the writer and then calls `os._exit(70)`. A second
`ingest` started during the drain must refuse. By construction it does: the
medium is never closed by hand, so the `flock` is held until `os._exit`,
and the kernel releases it only then. A real test would need a filesystem
that fills up on command, which isn't portable.

## Consequences

- One write path. Everything ADRs 0025 to 0031 and 0038 describe now runs
  in production, on disk, and the container tests run on it (HA tests
  included, once each instead of twice).
- `ingest` with checks reports 503 at `/status` as soon as an alert is
  pending, until a real notifier exists. That is the intended signal.
- One extra fsync per non-strict file at each start (the `recover()` fix),
  one `fstat` per append, and directory syncs at every create and delete.
  The rerun benchmark (ADR 0014, "Disk medium (2026-12-12)") shows what
  segments, the audit and snapshots at rolls cost.
- The data directory's layout is now a format: `wal/<start:020d>.seg`,
  `series.<lsn:020d>.catalog`, `audit.log`. Changing it later needs a
  migration.
- A supervisor that restarts on failure should be told not to restart on
  65 (above); one that doesn't still loops, as it would have on 1.
- Amended 2026-12-17: until then `cut_tail` did not check the poison, so a
  cut after a failed sync truncated through the poisoned handle and synced
  again. A test that fails `os.fdatasync` itself with EIO found it; the cut
  now refuses like the other calls.
- The shared-`Config` hazard stays latent until a reload or in-process
  reopen exists; the guard is named above.

## Amendment (2026-12-22): no writer to drain

`ingest` has one thread (ADR [0072](0072-ingest-has-one-thread.md)). The exit codes
stay, and how two of them are reached changes:

- **0**: the signal handler sets a flag, and the loop ends after the request
  in hand. No thread calls `shutdown()`.
- **70** at runtime: `os._exit(70)` at once, with nothing drained and no
  answer sent. So there is no drain a second `ingest` could start in, and the
  untested case above is gone.

## Amended 2026-12-25: `Refusing` is gone

`ingest` sends nothing (ADR [0032](0032-serve-and-query-are-separate-processes.md)), so the
`Notifier` port, `Refusing`, `Silent` and `NotifierUnavailable` are deleted, with the WARNING
for a failed round. The composition root is `open_store(medium, config, clock, *, projections)`:
no notifier to require, and none to refuse as None.

`Refusing` was chosen so that no alert was marked delivered to nobody. That holds without it:
only a report writes a `Delivered`, and with nobody reporting every alert stays owed. What
`Refusing` added was a `DeliveryFailed` at the first alert, about a sending nobody had tried.
So `/status` no longer answers 503 as soon as an alert is owed: it answers 200 until a sender
reports a failure, a check is quarantined, or the oldest alert owed did not go out for 60 seconds (ADR
[0038](0038-problems-are-facts.md)).
