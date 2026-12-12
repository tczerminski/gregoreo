# Disk medium Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Run `TenantLog` (segments, snapshots, catalog, retention, audit) on real files through a `DiskMedium`, remove the single-file mode, and give gregoreo a real entry point: `python -m gregoreo serve`.

**Architecture:**
- `WriteAheadLog` gains a `base`.
- `DiskMedium` is a directory of `WriteAheadLog` files that implements the `Medium` port:
  - it syncs the directory on every create and delete;
  - it holds an `flock` on the directory, so there is only one writer;
  - its system calls go through an injectable file-ops object, so tests can simulate losing unsynced data.
- One composition root takes a `Medium` and a `Config`. `serve` always runs on it, with a notifier that always refuses.
- Crash safety is proven four ways:
  - contract tests over both media;
  - a system-call crash sweep;
  - `kill -9` of a child process;
  - LazyFS in a Linux container.

**Tech Stack:** Python 3.14 stdlib (`os`, `fcntl`, `argparse`), pytest, Hypothesis, testcontainers on Podman (Docker on CI).

**Spec:** docs/superpowers/specs/2026-12-12-disk-medium-design.md. Read it whole. Every *(my call)* and every user decision in it is binding.

## Global Constraints

- **Base and file names.**
  - The base lives in the file's name, never in a header. `DiskMedium` gets the base from the name through a `base_of(name) -> int` that `TenantLog` provides.
  - On disk, a file's size equals its record bytes, so `size(name) == end - base`, exactly as for `MemoryMedium`.
  - An `open(name, base)` whose base disagrees with the name raises `ValueError`. That is the existing `MemoryMedium` rule.
- **Durability.**
  - Every file create and every unlink is followed by `sync_directory` of the file's directory. `wal/` is created, then synced, along with its parent.
  - The fsync policy is unchanged: every append is synced, with `F_FULLFSYNC` on macOS (`wal.sync`).
- **One writer.** `DiskMedium` holds an exclusive, non-blocking `fcntl.flock` on the data directory's fd while it is open. A second open of the same directory raises a clear error. No lock file is created.
- **One write path.** `open_store`, `WalEventLog` and every single-file code path are removed. Nothing is deployed, so there is no migration.
- **Notifier.** `serve` uses a notifier whose `notify()` always raises (user's decision, option B). The default `Silent` is never used by `serve`.
- **Entry point.** `python -m gregoreo serve --config <dir> --data <dir> [--host 127.0.0.1] [--port 8428]`.
  - Config and data are separate directories.
  - A log failure exits with code 70, as today.
  - One tenant per process.
- **POSIX only.** CI runs on Linux and macOS. The LazyFS job runs on Linux only.
- **ADR 0024.**
  - 100% branch coverage with `uv run pytest` and with `uv run pytest --ignore=tests/test_fuzz_decoders.py`.
  - A refusal test for each refusal, showing the directory unchanged.
  - `for_each_failure` sweeps.
  - Why-comments that name the options.
  - `ruff check` and `ruff format --check` pass.
- Commit trailer: `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. Never push.

## Review Focus

1. **`--data` problems.** The directory is missing, not writable, or a file rather than a directory. Expect a clear message, a nonzero exit before the server binds, and nothing created. (Task 4)
2. **A second `serve` on the same data directory,** including one started while the first is still draining after a fail-stop. It must refuse, and change nothing. (Tasks 1 and 4)
3. **The disk fills up (ENOSPC) during an append or a roll.** Expect fail-stop with exit 70, then a recovery that succeeds with every acknowledged batch present. (Tasks 2 and 4)
4. **Stray files in the data directory** (an editor's swap file, `.DS_Store`, a leftover from another tool). `serve` neither crashes on them nor deletes them. (Task 1)
5. **A restart with a changed config** (new checks, a different `segment_size`) on an existing data directory. It recovers as the memory model does: `ConfigApplied`, and the segment size takes effect at the next roll. (Task 3)

---

### Task 1: `WriteAheadLog` base and `DiskMedium`

**Files:**
- Modify: `gregoreo/infrastructure/wal.py`
  - `WriteAheadLog.__init__(path, base: int = 0, *, ops: FileOps | None = None)`. LSN = `base` + file offset. `end`, `read(start)`, `recover`, `cut_tail(at)` and `append` all work in LSNs.
- Create: `gregoreo/infrastructure/disk_medium.py`, which holds `FileOps` (the real system calls) and `DiskMedium`.
- Modify: `gregoreo/infrastructure/tenant_log.py`. Export `base_of(name: str) -> int`, which returns the segment's start for `segment_name(...)` names and 0 for every other name.
- Test: `tests/test_medium_contract.py` (extend), `tests/test_disk_medium.py` (new).

**Interfaces (produces):**
- `class FileOps`: thin methods over `os` and `fcntl`.
  - `open(path, flags, mode) -> int`, `write(fd, data) -> int`, `pread(fd, n, offset) -> bytes`, `fsync(fd)`, `truncate(fd, size)`, `unlink(path)`, `sync_directory(path)`, `listdir(path) -> list[str]`, `mkdir(path)`, `fstat_size(fd) -> int`, `lock(fd)`, `close(fd)`.
  - `WriteAheadLog` and `DiskMedium` make every system call through it. The default is the real one.
- `class DiskMedium(Medium)`:
  - `__init__(directory, base_of: Callable[[str], int] = lambda n: 0, *, ops: FileOps | None = None)`
  - `names() -> list[str]`, `open(name, base=0) -> WriteAheadLog`, `delete(name)`, `size(name) -> int`, `close()`.
- `class DirectoryLocked(Exception)`: raised when another process holds the lock.

**Decisions:**
- `names()` returns only record files `TenantLog` could have written: `wal/*.seg`, `series.*.catalog` and `audit.log`.
- Any other entry is **ignored** and never deleted (Review Focus 4). A why-comment explains why: refusing would turn `.DS_Store` into an outage.

- [ ] **Step 1: Write the failing tests.**
  - Every `MemoryMedium` contract test that applies (names, size, delete, base, torn tail, strict recovery, cut, corruption) is parametrized over `DiskMedium(tmp_path, base_of)`.
  - `test_base_mismatch_is_refused_and_changes_nothing` covers both media.
  - `test_size_is_record_bytes` covers both media.
  - `test_create_and_delete_sync_the_directory`: a recording `FileOps` shows `sync_directory` called after each create and each unlink, for `wal/` and for the root.
  - `test_a_second_disk_medium_on_the_directory_is_refused` checks that `DirectoryLocked` is raised and the directory is unchanged.
  - `test_stray_files_are_ignored_and_kept`.
  - `test_a_tenant_log_on_disk_survives_close_and_reopen`: rolls, a catalog generation and an audit, then the same `latest()`, `segments()` and `audit()` after reopening.
- [ ] **Step 2: Run them and watch them fail.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4:** Run the whole suite both ways, plus ruff, and reach 100%.
- [ ] **Step 5: Commit.**

### Task 2: A crash sweep at the system-call level

**Files:**
- Create: `tests/disk_faults.py`, containing `CachingOps(FileOps)`, a fault-injecting file-ops object.
- Test: `tests/test_disk_crashes.py` (new).

**Interfaces:**
- Consumes `FileOps` and `DiskMedium` from Task 1, and `for_each_failure` from `tests/faults.py`.
- Produces `CachingOps(root)`:
  - It keeps written-but-unsynced bytes, and created or unlinked directory entries that are not yet synced, apart from the durable state.
  - `crash() -> Path` returns a directory holding only what was durable: synced file contents, and directory entries whose directory was synced. Unsynced data is dropped as a power cut would drop it.
  - `fail_after(n)` makes the n-th system call raise `OSError`, with `ENOSPC` for writes (Review Focus 3).

- [ ] **Step 1: Write the failing tests.**
  - The scenario: a `TimeSeriesStore` on `DiskMedium(ops=CachingOps)` writes batches across several rolls, runs retention and a drop, and writes a catalog generation.
  - `test_every_system_call_crash_recovers`: `for_each_failure` over every system call. After `crash()`, the store recovers on the surviving directory, every acknowledged batch is present, and nothing unwritten appears.
  - `test_a_forgotten_directory_sync_is_caught`: a mutant `DiskMedium` that skips `sync_directory` on create makes the sweep fail. The test asserts it fails.
  - `test_enospc_fails_the_store_and_recovers`.
- [ ] **Step 2: Run them and watch them fail.**
- [ ] **Step 3: Implement `CachingOps`.**
- [ ] **Step 4: Run both suites and ruff.**
- [ ] **Step 5: Commit.**

### Task 3: One composition root; the single file goes

**Files:**
- Modify: `gregoreo/__init__.py`.
  - Remove `open_store`.
  - Add `open_tenant_store(medium: Medium, config: Config, notifier: Notifier, clock=None) -> TimeSeriesStore`. It builds `TenantLog(medium, config.segment_size, base_of=...)` with retention from the config, plus `TimeSeriesStore(..., ha=config.ha)` with `config.checks`.
  - `open_memory_store` becomes a thin call to it with a `MemoryMedium`.
- Modify: `gregoreo/application/delivery.py`. Add `Refusing(Notifier)`, whose `notify` raises `NotifierUnavailable("no notifier is configured")`. The why-comment cites the spec: `Silent` would mark alerts delivered to nobody, permanently.
- Remove: `WalEventLog` (`gregoreo/infrastructure/event_log.py`) and its tests. Behaviour only it had either moves to `TenantLog` or is dropped, each case listed in the report for the ADR.
- Modify: `bench/runner.py` and `bench/stack_node.py` to use `open_tenant_store(DiskMedium(tmp), ...)`.
- Modify: `tests/containers/conftest.py`. Replace the variants "disk" (single file) and "segments" (memory) with one: `open_tenant_store(DiskMedium(test tmp dir), ...)`, still in-process with every hook.

**Interfaces:**
- Produces `open_tenant_store`, `Refusing` and `NotifierUnavailable`.

- [ ] **Step 1: Write the failing tests.**
  - `test_open_tenant_store_runs_retention_and_rolls_from_the_config`.
  - `test_refusing_keeps_alerts_pending_and_status_shows_delivery_failing`, which uses the `/status` view from ADR 0038.
  - `test_a_changed_config_on_an_existing_directory_recovers_like_memory` (Review Focus 5).
  - Port every test that used `open_store`.
- [ ] **Step 2: Run them and watch them fail.**
- [ ] **Step 3: Implement and remove.**
- [ ] **Step 4:** Run both suites at 100%, then ruff. Run the container tests on Podman:
  `DOCKER_HOST=unix://$(podman machine inspect --format '{{.ConnectionInfo.PodmanSocket.Path}}') TESTCONTAINERS_RYUK_DISABLED=true GREGOREO_IT_REQUIRE_RUNTIME=1 uv run pytest -m containers --no-cov`
  Expected: all pass, except the existing xfail.
- [ ] **Step 5: Commit.**

### Task 4: `python -m gregoreo serve`, and crash tests by killing a process

**Files:**
- Create: `gregoreo/__main__.py`. It parses arguments with `argparse` and runs `load_config(--config)`, `DiskMedium(--data)`, `open_tenant_store(..., Refusing())` and `serve(store, host, port)`.
- Test: `tests/test_main.py` (new), `tests/test_kill9.py` (new). Mark them `@pytest.mark.process` if they are slow, and add that marker to `pyproject.toml` and to the CI jobs on both OSes.

Rules (Review Focus 1–3):
- **Errors before binding.** A missing, unwritable or non-directory `--data` or `--config` prints one line naming the path to stderr and exits 2 (argparse's code for usage errors) before binding. Nothing is created.
- **A locked data directory** prints "data directory in use" and exits 2.
- **A log failure** exits 70 (unchanged).

- [ ] **Step 1: Write the failing tests.**
  - `test_serve_end_to_end`:
    1. Start `python -m gregoreo serve` on port 0, using a config directory with one check and an empty data directory. Learn the port from a log line, or pass a free port.
    2. POST remote write and get 204, then GET `/status`.
    3. `kill -9` the process, start it again, and check that `/status` and a read-back of the data agree.
  - `test_bad_data_directory_exits_2_and_creates_nothing`.
  - `test_second_serve_on_the_same_data_exits_2`.
  - `test_kill9_at_random_points_recovers`. Seeded random kill times while a writer sends batches with rolls and retention. Each kill is followed by a restart. Every batch that got a 204 must be present, and nothing unacknowledged may appear beyond a single trailing batch whose answer was lost. Use about 20 kills per CI run.
- [ ] **Step 2: Run them and watch them fail.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4:** Run both suites, plus `-m process`, plus ruff.
- [ ] **Step 5: Commit.**

### Task 5: LazyFS in a Linux container

**Files:**
- Create: `tests/lazyfs/` with a Containerfile, which builds LazyFS from a pinned upstream release, and `test_lazyfs.py`, marked `lazyfs`.
- Modify: `.github/workflows/ci.yml`. Add a Linux-only job `lazyfs`.

**Before planning steps:** read LazyFS's current README for its control interface (the FIFO commands to clear the cache) and its build. Pin a version.

- [ ] **Step 1: Write the failing test.**
  - `test_power_cut_at_random_points_recovers`:
    1. Inside the container, run a store on `DiskMedium` over a LazyFS mount, writing batches, rolls and retention.
    2. At seeded random points, tell LazyFS to clear its cache, which drops unsynced data, then kill the process.
    3. Recover. Every acknowledged batch must be present.
  - Include one run with a deliberately broken `DiskMedium` that skips the directory sync, to show that LazyFS catches it.
- [ ] **Step 2:** Run it under Podman locally:
  `podman build` the image, then run with `--device /dev/fuse --cap-add SYS_ADMIN`.
- [ ] **Step 3: Implement the harness.**
- [ ] **Step 4:** Run the test. The CI job is green on a push only after the user agrees to push, so verify locally.
- [ ] **Step 5: Commit.**

### Task 6: Benchmarks and documentation

**Files:**
- Modify: `docs/adr/0014-*.md`. Add a section "Disk medium (2026-12-12)" with two runs:
  - the default config, comparable with 2026-12-11;
  - small segments and a short TTL, labelled.
  
  Report CPU, RSS, disk and latency as the existing sections do, and say what changed: segments, audit, snapshots at rolls.
- Create: `docs/adr/0039-the-disk-medium.md`. It refines 0023 and supersedes the single-file mode. It covers:
  - the base in the name and why;
  - the directory-sync rule;
  - `flock`;
  - the two directories;
  - the `Refusing` notifier;
  - the four test levels and what killing a process cannot test;
  - removed `WalEventLog` behaviour.
  
  Add a row to the index. Add "refined by 0039" to 0023.
- Modify: `README.md`, explaining how to run `serve`.
- Modify: `docs/event-storming.md`, only where it names the single file.

- [ ] **Step 1: Run the benchmarks.**
- [ ] **Step 2: Write the docs.**
- [ ] **Step 3:** Run `uv run pytest -q` and ruff.
- [ ] **Step 4: Commit.**
