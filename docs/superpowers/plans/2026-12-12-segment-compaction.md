# Segment Compaction Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Every closed segment except the newest is rewritten, losslessly,
as a columnar `wal/<start>.col` record file that dashboards can read
selectively, without slowing the writer or adding a failure mode.

**Architecture:** A pure builder (`compacted.py` over `column_codec.py`)
turns a closed segment's records into `.col` records and back, byte for
byte. A child process runs the builder; the writer thread appends its
output to the medium between batches, syncs it, commits a
`SegmentCompacted` fact and deletes the `.seg`. Recovery accepts either
form and resolves a crash in between by the fact.

**Tech Stack:** Python 3.14 stdlib only (`compression.zstd`,
`concurrent.futures`/`multiprocessing`, `hashlib`), Hypothesis, pytest.

**Spec:** `docs/superpowers/specs/2026-12-12-segment-compaction-design.md`
(approved by the user 2026-12-12). Read it with this plan: its "Decided
with the user" and both "Settled ..." sections bind every task.

## Global Constraints

- Python 3.14, stdlib only: zstd is `compression.zstd`. No new dependency.
- Correct before fast; no optimizing Python (ADR 0022). Formats simple to
  port 1:1 to Rust (ADR 0036).
- Every float round-trips bit for bit: NaN payloads (Prometheus staleness
  markers), ±Inf, -0.0, subnormals.
- A WAL record payload is at most `MAX_PAYLOAD_SIZE` = 64 KiB (`wal.py`,
  ADR 0002). Every `.col` record obeys it; there is no second record format.
- Canonical bytes are the uncompressed column streams, not zstd frames.
  The physical hash is integrity of the file as written; the chain hash
  (sha256 over logical records, `tenant_log._hash_record`) is what stays
  reproducible.
- Only the writer thread changes the medium. The child process only reads.
- A recovery refusal leaves the medium exactly as found (ADR 0024, 0038);
  repairs happen in `finish_recovery`.
- Unknown files are ignored and never deleted (ADR 0039).
- 100% branch coverage, with and without `tests/test_fuzz_decoders.py`.
  Every decoder fuzzed: arbitrary bytes decode to something that
  re-encodes to the same (uncompressed) bytes, or raise `WalCorrupted`.
- Why-comments on every decision with its options (memory: why-comments
  and ADRs). `ruff check` and `ruff format --check` clean.
- Commits end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
  Stage files by name; never `git commit -a`.
- New record types (`event_log.RecordType`): `SEGMENT_COMPACTED = 21`,
  `COL_HEADER = 22`, `COL_BLOCK = 23`, `COL_RECORDS = 24`,
  `COL_FRAME = 25`, `COL_INDEX = 26`, `COL_END = 27`.
- Names: `wal/<start:020d>.col`; `base_of` gives it 0 (offsets in a `.col`
  are its own, like a catalog generation's).

## Review Focus

1. **A data directory from before this branch** (many `.seg`, no `.col`):
   it opens unchanged, and the backlog drains oldest first, one at a time,
   surviving a restart mid-backlog. Pinned in Task 7.
2. **Retention deletes the segment being compacted** (TTL or
   `RetentionForced`): the job is cancelled, the partial `.col` goes with
   it, a late child answer is dropped, nothing refuses. Pinned in Task 7.
3. **Extreme timestamps and values in one series**: negative timestamps,
   int64 extremes, equal consecutive timestamps from different series,
   a series with one sample, a segment with no sample at all (only its
   snapshot and facts). Pinned in Tasks 1 and 2.
4. **A `.col` of another log** (a copied directory) is refused, never
   deleted, complete or partial. Pinned in Task 4.
5. **An idle tenant** finishes a compaction it started: the child's answer
   alone gets the writer to write and commit it, with no batch arriving.
   Pinned in Task 8.

---

### Task 1: Column codec

**Files:**
- Create: `gregoreo/infrastructure/column_codec.py`
- Test: `tests/test_column_codec.py`, `tests/test_fuzz_decoders.py` (add)

**Interfaces:**
- Produces:
  - `encode_timestamps(ts: Sequence[int]) -> bytes`,
    `decode_timestamps(data: bytes, count: int) -> list[int]`: first value,
    then delta-of-delta, zigzag, LEB128 varints. Any int64.
  - `encode_values(values: Sequence[float]) -> bytes`,
    `decode_values(data: bytes, count: int) -> list[float]`: decimal
    (integer mantissa, exponent) where `float(decimal)` restores the exact
    bits, else the raw 8 bytes behind a flag; mantissas delta + zigzag +
    varint. Layout of flags is yours (per value or per run).
  - `encode_block(timestamps: Sequence[int], values: Sequence[float]) -> bytes`
    and `decode_block(payload: bytes) -> tuple[list[int], list[float]]`:
    count, then both streams, compressed with `compression.zstd` as one
    frame.
  - Every decoder raises `WalCorrupted` (from `wal.py`) on malformed input,
    including a zstd error, trailing bytes, and a count the data can't hold.

- [ ] **Step 1: Write the failing tests** in `tests/test_column_codec.py`:
  - `test_values_round_trip_bit_for_bit` (Hypothesis): any `float` drawn
    from `st.floats(allow_nan=True, allow_infinity=True, allow_subnormal=True)`
    **and** any float built from `st.integers(0, 2**64 - 1)` via
    `struct.unpack("<d", ...)` (so every NaN payload) — compare
    `struct.pack("<d", v)` of input and output, never `==`.
  - `test_decimal_values_are_smaller`: `[0.1 * i for i in range(1000)]`
    and `[float(i) for i in range(1000)]` encode to fewer than 3 bytes per
    value (proves the decimal path is taken, not raw).
  - `test_timestamps_round_trip` (Hypothesis): lists of `st.integers(-2**63, 2**63 - 1)`,
    including empty and length 1; plus a regular 15 s scrape over 1000
    samples encodes to at most 1 byte per timestamp after the first two.
  - `test_block_round_trip` (Hypothesis) over both.
  - `test_malformed_raises_walcorrupted`: truncated streams, a count larger
    than the data, trailing bytes, a non-zstd payload.
- [ ] **Step 2:** Add fuzz cases to `tests/test_fuzz_decoders.py`: for
  arbitrary bytes, `decode_timestamps`/`decode_values` either raise
  `WalCorrupted` or their output re-encodes to exactly the consumed input;
  `decode_block` either raises `WalCorrupted` or round-trips its streams.
  Decoders must reject non-canonical varints (overlong encodings) so the
  property holds.
- [ ] **Step 3: Run** `uv run pytest tests/test_column_codec.py -q --no-cov`. Expected: FAIL (module missing).
- [ ] **Step 4: Implement** `column_codec.py` with the why-comments the
  spec's "Encoding in the VictoriaMetrics style" bullet records (decimal
  vs Gorilla vs OpenZL).
- [ ] **Step 5: Run** `uv run pytest -q` and `uv run pytest -q --ignore=tests/test_fuzz_decoders.py`. Expected: PASS, 100%.
- [ ] **Step 6: Commit** `gregoreo/infrastructure/column_codec.py tests/test_column_codec.py tests/test_fuzz_decoders.py`.

### Task 2: The `.col` format: build and expand

**Files:**
- Create: `gregoreo/infrastructure/compacted.py`
- Modify: `gregoreo/infrastructure/event_log.py` (RecordType values from Global Constraints)
- Test: `tests/test_compacted.py`, `tests/test_fuzz_decoders.py` (add)

**Interfaces:**
- Consumes: Task 1's codec; `tenant_log.SegmentReader`, `_hash_record`;
  `event_log.decode_record`, `EntryType`.
- Produces (all pure, no medium):
  - `MAX_BLOCK_SAMPLES = 4096`.
  - `@dataclass(frozen=True) class BlockEntry: series_id: int; offset: int; count: int; min_ts: int; max_ts: int; min_value: float; max_value: float`
    (offset = the `COL_BLOCK` record's offset in the `.col`; min/max value
    ignore NaN, and are NaN if every value is).
  - `@dataclass(frozen=True) class ColIndex: log_id: bytes; start: int; end: int; prev_hash: bytes; chain_hash: bytes; min_ts: int | None; max_ts: int | None; blocks: tuple[BlockEntry, ...]`.
  - `@dataclass(frozen=True) class Built: records: list[tuple[int, bytes]]; physical_hash: bytes`.
  - `class CompactionFailed(Exception)`: the builder's own check failed.
  - `build(log_id: bytes, start: int, records: Sequence[tuple[int, int, bytes]]) -> Built`:
    `records` is the closed segment's `(lsn, rtype, payload)` from its
    first record (SEGMENT_HEADER) to its last. Emits, in order:
    `COL_HEADER` (format version 1, log id, start, end, prev_hash,
    chain_hash), the segment's SEGMENT_HEADER/SNAPSHOT*/SNAPSHOT_END
    records **verbatim with their own rtypes** (so `SegmentReader.read_head`
    reads a `.col`'s snapshot unchanged), then `COL_BLOCK`s, `COL_RECORDS`
    (non-sample entries and records), `COL_FRAME` (how to rebuild each
    record), `COL_INDEX` records, and `COL_END` (index's first offset,
    index record count, physical hash = sha256 over every `(offset, rtype,
    payload)` before it). Then rebuilds the logical records with `expand`
    and raises `CompactionFailed` unless they equal `records` exactly.
  - `expand(col: Iterable[tuple[int, int, bytes]]) -> Iterator[tuple[int, int, bytes]]`:
    the logical records `(lsn, rtype, payload)` at their segment LSNs,
    byte for byte; checks the physical hash and the chain hash; raises
    `WalCorrupted` on anything else (missing `COL_END`, wrong hash, a
    block that doesn't decode, a frame that points nowhere).
  - `read_index(col: Iterable[tuple[int, int, bytes]]) -> ColIndex`, and
    `read_block(payload: bytes) -> tuple[int, list[int], list[float]]`
    (series id, timestamps, values) for selective reads.
  - `is_complete(col: Sequence[tuple[int, int, bytes]]) -> bool`: ends with `COL_END`.
- Blocks: a series' samples are cut every `MAX_BLOCK_SAMPLES`, and a block
  whose payload exceeds `MAX_PAYLOAD_SIZE` is halved until it fits. The
  non-sample records, the frame and the index span as many records as they
  need. The frame's layout is yours; sample LSNs follow from rebuilding
  records at their LSNs.

- [ ] **Step 1: Write the failing tests** in `tests/test_compacted.py`:
  - `test_expand_rebuilds_every_record` (Hypothesis): build a real segment
    on a `MemoryMedium` through `TenantLog` from generated batches (samples
    of several series, definitions, HA leader changes, facts:
    `ConfigApplied`, `RetentionForced`, `CheckQuarantined`, `Delivered`,
    `SeriesDropped`), roll, read the closed segment's records, then
    `list(expand(built.records at offsets)) == records`.
  - `test_floats_survive` with NaN payloads, ±Inf, -0.0, subnormals.
  - `test_a_segment_without_samples` and `test_a_series_with_one_sample`
    (Review Focus 3), and timestamps at -2**63 and 2**63-1.
  - `test_busy_series_spans_blocks`: one series with 20 000 samples →
    ≥ 5 `COL_BLOCK`s, every record ≤ `MAX_PAYLOAD_SIZE`, index entries in
    time order without overlap.
  - `test_index_many_series`: 20 000 series → index spans > 1 record.
  - `test_snapshot_reads_through_segment_reader`: `SegmentReader` over the
    `.col` records returns the same head snapshot as over the `.seg`.
  - `test_build_refuses_a_mismatch`: monkeypatch `expand` to drop a record
    → `CompactionFailed`.
  - `test_expand_refuses`: each of missing `COL_END`, changed physical
    hash, changed block byte, changed chain hash → `WalCorrupted`.
  - `test_ratio`: a 15 s scrape of 100 series × 1000 samples of gauge-like
    decimals compacts to under 3 bytes per sample (WAL is ~25).
- [ ] **Step 2:** Fuzz `expand`, `read_index`, `read_block` over arbitrary
  record sequences: `WalCorrupted` or a consistent result.
- [ ] **Step 3: Run** `uv run pytest tests/test_compacted.py -q --no-cov`. Expected: FAIL.
- [ ] **Step 4: Implement** `compacted.py`.
- [ ] **Step 5: Run** both full suites. Expected: PASS, 100%.
- [ ] **Step 6: Commit.**

### Task 3: The `SegmentCompacted` fact

**Files:**
- Modify: `gregoreo/domain/events.py`, `gregoreo/infrastructure/event_log.py`,
  `gregoreo/domain/audit.py`, `gregoreo/infrastructure/audit_log.py`
- Test: `tests/test_event_log.py`, `tests/test_audit_log.py`, `tests/test_fuzz_decoders.py`

**Interfaces:**
- Produces:
  - `@dataclass(frozen=True, slots=True) class SegmentCompacted: start: int; end: int; physical_hash: bytes`
    in `domain/events.py`, part of `DomainEvent`.
  - `encode_segment_compacted(event) -> bytes`, `decode_segment_compacted(payload) -> SegmentCompacted`
    in `event_log.py`, record type `SEGMENT_COMPACTED = 21`; `decode_record`
    yields it.
  - `SegmentCompactedEntry` audit kind in `domain/audit.py`, encoded in
    `audit_log.py` like `RetentionEntry` (ADR 0031: every fact is audited).

- [ ] **Step 1:** Tests: round trip, `decode_record` yields it at its LSN,
  malformed payload → `WalCorrupted`, fuzz case, audit entry round trip.
- [ ] **Step 2: Run**, expect FAIL. **Step 3: Implement**, following
  `RetentionForced`'s codec and audit entry as the model.
- [ ] **Step 4: Run** both suites. Expected: PASS, 100%. **Step 5: Commit.**

### Task 4: TenantLog writes, commits and recovers `.col` segments

**Files:**
- Modify: `gregoreo/infrastructure/tenant_log.py`, `gregoreo/infrastructure/disk_medium.py` (`_NAME`),
  `gregoreo/application/store.py` (`EventLog` protocol only)
- Test: `tests/test_tenant_log.py`, `tests/test_disk_medium.py`

**Interfaces:**
- Consumes: Tasks 2 and 3.
- Produces on `TenantLog` (and the `EventLog` protocol):
  - `compacted_name(start: int) -> str` (module function): `wal/<start:020d>.col`.
  - `SegmentInfo.compacted: bool = False`.
  - `hot_tail_start() -> int`: start of the newest closed segment, or of
    the active one if none is closed.
  - `compactable() -> int | None`: the oldest `.seg` segment older than the
    newest closed one, None if none or a compaction is open.
  - `begin_compaction(start: int) -> None`: creates `compacted_name(start)`;
    `ValueError` unless `start == compactable()`.
  - `write_compaction(records: Sequence[tuple[int, bytes]]) -> None`: appends
    to the open `.col` (each record unsynced, like a catalog generation's base).
  - `seal_compaction() -> bytes`: syncs the `.col`, checks it ends in
    `COL_END`, returns its physical hash.
  - `retire_segment(start: int) -> None`: after the `SegmentCompacted`
    fact is durable: deletes the `.seg`; reads of that segment go through
    `expand` from now on.
  - `abort_compaction() -> None`: closes and deletes an open `.col`; no-op
    if none.
  - `delete_segment(start)` deletes whichever form exists and aborts an
    open compaction of that segment.
  - `segments()` reports `.col` segments with `newest_timestamp` from the
    index (`ColIndex.max_ts`).
- Recovery (all deletions deferred to `finish_recovery`):
  - Names list `.col` files; `DiskMedium._NAME` accepts `wal/[0-9]{20}\.col`.
  - Collect `SegmentCompacted` facts while reading. For each start:
    fact + `.col` (complete, hash = the fact's) → the `.col` holds, a `.seg`
    is deleted; no fact → the `.seg` holds, a `.col` (complete or not) is
    deleted; fact + `.col` missing/incomplete/hash mismatch → `WalCorrupted`;
    `.col` without `.seg` and without fact → `WalCorrupted`.
  - A `.col` whose `COL_HEADER` log id is another log's → `WalCorrupted`
    (never deleted), complete or partial (Review Focus 4). A partial `.col`
    with no `COL_HEADER` yet is ours to delete, as a catalog generation
    without its header is.
  - Logical records of a `.col` go through the chain check exactly as a
    `.seg`'s. A complete `.col` is read strict (no per-start sync).
  - Put the fact-vs-form resolution in one method,
    `_resolve_compacted(self, start, has_seg, col, fact) -> str`
    (returns which form holds: `"seg"` or `"col"`), so Task 7's
    reference store can override it.

- [ ] **Step 1: Write the failing tests** (on `MemoryMedium`, and the
  name test on `DiskMedium`):
  - `test_compact_then_read_is_unchanged`: append, roll 3×, compact the
    oldest via begin/write/seal, append the fact through the log as the
    store will, retire → `list(log.read())` equals before.
  - `test_recovery_reads_a_col_segment` and `..._with_both_forms_by_fact`
    (fact durable → `.col` kept; no fact → `.seg` kept, `.col` deleted).
  - one refusal test per bullet above, each asserting the medium's files
    and bytes are unchanged (the existing "as found" helper).
  - `test_retention_deletes_a_col` and `test_delete_aborts_open_compaction`.
  - `test_unknown_names_still_ignored`: `wal/5.col`, `wal/x.col.tmp` ignored.
  - `test_another_logs_col_refused` (Review Focus 4).
- [ ] **Step 2: Run**, expect FAIL. **Step 3: Implement.**
- [ ] **Step 4: Run** both suites. Expected: PASS, 100%. **Step 5: Commit.**

### Task 5: Crash sweeps over compaction

**Files:**
- Test: `tests/test_compaction_crashes.py` (create)

**Interfaces:**
- Consumes: Task 4's methods; `tests/faults.for_each_failure`,
  `tests/disk_faults.for_each_syscall_failure`, the two-phase sweep in
  `tests/test_disk_crashes.py`.

- [ ] **Step 1:** Write sweeps for the scenario "three rolls, begin,
  write in 3 slices, seal, append `SegmentCompacted`, retire" with check
  "recovery succeeds, `read()` equals the uncompacted log's events, and
  exactly one form of the segment remains after `finish_recovery`":
  - `test_compaction_sweep_memory`: `for_each_failure(..., deletes=True)`.
  - `test_compaction_sweep_syscalls`: `for_each_syscall_failure` over a
    `DiskMedium`, with `calls` including `fsync`, `sync_directory`, `unlink`.
  - `test_compaction_sweep_two_phase`: the same scenario under the
    two-phase sweep (cut inside the restart).
  - A mutant proving the sweep has teeth: a `TenantLog` subclass whose
    `seal_compaction` skips the sync makes `test_compaction_sweep_syscalls`'s
    check fail (assert it raises).
- [ ] **Step 2: Run.** Any failure is a real bug in Task 4: fix it in
  `tenant_log.py` in this task, with a why-comment.
- [ ] **Step 3: Run** both suites; PASS, 100%. **Step 4: Commit.**

### Task 6: Checks warm up from the hot tail

**Files:**
- Modify: `gregoreo/application/store.py`
- Test: `tests/test_store_checks.py`, `tests/test_retention.py`, `tests/test_snapshots.py` (update what assumed whole-log warm-up)

**Interfaces:**
- Consumes: `log.hot_tail_start()` (Task 4).
- Behaviour (spec, "Settled after the revisit's builder check", first
  bullet): a check warming up is fed entries from `hot_tail_start()` on,
  both in `subscribe` (`self._log.read(self._log.hot_tail_start())`) and in
  recovery for a check without a snapshot section. Plain projections and
  the registry, HA leaders and quarantine pre-pass still read everything.

- [ ] **Step 1: Write the failing tests:**
  - `test_subscribe_warms_up_from_hot_tail`: 4 segments of samples; a new
    check sees only samples with LSN ≥ `hot_tail_start()`.
  - `test_recovery_warms_up_new_check_from_hot_tail`: same, through
    reopen with a check added to the config.
  - `test_warm_up_same_with_and_without_compaction`: decisions equal for
    a store whose old segments are compacted (through Task 4's
    `TenantLog` methods and a fact appended as Task 4's tests do) and one
    whose aren't.
- [ ] **Step 2: Run**, expect FAIL. **Step 3: Implement**; update the
  existing tests that asserted a whole-log warm-up, each with a comment
  citing the spec.
- [ ] **Step 4: Run** both suites. **Step 5: Commit.**

### Task 7: The store runs compactions

**Files:**
- Modify: `gregoreo/application/store.py`
- Test: `tests/test_compaction_store.py` (create), `tests/test_retention.py`, `tests/test_snapshots.py` (machines)
- Modify: `tests/stores.py` (reference store)

**Interfaces:**
- Consumes: Tasks 2–4.
- Produces on `TimeSeriesStore` (writer thread only):
  - `compactable() -> int | None` (passes through the log).
  - `compaction_begin(start: int) -> bool`, `compaction_write(start: int, records: Sequence[tuple[int, bytes]]) -> bool`,
    `compaction_commit(start: int, physical_hash: bytes) -> bool`,
    `compaction_abort(start: int) -> None`. `False` = cancelled (the
    segment is gone, or another is open); the caller drops the job.
    `compaction_commit` seals, checks the hash equals the child's, appends
    `SegmentCompacted` synced and audited (like `RetentionForced`), then
    retires the `.seg`. A seal/hash mismatch aborts and returns False.
  - Retention deleting the segment under compaction aborts it (Review
    Focus 2).
- `tests/stores.py`: `KeepingLog(TenantLog)`, the reference: its
  `begin_compaction` creates no file, `write_compaction` only feeds the
  physical hash, `seal_compaction` returns that hash, `retire_segment`
  keeps the `.seg`, and `_resolve_compacted` keeps the `.seg` with no
  `.col`. So the same store calls append the same `SegmentCompacted` fact
  at the same LSN while the WAL form stays; and `compact_inline(store)`:
  runs `compacted.build` on the oldest compactable segment in-process and
  drives begin/write/commit (used by tests in place of a child).

- [ ] **Step 1: Write the failing tests:**
  - `test_backlog_drains_oldest_first` (Review Focus 1): a directory with
    6 closed `.seg` (written before compaction existed, i.e. without
    calling it) → repeated `compact_inline` compacts 1..4 in order, never
    the newest closed; restart after the 2nd → continues with the 3rd.
  - `test_retention_cancels_compaction` (Review Focus 2): begin, write a
    slice, then retention (TTL and forced) deletes it → `compaction_write`
    / `compaction_commit` return False, no `.col` left, recovery clean.
  - `test_commit_with_wrong_hash_aborts`.
  - `test_time_lapse` (added 2026-12-12 at the user's request): a fake
    clock (`open_tenant_store(..., clock=)`) drives several simulated days
    of 15 s scrapes over a few dozen series on a `MemoryMedium`, with a
    small `segment_size`, a TTL of about one day, and `compact_inline`
    after every roll. At each simulated hour it asserts:
    the active and newest closed segments are `.seg` and every older one is
    `.col` (at most one compaction in progress); retention deleted exactly
    the segments wholly past the TTL, in either form; `read_series` over a
    random window equals a plain reference model (the list of samples
    within the TTL); a close-and-reopen at random hours changes nothing;
    and bytes on the medium stay bounded (sublinear in simulated time once
    retention starts). A Hypothesis variant draws scrape gaps, series that
    appear and disappear, and `RetentionForced` from a disk limit. The run
    also drops series (TTL and operator `drop_series`) mid-way, so
    `read_series` must exclude them in both forms, and adds a check
    mid-run, so warm-up from the hot tail meets compacted history. A twin
    store on a `KeepingLog` (never compacts, same facts) runs the same
    script; at every checkpoint both have identical pending notifications,
    audit and `status_view`, which is the time-lapse form of the
    equivalence machine.
  - Equivalence: add a `compact` rule to the retention and snapshot
    machines; the reference store (on `KeepingLog`) gets the same
    `SegmentCompacted` facts through the same store calls (its log is a
    `KeepingLog`); invariants compare reads, recovered state, decisions and
    audit.
- [ ] **Step 2: Run**, expect FAIL. **Step 3: Implement.**
- [ ] **Step 4: Run** both suites. **Step 5: Commit.**

### Task 8: The child process and the writer

**Files:**
- Create: `gregoreo/infrastructure/compactor.py`
- Modify: `gregoreo/infrastructure/writer.py`, `gregoreo/__main__.py`, `gregoreo/__init__.py` (if `open_tenant_store` wires it)
- Test: `tests/test_compactor.py` (create), `tests/test_writer.py`, `tests/test_kill9.py`, `tests/lazyfs/test_lazyfs.py`

**Interfaces:**
- Consumes: Task 7's store methods; `compacted.build`.
- Produces:
  - `build_from_path(path: str, log_id: bytes, start: int) -> Built` in
    `compacted.py`: module-level (picklable), reads the closed `.seg` by
    path through a read-only file descriptor, parsing records strictly
    (a closed segment is whole; anything else is `WalCorrupted`), and
    calls `build`. It never writes or syncs: `WriteAheadLog.recover()` on
    a non-strict file syncs (ADR 0039), which a reader must not do.
  - `Writer.post(work: Callable[[], None]) -> None`: queue an item run on
    the writer thread in order with batches; an exception in it is a log
    failure (fail-stop, exit 70), as in a batch.
  - `class Compactor` in `compactor.py`:
    `Compactor(store, writer_post, build: Callable[[int], Built], *, timeout_s: float = 600.0, retry_after_s: float = 60.0, slice_bytes: int = 256 << 10)`;
    `maybe_start() -> None` (called by the writer after each batch and
    after each finished job): if idle, `store.compactable()` is not None
    and the retry delay has passed, runs `build(start)` in a one-worker
    spawn-context `ProcessPoolExecutor`; the future's done-callback posts
    to the writer: `compaction_begin`, then one slice of at most
    `slice_bytes` per posted item (each posting the next), then
    `compaction_commit`, then `maybe_start()`. A failed build, a timeout
    (the pool is terminated and replaced), or a cancelled job logs a
    WARNING and sets the retry delay; never fail-stop.
  - `serve` (`__main__`) creates the `Compactor` with
    `build = partial(build_from_path, <data>/wal/<start>.seg, log_id)`;
    stores on `MemoryMedium` get none.

- [ ] **Step 1: Write the failing tests** (`tests/test_compactor.py`,
  in-process `build` injected):
  - `test_idle_tenant_finishes_compaction` (Review Focus 5): roll enough
    to make one compactable, stop sending; the `.col` gets committed with
    no further `submit`.
  - `test_child_blocks_writer_answers`: `build` blocks on an Event →
    `submit` answers within 1 s, segment stays `.seg`.
  - `test_child_dies_then_retries`: `build` raises once → WARNING logged,
    `.seg` kept, compacted after the retry delay (set to 0 in the test).
  - `test_timeout_kills_child`: real spawn pool with a `build` that
    sleeps past `timeout_s=0.5` → job dropped, process gone.
  - `test_slices_interleave_with_batches`: with `slice_bytes=1`, batches
    submitted during the write are answered between slices.
  - `Writer.post` unit tests in `tests/test_writer.py`, including an
    exception → fail-stop path.
  - `test_time_lapse_through_the_writer`: Task 7's `test_time_lapse`
    scenario driven through a real `Writer` and `Compactor` (thread-pool
    executor factory, deterministic), asserting the same layout invariant
    at every checkpoint, so queue-driven compaction keeps up with rolls
    and the `.seg` backlog stays bounded.
- [ ] **Step 2:** `tests/test_kill9.py` and `tests/lazyfs/test_lazyfs.py`:
  run with a segment size small enough that several compactions happen
  during the run; assert at least one `.col` existed at some kill; the
  acknowledgement rule (`tests/kill_rule.py`) still holds.
- [ ] **Step 3: Run**, expect FAIL. **Step 4: Implement.**
- [ ] **Step 5: Run** both suites, `uv run pytest -m process -q --no-cov`,
  and (Podman, see README) `-m lazyfs`. **Step 6: Commit.**

### Task 9: The read API

**Files:**
- Modify: `gregoreo/infrastructure/tenant_log.py`, `gregoreo/application/store.py`
- Test: `tests/test_read_series.py` (create)

**Interfaces:**
- Produces:
  - `TenantLog.read_series(series_ids: Collection[int], start_ts: int, end_ts: int) -> Iterator[tuple[int, int, float]]`:
    `(series_id, timestamp, value)` with `start_ts <= timestamp < end_ts`,
    segments oldest first; within a segment by series id ascending, then
    log order. `.col` segments: skip by the index's time range, decode only
    blocks that overlap. `.seg` segments: scan.
  - `TimeSeriesStore.read_series(matcher: Mapping[str, str], start_ts: int, end_ts: int)`
    — resolves the matcher through the registry, excludes dropped series.
- [ ] **Step 1:** Tests: differential (Hypothesis) — the same store's
  `read_series` before and after compacting every compactable segment
  returns identical lists; a range outside every segment decodes no block
  (spy on `read_block`); dropped series absent. **Step 2: Run**, FAIL.
  **Step 3: Implement. Step 4: Run** both suites. **Step 5: Commit.**

### Task 10: Documentation and measurement

**Files:**
- Create: `docs/adr/0040-compacted-segments.md`
- Modify: `docs/adr/README.md`, `README.md`, `docs/event-storming.md`,
  ADR 0014 (benchmark section), ADRs 0025, 0027, 0029, 0032 (refinement
  notes), `tests/containers/` (report bytes per sample), Miro board
  https://miro.com/app/board/uXjVEDgUGPQ=/ (roll → child build → commit →
  `SegmentCompacted`; no deletions without the user's OK)

- [ ] **Step 1:** ADR 0040 records every decision in the spec with its
  options, the hot-tail narrowing of ADR 0029, the record-file form, and
  the measured bytes per sample.
- [ ] **Step 2:** Container tests (Prometheus + node_exporter via remote
  write, Podman) print bytes per sample for `.seg` and `.col`; no
  assertion. Record the numbers in ADR 0014 and ADR 0040.
- [ ] **Step 3:** README (data directory layout gains `.col`; what
  compaction does; the read API), event-storming, Miro.
- [ ] **Step 4:** Both suites, ruff. **Step 5: Commit.**
