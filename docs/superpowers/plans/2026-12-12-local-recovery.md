# Local Recovery Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A start reads only the catalog, the hot tail (the newest closed
segment and the active one) and its snapshots, and checks every older
segment against a manifest without reading it. The registry holds only the
hot tail plus each series' newest sample. `gregoreo verify` does the full
check that the start skips.

**Architecture:** Each snapshot gains each series' newest sample, as time,
value bits and LSN, and a manifest of the closed segments. `TenantLog`
keeps the manifest in memory. A roll writes it into the new segment's
snapshot. Facts advance it: `SegmentCompacted` changes a segment's form,
and `RetentionForced`, now written for TTL deletions too, removes a
segment. So the manifest at any LSN is the snapshot's manifest advanced by
the facts after it. The registry evicts by position at every segment
boundary, live and on replay, with the same code. Recovery has two modes:

- **Local** (the default): replay starts at the hot tail. The catalog
  supplies the definitions below it, and the manifest checks the files.
- **Full read** (`full_read=True`): today's recovery. It reads every
  segment, with eviction by position and the manifest checked along the
  whole chain. It is the tests' oracle and, in read-only mode, `verify`.

**Tech Stack:** Python 3.14, stdlib only; Hypothesis, pytest; `uv run`.

**Spec:** `docs/superpowers/specs/2026-12-12-local-recovery-design.md`
(approved 2026-12-12). Read it with this plan. Its "Settled after the
builder check" section binds every task.

## Global Constraints

- No new runtime dependencies (stdlib only, as `pyproject.toml` has it).
- No new stateful file. The manifest and the newest samples are snapshot
  sections inside the WAL. TTL deletions become facts in the WAL. Ask the
  user before adding any other file.
- No reader of an older format (the user's rule, `snapshot_codec.py:68-72`).
  Snapshot `_VERSION` goes from 3 to 4. `SEGMENT_COMPACTED`'s payload
  gains `SIZE`. An older log is refused by number or by length, as
  corruption (exit 65).
- A refusal at start leaves the medium exactly as found (ADR 0024, 0038).
  Repairs wait for `finish_recovery`.
- Live equals restart (ADR 0029, amendment) for `latest`, `read_series`,
  check states, problems, pending, the durable LSN and the resend-or-late
  decision.
- No segment is read on the writer thread for eviction. An eviction is
  O(series) at a roll, from memory.
- 100% branch coverage, both with and without `tests/test_fuzz_decoders.py`:
  `uv run pytest -q` and `uv run pytest -q --ignore=tests/test_fuzz_decoders.py`.
  `uv run ruff check` and `uv run ruff format --check` are clean.
- Why-comments on every decision. Each names the options and the
  trade-off, in the code's existing style (see `tenant_log.py`). ADR 0042
  records every decision. ADR number 0042: 0041 is taken by another branch.
- Never cite ledger labels or "Task N" in code, tests, comments, ADRs or
  docs. Cite the spec by name and section, or an ADR.
- `docs/gotchas.md` and `docs/glossary.md` get their entries unasked. A
  surprising behaviour without a gotcha entry counts as a finding.
- Commits stage files by name (`git add <path> ...`), never with `-a` or
  `.`. Every commit message ends with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Python is the readable reference (ADR 0022). Correct before fast. Make
  no optimisation that the spec does not ask for.

## Review Focus

These five cases are pinned in the tasks named below.

1. **A forced deletion of the newest closed segment.** It happens when the
   disk limit is hit while only one segment is closed. The hot tail shrinks
   to the active segment, the registry drops what the deleted segment held,
   and a restart replays the active segment alone. A resend from the
   deleted segment gets the same answer live and after the restart. Pinned
   in Task 3 (`test_forced_delete_of_the_newest_closed_live_equals_restart`)
   and Task 4 (its local-start variant).
2. **The window between a series' late sample and the next roll.** A
   series whose newest sample predates the hot tail gets a new sample.
   Before the next roll, a deletion fact removes the segment of the old
   sample, and the store restarts. In this window the registry holds both
   samples. Resends of either timestamp, and `latest`, must answer the
   same live and after the restart. Pinned in Task 3
   (`test_old_newest_then_new_sample_then_delete_live_equals_restart`).
3. **A crash inside a roll under a local start.** The newest segment has no
   whole snapshot. The hot tail moves back one segment, the manifest comes
   from the previous segment's snapshot, and the partial file is not
   counted as "extra". Pinned in Task 4
   (`test_crash_inside_a_roll_starts_locally`).
4. **A series dropped and written again with the same labels.** Its first
   definition is only in the catalog below the hot tail, and its new ID is
   defined in the hot tail. A local start maps the labels to the new ID,
   and `latest` and `read_series` equal the oracle's. Pinned in Task 4
   (`test_redefined_series_after_local_start`).
5. **A tenant idle past its whole TTL, hot tail included.** It restarts
   from local state. `latest` and `read_series` are empty, and a resend is
   refused `TooOld`, exactly as live after the same wait. Pinned in Task 4
   (`test_idle_past_the_ttl_restarts_alike`).

---

### Task 1: Snapshot sections — newest samples and the manifest (codec version 4)

**Files:**
- Modify: `gregoreo/domain/snapshot.py` (the `Snapshot` dataclass, and a new `ManifestEntry`)
- Modify: `gregoreo/infrastructure/snapshot_codec.py`: `_VERSION` (:73), the module
  docstring's body layout (:21-25), `_encode_body` (:142-170) and
  `_decode_body` (:284-341)
- Test: `tests/test_snapshot_codec.py`, `tests/test_fuzz_decoders.py`
  (extend `_snapshots` at :1120, add a manifest section of its own)

**Interfaces:**
- Produces, in `gregoreo/domain/snapshot.py`:
  - `@dataclass(frozen=True) class ManifestEntry` with the fields
    `start: int`, `end: int`, `chain_hash: bytes`, `compacted: bool`,
    `physical_hash: bytes | None`, `newest_timestamp: int | None` and
    `size: int`. Its `__post_init__` raises ValueError unless
    `0 <= start < end`, `len(chain_hash) == 32`, `physical_hash` is
    32 bytes exactly when `compacted` (None otherwise), and `size > 0`.
  - New `Snapshot` fields, appended with defaults so that today's
    constructors keep working:
    - `newest_samples: dict[SeriesId, tuple[Sample, int]] = field(default_factory=dict)`:
      each series' newest sample still held, and the LSN it was written at.
    - `manifest: tuple[ManifestEntry, ...] = ()`: the closed segments
      retained at `lsn`, oldest first.
- Produces, in `snapshot_codec.py`:
  - `_VERSION = 4`.
  - `encode_manifest(entries: Sequence[ManifestEntry]) -> bytes` and
    `decode_manifest(data: bytes) -> tuple[ManifestEntry, ...]`. Both are
    public so that the fuzz tests can reach the section on its own.
    `decode` uses them.
  - Byte layout. The spec leaves it to the builder; this is the decision:
    - LAST_TIMESTAMPS: per entry, `SERIES_ID u64|TIMESTAMP u64|HAS_SAMPLE u8`,
      then `VALUE_BITS u64|LSN u64` when `HAS_SAMPLE` is 1. The sample's
      time is the entry's `TIMESTAMP`. One time for both is exact by
      construction: the registry's newest held sample is always at its
      series' newest time.
    - MANIFEST: the last section, after PROBLEMS. `COUNT u32`, then per
      entry
      `START u64|END u64|CHAIN_HASH 32s|FORM u8|PHYSICAL_HASH 32s|HAS_NEWEST u8|NEWEST u64|SIZE u64`.
      FORM is 0 for `.seg` and 1 for `.col`. A `.seg`'s PHYSICAL_HASH is
      32 zero bytes. A missing NEWEST is encoded as 0.
  - `encode` raises ValueError in these cases:
    - a newest sample whose series is not in `last_timestamps`;
    - a newest sample whose time differs from the series' entry there;
    - a newest sample whose LSN is `>= lsn`.
  - `decode_manifest` and `decode` raise `WalCorrupted` in these cases,
    so that decoding stays exact:
    - an unknown FORM;
    - a HAS flag that is neither 0 nor 1;
    - a non-zero hash on a `.seg`;
    - NEWEST non-zero while HAS_NEWEST is 0;
    - a `.seg` whose SIZE is not `END - START` (the medium's size of a
      `.seg` is exactly its records' bytes, `tenant_log.base_of`);
    - entries that are not strictly ascending and contiguous
      (`end == next.start`);
    - a last entry ending after the snapshot's `lsn`;
    - a newest-sample LSN `>= lsn`;
    - trailing bytes.

- [ ] **Step 1: Write the failing tests** in `tests/test_snapshot_codec.py`:
  - `test_newest_samples_round_trip`: the snapshot holds
    `newest_samples={SeriesId(3): (Sample(100, float("nan")), 40)}` with
    `last_timestamps={SeriesId(3): 100}`. Encoding then decoding gives an
    equal snapshot. Compare the value with `struct.pack("<d", ...)`,
    because `nan != nan`. Add the NaN payload `0x7ff0000000000002`, -0.0
    and ±Inf.
  - `test_a_series_without_a_held_sample_has_no_newest`: `last_timestamps`
    has the series, `newest_samples` does not, and it round-trips as such.
  - `test_manifest_round_trips`: two entries. The `.seg` entry has size
    `end-start` and `newest_timestamp=None`. The `.col` entry has a
    physical hash. Round-trip gives an equal snapshot.
  - `test_encode_refuses_a_newest_sample_off_its_series_time`: ValueError.
  - `test_decode_refuses_version_3`: a stream whose head says version 3
    raises `WalCorrupted` with "unknown snapshot version 3".
  - `test_decode_manifest_refuses` (parametrized): a gap between entries,
    overlapping entries, form 2, a hash on a `.seg`, a `.seg` size that is
    not `end-start`, an entry ending after `lsn`, and trailing bytes.
    Each raises `WalCorrupted`.
- [ ] **Step 2: Add fuzz cases** in `tests/test_fuzz_decoders.py`:
  - Extend the `_snapshots` strategy (:1120) with drawn `newest_samples`:
    arbitrary float bits, an LSN below `lsn`, and keys drawn from
    `last_timestamps`. Also draw contiguous `manifest` entries. Both the
    `.seg` and `.col` forms must appear.
  - `test_any_bytes_as_a_manifest_decode_exactly_or_are_corruption(data)`:
    `decode_manifest(data)` either raises `WalCorrupted` or returns
    entries with `encode_manifest(entries) == data`.
  - `test_a_damaged_manifest_decodes_exactly_or_is_corruption(entries, data)`:
    flip, cut or extend a valid encoding. The decode is exact, or it
    raises `WalCorrupted`.
  - The existing `test_a_valid_snapshot_round_trips` and
    `test_any_snapshot_payloads_decode_exactly_or_are_corruption` now
    cover both sections through `_snapshots`.
- [ ] **Step 3: Run** `uv run pytest tests/test_snapshot_codec.py tests/test_fuzz_decoders.py -q --no-cov`.
  Expected: FAIL, because `ManifestEntry` and `newest_samples` don't
  exist yet.
- [ ] **Step 4: Implement** the dataclass and the codec. In
  `snapshot_codec.py`, the version comment gains "4 since the newest
  samples and the manifest (local recovery)". A why-comment on the layout
  names the rejected options: a manifest record type of its own in the
  segment head (a second frame for recovery to check), and the size
  omitted for a `.seg` (one fewer check of the redundancy, for 8 bytes
  per entry).
- [ ] **Step 5: Run** `uv run pytest -q` and `uv run pytest -q --ignore=tests/test_fuzz_decoders.py`.
  Expected: PASS, with 100% coverage. Existing tests that build
  `Snapshot(...)` positionally still pass, because the new fields have
  defaults. Fix any test that pins version 3.
- [ ] **Step 6: Commit**

```bash
git add gregoreo/domain/snapshot.py gregoreo/infrastructure/snapshot_codec.py tests/test_snapshot_codec.py tests/test_fuzz_decoders.py
git commit -m "Adds each series' newest sample and the manifest to the snapshot, version 4

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

### Task 2: Every deletion is a fact first; the manifest is derivable at every LSN

**Files:**
- Modify: `gregoreo/domain/events.py`, `SegmentCompacted` (:60-86): adds
  a `size: int` field, which `__post_init__` requires to be > 0.
- Modify: `gregoreo/infrastructure/event_log.py`, `_COMPACTED` and its
  codec (:742-760): the payload becomes
  `START u64|END u64|SIZE u64|PHYSICAL_HASH 32s`, and the exact-size
  check follows. The audit entry carries the same payload
  (`audit_log.py:411` decodes it with `decode_segment_compacted`), so it
  needs no change.
- Modify: `gregoreo/infrastructure/tenant_log.py`:
  - `__init__` (:333-443): adds `self._manifest`.
  - `append` (:501-538) and `_check_compacted` (:540-565).
  - `roll` (:600-621).
  - `seal_compaction` (:767-788) and the size field of `_Compaction` (:177-190).
  - `retire_segment` (:790-816).
  - `delete_segment` (:853-940).
  - `recover`, `_replay` and `_settle_forms` (:1031-1573): full read only
    so far.
- Modify: `gregoreo/application/store.py`:
  - The `EventLog` protocol (:71-240): `seal_compaction`'s new return
    and `manifest()`.
  - `_retain` (:1124-1205), `_delete_up_to` (:1207-1216) and
    `_delete_segment` (:1218-1250).
  - `compaction_commit` (:1326-1365).
- Modify: `tests/stores.py`, `KeepingLog` (:142-243). It gets
  `_expected_file`, and a size that agrees with `_col_sizes`.
- Test: `tests/test_manifest.py` (create), `tests/test_manifest_crashes.py`
  (create), `tests/test_fuzz_decoders.py` (`_segment_compacted_payload`
  :637), `tests/test_event_log.py`, `tests/test_retention.py`,
  `tests/test_compaction_crashes.py`, `tests/test_tenant_log.py`.

**Interfaces:**
- Consumes: `ManifestEntry` and `Snapshot.manifest` (Task 1).
- Produces:
  - `SegmentCompacted(start, end, physical_hash, size)`.
  - `TenantLog.manifest() -> tuple[ManifestEntry, ...]` returns the
    closed segments retained now, oldest first, as the next roll will
    write them. It is on the `EventLog` protocol.
  - `TenantLog.seal_compaction() -> tuple[bytes, int]`: the physical hash
    and the `.col`'s size in bytes (`HEADER_SIZE + len(payload)` per
    record, kept by `write_compaction` in `_Compaction.size`).
  - `TenantLog.append(RetentionForced(...))` raises ValueError before
    anything is written unless `(start, end)` is exactly the oldest closed
    segment's range in the manifest. Once the fact is written, it removes
    that entry. `append(SegmentCompacted)` additionally raises ValueError
    unless `fact.size` equals the sealed size. Once written, it turns the
    entry into `compacted=True`, with the fact's physical hash and size.
  - `TenantLog.delete_segment(start)` raises RuntimeError, deleting
    nothing, while `start` is still in the manifest. Its catalog and
    audit guards stay. Its return value is unchanged here, because the
    store's `evict_through` still uses it; Task 3 removes both.
  - `TenantLog._expected_file(entry: ManifestEntry) -> tuple[str, int]`
    gives the name and size the medium must hold for `entry`. It is one
    method, so that `KeepingLog` can override it to name the `.seg`, at
    its size, for a compacted entry.
  - `roll` sets the new segment's snapshot to
    `replace(snapshot(start), manifest=self.manifest() + (closing,))`.
    `closing` is the segment just closed: `end = start`,
    `chain_hash = self._hash.digest()`, `newest_timestamp = self._newest[...]`,
    `size = start - old_start`, `compacted=False`.
  - `TimeSeriesStore._forget(segment: Segment, reason: str) -> None`. It
    writes `RetentionForced(segment.start, segment.end, reason, now)`,
    dispatches it, audits it, then calls `_delete_segment`. Both TTL
    deletions (`reason="ttl"`) and disk-limit deletions
    (`"max_disk_bytes"`) go through it. `_delete_up_to`, the start's
    repair of a fact whose file is still there, calls `_delete_segment`
    directly and writes no second fact.
  - Recovery (still full read). The log's in-memory manifest is the
    newest snapshot's manifest, advanced by the facts at or after the
    active segment's start. Recovery checks it against the files. Each
    segment's snapshot manifest, advanced by the facts in that segment
    and extended by the segment's own entry as the read computed it, must
    equal the next segment's snapshot manifest. Each entry of a retained
    segment must equal the read's end, chain hash, newest time, form and
    size. The derived manifest must also match the files:
    - Every entry's `_expected_file` must be present at that size.
    - Tolerated, as today, and repaired in `finish_recovery`:
      - a `.col` with no fact (an uncommitted job);
      - a `.seg` beside a `.col` that a fact or the manifest says is
        committed (the retire was not reached);
      - a newest segment without a whole snapshot;
      - the oldest segments whose entry a `RetentionForced` at or after
        the active segment's start removed. The store's `_delete_up_to`
        deletes these.
    - Anything else extra or missing is `WalCorrupted`, and its message
      names the segment and the check that failed.

- [ ] **Step 1: Write the failing tests** in `tests/test_manifest.py`
  (MemoryMedium, `open_memory_store`/`_open` as in `tests/test_snapshots.py`):
  - `test_a_roll_writes_the_closed_segments_into_the_snapshot`: after
    three rolls, the active segment's head snapshot manifest lists the
    three closed segments. Their ends equal the next starts. Their chain
    hashes equal the next segments' `PREV_HASH`. Their sizes equal
    `m.size(name)`.
  - `test_the_manifest_is_derivable_at_every_lsn` (Hypothesis, writes,
    rolls, `compact_inline`, TTL and forced deletions). After every step,
    `log.manifest()` equals three things:
    - `derive(head.manifest, facts after the head)`, where `derive` is a
      test helper that applies `SegmentCompacted` and `RetentionForced`;
    - the files: for each entry, `m.size(_expected_file(e)[0]) == e.size`,
      and no other `.seg` or `.col` exists, the active segment and an
      open job's `.col` aside;
    - each entry's chain hash, recomputed by hashing the segment's
      logical records.
  - `test_ttl_deletion_is_a_fact_first`: a TTL pass that deletes two
    segments writes two `RetentionForced(..., reason="ttl", ...)` records,
    each before its file goes. Assert it in the order of
    `m`'s appends and deletes, through a spying medium. The audit gets a
    `RetentionEntry` for each.
  - `test_delete_without_a_fact_is_refused`: `log.delete_segment(oldest)`
    without the fact raises RuntimeError, and the medium is unchanged.
  - `test_retention_forced_must_name_the_oldest`: a fact naming the
    second segment, or a range off by one, raises ValueError, and nothing
    is written.
  - `test_segment_compacted_carries_the_col_size`: after `compact_inline`,
    the fact's `size == m.size(compacted_name(start))`, and the manifest
    entry is `compacted=True` with that size and hash.
  - Recovery refusals. Each one asserts that `_files(m)` is unchanged (the
    helper in `tests/test_snapshots.py`):
    - `test_recovery_refuses_a_missing_segment`, with a middle one gone;
    - `test_recovery_refuses_a_front_cut`: the oldest segment deleted,
      with no fact. This is the anchor ADR 0027 lacked;
    - `test_recovery_refuses_an_extra_segment`: a closed `.seg` copied
      from a twin log with the same id, at a start the manifest doesn't
      list;
    - `test_recovery_refuses_a_snapshot_manifest_that_disagrees`: a
      segment's head is rewritten with a manifest whose chain hash is
      flipped, and the following segment's `PREV_HASH` is fixed up to the
      rewritten one.
  - `test_recovery_completes_a_deletion_whose_file_remained`: the fact is
    durable, then a crash before the delete. The start succeeds, the file
    is gone after `finish_recovery`/`_delete_up_to`, and the manifest
    equals the files.
- [ ] **Step 2: Write the crash sweeps** in `tests/test_manifest_crashes.py`.
  Follow `tests/test_compaction_crashes.py`'s `State`/`Run`/`_memory_check`
  and `_on_disk`/`_disk_check` patterns. Make the restart's log
  constructor a parameter, so that Task 4 can add the local mode without
  copying the file. Scenarios (`SCENARIOS` dict):
  - `roll`: write until a roll;
  - `ttl_delete`: advance the clock past the TTL, then roll;
  - `forced_delete`: a disk limit below the log's size, then roll;
  - `compaction_commit`: `compact_inline`, through commit and retire.

  The check after each crash restarts the store with a full read and
  asserts:
  - the restart succeeds; no state the scenario can leave is refused;
  - `log.manifest()` matches the files, as in Step 1;
  - `latest({})`, `read_series({}, 0, 2**62)` and `pending` equal either
    the model before the interrupted step or the model after it, and
    never anything else. The models are stores that ran the same steps on
    a medium that never fails, cut before or after the step. These are
    the allowed states (gotcha "A crash sweep must pin which states are
    allowed").

  The sweeps are:
  - `test_manifest_sweep_memory(name)`:
    `for_each_failure(..., deletes=True)` (tests/faults.py:15);
  - `test_manifest_sweep_syscalls(tmp_path, name)`:
    `for_each_syscall_failure` (tests/disk_faults.py:411), with
    `calls ⊇ {"fsync", "sync_directory", "unlink"}`;
  - `test_the_sweep_catches_a_delete_before_its_fact`: a mutant `_forget`
    that deletes, then appends, makes the sweep's check fail. Assert that
    it raises.
- [ ] **Step 3: Run** `uv run pytest tests/test_manifest.py tests/test_manifest_crashes.py -q --no-cov`.
  Expected: FAIL.
- [ ] **Step 4: Implement.** `TenantLog` keeps
  `self._manifest: dict[int, ManifestEntry]`, insertion-ordered. A
  why-comment covers the choice of reusing `RetentionForced` with
  `reason="ttl"` (the spec leaves the choice to the builder). The options
  were a new `SegmentDeleted` fact (a record type, codec, audit kind and
  fuzz case, for what `RetentionForced` already says: this range was
  deleted, and why) or this. The upside of reusing it: there is one
  recovery rule (`_delete_up_to`) and one audit kind. Update the
  `RetentionForced` docstring, `events.py:109-121`: it now names every
  deletion and its reason. Update the direct callers of
  `delete_segment`, `seal_compaction` and `SegmentCompacted(...)` in
  tests: `grep -rn "delete_segment\|seal_compaction()\|SegmentCompacted(" tests bench gregoreo`.
  `KeepingLog.size` already computes `_col_sizes`. Its `_check_compacted`
  path must accept the fact's size from them.
- [ ] **Step 5: Run** both full suites. Expected: PASS, with 100% coverage.
- [ ] **Step 6: Commit** the files above, by name: "Makes every segment
  deletion a fact first, and keeps a manifest of the closed segments in
  every snapshot".

### Task 3: The registry evicts by position; memory is the hot tail

**Files:**
- Modify: `gregoreo/domain/series.py`, `Series` (:38-80): the marks and
  the LSNs.
- Modify: `gregoreo/domain/registry.py`:
  - `apply` (:171-212);
  - `evict_before` (:150-159);
  - `evict_through` (:161-169), which is removed;
  - `latest` (:112-122), unchanged but re-tested;
  - new methods.
- Modify: `gregoreo/application/store.py`:
  - `_dispatch` (:1728-1732);
  - `deliver` (:966-980);
  - `_delete_segment` (:1218-1250);
  - the replay loop (:581-621);
  - `_snapshot` (:2097-2117).
- Modify: the callers of `registry.apply(` and `evict_through` in tests
  (`grep -rn "\.apply(\|evict_through" tests bench`).
- Test: `tests/test_eviction.py` (create), `tests/test_domain.py`,
  `tests/test_manifest_crashes.py` (the `eviction` scenario).

**Interfaces:**
- Consumes: `Snapshot.newest_samples` (Task 1); deletion facts
  (Task 2); `log.segments()`.
- Produces, on `SeriesRegistry`:
  - `apply(event: DomainEvent, lsn: int) -> None`. `SampleAppended`
    records its LSN. A new case, `RetentionForced(_, end, _, _)`, drops
    every held sample with LSN `< end`, live and on replay alike.
  - `roll(at: int) -> None`: a segment begins at `at`. Each series drops
    the samples before the previous boundary (the old active segment's
    start, which is the new hot tail's), keeping its newest sample.
  - `restore_newest(newest: Mapping[SeriesId, tuple[Sample, int]], at: int) -> None`.
    Replay reached its first segment, at `at`. Each series gets that
    sample as its only one, and its time as the series' newest time. The
    method raises UnknownSeries for a series that is not defined.
  - `newest_samples() -> dict[SeriesId, tuple[Sample, int]]`: for the
    snapshot.
  - `held() -> int`: the samples held, summed. Tests use it as the memory
    measure.
  - `evict_before(ts)` is kept, and adjusts the marks. `evict_through` is
    removed.
- Produces, on `TimeSeriesStore`:
  - `_dispatch` passes `entry.lsn` to `registry.apply`.
  - `deliver` calls `self._registry.roll(new_start)` after a roll, before
    `_retain`.
  - `_delete_segment` no longer evicts. The fact's dispatch already
    trimmed. `TenantLog.delete_segment` and the `EventLog` protocol
    return `None`. `compacted.skim`'s `Skimmed.newest` goes too, unless
    `grep -rn "\.newest" gregoreo` finds another user.
  - `_snapshot` fills `newest_samples=self._registry.newest_samples()`.
  - In replay, before dispatching the first entry at or past each start
    in `self._log.replay_starts()`, the store calls
    `restore_newest(self._log.first_snapshot().newest_samples, s)` at the
    first start and `roll(s)` at every later one.
- Produces, on `TenantLog` and the `EventLog` protocol:
  `replay_starts() -> list[int]`. Once `recover` has run, it returns the
  starts of the segments that the store's replay crosses, oldest first.
  For now that is every retained segment. `bench/memlog.py` and
  `_SnapshotOnly` (tests/test_quarantine.py:1025) return `[]`.

The algorithm the tests don't pin down. Per series, keep:
- `tail`: an index. `samples[:tail]` lie before the registry's `H`, and
  there is at most one such sample;
- `active`: an index. `samples[tail:active]` lie in `[H, A)`;
- `lsn`: the LSN of `samples[-1]`;
- `old_lsn`: the LSN of the single sample before `tail`, when there is
  one.

Registry-wide, keep `H` and `A`. `restore_newest(at)` sets `H = A = at`
and each seeded series to `tail = active = 1`, `old_lsn = lsn`.

```
roll(at):                       # H, A := A, at
  for each series:
    keep = samples[active:]     # samples at or after the old A (the new H)
    if not keep and samples: keep = [samples[-1]]; old_lsn = lsn; tail = 1
    else: tail = 0
    samples = keep; active = len(samples)
  H, A = A, at
drop LSN < end (a deletion fact):
  if end <= H: drop samples[:tail] if tail and old_lsn < end
  else:        drop samples[:active]          # end == A: the newest closed went
evict_before / any front drop of k samples: tail, active = max(0, tail-k), max(0, active-k)
```

This keeps four ints per series, where the spec estimated two. Exactly
"LSN < end" needs the kept pre-tail sample's LSN, live and on replay;
record this in ADR 0042.

- [ ] **Step 1: Write the failing tests** in `tests/test_eviction.py`:
  - `test_roll_keeps_the_hot_tail_and_each_newest` (registry only). Two
    series. `a` gets samples in segments 1, 2 and 3. `b` gets samples
    only in segment 1. After `roll` at the starts of segments 2, 3 and 4:
    `a` holds its samples from segment 3 on, and `b` holds only its
    newest. `held() == len(a's segment-3 samples) + 1`.
  - `test_deletion_fact_trims_by_lsn`. Cover `end <= H` (only an old
    newest with an LSN below `end` goes) and `end == A` (everything
    before the active mark goes).
  - `test_restore_newest_then_replay_equals_live`
    (Hypothesis over interleavings of samples, rolls and deletion facts).
    Run a registry live through all of them, and a second one by
    `restore_newest(newest_at_H, H)` plus a replay from `H` with `roll`
    at every later start. At the end both have the same
    `samples` per series, the same `latest({})`, the same
    `newest_samples()`, and the same answer to `batch().record` for every
    `(series, timestamp)` drawn from the history: a duplicate (`[]`),
    `OutOfOrderSample` or `SampleConflict`.
  - Store level:
    - `test_resend_at_the_hot_tail_boundary_live_equals_restart`. One
      series across 4 segments. Resend the last sample before `H`: it is
      `OutOfOrderSample`, live and after `close` plus a reopen. Resend the
      first sample at `H`: a duplicate both ways. Resend a series' newest
      while it predates `H`: a duplicate both ways.
    - `test_forced_delete_of_the_newest_closed_live_equals_restart`
      (Review Focus 1).
    - `test_old_newest_then_new_sample_then_delete_live_equals_restart`
      (Review Focus 2).
    - `test_memory_is_the_hot_tail`: after N rolls,
      `store._registry.held() <= samples written at or after
      hot_tail_start() + series count`, where the first term is counted
      from the log.
    - `test_a_roll_reads_no_segment`: with a spying medium that counts
      `read` and `recover` per name, a roll with nothing to delete reads
      no segment file.
    - `test_snapshot_carries_newest_samples`: the head snapshot after a
      roll has `newest_samples` equal to the registry's at the roll, with
      the LSNs that `append_batch` returned.
  - `tests/test_manifest_crashes.py`: add the `eviction` scenario (rolls
    over several series, then resends drawn at the boundary). Its check
    adds the resend decisions to the compared answers.
- [ ] **Step 2: Run** `uv run pytest tests/test_eviction.py -q --no-cov`.
  Expected: FAIL.
- [ ] **Step 3: Implement.** Write why-comments on the marks: the options
  were a per-sample LSN (8 bytes per sample), reading the leaving segment
  (I/O on the writer thread, and stage 2 will make it remote), or marks.
  `Series.value_at` is unchanged: it searches what is held. Update
  `_is_duplicate`'s comment (registry.py:310-325): a resend older than
  the hot tail, other than the series' newest, is now late. That is the
  spec's changed behaviour.
- [ ] **Step 4: Run** both full suites. The existing equivalence machines
  (`SnapshotEquivalence`, `LiveAndRecovered`, and the retention machines)
  must stay green. Their references replay everything and now evict by
  position too (spec, "Settled" 8). A test that asserted a resend older
  than the hot tail is a duplicate gets updated, with a comment citing
  the spec's "The behaviour that changes for users". Expected: PASS, with
  100% coverage.
- [ ] **Step 5: Commit** by name: "Evicts the registry by position at every
  roll: memory is the hot tail plus each series' newest".

### Task 4: Recovery from local state

**Files:**
- Modify: `gregoreo/infrastructure/tenant_log.py`:
  - `__init__`, which gains `full_read`;
  - `recover` (:1031-1168);
  - `first_snapshot` (:1170);
  - `_settle_forms` (:1323-1370);
  - `_replay` (:1449-1573);
  - `_Leaders` usage (:1849-1905);
  - `replay_starts`, and a new `replay`.
- Modify: `gregoreo/application/store.py`:
  - the `EventLog` protocol;
  - `__init__`'s `entries = self._log.read()` (:537), which becomes
    `self._log.replay(...)`.
- Modify: `gregoreo/__init__.py`, `_open` (:101-125): unchanged, local by
  default. Check that it passes no flag.
- Modify: `bench/memlog.py`, `tests/test_snapshots.py` (`FullReplay`
  :110-131, `Reference` :134), `tests/test_quarantine.py` (:1025-1045),
  `tests/stores.py` (`KeepingLog`, a `copied(medium) -> MemoryMedium`
  helper, and `open_full_read_store(...)`).
- Test: `tests/test_local_recovery.py` (create),
  `tests/test_manifest_crashes.py` (the restart mode becomes a parameter),
  `tests/test_main.py`.

**Interfaces:**
- Consumes: everything above.
- Produces:
  - `TenantLog(medium, segment_size=64 << 20, new_log_id=..., *, full_read: bool = False)`.
  - `replay_starts()`: `[H, A]` in local mode (`[A]` when no segment is
    closed, `H` = `hot_tail_start()`), and every retained start with
    `full_read`.
  - `replay(start: int) -> Generator[Recorded[DomainEvent]]`: what the
    store replays when it starts at segment `start`. First come the
    catalog's definitions of the series alive below `start`, through
    `_below` over the catalog entries with LSN `< start`, in LSN order.
    Then come every event from `start` on, through `_logical`.
  - `first_snapshot()`: the snapshot of the first replayed segment. That
    is `H`'s in local mode, and spec 5 makes it the HA seed.
  - In local mode `recover()`:
    1. Opens the catalog and the audit as today, and lists the files.
    2. Reads the newest segment's head. A partial newest segment is set
       aside, as today, and the hot tail moves back one segment.
    3. Takes `M_A`, the active snapshot's manifest. It sets `_newest`,
       `_cols` and `_facts` for every segment older than `H` from `M_A`,
       without reading the segment.
    4. Reads `H`'s head, then `_replay` from `H`:
       - the lineage is seeded from the catalog below `H`;
       - `H`'s `PREV_HASH` must equal the chain hash of `M_A`'s entry
         before `H`;
       - `H`'s computed chain hash must equal `M_A[H].chain_hash`;
       - `_Leaders` is seeded from `H`'s snapshot. `agree` is called for
         the active segment's snapshot only. It is free, because the read
         happens anyway; spec 5 moves the rest to `verify`;
       - `_stray` checks the catalog entries with LSN `>= H` only (spec 9).
    5. At the end of `_replay`, advances `M_A` by the facts at or after
       `A`, then checks it against the files as Task 2 does, using
       `_expected_file`. A compacted segment older than `H` is trusted by
       name, form and size. Its `.col` is not read.
    6. `_settle_forms` resolves forms from the manifest for segments that
       no replayed fact names. It still reads a `.col` whole in one case:
       when a `.seg` lies beside a `.col` that the manifest says is
       committed (`_read_beside`, a repair).
  - `full_read=True` is Task 2's recovery as it stands. It is the oracle
    and `verify`'s read.
  - Store: `entries = self._log.replay(self._log.replay_starts()[0])` (or
    `iter(())` for an empty list). The pre-pass runs over `recover()`'s
    iterator, which in local mode is the hot tail's (spec 4.4).
  - `tests/stores.py`: `copied(m: MemoryMedium) -> MemoryMedium` copies
    the files as `crash()` does, but keeps `m` alive.
    `open_full_read_store(medium, config, notifier, clock, log_id)` is
    `open_keeping_store`'s twin on `TenantLog(..., full_read=True)`.
    `FullReplay` and the quarantine test's log pass `full_read=True`.

- [ ] **Step 1: Write the failing tests** in `tests/test_local_recovery.py`:
  - `test_a_start_reads_only_the_hot_tail`. A spying `MemoryMedium`
    subclass records the names passed to `read` and `recover`. After 8
    rolls, plus compactions and a TTL pass, a reopen reads only the
    catalog, `audit.log`, `H` and `A`, and nothing else.
  - `test_start_reads_constant_in_the_ttl`: the records read by a start
    are the same count for a log of 4 closed segments and of 40, with the
    same hot tail size.
  - Refusals (spec "Testing"). Each one asserts exit 65 at the
    `open_tenant_store` level (`WalCorrupted`) and that the medium is
    unchanged (`_files(m)` before equals after):
    - `test_refuses_a_segment_missing_from_the_middle` and
      `..._from_the_front`;
    - `test_refuses_an_extra_segment`;
    - `test_refuses_a_col_replaced_by_its_seg` and
      `test_refuses_a_seg_replaced_by_its_col`, against the manifest's
      form. The `.seg` is restored from a twin that kept it;
    - `test_refuses_a_manifest_from_another_log`, in two variants. In the
      first, the active segment comes from a log with another id
      (refused by the header). In the second, it comes from a fork with
      the same id (refused because `H`'s chain hash is not the
      manifest's);
    - `test_refuses_a_truncated_manifest`. The active head is rewritten
      with a manifest that lacks its first entry, CRC-valid, so the
      oldest file becomes extra. In a variant, the snapshot bytes are cut
      and the codec refuses them;
    - `test_a_same_size_replacement_outside_the_hot_tail_is_not_caught_at_start`:
      an older `.seg` is swapped for a twin's same-size segment. The start
      succeeds, and `verify` (Task 5) catches it. Leave it marked
      `xfail(strict=True)` until Task 5 lands.
    - `test_a_same_size_replacement_inside_the_hot_tail_is_refused`.
  - `test_crash_inside_a_roll_starts_locally` (Review Focus 3).
  - `test_redefined_series_after_local_start` (Review Focus 4).
  - `test_idle_past_the_ttl_restarts_alike` (Review Focus 5).
  - `test_forced_delete_of_the_newest_closed_local_start` (Review
    Focus 1, local).
  - `test_local_start_equals_full_read_in_the_log`: after a local start,
    `log.manifest()`, `segments()` (with `newest_timestamp`),
    `compactable()`, `next_series_id()` and `hot_tail_start()` equal a
    full-read log's on a `copied` medium.
  - Equivalence machine: `class LocalEqualsFullRead(RuleBasedStateMachine)`,
    in the style of `SnapshotEquivalence` (tests/test_snapshots.py:1251).
    - Rules:
      - `write` (batches over a few series, with drawn resends);
      - `roll`: small `segment_size`, and writes until a roll;
      - `compact` (`compact_inline`), sometimes left open across steps
        with `compaction_begin`/`compaction_write`;
      - `advance_clock`, which makes the next roll's TTL pass delete;
      - `forced`: reopen with a `Retention` whose `max_disk_bytes` is
        below `size()`;
      - `drop` (`drop_series`);
      - `config`: reopen with another check set;
      - `quarantine`: a check that raises on a drawn value;
      - `restart`: `close`, `crash()`, then reopen local.
    - Invariant, at every step. Open a local store on `copied(m)` and a
      full-read store (`open_full_read_store`) on another `copied(m)`,
      and close both after comparing. They agree on each other and on the
      live store:
      - `latest({})`;
      - `read_series({}, -2**62, 2**62)`;
      - each check's `snapshot()` bytes;
      - `problems`;
      - `pending`;
      - `status_view().durable_lsn`;
      - `log.manifest()`;
      - `_registry.held()`;
      - for one drawn `(labels, timestamp, value)` from the history,
        `_registry.batch(*_bounds()).record(...)`: `[]`, or the
        exception's type.
    - `TestLocalEqualsFullRead = LocalEqualsFullRead.TestCase` with
      `settings(max_examples=100, stateful_step_count=30, deadline=None)`.
  - `tests/test_manifest_crashes.py`: parametrize the restart over
    `full_read` in `{False, True}`. With `False`, add to the check that
    the local start's answers equal a full-read start's on a copy of the
    crashed medium or directory.
  - `tests/test_main.py`: `test_serve_exits_65_on_a_missing_middle_segment_and_changes_nothing`
    uses `DiskMedium`. It compares the directory's bytes and names before
    and after.
- [ ] **Step 2: Run** `uv run pytest tests/test_local_recovery.py -q --no-cov`.
  Expected: FAIL.
- [ ] **Step 3: Implement.** The why-comments cover these points:
  - What a start no longer checks, and who does: `verify`.
  - The HA seed is trusted (spec 5).
  - Plain projections warm up from the hot tail after a start (spec 6).
  - Why `replay(start)` is a method of its own: `read(start)` keeps its
    meaning for callers, `subscribe` included.
- [ ] **Step 4: Run** both full suites, plus
  `uv run pytest -m process -q --no-cov` (kill -9 tests). Expected: PASS,
  with 100% coverage.
- [ ] **Step 5: Commit** by name: "Starts from local state: the hot tail
  read, every older segment checked against the manifest".

### Task 5: `gregoreo verify`

**Files:**
- Modify: `gregoreo/infrastructure/wal.py`, `WriteAheadLog.__init__`
  (:196-234): `read_only`.
- Modify: `gregoreo/infrastructure/disk_medium.py`, `DiskMedium.__init__`
  (:97-148), `open` (:204-218) and `delete` (:220-226).
- Modify: `gregoreo/application/store.py`, `__init__`: `read_only`.
- Modify: `gregoreo/__init__.py`: `verify_log`.
- Modify: `gregoreo/__main__.py`: the `verify` subcommand, and the module
  docstring's exit codes.
- Test: `tests/test_verify.py` (create), `tests/test_main.py`,
  `tests/test_disk_medium.py`, `tests/test_wal.py`.

**Interfaces:**
- Produces:
  - `WriteAheadLog(path, base, *, ops, read_only: bool = False)` opens
    `O_RDONLY` and never creates. `append` and `cut_tail` raise
    `PermissionError`. `recover(strict=False)` reads without syncing:
    durability is not a reader's business, and a sync is a write to the
    drive's cache.
  - `DiskMedium(directory, base_of, *, ops=None, read_only: bool = False)`
    takes no flock, so it can run beside `serve`, and makes no directory
    sync. `open` of a missing name raises FileNotFoundError, and `delete`
    raises `PermissionError`.
  - `TimeSeriesStore(..., read_only: bool = False)`. It runs `recover`,
    the pre-pass, the replay (restores included, so a snapshot section
    the store refuses is refused) and `_obey(None)`, then stops. Every
    write method then raises RuntimeError. It never calls
    `finish_recovery`.
  - `verify_log(medium: Medium, config: Config | None, *, retries: int = 3) -> VerifyReport`
    in `gregoreo/__init__.py`, with
    `@dataclass(frozen=True) class VerifyReport: segments: int; start: int; end: int`.
    1. It reads the current manifest with a local read-only open.
    2. It opens `TenantLog(medium, full_read=True)` under
       `TimeSeriesStore(read_only=True)`, with `config.checks` if a
       config is given, else none.
    3. It raises `WalCorrupted` on any mismatch.
    4. A pass that fails with `WalCorrupted` or FileNotFoundError is
       retried only when a second local read-only open shows that the
       manifest changed in presence or form between the two reads. Such
       a change means a deletion or retire fact was written while the
       pass ran (spec 4). After `retries` such passes, it raises
       `WalCorrupted("the log changed under verify N times; run it again")`.
  - CLI: `python -m gregoreo verify --data DIR [--config DIR]` (see Open
    questions):
    - 0 and one stdout line, `verified N segments, LSN [start, end)`;
    - 65 and one stderr line, `data directory D: corrupted log: <message>`.
      Every message names the segment and the check;
    - 2 for unusable arguments: a missing or non-directory `--data`,
      `_USAGE` errnos, or a bad `--config`;
    - 70 for any other OSError, as in `serve` (`_code`).

- [ ] **Step 1: Write the failing tests** in `tests/test_verify.py`:
  - `test_verify_accepts_what_a_full_read_accepts` (Hypothesis
    differential). Build a log through the store with rolls, compactions
    and deletions, then apply one drawn damage:
    - none;
    - delete a segment (middle, front);
    - copy in an extra segment;
    - swap a `.seg` for a twin's same-size one;
    - replace a `.col` by its `.seg`;
    - flip a byte in a closed segment or a `.col`;
    - cut a catalog entry;
    - remove an audit entry's lead;
    - rewrite a snapshot with HA leaders that disagree;
    - rewrite a snapshot with a check section of the wrong type (with
      config).

    `verify_log` raises if and only if `open_full_read_store` on a
    `copied` medium raises, with the same exception type.
  - One refusal test per damage kind, `test_verify_refuses_<kind>`. Each
    asserts the message names the segment's start.
    `test_verify_catches_a_same_size_replacement_outside_the_hot_tail`
    flips Task 4's xfail to a pass, on the start side as well.
  - `test_verify_writes_nothing`, run on a `DiskMedium` over `tmp_path`.
    The tree of names, bytes and mtimes is identical before and after.
    Through a spying `FileOps`, `calls` contains none of `write`,
    `truncate`, `unlink`, `fsync`, `sync_directory` or `lock`, and no
    `open` with `O_CREAT` or `O_RDWR`.
  - `test_verify_runs_beside_serve`. A `DiskMedium` held by a store
    (flock taken): `verify_log` on a read-only `DiskMedium` of the same
    directory succeeds.
  - `test_verify_retries_when_a_segment_goes_under_it`. A medium wrapper
    deletes the oldest segment, after appending its `RetentionForced`
    through a second live store, the first time verify opens it. Verify
    succeeds on the retry. Without the fact, it raises.
  - `test_read_only_store_refuses_writes`: `append_batch`, `drop_series`
    and `compaction_begin` raise RuntimeError.
  - `tests/test_main.py`:
    - `test_verify_exits_0_and_prints_the_range`;
    - `test_verify_exits_65_naming_the_segment`;
    - `test_verify_missing_data_exits_2_and_creates_nothing`;
    - `test_verify_with_a_bad_config_exits_2`.
  - `tests/test_wal.py` and `tests/test_disk_medium.py`: read-only
    `append`, `cut_tail` and `delete` raise; opening a missing file
    raises FileNotFoundError; no lock is taken.
- [ ] **Step 2: Run**, expect FAIL. **Step 3: Implement**, with why-comments:
  - a read-only medium rather than a copy of the directory, because a
    copy of 30 days of data is the cost the spec refuses;
  - the retry rule.
- [ ] **Step 4: Run** both full suites. Expected: PASS, with 100% coverage.
  **Step 5: Commit** by name: "Adds gregoreo verify: the full read,
  read-only, beside serve".

### Task 6: Time-lapse restarts from local state, and measurements

**Files:**
- Modify: `tests/test_compaction_store.py`, `TimeLapse` and `time_lapse`
  (:1053-1210).
- Modify: `tests/test_compactor.py` (the `_WriterLapse` variants inherit
  the change; check that they pass).
- Create: `bench/recovery.py`.

**Interfaces:**
- Consumes: `open_full_read_store`, `copied` (Task 4); `registry.held()`
  (Task 3); `verify_log` (Task 5).
- Produces: `python -m bench.recovery --closed N --series S` builds a
  `DiskMedium` data directory in a temp dir. It ingests deterministic
  15 s scrapes until `N` closed segments exist (`segment_size` of 1 MiB,
  a TTL longer than the run), closes it, then in a fresh subprocess
  times `open_tenant_store` and reports `ru_maxrss`. It prints one JSON
  line: `{"closed": N, "series": S, "start_s": ..., "rss_mib": ...}`. It
  uses only APIs that master has too (`open_tenant_store`, `DiskMedium`,
  `Config`), so the same script can run against master.

- [ ] **Step 1: Extend the time-lapse:**
  - Every restart in `TimeLapse` is now local. At each restart, a
    full-read store on a `copied` medium must equal it on `latest({})`,
    the hourly `read_series` window, `pending`, the audit and
    `status_view()`.
  - At every hourly checkpoint, assert that
    `subject._registry.held() <= samples in the log at or after
    hot_tail_start() + live series count` (the spec's bound), the first
    term counted by a scan in the test.
  - At the final checkpoint, `verify_log` passes on the subject's medium.
  - The drawn variant (`_drawn`, with a disk limit) gets the same
    assertions.
- [ ] **Step 2: Run**
  `uv run pytest tests/test_compaction_store.py tests/test_compactor.py -q --no-cov`.
  Expected: PASS. A failure is a real bug in Tasks 2 to 5: fix it there,
  in this task, with a why-comment.
- [ ] **Step 3: Write** `bench/recovery.py`.
- [ ] **Step 4: Measure** before and after, on the same input:
  - After: `uv run python -m bench.recovery --closed 4 --series 200` and
    `--closed 40 --series 200`.
  - Before: `git worktree add <scratchpad>/master master`, then
    `PYTHONPATH=<scratchpad>/master uv run python -m bench.recovery ...`,
    with the same arguments. Remove the worktree afterwards.

  Expected: before, the start time and RSS grow about 10× from 4 to 40
  closed segments. After, they stay within noise. Keep the four JSON
  lines for ADR 0042.
- [ ] **Step 5: Run** both full suites and ruff. **Step 6: Commit** by
  name: "Restarts the time-lapse from local state and bounds its memory;
  adds the recovery benchmark".

### Task 7: Docs: ADR 0042, amendments, gotchas, glossary, README, Miro

**Files:**
- Create: `docs/adr/0042-local-recovery.md`
- Modify: `docs/adr/README.md` (a row for 0042, and the 0027, 0029,
  0034, 0038 and 0040 rows' status "amended 2026-12-12").
- Modify: `docs/adr/0027-snapshot-at-the-start-of-each-segment.md`,
  `0029-retention-ttl-per-tenant.md`, `0034-ha-pairs-a-leader-per-cluster.md`,
  `0038-problems-are-facts.md` and `0040-compacted-segments.md`: an
  "Amendment (2026-12-12): local recovery" section in each.
- Modify: `docs/gotchas.md`, `docs/glossary.md`, `README.md`,
  `docs/event-storming.md`, `bench/stack_report.py` (:192, :303, the "keeps
  every sample in memory" sentences), and
  `docs/adr/0014-alerting-cost-against-a-real-stack.md` (:68).
- Miro board https://miro.com/app/board/uXjVEDgUGPQ=/: deletion as a fact
  before the file goes; the manifest in each roll's snapshot; local start
  versus `verify`. Delete nothing on the board without the user's OK.

- [ ] **Step 1: ADR 0042.** The decisions, each with its options:
  - option (b) over a full start;
  - eviction by position, with marks, and its cost (four ints per
    series);
  - newest samples in the snapshot (codec version 4, about 17 bytes per
    series);
  - the manifest as a snapshot section, and its layout;
  - TTL deletions as `RetentionForced(reason="ttl")` rather than a new
    fact;
  - `SegmentCompacted.size`;
  - local versus full-read mode, and why `verify` is the oracle's code;
  - the HA seed trusted at start;
  - what a start does not check: a same-size replacement older than the
    hot tail, catalog entries older than it, and older snapshots' HA
    sections;
  - the changed resend behaviour (a resend older than the hot tail is
    refused, 400);
  - Measurements: Task 6's four lines, and the time-lapse's held-samples
    bound.
- [ ] **Step 2: Amendments:**
  - 0027: the recovery steps; the oldest `PREV_HASH` is anchored by the
    manifest.
  - 0029: live equals restart now covers resends at the hot tail's
    boundary; TTL deletions are facts.
  - 0034: the seed is the hot tail's snapshot; the check of every
    snapshot moves to `verify`.
  - 0038: the pre-pass runs over the hot tail.
  - 0040: start time no longer includes expanding every `.col`;
    `SegmentCompacted` carries the size.
- [ ] **Step 3: `docs/gotchas.md`** entries:
  - a resend older than the hot tail is late;
  - the start trusts what it does not read (same-size replacements and
    the catalog below the hot tail, which `verify` checks);
  - the HA seed is trusted;
  - plain projections warm up from the hot tail after a start;
  - a series' old newest sample lingers until the next roll (the "+1 per
    series");
  - TTL deletions add one `RetentionForced` record and one audit entry
    per segment;
  - logs from before snapshot version 4 are refused.

  **`docs/glossary.md`** entries:
  - Manifest (`ManifestEntry`, `TenantLog.manifest`);
  - Eviction by position (`SeriesRegistry.roll`);
  - Newest sample (`Snapshot.newest_samples`);
  - Local start, and full read (`full_read`);
  - `verify` (`gregoreo verify`, `verify_log`);
  - an update to "Hot tail" and `RetentionForced` (now every deletion).

  Each entry links ADR 0042.
- [ ] **Step 4: Update the rest:**
  - `README.md`: the recovery section, `gregoreo verify` usage and exit
    codes, and the memory model;
  - `docs/event-storming.md`;
  - the `bench/stack_report.py` sentences, which now say the registry
    holds the hot tail;
  - ADR 0014 :68, a note that the stack numbers predate local recovery;
  - Miro.
- [ ] **Step 5: Run** both suites and ruff (`stack_report.py` changed).
  **Step 6: Commit** by name: "Records local recovery: ADR 0042, amendments,
  gotchas and glossary".

---

## Self-review notes

- Each spec section maps to a task:
  - Goals and Design 1-2: Task 3.
  - Design 3: Tasks 1 and 2.
  - Design 4: Task 4.
  - Design 5: Task 5.
  - Design 6 and the glossary: Task 7.
  - Settled 1: Tasks 1 and 3. Settled 2: Task 1. Settled 3: Task 2.
    Settled 4: Tasks 4 and 5. Settled 5-6: Task 4. Settled 7: Task 3.
    Settled 8: Tasks 3 and 4. Settled 9: Task 4.
  - Testing:
    - crash sweeps: Tasks 2-4;
    - the equivalence machine and live equals restart: Tasks 3-4;
    - refusals: Task 4;
    - fuzz: Task 1;
    - verify: Task 5;
    - time-lapse: Task 6;
    - coverage: every task.
  - Measurements: Task 6.
- The order is the controller's. Task 3 must follow Task 2: the replay
  seeds newest samples from the first replayed snapshot, and that is
  correct only once every deletion's fact trims them. Task 1 only adds
  the sections; Task 2 fills the manifest, and Task 3 the newest samples.

## Open questions for the controller

1. **`verify`'s arguments.** The spec writes `gregoreo verify [--data DIR]`.
   Its "Settled" 4 also says verify checks "snapshot sections that the
   store refuses", and check sections can be restored only with the
   configured checks. **Recommended:** `verify --data DIR [--config DIR]`,
   with `--data` required as for `serve`. With a config, verify restores
   check sections as `serve` would. Without one, it checks them at the
   codec level only, and its output line says so.
2. **Data directories written before this branch.** Snapshot version 4
   and the longer `SEGMENT_COMPACTED` payload make them refused (exit 65,
   "unknown snapshot version 3"), by the user's no-legacy-reader rule
   (`snapshot_codec.py:68-72`). **Recommended:** keep the refusal, and
   state it in ADR 0042, gotchas and the README. Confirm that no
   deployed data must survive.
3. **The TTL deletion's fact is `RetentionForced(reason="ttl")`.** The
   spec leaves the fact to the builder, and reusing it gives one rule
   and one audit kind. Its name now says "forced" for a TTL deletion.
   **Recommended:** keep the name in this stage, and let the glossary say
   it names every deletion. A rename (`SegmentDeleted`) would be a
   project of its own.
4. **Live `subscribe` still reads the whole retained log**
   (`store.py:1684-1687`), for plain projections, and for definitions
   for checks. Spec 6 speaks only of starts, so a plain projection
   subscribed live sees more than one warmed up after a restart.
   **Recommended:** leave `subscribe` as is in this stage (plain
   projections exist only in tests), and add a gotchas entry. Stage 2
   must revisit it, because old segments will then be remote.
5. **Registry cost.** It is four ints per series, not the spec's
   estimated two: two marks, the newest sample's LSN, and the LSN of the
   one kept sample that predates the hot tail. The last one is what makes
   "a deletion trims samples with LSN < end" exact, live and on replay.
   **Recommended:** accept it, and record it in ADR 0042.
