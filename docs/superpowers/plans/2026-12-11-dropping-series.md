# Dropping Series Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Drop whole series as a fact in the log, automatically (past the TTL) or on an operator's command. An alert held open by a dropped series closes with `cause = series_dropped`, and the catalog shrinks through generations without ever reusing a series ID.

**Architecture:**
- One domain event, `SeriesDropped`, is written as a `SERIES_DROPPED` WAL record and then as a drop entry in the catalog.
- The registry, the checks and the store apply it on one code path: live, on full replay and on a snapshot restart.
- The catalog becomes a sequence of generation files. Each new generation is written in full before the old one is deleted. A definition leaves the catalog once retention has deleted the segment holding its drop.

**Tech Stack:** Python 3.13, standard library only, pytest, Hypothesis, ruff (line length 100).

**Spec:** `docs/superpowers/specs/2026-12-11-dropping-series-design.md`

**Branch:** `dropping-series`, on top of `retention-snapshots` (PR #2).

## Global Constraints

Carried over from the retention plan:
- Standard library only at runtime.
- Correctness over speed (ADR 0022).
- No legacy-format compatibility.
- Never a moment without a durable copy: write the new copy, then delete the old one.
- Every decision gets an ADR in `docs/adr/` (next free: **0030**; 0031 is the audit log) and a row in `docs/adr/README.md`.
- Code gets why-comments with the options and trade-offs, in the project's style.
- Tested like SQLite (ADR 0024):
  - 100% branch coverage of `gregoreo/`, also without `tests/test_fuzz_decoders.py`.
  - Every scenario that writes durably also runs through `tests/faults.for_each_failure`. Pass `deletes=True` when it deletes files.
  - Every new decoder gets a Hypothesis fuzz test: the result is `WalCorrupted` or an exact re-encode, never another exception.
  - Every new recovery check gets a refusal test, and a refused recovery never modifies the medium.
- Before every commit run `uv run pytest -q` and `uv run ruff check . && uv run ruff format --check .`.
- Commit messages end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

New in this plan:
- **Record type codes**, in `RecordType` (`gregoreo/infrastructure/event_log.py`):
  - `SERIES_DROPPED = 12`, a WAL segment record;
  - `CATALOG_DROPS = 13`, catalog only;
  - `CATALOG_END = 14`, catalog only.
  - `AUDIT_HEADER = 15` and `AUDIT = 16`, audit log only (Task 5).
- **`DropReason` codes:** `TTL = 0`, `OPERATOR = 1`.
- **`Cause` codes:** `SAMPLE = 0`, `CONFIG = 1`, `SERIES_DROPPED = 2`.
- **Wall clock:** `SeriesDropped.at` is wall clock in ms, from the store's clock, like `ConfigApplied.at` and `RetentionForced.at`.
- **Only whole series.** No time ranges.
- **Matchers:** `drop_series` refuses an empty matcher with `ValueError`. Matching is the same exact label equality as checks.
- **A dropped series never comes back:** not after any crash, and not on any recovery path.
- **IDs are never reused:** the next ID is never below any ID ever handed out.

## Review Focus

1. **A sample with the labels of a dropped series:** it defines a new series with a new ID. The check starts it from `initial()`, and its group's alert can open again normally (Task 2).
2. **A drop while a FIRING for the same group is still undelivered (notifier down):** both go out in LSN order, FIRING then OK with `cause = series_dropped`. The drop does not supersede the FIRING (Task 2).
3. **A drop for a check that is warming up** (an identity not applied, or subscribed): it keeps no decision and sends nothing (Task 2).
4. **A drop split into several records, with a crash between them:** the recovered store has dropped exactly the series of the durable records. Calling `drop_series` again drops the rest (Task 2).
5. **A restart after the drop's segment was deleted, but before a new catalog generation was written:** the series stays dropped, and its definition doesn't come back from the catalog (Task 4).

---

### Task 1: The drop event, its record, and its effect on the registry and the checks

**Files:**
- Modify: `gregoreo/domain/events.py`: `SeriesDropped`, `DropReason`, and `DomainEvent` gains `SeriesDropped`.
- Modify: `gregoreo/domain/checks/base.py`: `Cause`, `AlertTransition.cause`, and `SeriesCheck.apply` for `SeriesDropped`.
- Modify: `gregoreo/domain/registry.py`: `apply(SeriesDropped)`, plus the next-ID counter.
- Modify: `gregoreo/domain/__init__.py` and `gregoreo/domain/checks/__init__.py` (exports).
- Modify: `gregoreo/infrastructure/event_log.py`: `RecordType.SERIES_DROPPED`, encode/decode, and splitting.
- Modify: `gregoreo/infrastructure/snapshot_codec.py`: `cause` in pending notifications.
- Modify: every place that builds an `AlertTransition` (`SeriesCheck.apply`, and the config announcements in `gregoreo/application/store.py`).
- Test: `tests/test_domain.py`, `tests/test_checks.py`, `tests/test_event_log.py`, `tests/test_snapshot_codec.py`, `tests/test_fuzz_decoders.py`.

**Interfaces:**
- Produces:
  - `class DropReason(Enum)`: `TTL = "ttl"`, `OPERATOR = "operator"`. The record codes are in a separate table (0 and 1), as with `STATE_CODE`.
  - `@dataclass(frozen=True, slots=True) class SeriesDropped`: `series_ids: tuple[SeriesId, ...]`, `reason: DropReason`, `note: str`, `at: int`. `__post_init__` raises `ValueError` if:
    - `series_ids` is empty, or not sorted and unique;
    - `reason is TTL` and `note != ""`.
  - `class Cause(Enum)`: `SAMPLE`, `CONFIG`, `SERIES_DROPPED`. Codes 0, 1, 2 live in a table next to `STATE_CODE`.
  - `AlertTransition.cause: Cause` is a required field, placed last. `__post_init__` additionally requires:
    - `value is None` exactly when `cause is not Cause.SAMPLE`;
    - `cause is Cause.SERIES_DROPPED` only with `to_state is OK`.
  - `SeriesRegistry.apply(SeriesDropped)` forgets each series: labels, postings, samples and `_last`. It raises `UnknownSeries` for an ID that isn't defined.
  - `SeriesRegistry.next_id: int` is one above the highest ID ever applied, and it survives drops. `RecordBatch` takes its first ID from it instead of `max(_by_id) + 1`.
  - `SeriesRegistry.restore_next_id(n: int)` takes the larger of `n` and the current value. Task 4 uses it.
  - `SeriesDefined` with the labels of a series that is still defined is still `DuplicateSeries`. With the labels of a series dropped earlier, it is legal.
  - `SeriesCheck.apply(Recorded(lsn, SeriesDropped))`:
    - It handles the series it tracks in ascending ID order and ignores the others.
    - It removes each one from `_labels`, `_states` and `_groups`.
    - If a removed series was FIRING, it decrements its group's count.
    - When a count goes from 1 to 0, it emits one `AlertTransition(..., from_state=FIRING, to_state=OK, lsn=lsn, timestamp=event.at, series_id=<that series>, labels=<its labels>, value=None, cause=Cause.SERIES_DROPPED)`.
    - A group left without any series is removed from `_firing`.
  - `encode_series_dropped(event) -> list[bytes]` and `decode_series_dropped(payload) -> SeriesDropped` in `event_log.py`:
    - The payload is `REASON u8 | AT i64 | NOTE (u16 length + UTF-8) | COUNT u32 | COUNT × SERIES_ID u64`.
    - When the IDs don't fit `MAX_PAYLOAD_SIZE`, `encode` splits them into several payloads. Each one is a complete `SeriesDropped` with the same reason, note and `at`, and IDs stay in order.
    - A note that can't fit even with one ID raises `ValueError`.
    - `decode` refuses everything `__post_init__` refuses, an unknown reason code, trailing bytes, or a bad UTF-8 note, with `WalCorrupted`.

- [ ] **Step 1: Write the failing tests**

```python
# tests/test_domain.py
def test_series_dropped_requires_sorted_unique_ids_and_no_note_for_ttl():
    with pytest.raises(ValueError): SeriesDropped((), DropReason.OPERATOR, "x", 0)
    with pytest.raises(ValueError): SeriesDropped((SeriesId(2), SeriesId(1)), DropReason.OPERATOR, "", 0)
    with pytest.raises(ValueError): SeriesDropped((SeriesId(1),), DropReason.TTL, "why", 0)

def test_registry_forgets_a_dropped_series_and_never_reuses_its_id():
    # define 1 and 2, drop 2: labels(), latest() no longer show 2;
    # next_id == 3; a RecordBatch for the labels of 2 defines SeriesId(3).

def test_labels_of_a_dropped_series_may_be_defined_again_but_not_of_a_live_one():
    # SeriesDefined(3, labels_of_2) after dropping 2 applies;
    # SeriesDefined(4, labels_of_1) raises DuplicateSeries.

def test_dropping_an_unknown_series_raises():
    with pytest.raises(UnknownSeries): registry.apply(SeriesDropped((SeriesId(9),), DropReason.OPERATOR, "", 0))
```

```python
# tests/test_checks.py
def test_dropping_the_last_firing_series_closes_its_alert_with_the_drop_as_cause():
    # a FIRING, b OK; drop a at lsn 500, at=1234 ->
    # [AlertTransition(..., FIRING, OK, 500, 1234, a, labels_a, None, Cause.SERIES_DROPPED)]

def test_dropping_one_of_two_firing_series_sends_nothing():
def test_dropping_a_pending_series_sends_nothing():
def test_one_drop_of_two_groups_closes_each_once_in_group_order():  # independent_by
def test_a_check_ignores_a_drop_of_series_it_does_not_track():
def test_transition_cause_and_value_agree():
    # value=None with cause SAMPLE -> ValueError; value=1.0 with SERIES_DROPPED -> ValueError;
    # SERIES_DROPPED to FIRING -> ValueError
```

```python
# tests/test_event_log.py
def test_series_dropped_round_trips():
def test_a_drop_too_big_for_one_record_is_split_in_order():
    # 20_000 ids -> several payloads, each decodes to the same reason/note/at,
    # concatenated ids == the original
def test_a_note_that_cannot_fit_is_refused():
@pytest.mark.parametrize(...)  # unknown reason, empty ids, unsorted, trailing bytes, bad utf-8, ttl with note
def test_a_damaged_series_dropped_record_is_corruption(payload, match):
```

The fuzz test in `tests/test_fuzz_decoders.py` checks that `decode_series_dropped` gives `WalCorrupted` or an exact re-encode. The snapshot codec round-trips a pending `AlertTransition` with each `Cause`, and a bad cause code is `WalCorrupted`.

- [ ] **Step 2: Run the new tests and watch them fail**

Run: `uv run pytest -q --no-cov tests/test_domain.py tests/test_checks.py tests/test_event_log.py`
Expected: they fail on `ImportError`/`NameError` for `SeriesDropped`, `DropReason` and `Cause`.

- [ ] **Step 3: Implement the interfaces above**

Every existing `AlertTransition` construction gets an explicit `cause`:
- a sample's decision: `Cause.SAMPLE`;
- a config announcement: `Cause.CONFIG`.

`_DELIVERY` doesn't change. A delivered decision's cause can be derived from its LSN, which points at the record that caused it. Say so in a why-comment.

Remove the comment in `RecordBatch` that says IDs are never reused "only because series are never deleted". The counter is now the reason.

- [ ] **Step 4: Run the full suite**

Run: `uv run pytest -q && uv run ruff check . && uv run ruff format --check .`
Expected: everything passes, coverage is 100%, and ruff is clean.

- [ ] **Step 5: Commit**

Message: `Adds the SeriesDropped event, its record, and the closing it causes`.

---

### Task 2: Dropping series on an operator's command, end to end

**Files:**
- Modify: `gregoreo/infrastructure/tenant_log.py`:
  - `append(SeriesDropped)` writes the WAL record(s) first, then a `CATALOG_DROPS` entry per record.
  - Recovery reconciles drops like definitions and enforces the new checks.
- Modify: `gregoreo/application/store.py`: `drop_series`; `_dispatch` for `SeriesDropped` (drop routes, send to every projection); the replay `match`.
- Modify: `gregoreo/infrastructure/event_log.py` if the generic `EventLog.append` type bound lists event types.
- Create: `docs/adr/0030-dropping-series.md`, with a row in `docs/adr/README.md`.
- Modify: `docs/checks.md`, adding a section "An alert closed by a dropped series" with a marble diagram.
- Test: `tests/test_drop_series.py` (new), `tests/test_alerts.py` (the diagram), `tests/test_snapshots.py` (state machine rule), `tests/test_fuzz_decoders.py`.

**Interfaces:**
- Consumes: Task 1's `SeriesDropped`, `DropReason`, `Cause`, the encode/decode functions, `SeriesRegistry.apply`, `SeriesCheck.apply`.
- Produces:
  - `TimeSeriesStore.drop_series(matcher: Mapping[str, str], note: str) -> list[tuple[SeriesId, Labels]]`:
    - An empty matcher raises `ValueError` before anything is written.
    - It selects series with the registry's `latest`-style exact matching.
    - With no match, it returns `[]` and writes nothing.
    - Otherwise it writes one `SeriesDropped(ids, OPERATOR, note, clock())` (split by the log if needed) and dispatches each record.
    - It returns the dropped series in ID order, then delivers.
  - The `CATALOG_DROPS` catalog payload is `DROP_LSN u64 | COUNT u32 | COUNT × SERIES_ID u64`, where `DROP_LSN` is the LSN of its `SERIES_DROPPED` record. Encode and decode live next to `encode_catalog`/`decode_catalog`.
  - Recovery treats a catalog drop like a catalog definition:
    - A drop whose segment is gone comes from the catalog only.
    - A drop in a retained segment must agree with its catalog entry, or the catalog may lack it; the missing entry is appended after all checks pass.
    - The registry built for a snapshot restart excludes dropped series.
  - **New recovery refusals (`WalCorrupted`), each with a refusal test that also asserts the medium is unchanged:**
    1. a drop naming a series never defined before it;
    2. a series dropped twice;
    3. a sample of a series after its drop (the registry's `UnknownSeries` becomes `WalCorrupted`);
    4. a snapshot taken after a drop that still holds the dropped series (in a check, or in `last_timestamps`);
    5. a definition with the labels of a series not dropped before it;
    6. a catalog drop entry that contradicts the retained log (other IDs, or no such record at that LSN).

- [ ] **Step 1: Write the failing tests in `tests/test_drop_series.py`**

```python
def test_drop_series_closes_the_alert_and_says_so():
    # one check, host=a FIRING; drop_series({"host": "a"}, "decommissioned") ->
    # notifier got FIRING then OK; the OK has cause SERIES_DROPPED, value None,
    # lsn == the SERIES_DROPPED record's LSN, timestamp == clock()

def test_an_empty_matcher_is_refused_and_nothing_is_written():
def test_no_match_writes_nothing():
def test_a_dropped_series_is_gone_from_reads():  # latest() no longer returns it
def test_the_same_labels_after_a_drop_are_a_new_series():
    # Review Focus 1: new ID; check starts from initial(); alert opens again after for_duration
def test_an_undelivered_firing_then_a_drop_delivers_both_in_order():  # Review Focus 2
def test_a_drop_for_a_warming_up_check_sends_nothing():  # Review Focus 3 (subscribe)
def test_a_drop_split_into_records_survives_a_crash_between_them():  # Review Focus 4, MemoryMedium.fail_after
def test_a_dropped_series_stays_dropped_after_restart_on_every_path():
    # full replay (FullReplay log), snapshot restart after a roll, and a restart
    # after the segment with its definition was deleted by retention
def test_every_failure_around_a_drop_recovers_without_losing_or_inventing():
    # for_each_failure over: append, FIRING, drop, roll; the check after each
    # crash: either the drop is not visible at all (no record) or fully
    # (series gone, closing owed or delivered), never the catalog alone
```

Add a refusal test for each of the six refusals above, using `tests/test_snapshots._refuses`.

Add a `drop` rule to `SnapshotEquivalence` in `tests/test_snapshots.py`:
- it drops by a random host label, with a note;
- it is a no-op when nothing matches.

The invariant must hold unchanged: the same notifications, the same check states and the same bytes.

Fuzz `decode` of `CATALOG_DROPS`.

- [ ] **Step 2: Run them and watch them fail**

Run: `uv run pytest -q --no-cov tests/test_drop_series.py`
Expected: they fail because `drop_series` is missing.

- [ ] **Step 3: Implement the interfaces above**

The order is fixed: the WAL record, then the catalog entry, then dispatch, then the caller. A crash between the record and the catalog entry leaves a catalog that lags, never one that leads; ADR 0025 has the same argument.

- [ ] **Step 4: Add the marble diagram and its test**

Add a section to `docs/checks.md`. Generate the diagram with the same column layout as the existing ones (labels to column 24, cells 6 wide). It shows:
- one check, hosts a and b;
- a FIRING at t=20, while b stays `ok`;
- an operator drop of a at t=40, drawn as a new mark `✕`, with a legend row;
- the alert's `○` at t=40, annotated "cause: series_dropped".

Add a test in `tests/test_alerts.py` that pins it, in the style of `test_one_alert_per_check_fires_once_and_resolves_once`. It drops through the store between two scrapes.

The section also covers the receiver's side. A receiver should present such a closing differently from a recovery: the problem may not be fixed, only no longer observed. Add this as a fourth item under "What a receiver must handle".

- [ ] **Step 5: Write ADR 0030 (dropping series)**

It covers:
- the record;
- WAL first, then the catalog;
- `Cause` and why the field is explicit;
- why a whole series only;
- why the disk space is freed only later;
- the empty-matcher refusal;
- IDs never reused.

Task 3 and Task 4 each add a section to it.

- [ ] **Step 6: Run the full suite** (the same command as in Task 1, Step 4).

- [ ] **Step 7: Commit**

Message: `Drops series on an operator's command; the drop closes what it held open (ADR 0030)`.

---

### Task 3: Dropping series past the TTL automatically

**Files:**
- Modify: `gregoreo/application/store.py` (`_retain`).
- Modify: `docs/adr/0030-dropping-series.md` and `docs/adr/0029-retention-ttl-per-tenant.md`.
- Test: `tests/test_retention.py`.

**Interfaces:**
- Consumes: Task 2's write path (`self._log.append(SeriesDropped)` plus dispatch).
- Produces:
  - In `_retain`, after segments are deleted and before `evict_before`, the store drops with reason `TTL` and note `""` every series whose `registry.last_timestamp(id) < now - ttl_ms`.
  - It writes one `SeriesDropped` for all of them (the log splits it). With none, nothing is written.
  - Without retention, nothing is dropped. On recovery, nothing is dropped either; the next roll does it.

- [ ] **Step 1: Write the failing tests in `tests/test_retention.py`**

```python
def test_a_series_past_the_ttl_is_dropped_at_the_next_roll():
    # Clock; series a gets samples, then stops; b keeps going; after TTL and a roll:
    # one SeriesDropped((a,), TTL, "", now) in the log, a gone, b kept
def test_a_firing_series_past_the_ttl_closes_its_alert_with_the_drop_as_cause():
def test_a_series_with_a_sample_within_the_ttl_is_kept():
def test_without_retention_no_series_is_dropped():
```

Extend `RetentionEquivalence` so that its clock advances far enough for series to be dropped. Add `test_the_retention_machine_drops_series`, which asserts that some run dropped at least one series, the same way `test_the_retention_machine_deletes_segments` does.

Rerun `test_every_failure_around_retention_recovers_without_losing_or_inventing` with a scenario that includes a TTL drop.

- [ ] **Step 2: Run them and watch them fail**

Run: `uv run pytest -q --no-cov tests/test_retention.py -k dropped`
Expected: they fail because nothing is dropped yet.

- [ ] **Step 3: Implement**

In the why-comment, say:
- why the drop happens at the roll: the same cadence as the rest of retention, and nothing is decided on recovery;
- why the TTL is compared with wall clock against the series' newest time: it is ADR 0029's comparison.

- [ ] **Step 4: Update the ADRs**

ADR 0030 gets a section "(A) by TTL", including the caveat that a series can outlive its TTL by up to one segment. In ADR 0029, the bullet "state for series that will never be written again" now points to 0030.

- [ ] **Step 5: Run the full suite and commit**

Message: `Drops series past the TTL at the roll (ADR 0030)`.

---

### Task 4: Catalog generations: the catalog shrinks, and IDs survive it

**Files:**
- Modify: `gregoreo/infrastructure/tenant_log.py`:
  - replace `CATALOG = "series.catalog"` with generation files;
  - the header gains `next_series_id`;
  - add `CATALOG_END`;
  - add `compact_catalog`;
  - recovery picks the generation.
- Modify: `gregoreo/application/store.py`: call compaction in `_retain` after segment deletes; restore `next_id` from the catalog.
- Modify: `docs/adr/0030-dropping-series.md`, `docs/adr/0025-segments-and-series-catalog.md` (Status: "Refined by 0030": it no longer only grows), `docs/adr/0029-retention-ttl-per-tenant.md` (the disk-limit caveat points to 0030), `README.md`.
- Test: `tests/test_tenant_log.py`, `tests/test_drop_series.py`, `tests/test_retention.py`, `tests/test_fuzz_decoders.py`.

**Interfaces:**
- Consumes: Task 2's `CATALOG_DROPS` entries; `SeriesRegistry.restore_next_id`.
- Produces:
  - `catalog_name(lsn: int) -> str` returns `f"series.{lsn:020d}.catalog"`, where `lsn` is the log's end when the generation was started. The first generation of a new log is `catalog_name(0)`.
  - The `CATALOG_HEADER` payload is `LOG_ID (16 bytes) | NEXT_SERIES_ID u64`.
  - The `CATALOG_END` payload is `COUNT u32 | SHA-256 (32 bytes)` over the base records. `COUNT` is the number of records between the header and the end, and the hash is computed the same way segments hash their records (`_hash_record`).
  - A generation file is laid out as:
    1. `CATALOG_HEADER`;
    2. the base `DEFINITIONS`/`CATALOG_DROPS` records;
    3. `CATALOG_END`;
    4. records appended while it is current.

    A new log writes a header and an `END` with count 0.
  - `TenantLog.compact_catalog(next_series_id: int) -> bool`. The store passes `registry.next_id`, because the log doesn't know the registry:
    - Let `S` be the oldest retained segment's start.
    - Every definition whose series has a drop entry with `DROP_LSN < S` can leave. It leaves together with that drop entry, since every record of the series lies before its drop.
    - If any can leave, the method writes the whole next generation (definitions and drops that remain, plus the `next_series_id` passed in), syncs it, deletes the old file, switches, and returns `True`.
    - Otherwise it returns `False` and writes nothing.
  - `TenantLog.next_series_id() -> int` returns the value from the current generation's header, for the store to pass to `SeriesRegistry.restore_next_id` at startup.
  - Recovery, as in the spec:
    - It uses the newest generation that has `CATALOG_END`.
    - A newer one without it is deleted, and so are older ones. Both deletions happen only after every check has passed.
    - Catalog files present with no complete generation is `WalCorrupted`.
    - So are an `END` whose count or hash doesn't match, and a header `next_series_id` that is ≤ the highest ID the generation holds.

- [ ] **Step 1: Write the failing tests**

```python
def test_a_dropped_definition_leaves_the_catalog_once_its_drop_segment_is_gone():
    # drop a, roll until the segment with the drop is deleted by the TTL ->
    # the catalog file's name changed, it no longer holds a's definition nor drop,
    # size() shrank
def test_ids_are_not_reused_after_the_highest_was_compacted_away():
    # define 1..3, drop 3, compact it away, restart: a new series gets 4
def test_a_crash_while_writing_a_generation_keeps_the_previous_one():
def test_a_crash_after_the_new_generation_and_before_the_old_delete_keeps_the_new_one():
def test_every_failure_around_catalog_compaction_recovers():
    # for_each_failure(..., deletes=True) over drop + rolls + compaction
def test_restart_after_the_drop_segment_is_gone_but_before_compaction_keeps_the_series_dropped():
    # Review Focus 5
def test_churn_no_longer_makes_the_disk_limit_delete_every_segment():
    # series churn with TTL drops and max_disk_bytes: once compaction runs, a roll
    # deletes no segment within its TTL that the limit alone would have kept
```

Add a refusal test for each new check:
- no complete generation;
- an `END` count mismatch;
- an `END` hash mismatch;
- `next_series_id` too low;
- a generation from another log id.

Fuzz the header and `CATALOG_END` decoders.

The retention state machine must still produce byte-identical media between the snapshot path and full replay. `FullReplay` reads the same catalog.

- [ ] **Step 2: Run them and watch them fail**

Run: `uv run pytest -q --no-cov tests/test_tenant_log.py tests/test_drop_series.py -k "catalog or compact or reused"`
Expected: they fail.

- [ ] **Step 3: Implement**

The why-comments say:
- why generations rather than a rename: no new `Medium` operation, the same pattern as SNAPSHOT_END, and fit for object storage;
- why a definition leaves only after its drop's segment is gone;
- why `next_series_id` lives in the header.

- [ ] **Step 4: Update the docs**

- ADR 0030 gets a section "The catalog shrinks: generations", including the options from the spec (generations, `Medium.replace`, definitions in snapshots).
- ADR 0025: update its status line, and change "It only grows" to point to 0030.
- ADR 0029: the disk-limit caveat now notes that churn which drops series shrinks the catalog.
- README: the status line and the catalog file name.

- [ ] **Step 5: Run the full suite, also without the fuzz file, and commit**

Run: `uv run pytest -q && uv run pytest -q --ignore=tests/test_fuzz_decoders.py && uv run ruff check . && uv run ruff format --check .`

Message: `Shrinks the catalog through generations; IDs survive it (ADR 0030)`.

---

### Task 5: The audit log (added with the user after Task 2)

**Spec:** the section "The audit log" in the spec.

**Files:**
- Create: `gregoreo/infrastructure/audit_log.py`, holding the file, the encoders, the `AUDITED` and `DATA_EVENTS` tables, and recovery.
- Create: `gregoreo/domain/audit.py`, holding `AuditEntry`, the decoded and readable form of each kind.
- Modify: `gregoreo/application/store.py`:
  - append audit entries after every durable WAL write that has auditable content;
  - catch up at recovery;
  - add `audit()`.
- Modify: `gregoreo/infrastructure/tenant_log.py`, whose `delete_segment` refuses a segment past the audit's last `SOURCE_LSN`.
- Modify: `gregoreo/infrastructure/event_log.py`: record type codes `AUDIT_HEADER = 15` and `AUDIT = 16`.
- Create: `docs/adr/0031-audit-log.md`, plus a README row. Add a short "Audit" section to `docs/checks.md` saying that receivers aren't the record and the audit log is.
- Test: `tests/test_audit_log.py` (new) and `tests/test_fuzz_decoders.py`.

**Interfaces:**
- Consumes:
  - Task 1: `Cause`, `SeriesDropped`, `DropReason`;
  - Task 2: `_drop`, catalog drops, and the registry's labels at drop time;
  - Task 4: compacted catalogs, so audit records carry labels and never bare IDs.
- Produces:
  - `AUDIT` kinds (u8):
    - `TRANSITION = 0`;
    - `CHECK_REMOVED = 1`;
    - `CONFIG_APPLIED = 2`;
    - `SERIES_DROPPED_OPERATOR = 3` (at, note, then each dropped series' labels);
    - `SERIES_DROPPED_TTL = 4` (at, count, lowest ID, highest ID);
    - `RETENTION_FORCED = 5`;
    - `DELIVERED = 6`.
  - A transition entry carries:
    - for `Cause.SAMPLE`, the deciding sample: labels, timestamp, value;
    - for `Cause.SERIES_DROPPED`, the drop's reason and note;
    - for `Cause.CONFIG`, neither.
  - `AUDITED: dict[type, encoder]` and `DATA_EVENTS = frozenset({SampleAppended, SeriesDefined})`.
  - `TimeSeriesStore.audit() -> Iterator[AuditEntry]`, in file order.
  - `audit.log` begins with `AUDIT_HEADER(log_id)`. Each record is `SOURCE_LSN u64 | KIND u8 | body`. One WAL write may produce several entries; write them as one record or as several, whichever keeps the 64 KiB cap. Splitting follows the existing patterns, such as `encode_series_dropped`.

- [ ] **Step 1: Write the failing tests in `tests/test_audit_log.py`**

```python
def test_every_domain_event_type_is_audited_or_data():
    # every member of the DomainEvent union, plus AlertTransition and CheckRemoved,
    # is in exactly one of AUDITED (keys) or DATA_EVENTS
def test_a_trigger_and_resolve_are_audited_with_their_samples():
    # labels, timestamp, value of the deciding sample; no plain sample is audited
def test_a_drop_closing_is_audited_with_reason_and_note():
def test_an_operator_drop_is_audited_with_every_series_labels():
def test_a_ttl_drop_is_audited_as_a_count_and_id_range():
def test_config_check_removed_retention_forced_and_delivered_are_audited():
def test_the_audit_outlives_the_segments_and_the_catalog_entries():
    # after retention deletes the segments and the catalog is compacted, audit()
    # still returns every entry with labels
def test_a_crash_between_the_wal_and_the_audit_is_caught_up_once():
    # for_each_failure over a scenario with decisions, a drop, a config change and
    # deliveries: after recovery, audit() == the audit of the uncrashed run, no duplicates
def test_a_segment_the_audit_has_not_reached_is_not_deleted():
def test_a_store_without_decisions_writes_only_the_header():
```

Add a refusal test for each refusal in the spec, asserting that the medium is unchanged. Add a fuzz test for the audit record decoder: the result is `WalCorrupted` or an exact re-encode.

`SnapshotEquivalence` gains one more check in its invariant: both stores' `audit()` are equal, and their audit files are byte-identical.

- [ ] **Step 2: Run them and watch them fail**

Run: `uv run pytest -q --no-cov tests/test_audit_log.py`
Expected: an ImportError for `gregoreo.infrastructure.audit_log`.

- [ ] **Step 3: Implement**

The why-comments say:
- why the audit is a projection written after the WAL, and not a second source of truth;
- why it never leads;
- why the catch-up is idempotent by `SOURCE_LSN`;
- why future events fail the build rather than being skipped.

- [ ] **Step 4: Write ADR 0031**

It covers the user's decisions:
- a separate file, compact, holding every domain event except raw data, future events included;
- no retention by gregoreo;
- the options: audit fields in the catalog, an external archive plugin only, or this.

- [ ] **Step 5: Run the full suite (with and without the fuzz file) and commit**

Message: `Keeps every domain fact but raw data in an audit log (ADR 0031)`.
