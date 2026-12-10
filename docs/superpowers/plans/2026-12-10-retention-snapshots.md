# Retention, Snapshots and WAL Truncation (core, in memory) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** The storage-independent core of retention: segments, a series catalog, check identities, `ConfigApplied`, snapshots at the start of each segment and TTL retention, all running over an in-memory medium that models crashes.

**Architecture:** A `Medium` port stores named files of records with the WAL's semantics (append is durable on return, LSN = byte offset). `MemoryMedium` implements it and can crash, tear a tail, or fail a chosen write. `TenantLog` implements the store's `EventLog` over any medium: segments, catalog, snapshots, retention logic live there, once. A disk medium is a later project, checked by the same contract tests; `open_store` keeps the single-file WAL until then.

**Tech Stack:** Python 3.13, standard library only, pytest, ruff (line length 100).

**Spec:** `docs/superpowers/specs/2026-12-10-retention-snapshots-design.md` (see its "Revision" section)

## Global Constraints

- Standard library only at runtime. Config is JSON (`json`).
- Correctness over speed (ADR 0022).
- Every decision gets an ADR in `docs/adr/` (next free number after Task 1b: 0025) and a row in `docs/adr/README.md`; code gets why-comments with options and trade-offs, in the project's style.
- Tests describe behaviour (they are the spec for a Rust rewrite). New tests use `MemoryMedium`; no new test touches the disk unless it is a contract test.
- LSNs over `MemoryMedium` are computed exactly as on disk: a record at LSN `l` with payload `p` ends at `l + HEADER_SIZE + len(p)`. LSN arithmetic is the same for every medium.
- Benchmarks keep working (`bench/memlog.py`, virtual clock). Retention is off unless configured.
- Defaults: segment size 64 MiB (`64 << 20`), TTL from config 15 days, future margin 10 min (600_000 ms), record cap `MAX_PAYLOAD_SIZE` (64 KiB).
- Never a moment without a durable copy: write the new copy, then delete the old one.
- No legacy-format compatibility.
- Before every commit: `uv run pytest -q` and `uv run ruff check . && uv run ruff format --check .`.
- **Tested like SQLite (added with the user after Task 1):**
  - 100% branch coverage of `gregoreo/` (`pytest --cov`, `fail_under = 100`, enforced in CI). `# pragma: no cover` only with a comment saying why the line can't run in tests (e.g. the other platform's sync).
  - Every scenario that writes durably also runs through `tests/faults.for_each_failure` (a failure, clean or torn, at every write in turn; after each, crash, recover, check the invariants).
  - Every new decoder (records, catalog, snapshot) gets a Hypothesis fuzz test: arbitrary or corrupted bytes give `WalCorrupted` or a valid prefix, never another exception or a wrong record.
  - The equivalence tests of Tasks 6 and 7 are Hypothesis stateful tests (`RuleBasedStateMachine`): random appends, notifier failures, config changes, rolls, crashes and restarts, compared with a reference store replaying the full log without retention.
  - Dev dependencies only: `hypothesis`, `pytest-cov`. Runtime stays standard library only.

## Review Focus

1. **Crash right after a roll, before the snapshot is complete**: newest segment holds a partial snapshot or nothing; startup drops it and starts from the previous one (Task 6).
2. **A batch bigger than the segment size**: rolls happen only between batches; a segment may exceed the limit by one batch (Task 2).
3. **A missing segment in the middle**: a gap in LSNs is corruption (`WalCorrupted`), never skipped (Task 2).
4. **A late sample for a series whose samples were all deleted**: after restart still rejected as out of order (Task 6).
5. **Owed notifications of a removed check**: superseded by its closing, never sent (revised in Task 6, ADR 0027; Task 4 first delivered them before it).

---

### Task 1: The medium port and a crash-modelling memory medium

**Files:**
- Create: `gregoreo/infrastructure/medium.py`, `tests/test_medium_contract.py`
- Create: `docs/adr/0023-core-first-over-a-storage-medium.md`

**Interfaces:**
- Produces:
  - `class RecordFile(Protocol)` — the `WriteAheadLog` surface: `recover() -> Iterator[tuple[int, int, bytes]]`, `read(start: int = 0)`, `append(rtype: int, payload: bytes) -> int`, `end: int`, `close()`. `WriteAheadLog` already satisfies it (with base 0).
  - `class Medium(Protocol)`: `names() -> list[str]` (sorted), `open(name: str, base: int = 0) -> RecordFile` (creates if missing), `delete(name: str) -> None`, `size(name: str) -> int` (bytes, headers included).
  - `MemoryMedium()` implements `Medium`; `MemoryRecordFile` implements `RecordFile` with `base`: first record's LSN is `base`. Test hooks on the medium:
    - `crash() -> MemoryMedium`: a new medium with every file as durable (all appended records; torn tails stay torn); open files of the old medium become unusable.
    - `tear(name: str)`: appends a torn record (invalid, only allowed last), so `recover()` cuts it.
    - `fail_after(n: int)`: the n-th next `append` across the medium raises `SimulatedCrash` *before* the record is stored.
  - Recovery semantics as on disk: an invalid record that is last is cut; one followed by valid records is `WalCorrupted`.

- [ ] **Step 1: Contract tests in `tests/test_medium_contract.py`**, parametrized over two fixtures: `MemoryMedium().open("f")` and a `WriteAheadLog(tmp_path / "f")` (base 0).

```python
def test_lsn_advances_by_header_and_payload(f):
    a = f.append(1, b"abc"); b = f.append(2, b"")
    assert b == a + HEADER_SIZE + 3 and f.end == b + HEADER_SIZE

def test_append_and_read_before_recover_are_refused(f_unrecovered): ...
def test_read_from_an_lsn(f): ...
```
and memory-only tests:
```python
def test_crash_keeps_what_was_appended():
    m = MemoryMedium(); f = m.open("x"); list(f.recover()); f.append(1, b"a")
    g = m.crash().open("x"); assert [p for _, _, p in g.recover()] == [b"a"]
def test_torn_tail_is_cut_on_recover(): ...
def test_failed_append_stores_nothing(): ...         # fail_after(1) -> SimulatedCrash; crash(); nothing there
def test_base_sets_the_first_lsn(): ...              # open("x", base=1000).append(...) == 1000
```

- [ ] **Step 2: Run** `uv run pytest tests/test_medium_contract.py -q` — Expected: FAIL (module missing).
- [ ] **Step 3: Implement** `medium.py`. `MemoryRecordFile` stores `(lsn, rtype, payload)` tuples, a torn entry as a sentinel.
- [ ] **Step 4: Run** `uv run pytest -q` — Expected: all pass.
- [ ] **Step 5: ADR 0023** — core first over a medium port; why a crash-modelling fake (a naive memory log hides "durable first, then act" bugs); contract tests make the later disk medium prove it behaves like the model; LSN arithmetic identical across media.
- [ ] **Step 6: Commit** — `"Adds a storage medium port and a memory medium that can crash (ADR 0023)"`

---

### Task 1b: Testing like SQLite — coverage gate, failure loop, fuzzing

**Files:**
- Modify: `pyproject.toml` (dev group: `hypothesis`, `pytest-cov`; `[tool.coverage.run] branch = true, source = ["gregoreo"]`; `[tool.coverage.report] fail_under = 100, show_missing = true`; pytest `addopts = "--cov --cov-report=term-missing"`; ruff `extend-exclude = ["docs"]`), `uv.lock`, `.github/workflows/ci.yml` (pytest step enforces the gate)
- Modify: `gregoreo/infrastructure/medium.py` (Task 1's parked findings)
- Create: `tests/faults.py`, `tests/test_faults.py`, `tests/test_fuzz_decoders.py`
- Modify: existing tests to reach 100% branch coverage of the existing code (today 92%: gaps in `event_log.py`, `wal.py`, `registry.py`, `http_ingest.py`, `store.py`, `threshold.py`, `n_of_m.py`, `series.py`)
- Create: `docs/adr/0024-tested-like-sqlite.md` (renumber the later ADRs of this plan by one: segments/catalog 0025, config 0026, snapshots 0027, alert level 0028, retention 0029)

**Interfaces:**
- Consumes: `MemoryMedium`, `SimulatedCrash` (Task 1).
- Produces:
  - `MemoryMedium.fail_after(n: int, *, torn: bool = False)`: `n >= 1` else `ValueError`; with `torn=True` the failing append leaves a torn entry, then raises.
  - `MemoryMedium.tear(name)` on an already-torn tail is a no-op (a run of garbage at the end is one torn tail, as on disk). `delete`/`size`/`tear` on a dead medium raise like `open`; `open(name, base)` with a `base` different from an existing file's raises `ValueError`.
  - `tests/faults.py`:
    ```python
    def for_each_failure(
        scenario: Callable[[MemoryMedium], object],
        check: Callable[[MemoryMedium], None],
        *, torn: bool = True,
    ) -> int:
        """Run `scenario` on a fresh medium failing at write 1, 2, 3, ... (clean, and torn if
        `torn`), each time calling `check` on the crashed medium, until the scenario completes
        without reaching the failure; then `check` once more. Returns the number of writes."""
    ```
  - `RecordFile` is `runtime_checkable`; a contract test asserts `isinstance(WriteAheadLog(...), RecordFile)`.

- [ ] **Step 1: Failing tests**

```python
# tests/test_faults.py
def test_for_each_failure_visits_every_write():
    seen = []
    def scenario(m):
        f = m.open("x"); list(f.recover())
        for i in range(3): f.append(1, bytes([i]))
    def check(m):
        f = m.open("x"); seen.append([p for _, _, p in f.recover()])
    assert for_each_failure(scenario, check, torn=False) == 3
    assert seen == [[], [b"\x00"], [b"\x00", b"\x01"], [b"\x00", b"\x01", b"\x02"]]

# tests/test_medium_contract.py (parametrized over memory and disk)
def test_torn_tail_is_cut(f_factory): ...                 # disk: append garbage bytes to the file
def test_corruption_before_valid_records_is_fatal(f_factory): ...  # disk: flip a byte in record 1 of 3
def test_read_from_inside_a_record_is_corruption(f): ...
def test_oversized_payload_is_refused(f): ...
def test_disk_log_satisfies_the_protocol(tmp_path): ...

# tests/test_fuzz_decoders.py
@given(st.binary(max_size=512), st.integers(0, 255))
def test_any_payload_decodes_or_is_corruption(payload, rtype): ...   # event_log._decode
@given(st.lists(st.binary(max_size=64), min_size=1, max_size=20), st.data())
def test_damaged_wal_recovers_a_prefix_or_refuses(tmp_path_factory, records, data):
    # write records with WriteAheadLog; truncate at a drawn offset or flip a drawn byte;
    # recover() either raises WalCorrupted or yields exactly a prefix of `records`
```

- [ ] **Step 2: Run** `uv run pytest tests/test_faults.py tests/test_fuzz_decoders.py tests/test_medium_contract.py -q` — Expected: FAIL.
- [ ] **Step 3: Implement** `faults.py`, the medium fixes, the config. Then raise coverage of existing code to 100% with behaviour tests (corrupted records of each kind, unparsable ingestion lines, unreachable-by-design branches marked with a reason).
- [ ] **Step 4: Run** `uv run pytest -q` — Expected: all pass, `Required test coverage of 100% reached`; `uv run ruff check . && uv run ruff format --check .` clean.
- [ ] **Step 5: ADR 0024** — tested like SQLite: what SQLite does (branch coverage + MC/DC in TH3, I/O-error and crash loops through a test VFS, fuzzing of damaged files, asserts) and what we take; limits: no MC/DC tool in Python (mutation testing with `mutmut` as the occasional stronger check), no allocation-failure injection; dev dependencies only.
- [ ] **Step 6: Commit** — `"Tests like SQLite: 100% branch coverage, a failure at every write, fuzzed decoders (ADR 0024)"`

---

### Task 2: `TenantLog`: segments and the series catalog over a medium

**Files:**
- Create: `gregoreo/infrastructure/tenant_log.py`, `tests/test_tenant_log.py`
- Modify: `gregoreo/infrastructure/event_log.py` (factor the payload codec into functions both logs use), `gregoreo/application/store.py` (`EventLog.roll_if_needed`), `bench/memlog.py` (no-op `roll_if_needed`), `gregoreo/__init__.py` (add `open_memory_store`)
- Create: `docs/adr/0025-segments-and-series-catalog.md`

**Interfaces:**
- Consumes: `Medium`, `RecordFile`, `MemoryMedium` (Task 1).
- Produces:
  - Names on the medium: segments `f"wal/{start:020d}.seg"`, catalog `"series.catalog"`.
  - `@dataclass(frozen=True) SegmentInfo(start: int, end: int, name: str)`.
  - `TenantLog(medium: Medium, segment_size: int = 64 << 20)` implements `EventLog` (`encode`, `append_encoded`, `append`, `recover`, `read`, `close`) plus `roll_if_needed() -> bool`, `segments() -> list[SegmentInfo]` (oldest first, active last), `delete_segment(start: int) -> None` (refuses the active one; asserts its definitions are in the catalog).
    - Segment order: closed segments must satisfy `next.start == prev.end`, else `WalCorrupted`; leading segments may be missing.
    - `append_encoded`: after each record, appends that record's `SeriesDefined` events (with their WAL LSNs) to the catalog in one record, then yields.
    - `recover()`: catalog first; yields catalog definitions whose LSN is below the first retained segment's start (LSN order), then every segment's events; definitions found in segments but missing from the catalog are appended to it before `recover()` returns its last event.
  - `EventLog.roll_if_needed() -> bool`: the store calls it after every `append_batch` and every delivery round. `WalEventLog` returns False.
  - `open_memory_store(medium: MemoryMedium, projections=(), notifier=None, clock=None, *, segment_size=64 << 20) -> TimeSeriesStore`.

- [ ] **Step 1: Failing tests in `tests/test_tenant_log.py`**

```python
def test_lsns_are_global_across_segments(): ...          # segment_size=64; names start at 0, then each previous end
def test_a_segment_may_exceed_the_limit_by_one_batch(): ...
def test_definitions_survive_deleting_their_segment():
    m = MemoryMedium()
    with open_memory_store(m, segment_size=64) as s:
        for t in (1, 2, 3): s.append({"__name__": "cpu"}, t, float(t))
    log = TenantLog(m, segment_size=64); list(log.recover())
    log.delete_segment(log.segments()[0].start); log.close()
    with open_memory_store(m, segment_size=64) as s:
        assert [x.timestamp for _, _, x in s.latest({"__name__": "cpu"})] == [3]
        s.append({"__name__": "cpu"}, 4, 4.0)            # same series, no new definition
def test_crash_between_wal_and_catalog_is_reconciled():
    # fail_after so the catalog append crashes after the WAL record; m = m.crash(); reopen:
    # the catalog holds the definition
def test_gap_between_segments_is_corruption(): ...       # delete a middle segment name directly on the medium
def test_torn_tail_of_the_active_segment_is_cut(): ...
def test_new_series_ids_continue_after_catalog_only_definitions(): ...
```

- [ ] **Step 2: Run** `uv run pytest tests/test_tenant_log.py -q` — Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `uv run pytest -q` — Expected: all pass.
- [ ] **Step 5: ADR 0025** — segments named by first LSN, LSN stays global (per-segment LSNs rejected: every stored LSN would change meaning; punch-hole rejected: not portable); roll by size, between batches; gaps are corruption. The catalog as a second source of truth (user's choice over carrying definitions in snapshots): WAL first, then catalog, reconciliation on recovery; grows forever, IDs never reused. Refines 0009/0018.
- [ ] **Step 6: Commit** — `"Splits the log into segments and keeps series in a catalog (ADR 0025)"`

---

### Task 3: Check identity and config from JSON

**Files:**
- Modify: `gregoreo/domain/checks/base.py`, `threshold.py`, `n_of_m.py`, `gregoreo/domain/delivery.py`, `gregoreo/infrastructure/event_log.py` (Delivery encodes `version`)
- Create: `gregoreo/config.py`, `tests/test_config.py`
- Modify: `tests/test_checks.py`, `tests/test_delivery.py` (new field)

**Interfaces:**
- Produces:
  - `SeriesCheck.definition() -> dict[str, object]` (abstract): `{"type": "threshold" | "n_of_m", "name", "matcher", ...every parameter}`.
  - `SeriesCheck.version -> str`: first 16 hex chars of SHA-256 of `json.dumps(self.definition(), sort_keys=True, separators=(",", ":"))`; `SeriesCheck.identity -> str` = `f"{name}@{version}"`.
  - `Transition` and `Delivery` gain `version: str` right after `check` (a u16 string in the Delivered encoding).
  - `gregoreo/config.py`:
    - `@dataclass(frozen=True) Retention(ttl_ms: int, max_disk_bytes: int | None = None, future_margin_ms: int = 600_000)`
    - `@dataclass(frozen=True) Config(retention: Retention, segment_size: int, checks: tuple[Check, ...])`
    - `load_config(directory) -> Config`: `<dir>/tenant.json` (`{"retention": "15d", "max_disk_bytes": null, "segment_size": 67108864}`, all optional; durations `<int><ms|s|m|h|d>`) and `<dir>/checks/*.json`, one check per file. Unknown type, unknown key or wrong type -> `ValueError` naming the file.
    - `repo_sha(directory) -> str`: `git rev-parse HEAD`; `"dirty:" + <sha256 of sorted identities>[:16]` if `git status --porcelain` is non-empty; `""` outside a repo.

- [ ] **Step 1: Failing tests in `tests/test_config.py`**

```python
def test_version_ignores_how_the_check_was_written():
    a = ThresholdCheck("cpu", {"host": "a", "__name__": "cpu"}, 0.9, for_duration=30)
    b = ThresholdCheck("cpu", {"__name__": "cpu", "host": "a"}, 0.90, for_duration=30)
    assert a.version == b.version and a.identity == f"cpu@{a.version}"
def test_any_parameter_change_is_a_new_version():
    assert ThresholdCheck("cpu", CPU, 0.9).version != ThresholdCheck("cpu", CPU, 0.95).version
    assert ThresholdCheck("cpu", CPU, 0.9).version != NOfMCheck("cpu", CPU, 0.9, 1, 1).version
def test_loaded_check_has_the_version_of_the_same_check_built_in_code(tmp_path): ...
def test_tenant_defaults(tmp_path):
    assert load_config(tmp_path).retention.ttl_ms == 15 * 24 * 3600 * 1000
def test_unknown_key_is_rejected_with_the_file_name(tmp_path): ...
def test_wrongly_typed_parameter_is_rejected(tmp_path): ...     # "threshold": "0.9"
def test_transitions_and_deliveries_carry_the_version(): ...    # open_memory_store
```

- [ ] **Step 2: Run** `uv run pytest tests/test_config.py -q` — Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `uv run pytest -q` — Expected: all pass.
- [ ] **Step 5: Commit** — `"Gives checks an identity of name and content hash; loads them from JSON"` (its ADR comes with Task 4).

---

### Task 4: `ConfigApplied`, closing removed identities, announcing new ones

**Files:**
- Modify: `gregoreo/domain/events.py`, `gregoreo/domain/__init__.py`, `gregoreo/infrastructure/event_log.py` (record type `CONFIG_APPLIED = 10`; 5 is the catalog's DEFINITIONS), `gregoreo/application/store.py`
- Create: `gregoreo/domain/open_alerts.py`, `tests/test_identity.py`
- Create: `docs/adr/0026-config-from-the-repo-identity-and-config-applied.md`

**Interfaces:**
- Consumes: `identity`/`version`, `Transition.version` (Task 3); `open_memory_store` (Task 2).
- Produces:
  - `ConfigApplied(sha: str, identities: tuple[str, ...], at: int)` — a `DomainEvent`, identities sorted.
  - `OpenAlerts`: `record(t: Transition) -> None`; `open_for(identity: str) -> list[tuple[SeriesId, Labels, CheckState]]` — the newest decided state per `(identity, series)` when not OK (pending transitions count as decided).
  - `TimeSeriesStore.__init__(..., config_sha: str = "")`. After replay, before delivering: `previous` = identities of the last `ConfigApplied` seen (empty if none); `current` = identities of the given checks. If they differ and either is non-empty, append `ConfigApplied(config_sha, current, clock())`; with its LSN `L`:
    - each identity in `previous - current`: for each open series, `Transition(name, version, series, labels, state, OK, L, timestamp=newest sample ts of the series, value=nan)` goes to pending;
    - each check in `current - previous`: replay fed it the log but its decisions were discarded; for each series it ends in FIRING, `Transition(..., OK, FIRING, L, ...)` goes to pending.
  - Checks whose identity is in `previous` replay as today (owed transitions past the delivered position stay owed).

- [ ] **Step 1: Failing tests in `tests/test_identity.py`** (all on `MemoryMedium`, restarts via `m.crash()` or reopening `m`)

```python
def test_removing_a_check_closes_its_open_alerts():
    m = MemoryMedium()
    with open_memory_store(m, [cpu_high()], RecordingNotifier()) as s: s.append(CPU, 1, 1.0)
    n = RecordingNotifier()
    with open_memory_store(m, [], n): pass
    [t] = n.sent
    assert (t.check, t.from_state, t.to_state) == ("cpu_high", FIRING, OK)
    assert isinstance(event_at(m, t.lsn), ConfigApplied)
def test_changing_a_check_closes_the_old_identity_and_announces_the_new(): ...
    # threshold 0.9 -> 0.8 with value 1.0: sent == [old FIRING->OK, new OK->FIRING], same LSN, versions differ
def test_changed_check_that_is_ok_now_only_closes(): ...        # 0.9 -> 1.5
def test_unchanged_checks_write_no_config_applied_and_send_nothing(): ...
def test_owed_notifications_of_a_removed_check_go_out_before_its_closing(): ...
def test_config_applied_records_the_sha(): ...                   # config_sha="abc123"
def test_store_without_checks_writes_no_config_applied(): ...
```

- [ ] **Step 2: Run** `uv run pytest tests/test_identity.py -q` — Expected: FAIL.
- [ ] **Step 3: Implement.** Existing tests restarting with the *same* checks must pass unchanged; adjust only those restarting with *different* checks, and list them in the commit message.
- [ ] **Step 4: Run** `uv run pytest -q` — Expected: all pass.
- [ ] **Step 5: ADR 0026** — facts and state vs configuration; config from the user's repo (JSON now, YAML later); identity = name@content hash (not the commit SHA: every commit would invalidate every snapshot); `ConfigApplied(sha, identities, at)` written whenever identities change, `sha=""` when unknown; audit path LSN -> commit -> `git show`; removed identity closes, new identity announces; a firing check edited shows as resolve + fire.
- [ ] **Step 6: Commit** — `"Records applied config and closes alerts of removed checks (ADR 0026)"`

---

### Task 5: State codecs and the snapshot model

**Files:**
- Modify: `gregoreo/domain/checks/base.py`, `threshold.py`, `n_of_m.py`
- Create: `gregoreo/domain/snapshot.py`, `gregoreo/infrastructure/snapshot_codec.py`, `tests/test_snapshot_codec.py`

**Interfaces:**
- Produces:
  - Per check type: `encode_state(state: S) -> bytes`, `decode_state(data: bytes) -> S` (explicit `struct` layouts and enum codes, like `_STATE_CODE`; `None` encoded explicitly).
  - `SeriesCheck.snapshot() -> bytes`; `SeriesCheck.restore(data: bytes, labels: Mapping[SeriesId, Labels]) -> None` (replaces tracked series and states; outbox untouched).
  - `@dataclass(frozen=True) Snapshot(lsn: int, checks: dict[str, bytes], pending: tuple[Transition, ...], delivered: int, open_alerts: tuple[tuple[str, SeriesId, CheckState], ...], last_timestamps: dict[SeriesId, int], config: ConfigApplied | None)` — `checks` keyed by identity.
  - `snapshot_codec.encode(s: Snapshot) -> list[bytes]` (each ≤ `MAX_PAYLOAD_SIZE`; a section may span payloads) and `decode(payloads: Sequence[bytes]) -> Snapshot` (`WalCorrupted` on malformed input).

- [ ] **Step 1: Failing tests**

```python
@pytest.mark.parametrize("state", [ThresholdState(), ThresholdState(ThresholdPhase.RESOLVING, 5, 9)])
def test_threshold_state_round_trips(state):
    assert ThresholdCheck.decode_state(ThresholdCheck.encode_state(state)) == state
def test_n_of_m_state_round_trips(): ...
def test_check_restored_from_its_snapshot_decides_like_the_original(): ...
    # events 0..k into A; snapshot; restore into fresh B; events k..n into both: same drains, same states
def test_snapshot_round_trips_across_many_payloads(): ...      # 5,000 series -> >1 payload, each <= cap
def test_truncated_snapshot_payload_is_corruption(): ...
```

- [ ] **Step 2: Run** `uv run pytest tests/test_snapshot_codec.py -q` — Expected: FAIL.
- [ ] **Step 3: Implement.** Why-comment: explicit codecs, not pickle (format tied to class layout; useless to the Rust rewrite).
- [ ] **Step 4: Run** `uv run pytest -q` — Expected: all pass.
- [ ] **Step 5: Commit** — `"Encodes check state and snapshots explicitly, per check type"`

---

### Task 6: Snapshots at the start of a segment; recovery from them

**Files:**
- Modify: `gregoreo/infrastructure/tenant_log.py`, `gregoreo/infrastructure/event_log.py` (`SNAPSHOT = 6`, `SNAPSHOT_END = 7`, `SEGMENT_HEADER = 8`, `CATALOG_HEADER = 9`), `gregoreo/application/store.py`, `gregoreo/domain/registry.py`, `bench/memlog.py`
- Create: `tests/test_snapshots.py`
- Create: `docs/adr/0027-snapshot-at-the-start-of-each-segment.md`

**Interfaces:**
- Consumes: `Snapshot`, codecs (Task 5); `OpenAlerts` (Task 4); `TenantLog` (Task 2).
- Produces:
  - `EventLog.recover() -> tuple[Snapshot | None, Iterator[Recorded[DomainEvent]]]` (protocol change; `WalEventLog` and `MemoryEventLog` return `(None, ...)`).
  - `EventLog.roll(snapshot: Callable[[int], Snapshot]) -> bool` replaces `roll_if_needed`: if the active segment needs a roll, starts a segment at LSN `L`, writes `SNAPSHOT` payloads of `snapshot(L)` then `SNAPSHOT_END`, returns True. Only after `SNAPSHOT_END` does the segment take events.
  - **Segment header and hash chain (decided with the user after Task 3):** every segment's first record is `SEGMENT_HEADER(log_id: bytes[16], start_lsn: u64, prev_hash: bytes[32])`, written by `roll` before the snapshot; the catalog's first record is `CATALOG_HEADER(log_id)`.
    - `log_id`: 16 random bytes (`os.urandom`, injectable as `TenantLog(..., new_log_id: Callable[[], bytes] = ...)` for tests), created with the log's first segment; every segment and the catalog must carry the same one, else `WalCorrupted` ("segment belongs to another log"). Catches a foreign or re-created log.
    - `prev_hash`: SHA-256 of the previous segment's records, computed medium-independently over each record as `lsn u64 | rtype u8 | len u32 | payload` in order (32 zero bytes for the log's very first segment). Recovery verifies every closed segment against its successor's header; the oldest retained segment's own `prev_hash` can't be checked (its predecessor is gone) and isn't. Catches segments glued together from two forks of one log, and a replaced segment.
    - A segment without a header is corruption, except the newest one when it is empty (crash during roll, dropped as below).
    - Known limit, for the ADR: the chain *detects* mixed forks; *preventing* two writers of one tenant (a lease with an epoch) is the operator's job (ADR 0020), later.
  - `TenantLog.recover()`: a newest segment without `SNAPSHOT_END` (partial or empty) is deleted first; returns the newest segment's snapshot and every retained segment's events (snapshot records excluded).
  - `SeriesRegistry.last_timestamps() -> dict[SeriesId, int]`, `restore_last_timestamps(m: Mapping[SeriesId, int])`; `RecordBatch` checks order against them.
  - Store recovery: replay every event; a check whose identity has a section is restored when replay reaches `snapshot.lsn` (labels from the registry) and receives events only after it; checks without a section warm up (Task 4 rules); non-check projections get every retained event. Pending, delivered position, open alerts, last timestamps and the last `ConfigApplied` come from the snapshot and are advanced by events past `snapshot.lsn`.

- [ ] **Step 1: Failing tests in `tests/test_snapshots.py`**

```python
@pytest.mark.parametrize("seed", range(50))
def test_restoring_from_snapshots_equals_replaying_everything(seed):
    # seeded workload: 2 checks, 20 series, 2,000 samples around the thresholds, a notifier
    # failing 10% of calls; A: segment_size=1 << 30 (never rolls), B: segment_size=512
    # reopen both: same check states, pending, open alerts; then delete all of B's closed
    # segments and reopen: still the same
def test_new_segment_begins_with_a_complete_snapshot(): ...
def test_crash_inside_a_snapshot_drops_the_new_segment(): ...   # fail_after during SNAPSHOT writes
def test_empty_newest_segment_is_dropped(): ...
def test_quarantined_check_has_no_section_and_warms_up(): ...
def test_out_of_order_guard_survives_deleted_samples(): ...
def test_segment_from_another_log_is_corruption(): ...        # copy a segment between two media with different log_ids
def test_catalog_from_another_log_is_corruption(): ...
def test_segments_from_two_forks_are_corruption(): ...
    # crash-copy a medium into A and B, write different batches to each until both roll twice,
    # put B's newest closed segment into A -> WalCorrupted (hash chain)
def test_forks_alone_each_recover(): ...                      # A and B separately are fine
```

Every recovery check gets its own refusal test (no repair, the medium unchanged): bad record CRC, foreign `log_id` in a segment and in the catalog, end != next `start_lsn`, broken hash chain, catalog disagreeing with a segment. Hashes are verified while the segments are read for replay (no extra pass).

- [ ] **Step 2: Run** `uv run pytest tests/test_snapshots.py -q` — Expected: FAIL.
- [ ] **Step 3: Implement.** A snapshot is taken between batches, after that batch's delivery round.
- [ ] **Step 4: Run** `uv run pytest -q` and `uv run python -m bench --help` — Expected: all pass, bench imports.
- [ ] **Step 5: ADR 0027** — segment header with a random `log_id` (why not the tenant id: re-created tenants and copies share a name but not a history; Postgres' system identifier, SQLite's WAL salt) and a hash chain across segments (like git's parent hashes: mixed forks and replaced segments are detected; preventing two writers is the operator's lease, later); snapshot at the *start* of a segment (at the end it would be deleted with the segment it frees); records in the log, not snapshot files (no temp + rename; one corruption story) at the cost of multi-record snapshots; per identity; pending notifications in the snapshot, so a down notifier never blocks retention.
- [ ] **Step 6: Commit** — `"Begins every segment with a snapshot and recovers from it (ADR 0027)"`

---

### Task 6b: One alert per check; `independent_by`

Spec: "A check is one alert; `independent_by` splits it". User-facing explanation and the marble diagrams the tests must reproduce: `docs/checks.md`.

**Files:**
- Modify: `gregoreo/domain/checks/base.py` (`SeriesCheck` gains `independent_by`, alert state per group, alert-level drain), `threshold.py`, `n_of_m.py` (constructor + `definition()`), `gregoreo/config.py` (optional `independent_by`: list of unique strings), `gregoreo/domain/delivery.py`, `gregoreo/domain/open_alerts.py`, `gregoreo/application/store.py`, `gregoreo/infrastructure/event_log.py` (Delivered codec), `gregoreo/infrastructure/snapshot_codec.py` (pending notifications, open alerts), notifier adapters, `docs/checks.md` (drop the "Status: planned" note)
- Create: `tests/test_alerts.py`, `docs/adr/0028-a-check-is-one-alert.md`

**Interfaces:**
- Consumes: `Transition`, `CheckRemoved`, `Notification`, `OpenAlerts`, `Delivery`, snapshot codec (Tasks 4–6).
- Produces:
  - `SeriesCheck(name, matcher, ..., independent_by: Sequence[str] = ())`; stored sorted and unique; in `definition()` (so in `version`) only when non-empty, so existing identities don't change.
  - Series-level transitions become internal to the check. `drain()` returns alert-level notifications: `AlertTransition(check, version, group: Labels, from_state, to_state, lsn, timestamp, series_id, labels, value)` — `group` = the series' labels restricted to `independent_by` (missing label = ""), `series_id/labels/value` = the causing sample; states only OK and FIRING. `type Notification = AlertTransition | CheckRemoved`.
  - Alert state per group is derived from series states (count of FIRING series), so a snapshot needs no extra section for it; `restore()` recomputes it.
  - `Delivery`/`Delivered` and `OpenAlerts` keyed by (identity, group); dedup key (check, version, group, lsn).
  - Announcement of a new identity: one FIRING per group with ≥1 series FIRING at the end of warm-up, at the ConfigApplied LSN.

- [ ] **Step 1: Failing tests** — each diagram in `docs/checks.md` becomes a test with exactly its samples and its notifications:

```python
def test_one_alert_per_check_fires_once_and_resolves_once(): ...      # diagram 1: FIRING@a,t20; OK@b,t60; nothing at t40
def test_independent_by_gives_one_alert_per_label_value(): ...        # diagram 2: x fires t20/resolves t60, y fires t50/resolves t70
def test_series_without_an_independent_by_label_is_in_the_empty_group(): ...
def test_evaluation_stays_per_series(): ...                           # diagram 3: nothing fires
def test_pending_series_do_not_open_the_alert(): ...
def test_changing_independent_by_is_a_new_identity(): ...             # close + announce per group
def test_empty_independent_by_keeps_the_old_version(): ...            # identities from Task 3 unchanged
def test_duplicate_after_crash_has_the_same_key(): ...                # Delivered not durable -> same (check, version, group, lsn)
def test_restored_check_decides_like_the_original_at_alert_level(): ...
def test_config_rejects_bad_independent_by(): ...                     # not a list, non-strings, duplicates
```
  Plus: Delivered and snapshot decoders keep the fuzz property (WalCorrupted or exact re-encode) with the new group field; the Task 6 stateful equivalence test runs at alert level; a `for_each_failure` scenario of an alert firing and resolving across crashes.
- [ ] **Step 2: Run** `uv run pytest tests/test_alerts.py -q` — Expected: FAIL.
- [ ] **Step 3: Implement.** Why-comments: alert level in the write path vs Alertmanager grouping at send time; per-series evaluation kept (diagram 3).
- [ ] **Step 4: Run** `uv run pytest -q` — Expected: all pass, coverage 100%.
- [ ] **Step 5: ADR 0028** — one alert per check; `independent_by`; notification key; receiver contract (duplicates, resolve without trigger); README ADR row.
- [ ] **Step 6: Commit** — `"A check is one alert, split by independent_by (ADR 0028)"`

---

### Task 7: Retention

**Files:**
- Modify: `gregoreo/application/store.py`, `gregoreo/domain/registry.py`, `gregoreo/domain/series.py`, `gregoreo/domain/events.py`, `gregoreo/infrastructure/event_log.py` (`RETENTION_FORCED = 11`), `gregoreo/infrastructure/tenant_log.py`, `gregoreo/__init__.py`, `README.md`
- Create: `tests/test_retention.py`
- Create: `docs/adr/0029-retention-ttl-per-tenant.md`; update `docs/adr/0019-...md` (refined by 0029; dashboard downsampling stays inside gregoreo, later)

**Interfaces:**
- Consumes: `Retention` (Task 3), `roll` (Task 6), `segments()`/`delete_segment()` (Task 2), `Medium.size` (Task 1).
- Produces:
  - `TimeSeriesStore(..., retention: Retention | None = None)`; `open_memory_store(..., retention=None)`.
  - `SegmentInfo` gains `newest_timestamp: int | None` (tracked while appending and recovering).
  - `RetentionForced(start: int, end: int, reason: str, at: int)` — a `DomainEvent`.
  - `Series.evict_before(ts: int)`, `SeriesRegistry.evict_before(ts: int)` (definitions and newest timestamps stay).
  - Rejections in `RecordBatch.record`, reported per sample like today: `TooOld` if `ts < clock() - ttl_ms`, `TooFarInFuture` if `ts > clock() + future_margin_ms` (both `ValueError` subclasses).
  - After every successful `roll`: delete each closed segment except the newest whose `newest_timestamp < clock() - ttl_ms`; then while `max_disk_bytes` is set and the medium's total size exceeds it, delete the oldest closed segment and append `RetentionForced(start, end, "max_disk_bytes", clock())`; then `registry.evict_before(clock() - ttl_ms)`.

- [ ] **Step 1: Failing tests in `tests/test_retention.py`** (a controllable clock)

```python
@pytest.mark.parametrize("seed", range(50))
def test_retention_does_not_change_any_decision(seed):
    # Task 6's workload, timestamps following the clock, a TTL that deletes most segments
    # during the run; every notified transition and final state == a store without retention
def test_segment_past_ttl_is_deleted_at_the_next_roll(): ...
def test_segment_with_a_recent_sample_is_kept(): ...
def test_disk_limit_deletes_early_and_records_it(): ...      # RetentionForced among the events
def test_too_old_and_future_samples_are_rejected(): ...
def test_old_samples_leave_ram_but_latest_still_answers(): ...
def test_without_retention_nothing_is_deleted(): ...
```

- [ ] **Step 2: Run** `uv run pytest tests/test_retention.py -q` — Expected: FAIL.
- [ ] **Step 3: Implement.** Why-comments: wall clock vs data time (retention is policy, not a decision); far-future rejection (one sample from 2030 would age out a tenant).
- [ ] **Step 4: Run** `uv run pytest -q`, `uv run ruff check . && uv run ruff format --check .` — Expected: all pass, clean.
- [ ] **Step 5: ADR 0029 + README** — TTL per tenant (two TTLs = two tenants); deletion conditions; disk limit off by default, `RetentionForced` when it bites (Prometheus' `retention.size` analogue); RAM eviction; ingestion bounds; the disk medium as the next project. README "Status" and the ADR index rows.
- [ ] **Step 6: Commit** — `"Deletes segments past the tenant's TTL without changing a decision (ADR 0029)"`

---

## Next project (not this plan)

Also there: background verification (scrub) — a `gregoreo verify` command and/or a periodic check running the recovery checks on closed segments without starting the store (bit rot between restarts; ZFS scrub, `pg_amcheck`).

The disk medium: `DiskMedium(directory)` with `WriteAheadLog(path, base)` files, directory syncs on create and delete, run through `tests/test_medium_contract.py`; then `open_store` switches to `TenantLog(DiskMedium(path))`, and `python -m gregoreo serve --data --config [--sha]` loads config with `load_config`/`repo_sha`.
