# HA leader change: causing sample in the audit — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** The audit's `HaLeaderEntry` carries the sample that caused the leader change, and the entry is identical whether it was written live or derived again after a crash.

**Architecture:** The WAL does not change. The change already sits in the EVENTS record of its causing sample, just before that sample's `SampleAppended`. The store attaches the sample when it hands the fact to the audit:
- live, from the batch it is writing;
- during recovery's catch-up, from the next `SampleAppended` that replay meets.

Audit kind 7's body gains LABELS and VALUE, encoded as a transition's sample.

**Tech Stack:** Python 3.14, stdlib only. Tests use pytest and Hypothesis.

**Spec:** docs/superpowers/specs/2026-12-11-ha-change-cause-design.md

## Global Constraints

- No change to the WAL: `HaLeaderChanged`, `encode_ha_leader_changed` and `EntryType` stay as they are.
- Audit kind 7 (`HA_LEADER_CHANGED`) changes in place. Add no new AuditKind code. Old bodies without a sample are refused as `WalCorrupted`, never misread.
- The sample's value is kept bit for bit, and NaN is allowed. `HaLeaderEntry` does not refuse NaN.
- The sample's labels are the stored labels: `gregoreo_cluster` is kept and the replica label is removed (ADR 0035).
- ADR 0031: the audit written live equals the audit caught up after a crash.
- ADR 0024:
  - 100% branch coverage with `uv run pytest` and with `uv run pytest --ignore=tests/test_fuzz_decoders.py`;
  - every refusal has a test that also shows the medium unchanged;
  - every decoder is fuzzed.
- Why-comments name the options. ADRs 0031 and 0034 are updated.
- Commit trailer: `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Review Focus

1. **A NaN causing sample.** Dataclass `==` is False for NaN, so the tests must compare the value's bits (`struct.pack("<d", v)`), not the entries.
2. **A change whose sample defines a new series.** Replay meets `HaLeaderChanged`, then `SeriesDefined`, then `SampleAppended`. The labels must come from the registry after the definition has been dispatched.
3. **Several changes in one batch.** Two clusters can elect in the same `append_batch`. Each change gets its own sample, never a neighbour's.
4. **A catch-up whose `audited_to` falls between a change and its sample.** That can't happen: one record is one write, and no two writes share a SOURCE_LSN. Assert it rather than handle it. If a pending change has no sample when replay ends, raise. Pin that in a test that writes a change with no sample after it (the `_with_change` helper in tests/test_ha_store.py).
5. **Reading an old kind-7 body,** the WAL payload alone. It must be refused as `WalCorrupted`.

---

### Task 1: The entry and its codec

**Files:**
- Modify: `gregoreo/domain/audit.py`: `HaLeaderEntry`, and `Audited` gets a `sample` field
- Modify: `gregoreo/infrastructure/audit_log.py`: `_ha_leader`, `_encode_body`, the kind-7 decode
- Test: `tests/test_audit_log.py`, `tests/test_fuzz_decoders.py`

**Interfaces:**
- Produces:
  - `HaLeaderEntry(lsn: int, change: HaLeaderChanged, sample: DecidingSample)`. `sample` is required.
  - `Audited(..., sample: DecidingSample | None = None)`, a new keyword field after `drop`.
  - `encode_entry(Audited(lsn, change, sample=s))` gives `HaLeaderEntry(lsn, change, s)`. Without a sample it raises `ValueError("an HA leader change at LSN {lsn} without its sample")`, the same style as the drop-labels refusal.
  - Kind-7 body: `encode_ha_leader_changed(change) + encode_labels(sample.labels) + _VALUE.pack(sample.value)`.

- [ ] **Step 1: Write the failing tests** in `tests/test_audit_log.py`
  - Update the existing `HaLeaderEntry(...)` constructions (around lines 1026-1090) to pass a sample.
  - Add:
    - `test_ha_leader_entry_round_trips_its_sample`: for a value of 0.5 and for a NaN with payload bits `0x7ff0000000000002` (the staleness marker), `decode(encode_body(e))` gives the same change and labels, and the same value bits.
    - `test_ha_leader_entry_without_its_sample_is_refused`: the old body, `encode_ha_leader_changed(change)` alone, is decoded through `AuditLog` on a MemoryMedium and raises `WalCorrupted`. The medium bytes are the same before and after.
    - `test_an_ha_change_handed_over_without_its_sample_is_not_encoded`: `encode_entry(Audited(1, change))` raises `ValueError`, with a message matching "without its sample".
- [ ] **Step 2: Run them and see them fail.** Run `uv run pytest tests/test_audit_log.py -q --no-cov`. Expected: failures on the missing `sample`.
- [ ] **Step 3: Implement.** Add the fields, encode and decode as in Interfaces, and update the docstring of `HaLeaderEntry`:
  - the sample is its cause (ADR 0031);
  - its labels are the stored ones;
  - NaN is allowed, with a why-comment: a staleness marker that reaches the log can elect, unlike a transition's sample.
- [ ] **Step 4: Fuzz.** In `tests/test_fuzz_decoders.py`, build `HaLeaderEntry` with a sample strategy. Reuse the existing labels and float strategies, NaN included, and compare by bits where needed.
- [ ] **Step 5: Run the file's tests and the fuzz.** Run `uv run pytest tests/test_audit_log.py tests/test_fuzz_decoders.py -q --no-cov`. Expected: PASS.
- [ ] **Step 6: Commit,** with only these files.

### Task 2: The store hands the sample over, live and on catch-up; docs

**Files:**
- Modify: `gregoreo/application/store.py`. The live path is in `append_batch` (the facts loop around line 590). The catch-up is in recovery (the `facts.append(self._fact(entry))` loop around line 362).
- Modify: `docs/adr/0031-audit-log.md`, `docs/adr/0034-ha-pairs-a-leader-per-cluster.md`, and `docs/event-storming.md` if it lists the fields of the audit entry.
- Modify: `tests/containers/conftest.py`, `assert_audit_agrees_with_the_wal`. A `HaLeaderEntry`'s sample must equal the WAL sample written right after the change: the stored series' labels, and the value by bits.
- Test: `tests/test_ha_store.py`

**Interfaces:**
- Consumes: `Audited(lsn, change, sample=DecidingSample(labels, value))` and `HaLeaderEntry.sample` from Task 1.

- [ ] **Step 1: Write the failing tests** in `tests/test_ha_store.py`
  - `test_an_election_and_a_takeover_are_audited_with_their_sample`. Use `_FAILOVER` and `_FAST`. Every `HaLeaderEntry` in `s.audit()` has `sample.labels == _stored(cluster, host="web")` and `sample.value == float(change.at)`. This includes the batch where `eu` and `us` change together (Review Focus 3).
  - `test_a_nan_sample_that_elects_is_audited_with_its_bits`. The staleness NaN elects a first leader, and the entry's value bits equal the bits sent.
  - `test_the_audit_caught_up_after_any_crash_equals_the_live_one`. Extend `_failover`'s `for_each_failure` sweep. After each crash point, open the store, then compare its `audit()` HA entries with the uncrashed run's entries up to the same LSN (by LSN, change, labels and value bits). Also reopen a second time and check it agrees. A change whose sample defines a new series (the first batch of each cluster) and one whose sample doesn't (`b` taking over `eu`) are both in `_FAILOVER` (Review Focus 2).
  - `test_a_change_without_its_sample_in_the_log_refuses_to_open`. Use `_with_change` (a change with no sample after it) on a store whose audit lags. Opening raises, and the medium is unchanged. If `_with_change` can't produce a lagging audit, write the change with the audit cut, as the existing catch-up tests do.
- [ ] **Step 2: Run them and see them fail.** Run `uv run pytest tests/test_ha_store.py -q --no-cov`.
- [ ] **Step 3: Implement the live path.**
  - In `append_batch`, the change belongs to the sample of the same `accepted` entry, which is its last event (`SampleAppended`).
  - Build `DecidingSample(Labels.of(stripped), value)` from the labels and value that this index's sample used, and pass it in `Audited(lsn, event, sample=...)`.
- [ ] **Step 4: Implement the catch-up.**
  - In the recovery loop, hold a `HaLeaderChanged` fact without appending it.
  - At the next `SampleAppended`, after `self._dispatch(entry)` (so a `SeriesDefined` before it has registered the labels), complete it: the labels from `self._registry.labels()[series_id]`, and the value from the event's sample. Then append it to `facts`.
  - If a fact is still pending when the loop ends, raise `WalCorrupted("an HA leader change at LSN {lsn} without its sample")`. Write a why-comment: one record holds both, so this is damage.
- [ ] **Step 5: Run the tests,** then the whole suite both ways (`uv run pytest`, and `uv run pytest --ignore=tests/test_fuzz_decoders.py`), then `uv run ruff check && uv run ruff format --check`. Expected: all pass, 100% both ways.
- [ ] **Step 6: Update the docs.**
  - ADR 0031: a leader change is a decision with its cause.
  - ADR 0034: the audit paragraph. The entry carries the causing sample, with no WAL change, and the reason why.
  - event-storming, if it applies.
  - The container conftest check.

  Run `uv run pytest -m containers --collect-only -q` to prove it still imports.
- [ ] **Step 7: Commit,** with only these files.
