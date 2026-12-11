# Problems as facts — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A quarantined check and a failing delivery become facts in the WAL. Replay obeys them, the audit keeps them, and `GET /status` lists them.

**Architecture:**
- Three new domain events become records of their own: `CheckQuarantined`, `DeliveryFailing`, `DeliveryRestored`.
- A `Problems` projection, part of the snapshot, holds the open problems.
- The store writes the facts live, only on transitions. Recovery pre-reads quarantine facts so that replay quarantines at L itself, and writes a fact that a crash lost.
- The writer thread publishes an immutable status view after each batch. The HTTP handler renders it.

**Tech Stack:** Python 3.14, stdlib only. Tests use pytest and Hypothesis.

**Spec:** docs/superpowers/specs/2026-12-11-problems-as-facts-design.md. Read it whole. Every *(my call)* in it is decided and binding.

## Global Constraints

- **Codes.**
  - Record types: `CHECK_QUARANTINED = 18`, `DELIVERY_FAILING = 19`, `DELIVERY_RESTORED = 20`.
  - Audit kinds: `CHECK_QUARANTINED = 9`, `DELIVERY_FAILING = 10`, `DELIVERY_RESTORED = 11`.
  - Snapshot `_VERSION = 3`. Older versions are refused, with no legacy compatibility.
- **Errors are values:** `ErrorValue(type: str, message: str)`. The message is cut to `MAX_ERROR_MESSAGE = 512` characters by `ErrorValue.of(exc)`. It is never an exception object.
- **Only transitions are facts.** Every failed attempt goes to the log line only.
- **Replay never appends.** The store has an explicit live/replay mode.
- **Wall time** is evidence in a fact and in views. Nothing decides by it.
- **No system alerts through the notifier.** Delivery stays "never skips" (ADR 0006).
- **The admin API is our own:** `GET /status` gives 200 when there are no problems and 503 when there are any. The body is JSON with the exact field names from the spec's example: `status`, `durable_lsn`, `as_of_lsn`, `problems[]`, `id`, `kind`, `subject`, `since{lsn,at}`, `cause`, `error`, `impact`, `remedy{text,actions[{action,…,available}]}`.
- **ADR 0024:**
  - 100% branch coverage with `uv run pytest` and with `uv run pytest --ignore=tests/test_fuzz_decoders.py`;
  - every new decoder is fuzzed;
  - a refusal test for each new recovery check, leaving the medium unchanged;
  - `for_each_failure` crash sweeps over each fact's append;
  - the equivalence machine gains steps for these facts.
- Why-comments name the options. Commit trailer: `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. Never push.

## Review Focus

1. **A check that raises while it warms up** (subscribe or a new config). It must get a fact, since it is configured but blind from the start. A plain projection that is not a `Check` gets none. (Task 3)
2. **A delivery round that sends some notifications and then fails.** It must write `Delivered` first, then `DeliveryFailing`. A later round with nothing pending must still write `DeliveryRestored`. (Task 3)
3. **A crash between L and F.** On a deterministic bug, recovery writes the missing fact. On an environmental error, it writes none and does not quarantine. (Task 4)
4. **`/status` while the writer is stuck in `notify()`.** It still answers from the last published view, and `as_of_lsn` stops moving. (Task 5)
5. **A fact's identity that is no longer configured.** Replay treats it as a no-op. The same identity coming back in a later `ConfigApplied` is a new, unquarantined check. (Task 4)

---

### Task 1: The facts as domain events and WAL records

**Files:**
- Modify: `gregoreo/domain/events.py`: add the three events and `ErrorValue`, and extend `DomainEvent`.
- Modify: `gregoreo/infrastructure/event_log.py`: the record types, encoders and decoders, and `TenantLog.append`'s accepted types (also `WalEventLog` and `bench/memlog.py` if they list types).
- Modify: every `match` over `DomainEvent` that claims to be exhaustive (store dispatch and warm-up). New facts go to plain projections only, as `Delivered` does. Checks never see them.
- Test: `tests/test_event_log.py`, `tests/test_fuzz_decoders.py`.

**Interfaces (produces):**
- `ErrorValue(type: str, message: str)`, with the classmethod `ErrorValue.of(error: BaseException) -> ErrorValue`. It is frozen and slotted.
- `QuarantineCause(labels: Labels, timestamp: int, value: float, lsn: int)`. It is the sample being applied, with `lsn` = L. NaN is allowed and kept bit for bit.
- `CheckQuarantined(identity: str, failed_lsn: int, cause: QuarantineCause | None, error: ErrorValue, at: int)`.
- `DeliveryFailing(check: str, version: str, group: Labels, lsn: int, error: ErrorValue, at: int)`, naming the notification that failed.
- `DeliveryRestored(at: int)`.

Each is a record of its own, synced, appended with `store._log.append(event)` like `RetentionForced`.

- [ ] **Step 1: Write the failing tests.**
  - The round trip of each record type, with NaN cause bits compared via `struct.pack("<d")`.
  - `ErrorValue.of(ValueError("x"*2000)).message` has length 512, and its `type == "ValueError"`.
  - Refusals: an unknown cause flag, trailing bytes, a truncated payload.
  - Fuzz each decoder: any bytes either decode to what re-encodes to the same bytes, or give `WalCorrupted`.
- [ ] **Step 2: Run them and watch them fail.**
- [ ] **Step 3: Implement.**
  - Use payload layouts in the style of `RETENTION_FORCED` and `HA_CONFIG_APPLIED`.
  - Strings are length-prefixed UTF-8, the labels use `encode_labels`, and the cause has a presence flag.
- [ ] **Step 4:** Run the whole suite both ways, plus ruff. Expect 100% coverage.
- [ ] **Step 5: Commit.**

### Task 2: Audit entries

**Files:**
- Modify: `gregoreo/domain/audit.py`: add `CheckQuarantinedEntry(lsn, fact)`, `DeliveryFailingEntry(lsn, fact)` and `DeliveryRestoredEntry(lsn, fact)`, and extend `AuditEntry`.
- Modify: `gregoreo/infrastructure/audit_log.py`: the `AUDITED` encoders, `_KINDS`, the kinds 9, 10 and 11 (bodies = the WAL payloads, as for config and retention), and the layout comment.
- Modify: `docs/adr/0031-audit-log.md` "Kinds:" list.
- Modify: `tests/containers/conftest.py` `_FACTS` map.
- Test: `tests/test_audit_log.py`, `tests/test_fuzz_decoders.py`.

**Interfaces:**
- Consumes the Task 1 events.
- Produces: `encode_entry(Audited(lsn, fact))` returns the matching entry. Each is built from the fact alone (ADR 0031).

- [ ] **Step 1: Write the failing tests:** the round trip per kind; the existing `AUDITED` covers-every-`DomainEvent` test passes; the fuzz strategies include the new entries.
- [ ] **Step 2: Run them and watch them fail.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run the whole suite both ways.**
- [ ] **Step 5: Commit.**

### Task 3: Live: the facts written on transitions, and the `Problems` projection

**Files:**
- Create: `gregoreo/domain/problems.py`.
- Modify: `gregoreo/application/store.py`:
  - `_quarantine`;
  - `_deliver_round`;
  - the audit order of a batch and of a round;
  - `Quarantine.error`, which becomes an `ErrorValue`;
  - a `_live: bool` mode flag, `False` during the recovery replay loop and `True` after.
- Test: `tests/test_quarantine.py`, `tests/test_delivery.py`, `tests/test_problems.py` (new).

**Interfaces:**
- Consumes Tasks 1 and 2.
- Produces:
  - `Problem(id: int, kind: Literal["check_quarantined", "delivery_failing"], subject: str, since_lsn: int, since_at: int, error: ErrorValue, cause: QuarantineCause | None)`. `subject` is the identity or `"notifier"`. `id` is the LSN of the opening fact.
  - `Problems`, a projection whose `apply(entry: Recorded)` opens a problem on `CheckQuarantined` or `DeliveryFailing`. It closes on `DeliveryRestored`, and on a `ConfigApplied` whose identities no longer include a quarantined identity. It has `open() -> tuple[Problem, ...]`, sorted by `since_lsn`, and `state()`/`restore()` for the snapshot (Task 4).
  - `TimeSeriesStore.problems() -> tuple[Problem, ...]`, which is read-only.

Rules (from the spec):
- **`_quarantine` when live:**
  - It appends `CheckQuarantined` right away, for a `Check` only. That includes a check that raises while it warms up, if its identity is being applied (Review Focus 1).
  - The cause is the failing entry's sample, if it was a `SampleAppended`. Labels come from the registry, `lsn` = L.
  - In replay mode it appends nothing.
- **Delivery's two-state machine:**
  - A round that ends in a failure while no delivery problem is open writes `DeliveryFailing`, after the round's `Delivered`.
  - A round that ends without a failure while one is open writes `DeliveryRestored`. That includes a round with nothing pending.
- **Audit order:** facts written during a batch or a round go into that batch's `_audit_order`, sorted by LSN with everything else. They are not audited alone (ADR 0031).
- **A failed append of a fact propagates.** The store fails stop.

- [ ] **Step 1: Write the failing tests.**
  - `test_a_raising_check_writes_one_fact_with_its_cause`
  - `test_a_check_raising_in_warm_up_gets_a_fact`
  - `test_a_plain_projection_gets_no_fact`
  - `test_failing_then_recovering_delivery_writes_one_failing_and_one_restored`: three failing rounds, then one success.
  - `test_a_round_that_sends_then_fails_writes_delivered_then_failing`
  - `test_restored_is_written_by_a_round_with_nothing_pending`
  - `test_the_facts_are_audited_in_lsn_order_with_their_batch`
  - `test_a_config_without_the_identity_closes_the_quarantine_problem`: the frozen alerts close via `CheckRemoved`.
  - The frozen alerts of a quarantined check stay open (anti-goal: no false resolve).
- [ ] **Step 2: Run them and watch them fail.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run the suite both ways.**
- [ ] **Step 5: Commit.**

### Task 4: Recovery: the pre-pass, quarantine at L, the missing fact, delivery state, snapshot v3

**Files:**
- Modify: `gregoreo/application/store.py`: recovery (`__init__` replay loop, `_hold`, `_restore`).
- Modify: `gregoreo/infrastructure/snapshot_codec.py`: `_VERSION = 3`, the problems in the snapshot. `gregoreo/domain/snapshot.py` if it holds the snapshot type.
- Modify: `gregoreo/infrastructure/tenant_log.py`, if the pre-pass needs a read of the `CheckQuarantined` records. Prefer reading through the existing replay source twice (spec: "reads the log twice").
- Test: `tests/test_quarantine.py`, `tests/test_snapshots.py`, `tests/test_snapshot_codec.py`, `tests/test_store.py` (the equivalence machine).

**Interfaces:**
- Consumes Tasks 1 to 3.

Rules (from the spec):
- **Pre-pass:** before replay, collect every `CheckQuarantined` from the snapshot's problems and the retained records. In replay, quarantine each identity's check **at L itself**: it never applies L or anything after it.
- **A fact whose identity is not configured** is a no-op.
- **A fact whose `failed_lsn` is not below its own LSN** is refused with `WalCorrupted`, and the medium is left unchanged.
- **The missing fact:** if replay quarantined a configured `Check` with no fact, recovery appends `CheckQuarantined` after replay and before delivery, like the existing `ConfigApplied` append.
- **Delivery state** comes from the last delivery fact. If it is `DeliveryFailing`, the problem is open.
- **Snapshot:** v3 holds the `Problems` state. Older versions are refused. `_restore` re-quarantines the snapshot's quarantined identities and throws away whatever their warm-up decided.

- [ ] **Step 1: Write the failing tests.**
  - `test_an_environmental_error_stays_quarantined_at_the_same_lsn_after_restart`: a check raises live on a flag but not on replay. After a restart it is quarantined at the same L, with the same pending, delivered and open alerts.
  - `test_a_crash_between_l_and_f_gets_its_fact_from_recovery`: a deterministic bug.
  - `test_an_environmental_error_and_a_crash_before_f_leave_no_quarantine`
  - `test_a_restart_while_delivery_fails_keeps_the_problem_open`
  - `test_a_fact_for_an_unconfigured_identity_is_a_no_op`
  - A refusal of `failed_lsn >= own lsn`, with the medium unchanged.
  - A refusal of a v2 snapshot, with the medium unchanged.
  - `for_each_failure` sweeps over each fact's append: every crash point recovers to "no fact" or "fact", and the store agrees.
  - The equivalence machine gains `raise_in_apply` and `notifier_fails`/`notifier_recovers` steps. Live and recovered stores agree on problems, decisions and open alerts.
- [ ] **Step 2: Run them and watch them fail.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run the suite both ways.**
- [ ] **Step 5: Commit.**

### Task 5: `GET /status`

**Files:**
- Create: `gregoreo/infrastructure/status.py`, containing `StatusView` and `render_status`.
- Modify: `gregoreo/application/store.py`. Add `status_view() -> StatusView`, which is read-only and called on the writer thread.
- Modify: `gregoreo/infrastructure/writer.py`. Add a `status` attribute: the last published `StatusView`. It is set at start and after every batch and round, by swapping one reference. No lock.
- Modify: `gregoreo/infrastructure/http_ingest.py`. `do_GET` serves `/status` next to `/health`.
- Test: `tests/test_status.py` (new), `tests/test_writer.py`.

**Interfaces:**
- `StatusView` is frozen. Its fields are `durable_lsn: int`, `as_of_lsn: int`, `problems: tuple[Problem, ...]`, `frozen_alerts: Mapping[str, int]` (per identity), `pending: int` and `oldest_pending_lsn: int | None`.
- `render_status(view: StatusView) -> tuple[int, bytes]` returns 200 or 503, and JSON in the spec's shape.
- `since.at` is ISO-8601 UTC with a `Z` suffix.
- `cause.series` is the labels rendered as `name{k="v",…}`.
- `error` is `"Type: message"`.
- `impact` and `remedy` are computed here and never stored:
  - quarantine impact: `"the check is blind; N open alerts frozen"`;
  - delivery impact: `"N notifications pending, oldest from LSN x"`;
  - quarantine remedy actions: `[{"action": "rearm_check", "check": id, "available": false}]`;
  - delivery remedy actions: `[]`.

- [ ] **Step 1: Write the failing tests.**
  - A real server on port 0 answers 200 with `{"status": "ok", "problems": []}`.
  - It answers 503 with one problem of each kind, every field pinned exactly.
  - Problems are sorted by `since`.
  - `as_of_lsn` stays fixed while the writer is blocked in a slow `notify()`, and `/status` still answers (Review Focus 4).
- [ ] **Step 2: Run them and watch them fail.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run the suite both ways.**
- [ ] **Step 5: Commit.**

### Task 6: Documentation

**Files:**
- Create: `docs/adr/0038-problems-are-facts.md`. It refines ADR 0007 and ADR 0006, gets an index row, and the 0007 and 0006 status lines say "refined by 0038".
- Modify: `README.md`: the quarantine paragraph and `/status`.
- Modify: `docs/event-storming.md`: the facts, the `Problems` projection and `/status` as a read model.

The controller updates the Miro board.

- [ ] **Step 1: Write them.** Cover the options, the *(my call)*s and the costs: the pre-pass reads the log twice, and `/status` may be one batch stale.
- [ ] **Step 2: Run** `uv run pytest -q` (the docs-only change must not break anything) and ruff.
- [ ] **Step 3: Commit.**
