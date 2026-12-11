# Label normalization: Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development. Steps use checkbox (`- [ ]`) syntax.

**Goal:** Every ingest path turns the same labels into the same series, and a sample carrying an empty label value never reaches the log.

**Architecture:** One normaliser, used by both decoders, plus a guard in the domain inside `append_batch`.

**Tech Stack:** Python 3.14, stdlib, pytest and Hypothesis.

**Spec:** docs/superpowers/specs/2026-12-11-label-normalization-design.md

## Global Constraints

- **Refusal messages, verbatim:**
  - `duplicate label name {name!r}`
  - `no __name__ label`
  - `label {name!r} has an empty value`
- **No migration of stored series.** Record it in ADR 0037.
- **ADR 0024:** 100% branch coverage with and without tests/test_fuzz_decoders.py; every refusal has a test; why-comments name the options.
- **Commit trailer:** `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Review Focus

1. **The text parser's cache:**
   - a refused head must never be cached;
   - the cached dict is the normalized one.
2. **A duplicate whose first value is empty** (`a="",a="x"`) is still a duplicate.
3. **An HA replica label with an empty value** (`__replica__=""`) is dropped by the normaliser before HA sees it. The sample then becomes a "lone cluster label" sample. Its refusal and message must stay as they are today; pin this in a test.
4. **The direct API** (`store.append` with an empty value) is rejected and not written.
5. **Writer and HTTP path:** a rejected sample still produces a 400 that names it, with the other samples written. Check this through `handler`.

---

### Task 1: The normaliser, both decoders, the guard, and ADR 0037

**Files:**
- Modify: `gregoreo/infrastructure/http_ingest.py`. Add `normalize_labels`. `to_samples` uses it. `TextParser._parse_labels` collects pairs and uses it.
- Modify: `gregoreo/application/store.py`. Add the guard in `append_batch`'s loop, before the HA decision.
- Create: `docs/adr/0037-labels-normalized-at-ingest.md`. Add its row to `docs/adr/README.md`, and point to it from ADR 0033's `to_samples` rule list.
- Test: `tests/test_http_ingest.py`, `tests/test_remote_write_ingest.py` (or wherever `to_samples` is tested), `tests/test_store.py` and `tests/test_ha_store.py`.

**Interfaces:**
- `normalize_labels(pairs: Iterable[tuple[str, str]]) -> dict[str, str]`. It raises `ValueError` with the messages above.

**Steps:**
- [ ] **1. Write the failing tests.**
  - `test_both_paths_give_one_series_for_an_empty_value`
  - `test_a_text_line_with_a_name_twice_is_refused`
  - `test_a_duplicate_with_an_empty_first_value_is_refused`
  - `test_append_batch_rejects_an_empty_label_value`, which asserts the reason and that the rest is written
  - `test_an_empty_replica_label_is_dropped_before_ha`, which checks the lone-label refusal is unchanged
  - a Hypothesis property: `normalize_labels` equals the old `to_samples` behaviour on any pairs
- [ ] **2. Run them and see them fail:** `uv run pytest -q --no-cov` on those files.
- [ ] **3. Implement.**
  - Write `normalize_labels`.
  - Rewire `to_samples` to use it, keeping its messages and the `series {i}:` prefix.
  - Make `_parse_labels` collect a list of pairs, then call `normalize_labels`.
  - Add the guard in `append_batch` before HA, with a why-comment.
- [ ] **4. Write ADR 0037:**
  - context (the two mismatches);
  - options A, A+guard and B;
  - the decision;
  - consequences: no migration, and an old empty-value series stays separate.

  Update ADR 0033 and the README if it describes the text format's labels.
- [ ] **5. Verify:**
  - `uv run pytest`;
  - `uv run pytest --ignore=tests/test_fuzz_decoders.py`;
  - `uv run ruff check && uv run ruff format --check`.

  Expect 100% coverage on both test runs.
- [ ] **6. Commit.**
