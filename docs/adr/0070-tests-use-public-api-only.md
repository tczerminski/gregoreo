# 70. Tests drive and observe public API only

- Status: Accepted; amended 2026-12-22 (the private methods tests still
  override), 2026-12-23 by [0075](0075-a-log-reader-and-a-log-writer.md) (four
  of them are gone), 2026-12-25 (so are the two of the HTTP handler)
- Date: 2026-12-21
- Refines: [0024](0024-tested-like-sqlite.md) (how a test reaches the state
  it is about) and [0047](0047-tests-by-a-separate-author.md) (tests written
  from the requirements, not from the code)
- Builds on: [0023](0023-core-first-over-a-storage-medium.md) (the storage
  medium, where a test writes damage),
  [0069](0069-dead-code-is-a-gate.md) (test seams and their whitelist)

## Context

The tests read and set gregoreo's private state wherever that was the
shortest way. Before this decision was carried out, ruff's `SLF001` (0.17.6)
reported 938 private member accesses: 926 in 58 files of `tests/` and 12 in
4 files of `gregoreo/`. A further 208 private names were imported from
another module or patched by a string, which `SLF001` does not see: 187 in
`tests/`, 15 between gregoreo's own modules, 6 in `bench/`.

Each such access ties a test to one implementation, and that has two costs.

**A refactoring breaks tests of behaviour that did not change.** Four test
doubles built a `CheckBatch` themselves from the check's fields, so the way
a check makes its batch could not change without changing the tests. An
implementer may not touch tests (ADR 0047), so such a refactoring stops
there. And a failing test no longer means that behaviour changed.

**A forged private state proves nothing about a state a disk can hold.** A
test that adds an entry to a private set and sees a guard refuse shows that
the guard reads the set. It does not show that any history or any damage
leads there, so nobody can tell whether the guard is needed.

## Options

1. **Leave it to review.** No tool and no public names added. This is
   how the 938 accesses came to be: a reviewer sees one more `store._x`
   among many and has no line to hold.
2. **A linter with exemptions**, per file or per line, for the hard cases.
   Cheap to start. Each exemption is a place where the rule does not hold,
   the next test copies the nearest example, and the list has to be judged
   again at every change.
3. **Everything a test needs is public, with no exemption (chosen).** The
   whole suite is rewritten once, and some names become public only because
   tests use them. In return the rule is one a machine can hold, and every
   hook a test depends on has a name and a documented reason.

## Decision

Decided: a test drives and observes public API only. The same holds for
`bench/`, and between gregoreo's own modules: a name another module uses is
not private.

### The gates

- **Members:** ruff's `SLF` is in `select`, with no per-file ignore.
- **Imports and names given as a string:**
  `test_no_module_takes_a_private_name_of_another` in
  `tests/test_code_style.py` reads the syntax of `gregoreo/`, `bench/` and
  `tests/` (`private_uses`). `tests/test_private_names.py` holds the
  scenarios: the forms refused and the forms let pass. Refused are:
  - an import: `from m import _x`, `import m._p`;
  - a literal private name given to `getattr`, `hasattr`, `setattr` or
    `delattr`, or to pytest's `monkeypatch`;
  - the same given to `patch`, `patch.object`, `patch.multiple` or
    `patch.dict` of `unittest.mock`;
  - `object.__setattr__(other, "_x", …)`. With `self` first it passes: that
    is how a frozen class sets its own field;
  - a private key written on `vars(x)` or `x.__dict__`.

The other option for imports was ruff's `PLC2701`. It is a preview rule, and
it skips an import inside one top-level package: it reported none of the 21
names taken inside `gregoreo/` and `bench/`. It does not read strings either.
For `getattr`, ruff's `B009` is not enough: it reports `getattr(x, "_y")`
but not `getattr(x, "_y", None)`, the form for a field that may be missing.
`private_uses` refuses both.

The gates have blind spots, which are a reviewer's to see. These are
examples, not the whole list:

- a name put together at run time (`getattr(x, "_" + name)`), and a constant
  holding a private name, which the check does not follow to its value;
- the attributes' dict used through a method or a variable:
  `vars(m).get("_x")`, `m.__dict__.update(…)`, `d = vars(m)`;
- the other dunder calls: `m.__setattr__("_x", 1)`,
  `m.__getattribute__("_x")`, `object.__delattr__(m, "_x")`; and
  `operator.attrgetter("_x")`;
- a patcher under another name: `from unittest.mock import patch as p`;
- an import by a string: `importlib.import_module("m._p")`,
  `pytest.importorskip("m._p")`;
- a test class that overrides a private method of a class of gregoreo. The
  override and its `super()._x()` belong to the subclass, so `SLF` accepts
  them. The census of such overrides (`private_overrides`, in
  `tests/test_code_style.py`) sees each one: every private method that a
  class of `tests/` or `bench/` defines while a class of `gregoreo/` it
  inherits from defines it too, followed through bases held in either
  tree, one row per override, an exact list. A new row fails the test.
  (Amended 2026-12-22: the earlier text said the closure guard of
  [0066](0066-names-in-the-code-are-the-glossarys-terms.md) "pins the
  number (9), so a new one is seen". It pinned how many single-caller
  methods it exempted, not the overrides: a second override of a method
  already overridden, and one reached through a base in `tests/stores.py`,
  passed unseen.)

### What a test may use

- **Public API**, first of all: what a store answers, what the log holds
  when read back, what a notifier was sent.
- **A test seam:** a documented public hook that only tests read or call,
  such as `LiveShard.parked` and `LiveShard.followers`. It has an entry in
  `vulture_whitelist.py`, unless `gregoreo/` uses the same name elsewhere
  and vulture therefore does not report it.
- **An injected option:** an argument through which a test gives its own
  part, such as `coalescing_wait`, a clock, a feed or a process pool.
  gregoreo runs with the default or, where there is none, with what its
  composition root passes.
- **Damage through the medium:** `MemoryMedium.content` and `replace`, or a
  file's bytes on disk. A start then meets the damage as it would after a
  real fault.

Replacing a public method on one instance through `vars(x)["name"]` is
allowed. The name is public, and the patch dies with the instance. A private
name is refused there as anywhere else.

### Agreement is not correctness

Tests of a restart compare the live store with one that recovered from the
same log. Reading both through one public method, `TimeSeriesStore.snapshot`,
removed the private reads and also weakened the tests: the roll writes its
snapshot with that same method, so an error in it is on both sides and
cancels out. A mutant that dropped the resolved alerts' markers from the
snapshot had failed 40 tests or more; after the rewrite it passed the
whole fast suite.

So a comparison through one method shows that the two sides agree. For
correctness, each field also needs an expected value that did not come
through that method: the LSN the notifier was sent, the record read from the
log, the config the test gave. With one mutant per way to get a field of the
snapshot wrong, 75 of 84 were killed before such values were added, and all
84 after.

## Consequences

- A refactoring that keeps behaviour keeps the tests. One that needs a test
  changed has changed the public API, and the diff shows it.
- **The guards that tests used to reach by forging private sets stayed.**
  Whether they were needed was open while only a forged state reached them.
  A definition or a drop record cut from the series catalog, and a catalog
  file renamed to the log's end, reach both guards (a segment is not deleted
  while the catalog lacks what it defines, and no second catalog generation
  is written at one LSN) from a damaged medium, so no branch was removed.
- **The cost accepted: names that are public because tests or benchmarks'
  tests use them.** A reader of gregoreo meets them as API.
  - Nothing in `gregoreo/` calls them: `MemoryMedium.content` and `replace`,
    `TimeSeriesStore.held`, `LiveShard.parked`. The seams that were public
    before (`LiveShard.followers`, `MemoryMedium.crash` and others) are in
    ADR 0069.
  - gregoreo uses them, but only inside their own module:
    `ingest.open_store_over`, `TimeSeriesStore.snapshot`, `medium.TORN`
    (the record a torn write leaves), and `compacted.encode_index`,
    `block_entry` and `framed_blocks`.
  - `LiveShard`'s option `coalescing_wait`, which `query` leaves at its
    default.
  - In `bench/`: `stack.run_vm`, `run_gregoreo`, `tree_cpu`, `tree_rss`,
    `free_port`, `wait_healthy` and `Meter`, and `corpus.MAX_EXPANDED`.
- A test that needs a hook that does not exist asks for it, RED, and the
  hook is documented where it is defined. That is slower than reading a
  private field.

What would change the decision: seams that outnumber the behaviour they
show, or a class whose tests need several of them. Either one says that the
class hides a part that should have its own public interface, and the first
answer is to split it. If ruff's import rule leaves preview and covers
imports inside one package, it replaces that half of `private_uses`; the
strings stay with the check.

Amended 2026-12-21: `CheckBatch` is `CheckScratchpad`, ADR 0066.

## Amendment (2026-12-22): the private methods tests still override

Eleven overrides in the census, of nine private methods. Each ties a test
to a name and a signature as a patched private would. The list only
shrinks; what removes each row:

| Private method | Overridden in | Why the test needs it | What removes it |
|---|---|---|---|
| `TenantLog._replay` | `tests/test_verify.py` | to act between a full read's open and its replay | the `TenantLog` split, which gives the read its own type with a public step |
| `TenantLog._check_files` | `tests/test_verify.py`, `tests/test_retention.py` | to act, or to widen what is left over, when a start checks the files | the `TenantLog` split |
| `TenantLog._resolve_compacted` | `tests/stores.py` | the tests' log keeps a compacted segment's `.seg`, and resolves it so | the `TenantLog` split (compaction as its own process) |
| `TenantLog._expected_file` | `tests/stores.py` | the same: a compacted entry is still its `.seg` there | the `TenantLog` split |
| `LogSeries._ended` | `tests/test_chart_reads.py` (twice) | retention deletes a segment between a read's listing and its reading | a documented seam at that moment, or a read that takes its segment list as an argument |
| `Check._decide` | `tests/test_decisions_recorded.py` | a deterministic bug on one value, in `record` and `apply` alike | a double over the public `evaluate` that raises on that value |
| `SeriesPhaseMachine._step` | `tests/test_phases.py` | a step to a phase the table lacks, which the machine's own lookup refuses | a public way to give the machine a step (the operator pipeline of ADR 0044) |
| `Handler._read_body`, `Handler._reply` | `tests/containers/conftest.py` | the container tests log what each request carried and what was answered | a recording proxy between the senders and `ingest`, or a public hook on the handler |

A refused move is also held through the public API: a `Check` whose own
`evaluate` returns a state the table lacks is refused at `phase_change`
and quarantined, `IllegalTransition` recorded, with no private override.

## Amendment (2026-12-23): the four overrides of the log are gone

ADR [0075](0075-a-log-reader-and-a-log-writer.md) split `TenantLog` into
`LogReader` and `LogWriter`. The table above keeps its rows as written; the
first four are done:

| Private method | What the tests use now |
|---|---|
| `TenantLog._replay` | a `LogReader` whose public `recover` acts before it gives the first event |
| `TenantLog._check_files` | in `tests/test_verify.py`, a medium that reports each read, so the test acts once the last record was given; in `tests/test_retention.py`, `keeps_segs` |
| `TenantLog._resolve_compacted`, `TenantLog._expected_file` | `keeps_segs`, a flag of `LogReader` that only tests set, passed through the writer's `new_reader` |

Six overrides of five private methods are left in the census: the last four
rows of the table.

## Amendment (2026-12-25): the two overrides of the HTTP handler are gone

The container tests now send to the gateway (ADR [0080](0080-the-gateway.md)),
and the recording proxy the last row of the table names is there:

| Private method | What the tests use now |
|---|---|
| `Handler._read_body`, `Handler._reply` | `relay`, in `tests/containers/relay.py`: a TCP server between the sender and a gateway process, which passes the bytes of each request and answer on as they are, and logs both |

It relays bytes, not HTTP requests: a proxy that made requests of its own
would send its own headers, so neither side would meet the other's.

Four overrides of three private methods are left in the census:
`LogSeries._ended` (twice), `Check._decide` and `SeriesPhaseMachine._step`.
