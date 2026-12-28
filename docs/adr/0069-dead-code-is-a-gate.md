# 69. Dead code is a gate: vulture over gregoreo/, with a pinned whitelist

- Status: Accepted; amends [0061](0061-one-word-per-state-one-colour-per-word.md)
  (the stylesheet holds the whole palette);
  amended 2026-12-27 by
  [0089](0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md):
  what `subscribe` is kept for
- Date: 2026-12-20
- Builds on: [0022](0022-python-prototype-correctness-first-rust-later.md)
  (the Python reference is written for a human reader),
  [0023](0023-core-first-over-a-storage-medium.md) and
  [0024](0024-tested-like-sqlite.md) (the crash model and its test seams),
  [0068](0068-types-are-checked-at-the-strictest-level.md) (the gates)

## Context

The Python reference is read as the description of the system, and the
Rust version is checked against it. A name nothing calls still reads as
part of that description: a colour constant no page draws with, a field
no reader reads, a function written for a page that never used it. Nothing
in the gates found such names. Coverage does not: a test that calls a dead
function covers it.

vulture 2.16 over `gregoreo/` at `--min-confidence 60` reported 55
findings in 49 names (six names twice, once in each HTTP server). They
fell into kinds that need different answers:

- dead: a constant (`CAPTION`), a field nothing reads (`Vendored.package`),
  parameters a signature must have but the body does not use (`__exit__`'s
  traceback, `send_error`'s `explain`);
- read only by tests: `time_text`, a function no page ever called; the
  cause vocabulary `CAUSES`, which tests compared `cause_of` with; five
  palette tokens nothing in Python drew with (`LINK`, `PROBLEM_GROUND`,
  `PROBLEM_BORDER`, `QUARANTINED_GROUND`, `QUARANTINED_BORDER`), which a
  test compared with the stylesheet; `Assets.icons`, which no page reads
  (every icon's URL is `page_parts.ICONS`); `server_name` and `server_port`,
  which the HTTP servers set in `server_bind` and which only http.server's
  CGI handler, unused here, reads (`server_address` holds the bound
  address);
- read by the standard library by name, which no analysis of gregoreo/
  sees: `do_POST`, `daemon_threads`, `request_queue_size`,
  `close_connection`, `__cause__`, and the keys of `TypedDict` answers,
  written and read as string keys;
- test seams: `MemoryMedium.crash`, `tear`, `fail_after`, `failure_pending`
  and `Writer.pump_once` (the crash model's), `LiveShard.followers`, which
  stream tests wait on instead of sleeping, and `SeriesCache.hot_bytes`,
  the hot tail's memory that ADR 0045's table names;
- codec halves fuzzed on their own, whose bytes gregoreo reaches through
  another path (`decode_timestamps`, `read_index`, `encode_series_dropped`,
  `decode_manifest`, `encode_catalog`);
- write paths with no entry point yet: `TimeSeriesStore.drop_series` (an
  operator's command, for the planned ingest port over Unix domain sockets)
  and `TimeSeriesStore.subscribe` (a check added at runtime, which checks
  arriving as facts in the WAL settle);
- records: the static files' provenance (`COPIED`, `Vendored.license`), and
  `SYNC_METHOD`, in each benchmark run's metadata.

## Options

1. **No gate.** Dead names are left to review, which reads diffs, not the
   whole tree: a name orphaned by a change elsewhere is never in the diff
   that orphaned it.
2. **ruff's rules.** `F841` (an unused local) and `ARG` (an unused
   argument) look inside one function only. ruff has no whole-program view:
   an unused module constant, method, property or attribute is out of its
   reach, and those were 52 of the 55 findings.
3. **vulture over `gregoreo/` and `tests/`.** A name only a test uses would
   then count as used, and a dead function that still has its test would
   pass. The question is whether gregoreo uses a name, so tests stay out.
4. **vulture over `gregoreo/`, with a whitelist (chosen).** Every name
   vulture reports is removed, or kept by one whitelist entry that says
   why.

The confidence: vulture reports unused functions, classes, methods,
attributes, properties and variables at 60%, its lowest level; only
imports (90%), unused arguments and unreachable code (100%) score above
it. 60 is the only setting that sees a dead method or attribute.
`--ignore-decorators @override` leaves out what a base class calls: an
override is used by whoever calls the base's method.

## Decision

The gates and the CI lint job run

```sh
uv run --locked vulture gregoreo/ vulture_whitelist.py --min-confidence 60 --ignore-decorators @override
```

and it must report nothing.

**What may be kept.** A name that lives only so a test can read it is dead
code: an expected value held in gregoreo is gregoreo's own output used as
the test's oracle, and a name that only repeats what public API already
gives (`server_port` beside `server_address`) adds nothing. The test holds
its own expectation, or reads the public API, and the name goes. What may
stay, each by an entry:

- a name the standard library reads by name, `TypedDict` keys included;
- a test seam: a documented public hook a test needs to drive or observe
  behaviour deterministically (a crash, a step of the writer, a connected
  stream, the hot tail's bytes), which no expectation held in the test can
  stand for. It is documented where it is defined: why it exists and who
  calls it;
- a codec half fuzzed on its own, over the same private decoder or encoder
  gregoreo uses, so the fuzz reaches production's code, not a copy;
- a write path waiting for its entry point, with what settles it;
- a record: provenance kept beside the files it describes (where a static
  file came from, its hash and licence), which tests check the files
  against, and a value a reader outside `gregoreo/` records (`SYNC_METHOD`,
  read by bench/run.py). Tests are the readers of the provenance; it is
  kept because it is the record itself, written once and quoted by ADR
  0045, not a value a test computed and parked here.

`vulture_whitelist.py`, at the repository's root, holds the names kept, one
`name  # reason` line each, grouped by these kinds.

The whitelist is pinned. vulture matches by name only, so an entry keeps
every dead name spelled the same out of sight. `tests/test_vulture_gate.py`
therefore takes each entry out in turn and fails when vulture no longer
reports that name: an entry leaves with the use it stood for. The same file
holds the format (a reason of at least three words), that every module is
scanned, that a dead function planted in a copy of the tree is reported,
and that the ways vulture offers to keep a name by configuration are
closed: a `# noqa` comment on a definition's line (the gate also runs
clean on a copy with every `# noqa` comment stripped), a `[tool.vulture]`
table in pyproject.toml, and a module's `__all__`, every name of which
vulture counts as used (the gate also runs clean on a copy with every
`__all__` blanked). One more form is closed by a test of its own:
`from m import x as x`, the PEP 484 re-export idiom, which vulture counts
as a use of `x` whether or not the import is used. It can appear in good
faith, so `tests/test_vulture_gate.py` refuses any import alias that
repeats its name anywhere under `gregoreo/`, and any alias at all in a
package's `__init__.py` (where a renamed import is a re-export, and
vulture counts the original name as used whatever the alias), over the
modules' syntax trees and whatever ruff is configured to do. ruff's
PLC0414 says the same in the editor, but not in an `__init__.py`, and a
`# noqa` or a per-file ignore would silence it. These are the gate's
tests' claims: the gate's command alone honours every one of these ways.

**The threat model.** The gate stops dead code written in good faith, and
the configuration-level ways around an entry. It does not judge code that
uses a name in a way vulture counts for every name of that spelling, and
does not try to defeat code that pretends to use a name: a string holding
"# noqa" on a definition's line (vulture matches the line by a regular
expression, not by comment tokens), a `_`-prefixed variable holding the
name (vulture never reports one, and a reference from it is a use), a
`hasattr` or `getattr` with the name as a literal, a type comment naming
it. Each further pin would be another rule chasing vulture's heuristics,
the list does not end, and none of these forms is in the tree to keep a
dead name. `getattr` with a literal is in the tree, as a real use
(`"observes"` and `"identity"` in deciding.py, `"name"` in store.py), and
it makes that name used everywhere for vulture: the gate does not judge
it. They are a reviewer's to see.

An unused parameter that a signature needs (a protocol's or a base class's)
is named with a leading underscore, which vulture reads as unused on
purpose, rather than entered: an entry `explain` would also hide a dead
function called `explain`. Where none of the arguments is used, they are
one `*_exc: object`.

Amended 2026-12-22: not for an override of a standard-library method. Its
callers may pass an argument by keyword (`send_error(code, message,
explain=...)` is how http.server documents it), and a parameter renamed
`_explain` answers that call with a `TypeError`, a traceback where a 4xx
answer was due. Such a parameter keeps the base's name and is deleted at
the top of the body, `del explain`, with its reason beside it: the reader
and vulture both see it unused on purpose, and no entry hides another name.

Decided per name, at the gate's start (55 findings in 49 names; 15 names
removed, 34 kept):

- removed: `CAPTION`, `Vendored.package` (the URL already names the npm
  package); `trace`, `*exc` and `explain` named with an underscore
  (`explain` deleted instead since 2026-12-22, above);
- removed, as read only by tests: `time_text`, `CAUSES` (its rationale
  stays as a comment by `cause_of`'s maps), the five palette tokens
  (shard.css's `:root` now holds every token; ADR 0061 amended),
  `Assets.icons`, and the `server_name` and `server_port` assignments (the
  servers' `server_bind` still skips HTTPServer's reverse DNS lookup);
- `hot_bytes` kept as a test seam: the series cache's tests observe the
  two-segment bound by it;
- `followers` kept as a test seam: the stream tests wait on it rather than
  sleep;
- `TimeSeriesStore.audit` kept: vulture does not report it (the audit
  port's `audit` shares its name), and it is how tests observe the audit
  through the store's public API;
- `drop_series` and `subscribe` kept until the ingest port over Unix
  domain sockets and checks as facts settle them.

Behind `__all__`, which the first count did not look past, four names more
(five findings): `Observer`, `open_memory_store`, `open_series_log` and
`contrast`. Decided:

- `Observer` wired: it is the protocol that states the `observes`
  contract (`gregoreo/facts/domain/projection.py`), and `is_observer` now
  returns `TypeIs[Observer]`, so the type checker narrows a projection
  that passes to one; the runtime check stays `getattr`, without the
  per-call cost of `isinstance` against a protocol;
- `open_memory_store` kept as a test seam: tests that need only the store
  open one over a `MemoryMedium` with it, some crash sweeps among them;
  most store tests use the tests' own openers, which also keep the store's
  log for the test to read;
- `open_series_log` kept as a test seam: the shard's series read fresh, the
  oracle the series cache's tests check it against; it computes from the
  log and holds no expected value;
- `contrast`, the WCAG ratio, removed: only tests computed with it, so it
  was a test's expectation; the tests hold their own formula.

A kept name that a package also exports in `__all__` keeps its entry: the
gate's tests judge whether an entry is needed on the same copy, with every
`__all__` blanked, as they judge the tree.

## Consequences

- A new dead name fails the gates; the change that orphans a name removes
  it, or adds an entry with its reason, of a kind above.
- A whitelisted name hides every other dead name spelled the same. The
  pinning bounds this to names with a real use; short, common names
  (`dead`, `license`) are the cost accepted for `TypedDict` keys and
  record fields.
- A name that only a test reads is not used, to the gate, and is removed:
  the test keeps its expectation itself. Whether a reason is a good one is
  a reviewer's call; the tests hold only that it is there.
- vulture is a dev dependency pinned exactly, as mypy is; a new version
  that reports more is a change of its own.
- Known limits, each visible in review rather than held by a test:
  - vulture skips a function named `test_*` and a class with `Test` in its
    name in any file whose path matches `*/test*.py`, `*/test/*` or
    `*/tests/*`: a module named `test_*.py` under `gregoreo/`, or a copy of
    the tree made under a directory named so (pytest's `tmp_path` is one),
    hides such names;
  - the gates' shell options (`bash -euxc` in compose.yaml) are not pinned:
    without `-e`, a failing gate before the last command would not fail
    the run. This holds for every gate, not vulture's alone;
  - `is_observer -> TypeIs[Observer]` assumes `observes` is a method: a
    projection that declares it as an optional attribute set per instance
    passes the runtime check while the type checker holds it can never be
    an Observer, and reports the branch unreachable (loudly, under
    `warn_unreachable`). No projection in gregoreo is of that kind;
  - any further way around the gate that needs code written on purpose to
    get past it is a review matter, recorded here when found, not a new
    pin: the tests hold the configuration-level ways and the forms that
    appear in good faith, and stop there.
- The Rust version is not bound by the whitelist: it is this reference's
  record of why a name exists without a caller.

## Amended 2026-12-27: what `subscribe` is kept for

Checks are facts in the log now, and `subscribe` refuses one (ADR [0089](0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md)). It stays in the whitelist
as a tool of the tests: they attach a plain projection to a running store, and hold what it was given live
to what a restart gives it.
