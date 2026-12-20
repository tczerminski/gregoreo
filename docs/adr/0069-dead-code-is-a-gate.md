# 69. Dead code is a gate: vulture over gregoreo/, with a pinned whitelist

- Status: Accepted; amends [0061](0061-one-word-per-state-one-colour-per-word.md) (the
  stylesheet holds the whole palette)
- Date: 2026-12-20
- Builds on: [0022](0022-python-prototype-correctness-first-rust-later.md) (the Python reference
  is written for a human reader), [0023](0023-core-first-over-a-storage-medium.md)
  and [0024](0024-tested-like-sqlite.md) (the crash model and its test seams),
  [0068](0068-types-are-checked-at-the-strictest-level.md) (the gates)

## Context

The Python reference is read as the description of the system, and the
Rust version is checked against it. A name nothing calls still reads as
part of that description: a colour constant no page draws with, a field
no reader reads, a function written for a page that never used it. Nothing
in the gates found such names. Coverage does not: a test that calls a dead
function covers it.

vulture 2.16 over `gregoreo/` at `--min-confidence 60` reported 55 names.
They fell into kinds that need different answers:

- dead: a constant (`CAPTION`), a field nothing reads (`Vendored.package`),
  parameters a signature must have but the body does not use (`__exit__`'s
  traceback, `send_error`'s `explain`);
- read only by tests: `time_text`, a function no page ever called; the
  cause vocabulary `CAUSES`, which tests compared `cause_of` with; five
  palette tokens nothing in Python drew with (`LINK`, `PROBLEM_GROUND`,
  `PROBLEM_BORDER`, `QUARANTINED_GROUND`, `QUARANTINED_BORDER`), which a test
  compared with the stylesheet;
- read by the standard library by name, which no analysis of gregoreo/ sees:
  `do_POST`, `daemon_threads`, `request_queue_size`, `close_connection`,
  `__cause__`, and the keys of `TypedDict` answers, written and read as
  string keys;
- test seams of the crash model: `MemoryMedium.crash`, `tear`, `fail_after`,
  `failure_pending`, `Writer.pump_once`, and `LiveShard.followers`, which
  stream tests wait on instead of sleeping;
- codec halves fuzzed on their own, whose bytes gregoreo reaches through
  another path (`decode_timestamps`, `read_index`, `encode_series_dropped`,
  `decode_manifest`, `encode_catalog`);
- write paths with no entry point yet: `TimeSeriesStore.drop_series` (an
  operator's command, for the planned ingest port over Unix domain sockets)
  and `TimeSeriesStore.subscribe` (a check added at runtime, which checks
  arriving as facts in the WAL settle);
- records read outside `gregoreo/`: the static files' provenance (`COPIED`,
  `Vendored.license`), `Assets.icons`, `SYNC_METHOD` (in each benchmark
  run's metadata), and `SeriesCache.hot_bytes`, the hot tail's memory that
  ADR 0045's table names.

## Options

1. **No gate.** Dead names are left to review, which reads diffs, not the
   whole tree: a name orphaned by a change elsewhere is never in the diff
   that orphaned it.
2. **ruff's rules.** `F841` (an unused local) and `ARG` (an unused argument)
   look inside one function only. ruff has no whole-program view: an unused
   module constant, method, property or attribute is out of its reach, and
   those were 52 of the 55.
3. **vulture over `gregoreo/` and `tests/`.** A name only a test uses would
   then count as used, and a dead function that still has its test would
   pass. The question is whether gregoreo uses a name, so tests stay out.
4. **vulture over `gregoreo/`, with a whitelist (chosen).** Every name
   vulture reports is removed, or kept by one whitelist entry that says
   why.

The confidence: vulture reports unused functions, classes, methods,
attributes, properties and variables at 60%, its lowest level; only
imports (90%), unused arguments and unreachable code (100%) score above it. 60 is the only
setting that sees a dead method or attribute. `--ignore-decorators
@override` leaves out what a base class calls: an override is used by
whoever calls the base's method.

## Decision

The gates and the CI lint job run

```sh
uv run --locked vulture gregoreo/ vulture_whitelist.py --min-confidence 60 --ignore-decorators @override
```

and it must report nothing.

`vulture_whitelist.py`, at the repository's root, holds the names kept on
purpose, one `name  # reason` line each, grouped by kind: names the standard
library reads, `TypedDict` keys, crash-model seams, codec halves fuzzed on
their own, write paths waiting for their entry point, and records read
outside `gregoreo/` (a bench's metadata, the vendoring record, a memory
measurement). A seam is documented where it is
defined: why it exists and who calls it.

The whitelist is pinned. vulture matches by name only, so an entry keeps
every dead name spelled the same out of sight. `tests/test_vulture_gate.py`
therefore takes each entry out in turn and fails when vulture no longer
reports that name: an entry leaves with the use it stood for. The same file
holds the format, that every module is scanned, and that a dead function
planted in a copy of the tree is reported.

An unused parameter that a signature needs (a protocol's or a base class's)
is named with a leading underscore, which vulture reads as unused on
purpose, rather than entered: an entry `explain` would also hide a dead
function called `explain`.

A name that lives only so a test can read it is dead code, not a seam: an
expected value held in gregoreo is gregoreo's own output used as the test's
oracle. The test holds its own expectation (the cause vocabulary written
out in the test, the stylesheet's tokens read from the stylesheet), and the
name goes. A seam differs: the test drives behaviour through it (a crash, a
step of the writer), which no expectation in the test can stand in for.

Decided per name, at the gate's start (55 findings, 37 names kept):

- removed: `CAPTION`, `Vendored.package` (the URL already names the npm
  package); `trace`, `*exc` and `explain` renamed with an underscore;
- removed, as read only by tests: `time_text`, `CAUSES` (its rationale
  stays as a comment by `cause_of`'s maps), and the five palette tokens
  (shard.css's `:root` now holds every token; ADR 0061 amended);
- `hot_bytes` kept: the measure of the hot tail's memory that ADR 0045's
  memory table names, outside `--cache-bytes`; the series cache's tests hold
  its two-segment bound by it;
- `followers` kept as a test seam: the stream tests wait on it rather than
  sleep;
- `TimeSeriesStore.audit` kept: vulture does not report it (the audit port's
  `audit` shares its name), and it is how tests observe the audit through
  the store's public API, as ADR 0031 says;
- `drop_series` and `subscribe` kept until the ingest port over Unix domain
  sockets and checks as facts settle them.

## Consequences

- A new dead name fails the gates; the change that orphans a name removes
  it, or adds an entry with its reason.
- A whitelisted name hides every other dead name spelled the same. The
  pinning bounds this to names with a real use; short, common names
  (`dead`, `license`, `icons`) are the cost accepted for `TypedDict` keys and
  record fields.
- A name that only a test reads is not used, to the gate, and is removed:
  the test keeps its expectation itself. Only a seam the test drives, or a
  record read outside `gregoreo/`, is an entry with its reason.
- vulture is a dev dependency pinned exactly, as mypy is; a new version that
  reports more is a change of its own.
- The Rust version is not bound by the whitelist: it is this reference's
  record of why a name exists without a caller.
