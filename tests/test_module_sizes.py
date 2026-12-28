"""Module sizes: the rule in AGENTS.md ("Modules") held by a test.

New modules stay under about 600 lines, and `store.py` and `log_writer.py`,
which are due to be split (ADR 0044, "Order"), don't grow. A rule a reader
has to remember drifts: each change adds a few lines, and no single one of
them looks like the one that broke it. So the limits are numbers here.

Why fixed ceilings and not "no bigger than on master": the test then needs
no git and no network, runs the same in every checkout, and a split that
shrinks a module lowers its ceiling by a one-line change in the same
commit, so the space freed is not quietly filled again.

The ceilings:
- `store.py`: 2000 lines: 2453, 60 below the 2513 it had before a batch's
  admission moved to `gregoreo/ingest/application/admission.py`, then 11
  more when its single-use helpers were folded into their callers as
  closures (ADR 0066, held by tests/test_code_style.py), then 26 more when
  the strict type check reached it: explicit refusals where a value could
  be absent, and annotations; 2 for its pragmas' reasons; then 35 when the
  log port's encoding was typed (the port split into `Log` and
  `EventLog[Encoded]`, the `_admit` closure that binds the encoding, and
  the why-comments of it and of the checks held by id); then 2 when the
  retention deletion was folded into its caller as a closure, with its
  phase comment; then 10 when its checks became one dict by id (the
  list read from it); then 8 fewer when the decision ledger took a
  sample's LSN and event instead of its entry, and the three refusals
  that only narrowed the entry went; then 27 fewer: 39 once `ingest` had
  one thread, less 12 for longer names and comments since; then 5 more to
  refuse a snapshot that lacks a series the log defines and never drops
  (ADR 0078): asked where the snapshot is restored, the one place that knows
  both; then 226 fewer when its port to the log moved to
  `gregoreo/ingest/application/ports.py`; then 25 more for what a stream of the
  ingest port asks the store: the labels of a series by its id, and the scrapers
  config in force; then 28 fewer, its size once it stopped keeping the LSN of its newest
  record, which only `ingest`'s own `/status` told; then 60 fewer when it stopped sending what it
  owes, and only takes reports of it; then 220 fewer, a round 2000, once a check began at its
  definition with no warm-up, and what it does with a bundle had a module of its own
  (`bundles.py`). Its split follows the TLA+ spec;
- `log_writer.py`: 909, once the reading of a log (`log_reader.py`), the open
  `.col` (`compaction.py`) and the catalog (`catalog_writer.py`) had left it:
  over the new-module bound, because what stays needs the whole log (what is
  written, in which order, the roll, the recovery, the refusals of a delete),
  then 58 more when its lifecycle became one state machine (the states, the
  transitions, the refusals before each read and each write) and a close that
  fails kept no other file open: 36 of code, the rest docstrings and
  why-comments; then 3 more when the repairs got a state of their own, in which
  no write is taken, and `roll` said what a writer may not do once it failed;
  about half of it is comments and docstrings, 458 lines are code;
- `log_reader.py`: 769: 964 when the read moved to it, less the check of
  the files against the facts (`files_check.py`), then 29 more to refuse a
  second read and a hand-over once closed, then 11 more when it answered
  a store's reads: over the new-module bound,
  because the replay is one pass whose checks share its state, and closures
  of it (ADR 0066); about half of it is comments and docstrings;
- `snapshot_codec.py`: 665: the 629 it had, over the new-module bound as one codec of
  one body, and 36 for the definitions in force: their section, written and read by
  closures of `encode` and `decode`;
- `audit_log.py`: 600, the new-module bound, once the scanner moved to
  `gregoreo/facts/infrastructure/audit_scanner.py` and the codec to
  `gregoreo/facts/infrastructure/audit_codec.py` (it had reached 806);
- `series_state.py`: 161, the size it had when the series' state of the
  one kind of check (ADR 0043, ADR 0066) moved to a module of its own;
- `check.py`: 600, the new-module bound, once the series phase machine
  moved out of `Check` to `gregoreo/facts/domain/checks/series_phase_machine.py`,
  also 600 (it had reached 689, the aggregate and the machine in one class);
- `shard_view.py`: 600, the new-module bound, which it has reached: what is
  added to the view next needs a split first;
- every module of `gregoreo/` added with check decisions recorded in the
  WAL (ADR 0049), listed by name: 600 each;
- `definition.py`, a check's canonical definition and its validator: 600;
- `bundle.py` and `bundle_codec.py`, the kinds of fact a bundle holds and the
  bytes they are written in, in a record and outside the log: 600 each;
- `entities.py`, what every fact of a bundle passes on its way to its entity's
  lifecycle: 600;
- the modules the helpers around the log's class moved to (the segments, the
  catalog, the checks of a log as it is read, its opening, the check of its
  files), listed by name: 600 each;
- the modules cut out of `log_writer.py` (the open `.col`, the catalog as
  `ingest` changes it), listed by name: 600 each;
- the machine that says what is owed, and the one that says for how long the
  oldest has been, listed by name: 600 each;
- `board_watch.py`, that second machine as `query` keeps it for its board, and
  `banners.py`, the banners cut out of `fragments.py`: 600 each;
- `marble_fold.py`, the fold of a diagram cut out of `marbles.py`: 600;
- every module of `deliver`'s hexagon (ADR 0065), listed by name: 600 each;
- every module of the gateway's hexagon, listed by name: 600 each;
- the modules of `define`, the tool that defines, removes and lists checks: 600 each.
"""

from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent

SPLIT_DUE = {
    # Each with its growth from folding single-use helpers into closures
    # (indentation) and from the strict type check (refusals, annotations,
    # the reasons of its pragmas, the log port's encoding): no new behaviour.
    "gregoreo/ingest/application/store.py": 2509 - 226 + 25 - 28 - 60 - 220,
    "gregoreo/ingest/infrastructure/log_writer.py": 909 + 58 + 3,
    "gregoreo/facts/infrastructure/log_reader.py": 769,
    "gregoreo/facts/infrastructure/audit_log.py": 600,
    "gregoreo/facts/infrastructure/snapshot_codec.py": 665,
    # The series' state of the one kind of check, held at the size it had
    # when it moved to a module of its own.
    "gregoreo/facts/domain/checks/series_state.py": 161,
    "gregoreo/query/domain/shard_view.py": 600,
}

NEW_MODULE_LIMIT = 600
NEW_MODULES = [
    "gregoreo/ingest/application/admission.py",
    "gregoreo/ingest/application/bundles.py",
    "gregoreo/ingest/application/deciding.py",
    "gregoreo/ingest/application/lives.py",
    "gregoreo/ingest/application/ports.py",
    "gregoreo/ingest/domain/defined_checks.py",
    "gregoreo/ingest/domain/entities.py",
    # What moved out of `log_writer.py`.
    "gregoreo/ingest/infrastructure/compaction.py",
    "gregoreo/ingest/infrastructure/catalog_writer.py",
    "gregoreo/facts/domain/checks/scratchpad.py",
    "gregoreo/facts/domain/checks/check.py",
    "gregoreo/facts/domain/checks/series_phase_machine.py",
    "gregoreo/facts/domain/checks/decisions.py",
    "gregoreo/facts/domain/checks/definition.py",
    "gregoreo/facts/domain/checks/kinds.py",
    "gregoreo/facts/domain/checks/phases.py",
    "gregoreo/facts/infrastructure/audit_codec.py",
    "gregoreo/facts/infrastructure/audit_scanner.py",
    "gregoreo/facts/domain/bundle.py",
    "gregoreo/facts/infrastructure/bundle_codec.py",
    "gregoreo/facts/infrastructure/decision_codec.py",
    "gregoreo/facts/infrastructure/phase_entry_codec.py",
    "gregoreo/facts/infrastructure/wire.py",
    # The helpers around the log's class, moved out of it.
    "gregoreo/facts/infrastructure/segments.py",
    "gregoreo/facts/infrastructure/catalog.py",
    "gregoreo/facts/infrastructure/log_checks.py",
    "gregoreo/facts/infrastructure/open_log.py",
    "gregoreo/facts/infrastructure/files_check.py",
    # What is owed, one machine for `ingest`, `query` and `deliver`.
    "gregoreo/facts/domain/owed.py",
    # For how long the oldest has been owed, one machine for the gateway and `query`.
    "gregoreo/facts/domain/owed_watch.py",
    # That machine as `query` keeps it for its board.
    "gregoreo/query/application/board_watch.py",
    # The status page's banners, moved out of `fragments.py`.
    "gregoreo/query/application/banners.py",
    # The fold of a marble diagram, moved out of `marbles.py`.
    "gregoreo/query/application/marble_fold.py",
    # deliver's hexagon (ADR 0065).
    "gregoreo/deliver/domain/audit_position.py",
    "gregoreo/deliver/domain/lifecycle.py",
    "gregoreo/deliver/domain/portion.py",
    "gregoreo/deliver/application/ports.py",
    "gregoreo/deliver/application/deliverer.py",
    "gregoreo/deliver/adapters/audit/followed_audit.py",
    "gregoreo/deliver/adapters/journal/journal.py",
    "gregoreo/deliver/adapters/port/reports.py",
    "gregoreo/deliver/compose.py",
    # The socket client that the gateway and `deliver` share.
    "gregoreo/facts/infrastructure/port_connection.py",
    "gregoreo/ingest/adapters/port/serving.py",
    # The gateway's hexagon.
    "gregoreo/gateway/domain/packing.py",
    "gregoreo/gateway/application/ports.py",
    "gregoreo/gateway/application/ingest_stream.py",
    "gregoreo/gateway/adapters/http/http_gateway.py",
    "gregoreo/gateway/adapters/http/remote_write.py",
    "gregoreo/gateway/adapters/http/snappy.py",
    "gregoreo/gateway/adapters/http/status.py",
    "gregoreo/gateway/adapters/http/text_format.py",
    "gregoreo/gateway/compose.py",
    # The tool that is a client of the ingest port.
    "gregoreo/define/source.py",
    "gregoreo/define/in_force.py",
    "gregoreo/define/report.py",
    "gregoreo/define/exchange.py",
    "gregoreo/define/command.py",
    # The launcher, which only wires.
    "gregoreo/__main__.py",
]


def _lines(module: str) -> int:
    # Read, never skipped when missing: a listed module that is gone is a
    # finding (the list is stale, or a move lost it), not a pass.
    return len((ROOT / module).read_text(encoding="utf-8").splitlines())


@pytest.mark.parametrize("module", sorted(SPLIT_DUE))
def test_a_module_due_to_be_split_does_not_grow(module: str) -> None:
    assert _lines(module) <= SPLIT_DUE[module]


@pytest.mark.parametrize("module", NEW_MODULES)
def test_a_new_module_stays_under_the_limit(module: str) -> None:
    assert _lines(module) <= NEW_MODULE_LIMIT
