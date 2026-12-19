"""The gates' exceptions (ADR 0068): every `# type: ignore[code]` and every
`typing.cast` in gregoreo/, tests/ and bench/, and every `# pragma: no cover`
and `# pragma: no branch` in gregoreo/, listed.

The gate runs mypy at its strictest; an ignore or a cast is a place it is
told not to look. Each one needs a why-comment and an entry here, added by
the test author with its reason, so none slips in unread.
"""

import ast
import io
import re
import tokenize
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

# A comment mypy reads as an ignore: `# type: ignore` or `# type: ignore[...]`
# at the comment's start (one quoting it in prose is not).
_IGNORE = re.compile(r"#\s*type:\s*ignore(\[[^\]]*\])?")


def exceptions(sources: dict[str, str]) -> list[str]:
    """`path:line ignore[codes]` and `path:line cast`, sorted."""
    found = []
    for path, source in sources.items():
        for token in tokenize.generate_tokens(io.StringIO(source).readline):
            if token.type == tokenize.COMMENT and (match := _IGNORE.match(token.string)):
                found.append(f"{path}:{token.start[0]} ignore{match[1] or ''}")
        tree = ast.parse(source, path)
        casts = {
            alias.asname or alias.name
            for node in ast.walk(tree)
            if isinstance(node, ast.ImportFrom) and node.module == "typing"
            for alias in node.names
            if alias.name == "cast"
        }
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            function = node.func
            if (isinstance(function, ast.Name) and function.id in casts) or (
                isinstance(function, ast.Attribute)
                and function.attr == "cast"
                and isinstance(function.value, ast.Name)
                and function.value.id == "typing"
            ):
                found.append(f"{path}:{node.lineno} cast")
    return sorted(found)


# A comment coverage reads as an exclusion, with the reason it gives. Both
# kinds: `no cover` takes a line out, `no branch` a line's exit branch, so
# each is a place 100% branch coverage is told not to look.
_PRAGMA = re.compile(r"#\s*pragma:\s*no (cover|branch)\b.*")
# The reason, in parentheses after the pragma.
_REASON = re.compile(r"#\s*pragma:\s*no (cover|branch) \(.+\)")


def pragmas(sources: dict[str, str]) -> list[str]:
    """`path: <the line, stripped>` for every line coverage excludes, sorted.

    The line, not its number: the pin names the code it exempts and the reason
    given, and survives edits above it.
    """
    return sorted(
        f"{path}: {token.line.strip()}"
        for path, source in sources.items()
        for token in tokenize.generate_tokens(io.StringIO(source).readline)
        if token.type == tokenize.COMMENT and _PRAGMA.match(token.string)
    )


def _sources() -> dict[str, str]:
    return {
        str(path.relative_to(ROOT)): path.read_text(encoding="utf-8")
        for directory in ("gregoreo", "tests", "bench")
        for path in sorted((ROOT / directory).rglob("*.py"))
    }


# The ignores the type checker is told, each where a test does on purpose
# what the types rule out, and each with its why-comment at the line. All in
# tests/: gregoreo/ and bench/ have none, and no file has a cast.
IGNORES = [
    # A value of the wrong type, passed on purpose: the run-time refusal of
    # what the annotations already rule out is what the test checks.
    "tests/test_audit_log.py:150 ignore[arg-type]",  # an event with no encoder
    "tests/test_composition.py:110 ignore[arg-type]",  # not a notification
    "tests/test_composition.py:198 ignore[arg-type]",  # a notifier of None
    "tests/test_corpus.py:256 ignore[arg-type]",  # a label value not a str
    "tests/test_corpus.py:264 ignore[arg-type]",  # a float for a value's bits
    "tests/test_corpus.py:294 ignore[arg-type]",  # meta not a dict of str
    "tests/test_decisions.py:362 ignore[arg-type]",  # a series phase as an alert state
    "tests/test_evidence.py:753 ignore[arg-type]",  # not a ClosedBy
    "tests/test_identity.py:491 ignore[arg-type]",  # a series phase as an alert state
    # A write to a frozen or read-only value: refused at run time too.
    "tests/test_decisions.py:373 ignore[misc]",
    "tests/test_decisions.py:375 ignore[misc]",
    "tests/test_event_log.py:557 ignore[misc]",
    "tests/test_phases.py:170 ignore[misc]",
    "tests/test_second_look.py:150 ignore[misc]",
    "tests/test_status.py:344 ignore[index]",
    # Hostile values: a `__name__` or `__str__` that is no plain str, which
    # their own types rule out; the error value must survive each.
    "tests/test_event_log.py:586 ignore[override]",
    "tests/test_event_log.py:593 ignore[override]",
    "tests/test_event_log.py:608 ignore[override]",
    "tests/test_event_log.py:615 ignore[override]",
    "tests/test_event_log.py:628 ignore[return-value]",
    # Stand-ins a type cannot describe.
    "tests/containers/conftest.py:549 ignore[misc]",  # a subclass of a class made at run time
    "tests/test_compactor.py:1312 ignore[call-overload]",  # a proxy in a store's place
    "tests/test_stack.py:216 ignore[assignment]",  # psutil's Process, whose tuples can't be built
    "tests/test_writer.py:899 ignore[return-value]",  # a duck BatchResult, which is frozen
]


def test_no_type_check_is_switched_off_unlisted() -> None:
    found = exceptions(_sources())
    assert found == sorted(IGNORES), f"{len(found)} ignores and casts:\n" + "\n".join(found)


# The lines and branches coverage does not see: each is unreachable in a
# test run by construction, and says why. A `case _` after exhaustive cases is not one:
# mypy's exhaustive-match proves the cases, so the arm goes.
PRAGMAS = [
    "gregoreo/facts/domain/checks/check.py: ):  # pragma: no branch (the four variants are every state)",
    "gregoreo/facts/domain/checks/check.py: ):  # pragma: no branch (the six edges are every edge)",
    "gregoreo/facts/domain/checks/check.py: case Samples(n):  # pragma: no branch (the three debounce shapes are every debounce)",
    "gregoreo/facts/domain/checks/check.py: case Samples(n):  # pragma: no branch (the three debounce shapes are every debounce)",
    "gregoreo/facts/domain/checks/check.py: case SeriesState.Resolving():  # pragma: no branch (the four variants are every state)",
    "gregoreo/facts/domain/checks/series_state.py: ):  # pragma: no branch (the four variants are every state)",
    "gregoreo/facts/domain/checks/series_state.py: case SeriesPhase.RESOLVING:  # pragma: no branch (the three phases are every phase)",
    "gregoreo/facts/domain/ha.py: case ():  # pragma: no branch (None, a pair and the empty pair are every undo)",
    "gregoreo/facts/domain/ha.py: case HAConfigApplied(config):  # pragma: no branch (the two events are every case)",
    "gregoreo/facts/infrastructure/audit_codec.py: case DeliveryRestoredEntry():  # pragma: no branch (the fourteen kinds are every entry)",
    "gregoreo/facts/infrastructure/audit_scanner.py: ):  # pragma: no branch (the three decision kinds are every decision)",
    "gregoreo/facts/infrastructure/column_codec.py: if not isinstance(exponent, int):  # pragma: no cover (finite: refused above)",
    "gregoreo/facts/infrastructure/tenant_log.py: if reader is None:  # pragma: no cover (`starts` holds the active segment at least)",
    "gregoreo/facts/infrastructure/wal.py: if TYPE_CHECKING:  # pragma: no cover (only for annotations; see WriteAheadLog.__init__)",
    "gregoreo/ingest/application/store.py: ):  # pragma: no branch (the fourteen kinds are every event)",
    "gregoreo/ingest/application/store.py: ):  # pragma: no cover (the case matched its event)",
    "gregoreo/ingest/application/store.py: case None:  # pragma: no branch (a fact of either kind, or none)",
    "gregoreo/ingest/application/store.py: if not holds(entry, SeriesDropped):  # pragma: no cover (the case matched its event)",
    "gregoreo/ingest/application/store.py: if not is_decision(entry):  # pragma: no cover (the case matched its event)",
    "gregoreo/ingest/domain/registry.py: case None:  # pragma: no branch (the two shapes and None are every case)",
    "gregoreo/ingest/infrastructure/compactor.py: def exit_with_parent() -> None:  # pragma: no cover (runs in the spawned child only)",
    "gregoreo/ingest/infrastructure/writer.py: def exit_process() -> None:  # pragma: no cover (it would end the test run)",
    'gregoreo/query/application/fact_text.py: case "delivery":  # pragma: no branch (every kind is a case)',
    "gregoreo/query/application/facts.py: case PhaseEntry():  # pragma: no branch (every entry kind is a case)",
    "gregoreo/query/application/fragments.py: case (  # pragma: no branch (every entry kind is a case)",
    "gregoreo/query/application/series_state.py: case (  # pragma: no branch (every event kind is a case)",
    "gregoreo/query/application/series_state.py: case Recorded():  # pragma: no branch (State.Applied's three are every case)",
]


def test_no_line_is_left_out_of_coverage_unlisted() -> None:
    found = pragmas(
        {path: source for path, source in _sources().items() if path.startswith("gregoreo/")}
    )
    assert found == PRAGMAS, "\n".join(found)


def test_every_pragma_gives_its_reason() -> None:
    found = pragmas(
        {path: source for path, source in _sources().items() if path.startswith("gregoreo/")}
    )
    unexplained = [line for line in found if not _REASON.search(line)]
    assert unexplained == [], "\n".join(unexplained)


def test_a_pragma_is_found_with_its_reason_and_prose_is_not() -> None:
    source = (
        "def f():  # pragma: no cover (why)\n"
        "    match x:\n"
        "        case 1:  # pragma: no branch (every case)\n"
        "            pass\n"
        "# `# pragma: no cover` in prose\n"
        "x = '# pragma: no branch'\n"
    )
    assert pragmas({"m.py": source}) == [
        "m.py: case 1:  # pragma: no branch (every case)",
        "m.py: def f():  # pragma: no cover (why)",
    ]
    assert [bool(_REASON.search(line)) for line in pragmas({"m.py": source})] == [True, True]
    assert not _REASON.search("case 1:  # pragma: no branch")


def test_an_ignore_and_a_cast_are_found_and_prose_is_not() -> None:
    source = (
        "import typing\n"
        "from typing import cast as as_\n"
        "x = 1  # type: ignore[arg-type]\n"
        "y = 2  # type:ignore\n"
        "# or `# type: ignore` at every use\n"
        "z = as_(int, x)\n"
        "w = typing.cast(int, y)\n"
        "v = other.cast(int, y)\n"
    )
    assert exceptions({"m.py": source}) == [
        "m.py:3 ignore[arg-type]",
        "m.py:4 ignore",
        "m.py:6 cast",
        "m.py:7 cast",
    ]
