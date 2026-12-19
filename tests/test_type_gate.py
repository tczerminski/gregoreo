"""The gates' exceptions (ADR 0068): every `# type: ignore[code]` and every
`typing.cast` in gregoreo/, tests/ and bench/, and every `# pragma: no cover`
and `# pragma: no branch` in gregoreo/, listed.

The gate runs mypy at its strictest; an ignore or a cast is a place it is
told not to look. Each one needs a why-comment and an entry here, added by
the test author with its reason, so none slips in unread. The list starts
empty.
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


def test_no_type_check_is_switched_off_unlisted() -> None:
    found = exceptions(_sources())
    assert found == [], f"{len(found)} ignores and casts:\n" + "\n".join(found)


# The lines and branches coverage does not see: each is unreachable in a
# test run by construction, and says why. A `case _` after exhaustive cases is not one:
# mypy's exhaustive-match proves the cases, so the arm goes.
PRAGMAS = [
    "gregoreo/facts/domain/ha.py: case HAConfigApplied(config):  # pragma: no branch (the two events are every case)",
    "gregoreo/facts/infrastructure/audit_codec.py: case DeliveryRestoredEntry():  # pragma: no branch (the fourteen kinds are every entry)",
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
