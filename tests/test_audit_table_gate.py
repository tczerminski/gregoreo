"""The type gate checks each row of the audit table: an encoder written against
another event's row fails mypy (ADR 0068, "no escape hatch without a pin").

AUDITED (gregoreo/facts/infrastructure/audit_log.py) pairs each audited type
with its encoder. A table typed `dict[type, Callable[[Audited, Any], ...]]`
erases the pairing, so two encoders swapped type-check and only a test of
the bytes can tell. Here copies of the module with a handful of encoder
pairs swapped are handed to mypy, with the configuration of the gate, in one
run: each copy must fail, and an unswapped copy must pass (so the failures
are the swaps', not the copying's). So must a copy with a row written as a
plain tuple, past `_row`, whether its encoder is its own or another's: a
row the table takes unchecked is the hole the swaps test, one level up. And
so must a copy that changes the table after it is built (an item set, an
update, a merge): the table is read-only once `_from_rows` made it.

The swaps are found in the table's own source: the encoders are the
lowercase names in AUDITED's value that are not called (a row maker such as
`_row(...)` is called; a class is CapWords), in source order.
"""

import ast
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
AUDIT_LOG = ROOT / "gregoreo" / "facts" / "infrastructure" / "audit_log.py"

# Pairs of rows, by the encoders' places in the table: neighbours at its
# start, two retention-time facts whose encoders take the same fields
# (RetentionForced and SegmentCompacted), the two delivery problems, the
# last with the one before it, the two facts of a check's life, and the
# first with the last.
SWAPS = [(0, 1), (5, 6), (10, 11), (11, 12), (12, 13), (13, 14), (0, 14)]


def encoders(source: str) -> list[ast.Name]:
    """The encoder names in AUDITED's value, in source order."""
    tree = ast.parse(source)
    [value] = [
        node.value
        for node in tree.body
        if isinstance(node, ast.Assign | ast.AnnAssign)
        and node.value is not None
        and any(
            isinstance(target, ast.Name) and target.id == "AUDITED"
            for target in (node.targets if isinstance(node, ast.Assign) else [node.target])
        )
    ]
    called = {id(node.func) for node in ast.walk(value) if isinstance(node, ast.Call)}
    found = [
        node
        for node in ast.walk(value)
        if isinstance(node, ast.Name)
        and id(node) not in called
        and (node.id[0] == "_" or node.id[0].islower())
    ]
    return sorted(found, key=lambda node: (node.lineno, node.col_offset))


def swapped(source: str, first: ast.Name, second: ast.Name) -> str:
    """`source` with the two names' places exchanged."""
    lines = source.splitlines(keepends=True)
    # The later place first, so the earlier one's offsets still hold.
    for node, name in sorted(
        [(first, second.id), (second, first.id)],
        key=lambda pair: (pair[0].lineno, pair[0].col_offset),
        reverse=True,
    ):
        line = lines[node.lineno - 1]
        lines[node.lineno - 1] = line[: node.col_offset] + name + line[node.end_col_offset or 0 :]
    return "".join(lines)


def test_the_table_s_encoders_are_found() -> None:
    names = [node.id for node in encoders(AUDIT_LOG.read_text())]
    # One per audited type (the table's keys), each named once.
    assert len(names) == 15
    assert len(set(names)) == 15
    assert names[5:7] == ["_retention", "_segment_compacted"]
    assert names[11:13] == ["_delivery_failed", "_delivery_restored"]


def test_a_swap_is_two_names_exchanged() -> None:
    source = "AUDITED = {A: _a, B: _row(B, _b)}\n"
    first, second = encoders(source)
    assert swapped(source, first, second) == "AUDITED = {A: _b, B: _row(B, _a)}\n"


def test_each_swapped_pair_of_encoders_fails_the_type_gate(tmp_path: Path) -> None:
    source = AUDIT_LOG.read_text()
    names = encoders(source)
    copies = {"audited_unswapped": source}
    for i, j in SWAPS:
        copies[f"audited_swapped_{i}_{j}"] = swapped(source, names[i], names[j])
    row = "_row(RetentionForced, _retention)"
    assert row in source
    copies["audited_plain_own"] = source.replace(row, "(RetentionForced, _retention)")
    copies["audited_plain_other"] = source.replace(row, "(RetentionForced, _segment_compacted)")
    # The table cannot be changed once built: a row set or merged in after it
    # is a row `_row` never checked.
    copies["audited_item_set"] = source + "\nAUDITED[RetentionForced] = _segment_compacted\n"
    copies["audited_updated"] = source + "\nAUDITED.update({RetentionForced: _segment_compacted})\n"
    copies["audited_merged"] = source + "\nAUDITED |= {RetentionForced: _segment_compacted}\n"
    for module, text in copies.items():
        (tmp_path / f"{module}.py").write_text(text)
    run = subprocess.run(
        [
            sys.executable,
            "-m",
            "mypy",
            "--config-file",
            str(ROOT / "pyproject.toml"),
            "--cache-dir",
            str(tmp_path / "cache"),
            *(str(tmp_path / f"{module}.py") for module in copies),
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    failing = set(re.findall(r"(audited_\w+)\.py:\d+: error", run.stdout))
    assert "audited_unswapped" not in failing, run.stdout
    assert failing == set(copies) - {"audited_unswapped"}, run.stdout


def past_row(sources: dict[str, str]) -> list[str]:
    """`path:line <the call>` for each row of AUDITED that is not a call of
    `_row`, and each call of `_Row` outside `_row`'s body, once each, sorted.

    `_Row` is typed by its fields alone (`type`, and an encoder of `Any`), so
    `_Row(RetentionForced, _segment_compacted)` type-checks: only `_row` ties
    an encoder to its row's event. mypy cannot hold "built by `_row` only";
    this scan does."""
    wrong = []
    for path, source in sources.items():
        tree = ast.parse(source, path)
        inside_row = {
            id(node)
            for function in ast.walk(tree)
            if isinstance(function, ast.FunctionDef) and function.name == "_row"
            for node in ast.walk(function)
        }
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            func = node.func
            name = func.id if isinstance(func, ast.Name) else getattr(func, "attr", None)
            if name == "_Row" and id(node) not in inside_row:
                wrong.append(f"{path}:{node.lineno} {ast.unparse(node)}")
            if name == "_from_rows":
                wrong += [
                    f"{path}:{row.lineno} {ast.unparse(row)}"
                    for row in node.args
                    if not (
                        isinstance(row, ast.Call)
                        and isinstance(row.func, ast.Name)
                        and row.func.id == "_row"
                    )
                ]
    return sorted(set(wrong))


def test_every_row_of_the_table_is_made_by_row() -> None:
    package = {
        str(path.relative_to(ROOT)): path.read_text(encoding="utf-8")
        for path in sorted((ROOT / "gregoreo").rglob("*.py"))
    }
    assert AUDIT_LOG.relative_to(ROOT).as_posix() in package
    assert past_row(package) == []


def test_a_row_built_past_row_is_found() -> None:
    source = (
        "def _row(kind, encode):\n"
        "    return _Row(kind, encode)\n"
        "\n"
        "\n"
        "ROW = _Row(B, _b)\n"
        "AUDITED = _from_rows(\n"
        "    _row(A, _a),\n"
        "    _Row(RetentionForced, _segment_compacted),\n"
        "    ROW,\n"
        "    other._row(C, _c),\n"
        ")\n"
        "LATER = other._Row(D, _d)\n"
        "DEEPER = pkg.mod._Row(E, _e)\n"
    )
    assert past_row({"m.py": source}) == [
        "m.py:10 other._row(C, _c)",
        "m.py:12 other._Row(D, _d)",
        "m.py:13 pkg.mod._Row(E, _e)",
        "m.py:5 _Row(B, _b)",
        "m.py:8 _Row(RetentionForced, _segment_compacted)",
        "m.py:9 ROW",
    ]


def test_the_table_is_assigned_once_by_from_rows() -> None:
    # One assignment, the `_from_rows(...)` call: a second one (a dict
    # literal) would replace the checked rows with unchecked ones.
    tree = ast.parse(AUDIT_LOG.read_text())
    assigned = [
        node.value
        for node in ast.walk(tree)
        if isinstance(node, ast.Assign | ast.AnnAssign | ast.AugAssign)
        and any(
            isinstance(target, ast.Name) and target.id == "AUDITED"
            for target in (node.targets if isinstance(node, ast.Assign) else [node.target])
        )
    ]
    assert len(assigned) == 1
    [value] = assigned
    assert isinstance(value, ast.Call)
    assert isinstance(value.func, ast.Name)
    assert value.func.id == "_from_rows"
