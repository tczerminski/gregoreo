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
row the table takes unchecked is the hole the swaps test, one level up.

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
# (RetentionForced and SegmentCompacted), the two delivery problems, and the
# first with the last.
SWAPS = [(0, 1), (6, 7), (11, 12), (12, 13), (0, 13)]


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
    assert len(names) == 14
    assert len(set(names)) == 14
    assert names[6:8] == ["_retention", "_segment_compacted"]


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
