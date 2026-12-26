"""A definition is its bytes, and what `query` and `explain` say of one keeps to that.

Two definitions with different bytes are two identities, so what differs between them is told by
how their values are spelled: Python takes `true` for 1 and 90 for 90.0. And one definition is
printed one way: a matcher's labels in the order of their names, as its bytes have them, in every
process.
"""

import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from gregoreo.facts.domain import Labels
from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.checks.base import Cause
from gregoreo.facts.domain.checks.definition import CheckDefined
from gregoreo.query.adapters.cli import explain_cli
from gregoreo.query.application.evidence import evidence
from gregoreo.query.application.explorer import Explorer
from gregoreo.query.domain.episodes import group_key
from tests.audit_entries import WEB, config, defined, firing, removed
from tests.check_facts import AT
from tests.explain_store import WALL, Receipts
from tests.readers import GivenAudit, define
from tests.stores import open_disk_store

ROOT = Path(__file__).parent.parent

# --- what differs between two definitions ------------------------------------------------


def _of(
    semantics: bytes, *, max_gap: bytes = b"1", threshold: bytes = b"90.0", job: bytes = b"api"
) -> bytes:
    """Two labels in the matcher: one interpreted here has them in a check's order, one that is
    not in that of its bytes, which is no difference."""
    return (
        b'{"debounce":{"samples":%s},"matcher":{"az":"a","job":"%s"},"max_gap":%s,"name":"cpu",'
        b'"resolve_debounce":null,"semantics":%s,"threshold":%s,"type":"threshold"}'
    ) % (max_gap, job, max_gap, semantics, threshold)


def _changed(before: bytes, after: bytes) -> tuple[Any, str]:
    """The difference that the evidence gives when an open alert goes on under another
    definition, and the same as `explain` prints it."""
    old, new = CheckDefined.of(before, AT), CheckDefined.of(after, AT)
    explorer = Explorer(
        GivenAudit(
            defined(10, before),
            config(20, old.identity),
            firing(100, "cpu", old.version),
            defined(150, after),
            config(200, new.identity),
            removed(200, "cpu", old.version),
            firing(200, "cpu", new.version, cause=Cause.CONFIG),
        )
    )
    explorer.refresh()
    answer = evidence(explorer.view, "cpu", group_key(WEB), 100, explorer.definition)
    assert answer is not None
    [change] = [row["change"] for row in answer["facts"] if row["kind"] == "check_defined"]
    assert change is not None
    assert (change["from"], change["to"], change["note"]) == (old.identity, new.identity, None)
    [line] = [text for text in explain_cli.episode(answer).splitlines() if "check defined" in text]
    return change["difference"], line


def _row(key: str, before: str, after: str) -> str:
    return f'{{"key": "{key}", "before": {before}, "after": {after}, "absent": null}}'


SEMANTICS = _row("semantics", "1", "2")

# Compared as JSON text: to Python the rows with `true` and with 1 would be equal, and a test
# that compared them so would have the fault it looks for.
SPELLED: dict[str, tuple[bytes, bytes, list[str], str]] = {
    "true for 1, in a value and inside one": (
        _of(b"1"),
        _of(b"2", max_gap=b"true"),
        [
            _row("debounce", '{"samples": 1}', '{"samples": true}'),
            _row("max_gap", "1", "true"),
            SEMANTICS,
        ],
        'debounce {"samples": 1} -> {"samples": true}, max_gap 1 -> true, semantics 1 -> 2',
    ),
    "90 for 90.0": (
        _of(b"1"),
        _of(b"2", threshold=b"90"),
        [SEMANTICS, _row("threshold", "90.0", "90")],
        "semantics 1 -> 2, threshold 90.0 -> 90",
    ),
    "-0.0 for 0.0": (
        _of(b"1", threshold=b"0.0"),
        _of(b"2", threshold=b"-0.0"),
        [SEMANTICS, _row("threshold", "0.0", "-0.0")],
        "semantics 1 -> 2, threshold 0.0 -> -0.0",
    ),
    "back to a release that spells it 90.0": (
        _of(b"2", threshold=b"90"),
        _of(b"1"),
        [_row("semantics", "2", "1"), _row("threshold", "90", "90.0")],
        "semantics 2 -> 1, threshold 90 -> 90.0",
    ),
    "a capital letter in a label's value": (
        _of(b"1"),
        _of(b"1", job=b"API"),
        [_row("matcher", '{"az": "a", "job": "api"}', '{"az": "a", "job": "API"}')],
        'matcher {"az": "a", "job": "api"} -> {"az": "a", "job": "API"}',
    ),
    "two of one other number": (
        _of(b"2", threshold=b"90"),
        _of(b"2"),
        [_row("threshold", "90", "90.0")],
        "threshold 90 -> 90.0",
    ),
}


@pytest.mark.parametrize("case", SPELLED)
def test_a_value_spelled_another_way_is_a_difference(case: str) -> None:
    before, after, rows, words = SPELLED[case]
    difference, line = _changed(before, after)
    assert [json.dumps(row) for row in difference] == rows
    assert line.endswith("  " + words)


def test_a_value_spelled_the_same_is_no_difference() -> None:
    """Nor is the order of a matcher's labels, wherever each side has it from."""
    for before, after, row in ((b"1", b"2", SEMANTICS), (b"2", b"1", _row("semantics", "2", "1"))):
        difference, _ = _changed(_of(before), _of(after))
        assert [json.dumps(found) for found in difference] == [row]


# --- the order of a matcher's labels -------------------------------------------------------

# In the order of their code points, as canonical bytes have them. A set of eight comes out in
# this order by chance once in 40,320.
MATCHER = {
    "Zone": "z",
    "__name__": "cpu",
    "az": "a",
    "cluster": "c",
    "env": "prod",
    "host": "h",
    "job": "api",
    "team": "ops",
}

# Run in a process of its own: the seed of Python's hashes is set when one starts.
PRINTS = """
import contextlib, io, json, sys
from pathlib import Path
from gregoreo.__main__ import main
from tests.readers import caught_up, page_of, query_of

data, key = Path(sys.argv[1]), sys.argv[2]
printed = {}
for name, argv in {
    "explain": ["--group", key],
    "explain --json": ["--group", key, "--json"],
    "the listing --json": ["--json"],
}.items():
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        assert main(["explain", "hot", *argv, "--data", str(data)]) == 0
    printed[name] = out.getvalue()
with query_of(data) as live:
    caught_up(live)
    [episode] = live.check("hot")["episodes"]
    alert = f"alerts/hot/{key}/{episode['opened']['lsn']}"
    for target in ("/checks/hot", "/api/checks/hot", f"/{alert}", f"/api/{alert}"):
        printed[target] = page_of(live, target)
print(json.dumps(printed))
"""


def test_a_matcher_is_printed_in_the_order_of_its_labels_in_every_process(tmp_path: Path) -> None:
    data = tmp_path / "data"
    check = Check("hot", MATCHER, 0.9)
    define(data, check)
    with open_disk_store(data, [check], Receipts(), lambda: WALL) as store:
        store.append(MATCHER, 1_000, 0.95)

    printed: list[dict[str, str]] = []
    for seed in ("1", "2"):
        done = subprocess.run(
            [sys.executable, "-c", PRINTS, str(data), group_key(Labels.of({}))],
            env={**os.environ, "PYTHONHASHSEED": seed, "PYTHONPATH": str(ROOT)},
            capture_output=True,
            text=True,
            check=False,
        )
        assert done.returncode == 0, done.stderr
        printed.append(json.loads(done.stdout))

    wrong = []
    for run, by_name in enumerate(printed):
        assert len(by_name) == 7
        for name, text in by_name.items():
            # From the matcher on: its labels are the first of these names there.
            matcher = text[text.index("matcher") :]
            places = {label: matcher.index(label) for label in MATCHER}
            if sorted(places, key=lambda label: places[label]) != list(MATCHER):
                wrong.append((run, name))
    assert wrong == []
    assert printed[0] == printed[1]
