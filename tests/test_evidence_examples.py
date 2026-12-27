"""The evidence examples in the docs are what a real store gives, kept in step.

Two examples are shown (tests/evidence_examples.py makes both):

- the resolved episode: whole in tests/fixtures/evidence-example.json, and
  as an excerpt in gregoreo/query/application/evidence.py's docstring;
- the episode that a definition closed: docs/adr/0045's JSON block.

Why golden tests: an example written by hand, or generated once, drifts
from the code the first time the shape changes, and a reader (an agent
learning the contract included) then trusts a shape nothing gives.
Options were a doctest (the docstring would have to hold the whole example,
150 lines in a module's head) or a fixture with the docstring held to an
excerpt of it (this).
"""

import json
import re
from pathlib import Path

import pytest

import gregoreo.query.application.evidence as evidence_module
from tests.evidence_examples import FIXTURE, pretty, redefined, resolved

ROOT = Path(__file__).parent.parent
ADR = ROOT / "docs" / "adr" / "0045-query-process-and-explain.md"
ELISION = "..."


def _json_blocks(markdown: str) -> list[str]:
    return re.findall(r"^```json\n(.*?)\n```$", markdown, re.DOTALL | re.MULTILINE)


def _evidence_blocks(markdown: str) -> list[str]:
    """The ```json blocks that are an episode's evidence (its `identity` and
    `facts`), not the other answers the ADR shows."""
    found = []
    for block in _json_blocks(markdown):
        parsed = json.loads(block)
        if isinstance(parsed, dict) and {"identity", "facts"} <= parsed.keys():
            found.append(block)
    return found


def _docstring_examples(doc: str) -> list[list[str]]:
    """Each indented example in a docstring: a run of lines indented by four
    spaces whose first line starts as JSON does (`{`, `[`, `"`, `}`, `]`)
    or is an elision, `...`; its lines without the indent."""
    examples, run = [], []
    for line in [*doc.splitlines(), ""]:
        if line.startswith("    "):
            run.append(line[4:])
            continue
        if run and run[0].lstrip()[:1] in set('{["}]') | {"."}:
            examples.append(run)
        run = []
    return examples


def _is_excerpt(lines: list[str], whole: list[str]) -> bool:
    """Whether `lines` is an excerpt of `whole`: runs of its lines, split at
    lines that are `...` alone, each a contiguous slice of `whole`, in order."""
    runs: list[list[str]] = [[]]
    for line in lines:
        if line.strip() == ELISION:
            runs.append([])
        else:
            runs[-1].append(line)
    at = 0
    for run in filter(None, runs):
        for start in range(at, len(whole) - len(run) + 1):
            if whole[start : start + len(run)] == run:
                at = start + len(run)
                break
        else:
            return False
    return True


# --- the examples themselves ---------------------------------------------------------


def test_the_fixture_is_what_a_real_store_gives(tmp_path: Path) -> None:
    assert FIXTURE.read_text() == pretty(resolved(tmp_path / "data")) + "\n"


def test_the_adrs_example_is_what_a_real_store_gives(tmp_path: Path) -> None:
    [block] = _evidence_blocks(ADR.read_text())
    assert block == pretty(redefined(tmp_path / "data"))


def test_the_two_examples_show_what_they_say(tmp_path: Path) -> None:
    # What each is chosen to show, so a regenerated example that lost it is seen.
    one = resolved(tmp_path / "one")
    two = redefined(tmp_path / "two")
    for example, cause in ((one, "sample"), (two, "defined check")):
        assert example["definition"] is not None
        # The definition of the alert, whatever closed it.
        assert example["definition"]["definition"]["threshold"] == 0.9
        assert example["closed"] is not None
        assert example["closed"]["cause"] == cause
    [row] = [fact for fact in two["facts"] if fact["kind"] == "check_defined"]
    assert row["change"] is not None
    assert row["change"]["difference"] is not None
    assert [d["after"] for d in row["change"]["difference"]] == [0.8]


def test_the_docstring_shows_an_excerpt_of_the_fixture_and_points_to_the_adr() -> None:
    doc = evidence_module.__doc__
    assert doc is not None
    assert "docs/adr/0045" in doc
    whole = FIXTURE.read_text().splitlines()
    for example in _docstring_examples(doc):
        assert _is_excerpt(example, whole), "\n".join(example)


# --- the excerpt rule, on its own ----------------------------------------------------

WHOLE = ["{", '  "a": 1,', '  "b": {', '    "c": 2', "  },", '  "d": 3', "}"]


@pytest.mark.parametrize(
    "lines",
    [
        WHOLE,
        ['  "b": {', '    "c": 2', "  },"],
        ["{", '  "a": 1,', "  ...", '  "d": 3', "}"],
        ["{", ELISION, "}"],
    ],
)
def test_an_excerpt_is_slices_of_the_whole_in_order(lines: list[str]) -> None:
    assert _is_excerpt(lines, WHOLE)


@pytest.mark.parametrize(
    "lines",
    [
        ['  "a": 2,'],  # a value changed
        ['  "a": 1,', '  "d": 3'],  # lines left out without an elision
        ['  "d": 3', "...", '  "a": 1,'],  # out of order
        ["{", '"a": 1,'],  # indented otherwise
    ],
)
def test_what_is_not_an_excerpt(lines: list[str]) -> None:
    assert not _is_excerpt(lines, WHOLE)


def test_a_docstrings_examples_are_its_json_shaped_indented_runs() -> None:
    doc = "\n".join(
        [
            "Prose.",
            "",
            "    {",
            '      "a": 1',
            "    }",
            "",
            "    uv run python -m tests.evidence_examples",
            "",
            "    ...",
            '      "d": 3',
            "    }",
            "- a list item",
            "  still the item",
        ]
    )
    assert _docstring_examples(doc) == [
        ["{", '  "a": 1', "}"],
        ["...", '  "d": 3', "}"],
    ]
