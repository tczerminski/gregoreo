"""Every ```marble block in docs/ and gregoreo/*/docs/ is run against the real check.

A diagram in the docs is a claim about the code. Written by hand it drifts
the first time the code changes; run by a test it can't. So this collects
every fenced block with the language `marble` and verifies it (tests/marble.py):
the rows it claims are what a real `ThresholdCheck` does, and its columns are
aligned. A failure names the file and the line of the row that is wrong.

Why a collector over the whole docs tree, and not a list of files: a new
diagram anywhere (an ADR, the gotchas) is run without anyone remembering to
register it. And a test that no block is found at all, so the collector
cannot go quietly blind (a renamed folder, a changed fence).
"""

import re
from pathlib import Path

import pytest

from tests.marble import verify

ROOT = Path(__file__).resolve().parent.parent
DOCS = ROOT / "docs"
DOC_ROOTS = [DOCS, *sorted(ROOT.glob("gregoreo/*/docs"))]
CHECKS_MD = ROOT / "gregoreo" / "facts" / "docs" / "checks.md"
_OPEN = re.compile(r"^ {0,3}```marble\s*$")
_CLOSE = re.compile(r"^ {0,3}```\s*$")


def blocks(path: Path) -> list[tuple[int, str]]:
    """The marble blocks of a Markdown file: (line of the first row, text)."""
    found: list[tuple[int, str]] = []
    lines = path.read_text(encoding="utf-8").splitlines()
    i = 0
    while i < len(lines):
        if _OPEN.match(lines[i]):
            start = i + 1
            end = start
            while end < len(lines) and not _CLOSE.match(lines[end]):
                end += 1
            assert end < len(lines), f"{path}:{i + 1}: a ```marble block that never closes"
            found.append((start + 1, "\n".join(lines[start:end]) + "\n"))
            i = end
        i += 1
    return found


DIAGRAMS = [
    pytest.param(path, line, text, id=f"{path.relative_to(root)}:{line}")
    for root in DOC_ROOTS
    for path in sorted(root.rglob("*.md"))
    for line, text in blocks(path)
]


@pytest.mark.parametrize(("path", "line", "text"), DIAGRAMS)
def test_the_diagram_is_what_the_check_does(path: Path, line: int, text: str) -> None:
    verify(text, origin=str(path.relative_to(ROOT)), first_line=line)


def test_the_threshold_check_is_drawn_in_docs_checks_md() -> None:
    # Seven diagrams, one per rule of the phase machine (gregoreo/facts/docs/checks.md).
    assert len(blocks(CHECKS_MD)) >= 7


def test_the_collector_finds_blocks_and_their_first_row(tmp_path: Path) -> None:
    doc = tmp_path / "a.md"
    doc.write_text("text\n\n```marble\ncheck: x\nvalue: 1\n```\n\n```\nnot one\n```\n")
    assert blocks(doc) == [(4, "check: x\nvalue: 1\n")]


def test_the_collector_refuses_a_block_that_never_closes(tmp_path: Path) -> None:
    doc = tmp_path / "a.md"
    doc.write_text("```marble\ncheck: x\n")
    with pytest.raises(AssertionError, match="a.md:1: a ```marble block that never closes"):
        blocks(doc)
