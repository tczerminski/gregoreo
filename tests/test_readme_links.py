"""Every relative link in README.md, docs/*.md and docs/adr/*.md resolves.

The README is the project's front page and links into docs/ for every
detail it leaves out, so a link that points nowhere is a broken promise to
the reader. The ADRs link to each other and into the code as much. This
checks, for README.md, every docs/*.md and every ADR:

- markdown links and images, `[text](target)` and `![alt](target)`, and
  reference definitions, `[label]: target`;
- HTML `<img src>`, `<source srcset>` and `<a href>`;

that the target file or directory exists, and that a `#fragment` pointing
into a markdown file names one of its headings. http(s) and mailto links
are skipped: checking them needs the network, and their breakage is not
this repository's to fix.

Headings are slugged as GitHub does: lowercase, markdown link syntax reduced
to its text, every character but letters, digits, spaces, `-` and `_`
dropped, spaces turned into `-`, and a repeated slug numbered `-1`, `-2`.
Options were a markdown library (a dev dependency for one regex's work) or
a link checker in CI only (a broken link found after the push, not in
`uv run pytest`); standard library regexes, here, keep it in the gate.
Code (fenced blocks and inline spans) is left out: a path quoted in code is
an example, not a link. A span may wrap onto the next line, as in a long
signature, so spans are removed per paragraph, not per line: per line, a
wrapped span's two halves would each look like an unclosed backtick, and
the brackets inside it like a link.
"""

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
DOCUMENTS = [
    ROOT / "README.md",
    *sorted((ROOT / "docs").glob("*.md")),
    *sorted((ROOT / "docs" / "adr").glob("*.md")),
    *sorted(ROOT.glob("gregoreo/*/README.md")),
    *sorted(ROOT.glob("gregoreo/*/docs/*.md")),
]

_FENCE = re.compile(r"^ {0,3}(```|~~~)")
# A span's content may hold a newline (a span that wraps), never a blank line,
# since the paragraph it is searched in has none.
_INLINE_CODE = re.compile(r"(`+)(?:(?!\1)[\s\S])+?\1")
# [text](target) and ![alt](target); the target ends at whitespace (a title
# may follow) or at the closing parenthesis. <target> is the bracketed form.
_MD_LINK = re.compile(r"!?\[(?:[^\[\]]|\[[^\]]*\])*\]\(\s*(<[^>]+>|[^)\s]+)(?:\s+[^)]*)?\)")
_REF_DEF = re.compile(r"^ {0,3}\[[^\]]+\]:\s*(<[^>]+>|\S+)")
_HTML_ATTR = re.compile(r"""\b(src|href|srcset)\s*=\s*["']([^"']+)["']""")
_HEADING = re.compile(r"^ {0,3}#{1,6}\s+(.*?)\s*#*\s*$")
_LINK_TEXT = re.compile(r"!?\[([^\]]*)\]\([^)]*\)")


def _prose_lines(text: str, *, keep_code_spans: bool = False) -> list[str]:
    """The lines outside fenced code blocks, inline code spans removed.

    Headings keep their code spans' text (`keep_code_spans`): GitHub slugs
    "`serve` is now `ingest`" as "serve-is-now-ingest", backticks dropped.
    """
    lines: list[str] = []
    paragraph: list[str] = []

    def flush() -> None:
        joined = "\n".join(paragraph)
        lines.extend((joined if keep_code_spans else _INLINE_CODE.sub("", joined)).split("\n"))
        paragraph.clear()

    fenced = False
    for line in text.splitlines():
        if _FENCE.match(line):
            flush()
            fenced = not fenced
        elif fenced:
            continue
        elif line.strip():
            paragraph.append(line)
        else:
            flush()
    flush()
    return [line for line in lines if line]


def slug(heading: str) -> str:
    """GitHub's anchor for a heading's text, before any `-N` suffix."""
    text = _LINK_TEXT.sub(r"\1", heading).strip().lower()
    text = "".join(ch for ch in text if ch.isalnum() or ch in " -_")
    return text.replace(" ", "-")


def anchors(path: Path) -> set[str]:
    """Every heading anchor in a markdown file, duplicates numbered."""
    seen: dict[str, int] = {}
    result = set()
    for line in _prose_lines(path.read_text(encoding="utf-8"), keep_code_spans=True):
        match = _HEADING.match(line)
        if match is None:
            continue
        base = slug(match.group(1))
        count = seen.get(base, 0)
        seen[base] = count + 1
        result.add(base if count == 0 else f"{base}-{count}")
    return result


def targets(path: Path) -> list[str]:
    """Every link target in a markdown file, in order."""
    found = []
    for line in _prose_lines(path.read_text(encoding="utf-8")):
        found += [m.group(1).strip("<>") for m in _MD_LINK.finditer(line)]
        found += [m.group(1).strip("<>") for m in _REF_DEF.finditer(line)]
        for attribute, value in _HTML_ATTR.findall(line):
            if attribute == "srcset":
                found += [part.split()[0] for part in value.split(",") if part.strip()]
            else:
                found.append(value)
    return found


def broken(path: Path) -> list[str]:
    """The targets in `path` that don't resolve, each with the reason."""
    problems = []
    for target in targets(path):
        if re.match(r"(?i)(https?:|mailto:)", target):
            continue
        file_part, _, fragment = target.partition("#")
        resolved = (path.parent / file_part).resolve() if file_part else path
        if not resolved.exists():
            problems.append(f"{target}: no such file")
        elif fragment and resolved.suffix == ".md" and fragment not in anchors(resolved):
            problems.append(f"{target}: no heading #{fragment} in {resolved.name}")
    return problems


@pytest.mark.parametrize("document", DOCUMENTS, ids=lambda p: str(p.relative_to(ROOT)))
def test_every_relative_link_resolves(document: Path) -> None:
    assert broken(document) == []


def test_the_readme_has_links_to_check() -> None:
    # A regex that silently matched nothing would pass every document.
    readme = targets(ROOT / "README.md")
    assert "docs/features.md" in readme
    assert any(target.startswith("docs/assets/") for target in readme)


@pytest.mark.parametrize(
    ("heading", "expected"),
    [
        ("Quick start", "quick-start"),
        ("Why write-path alerting?", "why-write-path-alerting"),
        ("`verify`: the full check a start skips", "verify-the-full-check-a-start-skips"),
        ("Scraping clusters", "scraping-clusters"),
        ("[ADR 0040](adr/0040.md) and .col", "adr-0040-and-col"),
        ("snake_case and kebab-case", "snake_case-and-kebab-case"),
    ],
)
def test_slugs_follow_githubs_rules(heading: str, expected: str) -> None:
    assert slug(heading) == expected


def test_the_features_page_describes_scraping_clusters_under_their_name() -> None:
    found = anchors(ROOT / "docs/features.md")
    assert "scraping-clusters" in found
    assert "ha-pairs-of-scrapers" not in found


def test_a_code_span_that_wraps_hides_its_brackets_and_keeps_the_links_after_it(
    tmp_path: Path,
) -> None:
    page = tmp_path / "page.md"
    page.write_text(
        "**`f(a) ->\n  list[tuple[int]]`**: `(x, y)` then [gone](nope.md)\n",
        encoding="utf-8",
    )
    assert targets(page) == ["nope.md"]


def test_a_missing_file_and_a_missing_heading_are_reported(tmp_path: Path) -> None:
    (tmp_path / "other.md").write_text("# Title\n\n## Title\n\n## `code` here\n", encoding="utf-8")
    page = tmp_path / "page.md"
    page.write_text(
        "[ok](other.md#title-1) [ok](other.md#code-here) [gone](nope.md) [bad](other.md#nothing)\n"
        '<img src="missing.svg"> [web](https://example.com/x) [self](#here)\n'
        "\n## Here\n\n```\n[in code](ignored.md)\n```\n",
        encoding="utf-8",
    )
    assert broken(page) == [
        "nope.md: no such file",
        "other.md#nothing: no heading #nothing in other.md",
        "missing.svg: no such file",
    ]
