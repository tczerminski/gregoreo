"""One word per state: every state word, badge and colour on the explorer's
pages (status, check, alert, timeline) is a domain term, spelled as the
domain spells it, on one of three axes, with one colour per value.

The axes and their values, read from the domain, never from the pages'
tables:

- series phase: `SeriesPhase`'s values (ok, pending, firing, resolving);
- alert and episode: an alert is `Alert.State` ok or firing (ADR 0028: never
  pending); an open episode shows its alert's state, a closed one `closed`
  and its cause;
- check: the `ShardView` sections (live, quarantined, removed).

A closed episode's cause is what the fact sentences show in brackets ("firing → ok
(dropped series)"), so a cause reads the same on a badge and in a fact: `closed_by`
`sample` reads `sample`, `drop` reads `dropped series`, `defined` reads `defined check`
(the check goes on under another version) and `removed` reads `removed check`. Not
"recovered", which the glossary already uses for a store's recovery.

No page says "config": which checks run is told by facts, their definitions and
removals. "dead" was a word for a check that no config ran; a check is removed.

"frozen" and "resolved" were the pages' own words, in no enum and no
glossary entry: an alert of a quarantined check is `firing` with a
`quarantined` marker; a closed episode is `closed` with its cause.

The marble diagram keeps the docs' marble notation for its phase codes
(`OK`, `PEND`, `FIRE`, `RESOLV`; ADR 0043, shared with gregoreo/facts/docs/checks.md,
whose diagrams run as tests), and only there: every word in it meant for a
reader (its edge labels, its columns' titles, its tooltips) is the domain
word, and it carries a legend (`[data-legend]`, one `[data-code]` entry
per code it uses) that maps each code to its domain word, so the codes are
explained, not a second vocabulary. A legend entry's code is the one
place a code is shown.

The pages are served by `query`'s own handler from two real stores: the
status board's (tests/board_store.py: a quarantine, debounces, closings by
samples) and `closings` here (an episode closed by each `closed_by` value,
and a removed check).
"""

import ast
import json
import math
import re
from pathlib import Path
from typing import Any, get_args

import pytest

from gregoreo.facts.domain.checks import SeriesPhase
from gregoreo.facts.domain.checks.base import Alert, Notification
from gregoreo.facts.domain.checks.check import Check
from gregoreo.query.adapters.http.static_files import DIRECTORY
from gregoreo.query.application.live_shard import LiveShard
from gregoreo.query.application.page_parts import alert_href, check_href
from gregoreo.query.domain.episodes import ClosedBy
from tests.board_tools import Node, badges, css_blocks, one, tree
from tests.explain_store import WALL, A, B, NanBuggy, Receipts, hot, shard_config, warm
from tests.marble import PHASE_WORDS as MARBLE_PHASES
from tests.page_tools import answered
from tests.readers import open_live_shard
from tests.stores import open_disk_store
from tests.test_status_board import Board, board, under_quarantine  # noqa: F401  (the board's module fixture)

ROOT = Path(__file__).resolve().parent.parent
GLOSSARY = ROOT / "docs" / "glossary.md"
CSS = DIRECTORY / "shard.css"
C = {"__name__": "temp", "host": "c"}

PHASES = frozenset(p.value for p in SeriesPhase)
ALERT_STATES = frozenset(s.value for s in Alert.State)
"""ADR 0028: an alert is ok or firing, never pending."""
EPISODE_CLOSED = "closed"
CHECK_STATES = frozenset(get_args(Check.State.__value__))
"""The check's own states: the marker beside a check's name says one."""
ALLOWED = PHASES | ALERT_STATES | {EPISODE_CLOSED} | CHECK_STATES
"""Every value a badge, a state class or a strip segment may carry."""

CAUSE_WORDS = {
    "sample": "sample",
    "drop": "dropped series",
    "defined": "defined check",
    "removed": "removed check",
}
"""A closed episode's cause word, by its `closed_by` (module docstring)."""

UPPER = re.compile(r"\b(OK|FIRING|PENDING|RESOLVING)\b")
"""A domain state spelled in capitals: the `.upper()` the pages wrote."""
PAGE_ONLY = re.compile(r"\b(frozen|resolved)\b", re.IGNORECASE)
"""The two words the pages made up, in any case and in any place: text,
titles, classes, `data-*` names and values."""
OF_A_CONFIG = re.compile(
    r"\b[Dd]ead\b(?![- ]code)|\b(?:config_applied|series_dropped|ConfigApplied)\b"
    r"|\b[Cc]onfig (?:applied|change|changed|dropped)|\b[Nn]o config\b"
)
"""What a page said of its checks when a config was what it knew them by."""
QUERY = ROOT / "gregoreo" / "query"
DOCS = (
    GLOSSARY,
    ROOT / "docs" / "features.md",
    ROOT / "docs" / "event-storming.md",
    QUERY / "README.md",
    *sorted((QUERY / "docs").glob("*.md")),
)
"""The documents whose words are those of the pages."""
SAID_ATTRIBUTES = ("title", "aria-label", "alt", "data-decision")
"""Attributes a reader reads: tooltips, accessible names, and a chart
marker's decision, which the chart's readout shows (static/chart.js)."""


def assert_closings_cover_the_domain() -> None:
    assert set(CAUSE_WORDS) == set(get_args(ClosedBy.__value__))


# The pages.


def _get(live: LiveShard, path: str) -> str:
    reply = answered(live, "GET", path)
    assert reply.status == 200, (path, reply.status)
    return reply.body.decode()


def _caught_up(live: LiveShard) -> None:
    for _ in range(10_000):
        live.tick()
        if live.shard()["reader"]["caught_up"]:
            return
    raise AssertionError("the reader never caught up")


class Closings:
    """A shard with an episode closed by each `closed_by` value, an open one,
    and a removed check: its pages and its JSON answers by path, and each
    episode's `closed_by`."""

    def __init__(self, live: LiveShard) -> None:
        self.by_path: dict[str, str] = {"/": _get(live, "/")}
        self.answers: dict[str, str] = {
            path: _get(live, path) for path in ("/api/shard", "/api/timeline")
        }
        self.closed_by: dict[str, str | None] = {}
        """Each episode's alert page path: its `closed_by` (None while open)."""
        for name in ("hot", "warm"):
            self.by_path[check_href(name)] = _get(live, check_href(name))
            self.answers[check_href(name)] = _get(live, f"/api{check_href(name)}")
            episodes, _, _ = live.snapshot(lambda view: list(view.episodes(name)))  # noqa: B023 (called at once)
            for e in episodes:
                href = alert_href(name, e.group_key, e.opening_lsn)
                self.by_path[href] = _get(live, href)
                self.answers[href] = _get(live, f"/api{href}")
                self.closed_by[href] = e.closed_by
        for html in list(self.by_path.values()):
            for a in tree(html).tagged("a"):
                target = a.attrs.get("href", "").replace("&amp;", "&").partition("#")[0]
                if target.startswith("/timeline?") and target not in self.by_path:
                    self.by_path[target] = _get(live, target)


@pytest.fixture(scope="module")
def closings(tmp_path_factory: pytest.TempPathFactory) -> Closings:
    """hot and warm on hosts a, b and c: a's episodes closed by a drop, b's by
    a sample, c's open. Then hot is defined with a threshold over c's last value,
    which closes c's, and fires on b, which its removal closes; warm's stays open."""
    data = tmp_path_factory.mktemp("closings") / "data"
    with open_disk_store(data, [hot(), warm()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        store.drop_series({"host": "a"}, "retired")
        store.append(B, 2_000, 0.95)
        store.append(B, 3_000, 0.1)
        store.append(C, 4_000, 0.95)
    with open_disk_store(data, [hot(0.99), warm()], Receipts(), lambda: WALL) as store:
        store.append(B, 5_000, 0.995)
        store.append(B, 6_000, 0.995)
    with open_disk_store(data, [warm()], Receipts(), lambda: WALL):
        pass
    with open_live_shard(data, shard_config(hot(), hot(0.99), warm())) as live:
        _caught_up(live)
        found = Closings(live)
    assert set(found.closed_by.values()) == {*CAUSE_WORDS, None}, found.closed_by
    return found


def every_page(board: Board, closings: Closings) -> dict[str, str]:  # noqa: F811
    pages = {f"board {path}": html for path, html in board.by_path.items()}
    pages |= {f"closings {path}": html for path, html in closings.by_path.items()}
    assert any("/timeline?" in path for path in pages), "no timeline page among the pages"
    return pages


# What a reader reads.


CODES = {code: phase.value for phase, code in MARBLE_PHASES.items()}
"""The marble notation's phase codes (tests/marble.py, the docs' engine), by
code: each one's domain word, `SeriesPhase`'s value."""


def legend_code(node: Node) -> str | None:
    """The code a marble legend's entry (`[data-code]`) explains, if `node`
    is in one."""
    for at in (node, *node.ancestors()):
        if "data-code" in at.attrs:
            return at.attrs["data-code"]
    return None


def said(root: Node) -> list[tuple[str, str]]:
    """Everything a reader reads on a page: each text (an SVG `<title>`, a
    tooltip, included) and each read attribute, with where it stands. In a
    marble legend's entry, its code is taken out: the one place a code is
    shown."""
    out = []
    for node in root.walk():
        if node.tag in ("script", "style"):
            continue
        code = legend_code(node)
        for child in node.children:
            if isinstance(child, str) and child.strip():
                text = child if code is None else re.sub(rf"\b{re.escape(code)}\b", "", child)
                out.append((f"<{node.tag} {node.attrs}>", text))
        out.extend(
            (f"<{node.tag}> {name}", node.attrs[name])
            for name in SAID_ATTRIBUTES
            if name in node.attrs
        )
    return out


# 1. One spelling.


def test_no_page_spells_a_state_in_capitals(board: Board, closings: Closings) -> None:  # noqa: F811
    """Every state word a reader reads (text, SVG titles, tooltips, fact
    sentences, strip labels, a chart marker's decision) is lowercase, as
    the domain's enums spell it."""
    found = []
    for path, html in every_page(board, closings).items():
        for where, text in said(tree(html)):
            if UPPER.search(text):
                found.append((path, where[:80], text[:120]))
    assert found == [], found[:10]


def test_a_transition_sentence_spells_its_states_as_the_domain_does(board: Board) -> None:  # noqa: F811
    """A transition fact reads `from → to (cause)` with the evidence's own
    values (`ok → firing (sample)`) in an alert page's episode timeline (the
    shard timeline lists no transitions: they are per episode), and a chart
    marker's decision says the same."""
    sentences = 0
    for alert in board.alerts:
        page = tree(alert["html"])
        text = page.by_id("episode-timeline").text()
        markers = [n.attrs["data-decision"] for n in page.having("data-decision")]
        for fact in alert["evidence"]["facts"]:
            if fact["kind"] != "transition":
                continue
            assert {fact["from"], fact["to"]} <= ALERT_STATES, fact
            want = f"{fact['from']} → {fact['to']} ({fact['cause']})"
            assert want in text, (alert["check"], want)
            sentences += 1
        said_ = [m for m in markers if not any(m.startswith(f"{a} → ") for a in ALERT_STATES)]
        assert markers, said_[:3]
        assert said_ == [], said_[:3]
    assert sentences >= 10, sentences


def test_a_strip_before_its_opening_says_its_state_in_lowercase(board: Board) -> None:  # noqa: F811
    """The episode strip's lead-in segment, before the opening's LSN, reads
    `ok before LSN …`: the state the alert was in, spelled as the domain
    spells it."""
    seen = 0
    for alert in board.alerts:
        lsn = alert["evidence"]["opened"]["lsn"]
        strip = tree(alert["html"]).by_id("strip")
        for title in strip.tagged("title"):
            text = "".join(c for c in title.children if isinstance(c, str))
            if f"before LSN {lsn}" in text:
                assert text.startswith(f"ok before LSN {lsn}"), text
                seen += 1
    assert seen, "no strip has a segment before its opening"


def marbles(board: Board) -> list[tuple[str, Node]]:  # noqa: F811
    found = [
        (f"{alert['check']} {alert['evidence']['opened']['lsn']}", figure)
        for alert in board.alerts
        for figure in tree(alert["html"]).tagged("figure")
        if "marble" in figure.classes()
    ]
    assert len(found) >= 20, len(found)
    return found


def test_a_marble_columns_title_says_its_phase_in_the_domains_word(board: Board) -> None:  # noqa: F811
    """A column's tooltip names its phase as `SeriesPhase` spells it
    (`· ok ·`, `· pending ·`), not by its notation code (`OK`, `PEND`), which
    only its `data-phase` seam and the legend carry."""
    seen = set()
    for where, figure in marbles(board):
        for column in figure.having("data-phase"):
            word = CODES[column.attrs["data-phase"]]
            [title] = [n for n in column.children if isinstance(n, Node) and n.tag == "title"]
            parts = [p.strip() for p in "".join(title.children).split("·")]
            assert word in parts, (where, column.attrs["data-phase"], parts)
            assert not set(parts) & set(CODES), (where, parts)
            seen.add(word)
    assert {"ok", "pending", "firing"} <= seen, seen


def test_a_marble_diagram_explains_each_code_it_uses_in_a_legend(board: Board) -> None:  # noqa: F811
    """Each diagram's legend has one entry per phase code its columns use,
    saying the code and its domain word."""
    for where, figure in marbles(board):
        used = {c.attrs["data-phase"] for c in figure.having("data-phase")}
        legend = one(figure.having("data-legend"), f"legends of {where}")
        entries = {e.attrs["data-code"]: e for e in legend.having("data-code")}
        assert used <= set(entries), (where, used, sorted(entries))
        for code, entry in entries.items():
            words = re.findall(r"[A-Za-z]+", entry.text())
            assert code in words, (where, code, entry.text())
            assert CODES[code] in words, (where, code, entry.text())


# 2. No page-only words.


def test_frozen_and_resolved_appear_nowhere_on_any_page(board: Board, closings: Closings) -> None:  # noqa: F811
    """Neither word, in any case, as a word, a `data-badge` value, a class,
    a `data-*` name or a title, on any page, nor in a selector of the
    stylesheet the pages link."""
    found: list[tuple[str, str]] = []
    for path, html in every_page(board, closings).items():
        found.extend(
            (path, html[max(0, m.start() - 60) : m.end() + 20]) for m in PAGE_ONLY.finditer(html)
        )
    assert found == [], found[:10]
    selectors = [head[-1] for head, _ in css_blocks(CSS.read_text())]
    assert [s for s in selectors if PAGE_ONLY.search(s)] == []


def test_no_page_and_no_answer_tells_of_a_check_by_a_config(
    board: Board,  # noqa: F811
    closings: Closings,
) -> None:
    """A check is defined and removed. Neither the word "dead" nor a config is in any page, in
    any place of it, nor in a JSON answer, nor in a selector of the stylesheet, nor in the
    documents that explain the pages."""
    told = every_page(board, closings)
    told |= {f"answer of {path}": answer for path, answer in closings.answers.items()}
    told |= {
        f"answer of the board's {name}": json.dumps(answer)
        for name, (answer, _) in board.checks.items()
    }
    told |= {
        f"evidence {number}": json.dumps(alert["evidence"])
        for number, alert in enumerate(board.alerts)
    }
    told |= {str(path.relative_to(ROOT)): path.read_text() for path in DOCS}
    told["shard.css"] = "\n".join(head[-1] for head, _ in css_blocks(CSS.read_text()))
    found = [
        (path, text[max(0, m.start() - 60) : m.end() + 20])
        for path, text in told.items()
        for m in OF_A_CONFIG.finditer(text)
    ]
    assert found == [], (len(found), found[:10])


def test_the_evidence_and_the_glossary_say_quarantined_never_frozen(board: Board) -> None:  # noqa: F811
    """The evidence answer's derived claim is `quarantined_since` (it was
    `frozen_since`), and the glossary, which defines every word an answer
    shows, never says frozen. Python's `frozen=True` (an immutable
    dataclass) is no state, and stays."""
    for alert in board.alerts:
        said = json.dumps(alert["evidence"])
        assert "frozen" not in said.lower(), (alert["check"], said[:200])
        assert "quarantined_since" in alert["evidence"], sorted(alert["evidence"])
    glossary = re.sub(r"frozen=True", "", GLOSSARY.read_text())
    found = [m.start() for m in PAGE_ONLY.finditer(glossary) if m[1].lower() == "frozen"]
    assert found == [], [glossary[max(0, i - 40) : i + 20] for i in found[:5]]


GLOSSARY_CAPITALS = re.compile(r"\b(OK|PENDING|FIRING|RESOLVING|FIRED|RESOLVED|PEND|FIRE|RESOLV)\b")
"""A state or an edge spelled in capitals, in prose."""
RESOLVED_USED = re.compile(r'(?<!")\bresolved\b(?!")')
""""resolved" used as a state word; quoted, it is a word named, not used."""


def test_the_glossary_spells_a_state_as_the_domain_does() -> None:
    """The glossary defines the words the pages show, so its prose spells a
    state as they do: lowercase (`ok → firing`), never `OK → FIRING`, and
    a closed episode is closed, never "resolved". A code span keeps its
    capitals (an edge's member name, `FIRED`; a marble code, `PEND`), and so
    do the marble notation's own entries, which describe the diagrams'
    notation (ADR 0043)."""
    found: list[str] = []
    for paragraph in GLOSSARY.read_text().split("\n\n"):
        term = re.match(r"\*\*(.+?)\*\*", paragraph.strip(), re.DOTALL)
        if term and "marble" in term[1].lower():
            continue
        prose = re.sub(r"`[^`]*`", "", paragraph)
        for pattern in (GLOSSARY_CAPITALS, RESOLVED_USED):
            found.extend(
                prose[max(0, m.start() - 40) : m.end() + 20].replace("\n", " ")
                for m in pattern.finditer(prose)
            )
    assert found == [], found


def identifier_words(name: str) -> list[str]:
    """A name's words: cut at underscores and at a lowercase-to-capital step
    (`quarantined_alerts`, `QuarantinedSince`)."""
    return [
        w.lower()
        for part in name.split("_")
        for w in re.findall(r"[A-Z]?[a-z0-9]+|[A-Z]+(?![a-z])", part)
    ]


def test_no_name_in_the_code_says_frozen() -> None:
    """The one-language rule covers code names: a quarantine's alerts are
    quarantined in every identifier under gregoreo/ (functions, classes,
    arguments, variables, attributes, keyword names). The one exception is
    no name of ours: `frozen=True`, a dataclass' keyword argument."""
    found: list[str] = []
    for path in sorted((ROOT / "gregoreo").rglob("*.py")):
        for node in ast.walk(ast.parse(path.read_text(), str(path))):
            names = []
            if isinstance(node, ast.Name):
                names = [node.id]
            elif isinstance(node, ast.Attribute):
                names = [node.attr]
            elif isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
                names = [node.name]
            elif isinstance(node, ast.arg):
                names = [node.arg]
            elif isinstance(node, ast.alias):
                names = [node.name.rpartition(".")[2], node.asname or ""]
            elif isinstance(node, ast.keyword) and node.arg != "frozen":
                names = [node.arg or ""]
            if not names:
                continue
            # Every kind above has a line: an expression, a statement, an
            # argument, an import's alias or a keyword argument.
            assert isinstance(node, ast.expr | ast.stmt | ast.arg | ast.alias | ast.keyword)
            found.extend(
                f"{path.relative_to(ROOT)}:{node.lineno}: {name}"
                for name in names
                if "frozen" in identifier_words(name)
            )
    assert found == [], found


def test_no_notification_is_named_check_removed() -> None:
    """The notification that closes a check's alerts is a check closing
    (`CheckClosing`): a redefined check raises one for its old version, and
    nothing is removed there. `CheckRemoved` would say a check was taken
    away, which is a fact's name (past tense), not a notification's."""
    names = {kind.__name__ for kind in get_args(Notification.__value__)}
    assert "CheckRemoved" not in names, names
    assert "CheckClosing" in names, names


QUARANTINE_ICON = "circle-pause"
"""A quarantine's symbol: a check taken out of dispatch, paused. Not a
snowflake, the "frozen" metaphor the pages no longer use."""
SPRITE = DIRECTORY / "icons.svg"


def symbols(node: Node) -> list[str]:
    """The sprite symbols the `<use>`s under `node` draw."""
    return [u.attrs.get("href", "").rpartition("#")[2] for u in node.tagged("use")]


def test_a_quarantine_is_drawn_paused_never_frozen(board: Board) -> None:  # noqa: F811
    """The quarantined badge, the quarantine banner's line and a quarantine
    fact's icon (in a facts list, `svg.i.st-quarantined`) draw
    `circle-pause`; no page draws a snowflake."""
    seen = {"badge": 0, "banner": 0, "fact": 0}
    for path, html in board.by_path.items():
        page = tree(html)
        assert "snowflake" not in symbols(page), path
        for badge in page.having("data-badge", "quarantined"):
            assert symbols(badge) == [QUARANTINE_ICON], (path, symbols(badge))
            seen["badge"] += 1
        for banner in page.having("data-problem", "check_quarantined"):
            what = one([n for n in banner.walk() if "what" in n.classes()], "banner lines")
            assert symbols(what) == [QUARANTINE_ICON], (path, symbols(what))
            seen["banner"] += 1
        for icon in page.tagged("svg"):
            if "st-quarantined" in icon.classes():
                assert symbols(icon) == [QUARANTINE_ICON], (path, symbols(icon))
                seen["fact"] += 1
    assert all(seen.values()), seen


def test_the_sprite_holds_circle_pause_and_no_snowflake() -> None:
    """The symbol is vendored as the others are: a symbol of the sprite (a
    subset of lucide-static's, only the symbols the pages use), whose sha256
    and licence static_files.VENDORED pins (tests/test_status_board.py holds
    the file to them)."""
    sprite = SPRITE.read_text()
    assert f'<symbol id="{QUARANTINE_ICON}"' in sprite
    assert '<symbol id="snowflake"' not in sprite  # only the symbols the pages use


def quarantined_episodes(board: Board) -> list[Board.Alert]:  # noqa: F811
    held = [
        a
        for a in board.alerts
        if a["evidence"]["closed"] is None and under_quarantine(a["evidence"])
    ]
    assert len(held) == 4, len(held)  # nanny's on a, b, the script label and the long label
    return held


def cell(row: Node, name: str) -> Node:
    """The cell of `row` whose class is `name`."""
    return one([n for n in row.walk() if name in n.classes()], f"{name} cells")


def test_a_quarantined_checks_alert_is_firing_its_marker_beside_the_checks_name(
    board: Board,  # noqa: F811
) -> None:
    """Quarantine is the check's state (the check axis), never the alert's:
    an alert is ok or firing. So the quarantined marker stands beside the
    check's name, never in a place that says the alert's state. On the
    status page (its open-alert row) the state cell is `firing` alone and
    the name cell holds the marker (in the state cell, `firing
    quarantined` ran past the cell's 8em at 720 and 1440 px); on its
    alert page the h1 and the status card say `firing` alone and the
    marker stands in the check's crumb; on its check's page its episode's
    item says `firing` alone, the check's own badge in the page's h1
    saying `quarantined`."""
    status = tree(board.status_html)
    rows = status.by_id("open-alerts").having("data-sent")
    _, check_html = board.checks["nanny"]
    check_page = tree(check_html)
    items = check_page.by_id("episodes").having("data-episode")
    h1 = one(check_page.tagged("h1"), "h1")
    assert [b.attrs["data-badge"] for b in badges(h1)] == ["quarantined"]
    for alert in quarantined_episodes(board):
        e = alert["evidence"]
        href = alert_href("nanny", e["group_key"], e["opened"]["lsn"])
        [row] = [r for r in rows if any(a.attrs.get("href") == href for a in r.tagged("a"))]
        assert row.attrs["data-state"] == "firing", row.attrs
        assert [b.attrs["data-badge"] for b in badges(cell(row, "state"))] == ["firing"]
        assert cell(row, "state").text() == "firing"
        assert [b.attrs["data-badge"] for b in badges(cell(row, "name"))] == ["quarantined"]
        page = tree(alert["html"])
        h1 = one(page.tagged("h1"), "h1")
        assert [b.attrs["data-badge"] for b in badges(h1)] == ["firing"]
        [status_card] = page.having("data-card", "status")
        assert [b.attrs["data-badge"] for b in badges(status_card)] == ["firing"]
        [crumb] = [
            li
            for li in page.tagged("li")
            if any(a.attrs.get("href") == check_href("nanny") for a in li.tagged("a"))
        ]
        assert [b.attrs["data-badge"] for b in badges(crumb)] == ["quarantined"]
        [item] = [i for i in items if i.attrs["data-episode"] == str(e["opened"]["lsn"])]
        assert [b.attrs["data-badge"] for b in badges(item)] == ["firing"]
    # The check itself is on the check axis: quarantined.
    [row] = status.by_id("checks").having("data-check", "nanny")
    assert row.attrs["data-state"] == "quarantined"
    assert badges(row)[0].attrs["data-badge"] == "quarantined"


def check_crumb(page: Node, name: str) -> Node:
    """An alert page's crumb of its check: the `li` linking to its page."""
    return one(
        [
            li
            for li in page.tagged("li")
            if any(a.attrs.get("href") == check_href(name) for a in li.tagged("a"))
        ],
        "crumbs of the check",
    )


def test_an_ended_quarantines_crumb_carries_no_marker(tmp_path: Path) -> None:
    """A quarantine holds an episode until the episode closes
    (`quarantined_since`'s `until`). nanny fires on a, then raises on a NaN
    (quarantined); a config without nanny closes the episode (`removed`),
    the quarantine's `until`. Its alert page shows no `quarantined` beside
    the check's crumb: the marker says a quarantine holding the episode
    now, and none does."""
    data = tmp_path / "data"
    with open_disk_store(data, [NanBuggy(), warm()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        store.append(A, 2_000, math.nan)  # nanny raises: quarantined
    with open_disk_store(data, [warm()], Receipts(), lambda: WALL):
        pass  # a config without nanny closes its episode
    with open_live_shard(data, shard_config(warm())) as live:
        _caught_up(live)
        [episode], _, _ = live.snapshot(lambda view: list(view.episodes("nanny")))
        assert episode.closed_by == "removed", episode.closed_by
        evidence = live.alert("nanny", episode.group_key, episode.opening_lsn)
        assert evidence is not None
        html = _get(live, alert_href("nanny", episode.group_key, episode.opening_lsn))
    held = evidence["quarantined_since"]
    assert held is not None, held
    assert held["until"] is not None, held
    assert badges(check_crumb(tree(html), "nanny")) == []


def closed_badge(node: Node) -> Node:
    return one([b for b in badges(node) if b.attrs["data-badge"] == EPISODE_CLOSED], "closed")


@pytest.mark.parametrize("closed_by", sorted(CAUSE_WORDS))
def test_a_closed_episode_shows_closed_and_its_cause(closings: Closings, closed_by: str) -> None:
    """Its alert page's h1 and its item on its check's page: one `closed`
    badge whose words, on screen and in its title, are `closed · <cause>`;
    no state badge beside it."""
    assert_closings_cover_the_domain()
    hrefs = [h for h, c in closings.closed_by.items() if c == closed_by]
    assert hrefs, closed_by
    want = f"closed · {CAUSE_WORDS[closed_by]}"
    for href in hrefs:
        page = tree(closings.by_path[href])
        h1 = one(page.tagged("h1"), "h1")
        assert [b.attrs["data-badge"] for b in badges(h1)] == [EPISODE_CLOSED], href
        badge = closed_badge(h1)
        assert badge.text() == want, (href, badge.text())
        assert badge.attrs.get("title") == want, (href, badge.attrs)
        check = href.split("/")[2]
        opened = href.rsplit("/", 1)[1]
        items = tree(closings.by_path[check_href(check)]).by_id("episodes")
        [item] = [i for i in items.having("data-episode") if i.attrs["data-episode"] == opened]
        assert closed_badge(item).text() == want, (href, item.text())


def test_an_open_episode_beside_closed_ones_shows_its_alerts_state(closings: Closings) -> None:
    hrefs = [h for h, c in closings.closed_by.items() if c is None]
    assert len(hrefs) == 2  # warm's, on b and on c
    for href in hrefs:
        h1 = one(tree(closings.by_path[href]).tagged("h1"), "h1")
        assert [b.attrs["data-badge"] for b in badges(h1)] == ["firing"]


# 3. A closed map.


def state_values(root: Node) -> list[tuple[str, str]]:
    """Every state a page carries as a seam: `data-badge` and `data-state`
    values, `st-*` classes, and strip segments' `s-*` classes."""
    out: list[tuple[str, str]] = []
    for node in root.walk():
        out.extend(
            (name, node.attrs[name]) for name in ("data-badge", "data-state") if name in node.attrs
        )
        for c in node.classes():
            if c.startswith("st-"):
                out.append(("st-", c[3:]))
            if c.startswith("s-") and "seg" in node.classes():
                out.append(("s-", c[2:]))
    return out


def test_every_state_on_every_page_is_a_value_of_one_axis(board: Board, closings: Closings) -> None:  # noqa: F811
    seen = set()
    stray = []
    for path, html in every_page(board, closings).items():
        for seam, value in state_values(tree(html)):
            seen.add(value)
            if value not in ALLOWED:
                stray.append((path, seam, value))
    assert stray == [], sorted(set((s, v) for _, s, v in stray))
    assert {"ok", "firing", "closed", "quarantined", "removed"} <= seen, seen


def test_each_seam_says_a_state_of_its_own_axis(board: Board, closings: Closings) -> None:  # noqa: F811
    """The union above let a word of one axis stand where another's belongs:
    a series row said `quarantined`, its check's state. Each seam takes its
    words from its own axis: a series row (its `data-state` and its state
    cell's badge) from `SeriesPhase`; an alert's state (an alert page's h1
    and status card, an episode's item, an open alert's row and state cell)
    from `Alert.State`, or `closed`; the marker beside a check's name (an
    open alert's name cell, an alert page's crumb of its check) from
    `Check.State`."""
    axes = {"series": PHASES, "alert": ALERT_STATES | {EPISODE_CLOSED}, "marker": CHECK_STATES}
    seen: dict[str, set[str]] = {seam: set() for seam in axes}
    stray: list[tuple[str, str, str]] = []

    def take(path: str, seam: str, values: list[str]) -> None:
        seen[seam] |= set(values)
        stray.extend((path, seam, v) for v in values if v not in axes[seam])

    def said(node: Node) -> list[str]:
        return [b.attrs["data-badge"] for b in badges(node)]

    for path, html in every_page(board, closings).items():
        page = tree(html)
        url = path.partition(" ")[2]
        for row in page.having("data-group"):
            if row.tag == "li" and "row" in row.classes():
                take(path, "series", [row.attrs["data-state"], *said(cell(row, "state"))])
        for item in page.having("data-episode"):
            take(path, "alert", said(item))
        if url.startswith("/alerts/"):
            take(path, "alert", said(one(page.tagged("h1"), "h1")))
            for card in page.having("data-card", "status"):
                take(path, "alert", said(card))
            take(path, "marker", said(check_crumb(page, url.split("/")[2])))
        if url == "/":
            for row in page.by_id("open-alerts").having("data-sent"):
                take(path, "alert", [row.attrs["data-state"], *said(cell(row, "state"))])
                take(path, "marker", said(cell(row, "name")))
    assert stray == [], sorted(set((s, v) for _, s, v in stray))
    assert {"ok", "firing"} <= seen["series"], seen
    assert {"firing", "closed"} <= seen["alert"], seen
    assert "quarantined" in seen["marker"], seen


def glossary_terms() -> list[set[str]]:
    """The code spans (`` `name` ``) of each glossary entry's bold term
    (`**term.**`): the exact code names an entry defines."""
    out = []
    for paragraph in GLOSSARY.read_text().split("\n\n"):
        found = re.match(r"\*\*(.+?)\*\*", paragraph.strip(), re.DOTALL)
        if found:
            out.append(set(re.findall(r"`([^`]+)`", found[1])))
    assert len(out) > 100, len(out)
    return out


@pytest.mark.parametrize("value", sorted(ALLOWED))
def test_every_state_value_has_its_glossary_entry(value: str | Any) -> None:
    """A word shown is a term: some entry's bold term names it with its
    exact code spelling, as a code span (`` `quarantined` ``). A term that
    merely contains the word does not count: `all_firing` is an operator,
    `store.owed` the notifications owed, a closed segment a file."""
    assert any(value in spans for spans in glossary_terms()), value


# 4. The colour rule.


def css_rules() -> list[tuple[str, str]]:
    css = CSS.read_text()
    return [
        (selector.strip(), body)
        for head, body in css_blocks(css)
        if not any(h.startswith("@") for h in head[:-1])
        for selector in head[-1].split(",")
    ]


def tokens() -> dict[str, str]:
    """The stylesheet's palette: `:root`'s custom properties, by name."""
    [(_, body)] = [(s, b) for s, b in css_rules() if s == ":root"]
    return {k: v.lower() for k, v in re.findall(r"--([\w-]+)\s*:\s*(#[0-9a-fA-F]{6})", body)}


def declared(selector: str, prop: str) -> str | None:
    """The value of `prop` in the rule for exactly `selector` (the last one)."""
    found = None
    for s, body in css_rules():
        if s == selector:
            for name, value in re.findall(r"([\w-]+)\s*:\s*([^;]+)", body):
                if name == prop:
                    found = value.strip()
    return found


def var_names(value: str | None) -> list[str]:
    return re.findall(r"var\(--([\w-]+)\)", value or "")


SOLID = {"ok": "green", "firing": "red", "quarantined": "yellow"}
"""A settled state's fill, by the palette's name: ok green, firing red, a
quarantine yellow (the palette's quarantine-only colour)."""
HATCHED = {"pending": "red", "resolving": "green"}
"""A transitional phase: hatched in its destination's hue (pending on its way
to firing, resolving on its way to ok)."""
SEMANTIC = ("green", "red", "yellow", "problem")


def test_a_settled_states_badge_is_filled_in_its_colour() -> None:
    for state, colour in SOLID.items():
        background = declared(f".badge.st-{state}", "background")
        assert background is not None, state
        assert var_names(background) == [colour], (state, background)
        assert "gradient" not in background, (state, background)


def test_a_transitional_phases_badge_is_hatched_in_its_destinations_hue() -> None:
    for state, colour in HATCHED.items():
        background = declared(f".badge.st-{state}", "background")
        assert background is not None, state
        assert "repeating-linear-gradient" in background, state
        assert colour in var_names(background), (state, background)
        assert not set(var_names(background)) & (set(SEMANTIC) - {colour}), background


def test_a_closed_episodes_badge_is_a_muted_outline() -> None:
    background = declared(".badge.st-closed", "background")
    assert background in ("none", "transparent"), background
    border = declared(".badge.st-closed", "border")
    assert var_names(border) == ["muted"], border
    assert var_names(declared(".badge.st-closed", "color")) == ["muted"]


def test_a_removed_badge_is_muted() -> None:
    assert var_names(declared(".badge.st-removed", "color")) == ["muted"]
    background = declared(".badge.st-removed", "background")
    assert not set(var_names(background)) & set(SEMANTIC), background


def test_yellow_means_a_quarantine_only() -> None:
    """Every rule in yellow is about a quarantine."""
    for selector, body in css_rules():
        if "var(--yellow)" in body:
            assert "quarantin" in selector, selector


def test_each_state_has_one_colour_across_its_rules() -> None:
    """Every rule for a state's class (its badge, its glyph `.g.st-*`) uses at
    most one state hue, and it is the state's."""
    expected = {**SOLID, **HATCHED}
    for state in sorted(ALLOWED):
        hues = set()
        for selector, body in css_rules():
            if re.search(rf"\.st-{state}\b", selector):
                hues |= set(var_names(body)) & set(SEMANTIC)
        if state in expected:
            assert hues == {expected[state]}, (state, hues)
        else:
            assert hues == set(), (state, hues)


def segment_fills(root: Node) -> list[tuple[str, str]]:
    """(state, fill) of every strip segment: its `s-*` class and its rect's fill."""
    out: list[tuple[str, str]] = []
    for g in root.tagged("g"):
        if "seg" in g.classes():
            [state] = [c[2:] for c in g.classes() if c.startswith("s-")]
            out.extend((state, rect.attrs["fill"].lower()) for rect in g.tagged("rect"))
    return out


def test_strip_segments_and_hatches_are_drawn_in_the_stylesheets_colours(
    board: Board,  # noqa: F811
    closings: Closings,
) -> None:
    """A segment of a settled state is filled with its palette colour (the
    stylesheet's token), a transitional one with its hatch, whose stripes
    are its destination's hue; removed segments in a neutral."""
    palette = tokens()
    want = {state: palette[colour] for state, colour in SOLID.items()}
    want |= {state: f"url(#hatch-{state})" for state in HATCHED}
    semantic = {palette[c] for c in SEMANTIC}
    seen = set()
    for path, html in every_page(board, closings).items():
        page = tree(html)
        for state, fill in segment_fills(page):
            seen.add(state)
            if state in want:
                assert fill == want[state], (path, state, fill)
            else:
                assert state == "removed", (path, state)
                assert fill not in semantic, (path, state, fill)
                assert not fill.startswith("url("), (path, state, fill)
        for pattern in page.tagged("pattern"):
            name = pattern.attrs["id"]
            if name.removeprefix("hatch-") in HATCHED:
                stripes = {r.attrs["fill"].lower() for r in pattern.tagged("rect")}
                hue = palette[HATCHED[name.removeprefix("hatch-")]]
                assert hue in stripes, (name, stripes)
                assert not (stripes - {hue}) & semantic, (name, stripes)
                seen.add(name)
    assert {"ok", "firing", "quarantined", "removed", "hatch-pending", "hatch-resolving"} <= seen, (
        seen
    )


def test_the_fact_that_listed_every_check_is_named_in_history_alone() -> None:
    """A check is defined and removed by a fact of its own (docs/adr/0086). The name of the
    fact that listed them all is history, which the ADRs and the measurements of the time
    tell: nothing else says it, in any spelling the code, the log or an answer had for it.
    The scrapers' config is another fact."""
    ended = re.compile(r"\b(?:ConfigApplied|ConfigEntry|CONFIG_APPLIED|config_applied)\b")
    files = [
        path
        for top in ("gregoreo", "tests", "bench", "docs")
        for path in (ROOT / top).rglob("*")
        if path.suffix in {".py", ".md", ".js", ".css", ".html", ".json", ".toml"}
        # What was decided, and what was measured, when there was such a fact.
        and not path.is_relative_to(ROOT / "docs" / "adr")
        and not path.is_relative_to(ROOT / "docs" / "bench")
        and not path.is_relative_to(ROOT / "bench" / "results")
        and not {".tools", "node_modules"} & set(path.parts)
        and path != Path(__file__)
    ]
    files += [ROOT / name for name in ("README.md", "AGENTS.md", "vulture_whitelist.py")]
    assert len(files) > 500  # the whole of it was read
    found = [
        f"{path.relative_to(ROOT)}: {found[0]}"
        for path in files
        for found in ended.finditer(path.read_text(errors="replace"))
    ]
    assert found == []
