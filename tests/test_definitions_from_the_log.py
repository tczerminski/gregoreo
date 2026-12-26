"""`query` and `explain` read a check's definition from the audit, and take no config.

The facts are given by hand, or written to disk by the log's own writer (`readers.define`)
as `ingest` writes them, and read with `gregoreo.query`'s own openers.
"""

import html
import json
import re
import signal
import socket
from pathlib import Path
from typing import Any

import pytest

from gregoreo.__main__ import main
from gregoreo.facts.domain import Labels
from gregoreo.facts.domain.audit import AuditEntry
from gregoreo.query import open_explorer, open_series_cache
from gregoreo.query.application.explorer import Explorer
from gregoreo.query.application.live_shard import LiveShard
from gregoreo.query.domain.episodes import group_key
from tests.audit_entries import WEB, config, defined, firing, removed
from tests.background import in_background
from tests.board_tools import tree
from tests.check_facts import (
    CPU_80,
    CPU_80_IDENTITY,
    CPU_90,
    CPU_90_IDENTITY,
    ESCAPED,
    ESCAPED_IDENTITY,
    EVERY_KEY,
    EVERY_KEY_IDENTITY,
    UP,
    UP_IDENTITY,
)
from tests.definition_pages import EXPLAINED, FIXTURE, pages, written
from tests.explain_store import WALL, A, B, Receipts, hot
from tests.ingest_process import line_said
from tests.page_tools import apply_swaps, shown
from tests.readers import (
    GivenAudit,
    answer_of,
    bounded,
    caught_up,
    define,
    explained,
    page_of,
    query_of,
    told_since,
)
from tests.serving import WAIT
from tests.stores import open_disk_store
from tests.test_query_http import SseClient
from tests.test_query_main import Signals

KEY = group_key(WEB)


def folded(*entries: AuditEntry) -> Explorer:
    explorer = Explorer(GivenAudit(*entries))
    explorer.refresh()
    return explorer


# --- by identity, from the audit ------------------------------------------------------

UP_READ: dict[str, Any] = {
    "type": "threshold",
    "semantics": 1,
    "name": "up",
    "matcher": {"__name__": "up"},
    "threshold": 0.5,
    "debounce": None,
    "resolve_debounce": None,
    "max_gap": None,
}
CPU_READ: dict[str, Any] = UP_READ | {
    "name": "cpu_high",
    "matcher": {"job": "api"},
    "threshold": 90.0,
    "debounce": {"ms": 10_000},
}
EVERY_KEY_READ = {
    "type": "threshold",
    "semantics": 1,
    "name": "cpu_high",
    "matcher": {"__name__": "cpu", "job": "api"},
    "threshold": -2.5e-07,
    "debounce": {"ms": 30_000},
    "resolve_debounce": {"samples": 3},
    "max_gap": 60_000,
    "independent_by": ["az", "cluster"],
}
ESCAPED_READ = UP_READ | {"name": "\u00e9\U0001f600", "matcher": {"job": '"\\\n\x00\x7f'}}


@pytest.mark.parametrize(
    ("definition", "identity", "read"),
    [
        (UP, UP_IDENTITY, UP_READ),
        (CPU_90, CPU_90_IDENTITY, CPU_READ),
        (CPU_80, CPU_80_IDENTITY, CPU_READ | {"threshold": 80.0}),
        (EVERY_KEY, EVERY_KEY_IDENTITY, EVERY_KEY_READ),
        (ESCAPED, ESCAPED_IDENTITY, ESCAPED_READ),
    ],
    ids=["up", "cpu_90", "cpu_80", "every_key", "escaped"],
)
def test_a_definition_is_answered_from_the_audit(
    definition: bytes, identity: str, read: dict[str, Any]
) -> None:
    explorer = folded(defined(1, definition), config(2, identity))
    found: Any = explorer.definition(identity)
    assert found == read
    # Every page prints them in this order, a check file's own.
    assert list(found) == list(read)


def test_each_version_of_a_name_is_answered_by_its_own_identity() -> None:
    eighty = CPU_READ | {"threshold": 80.0}
    explorer = folded(
        defined(1, CPU_90),
        config(2, CPU_90_IDENTITY),
        defined(3, CPU_80),
        config(4, CPU_80_IDENTITY),
    )
    assert explorer.definition(CPU_90_IDENTITY) == CPU_READ
    assert explorer.definition(CPU_80_IDENTITY) == eighty
    for other in ("cpu_high@0000000000000000", "cpu_high", UP_IDENTITY, ""):
        assert explorer.definition(other) is None, other


def test_a_removed_identity_keeps_its_definition() -> None:
    name, _, version = CPU_90_IDENTITY.rpartition("@")
    explorer = folded(
        defined(1, CPU_90), config(2, CPU_90_IDENTITY), config(3), removed(3, name, version)
    )
    assert explorer.definition(CPU_90_IDENTITY) == CPU_READ


def test_a_check_that_went_and_came_back_is_defined_twice_and_answered_once() -> None:
    explorer = folded(
        defined(1, UP), config(2, UP_IDENTITY), config(3), removed(3, *UP_IDENTITY.split("@"))
    )
    source = GivenAudit(defined(4, UP), config(5, UP_IDENTITY))
    again = Explorer(source)
    again.refresh()
    assert explorer.definition(UP_IDENTITY) == again.definition(UP_IDENTITY) == UP_READ


def test_a_definition_never_in_force_is_answered_and_lists_no_check() -> None:
    """A crash between a definition and its config leaves one, for good if the next config
    has dropped the check."""
    explorer = folded(defined(1, UP), config(2))
    assert explorer.definition(UP_IDENTITY) == UP_READ
    assert explorer.view.checks() == {}


def test_a_definition_moves_the_view_and_gives_no_row(tmp_path: Path) -> None:
    source = GivenAudit(config(1))
    explorer = Explorer(source)
    with open_series_cache(tmp_path) as cache:
        live = LiveShard(explorer, cache)
        live.tick()
        before = live.position
        source.add(defined(5, UP))
        live.tick()
        assert explorer.view.lsn == 5
        assert live.position > before
        told = live.changes_after(before)
        assert told is not None
        assert (told.kind, told.position, told.data) == ("delta", live.position, "")
        assert [row["lsn"] for row in live.timeline(None, 100)["facts"]] == [1]


NOT_RECORDED = "definition not recorded: the log holds none for {}"


def test_an_identity_with_no_definition_in_the_log_reads_not_recorded(tmp_path: Path) -> None:
    """Of two versions the log holds one: the other's page says so, by its identity."""
    source = GivenAudit(
        defined(1, CPU_80),
        config(2, "cpu_high@v1"),
        firing(3, "cpu_high", "v1"),
    )
    with open_series_cache(tmp_path) as cache:
        live = caught_up(LiveShard(Explorer(source), cache))
        note = NOT_RECORDED.format("cpu_high@v1")
        alert = f"alerts/cpu_high/{KEY}/3"
        for target in ("api/checks/cpu_high", f"api/{alert}"):
            assert answer_of(live, f"/{target}")["definitions"] == {
                "cpu_high@v1": {"definition": None, "source": None, "note": note}
            }
        for target in ("checks/cpu_high", alert):
            assert html.escape(note) in page_of(live, f"/{target}")


# --- the pages are the ones a config gave ----------------------------------------------


@pytest.fixture(scope="module")
def shard(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """The shard of tests/definition_pages.py, its definitions in its log."""
    data = tmp_path_factory.mktemp("pages") / "data"
    written(data, define)
    return data


@pytest.fixture(scope="module")
def rendered(shard: Path) -> dict[str, str]:
    with query_of(shard) as live:
        return bounded(lambda: pages(caught_up(live)))


def test_every_page_of_the_version_with_a_config_is_compared(rendered: dict[str, str]) -> None:
    held = {path.name for path in FIXTURE.iterdir()} - {"README.md"}
    assert held == rendered.keys() | EXPLAINED.keys()


@pytest.mark.parametrize(
    "name",
    sorted(
        path.name
        for path in FIXTURE.iterdir()
        if path.name != "README.md" and not path.name.startswith("explain-")
    ),
)
def test_no_page_looks_different_from_the_one_a_config_gave(
    rendered: dict[str, str], name: str
) -> None:
    found, stored = rendered[name], (FIXTURE / name).read_text()
    if name == EDITED_WHILE_OPEN:
        found, stored = (_versions_cut(_resolving_cut(page)[0]) for page in (found, stored))
    assert found == stored


# The one page that differs (the fixture's README): this alert was opened under 0.9 and closed
# under 0.8. cee81750 drew its resolving diagram by the 0.9 of the opening, and the change to
# 0.8 at the time of the opening.
EDITED_WHILE_OPEN = "alert-hot-a.html"


def _resolving_cut(page: str) -> tuple[str, str]:
    """The page without its resolving diagram, the last thing in its section; and the diagram."""
    start = page.rindex('<div class="column">', 0, page.index('id="marbles-resolve"'))
    end = page.index("</div></section>", start)
    return page[:start] + page[end:], page[start:end]


def _versions_cut(page: str) -> str:
    """The page without what is placed at a change: the chart's threshold lines, their labels,
    and the strip under the chart."""
    page, lines = re.subn(r'<g class="threshold(-label)?">.*?</g>', "", page, flags=re.DOTALL)
    assert lines == 8  # two versions, each a line and a label, in two layouts
    page, strips = re.subn(r'<section id="strip">.*?</section>', "", page, flags=re.DOTALL)
    assert strips == 1
    return page


def test_the_change_that_differs_is_at_the_last_sample_before_it(
    rendered: dict[str, str],
) -> None:
    """By hand: `written` starts with 0.8 after the sample at T0 + 90 s."""
    page = tree(rendered[EDITED_WHILE_OPEN])
    bands = [
        "".join(title.children).split(" · ", 1)[1]
        for band in page.by_id("strip").having("class", "band")
        for title in band.tagged("title")
    ]
    day = "2025-11-24T"
    assert (
        bands
        == [
            f"LSN 993 to 2156 · data clock, {day}16:00:15Z to {day}16:01:30Z",
            f"LSN 2156 to 2761 · data clock, {day}16:01:30Z to {day}16:02:00Z",
        ]
        * 2
    )
    for chart in (n for n in page.by_id("chart").walk() if n.classes() & {"wide", "narrow"}):
        first, second = (
            line for line in chart.tagged("line") if line.up().classes() == {"threshold"}
        )
        assert first.attrs["x2"] == second.attrs["x1"]
        # 75 s of 0.9, then 30 s of 0.8.
        wide = [float(n.attrs["x2"]) - float(n.attrs["x1"]) for n in (first, second)]
        assert wide[0] == pytest.approx(wide[1] * 2.5, abs=0.5)


def test_the_one_diagram_that_differs_is_drawn_by_the_rule_that_closed_the_alert(
    rendered: dict[str, str],
) -> None:
    """By hand, from the samples `written` gives and the closing in the audit's facts: LSN 2761,
    by the 0.2 at T0 + 120 s, under 0.8. The 0.85 before it is above that."""
    _, diagram = _resolving_cut(rendered[EDITED_WHILE_OPEN])
    layouts = tree(diagram).having("data-edge")
    assert [svg.attrs["data-edge"] for svg in layouts] == ["resolve", "resolve"]
    for svg in layouts:
        assert svg.attrs["data-check"] == "threshold 0.8"
        assert [
            tuple(
                column.attrs.get(f"data-{key}") for key in ("t", "value", "phase", "notify", "lsn")
            )
            for column in svg.having("data-value")
        ] == [
            ("1764000105000", "0.85", "FIRE", ".", None),
            ("1764000120000", "0.2", "OK", "○", "2761"),
            ("1764000135000", "0.2", "OK", ".", None),
            ("1764000150000", "0.2", "OK", ".", None),
        ]


@pytest.mark.parametrize("name", sorted(EXPLAINED))
def test_explain_says_what_it_said_with_a_config(
    capsys: pytest.CaptureFixture[str], shard: Path, name: str
) -> None:
    assert explained(capsys, shard, *EXPLAINED[name]) == (FIXTURE / name).read_text()


def test_an_alert_s_page_shows_the_recorded_definition_with_no_config(tmp_path: Path) -> None:
    data = tmp_path / "data"
    define(data, hot())
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        lsn = store.append(A, 1_000, 0.95)
    with query_of(data) as live:
        caught_up(live)
        page = page_of(live, f"/alerts/hot/{group_key(Labels.of({'host': 'a'}))}/{lsn}")
    [section] = [s for s in tree(page).walk() if s.attrs.get("id") == "definitions"]
    assert f"{hot().identity} · definition from the config" in page
    assert '"threshold": 0.9' in section.text()
    assert "0.95 &gt; 0.9" in page
    assert "not recorded" not in page


# --- through time ----------------------------------------------------------------------


def test_a_definition_folded_while_a_page_is_open(tmp_path: Path) -> None:
    """The page stays as it was but for its LSN, and what fires next is shown with its
    threshold. Patched by the stream, the page is the one that a browser would load."""
    data = tmp_path / "data"
    define(data, hot())
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
    with query_of(data) as live:
        caught_up(live)
        page, at = page_of(live, "/"), live.position

        [lsn] = define(data, hot(0.8))
        told = told_since(live, at)
        assert told.kind == "delta"
        page, at = apply_swaps(page, told.data), told.position
        assert shown(page) == shown(page_of(live, "/"))
        assert live.timeline(None, 100)["facts"] == []
        assert answer_of(live, "/api/shard")["lsn"] == lsn

        with open_disk_store(data, [hot(0.8)], Receipts(), lambda: WALL) as store:
            store.append(B, 1_000, 0.85)
        told = told_since(live, at)
        assert told.kind == "delta"
        page = apply_swaps(page, told.data)
        assert shown(page) == shown(page_of(live, "/"))
        assert "0.85 &gt; 0.8" in page


def test_the_command_streams_the_threshold_of_a_definition_it_read_while_it_ran(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    """`gregoreo query` itself, started on a shard with no check in it."""
    data, signals = tmp_path / "data", Signals()
    with open_disk_store(data, [], Receipts(), lambda: WALL):
        pass
    serving_it = in_background(
        main, ["query", "--data", str(data), "--port", "0"], on_signal=signals
    )
    assert signals.installed.wait(WAIT)
    url = line_said(lambda: capsys.readouterr().err).removeprefix("gregoreo listening on ")
    client = SseClient("http://" + url.strip())
    try:
        while client.event()["event"] != "reader":
            pass
        define(data, hot())
        with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
            store.append(A, 1_000, 0.95)
        # A poller that hangs sends keep-alives for ever.
        while "0.95" not in (told := bounded(client.event))["data"]:
            assert told["event"] in ("delta", "reader")
        assert told["event"] == "delta"
        assert "0.95 &gt; 0.9" in told["data"]
    finally:
        client.socket.shutdown(
            socket.SHUT_RDWR
        )  # a read still waiting ends, and lets go of the file
        client.close()
        signals.handlers[signal.SIGTERM](signal.SIGTERM, None)
        assert serving_it.result(WAIT) == 0


def test_a_restarted_query_answers_as_the_one_that_followed(tmp_path: Path) -> None:
    """One follows the shard from before its first record; the other reads the audit from its
    start, once all of it is there."""
    data = tmp_path / "data"
    data.mkdir()
    with query_of(data) as followed, query_of(data) as restarted:

        def define_and_tick(where: Path, check: Any) -> None:
            caught_up(followed)
            define(where, check)
            caught_up(followed)

        written(data, define_and_tick)
        before = bounded(lambda: pages(caught_up(followed)))
        after = bounded(lambda: pages(caught_up(restarted)))
        # What a browser is sent that has seen nothing: the one that saw every write can still
        # send it the change.
        del before["reset.html"], after["reset.html"]
        assert before == after


def test_a_query_that_is_behind_never_lacks_a_definition(shard: Path) -> None:
    """Read a write at a time: a definition is before what names it, so none is ever missed."""
    steps = seen = 0
    with query_of(shard, writes_per_poll=1) as live:
        behind = True
        while behind:
            behind = live.tick()
            steps += 1
            for name in ("hot", "minute", "slow"):
                if (answer := live.check(name)) is None:
                    continue
                assert answer["definitions"]
                for identity, entry in answer["definitions"].items():
                    assert entry["note"] is None, (steps, identity)
                    seen += 1
    assert steps > 15
    assert seen > 40


def test_a_removed_check_is_still_shown_with_its_definition(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    data = tmp_path / "data"
    define(data, hot())
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
    with open_disk_store(data, [], Receipts(), lambda: WALL):
        pass
    recorded = {"definition": hot().definition(), "source": "config", "note": None}
    with query_of(data) as live:
        caught_up(live)
        answer = answer_of(live, "/api/checks/hot")
        assert (answer["section"], answer["live_identity"]) == ("dead", None)
        assert answer["definitions"] == {hot().identity: recorded}
        assert "&gt; 0.9 on temp, per host" in page_of(live, "/checks/hot")
    assert json.loads(explained(capsys, data, "hot", "--json"))["definitions"] == {
        hot().identity: recorded
    }


@pytest.mark.parametrize("command", [["query"], ["explain", "hot"]], ids=["query", "explain"])
def test_query_and_explain_take_no_config(
    capsys: pytest.CaptureFixture[str], tmp_path: Path, command: list[str]
) -> None:
    given = [*command, "--data", str(tmp_path)]
    with pytest.raises(SystemExit) as exited:
        # One that took it would serve: it is stopped at once.
        main([*given, "--config", str(tmp_path)], on_signal=lambda n, stop: stop(n, None))
    assert exited.value.code == 2
    assert "unrecognized arguments: --config" in capsys.readouterr().err
    with pytest.raises(SystemExit) as exited:
        main([*command, "--help"])
    assert exited.value.code == 0
    assert "--config" not in capsys.readouterr().out
    assert list(tmp_path.iterdir()) == []


def test_an_explorer_reads_the_definitions_on_disk(tmp_path: Path) -> None:
    data = tmp_path / "data"
    define(data, CPU_90, UP)
    with open_explorer(data) as explorer:
        explorer.refresh()
        assert explorer.definition(CPU_90_IDENTITY) == CPU_READ
        assert explorer.definition(UP_IDENTITY) == UP_READ
