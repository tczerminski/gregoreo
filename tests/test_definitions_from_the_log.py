"""`query` and `explain` read a check's definition from the audit, and take no config.

The facts are given by hand, or written to disk by the log's own writer (`readers.define`)
as `ingest` writes them, and read with `gregoreo.query`'s own openers.
"""

import html
import json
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
from tests.audit_entries import (
    WEB,
    defined,
    firing,
    removed,
    running,
    version_of,
)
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
from tests.reported_kinds import OF_ONE_IDENTITY, ONE_IDENTITY
from tests.serving import WAIT
from tests.stores import open_disk_store
from tests.test_query_http import SseClient
from tests.test_query_main import Signals

KEY = group_key(WEB)


def folded(*entries: AuditEntry) -> Explorer:
    explorer = Explorer(GivenAudit(*entries))
    explorer.refresh()
    return explorer


# --- by the LSN of its fact, from the audit ------------------------------------------------------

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
    explorer = folded(defined(1, definition))
    assert explorer.view.checks()[identity.rpartition("@")[0]].live_identity == identity
    found: Any = explorer.definition(1)
    assert found == read
    # Every page prints them in this order, a check file's own.
    assert list(found) == list(read)


def test_each_definition_of_a_name_is_answered_by_its_own_lsn() -> None:
    eighty = CPU_READ | {"threshold": 80.0}
    explorer = folded(
        defined(1, CPU_90),
        defined(3, CPU_80, replaces=1),
    )
    assert explorer.definition(1) == CPU_READ
    assert explorer.definition(3) == eighty
    for other in (0, 2, 4, -1):
        assert explorer.definition(other) is None, other


def test_a_removed_check_keeps_its_definition_and_a_removal_is_none() -> None:
    name, _, version = CPU_90_IDENTITY.rpartition("@")
    explorer = folded(defined(1, CPU_90), removed(3, name, version))
    assert explorer.definition(1) == CPU_READ
    assert explorer.definition(3) is None


def test_a_check_that_went_and_came_back_is_answered_at_either_lsn() -> None:
    explorer = folded(defined(1, UP), removed(3, *UP_IDENTITY.split("@")), defined(4, UP))
    assert explorer.definition(1) == explorer.definition(4) == UP_READ


def test_two_definitions_of_one_identity_are_each_answered_at_its_own_lsn() -> None:
    first, second = OF_ONE_IDENTITY
    explorer = folded(defined(1, first), removed(3, *ONE_IDENTITY.split("@")), defined(4, second))
    found = [explorer.definition(lsn) for lsn in (1, 4)]
    assert [one and one["threshold"] for one in found] == [0.3, 0.6]


def test_a_removed_check_is_answered_and_runs_no_more() -> None:
    """Also when nothing was written between its two facts, as a crash after a definition
    leaves them if the next start's config has dropped the check."""
    explorer = folded(defined(1, UP), removed(2, *UP_IDENTITY.split("@")))
    assert explorer.definition(1) == UP_READ
    assert explorer.view.checks()["up"].section == "removed"
    assert explorer.view.checks()["up"].periods == ((1, 2),)


def test_a_definition_is_told_to_a_follower_and_is_no_fact_of_the_shard(tmp_path: Path) -> None:
    source = GivenAudit(running(1))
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
        assert (told.kind, told.position) == ("delta", live.position)
        [row] = map(json.loads, told.data.splitlines())
        assert (row["kind"], row["lsn"], row["identity"]) == ("check_defined", 5, UP_IDENTITY)
        assert live.timeline(None, 100)["facts"] == []


NOT_RECORDED = "definition not recorded: the audit holds none for {}"


def test_an_identity_with_no_definition_in_the_log_reads_not_recorded(tmp_path: Path) -> None:
    """Of two versions the log holds one: the other's page says so, by its identity."""
    source = GivenAudit(defined(1, CPU_80), firing(3, "cpu_high"))
    with open_series_cache(tmp_path) as cache:
        live = caught_up(LiveShard(Explorer(source), cache))
        lost = f"cpu_high@{version_of('cpu_high')}"
        note = NOT_RECORDED.format(lost)
        alert = f"alerts/cpu_high/{KEY}/3"
        assert answer_of(live, f"/api/{alert}")["definition"] is None
        [entry] = [
            entry
            for entry in answer_of(live, "/api/checks/cpu_high")["definitions"]
            if entry["identity"] == lost
        ]
        assert entry == {
            "identity": lost,
            "lsn": None,
            "definition": None,
            "source": None,
            "note": note,
        }
        for target in ("checks/cpu_high", alert):
            assert html.escape(note) in page_of(live, f"/{target}")


# --- the pages are the ones a config gave ----------------------------------------------


@pytest.fixture(scope="module")
def shard(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """The shard of tests/definition_pages.py, its definitions in its log."""
    data = tmp_path_factory.mktemp("pages") / "data"
    written(data)
    return data


@pytest.fixture(scope="module")
def rendered(shard: Path) -> dict[str, str]:
    with query_of(shard) as live:
        return bounded(lambda: pages(caught_up(live)))


HELD = {path.name for path in FIXTURE.iterdir()} - {"README.md"}


def test_every_page_kept_of_the_version_with_a_config_is_compared(
    rendered: dict[str, str],
) -> None:
    assert rendered.keys() | EXPLAINED.keys() >= HELD
    assert len(HELD) == 9, sorted(HELD)


@pytest.mark.parametrize("name", sorted(HELD - EXPLAINED.keys()))
def test_no_page_looks_different_from_the_one_a_config_gave(
    rendered: dict[str, str], name: str
) -> None:
    """Of the alerts that no definition closed."""
    assert rendered[name] == (FIXTURE / name).read_text()


# An alert opened under 0.9 and closed by the definition of 0.8, and the one opened under that.
CLOSED_BY_IT = "alert-hot-a.html"
OPENED_AFTER_IT = "alert-hot-a-after.html"


def _thresholds(page: str) -> list[list[tuple[str, float]]]:
    """Of the wide chart and the phone's: the title of each threshold line, and its length."""
    return [
        [
            (
                "".join(line.up().tagged("title")[0].children),
                float(line.attrs["x2"]) - float(line.attrs["x1"]),
            )
            for line in chart.tagged("line")
            if line.up().classes() == {"threshold"}
        ]
        for chart in tree(page).by_id("chart").walk()
        if chart.classes() & {"wide", "narrow"}
    ]


def test_each_alert_on_either_side_of_a_change_is_held_to_its_own_threshold(
    rendered: dict[str, str],
) -> None:
    """By hand: the alert before fired at T0 + 15 s, and `hot` is defined with 0.8 after the
    sample at T0 + 90 s; the one after fired at T0 + 105 s and resolved at T0 + 120 s."""
    for name, check in (
        (CLOSED_BY_IT, hot()),
        (OPENED_AFTER_IT, hot(0.8)),
    ):
        title = f"{check.identity}: threshold {check.threshold}"
        lines = _thresholds(rendered[name])
        assert len(lines) == 2, name
        for drawn in lines:
            [(said, length)] = drawn
            assert said == title, name
            assert length > 0, name
        [section] = tree(rendered[name]).having("id", "definitions")
        items = section.having("data-identity")
        assert [item.attrs["data-identity"] for item in items] == [check.identity], name


def test_a_resolving_diagram_is_drawn_by_the_rule_that_closed_the_alert(
    rendered: dict[str, str],
) -> None:
    """By hand, from the samples `written` gives and the closing in the audit's facts: LSN 2629,
    by the 0.2 at T0 + 120 s, under 0.8. The 0.85 before it is above that."""
    layouts = tree(rendered[OPENED_AFTER_IT]).having("data-edge", "resolve")
    assert len(layouts) == 2
    for svg in layouts:
        assert svg.attrs["data-check"] == "threshold 0.8"
        assert [
            tuple(
                column.attrs.get(f"data-{key}") for key in ("t", "value", "phase", "notify", "lsn")
            )
            for column in svg.having("data-value")
        ] == [
            ("1764000105000", "0.85", "FIRE", "●", "2140"),
            ("1764000120000", "0.2", "OK", "○", "2629"),
            ("1764000135000", "0.2", "OK", ".", None),
            ("1764000150000", "0.2", "OK", ".", None),
        ]


@pytest.mark.parametrize("name", sorted(HELD & EXPLAINED.keys()))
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
    """What fires next is shown with its threshold. Patched by the stream, the page is the one that a browser would load."""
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
        written(data, lambda: caught_up(followed))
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
                for entry in answer["definitions"]:
                    assert entry["note"] is None, (steps, entry)
                    seen += 1
    assert steps > 15
    assert seen > 40


def test_a_removed_check_is_still_shown_with_its_definition(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    data = tmp_path / "data"
    [lsn] = define(data, hot())
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
    with open_disk_store(data, [], Receipts(), lambda: WALL):
        pass
    recorded = {
        "identity": hot().identity,
        "lsn": lsn,
        "definition": hot().definition(),
        "source": "config",
        "note": None,
    }
    with query_of(data) as live:
        caught_up(live)
        answer = answer_of(live, "/api/checks/hot")
        assert (answer["section"], answer["live_identity"]) == ("removed", None)
        assert answer["definitions"] == [recorded]
        assert "&gt; 0.9 on temp, per host" in page_of(live, "/checks/hot")
    assert json.loads(explained(capsys, data, "hot", "--json"))["definitions"] == [recorded]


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
    first, second = define(data, CPU_90, UP)
    with open_explorer(data) as explorer:
        explorer.refresh()
        assert explorer.definition(first) == CPU_READ
        assert explorer.definition(second) == UP_READ
