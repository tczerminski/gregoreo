"""`query` follows the log live: whatever happens to a check while a reader follows, its pages
and answers are the ones of a reader that starts now and reads it all.

A fresh read is the oracle of the live one. It would not see a fault that both have, so each
story also says by hand what the pages hold in the end (tests/test_check_lives.py holds the
rest). The audit outlives the segments of the log: a definition whose record retention has
deleted is still told whole.
"""

import json
import shutil
import tempfile
from collections.abc import Callable
from contextlib import ExitStack
from pathlib import Path
from typing import Any, override

from hypothesis import HealthCheck, event, settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, precondition

from gregoreo import query
from gregoreo.query.application.live_shard import LiveShard, Position
from tests.board_tools import tree
from tests.check_lives import FORMS, Form, Shard, announced, check_of, forms, rows_of, why_opened
from tests.drawn_types import initialize, rule
from tests.hypothesis_profiles import examples
from tests.page_tools import apply_swaps, shown
from tests.readers import answer_of, caught_up, define, page_of, query_of, told_since


def _said(live: LiveShard) -> dict[str, str]:
    """Every page and answer that a check has a part in, by its path."""
    paths = ["/", "/api/shard", "/api/timeline", "/checks/hot", "/api/checks/hot"]
    for episode in answer_of(live, "/api/checks/hot")["episodes"]:
        where = f"alerts/hot/{episode['group_key']}/{episode['opened']['lsn']}"
        paths += [f"/{where}", f"/api/{where}"]
    return {path: page_of(live, path) for path in paths}


def _as_a_fresh_reader(live: LiveShard, data: Path) -> dict[str, str]:
    """What `live` says, which is what a reader that starts now says. A reader knows the newest
    sample once it has drawn a chart, so the fresh one is asked twice."""
    _said(caught_up(live))
    told = _said(caught_up(live))
    with query_of(data) as fresh:
        _said(caught_up(fresh))
        expected = _said(caught_up(fresh))
        assert told.keys() == expected.keys()
        for path, page in expected.items():
            # Line by line, so that a failure shows the elements that differ.
            assert told[path].split("><") == page.split("><"), path
    return told


@announced
def test_a_page_that_followed_each_change_is_the_page_of_a_fresh_read(
    tmp_path: Path, form: Form
) -> None:
    """Each fact arrives by itself, and the segments end, are compacted and are deleted under
    the reader."""
    shard = Shard(tmp_path / "data", form)
    first = shard.define("hot", 0.9)
    with query_of(shard.data) as live:
        assert "check defined" in _as_a_fresh_reader(live, shard.data)["/checks/hot"]
        steps: list[Callable[[], object]] = [
            lambda: shard.samples(0.1, 0.95),
            shard.roll,
            lambda: shard.define("hot", 0.8),
            lambda: shard.samples(0.85),
            shard.roll,
            shard.compact,
            lambda: shard.define("hot", 0.91),  # above the last sample: closed
            lambda: shard.define("hot", 0.8),  # and open again
            lambda: shard.remove("hot"),
            shard.roll,
            lambda: shard.samples(0.85),  # no check runs
            lambda: shard.define("hot", 0.8),
            shard.compact,
            shard.forget,  # with the first definition
            shard.forget,
            lambda: shard.samples(0.2, 0.96),
            lambda: shard.remove("hot"),
        ]
        for step in steps:
            step()
            # Of a host that never fires. A reader that starts now knows the newest sample from
            # the last two segments alone.
            shard.samples(0.1, host="b")
            _as_a_fresh_reader(live, shard.data)
        answer = answer_of(live, "/api/checks/hot")

    kinds = [row["kind"] for row in answer["facts"] if row["kind"] != "delivered"]
    assert kinds == [*["check_defined"] * 4, "check_removed", "check_defined", "check_removed"]
    assert (answer["section"], len(answer["periods"])) == ("removed", 2)
    causes = [
        (episode["opened"]["cause"], episode["closed"]["cause"])
        for episode in reversed(answer["episodes"])
    ]
    assert causes == [
        ("sample", "defined check"),
        ("defined check", "removed check"),
        ("defined check", "sample"),
        ("sample", "removed check"),
    ]
    # The log has lost the first definition. The audit has not.
    assert first not in [identity for identity, _, _ in shard.written()]
    assert answer["definitions"][first]["definition"]["threshold"] == 0.9
    assert answer["facts"][0]["identity"] == first


@forms
def test_an_open_page_becomes_the_reloaded_one_at_each_change(tmp_path: Path, form: Form) -> None:
    """Patched by the stream, step by step: the state of the check, its strip and its row."""
    shard = Shard(tmp_path / "data", form)
    shard.define("hot", 0.9)
    shard.samples(0.1, 0.95)
    states: list[list[str]] = []
    with query_of(shard.data) as live:
        page, at = page_of(caught_up(live), "/"), live.position
        for change in (
            lambda: shard.define("warm", 0.99),  # another check, and nothing fires
            lambda: shard.define("hot", 0.8),
            lambda: shard.define("hot", 0.97),
            lambda: shard.remove("hot"),
            lambda: shard.define("hot", 0.8),
        ):
            change()
            told = told_since(live, at)
            assert told.kind == "delta"
            # An open page of an alert knows by this that there is a newer fact of its check.
            changed = "warm" if states == [] else "hot"
            marked = [
                node.attrs["data-fact-check"] for node in tree(told.data).having("data-fact-check")
            ]
            assert set(marked) == {changed}
            page, at = apply_swaps(page, told.data), told.position
            assert shown(page) == shown(page_of(live, "/"))
            checks = answer_of(live, "/api/shard")["checks"]
            states.append([state for state, names in checks.items() if "hot" in names])
    assert states == [["live"]] * 3 + [["removed"], ["live"]]


def _defined(live: LiveShard, since: Position) -> list[tuple[str, Any, Any]]:
    """The definitions that the stream gives after `since`: the identity, the version before
    with the threshold before and after, or None, and whether the check is defined again. And
    the removals: the identity and `removed`."""
    told = []
    for line in told_since(live, since).data.splitlines():
        row = json.loads(line)
        if row["kind"] == "check_removed":
            told.append((row["identity"], "removed", None))
        elif row["kind"] == "check_defined":
            change = row["change"]
            if change is not None:
                assert (change["to"], change["note"]) == (row["identity"], None)
                [difference] = change["difference"]
                assert (difference["key"], difference["absent"]) == ("threshold", None)
                change = (change["from"], difference["before"], difference["after"])
            told.append((row["identity"], change, row["again"]))
    return told


@forms
def test_the_stream_says_what_each_definition_changed(tmp_path: Path, form: Form) -> None:
    """The rows of the stream are the rows of the pages. Several facts of one check may be in one
    event: each says what there was before it, not what there is at the end of the event. That
    a definition ends the version before it is no removal of the check, and no row."""
    shard = Shard(tmp_path / "data", form)
    first = shard.define("hot", 0.9)
    with query.open_live_shard(shard.data) as live:
        start = caught_up(live).position
        second = shard.define("hot", 0.8)
        changed = (second, (first, 0.9, 0.8), False)
        assert _defined(live, start) == [changed]
        since = live.position
        shard.remove("hot")
        shard.define("hot", 0.9)
        shard.define("hot", 0.8)
        after = [
            (second, "removed", None),
            (first, None, True),
            changed,
        ]
        assert _defined(live, since) == after
        # A client that comes back is told the same.
        assert _defined(live, start) == [changed, *after]


def test_the_stream_has_one_row_for_a_definition_written_twice(tmp_path: Path) -> None:
    data = tmp_path / "data"
    define(data, check_of("warm", 0.5))
    with query.open_live_shard(data) as live:
        since = caught_up(live).position
        hot = check_of("hot", 0.9)
        define(data, hot, hot)
        assert _defined(live, since) == [(hot.identity, None, False)]


def _version(identity: str) -> str:
    return identity.rpartition("@")[2]


class LivesMachine(RuleBasedStateMachine):
    """Two checks that are defined, defined otherwise and removed at random, and samples of two
    hosts, in a log of either form. A plain model says which rows each check has, when it
    lived, what opened and closed its alerts (a definition opens one, or lets one go on, only by
    hand), and why each open one was opened; a reader that
    follows says the same after each step, and in the end so does one that starts then."""

    @initialize(form=st.sampled_from(FORMS))
    def start(self, form: Form) -> None:
        self.root = Path(tempfile.mkdtemp(prefix="lives-machine-"))
        self.shard = Shard(self.root / "data", form)
        self.open = ExitStack()
        # Of each name: its rows, its lives as (from, to), each alert's opening and closing.
        self.rows: dict[str, list[str]] = {}
        self.lives: dict[str, list[list[Any]]] = {}
        self.alerts: dict[str, dict[str, list[list[str | None]]]] = {}
        # Of each check and host whose alert is open: why it was opened.
        self.why: dict[tuple[str, str], str] = {}
        self.known: dict[str, set[str]] = {}
        self.last: dict[str, float] = {}
        self.unrolled = False
        self.define("hot", 0.8)
        self.live = self.open.enter_context(query_of(self.shard.data))

    @override
    def teardown(self) -> None:
        if getattr(self, "root", None) is None:
            return
        try:
            if getattr(self, "live", None) is not None:
                with query_of(self.shard.data) as fresh:
                    self._agrees(caught_up(fresh))
                self.open.close()
        finally:
            shutil.rmtree(self.root)

    @rule(name=st.sampled_from(["hot", "warm"]), threshold=st.sampled_from([0.5, 0.8, 0.9]))
    def define(self, name: str, threshold: float) -> None:
        before = self.shard.thresholds.get(name)
        if before == threshold:
            return  # the same definition is no change
        was = self.shard.identity(name)
        identity = self.shard.define(name, threshold)
        self.unrolled = True
        said = f"check defined {name}@{_version(identity)[:4]}…"
        if before is not None:
            said += f"; threshold {before} → {threshold}"
            event("an edit")
        elif identity in self.known.setdefault(name, set()):
            said += "; defined again"
            event("defined again")
        self.known.setdefault(name, set()).add(identity)
        self.rows.setdefault(name, []).append(said)
        if was is None:
            self.lives.setdefault(name, []).append([self.shard.written(name)[-1][1], None])
        announces = self.shard.form == "by hand"
        for host, value in self.last.items():
            alerts = self.alerts.setdefault(name, {}).setdefault(host, [])
            firing = bool(alerts) and alerts[-1][1] is None
            if firing and (value <= threshold or not announces):
                alerts[-1][1] = "defined check"
                del self.why[name, host]
                event("closed by a definition")
            elif firing:
                event("open across a definition")
            elif value > threshold and announces:
                alerts.append(["defined check", None])
                self.why[name, host] = "check defined"
                event("opened by a definition")

    @rule(name=st.sampled_from(["hot", "warm"]))
    def remove(self, name: str) -> None:
        identity = self.shard.identity(name)
        if identity is None:
            return
        self.shard.remove(name)
        self.unrolled = True
        self.rows[name].append(f"check removed {name}@{_version(identity)[:4]}…")
        self.lives[name][-1][1] = "removed"
        for host, alerts in self.alerts.get(name, {}).items():
            if alerts and alerts[-1][1] is None:
                alerts[-1][1] = "removed check"
                del self.why[name, host]
                event("closed by a removal")

    @rule(host=st.sampled_from("ab"), value=st.sampled_from([0.1, 0.6, 0.85, 0.95]))
    def sample(self, host: str, value: float) -> None:
        self.shard.samples(value, host=host)
        self.unrolled = True
        self.last[host] = value
        for name, threshold in self.shard.thresholds.items():
            alerts = self.alerts.setdefault(name, {}).setdefault(host, [])
            firing = bool(alerts) and alerts[-1][1] is None
            if firing and value <= threshold:
                alerts[-1][1] = "sample"
                del self.why[name, host]
            elif not firing and value > threshold:
                alerts.append(["sample", None])
                self.why[name, host] = f"{value} > {threshold}"

    @rule(
        name=st.sampled_from(["hot", "warm"]),
        # 0.95 closes what fires at 0.95; None removes.
        change=st.sampled_from([0.5, 0.8, 0.9, 0.95, None]),
    )
    def change_what_fires(self, name: str, change: float | None) -> None:
        # The rare path made common: a change meets an open alert.
        if name not in self.shard.thresholds:
            self.define(name, 0.5)
        self.sample("a", 0.95)
        if change is None:
            self.remove(name)
        else:
            self.define(name, change)

    @precondition(lambda self: self.unrolled)
    @rule()
    def roll(self) -> None:
        self.shard.roll()
        for host, value in [*self.last.items()]:  # seen, by hand, by what is defined next
            self.sample(host, value)
        self.unrolled = bool(self.last)

    @invariant()
    def the_follower_agrees_with_the_model(self) -> None:
        if getattr(self, "live", None) is not None:
            self._agrees(caught_up(self.live))

    def _agrees(self, live: LiveShard) -> None:
        running = sorted(self.shard.thresholds)
        assert answer_of(live, "/api/shard")["checks"] == {
            "live": running,
            "quarantined": [],
            "removed": sorted(self.rows.keys() - set(running)),
        }
        assert why_opened(live) == self.why
        for name, rows in self.rows.items():
            answer = answer_of(live, f"/api/checks/{name}")
            audit = tree(page_of(live, f"/checks/{name}")).by_id("audit")
            assert [row for row in rows_of(audit) if not row.startswith("delivered")] == rows[::-1]
            assert answer["live_identity"] == self.shard.identity(name)
            ends = [row["lsn"] for row in answer["facts"] if row["kind"] == "check_removed"]
            lives = [(born, end and ends.pop(0)) for born, end in self.lives[name]]
            assert ends == []
            assert [(life["from"], life["to"]) for life in answer["periods"]] == lives
            told: dict[str, list[list[str | None]]] = {}
            for episode in sorted(answer["episodes"], key=lambda e: e["opened"]["lsn"]):
                closed = episode["closed"]
                told.setdefault(episode["group"]["host"], []).append(
                    [episode["opened"]["cause"], closed and closed["cause"]]
                )
            drawn = {host: alerts for host, alerts in self.alerts.get(name, {}).items() if alerts}
            assert told == drawn


LivesMachine.TestCase.settings = settings(
    max_examples=examples(60),
    stateful_step_count=15,
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow],
)
TestLives = LivesMachine.TestCase
