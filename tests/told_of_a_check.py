"""What a reader is told of a check and of its alerts, everywhere it is told, and a store to tell of.

An alert has one definition, and five places name it: `explain`, the answer, the alert's page, its
chart and diagram, and the board. `Told` asks each, so that no test forgets one.
"""

import io
import json
import re
from collections.abc import Sequence
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from typing import Any

from gregoreo.__main__ import main
from gregoreo.facts.domain.checks import Check, check_of
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from gregoreo.query.application.live_shard import LiveShard
from tests.board_tools import Node, charts, tree
from tests.bundling import change, end_of
from tests.check_facts import AT
from tests.explain_store import Receipts
from tests.readers import answer_of, caught_up, page_of
from tests.stores import compact_inline, open_disk_store

type Row = dict[str, Any]


def _one[T](found: Sequence[T]) -> T:
    [one] = found
    return one


def _compared(text: str) -> float:
    """What a value is compared with: 0.3 in `0.4 > 0.3`."""
    found = re.search(r"> (\S+)$", text)
    assert found is not None, text
    return float(found[1])


def _entry(lsn: int, definition: bytes) -> Row:
    return {"lsn": lsn, "definition": json.loads(definition), "note": None}


def threshold_of(definition: bytes) -> float:
    threshold: float = json.loads(definition)["threshold"]
    return threshold


def explained(data: Path, *argv: str) -> str:
    """What the command prints. No fixture of a test: a state machine has none."""
    out, err = io.StringIO(), io.StringIO()
    with redirect_stdout(out), redirect_stderr(err):
        assert main(["explain", *argv, "--data", str(data)]) == 0
    assert err.getvalue() == ""
    return out.getvalue()


class Told:
    """All that a reader of `data` is told of the check `name`: by the pages, the answers and
    `explain`."""

    def __init__(self, live: LiveShard, data: Path, name: str) -> None:
        self.live, self.data, self.name = caught_up(live), data, name
        self.answer = answer_of(self.live, f"/api/checks/{name}")
        assert json.loads(explained(data, name, "--json")) == self.answer

    def alerts(self) -> list[Row]:
        """The answer about each alert, the oldest first."""
        found = []
        for episode in reversed(self.answer["episodes"]):
            where = f"{self.name}/{episode['group_key']}/{episode['opened']['lsn']}"
            found.append(answer_of(self.live, f"/api/alerts/{where}"))
        return found

    def is_judged_by(
        self, alert: Row, lsn: int, definition: bytes, *, drawn: bool | None = True
    ) -> None:
        """Whatever names a definition of this alert names the one at `lsn`. `drawn`: whether the
        log still has the samples that its diagram is of; None: either."""
        assert "definitions" not in alert
        assert alert["definition"] == _entry(lsn, definition)
        threshold = threshold_of(definition)
        key, opened = alert["group_key"], alert["opened"]["lsn"]

        # `explain`, its JSON and its text.
        where = (self.name, "--group", key, "--opened", str(opened))
        assert json.loads(explained(self.data, *where, "--json")) == alert
        lines = explained(self.data, *where).splitlines()
        [shown] = lines[lines.index("definition") + 1 : lines.index("facts")]
        assert json.loads(shown[shown.index("{") :]) == json.loads(definition)
        under = [line for line in lines if line.strip().startswith("under ")]
        assert under
        for line in under:
            assert f'"threshold": {threshold}' in line

        # The alert's page: why it opened, the definition, the chart and the diagram.
        page = tree(page_of(self.live, f"/alerts/{self.name}/{key}/{opened}"))
        why = _one(page.having("data-card", "why")).having("class", "v")
        assert _compared(_one(why).text()) == threshold
        section = page.by_id("definitions")
        assert json.loads(_one(section.tagged("pre")).text()) == json.loads(definition)
        drawn_on = charts(page)
        assert drawn_on
        for chart in drawn_on:
            title = _one(_one(chart.having("class", "threshold")).tagged("title"))
            assert "".join(title.children) == f"{alert['identity']}: threshold {threshold}"
        # The wide diagram and the phone's, which may leave out more of the samples.
        diagrams = page.by_id("marbles").having("data-edge", "open")
        assert drawn is None or drawn == bool(diagrams)
        for diagram in diagrams:
            assert diagram.attrs["data-check"].split(", ")[0] == f"threshold {threshold}"

    def board(self) -> dict[int, float]:
        """By its opening, the threshold that the row of each open alert says."""
        alerts = answer_of(self.live, "/api/shard")["open_alerts"]
        rows = tree(page_of(self.live, "/")).by_id("open-alerts").having("data-sent")
        return {
            alert["opened"]["lsn"]: _compared(_one(row.having("class", "value")).text())
            for alert, row in zip(alerts, rows, strict=True)
        }

    def definitions(self) -> list[tuple[str, int, bytes]]:
        """Those that the check's answer lists, by LSN, and its page the same ones."""
        listed = self.answer["definitions"]
        for entry in listed:
            assert entry["note"] is None
        section = self.page().by_id("definitions")
        on_page = [json.loads(pre.text()) for pre in section.tagged("pre")]
        assert on_page == [entry["definition"] for entry in listed]
        return sorted(
            (
                (
                    entry["identity"],
                    entry["lsn"],
                    json.dumps(entry["definition"], sort_keys=True, separators=(",", ":")).encode(),
                )
                for entry in listed
            ),
            key=lambda one: one[1],
        )

    def page(self) -> Node:
        return tree(page_of(self.live, f"/checks/{self.name}"))

    def rule(self) -> float:
        """The threshold in the summary of the check's page."""
        [said] = [n.text() for n in self.page().having("class", "sub") if n.text().startswith(">")]
        return float(said.split()[1])

    def changes(self) -> list[tuple[int, bool, tuple[str, str] | None]]:
        """Of each definition among the check's facts: its LSN, whether the check is defined
        again, and the thresholds of the one that it replaced and its own."""
        found = []
        for row in self.answer["facts"]:
            if row["kind"] != "check_defined":
                continue
            step = None
            if (told := row["change"]) is not None:
                [differs] = [one for one in told["difference"] if one["key"] == "threshold"]
                step = (str(differs["before"]), str(differs["after"]))
            found.append((row["lsn"], row["again"], step))
        return found


class History:
    """A store whose checks come from bundles alone, and its clock."""

    def __init__(self, data: Path) -> None:
        self.data, self.now = data, AT
        self.last: dict[tuple[str, str], float] = {}
        self.store = self._opened([])

    def _opened(self, checks: list[Check]) -> TimeSeriesStore:
        return open_disk_store(
            self.data,
            checks,
            Receipts(),
            lambda: self.now,
            segment_size=1_024,
            retention=Retention(3_000),
        )

    def close(self) -> None:
        self.store.close()

    def define(self, definition: bytes) -> int:
        [lsn] = change(self.store, {json.loads(definition)["name"]: definition})
        return lsn

    def remove(self, name: str = "up") -> int:
        [lsn] = change(self.store, {name: None})
        return lsn

    def sample(self, value: float, name: str = "up", host: str = "a") -> int:
        self.now += 1
        self.last[name, host] = value
        lsn = self.store.append({"__name__": name, "host": host}, self.now, value)
        assert lsn is not None
        return lsn

    def restart(self) -> None:
        """What is in force is defined again once the store is open, and that writes nothing: the
        opener of the tests removes what it is not given. A start itself changes no check."""
        held = [check_of(entry.event.definition) for entry in self.store.defined()]
        self.store.close()
        self.store = self._opened(held)

    def forget(self) -> None:
        """Retention deletes all that is in the log. No series goes with it, for each has its last
        value again: a series that is not heard of is dropped, and its alert is closed."""
        end = end_of(self.store)
        rounds = 0
        while self.log_begins() < end:
            rounds += 1
            assert rounds < 20, "retention deletes nothing"
            self.now += 1_000
            for (name, host), value in [*self.last.items()]:
                self.sample(value, name, host)
            for _ in range(10):
                self.sample(0.1, "other")
            compact_inline(self.store)

    def log_begins(self) -> int:
        """The LSN of the oldest record that the log still has: each file is named by its first."""
        return min(int(file.stem) for file in (self.data / "wal").iterdir())
