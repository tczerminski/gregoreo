"""`ingest` is started again and given other checks while all else runs on: the gateway takes
samples, `query` serves, `deliver` tells (docs/adr/0085, docs/adr/0086, docs/adr/0089).

One bundle changes a check, removes one and adds one. The sender sends each request again until
it is taken, so what the gateway refused while no `ingest` listened is in the log once, as is
what `ingest` wrote before it died with the answer unsent.

Expected is by hand: the facts of each bundle, what each of them closes, and what the first
request after them opens. Host `a` is over every threshold, `c` over the lower ones, `b` over
none, and their values never change: so a check decides at the first request it is given and
never after, and the journal is known line by line.

What was there before: every call of such a change, with no alert and nobody to tell
(tests/test_definitions_process.py); `deliver` away while checks change, with no sample on the
way (tests/test_life_of_a_shard.py); kills of all four under the same checks
(tests/test_processes_killed.py).
"""

import json
import math
import random
import signal
import threading
import time
from collections.abc import Callable, Iterator, Sequence
from concurrent.futures import Future
from pathlib import Path
from typing import NamedTuple

import pytest

from gregoreo.facts.domain import SampleAppended
from gregoreo.facts.domain.checks.definition import CheckDefined
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.segments import base_of
from tests.background import in_background
from tests.definitions_kept import Kept
from tests.ingest_process import series, status, write
from tests.owed_tools import in_audit
from tests.port_client import socket_directory
from tests.proc import WAIT, until
from tests.shard_processes import CHECK, ShardProcesses, delivered
from tests.stores import disk_events
from tests.test_definitions_process import File, dying, gregoreo, reported, verified
from tests.test_end_to_end import HEALTHY
from tests.test_query_http import get, get_json

pytestmark = pytest.mark.process

VALUES = {"a": 0.95, "b": 0.1, "c": 0.85}
STEP = 100  # ms of data time between two requests

KEPT = CHECK | {"name": "kept"}
FIRST: list[File] = [CHECK, KEPT, CHECK | {"name": "mem"}]
SECOND: list[File] = [
    CHECK | {"threshold": 0.8},
    KEPT,
    CHECK | {"name": "warm", "threshold": 0.7},
]

# A fact of a bundle: the check, its threshold, and whether it is a definition or a removal.
type Fact = tuple[str, float, str]
# What is told: the check, its threshold, and the host whose alert opens. None: the check in that
# version is closed.
type Told = tuple[str, float, str | None]


class Change(NamedTuple):
    facts: list[Fact]
    # The version that each fact closes, if any: told at that fact's LSN.
    closes: list[Told | None]
    # What the first request opens, in the order of its samples, then of the checks.
    opens: list[Told]

    def tells(self) -> list[Told]:
        return [one for one in self.closes if one is not None] + self.opens


OPENED: list[Told] = [("hot", 0.9, "a"), ("kept", 0.9, "a"), ("mem", 0.9, "a")]
AT_FIRST = Change(
    [(name, threshold, "defined") for name, threshold, _ in OPENED], [None] * 3, OPENED
)
TO_SECOND = Change(
    [("mem", 0.9, "removed"), ("hot", 0.8, "defined"), ("warm", 0.7, "defined")],
    [("mem", 0.9, None), ("hot", 0.9, None), None],
    [("hot", 0.8, "a"), ("warm", 0.7, "a"), ("hot", 0.8, "c"), ("warm", 0.7, "c")],
)
TO_FIRST = Change(
    [("warm", 0.7, "removed"), ("hot", 0.9, "defined"), ("mem", 0.9, "defined")],
    [("warm", 0.7, None), ("hot", 0.8, None), None],
    [("hot", 0.9, "a"), ("mem", 0.9, "a")],
)
OPEN_IN_SECOND = [("hot", "a"), ("hot", "c"), ("kept", "a"), ("warm", "a"), ("warm", "c")]


def facts_of(*changes: Change) -> list[Fact]:
    return [fact for change in changes for fact in change.facts]


def _thresholds(kept: Kept) -> dict[str, float]:
    """Of each identity the log defines."""
    return {
        entry.event.identity: json.loads(entry.event.definition)["threshold"]
        for entry in kept.facts
        if isinstance(entry.event, CheckDefined)
    }


class Running:
    """The four processes and a sender that never stops."""

    def __init__(self, shard: ShardProcesses) -> None:
        self.shard = shard
        self.first = int(time.time() * 1000) - 600_000
        self.taken = 0  # requests that got a 204
        self.refused = 0  # answers that were a 503
        self.stopping = threading.Event()
        self._sending: Future[None] | None = None

    @property
    def gateway(self) -> str:
        return f"http://{self.shard.processes['gateway'].listening()}"

    @property
    def query(self) -> str:
        return f"http://{self.shard.processes['query'].listening()}"

    def send(self) -> None:
        def sender() -> None:
            while not self.stopping.wait(0.01):
                at = self.first + self.taken * STEP
                batch = [
                    series({"__name__": "temp", "host": host}, at, value)
                    for host, value in VALUES.items()
                ]
                deadline = time.monotonic() + WAIT
                while (code := write(self.gateway, batch)) != 204:
                    assert code == 503
                    assert time.monotonic() < deadline, "never taken"
                    self.refused += 1
                    time.sleep(0.01)
                self.taken += 1

        self._sending = in_background(sender)

    def sent_more(self, requests: int = 3) -> None:
        """Until so many more have been taken."""
        goal = self.taken + requests
        self._until_sent(lambda: self.taken >= goal, f"{goal} requests to be taken")

    def refused_more(self) -> None:
        """Until the gateway has turned one more away: a sample came while no `ingest` was
        there, and the sender holds it."""
        seen = self.refused
        self._until_sent(lambda: self.refused > seen, "a request to be refused")

    def _until_sent(self, found: Callable[[], bool], what: str) -> None:
        assert self._sending is not None
        sending = self._sending

        def enough() -> bool:
            if sending.done():
                sending.result(0)  # raises what ended it
            return found()

        until(enough, what)

    def finish(self) -> None:
        """The last request is taken; `ingest` still runs."""
        self.stopping.set()
        if self._sending is not None:
            self._sending.result(2 * WAIT)

    def nothing_owed(self) -> None:
        until(lambda: status(self.gateway) == (200, HEALTHY), "nothing to be owed")

    def journal(self) -> list[tuple[int, Told, str | None]]:
        """Each line: its LSN, what it tells and the cause it names, with thresholds for
        versions."""
        thresholds = _thresholds(self.kept())
        path = self.shard.journal
        lines = [json.loads(line) for line in path.read_bytes().splitlines()]
        found = []
        for line in lines:
            alert = line["notification"] == "alert_transition"
            assert not alert or line["to"] == "firing"
            identity = f"{line['check']}@{line['version']}"
            host = line["group"]["host"] if alert else None
            told = (line["check"], thresholds[identity], host)
            found.append((line["lsn"], told, line.get("cause")))
        return found

    def lines(self) -> int:
        path = self.shard.journal
        return path.read_bytes().count(b"\n") if path.exists() else 0

    def kept(self) -> Kept:
        """The log and the audit. `ingest` must not run."""
        return verified(self.shard.data)

    def facts(self) -> list[tuple[int, Fact]]:
        """Of the log, which are those of the audit. `ingest` must not run."""
        kept = self.kept()
        assert kept.said == kept.audited
        assert kept.in_force == kept.in_force_by_audit
        thresholds = _thresholds(kept)
        return [
            (
                entry.lsn,
                (
                    entry.event.check,
                    thresholds[entry.event.identity],
                    "defined" if isinstance(entry.event, CheckDefined) else "removed",
                ),
            )
            for entry in kept.facts
        ]

    def told_each_once(self, *changes: Change) -> None:
        """The journal has the alerts of the first request, then for each of `changes` what its
        facts close, each at its fact's LSN, and what a sample opens before the next of them; and
        the log one `Delivered` for each. `ingest` must not run."""
        facts = self.facts()
        assert [fact for _, fact in facts] == facts_of(AT_FIRST, *changes)
        found = self.journal()
        opened, rest = found[: len(OPENED)], found[len(OPENED) :]
        assert sorted(told for _, told, _ in opened) == OPENED
        assert {cause for _, _, cause in opened} == {"sample"}
        assert [told for _, told, _ in rest] == [
            one for change in changes for one in change.tells()
        ]
        assert [lsn for lsn, _, _ in found] == sorted(lsn for lsn, _, _ in found)
        lsns = [lsn for lsn, _ in facts[len(AT_FIRST.facts) :]]
        for change in changes:
            its, lsns = lsns[: len(change.facts)], lsns[len(change.facts) :]
            count = len(change.tells())
            here, rest = rest[:count], rest[count:]
            closed = [
                (lsn, one, None)
                for lsn, one in zip(its, change.closes, strict=True)
                if one is not None
            ]
            assert here[: len(closed)] == closed
            for lsn, _, cause in here[len(closed) :]:
                assert cause == "sample"
                assert its[-1] < lsn < (lsns[0] if lsns else math.inf)
        settled = delivered(self.shard.data)
        assert set(settled.values()) == {1}
        assert sorted(name.lsn for name in settled) == sorted(lsn for lsn, _, _ in found)

    def each_sample_once(self) -> None:
        """The log has every request that was taken, once and in its order. `ingest` must not
        run, and the sender must have finished."""
        times: dict[int, list[int]] = {}
        for recorded in disk_events(self.shard.data):
            if isinstance(event := recorded.event, SampleAppended):
                times.setdefault(event.series_id, []).append(event.sample.timestamp)
        sent = [self.first + n * STEP for n in range(self.taken)]
        assert list(times.values()) == [sent] * len(VALUES)


@pytest.fixture
def running(tmp_path: Path) -> Iterator[Running]:
    with socket_directory() as directory:
        # Small segments: the log rolls and is compacted on the way.
        shard = ShardProcesses(
            tmp_path, directory, ["gateway", "query"], FIRST, segment_size=16_384
        )
        made = Running(shard)
        try:
            shard.start("deliver")
            shard.start("ingest")
            shard.processes["ingest"].listening()
            made.send()
            made.sent_more()
            until(lambda: made.lines() == len(OPENED), "the first alerts in the journal")
            made.nothing_owed()
            yield made
        finally:
            made.stopping.set()
            shard.close()


def says_the_same(running: Running, facts: Sequence[tuple[int, Fact]]) -> None:
    """`query`'s answers and pages, and `explain`, with `SECOND` in force.
    `ingest` must not run: the two are asked one after the other."""
    url, data = running.query, running.shard.data
    end = running.kept().audit[-1].lsn
    until(lambda: get_json(url, "/api/shard")[1]["lsn"] == end, "query to read the audit")
    shard = get_json(url, "/api/shard")[1]
    assert shard["checks"] == {
        "live": ["hot", "kept", "warm"],
        "quarantined": [],
        "removed": ["mem"],
    }
    alerts = [(alert["check"], alert["group"]["host"]) for alert in shard["open_alerts"]]
    assert sorted(alerts) == OPEN_IN_SECOND
    for name, thresholds in {
        "hot": (0.9, 0.8),
        "kept": (0.9,),
        "mem": (0.9,),
        "warm": (0.7,),
    }.items():
        answer = get_json(url, f"/api/checks/{name}")[1]
        assert json.loads(gregoreo("explain", name, "--data", data, "--json")) == answer
        rules = {one["identity"]: one["definition"]["threshold"] for one in answer["definitions"]}
        assert sorted(rules.values(), reverse=True) == list(thresholds)
        live = answer["live_identity"]
        assert (None if live is None else rules[live]) == (
            None if name == "mem" else thresholds[-1]
        )
        its = [(lsn, kind) for lsn, (check, _, kind) in facts if check == name]
        rows = [row for row in answer["facts"] if row["kind"] in ("check_defined", "check_removed")]
        assert [(row["lsn"], row["kind"].removeprefix("check_")) for row in rows] == its
        page = get(url, f"/checks/{name}")[2].decode()
        assert (get(url, f"/checks/{name}")[0], all(rule in page for rule in rules)) == (200, True)
        for episode in answer["episodes"]:
            key, lsn = episode["group_key"], episode["opened"]["lsn"]
            evidence = get_json(url, f"/api/alerts/{name}/{key}/{lsn}")[1]
            where = (name, "--data", data, "--group", key, "--opened", lsn)
            assert json.loads(gregoreo("explain", *where, "--json")) == evidence


@pytest.mark.parametrize("away", [False, True], ids=["deliver runs", "deliver is away"])
def test_checks_changed_under_way_lose_no_sample_and_tell_each_change_once(
    running: Running, *, away: bool
) -> None:
    shard = running.shard
    if away:
        shard.stop("deliver")
    shard.stop("ingest")
    running.refused_more()
    shard.start("ingest")
    shard.define(*SECOND)
    running.sent_more()
    to_tell = TO_SECOND.tells()
    if away:
        # Nobody was told: the journal is as it was, and `ingest` owes what a reader of the
        # audit owes.
        with DiskMedium(shard.data, base_of, read_only=True) as medium:
            names = in_audit(medium)
        assert [
            (name.check, None if name.group is None else dict(name.group.pairs)["host"])
            for name in names
        ] == [(check, host) for check, _, host in to_tell]
        owed = status(running.gateway)[1]["owed"]
        assert (owed["count"], owed["oldest_lsn"]) == (len(to_tell), names[0].lsn)
        assert running.lines() == len(OPENED)
        shard.start("deliver")
    until(lambda: running.lines() >= len(OPENED) + len(to_tell), "the changes in the journal")
    running.nothing_owed()

    # Another start: nothing is decided, and nobody is told.
    shard.stop("ingest")
    running.refused_more()
    shard.start("ingest")
    shard.processes["ingest"].listening()
    running.sent_more()
    running.nothing_owed()
    running.finish()
    shard.stop("ingest")

    says_the_same(running, running.facts())
    gregoreo("verify", "--data", shard.data)
    running.told_each_once(TO_SECOND)
    running.each_sample_once()


def test_an_ingest_killed_as_its_checks_change_is_put_back_and_so_are_the_checks(
    running: Running,
) -> None:
    """Each `ingest` that is given other checks is killed at a drawn call that changes a file:
    before the record of the bundle, right after it, or later. The client that then finds an
    `ingest` again ends what that one began, and the one after it goes back to the checks before."""
    seed = 20261226
    rng = random.Random(seed)
    print(f"seed {seed}")
    shard = running.shard
    changes: list[Change] = []
    none = whole = unaudited = 0
    shard.stop("ingest")
    # Twelve calls, no two the same. When this was written, the client's bundle was
    # written with the 6th and audited with the 9th; the samples make the later ones. An `ingest`
    # that came to make others is noticed below, by `none`, `whole` and `unaudited`.
    for number, call in enumerate(rng.sample(range(1, 25), 12)):
        checks, change = (FIRST, TO_FIRST) if number % 2 else (SECOND, TO_SECOND)
        moment = rng.choice(["whole", "half"])
        killed = dying(shard.config, shard.data, shard.socket, moment, call)
        shard.processes["ingest"] = killed
        reported(killed, shard.data, shard.socket, *checks)
        until(killed.proc.poll, "ingest to die")
        assert killed.proc.returncode == -signal.SIGKILL, killed.lines
        before = facts_of(AT_FIRST, *changes)
        changes.append(change)
        kept = running.kept()
        left = len(kept.facts) - len(before)
        assert left in (0, len(change.facts))
        none += left == 0
        whole += left == len(change.facts)
        unaudited += len(kept.audited) < len(kept.facts)

        running.refused_more()
        shard.start("ingest")
        shard.define(*checks)
        running.sent_more()
        running.nothing_owed()
        if number == 11:
            running.finish()
        shard.stop("ingest")
        assert [fact for _, fact in running.facts()] == [*before, *facts_of(change)]
    print(f"{none} left no fact, {whole} all, {unaudited} of them with none in the audit")
    print(f"{running.refused} requests refused")
    assert none
    assert whole
    assert unaudited
    running.told_each_once(*changes)
    running.each_sample_once()
    gregoreo("verify", "--data", shard.data)
