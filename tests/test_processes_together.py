"""`ingest`, the gateway, `query` and `deliver` as real processes: an alert goes out, is
reported, and is owed no more, whoever is killed on the way (docs/adr/0083).

A kill here is at a chosen point, not at a random one (tests/test_processes_killed.py has
those). Between a report and its acknowledgement `deliver` is held by tests/held_port.py; at a
line of its journal it kills itself (tests/dying_deliver.py). What is expected each time:

- the journal, as a set, has every notification, and none twice that was settled before the
  kill;
- the log has one `Delivered` for each;
- nothing is owed.
"""

import json
import resource
import subprocess
import time
from collections.abc import Iterator
from contextlib import closing
from itertools import count
from pathlib import Path
from typing import Any

import pytest

from gregoreo.facts.domain import DeliveryFailed, DeliveryRestored
from gregoreo.facts.domain.port import RefusalCode
from gregoreo.facts.infrastructure.port_connection import connect
from gregoreo.gateway.application.ingest_stream import IngestStream
from gregoreo.query.domain.shard_view import ShardView
from tests.board_tools import Node
from tests.board_tools import tree as page_tree
from tests.check_facts import CPU_80_IDENTITY, CPU_90_IDENTITY
from tests.deliver_fakes import reported
from tests.deliver_runs import tree
from tests.gateway_peers import Clock
from tests.gateway_serving import Front
from tests.held_port import HeldPort
from tests.ingest_process import Gateway, IngestProcess
from tests.page_tools import shown
from tests.port_client import socket_directory
from tests.proc import until
from tests.shard_processes import (
    delivered_once,
    fired,
    killed_at_line,
    move,
    owed,
    told,
    wait_for_told,
    write_config,
)
from tests.stores import disk_events
from tests.test_board_owed import (
    NOT_SENT,
    OWED,
    SENT,
    header,
    overdue_banner,
    quiet_line,
    says_nothing_of_owed,
)
from tests.test_board_owed import told as told_cells
from tests.test_board_through_time import OpenPage, case, loaded, watched
from tests.test_definitions_process import CPU_90, configure, send_cpu
from tests.test_end_to_end import (
    HEALTHY,
    killed,
    listening,
    nothing_owed,
    start,
    start_deliver,
    terminate,
)
from tests.test_live_overdue import Clocks, ticks_behind
from tests.test_query_http import get, get_json

pytestmark = pytest.mark.process

ABC = ["a", "b", "c"]


class Shard:
    """The files of one shard, an `ingest` that runs, and every `deliver` a test starts."""

    def __init__(self, tmp_path: Path, gateway: Gateway) -> None:
        self.gateway = gateway
        self.config, self.data = write_config(tmp_path), tmp_path / "data"
        self.data.mkdir()
        self.journal = tmp_path / "journal.jsonl"
        self.started: list[subprocess.Popen[str] | IngestProcess] = []
        self.ingest = self.start_ingest()

    def start_ingest(self) -> IngestProcess:
        self.ingest = IngestProcess(self.config, self.data, self.gateway.path)
        self.started.append(self.ingest)
        return self.ingest

    def start_deliver(self, socket: Path | None = None) -> subprocess.Popen[str]:
        process = start_deliver(self.data, self.journal, socket or self.gateway.path)
        self.started.append(process)
        return process

    def settled(self, deliver: subprocess.Popen[str], hosts: list[str]) -> None:
        """The end of each test: nothing owed, both stop with 0, and the log has each once."""
        nothing_owed(self.gateway)
        assert terminate(deliver) == (0, "")
        assert self.ingest.terminate() == 0
        delivered_once(self.data, hosts)


@pytest.fixture
def shard(tmp_path: Path, gateway: Gateway) -> Iterator[Shard]:
    made = Shard(tmp_path, gateway)
    yield made
    killed(*made.started)


@pytest.fixture
def held(shard: Shard) -> Iterator[HeldPort]:
    with (
        socket_directory() as directory,
        HeldPort(directory / "held", shard.gateway.path) as port,
    ):
        yield port


def _kill(process: subprocess.Popen[str]) -> None:
    assert process.poll() is None, "deliver ended by itself"
    process.kill()
    process.wait(10)


# --- the whole chain ------------------------------------------------------------------------


def test_an_alert_goes_out_is_delivered_in_the_log_and_owed_by_nobody(shard: Shard) -> None:
    query = start("query", "--data", str(shard.data), "--port", "0")
    shard.started.append(query)
    url = listening(query)
    deliver = shard.start_deliver()
    move(shard.gateway, ABC)
    wait_for_told(shard.journal, fired(ABC), deliver)
    nothing_owed(shard.gateway)
    assert shard.gateway.status() == (200, HEALTHY)

    def sent() -> tuple[int, int]:
        """Of the open alerts on `query`'s page, how many were sent, and how many not."""
        status, _, page = get(url, "/")
        assert status == 200
        return page.count(b'data-sent="yes"'), page.count(b'data-sent="no"')

    until(lambda: sent() == (3, 0), "query to show each alert as sent")
    assert terminate(query)[0] == 0
    shard.settled(deliver, ABC)


def test_query_shows_a_definition_it_was_given_no_config_for(shard: Shard) -> None:
    """`query` has the data directory and nothing else. An alert opens at 90 and is still over
    the line when the config moves it to 80: that one ends, with the rule before and the one
    after, and the next sample opens another."""
    query = start("query", "--data", str(shard.data), "--port", "0")
    shard.started.append(query)
    url = listening(query)
    deliver = shard.start_deliver()
    clock = count(int(time.time() * 1000) - 600_000, 10_000)

    def starts_with(threshold: float) -> None:
        assert shard.ingest.terminate() == 0
        configure(shard.config, CPU_90 | {"threshold": threshold})
        shard.start_ingest()
        for value in (95.0, 95.0):  # for 10 s
            send_cpu(shard.gateway.url, next(clock), value)

    def thresholds() -> dict[str, dict[str, float]]:
        """Of each alert of the check, by the version that opened it: the rules it shows."""
        status, answer = get_json(url, "/api/checks/cpu_high")
        found = {}
        for episode in answer["episodes"] if status == 200 else []:
            where = f"/api/alerts/cpu_high/{episode['group_key']}/{episode['opened']['lsn']}"
            alert: dict[str, Any] = get_json(url, where)[1]
            identity = alert["opened"]["identity"]
            assert identity not in found
            found[identity] = {
                name: its["definition"]["threshold"] for name, its in alert["definitions"].items()
            }
        return found

    starts_with(90.0)
    before = {CPU_90_IDENTITY: 90.0}
    until(lambda: thresholds() == {CPU_90_IDENTITY: before}, "query to show the alert")
    nothing_owed(shard.gateway)
    starts_with(80.0)
    after = {CPU_80_IDENTITY: 80.0}
    both = {CPU_90_IDENTITY: before | after, CPU_80_IDENTITY: after}
    until(lambda: thresholds() == both, "query to show both alerts")
    nothing_owed(shard.gateway)
    assert get_json(url, "/api/checks/cpu_high")[1]["live_identity"] == CPU_80_IDENTITY
    # Told by the same two identities, after the closing of the check there was before.
    [_, *lines] = map(json.loads, shard.journal.read_bytes().splitlines())
    assert [(line["notification"], f"{line['check']}@{line['version']}") for line in lines] == [
        ("alert_transition", CPU_90_IDENTITY),
        ("check_removed", CPU_90_IDENTITY),
        ("alert_transition", CPU_80_IDENTITY),
    ]
    assert terminate(query)[0] == 0
    assert terminate(deliver) == (0, "")
    assert shard.ingest.terminate() == 0


# --- `deliver` killed at each point ---------------------------------------------------------


@pytest.mark.parametrize(
    ("moment", "line", "lines"),
    [("before", 1, 0), ("before", 3, 2), ("after", 2, 2), ("after", 3, 3)],
    ids=["before the first", "before the last", "between two", "after all, none reported"],
)
def test_a_deliver_killed_at_its_sink_tells_again_what_nobody_reported(
    shard: Shard, moment: str, line: int, lines: int
) -> None:
    move(shard.gateway, ABC)
    dead = killed_at_line(moment, line, shard.data, shard.journal, shard.gateway.path)
    assert (dead.returncode, dead.stderr) == (-9, "")
    assert told(shard.journal) == fired(ABC[:lines])
    assert owed(shard.gateway) == 3
    deliver = shard.start_deliver()
    wait_for_told(shard.journal, fired(ABC[:lines] + ABC), deliver)
    shard.settled(deliver, ABC)


def test_a_deliver_killed_once_its_report_is_sent_tells_again_and_is_refused(
    shard: Shard, held: HeldPort
) -> None:
    """The report is on its way as `deliver` dies, and `ingest` settles it after the next
    `deliver` has read the audit: the code 13 that a real race gives."""
    move(shard.gateway, ABC)
    first = shard.start_deliver(held.path)
    names = reported(held.reported())
    _kill(first)
    with HeldPort(held.path.with_name("second"), shard.gateway.path) as second:
        deliver = shard.start_deliver(second.path)
        assert reported(second.reported()) == names
        assert held.settle().refused == ()
        before = tree(shard.data)
        refused = second.settle().refused
        assert [refusal.code for refusal in refused] == [RefusalCode.NOT_OWED] * 3
        assert tree(shard.data) == before  # a refusal changes nothing, byte for byte
        second.answer()
        # It is done with them: the next alert goes out alone.
        move(shard.gateway, ["d"])
        [name] = reported(second.pass_on())
        assert name.group is not None
        assert dict(name.group.pairs) == {"host": "d"}
        assert told(shard.journal) == fired([*ABC, *ABC, "d"])
        shard.settled(deliver, [*ABC, "d"])


def test_a_deliver_killed_after_ingest_s_sync_tells_nothing_again(
    shard: Shard, held: HeldPort
) -> None:
    move(shard.gateway, ABC)
    first = shard.start_deliver(held.path)
    held.reported()
    assert held.settle().refused == ()
    _kill(first)  # it never heard so
    deliver = shard.start_deliver()
    move(shard.gateway, ["d"])
    wait_for_told(shard.journal, fired([*ABC, "d"]), deliver)
    shard.settled(deliver, [*ABC, "d"])


def test_a_deliver_killed_after_an_acknowledgement_tells_only_the_portion_after_it(
    shard: Shard, held: HeldPort
) -> None:
    hosts = [f"h{n:03}" for n in range(130)]
    move(shard.gateway, hosts)
    first = shard.start_deliver(held.path)
    assert len(reported(held.pass_on())) == 100
    # That it sends the next portion shows that it has the acknowledgement.
    assert len(reported(held.reported())) == 30
    _kill(first)
    assert owed(shard.gateway) == 30
    deliver = shard.start_deliver()
    wait_for_told(shard.journal, fired(hosts + hosts[100:]), deliver)
    shard.settled(deliver, hosts)


# --- `ingest` killed ------------------------------------------------------------------------


@pytest.mark.parametrize("synced", [False, True], ids=["before its sync", "after its sync"])
def test_an_ingest_killed_with_a_portion_in_flight_is_told_again_and_nobody_else_is(
    shard: Shard, held: HeldPort, *, synced: bool
) -> None:
    move(shard.gateway, ABC)
    deliver = shard.start_deliver(held.path)
    frame = held.reported()
    if synced:
        assert held.settle().refused == ()
    shard.ingest.kill9()
    held.cut()
    shard.start_ingest()
    assert owed(shard.gateway) == (0 if synced else 3)
    held.listen()
    assert held.reported() == frame  # the same facts, their times included
    refused = held.settle().refused
    assert [refusal.code for refusal in refused] == [RefusalCode.NOT_OWED] * (3 * synced)
    held.answer()
    move(shard.gateway, ["d"])
    held.pass_on()
    assert told(shard.journal) == fired([*ABC, "d"])
    assert deliver.poll() is None
    shard.settled(deliver, [*ABC, "d"])


# --- `deliver` down, or its journal ---------------------------------------------------------


def test_a_deliver_that_is_stopped_is_a_503_after_a_minute_and_a_200_once_it_runs(
    shard: Shard,
) -> None:
    """The minute is the gateway's own, so its clock is the test's: `IngestStream` in this
    process, on the socket of the real `ingest`."""
    clock = Clock()
    path = shard.gateway.path
    with closing(IngestStream(lambda: connect(path, 10.0), clock=clock)) as stream:

        def status(front: Front) -> tuple[int, dict[str, object]]:
            reply = front.ask("GET", "/status")
            return reply.status, json.loads(reply.body)

        with Front(stream) as front:
            deliver = shard.start_deliver()
            move(shard.gateway, ["a"])
            wait_for_told(shard.journal, fired(["a"]), deliver)
            nothing_owed(shard.gateway)
            assert terminate(deliver) == (0, "")
            assert status(front) == (200, HEALTHY)
            move(shard.gateway, ["b"])
            code, body = status(front)
            waiting = body["owed"]
            assert isinstance(waiting, dict)
            oldest = waiting["oldest_lsn"]
            assert (code, waiting["count"], waiting["waited_seconds"]) == (200, 1, 0)
            clock.now = 59.0
            move(shard.gateway, ["c"])  # more is owed, and the oldest is the same
            assert status(front)[0] == 200
            clock.now = 60.0
            assert status(front) == (
                503,
                {
                    "status": "degraded",
                    "problems": [],
                    "owed": {"count": 2, "oldest_lsn": oldest, "waited_seconds": 60},
                },
            )
            deliver = shard.start_deliver()
            wait_for_told(shard.journal, fired(ABC), deliver)
            nothing_owed(shard.gateway)
            assert status(front) == (200, HEALTHY)
    shard.settled(deliver, ABC)


def test_the_board_says_overdue_when_deliver_does_not_run(shard: Shard) -> None:
    """The board over the files of the real `ingest`, beside the gateway's `/status`: two
    watches of one rule, both in this process, their clocks moved together."""
    clock, clocks, path = Clock(), Clocks(), shard.gateway.path
    with (
        closing(IngestStream(lambda: connect(path, 10.0), clock=clock)) as stream,
        Front(stream) as front,
        watched(shard.data, clocks) as board,
    ):

        def seen() -> tuple[int, Node]:
            """The code of `/status`, and the board: the same loaded and left open."""
            open_page.follow()
            page = loaded(board)
            assert shown(open_page.html) == shown(page)
            return front.ask("GET", "/status").status, page_tree(page)

        for _ in ticks_behind(board):
            pass
        assert case(loaded(board)) == "nothing"
        move(shard.gateway, ["a"])
        until(lambda: not board.tick() and board.shard()["open_alerts"], "the alert in the audit")
        open_page = OpenPage(board)
        code, page = seen()
        assert code == 200
        assert quiet_line(page)[:2] == ("1", "1 notification owed")
        assert header(page) == ("no problems", {"none"})
        assert told_cells(page) == [OWED]

        written = board.position
        clock.now = 60.0
        clocks.at(60.0)
        board.tick()
        assert board.position == written
        code, page = seen()
        assert code == 503
        assert overdue_banner(page)[:2] == ("1", "oldest: hot · host=a")
        assert header(page)[0] == "1 problem"
        assert told_cells(page) == [NOT_SENT]

        deliver = shard.start_deliver()
        wait_for_told(shard.journal, fired(["a"]), deliver)
        nothing_owed(shard.gateway)
        until(
            lambda: not board.tick() and board.snapshot(ShardView.owed)[0] == 0,
            "the delivery in the audit",
        )
        code, page = seen()
        assert code == 200
        assert [n.text() for n in page.by_id("problems").tagged("p")] == ["no open problems"]
        assert says_nothing_of_owed(page)
        assert header(page) == ("no problems", {"none"})
        assert told_cells(page) == [SENT]
    shard.settled(deliver, ["a"])


def test_a_journal_that_cannot_be_written_is_a_problem_until_it_can(shard: Shard) -> None:
    """The disk is full in the middle of a line: the kernel takes no byte past a limit that
    the test sets on the running `deliver`."""
    deliver = shard.start_deliver()
    move(shard.gateway, ["a"])
    wait_for_told(shard.journal, fired(["a"]), deliver)
    nothing_owed(shard.gateway)
    line = shard.journal.stat().st_size
    limit = 2 * line + line // 2
    resource.prlimit(deliver.pid, resource.RLIMIT_FSIZE, (limit, limit))
    move(shard.gateway, ["b", "c"])  # b's line fits, and half of c's
    _, said = deliver.communicate(timeout=30)
    assert (deliver.returncode, said) == (70, f"journal {shard.journal}: File too large\n")
    assert shard.journal.stat().st_size == limit
    assert told(shard.journal) == fired(["a", "b"])
    code, body = shard.gateway.status()
    [row] = body["problems"]
    assert (code, body["status"], body["owed"]["count"]) == (503, "degraded", 1)
    assert (row["kind"], row["subject"]) == ("delivery_failed", "deliver")

    again = shard.start_deliver()
    wait_for_told(shard.journal, fired(ABC), again)
    shard.settled(again, ABC)
    outage = [
        recorded
        for recorded in disk_events(shard.data)
        if isinstance(recorded.event, DeliveryFailed | DeliveryRestored)
    ]
    opened, closed = (recorded.event for recorded in outage)
    assert isinstance(opened, DeliveryFailed)
    assert isinstance(closed, DeliveryRestored)
    assert opened.error.type == "OSError"
    assert "File too large" in opened.error.message
