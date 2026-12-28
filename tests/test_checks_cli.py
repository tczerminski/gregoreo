"""`gregoreo checks define|remove|list`: what a person at a terminal types, and what is printed
(gregoreo/define/README.md).

The tool is a client of the ingest port and knows what its page says
(gregoreo/facts/docs/port.md), so `ingest` is met in two ways (tests/checks_tool.py): a real
store behind the real port, where the log says what became of a bundle, and one that says what
a test wrote. Whole lines are compared: each says what happened, to which check, and what to
do next, and a change of the words is seen here.
"""

import io
import itertools
import json
import os
import shutil
import socket
import sys
from collections import deque
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any, override

import pytest

from gregoreo.facts.domain import DomainEvent, Recorded, SeriesDefined
from gregoreo.facts.domain.audit import AuditEntry
from gregoreo.facts.domain.bundle import Accepted, BundleRefusal, Refused
from gregoreo.facts.domain.events import ErrorValue
from gregoreo.facts.domain.owed import Owed
from gregoreo.facts.domain.port import Frame, FromClient, ProblemClosed, ProblemOpen, StreamEnded
from gregoreo.facts.domain.problems import Problem
from gregoreo.facts.infrastructure.audit_follower import AuditFollower
from gregoreo.facts.infrastructure.port_codec import encode
from gregoreo.facts.infrastructure.port_connection import PortConnection
from tests.answering_port import AnsweringPort, Said, ack
from tests.bundling import at_most_pairs, change, in_force, on_disk, records_of
from tests.check_facts import (
    CPU_80_IDENTITY,
    CPU_90,
    CPU_90_IDENTITY,
    HOT_60,
    HOT_60_IDENTITY,
    HOT_65,
    HOT_65_IDENTITY,
    HOT_70,
    HOT_70_IDENTITY,
    NEW,
    NEW_IDENTITY,
    UP,
    UP_IDENTITY,
)
from tests.checks_tool import LOOK, Port, Ran, Tool, answering, never, port_over
from tests.port_client import socket_directory
from tests.port_serving import AT
from tests.shard_starts import Fed, Lives, Shard
from tests.sized_checks import matcher_of, sized
from tests.stores import leave_in_force, open_disk_store

type File = dict[str, Any]

CPU: File = {
    "type": "threshold",
    "name": "cpu_high",
    "matcher": {"job": "api"},
    "threshold": 90,
    "debounce": "10s",
}


def _temp(name: str, threshold: float) -> File:
    matcher = {"__name__": "temp"}
    return {"type": "threshold", "name": name, "matcher": matcher, "threshold": threshold}


HOT, HOT_AT_65, HOT_AT_70 = _temp("hot", 60), _temp("hot", 65), _temp("hot", 70)
NEW_FILE = _temp("new", 1)
UP_FILE = {"type": "threshold", "name": "up", "matcher": {"__name__": "up"}, "threshold": 0.5}


@pytest.fixture
def data(tmp_path: Path) -> Path:
    return tmp_path / "data"


@pytest.fixture
def ingest(data: Path) -> Iterator[Port]:
    with port_over(data) as port:
        yield port


@pytest.fixture
def tool(tmp_path: Path, data: Path, capsys: pytest.CaptureFixture[str]) -> Tool:
    files = tmp_path / "checks"
    files.mkdir()
    return Tool(files, data, capsys)


@pytest.fixture
def log(data: Path) -> dict[str, int]:
    """A log with `hot` in force at 60 and `cpu_high` at 90, whose `ingest` has gone: the LSN of
    each."""
    with open_disk_store(data, clock=lambda: AT) as store:
        change(store, {"hot": HOT_60, "cpu_high": CPU_90})
        return in_force(store)


# --- define ---------------------------------------------------------------------------


def test_define_prints_a_line_a_check_with_its_lsn(ingest: Port, tool: Tool, data: Path) -> None:
    file = tool.file("cpu_high.json", CPU)
    ran = tool.at(ingest, "define", file)
    lsn = in_force(ingest.store)["cpu_high"]
    assert ran == Ran(0, [f"defined {CPU_90_IDENTITY} at LSN {lsn}"], [])
    before = on_disk(data)
    again = tool.at(ingest, "define", file)
    assert again == Ran(0, [f"unchanged {CPU_90_IDENTITY} at LSN {lsn}"], [])
    assert on_disk(data) == before


def test_a_file_that_says_the_same_in_other_words_changes_nothing(ingest: Port, tool: Tool) -> None:
    tool.at(ingest, "define", tool.file("cpu_high.json", CPU))
    lsn = in_force(ingest.store)["cpu_high"]
    file = tool.file("cpu.json", json.dumps(CPU, indent=8).replace("90", "9e1"))
    ran = tool.at(ingest, "define", file)
    assert ran == Ran(0, [f"unchanged {CPU_90_IDENTITY} at LSN {lsn}"], [])


def test_a_redefinition_names_the_identity_that_ended(ingest: Port, tool: Tool) -> None:
    tool.at(ingest, "define", tool.file("cpu_high.json", CPU))
    ran = tool.at(ingest, "define", tool.file("cpu_high.json", CPU | {"threshold": 80}))
    lsn = in_force(ingest.store)["cpu_high"]
    line = f"redefined {CPU_80_IDENTITY} at LSN {lsn}, in place of {CPU_90_IDENTITY}"
    assert ran == Ran(0, [line], [])


def test_files_are_one_bundle_in_the_order_given(ingest: Port, tool: Tool, data: Path) -> None:
    change(ingest.store, {"hot": HOT_60, "up": UP})
    up = in_force(ingest.store)["up"]
    files = [tool.file("n", NEW_FILE), tool.file("h", HOT_AT_70), tool.file("u", UP_FILE)]
    ran = tool.at(ingest, "define", *files)
    held = in_force(ingest.store)
    assert ran == Ran(
        0,
        [
            f"defined {NEW_IDENTITY} at LSN {held['new']}",
            f"redefined {HOT_70_IDENTITY} at LSN {held['hot']}, in place of {HOT_60_IDENTITY}",
            f"unchanged {UP_IDENTITY} at LSN {up}",
        ],
        [],
    )
    assert len(records_of(data)) == 2  # the test's own bundle, and this one


def test_a_check_is_defined_again_after_its_removal(ingest: Port, tool: Tool) -> None:
    change(ingest.store, {"hot": HOT_60})
    change(ingest.store, {"hot": None})
    ran = tool.at(ingest, "define", tool.file("hot.json", HOT))
    lsn = in_force(ingest.store)["hot"]
    assert ran == Ran(0, [f"defined {HOT_60_IDENTITY} at LSN {lsn}"], [])


# --- files that are refused -------------------------------------------------------------


def test_a_file_that_is_no_check_sends_nothing(ingest: Port, tool: Tool) -> None:
    good = tool.file("good.json", HOT)
    typo = tool.file("typo.json", {**CPU, "treshold": 1})
    empty = tool.file("empty.json", "")
    ran = tool.at(ingest, "define", typo, good, empty)
    assert ran == Ran(
        65,
        [],
        [
            f"{typo}: unknown key 'treshold'",
            f"{empty}: not valid JSON (Expecting value: line 1 column 1 (char 0))",
            "nothing was sent",
        ],
    )
    assert ingest.bundles == []


def test_a_path_that_is_no_file_is_refused_with_what_to_give(ingest: Port, tool: Tool) -> None:
    missing = tool.directory / "gone.json"
    ran = tool.at(ingest, "define", tool.directory, missing)
    assert ran == Ran(
        65,
        [],
        [
            f"{tool.directory}: Is a directory; give its files, {tool.directory}/*.json",
            f"{missing}: No such file or directory",
            "nothing was sent",
        ],
    )
    assert ingest.bundles == []


def test_two_files_of_one_name_are_refused_with_both(ingest: Port, tool: Tool) -> None:
    one, two = tool.file("a.json", HOT), tool.file("b.json", HOT_AT_70)
    ran = tool.at(ingest, "define", one, two)
    line = f"{two}: check name 'hot' is already used by {one}"
    assert ran == Ran(65, [], [line, "nothing was sent"])
    assert ingest.bundles == []


def test_a_file_given_twice_is_refused(ingest: Port, tool: Tool) -> None:
    file = tool.file("a.json", HOT)
    ran = tool.at(ingest, "define", file, file)
    assert ran == Ran(65, [], [f"{file}: given twice", "nothing was sent"])
    assert ingest.bundles == []


def _files(tool: Tool, count: int, size: int) -> list[Path]:
    """Files of `count` checks whose definitions have `size` bytes each."""
    found = []
    for at in range(count):
        name = f"c{at:04}"
        matcher = matcher_of(sized(name, size))
        check = {"type": "threshold", "name": name, "matcher": matcher, "threshold": 0.5}
        found.append(tool.file(f"{name}.json", check))
    return found


def test_files_over_one_record_are_refused_with_how_many_fit(
    ingest: Port, tool: Tool, data: Path
) -> None:
    files = _files(tool, 258, 250)
    before = on_disk(data)
    ran = tool.at(ingest, "define", *files)
    line = "258 definitions do not fit one bundle: the first 257 do; divide them"
    assert ran == Ran(65, [], [line, "nothing was written"])
    assert len(ingest.bundles) == 1  # it never divides one by itself
    assert on_disk(data) == before
    assert tool.at(ingest, "define", *files[:257]).code == 0


def test_a_bundle_over_the_length_of_a_frame_is_never_sent(ingest: Port, tool: Tool) -> None:
    # A body has 262,144 bytes at most: 28, and 11 and the definition for each of 18.
    *files, last = _files(tool, 18, 14_551)
    ran = tool.at(ingest, "define", *files, last)
    assert ran.err[0].startswith("18 definitions do not fit one bundle: the first ")
    assert [len(bundle.reports) for bundle in ingest.bundles] == [18]  # to the last byte
    check = {"type": "threshold", "name": "c0017", "threshold": 0.5}
    last.write_text(json.dumps(check | {"matcher": matcher_of(sized("c0017", 14_552))}))
    ran = tool.at(ingest, "define", *files, last)
    line = "18 definitions do not fit one bundle: at most the first 17 do; divide them"
    assert ran == Ran(65, [], [line, "nothing was sent"])
    assert len(ingest.bundles) == 1


def test_a_bundle_of_more_reports_than_a_frame_takes_is_never_sent(
    ingest: Port, tool: Tool
) -> None:
    names = [f"c{at:04}" for at in range(4_097)]
    leave_in_force(ingest.store, {name: NEW.replace(b"new", name.encode()) for name in names})
    ran = tool.at(ingest, "remove", *names)
    line = "4097 removals do not fit one bundle: at most the first 4096 do; divide them"
    assert ran == Ran(65, [], [line, "nothing was sent"])
    assert ingest.bundles == []
    # `ingest` has the last word on these: 1,872 of 35 bytes each fit a record beside its 12.
    ran = tool.at(ingest, "remove", *names[1:])
    line = "4096 removals do not fit one bundle: the first 1872 do; divide them"
    assert ran == Ran(65, [], [line, "nothing was written"])
    assert len(in_force(ingest.store)) == 4_097


# --- remove ---------------------------------------------------------------------------


def test_remove_prints_the_lsn_of_the_removal(ingest: Port, tool: Tool) -> None:
    change(ingest.store, {"hot": HOT_60, "new": NEW, "up": UP})
    ran = tool.at(ingest, "remove", "up", "hot")
    up, hot = [one.lsn for one in ingest.store.audit()][-2:]
    assert ran == Ran(
        0, [f"removed {UP_IDENTITY} at LSN {up}", f"removed {HOT_60_IDENTITY} at LSN {hot}"], []
    )
    assert in_force(ingest.store).keys() == {"new"}


def test_remove_of_a_name_with_nothing_in_force_sends_nothing(ingest: Port, tool: Tool) -> None:
    change(ingest.store, {"hot": HOT_60, "new": NEW})
    change(ingest.store, {"new": None})
    # One removed, one never defined, and an identity where a name is asked for.
    ran = tool.at(ingest, "remove", "new", "hot", "hto", HOT_60_IDENTITY)
    assert ran == Ran(
        65,
        [],
        [
            "new: no check of this name is in force",
            "hto: no check of this name is in force",
            f"{HOT_60_IDENTITY}: no check of this name is in force",
            "nothing was sent; `gregoreo checks list` shows each check as NAME@VERSION",
        ],
    )
    assert ingest.bundles == []
    assert in_force(ingest.store).keys() == {"hot"}


def test_a_name_given_twice_is_refused(ingest: Port, tool: Tool) -> None:
    change(ingest.store, {"hot": HOT_60})
    ran = tool.at(ingest, "remove", "hot", "hot")
    assert ran == Ran(65, [], ["hot: given twice", "nothing was sent"])
    assert in_force(ingest.store).keys() == {"hot"}


# --- what somebody else does meanwhile ---------------------------------------------------


def test_define_after_somebody_s_change_prints_it_and_stops(
    ingest: Port, tool: Tool, data: Path
) -> None:
    change(ingest.store, {"hot": HOT_60})
    ingest.meanwhile.append(lambda: change(ingest.store, {"hot": HOT_65}))
    file = tool.file("hot.json", HOT_AT_70)
    ran = tool.at(ingest, "define", file)
    lsn = in_force(ingest.store)["hot"]
    assert ran == Ran(
        65,
        [],
        [
            f"{file}: check 'hot' was changed meanwhile: {HOT_65_IDENTITY} is in force,"
            f" defined at LSN {lsn}",
            "nothing was written",
            "run the command again if it is still wanted",
        ],
    )
    assert len(ingest.bundles) == 1
    assert len(records_of(data)) == 2  # the test's, and somebody's


def test_two_people_define_one_check_at_once(ingest: Port, tool: Tool) -> None:
    ingest.meanwhile.append(lambda: change(ingest.store, {"hot": HOT_65}))
    file = tool.file("hot.json", HOT)
    ran = tool.at(ingest, "define", file)
    lsn = in_force(ingest.store)["hot"]
    assert (ran.code, ran.out) == (65, [])
    assert ran.err[0] == (
        f"{file}: check 'hot' was changed meanwhile: {HOT_65_IDENTITY} is in force,"
        f" defined at LSN {lsn}"
    )


def test_two_people_define_the_same_at_once(ingest: Port, tool: Tool, data: Path) -> None:
    ingest.meanwhile.append(lambda: change(ingest.store, {"hot": HOT_60}))
    ran = tool.at(ingest, "define", tool.file("hot.json", HOT))
    lsn = in_force(ingest.store)["hot"]
    assert ran == Ran(0, [f"defined {HOT_60_IDENTITY} at LSN {lsn}"], [])
    assert len(records_of(data)) == 1


@pytest.mark.parametrize(
    ("before", "meanwhile", "line"),
    [
        pytest.param(
            HOT_60,
            [HOT_70, HOT_65],
            f"redefined {HOT_65_IDENTITY} at LSN {{}}, in place of {HOT_70_IDENTITY}",
            id="redefined twice",
        ),
        pytest.param(
            None,
            [HOT_60, HOT_65],
            f"redefined {HOT_65_IDENTITY} at LSN {{}}, in place of {HOT_60_IDENTITY}",
            id="defined and redefined",
        ),
        pytest.param(
            HOT_60,
            [None, HOT_65],
            f"defined {HOT_65_IDENTITY} at LSN {{}}",
            id="removed and defined",
        ),
        pytest.param(
            HOT_65,
            [None, HOT_65],
            f"defined {HOT_65_IDENTITY} at LSN {{}}",
            id="removed and defined as it was",
        ),
    ],
)
def test_a_line_says_what_the_fact_at_its_lsn_did(
    ingest: Port, tool: Tool, before: bytes | None, meanwhile: list[bytes | None], line: str
) -> None:
    # Somebody comes to the same definition by another way, between the reading and the report.
    # The answer is their LSN, and what stood there before is what they replaced.
    if before is not None:
        change(ingest.store, {"hot": before})

    def somebody() -> None:
        for definition in meanwhile:
            change(ingest.store, {"hot": definition})

    ingest.meanwhile.append(somebody)
    ran = tool.at(ingest, "define", tool.file("hot.json", HOT_AT_65))
    assert ran == Ran(0, [line.format(in_force(ingest.store)["hot"])], [])


def test_what_a_definition_replaced_is_not_guessed(
    tool: Tool, log: dict[str, int], data: Path
) -> None:
    # `hot` was read, and the audit is gone as the answer comes. The LSN is known, and what
    # stood there before it is not.
    del log
    file = tool.file("hot.json", HOT_AT_65)
    with answering(Accepted(1, (9_000,))) as port:

        def clock() -> float:
            if port.frames:
                (data / "audit.log").unlink(missing_ok=True)
            return port.clock()

        where = ("--data", data, "--socket", port.path)
        ran = tool.run("define", file, *where, clock=clock, sleep=never)
    assert ran == Ran(0, [f"defined {HOT_65_IDENTITY} at LSN 9000"], [])


def _bytes_read() -> int:
    """By this process since its start, as the kernel counts them: sockets are not in it."""
    [line] = [one for one in Path("/proc/self/io").read_text().split("\n") if "rchar" in one]
    return int(line.split()[1])


@pytest.fixture
def long_audit(tool: Tool, data: Path) -> int:
    """The size of an audit beside which all else that a command reads is little."""
    del tool
    names = [f"c{at:04}" for at in range(4_000)]
    with open_disk_store(data, clock=lambda: AT) as store:
        leave_in_force(store, {name: NEW.replace(b"new", name.encode()) for name in names})
    size = (data / "audit.log").stat().st_size
    assert size > 500_000
    return size


def test_a_later_reading_costs_what_is_new(tool: Tool, long_audit: int) -> None:
    # Four readings: before the first report, after each 19 and after the answer. Each reads a
    # few buffers beside what is new.
    answers = _refused(1, 19, 10**9, "ended"), _refused(1, 19, 10**9, "ended")
    with answering(*answers, Accepted(1, (10**9,))) as port:
        file = tool.file("new.json", NEW_FILE)
        before = _bytes_read()
        ran = tool.at(port, "define", file)
        cost = _bytes_read() - before
    assert ran.code == 0
    assert long_audit <= cost < 1.5 * long_audit


def test_the_time_for_ingest_begins_after_the_first_reading(tool: Tool, long_audit: int) -> None:
    # The reading takes 30 s here: the clock jumps once so many bytes were read.
    file = tool.file("new.json", NEW_FILE)
    with answering(Said(ends=True), Accepted(1, (10**9,))) as port:
        start = _bytes_read()
        late = 0.0

        def clock() -> float:
            nonlocal late
            if _bytes_read() - start >= long_audit:
                late = 30.0
            return port.clock() + late

        def sleep(seconds: float) -> None:
            port.now += seconds

        where = ("--data", tool.data, "--socket", port.path)
        ran = tool.run("define", file, *where, clock=clock, sleep=sleep)
    assert late == 30.0
    assert ran == Ran(0, [f"defined {NEW_IDENTITY} at LSN {10**9}"], [])


def test_a_check_removed_meanwhile_is_not_brought_back(ingest: Port, tool: Tool) -> None:
    change(ingest.store, {"hot": HOT_60})
    removed: list[int] = []
    ingest.meanwhile.append(lambda: removed.extend(change(ingest.store, {"hot": None})))
    file = tool.file("hot.json", HOT_AT_70)
    ran = tool.at(ingest, "define", file)
    assert ran == Ran(
        65,
        [],
        [
            f"{file}: check 'hot' was changed meanwhile: {HOT_60_IDENTITY} was removed at"
            f" LSN {removed[0]}",
            "nothing was written",
            "run the command again if it is still wanted",
        ],
    )
    assert in_force(ingest.store) == {}


def test_news_of_any_check_of_the_bundle_stops_it(ingest: Port, tool: Tool) -> None:
    # Only the first definition is refused, with 19, as something ended. That it was `new`,
    # defined and removed since the read, is news of the other one.
    def somebody() -> None:
        change(ingest.store, {"new": NEW})
        change(ingest.store, {"new": None})

    change(ingest.store, {"hot": HOT_60})
    ingest.meanwhile.append(somebody)
    files = [tool.file("up.json", UP_FILE), tool.file("new.json", NEW_FILE)]
    ran = tool.at(ingest, "define", *files)
    assert ran.code == 65
    assert ran.err[0].startswith(
        f"{files[1]}: check 'new' was changed meanwhile: {NEW_IDENTITY} was removed at LSN "
    )
    assert ran.err[1:] == ["nothing was written", "run the command again if it is still wanted"]
    assert in_force(ingest.store).keys() == {"hot"}


def test_remove_of_what_somebody_just_changed_leaves_the_change(ingest: Port, tool: Tool) -> None:
    change(ingest.store, {"hot": HOT_60})
    ingest.meanwhile.append(lambda: change(ingest.store, {"hot": HOT_65}))
    ran = tool.at(ingest, "remove", "hot")
    lsn = in_force(ingest.store)["hot"]
    assert ran == Ran(
        65,
        [],
        [
            f"hot: check 'hot' was changed meanwhile: {HOT_65_IDENTITY} is in force,"
            f" defined at LSN {lsn}",
            "nothing was written",
            "run the command again if it is still wanted",
        ],
    )


def test_remove_of_what_somebody_just_removed_prints_their_lsn(ingest: Port, tool: Tool) -> None:
    # And of the version that they removed, which is not the one that was read. `ingest`
    # answers 0, as there is nothing left to do.
    def somebody() -> None:
        change(ingest.store, {"hot": HOT_65})
        removed.extend(change(ingest.store, {"hot": None}))

    change(ingest.store, {"hot": HOT_60, "up": UP})
    removed: list[int] = []
    ingest.meanwhile.append(somebody)
    ran = tool.at(ingest, "remove", "up", "hot")
    up = max(one.lsn for one in ingest.store.audit())
    assert ran == Ran(
        0,
        [f"removed {UP_IDENTITY} at LSN {up}", f"removed {HOT_65_IDENTITY} at LSN {removed[0]}"],
        [],
    )


def _something_else_ends(ingest: Port) -> Callable[[], None]:
    def somebody() -> None:
        change(ingest.store, {"up": UP})
        change(ingest.store, {"up": None})

    return somebody


def test_define_reports_again_when_nothing_about_its_checks_changed(
    ingest: Port, tool: Tool
) -> None:
    ingest.meanwhile += [_something_else_ends(ingest)]
    ran = tool.at(ingest, "define", tool.file("new.json", NEW_FILE))
    lsn = in_force(ingest.store)["new"]
    assert ran == Ran(0, [f"defined {NEW_IDENTITY} at LSN {lsn}"], [])
    first, second = ingest.bundles
    assert first.reports == second.reports
    assert first.read_up_to < second.read_up_to


def test_an_alert_of_its_check_is_no_change_of_it(ingest: Port, tool: Tool) -> None:
    # `hot` fires between the read and the report. That is no decision of anybody's.
    def somebody() -> None:
        ingest.store.append({"__name__": "temp"}, AT, 95.0)
        _something_else_ends(ingest)()

    change(ingest.store, {"hot": HOT_60})
    ingest.meanwhile.append(somebody)
    files = [tool.file("hot.json", HOT_AT_70), tool.file("new.json", NEW_FILE)]
    assert tool.at(ingest, "define", *files).code == 0
    assert in_force(ingest.store).keys() == {"hot", "new"}


def test_it_reports_three_times_at_most(ingest: Port, tool: Tool) -> None:
    ingest.meanwhile += [_something_else_ends(ingest)] * 4
    file = tool.file("new.json", NEW_FILE)
    ran = tool.at(ingest, "define", file)
    ended = max(one.lsn for one in ingest.store.audit())
    assert (ran.code, ran.out) == (65, [])
    assert ran.err == [
        f"{file}: check 'new': something ended at LSN {ended}, after what was read",
        "refused 3 times, each time over something else's end; run the command again",
        "nothing was written",
    ]
    assert len(ingest.meanwhile) == 1  # nobody was there to do the fourth
    assert in_force(ingest.store) == {}


# --- the connection ---------------------------------------------------------------------


def test_ingest_not_reached(tool: Tool, log: dict[str, int], data: Path) -> None:
    del log
    file = tool.file("cpu_high.json", CPU)
    before = on_disk(data)
    with socket_directory() as directory:
        port = Port(data, directory, never)
        ran = tool.at(port, "define", file)
        path = port.path
    assert ran == Ran(
        75,
        [],
        [
            f"socket {path}: `ingest` was not reached within 10 s (No such file or directory);"
            " nothing was written; start `ingest` and run the command again"
        ],
    )
    # It keeps looking for as long as it says, and leaves the machine alone between two looks.
    assert 9.0 <= port.now <= 10.0
    assert 10 <= len(port.paused) <= 200
    assert on_disk(data) == before


def test_a_time_that_is_over_before_the_first_try_sends_nothing(
    tool: Tool, log: dict[str, int]
) -> None:
    # The time is over at one reading of the clock after another. "Nothing was written" is said
    # only if nothing went out, and it is said if the time was over at once.
    del log
    file = tool.file("new.json", NEW_FILE)
    said = set()
    for readings in range(1, 8):
        with answering(Said(silent=True)) as port:
            count = itertools.count(1)

            def clock(
                port: AnsweringPort = port, count: Iterator[int] = count, readings: int = readings
            ) -> float:
                # It never stands still once the time is over, or a socket would wait for real.
                port.clock()
                at = next(count)
                return 0.0 if at <= readings and not port.frames else 10.0 * at

            where = ("--data", tool.data, "--socket", port.path)
            ran = tool.run("define", file, *where, clock=clock, sleep=lambda _: None)
            port.clock()
            assert (ran.code, ran.out) == (75, [])
            nothing = "; nothing was written; start `ingest`" in ran.err[0]
            assert not (nothing and port.frames), readings
            said.add(nothing)
    assert said == {True, False}


def test_a_socket_nobody_listens_at_is_an_ingest_not_reached(
    tool: Tool, log: dict[str, int], data: Path
) -> None:
    # What a kill leaves behind.
    with port_over(data) as port:
        port.stop()
        ran = tool.at(port, "remove", "hot")
    assert ran.code == 75
    assert "was not reached within 10 s (Connection refused); nothing was written" in ran.err[0]
    assert log.keys() == {"hot", "cpu_high"}


def test_an_ingest_that_comes_meanwhile_is_waited_for(
    tool: Tool, log: dict[str, int], data: Path
) -> None:
    with port_over(data) as port:
        port.stop()
        port.pauses += [lambda: None, lambda: None, port.start]
        ran = tool.at(port, "define", tool.file("cpu_high.json", CPU))
    assert ran == Ran(0, [f"unchanged {CPU_90_IDENTITY} at LSN {log['cpu_high']}"], [])


def test_a_log_that_ingest_is_only_making_is_waited_for(tool: Tool, data: Path) -> None:
    # `docker compose up -d`, and at once `checks define`: there is no audit to read yet, and
    # then one without its header.
    data.mkdir()
    with socket_directory() as directory:
        port = Port(data, directory, lambda _: pytest.fail("no check"))

        def half_made() -> None:
            (data / "audit.log").touch()

        def made() -> None:
            (data / "audit.log").unlink()
            port.start()

        port.pauses += [lambda: None, half_made, lambda: None, made]
        try:
            ran = tool.at(port, "remove", "hot")
        finally:
            port.stop()
    assert ran.code == 65
    assert ran.err[0] == "hot: no check of this name is in force"


def test_a_data_directory_without_a_log_is_said_after_the_wait(tool: Tool, data: Path) -> None:
    data.mkdir()
    with socket_directory() as directory:
        port = Port(data, directory, never)
        ran = tool.at(port, "define", tool.file("hot.json", HOT))
    assert ran == Ran(
        75,
        [],
        [
            f"data directory {data}: no log there after 10 s, nothing was sent; start `ingest`"
            " on it and run the command again"
        ],
    )
    assert 9.0 <= port.now <= 10.0
    assert list(data.iterdir()) == []


def _unknown(path: Path, why: str, *identities: str) -> Ran:
    line = f"socket {path}: no answer ({why}) for {', '.join(identities)}:"
    return Ran(75, [], [f"{line} not known whether it was written; {LOOK}"])


def test_the_stream_ended_before_the_answer(tool: Tool, log: dict[str, int]) -> None:
    del log
    files = [tool.file("cpu.json", CPU), tool.file("hot.json", HOT_AT_70)]
    with answering(*[Said(ends=True)] * 1_000) as port:
        ran = tool.at(port, "define", *files)
        assert ran == _unknown(port.path, "the stream ended", CPU_90_IDENTITY, HOT_70_IDENTITY)
        assert 9.0 <= port.now <= 10.0
        # The identical bundle each time, on a connection of its own.
        assert 10 <= port.connections == len(port.frames) <= 200
        assert len({frame for _, frame in port.frames}) == 1


@pytest.mark.parametrize(
    "first",
    [
        pytest.param(Said(ends=True), id="the bundle was read"),
        pytest.param(Said(reset=True), id="the bundle was not read"),
        pytest.param(Said(Owed.Summary(0, 0), ends=True), id="the state was told"),
        pytest.param(Said(encode(Accepted(1, (900,)))[:20], ends=True), id="half an answer"),
        pytest.param(Said(StreamEnded(1, "version"), ends=True), id="a last word about no frame"),
        pytest.param(Said(StreamEnded(77, "?"), ends=True), id="a code it does not know"),
    ],
)
def test_a_stream_that_ends_at_any_moment_is_followed_by_another(
    tool: Tool, log: dict[str, int], first: Said
) -> None:
    del log
    with answering(first, Accepted(1, (900,))) as port:
        ran = tool.at(port, "define", tool.file("new.json", NEW_FILE))
        assert port.connections == 2
    assert ran == Ran(0, [f"defined {NEW_IDENTITY} at LSN 900"], [])


def test_the_last_word_of_the_stream_is_shown(tool: Tool, log: dict[str, int]) -> None:
    del log
    with answering(*[Said(StreamEnded(1, "version 1 is unknown"), ends=True)] * 1_000) as port:
        ran = tool.at(port, "remove", "hot")
        why = "the stream ended: version 1 is unknown"
        assert ran == _unknown(port.path, why, HOT_60_IDENTITY)


def test_a_silent_ingest_has_10_s_in_all(tool: Tool, log: dict[str, int]) -> None:
    del log
    with answering(Said(ends=True), Said(silent=True)) as port:
        ran = tool.at(port, "define", tool.file("new.json", NEW_FILE))
        assert ran == _unknown(port.path, "none within 10 s", NEW_IDENTITY)
        assert port.connections == 2


def test_a_bundle_after_a_refused_one_has_only_the_time_that_is_left(
    tool: Tool, log: dict[str, int]
) -> None:
    # Each answer takes 6 s, so the second would come 12 s after the first bundle went out.
    del log
    with answering(_refused(1, 19, 9_000), Accepted(1, (9_000,))) as port:

        def clock() -> float:
            port.clock()
            return 6.0 * len(port.frames)

        where = ("--data", tool.data, "--socket", port.path)
        file = tool.file("new.json", NEW_FILE)
        ran = tool.run("define", file, *where, clock=clock, sleep=never)
        assert len(port.frames) == 2
        assert ran == _unknown(port.path, "none within 10 s", NEW_IDENTITY)


def test_the_last_connection_has_only_the_time_that_is_left(
    tool: Tool, log: dict[str, int]
) -> None:
    # It is made after 2 s and answered 10.5 s after the start, too late: it has no 10 s of its
    # own.
    del log
    with answering(*[Said(ends=True)] * 20, Accepted(1, (900,))) as port:

        def clock() -> float:
            port.clock()
            if not port.answers:
                port.now = 10.5
            return port.now

        def sleep(seconds: float) -> None:
            port.now += seconds

        where = ("--data", tool.data, "--socket", port.path)
        file = tool.file("new.json", NEW_FILE)
        ran = tool.run("define", file, *where, clock=clock, sleep=sleep)
        assert ran == _unknown(port.path, "none within 10 s", NEW_IDENTITY)


def test_a_kill_before_the_bundle_is_read_costs_a_connection(
    ingest: Port, tool: Tool, data: Path
) -> None:
    ingest.unread = 2
    ran = tool.at(ingest, "define", tool.file("hot.json", HOT))
    lsn = in_force(ingest.store)["hot"]
    assert ran == Ran(0, [f"defined {HOT_60_IDENTITY} at LSN {lsn}"], [])
    assert len(records_of(data)) == 1


def test_a_kill_after_the_write_is_no_second_write(ingest: Port, tool: Tool, data: Path) -> None:
    # Written, killed before the answer, started again a little later.
    ingest.unanswered = 1
    ingest.pauses += [ingest.stop, lambda: None, ingest.start]
    ran = tool.at(ingest, "define", tool.file("hot.json", HOT))
    lsn = in_force(ingest.store)["hot"]
    assert ran == Ran(0, [f"defined {HOT_60_IDENTITY} at LSN {lsn}"], [])
    assert len(records_of(data)) == 1
    first, second = ingest.bundles
    assert first == second


def test_whenever_the_time_is_over_what_is_said_is_so(
    tool: Tool, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # The first bundle meets a 19 and the second an end of the stream, so the command reads the
    # clock in each of its steps. The time is over at one reading of the clock after another.
    file = tool.file("new.json", NEW_FILE)
    seen = set()
    for last in itertools.count(1):
        data = tmp_path / str(last)
        with port_over(data) as port:
            ended = _something_else_ends(port)

            def first(port: Port = port, ended: Callable[[], None] = ended) -> None:
                ended()
                port.unread = 1

            port.meanwhile.append(first)
            readings = itertools.count(1)

            def clock(
                port: Port = port, readings: Iterator[int] = readings, last: int = last
            ) -> float:
                if next(readings) == last:
                    port.now += 11.0
                return port.clock()

            where = ("--data", data, "--socket", port.path)
            ran = Tool(tool.directory, data, capsys).run(
                *("define", file, *where), clock=clock, sleep=port.sleep
            )
            written = in_force(port.store).keys() == {"new"}
            over = next(readings) > last
        said = " ".join((*ran.out, *ran.err))
        if ran.code == 0:
            assert written
            seen.add("defined")
        else:
            assert ran.code == 75
            seen.add("nothing was written" if "nothing was written" in said else "not known")
            assert not (written and "nothing was written" in said), last
            assert ("nothing was written" in said) != ("not known whether" in said)
        if not over:
            assert ran.code == 0  # it had all the time it needs
            break
    assert seen == {"defined", "nothing was written", "not known"}


def test_a_removal_whose_answer_was_lost_has_the_lsn_of_the_audit(ingest: Port, tool: Tool) -> None:
    # The repeat is answered with 0: there is nothing in force to remove.
    change(ingest.store, {"hot": HOT_60})
    ingest.unanswered = 1
    ran = tool.at(ingest, "remove", "hot")
    lsn = max(one.lsn for one in ingest.store.audit())
    assert ran == Ran(0, [f"removed {HOT_60_IDENTITY} at LSN {lsn}"], [])


def test_a_change_after_a_write_that_was_not_answered_is_not_undone(
    ingest: Port, tool: Tool
) -> None:
    # The tool's own definition is news too by then, so it cannot say that nothing was written.
    ingest.unanswered = 1
    ingest.pauses.append(lambda: change(ingest.store, {"hot": HOT_65}))
    file = tool.file("hot.json", HOT)
    ran = tool.at(ingest, "define", file)
    lsn = in_force(ingest.store)["hot"]
    assert ran == Ran(
        65,
        [],
        [
            f"{file}: check 'hot' was changed meanwhile: {HOT_65_IDENTITY} is in force,"
            f" defined at LSN {lsn}",
            f"an earlier try got no answer: not known whether it was written; {LOOK}",
            "run the command again if it is still wanted",
        ],
    )


def _refused(place: int, code: int, lsn: int = 0, text: str = "", up_to: int = 1) -> Refused:
    return Refused(up_to, (BundleRefusal(place, code, lsn, text),))


def test_a_refused_bundle_whose_next_is_never_sent_is_not_in_doubt(
    tool: Tool, log: dict[str, int]
) -> None:
    # Refused with 19, and `ingest` is gone when the tool comes back with its new reading.
    del log
    file = tool.file("new.json", NEW_FILE)
    with answering(_refused(1, 19, 10_000)) as port:

        def clock() -> float:
            now = port.clock()
            if not port.answers:
                port.path.unlink(missing_ok=True)
            return now

        def sleep(seconds: float) -> None:
            port.now += seconds

        where = ("--data", tool.data, "--socket", port.path)
        ran = tool.run("define", file, *where, clock=clock, sleep=sleep)
        assert port.connections == 1
    assert ran.code == 75
    assert "(No such file or directory); nothing was written; start `ingest`" in ran.err[0]


# --- what `ingest` says -----------------------------------------------------------------


def test_every_reason_is_printed_with_its_file(tool: Tool, log: dict[str, int]) -> None:
    # The place in the bundle is the tool's own business. From the 101st on there is no text.
    del log
    files = [tool.file(f"{name}.json", _temp(name, 1)) for name in ("a", "b", "c")]
    refusals = (
        BundleRefusal(1, 16, 0, "another definition of a@1 is in force"),
        BundleRefusal(3, 16, 0, ""),
    )
    with answering(Refused(3, refusals)) as port:
        ran = tool.at(port, "define", *files)
    assert ran == Ran(
        65,
        [],
        [
            f"{files[0]}: another definition of a@1 is in force",
            f"{files[2]}: refused with code 16",
            "nothing was written",
        ],
    )


@pytest.mark.parametrize("code", [16, 17, 18, 99])
def test_a_refusal_that_a_new_reading_does_not_mend_stops_it(
    tool: Tool, log: dict[str, int], code: int
) -> None:
    # Beside one that it might, and with a code that is not known too.
    del log
    refusals = BundleRefusal(1, 15, 900, "another"), BundleRefusal(2, code, 0, "no room")
    with answering(Refused(2, refusals)) as port:
        ran = tool.at(port, "remove", "hot", "cpu_high")
        assert port.connections == 1
    assert ran == Ran(65, [], ["hot: another", "cpu_high: no room", "nothing was written"])


def test_too_many_pairs_name_the_file_and_a_command_for_each_then_passes(
    ingest: Port, tool: Tool, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Each of the two takes both series, and three pairs may come at once.
    for host in "ab":
        ingest.store.append({"__name__": "temp", "host": host}, AT, 1.0)
    at_most_pairs(monkeypatch, 3)
    files = [tool.file("hot.json", HOT), tool.file("new.json", NEW_FILE)]
    ran = tool.at(ingest, "define", *files)
    [bundle] = ingest.bundles  # and not sent again
    [refusal] = ingest.store.report_bundle(bundle)
    assert isinstance(refusal, BundleRefusal)
    assert ran == Ran(65, [], [f"{files[1]}: {refusal.text}", "nothing was written"])
    assert in_force(ingest.store) == {}
    assert [tool.at(ingest, "define", file).code for file in files] == [0, 0]
    assert in_force(ingest.store).keys() == {"hot", "new"}


def test_a_log_that_is_not_the_one_read_stops_it(
    tool: Tool, log: dict[str, int], data: Path
) -> None:
    # Another log, or one that lacks the end of what was read. A new reading would read the
    # same files again.
    del log
    with answering(_refused(1, 20, 0, "why")) as port:
        ran = tool.at(port, "define", tool.file("new.json", NEW_FILE))
        assert port.connections == 1
        file = tool.directory / "new.json"
        advice = f"is {data} the data directory of the `ingest` at {port.path}?"
        assert ran == Ran(65, [], [f"{file}: why", advice, "nothing was written"])


def test_the_socket_of_another_shard_changes_nothing_there(
    ingest: Port, tool: Tool, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # `hot` is in force in both, and a removal meant for one is sent to the other.
    change(ingest.store, {"hot": HOT_60})
    other = tmp_path / "other"
    with port_over(other) as port:
        change(port.store, {"hot": HOT_60})
    ran = Tool(tool.directory, other, capsys).at(ingest, "remove", "hot")
    assert (ran.code, ran.out) == (65, [])
    advice = f"is {other} the data directory of the `ingest` at {ingest.path}?"
    assert ran.err[1:] == [advice, "nothing was written"]
    assert in_force(ingest.store).keys() == {"hot"}


def test_a_directory_put_back_from_a_copy_stops_it(
    tool: Tool, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # `ingest` runs on the copy, and the tool reads the directory that went on after it: one
    # LOG_ID, and an end that the copy does not have. `hot` was defined before the copy.
    went_on, copy = tmp_path / "went on", tmp_path / "copy"
    went_on.mkdir()
    with Shard(went_on) as shard:
        change(shard.start(), {"hot": HOT_60})
    shutil.copytree(went_on, copy)
    with Shard(went_on) as shard:
        change(shard.start(), {"up": UP})
    file = tool.file("hot.json", HOT_AT_70)
    there = Tool(tool.directory, went_on, capsys)
    with port_over(copy) as port:
        for asked, label in (("define", file), file), (("remove", "hot"), "hot"):
            port.bundles.clear()
            ran = there.at(port, *asked)
            assert (ran.code, ran.out) == (65, [])
            assert ran.err[0].startswith(f"{label}: ")
            advice = f"is {went_on} the data directory of the `ingest` at {port.path}?"
            assert ran.err[1:] == [advice, "nothing was written"]
            assert len(port.bundles) == 1
        assert [*in_force(port.store)] == ["hot"]
    assert len(records_of(copy)) == 1


@pytest.mark.parametrize("above", [-1, 0, 1])
def test_an_end_since_the_reading_is_met_with_a_new_one(
    tool: Tool, log: dict[str, int], above: int
) -> None:
    # Whatever LSN it is said to have: what 19 means is `ingest`'s to say.
    ended = max(log.values()) + above
    with answering(_refused(1, 19, ended, "ended"), Accepted(1, (9_000,))) as port:
        ran = tool.at(port, "define", tool.file("new.json", NEW_FILE))
        assert port.connections == 2
    assert ran == Ran(0, [f"defined {NEW_IDENTITY} at LSN 9000"], [])


@pytest.mark.parametrize("unanswered", [False, True])
@pytest.mark.parametrize(
    ("becomes", "code", "said"),
    [
        pytest.param("a link to itself", 70, "Too many levels of symbolic links", id="unreadable"),
        pytest.param("gone", 65, "audit.log can't be followed: audit.log is gone", id="gone"),
    ],
)
def test_an_audit_that_fails_after_a_refusal_leaves_the_fate_told(
    tool: Tool,
    log: dict[str, int],
    data: Path,
    *,
    unanswered: bool,
    becomes: str,
    code: int,
    said: str,
) -> None:
    # The reading that a 19 asks for fails. What became of the bundle is known all the same.
    del log
    path = data / "audit.log"
    first = [Said(ends=True)] if unanswered else []
    with answering(*first, _refused(1, 19, 9_000, "ended")) as port:

        def clock() -> float:
            if port.frames and path.is_file():
                path.unlink()
                if becomes != "gone":
                    path.symlink_to(path)
            return port.clock()

        def sleep(seconds: float) -> None:
            port.now += seconds

        where = ("--data", data, "--socket", port.path)
        ran = tool.run("define", tool.file("new.json", NEW_FILE), *where, clock=clock, sleep=sleep)
    assert (ran.code, ran.out) == (code, [])
    line, fate = ran.err
    assert line.startswith(f"data directory {data}: ")
    assert said in line
    unknown = f"an earlier try got no answer: not known whether it was written; {LOOK}"
    assert fate == (unknown if unanswered else "nothing was written")


def test_news_is_of_every_check_of_the_bundle_not_only_of_the_refused(
    ingest: Port, tool: Tool
) -> None:
    # Only `up` is refused: somebody has defined `new` just as it is asked for. It is news all
    # the same, as it is for whoever asked to say if it is still wanted.
    files = [tool.file("up.json", _temp("up", 1)), tool.file("new.json", NEW_FILE)]

    def somebody() -> None:
        change(ingest.store, {"new": NEW})
        change(ingest.store, {"hot": HOT_60})
        change(ingest.store, {"hot": None})

    ingest.meanwhile.append(somebody)
    ran = tool.at(ingest, "define", *files)
    lsn = in_force(ingest.store)["new"]
    assert ran == Ran(
        65,
        [],
        [
            f"{files[1]}: check 'new' was changed meanwhile: {NEW_IDENTITY} is in force,"
            f" defined at LSN {lsn}",
            "nothing was written",
            "run the command again if it is still wanted",
        ],
    )
    assert len(ingest.bundles) == 1


def test_a_bundle_refused_in_the_end_is_not_in_doubt_for_one_before_it(
    tool: Tool, log: dict[str, int]
) -> None:
    # The first got no answer at first, and then its refusal: it was not written. The second is
    # another bundle, of a new reading, and got its answer at once.
    del log
    answers = Said(ends=True), _refused(1, 19, 9_000, "ended"), _refused(1, 17, text="no")
    with answering(*answers) as port:
        file = tool.file("new.json", NEW_FILE)
        ran = tool.at(port, "define", file)
        assert port.connections == 3
    assert ran == Ran(65, [], [f"{file}: no", "nothing was written"])


@pytest.mark.parametrize(
    "answer",
    [
        pytest.param(Accepted(1, ()), id="too few LSNs"),
        pytest.param(Accepted(1, (5, 6)), id="too many LSNs"),
        pytest.param(Accepted(2, (5,)), id="accepted up to another number"),
        pytest.param(_refused(1, 16, up_to=2), id="refused up to another number"),
        pytest.param(_refused(2, 16), id="a place outside the bundle"),
        pytest.param(ack(1), id="ACKNOWLEDGED"),
    ],
)
def test_an_answer_that_is_not_to_the_bundle_is_none(
    tool: Tool, log: dict[str, int], answer: Frame
) -> None:
    # A bug on one side. What is not known is not asked for ever: one connection, closed.
    del log
    with answering(answer) as port:
        ran = tool.at(port, "define", tool.file("new.json", NEW_FILE))
        assert port.sees_the_end()
        assert port.connections == 1
        assert ran == _unknown(port.path, "its answer is not one to this bundle", NEW_IDENTITY)


def test_an_answer_that_cannot_be_read_is_none(tool: Tool, log: dict[str, int]) -> None:
    del log
    with answering(b"\xff" * 64) as port:
        ran = tool.at(port, "define", tool.file("new.json", NEW_FILE))
        assert port.connections == 1
    assert ran.code == 75
    assert "no answer (its answer cannot be read: " in ran.err[0]
    assert ran.err[0].endswith(f"for {NEW_IDENTITY}: not known whether it was written; {LOOK}")


@pytest.mark.parametrize("code", [2, 3, 4])
def test_a_bundle_that_ended_the_stream_is_not_sent_again(
    tool: Tool, log: dict[str, int], code: int
) -> None:
    del log
    with answering(Said(StreamEnded(code, "a bad body"), ends=True)) as port:
        ran = tool.at(port, "define", tool.file("new.json", NEW_FILE))
        assert port.connections == 1
        assert ran == Ran(
            70,
            [],
            [
                f"socket {port.path}: `ingest` cannot read the bundle of {NEW_IDENTITY}: a bad body",
                "nothing was written; this is a bug, or two versions of gregoreo",
            ],
        )


def test_a_bundle_that_ends_the_stream_after_a_lost_answer_is_in_doubt(
    tool: Tool, log: dict[str, int]
) -> None:
    # Another `ingest` has come up, of another version. The one before it may have written.
    del log
    with answering(Said(ends=True), Said(StreamEnded(4, "a bad body"), ends=True)) as port:
        ran = tool.at(port, "define", tool.file("new.json", NEW_FILE))
        assert port.connections == 2
        assert ran == Ran(
            70,
            [],
            [
                f"socket {port.path}: `ingest` cannot read the bundle of {NEW_IDENTITY}: a bad body",
                "an earlier try got no answer: not known whether it was written;"
                f" {LOOK}; this is a bug, or two versions of gregoreo",
            ],
        )


@pytest.mark.parametrize("audit", ["empty", "gone", "damaged", "a directory", "unreadable"])
def test_a_removal_is_told_although_the_audit_does_not_say_its_lsn(
    tool: Tool, log: dict[str, int], data: Path, audit: str
) -> None:
    # It is accepted and that is what counts, whatever became of the audit since it was read.
    del log
    path = data / "audit.log"
    first = path.stat().st_size
    with Shard(data) as shard:
        change(shard.start(), {"new": NEW})
    whole = path.read_bytes()
    with answering(Accepted(1, (0,))) as port:

        def clock() -> float:
            if port.connections == 1 and path.is_file() and path.read_bytes() == whole:
                path.unlink()
                if audit == "empty":
                    path.touch()
                elif audit == "damaged":  # and what stands after the damage is whole
                    damaged = bytearray(whole)
                    damaged[first - 5] ^= 0xFF
                    path.write_bytes(damaged)
                elif audit == "a directory":
                    path.mkdir()
                elif audit == "unreadable":
                    path.symlink_to(path)
            return port.clock()

        where = ("--data", data, "--socket", port.path)
        ran = tool.run("remove", "hot", *where, clock=clock, sleep=never)
    assert not path.is_file() or path.read_bytes() != whole
    assert ran == Ran(0, [f"removed {HOT_60_IDENTITY}"], [])


def test_a_removal_before_the_reading_is_not_told_as_this_one(tool: Tool, data: Path) -> None:
    # `hot` was removed once, long ago, and defined again. The audit does not say yet that it is
    # removed now, and the old LSN would be a wrong answer.
    with open_disk_store(data, clock=lambda: AT) as store:
        for definition in (HOT_60, None, HOT_60):
            change(store, {"hot": definition})
    with answering(Accepted(1, (0,))) as port:
        ran = tool.at(port, "remove", "hot")
    assert ran == Ran(0, [f"removed {HOT_60_IDENTITY}"], [])


# --- a check that cannot run --------------------------------------------------------------


class Raises(Fed):
    """Fails as it is told of a series."""

    @override
    def apply(self, entry: Recorded[DomainEvent]) -> None:
        if isinstance(entry.event, SeriesDefined):
            raise KeyError("no series is good enough")
        super().apply(entry)


def test_a_check_quarantined_at_once_is_exit_0_with_the_problem_on_stderr(
    tool: Tool, data: Path
) -> None:
    # `new` was quarantined before, by somebody's bundle: nothing about this one.
    with port_over(data, Lives(hot=[Raises], new=[Raises])) as port:
        port.store.append({"__name__": "temp"}, AT, 1.0)
        change(port.store, {"new": NEW})
        file = tool.file("hot.json", HOT)
        ran = tool.at(port, "define", file)
        lsn = in_force(port.store)["hot"]
        told = [
            f"quarantined {HOT_60_IDENTITY}: KeyError: 'no series is good enough';"
            " it judges nothing until it is redefined or removed"
        ]
        assert ran == Ran(0, [f"defined {HOT_60_IDENTITY} at LSN {lsn}"], told)
        # And again when it is asked for again, as it is still so.
        again = tool.at(port, "define", file)
        assert again == Ran(0, [f"unchanged {HOT_60_IDENTITY} at LSN {lsn}"], told)


def test_every_check_quarantined_at_once_is_told(tool: Tool, data: Path) -> None:
    with port_over(data, Lives(hot=[Raises], up=[Raises])) as port:
        for name in ("temp", "up"):
            port.store.append({"__name__": name}, AT, 1.0)
        up = {"type": "threshold", "name": "up", "matcher": {"__name__": "up"}, "threshold": 0.5}
        ran = tool.at(port, "define", tool.file("hot.json", HOT), tool.file("up.json", up))
    assert ran.code == 0
    assert sorted(line.split("@")[0] for line in ran.err) == ["quarantined hot", "quarantined up"]


def test_a_problem_that_is_over_or_of_another_is_not_told(tool: Tool, log: dict[str, int]) -> None:
    del log
    down = ErrorValue("OSError", "down")
    delivery = Problem(700, "delivery_failed", "deliver", 700, AT, down, None)
    opened, closed = ProblemOpen(delivery, 0), ProblemClosed(700)
    said = Said(opened, closed, Owed.Summary(3, 400), Accepted(1, (900,)))
    with answering(said) as port:
        ran = tool.at(port, "define", tool.file("new.json", NEW_FILE))
    assert ran == Ran(0, [f"defined {NEW_IDENTITY} at LSN 900"], [])


def test_what_is_told_of_problems_is_what_stands_at_the_answer(
    tool: Tool, log: dict[str, int]
) -> None:
    # Two quarantines of the two checks: one is told and taken back, beside one never told of.
    # And a problem of another kind that names a check is no quarantine.
    del log
    why = ErrorValue("KeyError", "gone")
    up = {"type": "threshold", "name": "up", "matcher": {"__name__": "up"}, "threshold": 0.5}
    opened = [
        ProblemOpen(Problem(at, "check_quarantined", identity, at, AT, why, None), 0)
        for at, identity in ((700, NEW_IDENTITY), (800, UP_IDENTITY))
    ]
    other = ProblemOpen(Problem(810, "delivery_failed", NEW_IDENTITY, 810, AT, why, None), 0)
    closed = ProblemClosed(700), ProblemClosed(9)
    with answering(Said(*opened, other, *closed, Accepted(2, (900, 900)))) as port:
        ran = tool.at(port, "define", tool.file("new.json", NEW_FILE), tool.file("up.json", up))
    assert (ran.code, len(ran.out)) == (0, 2)
    assert ran.err == [
        f"quarantined {UP_IDENTITY}: KeyError: gone; it judges nothing until it is redefined or removed"
    ]


# --- list -----------------------------------------------------------------------------


def test_list_prints_each_check_in_the_order_of_names(tool: Tool, log: dict[str, int]) -> None:
    # `ingest` is down, and nobody misses it.
    lines = [
        f"{CPU_90_IDENTITY} at LSN {log['cpu_high']}",
        f"{HOT_60_IDENTITY} at LSN {log['hot']}",
    ]
    assert tool.list() == Ran(0, lines, [])
    ran = tool.list("--json")
    assert (ran.code, ran.err) == (0, [])
    assert json.loads("\n".join(ran.out)) == [
        {
            "check": "cpu_high",
            "version": CPU_90_IDENTITY.removeprefix("cpu_high@"),
            "lsn": log["cpu_high"],
        },
        {"check": "hot", "version": HOT_60_IDENTITY.removeprefix("hot@"), "lsn": log["hot"]},
    ]
    assert ran.out[:3] == ["[", "  {", '    "check": "cpu_high",']  # pretty-printed


def test_list_of_a_shard_with_no_check_says_so_on_stderr(tool: Tool, data: Path) -> None:
    with open_disk_store(data, clock=lambda: AT) as store:
        change(store, {"hot": HOT_60})
        change(store, {"hot": None})
    said = [f"no check is in force in {data}"]
    assert tool.list() == Ran(0, [], said)
    assert tool.list("--json") == Ran(0, ["[]"], said)  # still JSON for whoever parses it


def test_list_before_ingest_made_a_log_says_so(tool: Tool, data: Path) -> None:
    data.mkdir()
    said = [f"no audit log in {data} yet"]
    assert tool.list() == Ran(0, [], said)
    assert tool.list("--json") == Ran(0, ["[]"], said)


def test_list_without_the_audit_says_nothing_of_the_log(
    tool: Tool, log: dict[str, int], data: Path
) -> None:
    # The log is there, and has checks in force. Whoever lost the audit must not read that there
    # are none.
    del log
    (data / "audit.log").unlink()
    assert list(data.glob("wal/*"))
    assert tool.list() == Ran(0, [], [f"no audit log in {data} yet"])


# --- names and terminals --------------------------------------------------------------------


@pytest.mark.parametrize(
    "name", ["cpu high", 'the "hot" one', "it's", "żółć 😀", "hot@b", "-", "a\\b"]
)
def test_a_name_is_printed_as_it_is_typed(ingest: Port, tool: Tool, name: str) -> None:
    ran = tool.at(ingest, "define", tool.file("a.json", _temp(name, 1)))
    [line] = ran.out
    assert line.startswith(f"defined {name}@")
    assert tool.list().out == [line.removeprefix("defined ")]
    assert f'    "check": {json.dumps(name, ensure_ascii=False)},' in tool.list("--json").out
    assert tool.at(ingest, "remove", name).out[0].startswith(f"removed {name}@")


def test_a_name_cannot_write_to_the_terminal(ingest: Port, tool: Tool) -> None:
    # A line break would forge a line of the tool's own, an escape sequence colour or erase it.
    name = "a\nremoved b\x1b[2K\x7f\u202e"
    file = tool.file("a.json", _temp(name, 1))
    shown = "a\\nremoved b\\x1b[2K\\x7f\\u202e"
    [line] = tool.at(ingest, "define", file).out
    assert line.startswith(f"defined {shown}@")
    assert tool.list().out == [line.removeprefix("defined ")]
    ran = tool.at(ingest, "remove", f"{name}!")
    assert ran.err[0] == f"{shown}!: no check of this name is in force"
    # In JSON's own spelling there, for whoever parses it.
    answer = "".join(tool.list("--json").out)
    assert answer.isprintable()
    assert json.loads(answer)[0]["check"] == name


def test_the_reader_of_the_output_may_be_gone(
    ingest: Port, tool: Tool, monkeypatch: pytest.MonkeyPatch
) -> None:
    # `… | head -0`. What was written is written, and the exit code says what became of it.
    file = tool.file("hot.json", HOT)
    reading, writing = os.pipe()
    os.close(reading)
    with open(writing, "w") as gone, monkeypatch.context() as patched:
        patched.setattr(sys, "stdout", gone)
        ran = tool.at(ingest, "define", file)
        listed = tool.list()
    assert (ran, listed) == (Ran(0, [], []), Ran(0, [], []))
    assert in_force(ingest.store).keys() == {"hot"}


def test_a_reader_that_is_gone_costs_no_descriptor(
    tool: Tool, log: dict[str, int], monkeypatch: pytest.MonkeyPatch
) -> None:
    del log
    reading, writing = os.pipe()
    os.close(reading)
    with open(writing, "w") as gone, monkeypatch.context() as patched:
        patched.setattr(sys, "stdout", gone)
        before = len(os.listdir("/proc/self/fd"))
        assert tool.list() == Ran(0, [], [])
        assert len(os.listdir("/proc/self/fd")) == before


def test_an_output_that_fails_changes_no_exit_code(
    ingest: Port, tool: Tool, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A full disk. The check is defined, and a script that reads 1 would define it again. The
    # file is closed here as Python closes it at its end, and that must not fail once more.
    file = tool.file("hot.json", HOT)
    with open("/dev/full", "w") as full, monkeypatch.context() as patched:
        patched.setattr(sys, "stdout", full)
        ran = tool.at(ingest, "define", file)
    assert ran == Ran(0, [], ["the output failed: No space left on device"])
    assert in_force(ingest.store).keys() == {"hot"}


def test_an_output_nothing_can_be_written_to_is_told_in_python_s_words(
    tool: Tool, log: dict[str, int], monkeypatch: pytest.MonkeyPatch
) -> None:
    # Python refuses this one itself, so there is no error of the system to name.
    del log
    with open("/dev/null") as only_read, monkeypatch.context() as patched:
        patched.setattr(sys, "stdout", only_read)
        assert tool.list() == Ran(0, [], ["the output failed: not writable"])


def test_an_output_that_fails_hides_nothing_else_there_is_to_tell(
    tool: Tool, data: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data.mkdir()
    with monkeypatch.context() as patched:
        patched.setattr(sys, "stdout", None)
        ran = tool.list()
    none, failed = ran.err
    assert (ran.code, none) == (0, f"no audit log in {data} yet")
    assert failed.startswith("the output failed: ")


def test_an_output_that_was_closed_changes_no_exit_code(
    ingest: Port, tool: Tool, monkeypatch: pytest.MonkeyPatch
) -> None:
    # `>&-`: Python has no sys.stdout then.
    file = tool.file("hot.json", HOT)
    with monkeypatch.context() as patched:
        patched.setattr(sys, "stdout", None)
        ran = tool.at(ingest, "define", file)
        listed = [tool.list(), tool.list("--json")]
    for one in (ran, *listed):
        assert (one.code, one.out) == (0, [])
        [line] = one.err
        assert line.startswith("the output failed: ")
    assert in_force(ingest.store).keys() == {"hot"}


@pytest.mark.parametrize("closed", [False, True])
def test_an_error_that_cannot_be_told_keeps_its_exit_code(
    tool: Tool, log: dict[str, int], monkeypatch: pytest.MonkeyPatch, *, closed: bool
) -> None:
    del log
    with open("/dev/full", "w") as full, monkeypatch.context() as patched:
        patched.setattr(sys, "stderr", None if closed else full)
        where = ("--data", tool.data, "--socket", tool.directory / "s")
        ran = tool.run("remove", "nobody", *where, clock=lambda: 0.0, sleep=never)
    assert ran == Ran(65, [], [])


def test_what_the_encoding_of_the_output_lacks_is_escaped(
    ingest: Port, tool: Tool, monkeypatch: pytest.MonkeyPatch
) -> None:
    # LC_ALL=C, or a file in latin-1. JSON keeps its own spelling of the same.
    name = "żó 😀"
    file = tool.file("a.json", _temp(name, 1))
    written = []
    for given in (["define", file], ["list"], ["list", "--json"]):
        with monkeypatch.context() as patched:
            output = io.TextIOWrapper(io.BytesIO(), encoding="ascii")
            patched.setattr(sys, "stdout", output)
            ran = tool.at(ingest, *given) if "define" in given else tool.list(*given[1:])
            assert ran == Ran(0, [], [])
            output.seek(0)
            written.append(output.read())
    defined, listed, as_json = written
    assert defined.startswith("defined \\u017c\\xf3 \\U0001f600@")
    assert listed == defined.removeprefix("defined ")
    assert json.loads(as_json)[0]["check"] == name


def test_an_output_without_an_encoding_lacks_nothing(
    ingest: Port, tool: Tool, monkeypatch: pytest.MonkeyPatch
) -> None:
    # One in memory: it takes text as it is.
    file = tool.file("a.json", _temp("żó", 1))
    with monkeypatch.context() as patched:
        output = io.StringIO()
        patched.setattr(sys, "stdout", output)
        assert tool.at(ingest, "define", file) == Ran(0, [], [])
    assert output.getvalue().startswith("defined żó@")


# --- Ctrl-C ---------------------------------------------------------------------------------


def test_ctrl_c_before_anything_was_sent(tool: Tool, log: dict[str, int]) -> None:
    # `ingest` is away, and whoever waits for it has had enough.
    del log

    def sleep(_: float) -> None:
        raise KeyboardInterrupt

    where = ("--data", tool.data, "--socket", tool.directory / "s")
    file = tool.file("new.json", NEW_FILE)
    ran = tool.run("define", file, *where, clock=lambda: 0.0, sleep=sleep)
    assert ran == Ran(130, [], ["interrupted: nothing was written"])


def test_ctrl_c_while_the_answer_is_waited_for(tool: Tool, log: dict[str, int]) -> None:
    del log
    with answering(Said()) as port:

        def clock() -> float:
            now = port.clock()
            if port.frames:
                raise KeyboardInterrupt
            return now

        where = ("--data", tool.data, "--socket", port.path)
        ran = tool.run("define", tool.file("new.json", NEW_FILE), *where, clock=clock, sleep=never)
    assert ran == Ran(130, [], [f"interrupted: not known whether it was written; {LOOK}"])


def test_ctrl_c_as_the_last_byte_goes_out(
    ingest: Port, tool: Tool, monkeypatch: pytest.MonkeyPatch
) -> None:
    # `ingest` has the whole bundle from there on, and writes it with nobody left to tell.
    send = PortConnection.send

    def interrupted(connection: PortConnection, frame: FromClient) -> bool:
        send(connection, frame)
        raise KeyboardInterrupt

    file = tool.file("hot.json", HOT)
    with monkeypatch.context() as patched:
        patched.setattr(PortConnection, "send", interrupted)
        ran = tool.at(ingest, "define", file)
    assert ran == Ran(130, [], [f"interrupted: not known whether it was written; {LOOK}"])
    ingest.clock()
    assert in_force(ingest.store).keys() == {"hot"}


class Interrupted(io.StringIO):
    """An output at which Ctrl-C comes."""

    @override
    def write(self, text: str) -> int:
        raise KeyboardInterrupt


def test_ctrl_c_at_the_output(ingest: Port, tool: Tool, monkeypatch: pytest.MonkeyPatch) -> None:
    # `list` writes nothing, whenever it ends. A definition is written by then.
    file = tool.file("hot.json", HOT)
    with monkeypatch.context() as patched:
        patched.setattr(sys, "stdout", Interrupted())
        defined = tool.at(ingest, "define", file)
        listed = tool.list()
    assert defined == Ran(130, [], [f"interrupted: not known whether it was written; {LOOK}"])
    assert listed == Ran(130, [], ["interrupted: nothing was written"])


# --- arguments ----------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("arguments", "said"),
    [
        ([], "the following arguments are required: verb"),
        (["define", "--data", "d", "--socket", "s"], "the following arguments are required: FILE"),
        (["remove", "--data", "d", "--socket", "s"], "the following arguments are required: NAME"),
        (["define", "f", "--socket", "s"], "the following arguments are required: --data"),
        (["remove", "n", "--data", "d"], "the following arguments are required: --socket"),
        (["list"], "the following arguments are required: --data"),
        (
            ["define", "f", "--data", "d", "--socket", "s", "--bundles", "2"],
            "unrecognized arguments: --bundles 2",
        ),
    ],
)
def test_arguments_that_do_not_work_are_a_usage_error(
    tool: Tool, arguments: list[str], said: str
) -> None:
    ran = tool.run(*arguments, clock=never, sleep=never)
    assert (ran.code, ran.out) == (2, [])
    assert ran.err[0].startswith("usage: python -m gregoreo")
    assert ran.err[-1].endswith(f"error: {said}")


def test_the_options_may_stand_before_the_verb(ingest: Port, tool: Tool, data: Path) -> None:
    # So that a wrapper gives them, and whoever types gives the verb and the rest: compose.yaml.
    where = ["--data", data, "--socket", ingest.path]
    ran = tool.run(*where, "define", tool.file("n", NEW_FILE), clock=ingest.clock, sleep=never)
    lsn = in_force(ingest.store)["new"]
    assert ran == Ran(0, [f"defined {NEW_IDENTITY} at LSN {lsn}"], [])
    assert len(tool.run(*where, "list", clock=never, sleep=never).out) == 1


def test_a_socket_that_is_no_socket_is_a_usage_error(tool: Tool, log: dict[str, int]) -> None:
    del log
    file = tool.file("hot.json", HOT)
    where = ("define", file, "--data", tool.data, "--socket")
    ran = tool.run(*where, file, clock=lambda: 0.0, sleep=never)
    assert ran == Ran(2, [], [f"socket {file}: what is there is not a socket"])
    for long in Path("/", "s" * 107), Path("/", "ż" * 53 + "s"):
        ran = tool.run(*where, long, clock=lambda: 0.0, sleep=never)
        line = f"socket {long}: a socket's path is 107 bytes at most, this one is 108"
        assert ran == Ran(2, [], [line])


@pytest.mark.skipif(os.geteuid() == 0, reason="root connects to any socket")
def test_a_socket_that_is_not_ours_to_connect_to_is_a_usage_error(ingest: Port, tool: Tool) -> None:
    # At once: it will be no more ours in 10 s, and `ingest` runs already.
    file = tool.file("hot.json", HOT)
    ingest.path.chmod(0)
    where = ("--data", tool.data, "--socket", ingest.path)
    ran = tool.run("define", file, *where, clock=ingest.clock, sleep=never)
    assert ran == Ran(2, [], [f"socket {ingest.path}: Permission denied"])


@pytest.mark.skipif(os.geteuid() == 0, reason="root connects to any socket")
def test_a_socket_that_is_ours_no_more_leaves_the_doubt_told(ingest: Port, tool: Tool) -> None:
    # Written, and the `ingest` that is started next makes a socket for others.
    ingest.unanswered = 1
    ingest.pauses.append(lambda: ingest.path.chmod(0))
    ran = tool.at(ingest, "define", tool.file("hot.json", HOT))
    unknown = f"an earlier try got no answer: not known whether it was written; {LOOK}"
    assert ran == Ran(2, [], [f"socket {ingest.path}: Permission denied", unknown])


def test_the_longest_path_of_a_socket_works(tool: Tool, log: dict[str, int]) -> None:
    with socket_directory() as directory:
        path = directory / ("s" * (107 - len(os.fsencode(directory)) - 1))
        with socket.socket(socket.AF_UNIX) as listener:
            listener.bind(os.fsencode(path))
        times = itertools.count(0, 3)
        ran = tool.run(
            *("remove", "hot", "--data", tool.data, "--socket", path),
            clock=lambda: float(next(times)),
            sleep=lambda _: None,
        )
    assert ran.code == 75
    assert log


@pytest.mark.parametrize("verb", ["define", "remove", "list"])
def test_a_data_directory_that_cannot_be_used(tool: Tool, tmp_path: Path, verb: str) -> None:
    given: list[object] = [tool.file("hot.json", HOT)] if verb == "define" else ["hot"]
    given = [] if verb == "list" else given
    where = [] if verb == "list" else ["--socket", tmp_path / "s"]
    no_directory = tool.file("file", "")
    for data, why in [
        (tmp_path / "gone", "No such file or directory"),
        (no_directory, "Not a directory"),
    ]:
        ran = tool.run(verb, *given, "--data", data, *where, clock=lambda: 0.0, sleep=never)
        assert ran == Ran(2, [], [f"data directory {data}: {why}"])


@pytest.mark.skipif(os.geteuid() == 0, reason="root enters any directory")
def test_a_data_directory_that_may_not_be_entered(
    tool: Tool, log: dict[str, int], data: Path
) -> None:
    del log
    data.chmod(0)
    try:
        ran = tool.list()
    finally:
        data.chmod(0o700)
    assert ran == Ran(2, [], [f"data directory {data}: Permission denied"])


@pytest.mark.skipif(os.geteuid() == 0, reason="root reads any file")
def test_an_audit_that_is_not_ours_to_read_is_a_usage_error(
    tool: Tool, log: dict[str, int], data: Path
) -> None:
    del log
    (data / "audit.log").chmod(0)
    assert tool.list() == Ran(2, [], [f"data directory {data}: audit.log: Permission denied"])


@pytest.mark.parametrize("verb", ["define", "list"])
def test_a_damaged_audit_is_65(tool: Tool, log: dict[str, int], data: Path, verb: str) -> None:
    # Its first entry is damaged and the next is not. What was read before it could name a
    # definition that is in force no more, so nothing is made of it.
    first = (data / "audit.log").stat().st_size
    with Shard(data) as shard:
        change(shard.start(), {"new": NEW})
    whole = (data / "audit.log").read_bytes()
    damaged = bytearray(whole)
    damaged[first - 5] ^= 0xFF
    (data / "audit.log").write_bytes(damaged)
    given = [] if verb == "list" else [tool.file("hot.json", HOT), "--socket", data / "s"]
    ran = tool.run(verb, *given, "--data", data, clock=lambda: 0.0, sleep=never)
    assert (ran.code, ran.out) == (65, [])
    [line] = ran.err
    assert line.startswith(f"data directory {data}: audit.log can't be followed: ")
    assert log


@pytest.mark.parametrize("before", ["damaged elsewhere", "unreadable"])
def test_damage_that_is_not_the_same_at_the_second_look_is_70(
    tool: Tool,
    log: dict[str, int],
    data: Path,
    monkeypatch: pytest.MonkeyPatch,
    before: str,
) -> None:
    # A start of `ingest` changes the end of the file while it is read. So such damage is no
    # verdict on the audit, as 65 is, and what is told of it is what the last look met: not the
    # error of a disk that has answered since.
    path = data / "audit.log"
    ends = [path.stat().st_size]
    with Shard(data) as shard:
        store = shard.start()
        for one in ({"new": NEW}, {"up": UP}):
            change(store, one)
            ends.append(path.stat().st_size)
    whole = path.read_bytes()

    def damage(end: int) -> None:
        damaged = bytearray(whole)
        damaged[end - 5] ^= 0xFF
        path.unlink()
        path.write_bytes(damaged)

    if before == "unreadable":
        path.unlink()
        path.symlink_to(path)
    else:
        damage(ends[0])
    since = deque([lambda: damage(ends[1])])
    look = AuditFollower.poll

    def poll(follower: AuditFollower) -> list[AuditEntry]:
        found = look(follower)
        assert follower.doubt is not None
        if since:
            since.popleft()()
        return found

    monkeypatch.setattr(AuditFollower, "poll", poll)
    # The second write begins where the first ends.
    said = f"data directory {data}: audit.log: WAL corrupted at LSN {ends[0]}"
    assert tool.list() == Ran(70, [], [said])
    assert not since
    assert log
