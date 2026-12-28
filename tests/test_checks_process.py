"""`gregoreo checks` and `ingest` as real processes, by the clock of the machine: started,
killed and piped as a person at a terminal does it, alone and beside the gateway and `deliver`.
What each line says and when it is said is tests/test_checks_cli.py's.
"""

import contextlib
import functools
import itertools
import json
import os
import random
import re
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Iterator, Sequence
from pathlib import Path
from typing import Any

import pytest

from gregoreo.facts.domain import SampleAppended, SeriesDefined
from gregoreo.gateway.adapters.http.remote_write import TimeSeries
from tests.background import in_background
from tests.bundling import Read, on_disk, records_of
from tests.check_facts import HOT_60_IDENTITY, UP_IDENTITY
from tests.given_checks import File, check_from
from tests.ingest_process import (
    GREGOREO,
    ROOT,
    IngestProcess,
    answered,
    series,
    status,
    write,
)
from tests.port_client import socket_directory
from tests.proc import status as state_of
from tests.proc import until
from tests.shard_processes import CHECK, FIRES, ShardProcesses, delivered_once, fired, told
from tests.stores import audit_writes, disk_events
from tests.test_definitions_process import told as told_facts
from tests.test_definitions_process import verified
from tests.test_end_to_end import HEALTHY
from tests.test_processes_killed import PER_REQUEST, Sender, notified_once

pytestmark = pytest.mark.process


@pytest.fixture
def shard() -> Iterator[Path]:
    """A directory with an empty config, data and the two files of checks. Its path is short."""
    with socket_directory() as directory:
        for name in ("config", "data"):
            (directory / name).mkdir()
        for name, metric, threshold in (("hot", "temp", 60), ("up", "up", 0.5)):
            check = {"type": "threshold", "name": name, "threshold": threshold}
            text = json.dumps(check | {"matcher": {"__name__": metric}})
            (directory / f"{name}.json").write_text(text)
        yield directory


def _started(
    shard: Path, *arguments: object, stdout: int = subprocess.PIPE
) -> subprocess.Popen[str]:
    where = ["--data", shard / "data", "--socket", shard / "port"]
    return subprocess.Popen(
        [*GREGOREO, "checks", *map(str, (*where, *arguments))],
        cwd=ROOT,
        env={**os.environ, "PYTHONPATH": str(ROOT)},
        stdout=stdout,
        stderr=subprocess.PIPE,
        text=True,
    )


def _ran(shard: Path, *arguments: object) -> tuple[int, str, str]:
    with _started(shard, *arguments) as child:
        out, err = child.communicate(timeout=30)
    return child.returncode, out, err


def _lsn(line: str, said: str) -> int:
    found = re.fullmatch(rf"{re.escape(said)} at LSN (\d+)\n", line)
    assert found is not None, line
    return int(found[1])


def test_checks_are_defined_listed_and_removed(shard: Path) -> None:
    # The tool comes first, as after a `docker compose up -d`, and finds an empty directory.
    with _started(shard, "define", shard / "hot.json") as first:
        ingest = IngestProcess(shard / "config", shard / "data", shard / "port")
        try:
            out, err = first.communicate(timeout=30)
            assert (first.returncode, err) == (0, "")
            hot = _lsn(out, f"defined {HOT_60_IDENTITY}")
            ingest.kill9()
            assert _ran(shard, "list") == (0, f"{HOT_60_IDENTITY} at LSN {hot}\n", "")
            ingest = IngestProcess(shard / "config", shard / "data", shard / "port")
            code, out, err = _ran(shard, "define", shard / "hot.json")
            assert (code, out, err) == (0, f"unchanged {HOT_60_IDENTITY} at LSN {hot}\n", "")
            code, out, err = _ran(shard, "remove", "hot")
            assert (code, err) == (0, "")
            assert _lsn(out, f"removed {HOT_60_IDENTITY}") > hot
        finally:
            ingest.proc.kill()
            ingest.proc.wait(10)


def test_a_start_that_stands_still_is_no_slow_one(shard: Path) -> None:
    """What the tests that start an `ingest` on a busy machine go by."""
    where = shard / "config", shard / "data", shard / "port"
    # Before the first thing that it writes.
    command = (sys.executable, "-m", "tests.held_ingest", "", "1")
    ingest = IngestProcess(*where, wait=False, command=command)
    try:
        until(lambda: state_of(ingest.proc.pid, "State") == "T", "ingest to stand still")
        assert not ingest.bound_or_ended(0.05)
        ingest.proc.send_signal(signal.SIGCONT)
        assert ingest.bound_or_ended()
        assert ingest.address is not None
        assert ingest.terminate() == 0
    finally:
        ingest.proc.kill()
        ingest.proc.wait(10)


def test_a_pipe_that_closed_is_no_traceback(shard: Path) -> None:
    ingest = IngestProcess(shard / "config", shard / "data", shard / "port")
    try:
        reading, writing = os.pipe()
        os.close(reading)
        with _started(shard, "define", shard / "up.json", stdout=writing) as child:
            os.close(writing)
            _, err = child.communicate(timeout=30)
        # Python flushes its output once more as it ends, and exits with 120 if that fails.
        assert (child.returncode, err) == (0, "")
        assert _ran(shard, "list")[1].startswith(f"{UP_IDENTITY} at LSN ")
    finally:
        ingest.proc.kill()
        ingest.proc.wait(10)


# --- beside the gateway and `deliver` ----------------------------------------------------------


@contextlib.contextmanager
def _whole_shard(**settings: Any) -> Iterator[tuple[Path, ShardProcesses]]:
    """`ingest`, the gateway and `deliver` over one directory, with no check in force."""
    with socket_directory() as directory:
        names = ("ingest", "gateway", "deliver")
        processes = ShardProcesses(directory, directory, names, (), **settings)
        try:
            yield directory, processes
        finally:
            processes.close()


def _files(directory: Path, checks: Sequence[File]) -> list[Path]:
    paths = [directory / f"{check['name']}.json" for check in checks]
    for path, check in zip(paths, checks, strict=True):
        path.write_text(json.dumps(check))
    return paths


def _identity(check: File) -> str:
    return check_from(check).identity


def _now() -> int:
    return int(time.time() * 1000)


def _settled(processes: ShardProcesses, gateway: str) -> None:
    """Nothing is owed any more, and `deliver` and `ingest` have ended."""
    until(lambda: status(gateway) == (200, HEALTHY), "nothing to be owed")
    processes.stop("deliver")
    processes.stop("ingest")


def _sampled(data: Path) -> list[tuple[int, str, int]]:
    """Of each sample in the log its LSN, its host and its time."""
    hosts: dict[int, str] = {}
    found = []
    for entry in disk_events(data):
        if isinstance(entry.event, SeriesDefined):
            hosts[entry.event.series_id] = dict(entry.event.labels.pairs)["host"]
        elif isinstance(entry.event, SampleAppended):
            sample = entry.event.sample
            found.append((entry.lsn, hosts[entry.event.series_id], sample.timestamp))
    return found


def test_a_check_defined_under_load_tells_of_every_sample_after_it_and_of_none_before() -> None:
    """Every sample is over the threshold and is a host's only one, so the hosts told of are
    those whose sample came after the definition."""
    with _whole_shard() as (directory, processes):
        gateway = f"http://{processes.processes['gateway'].listening()}"
        processes.processes["ingest"].listening()
        sender = Sender(processes)
        sending = in_background(sender.run)

        def taken_more() -> None:
            # The second request taken from now on was sent from now on.
            goal = len(sender.taken) + 2 * PER_REQUEST
            until(lambda: sending.done() or len(sender.taken) >= goal, "requests to be taken")

        try:
            taken_more()
            code, out, err = _ran(directory, "define", *_files(directory, [CHECK]))
            assert (code, err) == (0, "")
            defined = _lsn(out, f"defined {_identity(CHECK)}")
            taken_more()
        finally:
            sender.stopping.set()
        sending.result(30)
        _settled(processes, gateway)
        sampled = _sampled(processes.data)
        assert [host for _, host, _ in sampled] == sender.taken
        after = [host for lsn, host, _ in sampled if lsn > defined]
        assert 0 < len(after) < len(sampled)
        assert told(processes.journal) == fired(after)
        delivered_once(processes.data, after)


def test_a_bundle_on_a_full_hot_tail_holds_no_sender() -> None:
    """Two segments of samples of the series that 257 checks follow. A definition is told of
    those series and of none of the samples (docs/adr/0089). A pass of them for each check
    would be some twenty million steps, and `ingest` answers nobody meanwhile."""
    size, checks, bundles, step = 2 << 20, 257, 4, 500
    # Definitions of 240 bytes: 257 fit a bundle also as redefinitions, which cite what they end.
    names = [f"c{n:03}{'x' * 65}" for n in range(checks)]
    # Before now, so that no sample is of the future: the tail's, then the senders'.
    old = int(time.time() * 1000) - 7_200_000
    new = old + 3_600_000

    with _whole_shard(segment_size=size) as (directory, processes):
        gateway = f"http://{processes.processes['gateway'].listening()}"
        processes.processes["ingest"].listening()

        def tail() -> list[int]:
            """The bytes of each segment, oldest first."""
            return [path.stat().st_size for path in sorted((processes.data / "wal").glob("*.seg"))]

        # One segment closed and the active one nearly full.
        tens = [{"__name__": "temp", "host": f"f{n}"} for n in range(10)]
        for request in itertools.count():
            sizes = tail()
            if len(sizes) == 2 and sizes[1] > size * 3 // 4:
                break
            assert len(sizes) <= 2, "the requests are too large for this segment"
            times = range(old + request * step, old + (request + 1) * step)
            batch = [
                TimeSeries(tuple(one.items()), tuple((t, 0.0) for t in times), 0) for one in tens
            ]
            assert write(gateway, batch) == 204

        stopping = threading.Event()
        taken: dict[str, list[int]] = {f"s{n}": [] for n in range(4)}

        def send(host: str) -> None:
            for at in itertools.count(new):
                if stopping.is_set():
                    return
                batch = [series({"__name__": "temp", "host": host}, at, 0.0)]
                assert write(gateway, batch, timeout=10) == 204
                taken[host].append(at)

        def answered(goals: dict[str, int]) -> bool:
            """So often, or one of them has failed."""
            return any(one.done() for one in sending) or all(
                len(taken[host]) >= goal for host, goal in goals.items()
            )

        sending = [in_background(send, host) for host in taken]
        try:
            for bundle in range(bundles):
                goals = {host: len(its) + 2 for host, its in taken.items()}
                until(functools.partial(answered, goals), "every sender to be answered")
                files = [CHECK | {"name": name, "threshold": 2.0 + bundle % 2} for name in names]
                code, out, err = _ran(directory, "define", *_files(directory, files))
                assert (code, err) == (0, "")
                assert len(out.splitlines()) == checks
        finally:
            stopping.set()
        for one in sending:
            one.result(30)
        _settled(processes, gateway)

        assert [len(facts) for _, _, facts in records_of(processes.data)] == [checks] * bundles
        found: dict[str, list[int]] = {}
        for _, host, at in _sampled(processes.data):
            found.setdefault(host, []).append(at)
        assert {host: found.pop(host) for host in taken} == taken
        assert {host: len(its) for host, its in found.items()} == {
            one["host"]: request * step for one in tens
        }


def test_ingest_killed_while_bundles_are_reported() -> None:
    """Each `ingest` dies at one of its next calls that change the log (tests/dying_ingest.py):
    in its start, in a bundle, in a batch or in a report of `deliver`. The next is started at
    once, as a supervisor does, also while the command waits for its answer. A command that
    met a kill is run again as it stands. Then the log has what was asked for, once."""
    kills, seed, most_calls = 50, 20261228, 60
    # Two, so that what is asked for is the same however many deaths a machine fits in between.
    rng, deaths = random.Random(seed), random.Random(seed + 1)
    print(f"seed {seed}")
    pool: list[File] = [
        CHECK | {"name": name, "threshold": 0.8} for name in ("hot", "warm", "mild")
    ]
    killed = met = 0
    in_force: dict[str, File] = {}
    expected: list[str] = []
    hosts = itertools.count()

    # Small segments and a short TTL: the log rolls, is compacted and forgets meanwhile.
    with _whole_shard(segment_size=1024, retention="2s") as (directory, processes):
        gateway = f"http://{processes.processes['gateway'].listening()}"

        def start() -> None:
            if killed == kills:
                processes.start("ingest")
                return
            moment, call = deaths.choice(["whole", "half"]), str(deaths.randint(1, most_calls))
            processes.processes["ingest"] = IngestProcess(
                processes.config,
                processes.data,
                processes.socket,
                wait=False,
                command=(sys.executable, "-m", "tests.dying_ingest", moment, call),
            )

        def serving() -> bool:
            """Whether an `ingest` listens; one that was killed is started again."""
            nonlocal killed
            its = processes.processes["ingest"]
            if (code := its.proc.poll()) is not None:
                assert code == -signal.SIGKILL, processes.said("ingest")
                killed += 1
                start()
                return False
            return its.address is not None

        def send() -> None:
            """A host over every threshold, until the gateway says that it is written."""
            labels = {"__name__": "temp", "host": f"h{next(hosts):05}"}

            def taken() -> bool:
                now = int(time.time() * 1000)
                return serving() and write(gateway, [series(labels, now, FIRES)]) == 204

            until(taken, "a sample to be taken")

        def ran(*arguments: object) -> tuple[int, str, str]:
            """The command, which finds an `ingest` that serves; the kills go on meanwhile."""
            until(serving, "ingest to serve")
            with _started(directory, *arguments) as child:
                until(lambda: serving() is not None and child.poll() is not None, "the command")
                out, err = child.communicate(timeout=30)
            return child.returncode, out, err

        def asked(verb: str, *given: object) -> tuple[int, str]:
            """Run until no kill came in between: the last code and what it printed."""
            nonlocal met
            again = False
            while True:
                before = killed
                code, out, err = ran(verb, *given)
                # A removal run again finds nothing to remove, if the one before did it.
                gone = again and code == 65 and "no check of this name is in force" in err
                assert code == 0 or gone or (code == 75 and killed > before), (code, err)
                if killed == before:
                    return code, out
                met += 1
                again = True

        processes.kill("ingest")
        start()
        while killed < kills:
            send()
            if in_force and rng.random() < 0.3:
                name = rng.choice(sorted(in_force))
                expected.append("-" + _identity(in_force.pop(name)))
                asked("remove", name)
            else:
                files: list[File] = [
                    {**check, "threshold": rng.choice([0.7, 0.8])}
                    for check in rng.sample(pool, rng.randint(1, len(pool)))
                ]
                changed = [file for file in files if in_force.get(file["name"]) != file]
                expected += map(_identity, changed)
                in_force |= {file["name"]: file for file in files}
                code, out = asked("define", *_files(directory, files))
                assert code == 0
                read = Read.of(processes.data)
                for file, line in zip(files, out.splitlines(), strict=True):
                    assert f" {_identity(file)} at LSN {read.in_force[file['name']]}" in line
            assert set(Read.of(processes.data).in_force) == set(in_force)
        send()
        _settled(processes, gateway)
        print(f"{killed} kills, {met} while a command ran, {len(expected)} facts about checks")
        assert met > 0

        found = verified(processes.data)
        assert told_facts(found.audited) == expected
        assert {name: one.event.identity for name, one in found.in_force.items()} == {
            name: _identity(file) for name, file in in_force.items()
        }
        writes = audit_writes(processes.data).values()
        decided = notified_once(processes, [entry for write in writes for entry in write])
        assert any(name.group is not None for name in decided)


def test_a_bundle_whose_client_has_left_is_written_once() -> None:
    """`ingest` is stopped for longer than the command waits. What was sent lies in the socket,
    and is taken when nobody is there to hear the answer."""
    with _whole_shard() as (directory, processes):
        gateway = f"http://{processes.processes['gateway'].listening()}"
        ingest = processes.processes["ingest"]
        ingest.listening()
        times = itertools.count(int(time.time() * 1000) - 60_000)

        def sent() -> int:
            """Under the threshold, so `deliver` has nothing to tell and writes nothing."""
            return write(gateway, [series({"__name__": "temp", "host": "a"}, next(times), 0.1)])

        assert sent() == 204  # the gateway has its stream from before
        files = _files(directory, [CHECK])
        ingest.proc.send_signal(signal.SIGSTOP)
        until(lambda: state_of(ingest.proc.pid, "State") == "T", "ingest to stand still")
        code, out, err = _ran(directory, "define", *files)
        # It says so only of a bundle that it began to send.
        assert (code, out) == (75, "")
        assert "not known whether it was written" in err
        assert records_of(processes.data) == []

        ingest.proc.send_signal(signal.SIGCONT)
        until(lambda: Read.of(processes.data).in_force, "the bundle to be taken")
        assert sent() == 204
        before = on_disk(processes.data)
        lsn = Read.of(processes.data).in_force["hot"]
        again = f"unchanged {_identity(CHECK)} at LSN {lsn}\n"
        assert _ran(directory, "define", *files) == (0, again, "")
        assert on_disk(processes.data) == before
        assert sent() == 204
        _settled(processes, gateway)
        assert [len(facts) for _, _, facts in records_of(processes.data)] == [1]


def test_a_bundle_that_holds_ingest_for_longer_than_the_command_waits_is_there_afterwards() -> None:
    """`ingest` has the bundle in the log, and not in the audit, when the command gives up. So the
    log has it and `list` does not: "not known" is all that can be said."""
    with _whole_shard() as (directory, processes):
        processes.processes["ingest"].listening()
        processes.stop("ingest")
        # The bundle's record is the first write that has its definition, the audit's the second.
        command = (sys.executable, "-m", "tests.held_ingest", '"name":"warm"', "2")
        ingest = IngestProcess(processes.config, processes.data, processes.socket, command=command)
        processes.processes["ingest"] = ingest
        gateway = f"http://{processes.processes['gateway'].listening()}"
        both: list[File] = [CHECK, CHECK | {"name": "warm", "threshold": 0.7}]
        files = _files(directory, both)

        def facts() -> list[int]:
            return [len(its) for _, _, its in records_of(processes.data)]

        code, out, err = _ran(directory, "define", *files)
        assert state_of(ingest.proc.pid, "State") == "T"
        assert (code, out) == (75, "")
        assert "not known whether it was written" in err
        assert facts() == [2]
        code, out, err = _ran(directory, "list")
        assert (code, out) == (0, "")
        assert "no check is in force" in err

        ingest.proc.send_signal(signal.SIGCONT)
        until(lambda: Read.of(processes.data).in_force, "the bundle to be told of")
        before, lsns = on_disk(processes.data), Read.of(processes.data).in_force
        its = [f"{_identity(check)} at LSN {lsns[check['name']]}" for check in both]
        assert _ran(directory, "list") == (0, "".join(f"{one}\n" for one in its), "")
        again = "".join(f"unchanged {one}\n" for one in its)
        assert _ran(directory, "define", *files) == (0, again, "")
        assert on_disk(processes.data) == before
        assert write(gateway, [series({"__name__": "temp", "host": "a"}, _now(), FIRES)]) == 204
        _settled(processes, gateway)
        assert facts() == [2]
        assert told(processes.journal) == fired(["a", "a"])


def test_a_bundle_of_just_under_a_million_pairs_costs_no_sender_a_sample() -> None:
    """The greatest bundle that there may be, while others send. It holds `ingest` for some
    seconds, and on a slow machine for longer than the gateway or the command waits: they are
    told that nothing is known, and ask again."""
    count, each, checks, senders = 9_990, 999, 100, 4
    start = _now() - 3_600_000

    with _whole_shard() as (directory, processes):
        gateway = f"http://{processes.processes['gateway'].listening()}"
        processes.processes["ingest"].listening()

        def answer(batch: Sequence[TimeSeries]) -> bool:
            # Longer than the gateway waits for `ingest`: it is the one to answer.
            code, body = answered(gateway, batch, timeout=30)
            assert code in (204, 503), (code, body)
            return code == 204

        for first in range(0, count, each):
            hosts = [f"h{n:04}" for n in range(first, first + each)]
            batch = [series({"__name__": "temp", "host": host}, start, 0.0) for host in hosts]
            until(functools.partial(answer, batch), "the series to be there")

        stopping = threading.Event()
        taken: dict[str, list[int]] = {f"h{n:04}": [] for n in range(senders)}

        def send(host: str) -> None:
            for at in itertools.count(start + 1):
                if stopping.is_set():
                    return
                batch = [series({"__name__": "temp", "host": host}, at, 0.0)]
                while not answer(batch):
                    pass
                taken[host].append(at)

        def more() -> None:
            """Each sender is taken twice more, so once from now on."""
            goals = {host: len(its) + 2 for host, its in taken.items()}
            until(
                lambda: (
                    any(one.done() for one in sending)
                    or all(len(taken[host]) >= goal for host, goal in goals.items())
                ),
                "every sender to be answered",
            )

        sending = [in_background(send, host) for host in taken]
        try:
            more()
            wanted = [CHECK | {"name": f"c{n:02}", "threshold": 2.0} for n in range(checks)]
            files = _files(directory, wanted)
            ran = _ran(directory, "define", *files)
            for _ in range(4):
                if ran[0] != 75:
                    break
                ran = _ran(directory, "define", *files)
            code, out, err = ran
            assert (code, err, len(out.splitlines())) == (0, "", checks)
            more()
        finally:
            stopping.set()
        for one in sending:
            one.result(60)
        _settled(processes, gateway)

        assert [len(facts) for _, _, facts in records_of(processes.data)] == [checks]
        found: dict[str, list[int]] = {}
        for _, host, at in _sampled(processes.data):
            found.setdefault(host, []).append(at)
        assert len(found) == count
        assert {host: found[host] for host in taken} == {
            host: [start, *its] for host, its in taken.items()
        }
