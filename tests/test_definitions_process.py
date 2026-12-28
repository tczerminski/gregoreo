"""The definitions of the checks through real processes: `ingest` is started again and again
and given other checks through its port, and killed on the way; `query`, `explain` and `verify`
are given the data directory alone (docs/adr/0085, docs/adr/0086, docs/adr/0089).

What is expected is written by hand: the facts that each bundle adds to the log, and the
identities (tests/check_facts.py). At every stop of `ingest`, by a signal or by a kill,
`verify` finds nothing wrong, and `deliver` tells of a check that went once.
"""

import itertools
import json
import random
import shutil
import signal
import subprocess
import sys
import time
from collections.abc import Iterator, Sequence
from pathlib import Path
from typing import Any

import pytest

from gregoreo.facts.domain import SampleAppended
from gregoreo.facts.domain.audit import TransitionEntry
from gregoreo.facts.domain.checks.definition import CheckDefined, CheckRemoved
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.verify import verify_log
from tests.background import in_background
from tests.bundling import report
from tests.check_facts import CPU_80_IDENTITY, CPU_90_IDENTITY, UP_IDENTITY
from tests.definitions_kept import Kept
from tests.given_checks import give
from tests.ingest_process import GREGOREO, ROOT, IngestProcess, ServerProcess, series, write
from tests.port_client import StreamOver, socket_directory
from tests.proc import until
from tests.shard_processes import CHECK, ShardProcesses, delivered
from tests.sized_checks import matcher_of, sized
from tests.stores import holds
from tests.test_processes_killed import PER_REQUEST, Sender, times_of
from tests.test_query_http import get, get_json

type File = dict[str, Any]

UP: File = {"type": "threshold", "name": "up", "matcher": {"__name__": "up"}, "threshold": 0.5}
CPU_90: File = {
    "type": "threshold",
    "name": "cpu_high",
    "matcher": {"job": "api"},
    "threshold": 90.0,
    "debounce": "10s",
}
CPU_80 = CPU_90 | {"threshold": 80.0}
MEM: File = {
    "type": "threshold",
    "name": "mem",
    "matcher": {"job": "api", "__name__": "mem"},
    "threshold": 0.5,
}
# `printf … | shasum -a 256 | cut -c1-16` of its canonical definition, 159 bytes:
# {"debounce":null,"matcher":{"__name__":"mem","job":"api"},"max_gap":null,"name":"mem",
# "resolve_debounce":null,"semantics":1,"threshold":0.5,"type":"threshold"}
MEM_IDENTITY = "mem@d4c8bccb4786dd3c"
# Four of the greatest definitions there are: three fill a record.
GREATEST = [sized(name, 16_384) for name in "abcd"]


def gregoreo(command: str, *arguments: object) -> str:
    """What a command that reads the data directory prints; it must have nothing to say
    against it."""
    ran = subprocess.run(
        [*GREGOREO, command, *map(str, arguments)],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert (ran.returncode, ran.stderr) == (0, "")
    return ran.stdout


def kept(data: Path) -> Kept:
    """The log and the audit as they are, read from a copy: a reading ends a torn tail."""
    with socket_directory() as directory:
        shutil.copytree(data, directory / "copy")
        with DiskMedium(directory / "copy", base_of) as medium:
            return Kept.of(medium)


def send_cpu(gateway: str, timestamp: int, value: float) -> None:
    """A sample that `CPU_90` and `CPU_80` watch, sent until `ingest` has it."""
    batch = [series({"__name__": "cpu", "job": "api"}, timestamp, value)]
    until(lambda: write(gateway, batch) == 204, "a 204")


def dying(config: Path, data: Path, socket: Path, moment: str, call: int) -> IngestProcess:
    """An `ingest` (tests/dying_ingest.py) that is dead, or serves as it made fewer calls."""
    command = (sys.executable, "-m", "tests.dying_ingest", moment, str(call))
    started = IngestProcess(config, data, socket, wait=False, command=command)
    if not started.bound_or_ended():
        started.terminate(signal.SIGABRT)  # it says where each of its threads is
        raise AssertionError(f"neither serves nor dies: {''.join(started.lines)}")
    return started


def reported(process: IngestProcess, data: Path, socket: Path, *checks: File) -> bool:
    """Whether `process` took what leaves these checks in force, and no others. If not, it was
    killed, before it served or on the way."""
    if process.address is not None:
        try:
            report(socket, data, *checks)
        except StreamOver, OSError:
            pass
        else:
            return True
    assert process.proc.wait(30) == -signal.SIGKILL, process.lines
    return False


def told(facts: Sequence[tuple[int, Any]]) -> list[str]:
    """Each definition by its identity, each removal by the identity it ends, after a "-"."""
    return [("-" if isinstance(event, CheckRemoved) else "") + event.identity for _, event in facts]


def verified(data: Path) -> Kept:
    """The data directory of an `ingest` that does not run: `verify` is content."""
    with DiskMedium(data, base_of, read_only=True) as medium:
        verify_log(medium)
    return kept(data)


@pytest.fixture
def directory() -> Iterator[Path]:
    with socket_directory() as made:
        yield made


# --- checks changed, and changed back -------------------------------------------------------


@pytest.mark.process
def test_each_alert_is_told_by_the_rule_it_was_decided_by_whatever_ran_since(
    tmp_path: Path, directory: Path
) -> None:
    """One `query` runs all along. What it answers is what one started at the end answers."""
    shard = ShardProcesses(tmp_path, directory, ["gateway", "query"], ())
    clock = itertools.count(int(time.time() * 1000) - 600_000, 10_000)
    query = f"http://{shard.processes['query'].listening()}"
    gateway = f"http://{shard.processes['gateway'].listening()}"
    # What is wanted after each start, what that adds to the log, and the identity then in force.
    steps: list[tuple[list[File], list[str], str | None]] = [
        (
            [UP, CPU_90],
            [CPU_90_IDENTITY, UP_IDENTITY],
            CPU_90_IDENTITY,
        ),
        ([UP, CPU_80], [CPU_80_IDENTITY], CPU_80_IDENTITY),
        ([UP], ["-" + CPU_80_IDENTITY], None),
        ([CPU_90, MEM, UP], [CPU_90_IDENTITY, MEM_IDENTITY], CPU_90_IDENTITY),
        ([CPU_90, MEM, UP], [], CPU_90_IDENTITY),
    ]
    rules = {CPU_90_IDENTITY: 90.0, CPU_80_IDENTITY: 80.0}
    try:
        expected: list[str] = []
        opened: list[str] = []  # the identity that opened each alert, the oldest first
        known: set[str] = set()
        for checks, added, live in steps:
            shard.start("ingest")
            shard.define(*checks)
            for value in (95.0, 95.0, 10.0):  # it fires after 10 s, and resolves at once
                send_cpu(gateway, next(clock), value)
            expected += added
            known |= set(added) & rules.keys()
            opened += [live] if live else []

            def answered(url: str = query) -> dict[str, Any]:
                return get_json(url, "/api/checks/cpu_high")[1]

            def seen(count: int = len(opened), live: str | None = live) -> bool:
                its = answered()
                closed = [one for one in its.get("episodes", []) if one["closed"]]
                return len(closed) == count and its["live_identity"] == live

            until(seen, "query to show the alert and the check in force")
            answer = answered()
            assert {
                entry["identity"]: entry["definition"]["threshold"]
                for entry in answer["definitions"]
            } == {identity: rules[identity] for identity in known}
            episodes = answer["episodes"][::-1]
            assert [one["opened"]["identity"] for one in episodes] == opened
            shard.stop("ingest")
            gregoreo("verify", "--data", shard.data)
            found = verified(shard.data)
            assert told(found.said) == told(found.audited) == expected
            assert found.in_force == found.in_force_by_audit

            for one, identity in zip(episodes, opened, strict=True):
                key, lsn = one["group_key"], one["opened"]["lsn"]
                evidence = get_json(query, f"/api/alerts/cpu_high/{key}/{lsn}")[1]
                rule = evidence["definition"]["definition"]
                assert (rule["name"], rule["threshold"]) == ("cpu_high", rules[identity])
                where = ("cpu_high", "--data", shard.data, "--group", key, "--opened", lsn)
                assert json.loads(gregoreo("explain", *where, "--json")) == evidence
                [under, *_] = [
                    line.strip()
                    for line in gregoreo("explain", *where).splitlines()
                    if line.strip().startswith("under ")
                ]
                assert under.startswith(f"under {identity}: ")
                assert f'"threshold": {rules[identity]}' in under

        # Another process, so another order of its sets: the pages are the same bytes.
        paths = ("/checks/cpu_high", "/checks/mem", "/api/checks/cpu_high", "/api/checks/mem")
        before = {path: get(query, path)[2] for path in paths}
        assert b"__name__" in before["/checks/mem"]
        shard.stop("query")
        shard.start("query")
        fresh = f"http://{shard.processes['query'].listening()}"
        end = json.loads(before["/api/checks/mem"])["lsn"]
        until(lambda: get_json(fresh, "/api/shard")[1]["lsn"] == end, "query to read the audit")
        assert {path: get(fresh, path)[2] for path in paths} == before
    finally:
        shard.close()


# --- two facts of one bundle that both decide -------------------------------------------------


@pytest.mark.process
def test_a_removal_and_a_redefinition_of_one_bundle_are_each_told_once(
    tmp_path: Path, directory: Path
) -> None:
    """Alerts of `mem` and `hot` are open. A bundle takes `mem` out and gives `hot`
    another threshold, while `deliver`, the gateway and `query` run on. The removal closes
    `mem` and the definition closes `hot`, each at its own LSN. The new `hot` opens an alert at
    the first sample it gets."""
    hot, later = CHECK, CHECK | {"threshold": 0.8}
    mem = CHECK | {"name": "mem"}
    shard = ShardProcesses(tmp_path, directory, ["gateway", "deliver", "query"], ())
    gateway = f"http://{shard.processes['gateway'].listening()}"
    query = f"http://{shard.processes['query'].listening()}"

    def lines() -> list[dict[str, Any]]:
        if not shard.journal.exists():
            return []
        return [json.loads(line) for line in shard.journal.read_bytes().splitlines()]

    def started(*checks: File) -> None:
        shard.start("ingest")
        shard.define(*checks)

    try:
        started(hot, mem)
        labels = {"__name__": "temp", "host": "a"}
        batch = [series(labels, int(time.time() * 1000), 0.95)]
        until(lambda: write(gateway, batch) == 204, "a 204")
        until(lambda: len(lines()) == 2, "both alerts in the journal")
        shard.stop("ingest")
        before = verified(shard.data)
        started(later)
        until(lambda: len(lines()) >= 4, "the two closings of the bundle in the journal")
        assert len(lines()) == 4  # and no alert
        after = [series(labels, int(time.time() * 1000), 0.95)]
        until(lambda: write(gateway, after) == 204, "a 204")
        until(lambda: len(lines()) >= 5, "the alert of the new version in the journal")
        until(lambda: json.loads(get(gateway, "/status")[2])["owed"]["count"] == 0, "none owed")
        shard.stop("ingest")
        started(later)  # the same checks: no fact, and nobody is told again
        shard.stop("ingest")
        found = verified(shard.data)
        [removal, definition] = found.facts[len(before.facts) :]
        assert isinstance(removal.event, CheckRemoved)
        assert isinstance(definition.event, CheckDefined)
        assert (removal.event.check, definition.event.check) == ("mem", "hot")
        assert removal.context == (before.in_force["mem"].lsn,)
        assert removal.lsn < definition.lsn
        with DiskMedium(shard.data, base_of, read_only=True) as medium:
            sampled = max(e.lsn for e in Kept.of(medium).events if holds(e, SampleAppended))
        assert sampled > definition.lsn
        old, new = before.in_force["hot"].event.version, definition.event.version
        assert set(delivered(shard.data).values()) == {1}
        assert [
            (name.check, name.version, name.group is None, name.lsn)
            for name in delivered(shard.data)
            if name.lsn >= removal.lsn
        ] == [
            ("mem", removal.event.version, True, removal.lsn),
            ("hot", old, True, definition.lsn),
            ("hot", new, False, sampled),
        ]
        said = lines()[2:]
        assert [
            (line["notification"], line["check"], line["version"], line.get("cause"))
            for line in said
        ] == [
            ("check_removed", "mem", removal.event.version, None),
            ("check_removed", "hot", old, None),
            ("alert_transition", "hot", new, "sample"),
        ]
        assert [line["lsn"] for line in said] == [removal.lsn, definition.lsn, sampled]
        end = found.audit[-1].lsn
        until(lambda: get_json(query, "/api/shard")[1]["lsn"] == end, "query to read the audit")
        assert get_json(query, "/api/shard")[1]["checks"] == {
            "live": ["hot"],
            "quarantined": [],
            "removed": ["mem"],
        }
        [open_alert] = get_json(query, "/api/shard")[1]["open_alerts"]
        assert (open_alert["check"], open_alert["group"]) == ("hot", {"host": "a"})
    finally:
        shard.close()


@pytest.mark.process
def test_many_firing_checks_redefined_at_once_are_told_in_order_by_a_deliver_that_is_killed(
    tmp_path: Path, directory: Path
) -> None:
    """300 redefinitions are two records of the log, and what the first decided is one write of
    the audit in several records. `deliver` follows as they come, and is killed between the
    closings of two checks. It reports 100 at a time, so the next one tells
    again what the last hundred begun had, and nothing else twice."""
    count, line = 300, 176

    def files(threshold: float) -> list[File]:
        # Names of one length, so one matcher: one sample is every check's.
        made = [sized(f"c{n:03}", 250, threshold) for n in range(count)]
        return [
            {"type": "threshold", "name": one.name, "matcher": matcher_of(one)}
            | {"threshold": threshold}
            for one in made
        ]

    shard = ShardProcesses(tmp_path, directory, ["gateway", "deliver"], ())
    gateway = f"http://{shard.processes['gateway'].listening()}"

    def lines() -> list[tuple[int, str, str]]:
        # Whole ones: `deliver` may be writing the last.
        said = [json.loads(each) for each in shard.journal.read_bytes().split(b"\n")[:-1]]
        return [(one["lsn"], one["notification"], one["check"]) for one in said]

    def started(threshold: float) -> None:
        shard.start("ingest")
        shard.define(*files(threshold))

    def nothing_owed() -> bool:
        return bool(json.loads(get(gateway, "/status")[2])["owed"]["count"] == 0)

    try:
        started(0.5)
        batch = [series(files(0.5)[0]["matcher"], int(time.time() * 1000), 0.95)]
        until(lambda: write(gateway, batch) == 204, "a 204")
        until(lambda: shard.journal.exists() and len(lines()) == count, "every alert to be told")
        until(nothing_owed, "every alert to be reported")
        shard.stop("deliver")
        shard.stop("ingest")
        where = ["--data", shard.data, "--journal", shard.journal, "--socket", shard.socket]
        command = [sys.executable, "-m", "tests.dying_deliver", "before", line, "deliver", *where]
        shard.processes["deliver"] = ServerProcess([str(each) for each in command])
        started(0.6)
        assert shard.processes["deliver"].proc.wait(30) == -signal.SIGKILL
        first = lines()[count:]
        shard.start("deliver")
        until(nothing_owed, "every notification to be reported")
        again = lines()[count + len(first) :]
        shard.stop("ingest")
        found = verified(shard.data)
        wanted = [(fact.lsn, "check_removed", fact.event.check) for fact in found.facts[count:]]
        assert len(wanted) == count
        assert first == wanted[: line - 1]
        assert again == wanted[(line - 1) // 100 * 100 :]
        assert set(delivered(shard.data).values()) == {1}
        assert [name.lsn for name in delivered(shard.data)][count:] == [lsn for lsn, *_ in wanted]
    finally:
        shard.close()


# --- killed inside a change -----------------------------------------------------------------

CHANGED = ["-" + UP_IDENTITY, CPU_80_IDENTITY, MEM_IDENTITY]


@pytest.mark.process
@pytest.mark.parametrize(
    ("moment", "before", "then", "added", "ends"),
    [
        ("whole", [], [CPU_80, MEM], [CPU_80_IDENTITY, MEM_IDENTITY], [2]),
        ("whole", [UP, CPU_90], [CPU_80, MEM], CHANGED, [3]),
        ("half", [UP, CPU_90], [CPU_80, MEM], CHANGED, [3]),
        (
            "whole",
            [],
            [
                {"type": "threshold", "name": one.name, "matcher": matcher_of(one)}
                | {"threshold": 0.5}
                for one in GREATEST
            ],
            [one.identity for one in GREATEST],
            [3, 4],
        ),
    ],
    ids=[
        "the first checks",
        "changed checks",
        "changed checks, half a write",
        "the first checks, in two records",
    ],
)
def test_an_ingest_killed_at_any_call_of_a_change_leaves_what_a_repeat_ends(
    tmp_path: Path,
    directory: Path,
    moment: str,
    before: list[File],
    then: list[File],
    added: list[str],
    ends: list[int],
) -> None:
    """`ends`: how many of the facts are in the log after each record of the change. The
    calls are those of a start and of what a client then reports; after a kill it reads the
    audit and reports again."""
    config, seed, socket = tmp_path / "config", tmp_path / "seed", directory / "port"
    config.mkdir()
    seed.mkdir()
    if before:
        give(config, seed, *before)
    whole = [*([CPU_90_IDENTITY, UP_IDENTITY] if before else []), *added]
    left = set()  # how many facts a kill left, in the log and in the audit
    for call in itertools.count(1):
        data = tmp_path / f"data-{call}"
        shutil.copytree(seed, data)
        process = dying(config, data, socket, moment, call)
        survived = reported(process, data, socket, *then) and process.terminate() == 0
        assert survived or process.proc.returncode == -signal.SIGKILL, process.lines
        if any((data / "wal").glob("*.seg")):
            found = kept(data)
            assert told(found.said) == whole[: len(found.facts)]
            assert told(found.audited) == whole[: len(found.audited)]
            left.add((len(found.facts) - len(before), len(found.audited) - len(before)))
        if before:
            verified(data)
        again = IngestProcess(config, data, socket)
        assert reported(again, data, socket, *then)
        assert again.terminate() == 0
        found = verified(data)
        assert told(found.said) == told(found.audited) == whole
        assert found.in_force == found.in_force_by_audit
        assert list(found.in_force) == [file["name"] for file in then]
        shutil.rmtree(data)
        if survived:
            break
    # Killed before each record and after it, with its facts in the audit and without: all of
    # a record's facts are there, or none.
    assert left == {(0, 0)} | {(n, n) for n in ends} | set(zip(ends, [0, *ends], strict=False))


@pytest.mark.process
def test_a_definition_a_kill_left_is_removed_and_told_of_after_its_segment_went(
    tmp_path: Path, directory: Path
) -> None:
    """`ingest` is killed right after the definition of `mem` was audited. A client that asks
    for `mem` again has nothing to report: the definition was in force from its record on. The disk limit deletes the segment that record is in; then `mem` is taken out,
    and its removal cites what only the snapshots and the audit still have."""
    shard = ShardProcesses(
        tmp_path, directory, ["gateway"], (), segment_size=1024, max_disk_bytes=12_000
    )
    gateway = f"http://{shard.processes['gateway'].listening()}"
    clock = itertools.count(int(time.time() * 1000) - 600_000, 100)

    def started(*checks: File) -> None:
        shard.start("ingest")
        shard.define(*checks)

    def send_until_deleted(lsn: int) -> None:
        """Until no file of a segment has what was written at `lsn`."""

        def deleted() -> bool:
            send_cpu(gateway, next(clock), 10.0)
            starts = sorted(int(path.name[:20]) for path in (shard.data / "wal").iterdir())
            return starts[0] > lsn

        until(deleted, "the segments to be deleted")

    try:
        started(UP)
        shard.stop("ingest")
        seed = tmp_path / "seed"
        shutil.copytree(shard.data, seed)
        for call in itertools.count(1):
            shutil.rmtree(shard.data)
            shutil.copytree(seed, shard.data)
            process = dying(shard.config, shard.data, shard.socket, "whole", call)
            took = reported(process, shard.data, shard.socket, UP, MEM)
            assert not took or process.terminate() != 0, "no kill left the definition"
            if told(verified(shard.data).audited)[-1] == MEM_IDENTITY:
                break
        lone = verified(shard.data).facts[-1]

        started(UP, MEM)
        send_until_deleted(lone.lsn)
        shard.stop("ingest")
        found = verified(shard.data)
        assert (found.facts, told(found.audited)) == ([], [UP_IDENTITY, MEM_IDENTITY])
        assert found.in_force["mem"] == lone
        answer = json.loads(gregoreo("explain", "mem", "--data", shard.data, "--json"))
        assert answer["live_identity"] == MEM_IDENTITY

        started(UP)
        shard.stop("ingest")
        with DiskMedium(shard.data, base_of, read_only=True) as medium:
            report = verify_log(medium)
        found = kept(shard.data)
        [removal] = found.facts
        assert removal.context == (lone.lsn,)
        [line] = report.beyond_retention
        assert line.startswith(f"{MEM_IDENTITY} removed at LSN {removal.lsn}: ")
        assert told(found.audited) == [UP_IDENTITY, MEM_IDENTITY, "-" + MEM_IDENTITY]
        assert list(found.in_force) == ["up"]
        answer = json.loads(gregoreo("explain", "mem", "--data", shard.data, "--json"))
        assert answer["live_identity"] is None
        assert [entry["identity"] for entry in answer["definitions"]] == [MEM_IDENTITY]
        said = gregoreo("verify", "--data", shard.data)
        assert f"{MEM_IDENTITY} removed at LSN {removal.lsn}" in said
        assert "beyond retention" in said
    finally:
        shard.close()


# --- killed anywhere, while the checks change -----------------------------------------------

HOT = CHECK
HOTTER = CHECK | {"threshold": 0.8}
WARM = CHECK | {"name": "warm", "matcher": {"__name__": "temp"}, "threshold": 0.7}
CHOICES: list[list[File]] = [[HOT], [HOTTER], [HOT, WARM], [WARM], [HOTTER, WARM], []]


def rules_of(files: Sequence[File]) -> set[tuple[str, float]]:
    """The name and the threshold of each check."""
    return {(file["name"], file["threshold"]) for file in files}


def in_force(found: Kept) -> set[tuple[str, float]]:
    return rules_of([json.loads(one.event.definition) for one in found.in_force.values()])


def _killed_while_changing(shard: ShardProcesses, kills: int, seed: int) -> int:
    """How many of the kills left nothing of what a client was to change."""
    rng = random.Random(seed)
    print(f"seed {seed}")
    sender = Sender(shard)
    sending = in_background(sender.run)
    running: list[File] = [HOT]
    undone = 0
    before = wanted = rules_of(running)

    def taken_more(requests: int) -> None:
        """Until `ingest` has taken so many more."""
        goal = len(sender.taken) + PER_REQUEST * requests

        def enough() -> bool:
            its = shard.processes["ingest"].proc.poll()
            assert its is None, f"ingest ended with {its}: {shard.said('ingest')}"
            return sending.done() or len(sender.taken) >= goal

        until(enough, "requests to be taken")
        if sending.done():
            sending.result(0)  # raises what ended it

    try:
        for kill in range(kills):
            if kill % 4 == 0:
                taken_more(rng.randint(1, 6))
            elif kill % 4 == 1:
                time.sleep(rng.uniform(0.05, 0.6))
            if shard.processes["ingest"].proc.poll() is None:
                shard.kill("ingest")
            if any((shard.data / "wal").glob("*")):
                found = verified(shard.data)
                now = in_force(found)
                assert now in (before, wanted), "a part of a bundle"
                late = frozenset(sender.outdated)
                assert not late & times_of(found.events, found.audit), "refused, and written"
                undone += now != wanted
                before = now
            if rng.random() < 0.7:  # else the same again
                running = rng.choice(CHOICES)
            wanted = rules_of(running)
            # Every second one is killed at one of the calls of its start and of the bundle
            # after it, which a signal from here hardly ever meets.
            if kill % 4 in (1, 2):
                which = rng.choice(["whole", "half"]), rng.randint(1, 20)
                its = dying(shard.config, shard.data, shard.socket, *which)
                shard.processes["ingest"] = its
                reported(its, shard.data, shard.socket, *running)
            else:
                shard.start("ingest")
                shard.define(*running)
        running = [HOTTER, WARM]
        taken_more(1)
        shard.kill("ingest")
        shard.start("ingest")
        shard.define(*running)
        taken_more(1)
    finally:
        sender.stopping.set()
    sending.result(30)
    shard.stop("ingest")
    found = verified(shard.data)
    print(
        f"{kills} kills, {undone} before what was to change,"
        f" {len(sender.outdated)} requests too late"
    )
    assert not sender.outdated & times_of(found.events, found.audit)

    assert found.in_force == found.in_force_by_audit
    assert in_force(found) == {("hot", 0.8), ("warm", 0.7)}
    # Over the whole life of the log, most of which only the audit has.
    listed: dict[str, str] = {}
    defined: set[str] = set()
    for _, fact in found.audited:
        if isinstance(fact, CheckDefined):
            assert listed.get(fact.check) != fact.identity, "defined again while in force"
            listed[fact.check] = fact.identity
            defined.add(fact.identity)
        else:
            assert isinstance(fact, CheckRemoved)
            assert listed.pop(fact.check) == fact.identity
    assert listed == {name: one.event.identity for name, one in found.in_force.items()}
    transitions = [one for one in found.audit if isinstance(one, TransitionEntry)]
    assert transitions
    assert {f"{one.check}@{one.version}" for one in transitions} <= defined
    assert found.heads[0] > found.audited[0][0], "retention deleted nothing"

    url = f"http://{shard.processes['query'].listening()}"
    until(
        lambda: all(
            get_json(url, f"/api/checks/{name}")[1].get("live_identity") == one.event.identity
            for name, one in found.in_force.items()
        ),
        "query to show the checks in force",
    )
    return undone


@pytest.fixture
def small(tmp_path: Path, directory: Path) -> Iterator[ShardProcesses]:
    made = ShardProcesses(tmp_path, directory, segment_size=1024, retention="2s")
    try:
        yield made
    finally:
        made.close()


@pytest.mark.process
def test_kills_while_the_checks_change_leave_no_check_undefined(small: ShardProcesses) -> None:
    _killed_while_changing(small, kills=24, seed=20261226)


@pytest.mark.timelapse
def test_two_hundred_kills_while_the_checks_change(small: ShardProcesses) -> None:
    assert _killed_while_changing(small, kills=200, seed=20261227) > 0
