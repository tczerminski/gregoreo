"""A data directory that another revision wrote is served: `ingest` starts on it, and what
was owed there goes out.

tests/fixtures/before-deliver-reported/ holds the bytes, and its README how they were made
and what to do when a format's version is raised. The tests of the codecs pin the bytes of
one record at a time. These are whole files, by a writer that is not the one tested, so a
layout or a meaning that changed under the same version number shows here.

What is expected is written by hand, from the samples sent. The LSNs are places in the files.
"""

import json
import shutil
from pathlib import Path

import pytest

from gregoreo.deliver.adapters.audit.followed_audit import FollowedAudit
from gregoreo.deliver.adapters.journal.journal import Journal
from gregoreo.deliver.adapters.port.reports import PortReports
from gregoreo.deliver.application.deliverer import Deliverer
from gregoreo.facts.domain import Delivered, DeliveryRestored, ErrorValue, Labels
from gregoreo.facts.domain.checks.base import Alert
from gregoreo.facts.domain.checks.definition import CheckDefined
from gregoreo.facts.infrastructure.audit_follower import AuditFollower
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.port_connection import connect
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.facts.infrastructure.wal import WALCorrupted
from gregoreo.ingest import open_store
from gregoreo.ingest.application.config import load_config
from gregoreo.verify import verify_log
from tests.port_client import socket_directory
from tests.port_serving import Loop
from tests.stores import disk_events

FIXTURE = Path(__file__).parent / "fixtures" / "before-deliver-reported"
START = 1_798_243_200_000  # 2026-12-26T00:00:00Z
STEP = 15_000
NEXT = START + 40 * STEP  # after the 40 requests
END = 8_953 + 2_079  # the last segment's start and size
VERSION = "fd981b52d3db3b2d"  # of the check, by its definition

type Told = tuple[int, str, str, str, int, float]  # LSN, host, from, to, time, value

OWED: list[Told] = [
    (469, "a", "ok", "firing", START, 0.95),
    (622, "b", "ok", "firing", START, 0.95),
    (775, "c", "ok", "firing", START, 0.95),
    (1_029, "a", "firing", "ok", START + STEP, 0.5),
]


def _verified(data: Path, config: Path) -> None:
    with DiskMedium(data, base_of, read_only=True) as medium:
        try:
            assert verify_log(medium, load_config(config)).sections_restored
        except WALCorrupted as error:
            pytest.fail(f"{error}: was a format's version raised? See {FIXTURE / 'README.md'}")


def _told(journal: Path) -> list[Told]:
    """Its lines, which must be of the one check in its version."""
    found = []
    for line in map(json.loads, journal.read_bytes().splitlines()):
        host = line["group"]["host"]
        assert line["series"] == {"__name__": "temp", "host": host}
        assert (line["check"], line["version"], line["cause"]) == ("hot", VERSION, "sample")
        states = line["from"], line["to"]
        found.append((line["lsn"], host, *states, line["timestamp"], line["value"]))
    return found


def test_what_the_release_before_owed_goes_out_and_closes_its_problem(tmp_path: Path) -> None:
    shutil.copytree(FIXTURE, tmp_path, dirs_exist_ok=True)
    data, config, journal = tmp_path / "data", tmp_path / "config", tmp_path / "journal.jsonl"
    _verified(data, config)

    with (
        socket_directory() as directory,
        DiskMedium(data, base_of) as medium,
        open_store(medium, load_config(config), lambda: NEXT) as store,
        Loop(store, directory / "port") as loop,
        DiskMedium(data, base_of, read_only=True) as beside,
    ):
        [problem] = store.problems()
        assert (problem.kind, problem.since_lsn) == ("delivery_failed", 897)
        assert problem.error == ErrorValue("OSError", "[Errno 28] No space left on device")

        # The check was defined where the log began, in a segment no start reads: the
        # snapshots have held it since.
        assert {name: one.lsn for name, one in store.snapshot(END).definitions.items()} == {
            f"hot@{VERSION}": 166
        }

        # Where each host's alert stood last, which only the snapshot still says to a start.
        assert store.snapshot(END).open_alerts.decided == (
            (f"hot@{VERSION}", Labels.of({"host": "a"}), 1_029, Alert.State.OK),
            (f"hot@{VERSION}", Labels.of({"host": "b"}), 622, Alert.State.FIRING),
            (f"hot@{VERSION}", Labels.of({"host": "c"}), 775, Alert.State.FIRING),
        )

        def turn() -> float:
            loop.settle()  # `ingest` does all it can while `deliver` waits
            return 0.0

        reports = PortReports(lambda: connect(directory / "port", 10.0, clock=turn))
        sink = Journal(journal)
        deliverer = Deliverer(FollowedAudit(AuditFollower(beside)), sink, reports, lambda: NEXT)
        try:
            assert deliverer.poll() == 4
            assert _told(journal) == OWED
            assert (store.owed, store.problems()) == ((), ())

            # The states of the check outlived the change of the writer: `b` ends, and `c`,
            # which still fires, is no news.
            [ended, _] = store.append_batch(
                [
                    ({"__name__": "temp", "host": "b"}, NEXT, 0.5),
                    ({"__name__": "temp", "host": "c"}, NEXT, 0.95),
                ]
            ).lsns
            assert ended is not None
            assert deliverer.poll() == 1
            assert _told(journal) == [*OWED, (ended, "b", "firing", "ok", NEXT, 0.5)]
        finally:
            deliverer.stop()
            reports.close()
            sink.close()

    _verified(data, config)
    events = disk_events(data)
    assert [one.lsn for one in events if isinstance(one.event, CheckDefined)] == [166]
    reported = [
        [one.name.lsn for one in event.deliveries] if isinstance(event, Delivered) else "restored"
        for event in (recorded.event for recorded in events)
        if isinstance(event, Delivered | DeliveryRestored)
    ]
    assert reported == [[469, 622, 775, 1_029], "restored", [ended]]
