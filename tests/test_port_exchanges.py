"""Whole exchanges of the port's page, played against a real `PortServer`.

A frame's vector says what one frame means, and not what `ingest` answers to it. The files
of tests/vectors/port/exchanges/ (the README beside them says how to read one) do, for a
client in any language, and those of bundle_exchanges/ for bundles, on a log with nothing in it. Their bytes are written by hand from the page
(gregoreo/facts/docs/port.md). Only what a log numbers itself is put in from this one, and
the texts for people, which the page leaves to each `ingest`, are not compared.
"""

import json
import struct
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from gregoreo.facts.domain import (
    CheckDefined,
    CheckRemoved,
    Delivered,
    DeliveryFailed,
    DeliveryRestored,
    DomainEvent,
    SampleAppended,
    SeriesDefined,
)
from gregoreo.facts.domain.bundle import Refused
from gregoreo.facts.domain.port import Acknowledged, Frame, StreamEnded
from gregoreo.facts.infrastructure.medium import MemoryMedium
from tests.check_facts import UP, UP_IDENTITY
from tests.definitions_kept import Kept
from tests.delivering import undelivering
from tests.medium_tools import files
from tests.port_client import socket_directory
from tests.port_serving import AT, Loop, frames_of, port_store, received
from tests.stores import copied, memory_events
from tests.test_reported_deliveries import names, opened, owing, sent

EXCHANGES = Path(__file__).parent / "vectors" / "port" / "exchanges"
OF_BUNDLES = EXCHANGES.with_name("bundle_exchanges")

# What each exchange leaves: the facts the log holds of it, in order (a sample by its time, a
# delivery by its hosts), and the hosts whose alerts are still owed.
LEAVES: dict[str, tuple[list[Any], list[str]]] = {
    "a failure opens the delivery problem and a delivery closes it": (
        [DeliveryFailed, ["b"], DeliveryRestored],  # the second failure is not among them
        ["a"],
    ),
    "a refusal and a written fact share a frame of samples": ([1000, 2000, 3000], ["a", "b"]),
    "a stream ended by ingest in the middle of an exchange": ([["a"]], ["b"]),
    "a delivery reported twice": ([["a"], ["b"]], []),
}


def test_every_exchange_is_played() -> None:
    found = {json.loads(file.read_text(encoding="utf-8"))["name"] for file in EXCHANGES.iterdir()}
    assert found == LEAVES.keys()


@pytest.mark.parametrize("name", LEAVES)
def test_an_exchange_is_answered_as_its_file_says(name: str) -> None:
    file = EXCHANGES / f"{name.replace(' ', '_')}.json"
    exchange = json.loads(file.read_text(encoding="utf-8"))
    medium = MemoryMedium()
    own: dict[str, bytes] = {}

    def bytes_of(frames: list[dict[str, str]]) -> bytes:
        """The frames as the file has them, with this log's own values."""
        found = b"".join(bytes.fromhex(frame["bytes"]) for frame in frames)
        for what, value in own.items():
            if what in exchange["given"]:
                given = bytes.fromhex(exchange["given"][what])
                assert len(given) == len(value)
                found = found.replace(given, value)
        return found

    def hosts(fact: Delivered) -> list[str]:
        return [dict(one.name.group.pairs)["host"] for one in fact.deliveries if one.name.group]

    with (
        socket_directory() as directory,
        opened(medium) as store,
        Loop(store, directory / "port") as loop,
    ):
        before, a, b = owing(store, "before", "a", "b")
        assert store.report_delivered([sent(before)]) == []  # no problem is open
        assert names(store) == [a, b]
        undelivering(store)  # from here on only the client reports
        written = len(memory_events(copied(medium)))
        own |= {
            "alert_of_a": struct.pack("<Q", a.lsn),
            "alert_of_b": struct.pack("<Q", b.lsn),
            "check_version": a.version.encode(),
        }
        client = loop.raw()
        for step in exchange["steps"]:
            client.sendall(bytes_of(step["client"]))
            loop.settle()
            answer, ended = received(client)
            # A problem is named by the fact that opened it, and a series by its number:
            # both read from the log.
            for entry in memory_events(copied(medium))[written:]:
                if isinstance(entry.event, DeliveryFailed):
                    own["problem"] = struct.pack("<Q", entry.lsn)
                elif isinstance(entry.event, SeriesDefined):
                    own["series"] = struct.pack("<I", entry.event.series_id)
            assert _without_texts(answer) == _without_texts(bytes_of(step["ingest"]))
            assert ended == (step["ingest"][-1]["kind"] == "STREAM_ENDED")
        assert exchange["given"].keys() <= own.keys()
        left: list[Any] = []
        for entry in memory_events(copied(medium))[written:]:
            match entry.event:
                case SampleAppended(_, sample):
                    left.append(sample.timestamp)
                case Delivered() as fact:
                    left.append(hosts(fact))
                case DeliveryFailed() | DeliveryRestored() as fact:
                    left.append(type(fact))
                case _:
                    pass
        owed = [host for host, of in (("a", a), ("b", b)) if of in names(store)]
        assert (left, owed) == LEAVES[name]


DEFINED, REMOVED = CheckDefined.of(UP, AT), CheckRemoved("up", UP_IDENTITY[3:], AT)

# What each exchange of bundles leaves in a log that had nothing in it.
BUNDLES_LEAVE: dict[str, list[DomainEvent]] = {
    "a bundle is accepted and reported again it writes nothing": [DEFINED],
    "a bundle is refused whole for one report": [DEFINED],
    "a bundle of another log is refused": [DEFINED],
    "a first definition after an end is refused with 19": [DEFINED, REMOVED, DEFINED],
    "a removal and its repeat": [DEFINED, REMOVED],
    "a report that is not valid is about no check": [DEFINED],
    "an unknown fact kind ends the stream": [DEFINED],
}


def test_every_exchange_of_bundles_is_played() -> None:
    found = {json.loads(f.read_text(encoding="utf-8"))["name"] for f in OF_BUNDLES.glob("*.json")}
    assert found == BUNDLES_LEAVE.keys()


@pytest.mark.parametrize("name", BUNDLES_LEAVE)
def test_an_exchange_of_bundles_is_answered_as_its_file_says(name: str) -> None:
    file = OF_BUNDLES / f"{name.replace(' ', '_')}.json"
    exchange = json.loads(file.read_text(encoding="utf-8"))
    given = {what: bytes.fromhex(value) for what, value in exchange["given"].items()}
    medium = MemoryMedium()
    with (
        socket_directory() as directory,
        port_store(medium) as store,
        Loop(store, directory / "port") as loop,
    ):
        own = {"log_id": store.log_id}

        def bytes_of(frames: list[dict[str, str]]) -> bytes:
            """The frames as the file has them, with this log's own values."""
            found = b"".join(bytes.fromhex(frame["bytes"]) for frame in frames)
            for what, value in own.items():
                assert len(given[what]) == len(value)
                found = found.replace(given[what], value)
            return found

        client = loop.raw()
        for step in exchange["steps"]:
            before = files(medium)
            client.sendall(bytes_of(step["client"]))
            loop.settle()
            answer, ended = received(client)
            facts = Kept.of(medium).facts
            names = ("defined", "removed", "defined_again")
            fresh = len(facts) > len(own) - 1
            own |= {
                what: struct.pack("<Q", fact.lsn) for what, fact in zip(names, facts, strict=False)
            }
            assert _without_texts(answer) == _without_texts(bytes_of(step["ingest"]))
            assert ended == (step["ingest"][-1]["kind"] == "STREAM_ENDED")
            assert (files(medium) != before) == fresh, step["says"]
        assert given.keys() == own.keys()
        assert [fact.event for fact in Kept.of(medium).facts] == BUNDLES_LEAVE[name]


def _without_texts(data: bytes) -> list[Frame]:
    """The frames of `ingest`, less each TEXT of a refusal or of its last word; but there must
    be one."""
    found: list[Frame] = []
    for frame in frames_of(data):
        match frame:
            case Acknowledged(refused=refused):
                assert all(refusal.text for refusal in refused)
                found.append(replace(frame, refused=tuple(replace(r, text="") for r in refused)))
            case Refused(refusals=refusals):
                assert all(refusal.text for refusal in refusals)
                found.append(replace(frame, refusals=tuple(replace(r, text="") for r in refusals)))
            case StreamEnded(text=text):
                assert text
                found.append(replace(frame, text=""))
            case _:
                found.append(frame)
    return found
