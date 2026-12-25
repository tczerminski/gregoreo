"""Whole exchanges of the port's page, played against a real `PortServer`.

A frame's vector says what one frame means, and not what `ingest` answers to it. The files
of tests/vectors/port/exchanges/ (the README beside them says how to read one) do, for a
client in any language. Their bytes are written by hand from the page
(gregoreo/facts/docs/port.md). Only what a log numbers itself is put in from this one.
"""

import json
import struct
from pathlib import Path

from gregoreo.facts.domain import Delivered, DeliveryFailed, DeliveryRestored
from gregoreo.facts.infrastructure.medium import MemoryMedium
from tests.port_client import socket_directory
from tests.port_serving import Loop, received
from tests.stores import copied, memory_events
from tests.test_reported_deliveries import facts, names, opened, owing, sent

EXCHANGES = Path(__file__).parent / "vectors" / "port" / "exchanges"


def test_a_failure_opens_the_delivery_problem_and_a_delivery_closes_it() -> None:
    name = "a_failure_opens_the_delivery_problem_and_a_delivery_closes_it.json"
    exchange = json.loads((EXCHANGES / name).read_text(encoding="utf-8"))
    medium = MemoryMedium()
    own: dict[str, bytes] = {}

    def bytes_of(frames: list[dict[str, str]]) -> bytes:
        """The frames as the file has them, with this log's own values."""
        found = b"".join(bytes.fromhex(frame["bytes"]) for frame in frames)
        for what, value in own.items():
            given = bytes.fromhex(exchange["given"][what])
            assert len(given) == len(value)
            found = found.replace(given, value)
        return found

    with (
        socket_directory() as directory,
        opened(medium) as store,
        Loop(store, directory / "port") as loop,
    ):
        before, a, b = owing(store, "before", "a", "b")
        assert store.report_delivered([sent(before)]) == []  # no problem is open
        assert names(store) == [a, b]
        written = len(facts(medium))
        own |= {
            "alert_of_a": struct.pack("<Q", a.lsn),
            "alert_of_b": struct.pack("<Q", b.lsn),
            "check_version": a.version.encode(),
        }
        client = loop.raw()
        for step in exchange["steps"]:
            client.sendall(bytes_of(step["client"]))
            loop.settle()
            answer = received(client)
            # The problem is named by the fact that opened it, read from the log.
            *_, opening = [
                entry.lsn
                for entry in memory_events(copied(medium))
                if isinstance(entry.event, DeliveryFailed)
            ]
            own["problem"] = struct.pack("<Q", opening)
            assert (answer[0].hex(" "), answer[1]) == (bytes_of(step["ingest"]).hex(" "), False)
        assert own.keys() == exchange["given"].keys()
        # The second failure is not among them.
        kinds = [type(fact) for fact in facts(medium)[written:]]
        assert kinds == [DeliveryFailed, Delivered, DeliveryRestored]
