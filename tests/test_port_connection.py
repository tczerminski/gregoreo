"""The life of one connection of the port: its states, and what moves it between them.

The table is written here a second time, by hand. Then a real `Connection`, on a socket
pair, takes each of its rows once, and a step the table does not have is refused before
anything is read or written.
"""

import contextlib
import socket
from collections.abc import Iterator
from typing import Any

import pytest

from gregoreo.facts.infrastructure.port_codec import OPENING, encode
from gregoreo.ingest.adapters.port.port_server import PortServer
from gregoreo.ingest.application.store import TimeSeriesStore
from gregoreo.ingest.application.stream import Stream
from tests.port_client import labelled
from tests.port_serving import Spied, port_store, written

type Row = tuple[str, str, str]

# (from, event, to).
TABLE: list[Row] = [
    ("OPENING", "OPENED", "HEAD"),
    ("HEAD", "FRAME_BEGUN", "BODY"),
    ("BODY", "FRAME_TAKEN", "ANSWERING"),
    ("ANSWERING", "ANSWER_SENT", "HEAD"),
    # Bytes that do not follow the page: the last word, then the end.
    ("OPENING", "REFUSED", "ENDING"),
    ("HEAD", "REFUSED", "ENDING"),
    ("BODY", "REFUSED", "ENDING"),
    ("ENDING", "ANSWER_SENT", "CLOSED"),
    # The client is gone, wherever it was.
    ("OPENING", "GONE", "CLOSED"),
    ("HEAD", "GONE", "CLOSED"),
    ("BODY", "GONE", "CLOSED"),
    ("ANSWERING", "GONE", "CLOSED"),
    ("ENDING", "GONE", "CLOSED"),
]
READING = ("OPENING", "HEAD", "BODY")

FRAME = encode(labelled(1, "a"))
# The bytes that take a new connection to each state; its last send finds no room.
REACHED_BY = {
    "OPENING": b"",
    "HEAD": OPENING,
    "BODY": OPENING + FRAME[:8],
    "ANSWERING": OPENING + FRAME,
    "ENDING": b"no GREG!",
}
# And what a client then sends, for each event that its bytes cause.
CAUSED_BY = {
    ("OPENING", "OPENED"): OPENING,
    ("HEAD", "FRAME_BEGUN"): FRAME[:8],
    ("BODY", "FRAME_TAKEN"): FRAME[8:],
    ("OPENING", "REFUSED"): b"no GREG!",
    ("HEAD", "REFUSED"): b"\x00\x00\x00\x00\x7f\x00\x00\x00",
    ("BODY", "REFUSED"): b"\xff" * len(FRAME[8:]),
}


class Pair:
    """A new connection, whose socket takes nothing yet, and the client at its other end."""

    def __init__(self, store: TimeSeriesStore) -> None:
        self.client, its = socket.socketpair()
        self.spied = Spied(its, [])
        self.spied.settimeout(0)
        self.spied.takes = lambda _offered: 0
        self.connection = PortServer.Connection(self.spied, Stream(store))

    @property
    def state(self) -> str:
        return self.connection.state.name


@contextlib.contextmanager
def _pair(state: str) -> Iterator[tuple[Pair, TimeSeriesStore]]:
    """A connection brought to `state`."""
    with port_store() as store:
        pair = Pair(store)
        with pair.client, pair.spied:
            if state == "CLOSED":
                pair.client.shutdown(socket.SHUT_WR)
            else:
                pair.client.sendall(REACHED_BY[state])
            if state != "OPENING":
                pair.connection.read()
            assert pair.state == state
            yield pair, store


def test_the_table_is_the_whole_life_of_a_connection() -> None:
    table = PortServer.Connection.TRANSITIONS
    assert sorted((frm.name, event.name, to.name) for (frm, event), to in table.items()) == sorted(
        TABLE
    )
    assert {state.name for state in PortServer.Connection.State} == {*REACHED_BY, "CLOSED"}
    assert {event.name for event in PortServer.Connection.Event} == {event for _, event, _ in TABLE}


def test_the_table_cannot_be_changed() -> None:
    # Every connection of the process reads the one table.
    connection = PortServer.Connection
    table: Any = connection.TRANSITIONS
    step = connection.State.CLOSED, connection.Event.OPENED
    with pytest.raises(TypeError):
        table[step] = connection.State.HEAD
    assert step not in table


@pytest.mark.parametrize(("frm", "event", "to"), TABLE)
def test_each_row_is_taken(frm: str, event: str, to: str) -> None:
    with _pair(frm) as (pair, _):
        if event == "GONE":
            pair.client.close()
        elif event != "ANSWER_SENT":
            pair.client.sendall(CAUSED_BY[frm, event])
        if frm in READING:
            pair.connection.read()
        else:
            pair.spied.takes = None
            pair.connection.send()
        assert pair.state == to


@pytest.mark.parametrize("state", ["ANSWERING", "ENDING", "CLOSED"])
def test_a_read_out_of_turn_is_refused(state: str) -> None:
    # With an answer unsent it would receive a BODY for the head of the frame before.
    with _pair(state) as (pair, store):
        pair.spied.takes = None
        before, reads = written(store), list(pair.spied.reads)
        with pytest.raises(KeyError):
            pair.connection.read()
        assert (pair.state, pair.spied.reads, written(store)) == (state, reads, before)


@pytest.mark.parametrize("state", [*READING, "CLOSED"])
def test_a_send_out_of_turn_is_refused(state: str) -> None:
    with _pair(state) as (pair, _):
        pair.spied.takes = None
        with pytest.raises(KeyError):
            pair.connection.send()
        assert pair.state == state
        assert sum(taken for _, taken in pair.spied.sends) == 0


def test_the_state_is_read_only() -> None:
    with _pair("HEAD") as (pair, _), pytest.raises(AttributeError):
        pair.connection.state = PortServer.Connection.State.CLOSED  # type: ignore[misc]
