"""How a stream of the port ends, and what is left when `ingest` does.

Of gregoreo/facts/docs/port.md: the last word and its codes, a client that closes
its side or is gone, a log that fails. Then a death at any write or before any
acknowledgement, after which a client reports again what was not settled; and
streams damaged at random, which end alone. The loop is taken a round at a time
(tests/port_serving.py), and nothing is timed.
"""

import contextlib
import errno
import gc
import json
import socket
import struct
import weakref
from collections import Counter
from collections.abc import Iterator
from pathlib import Path
from typing import Any, NoReturn

import pytest
from hypothesis import event, given
from hypothesis import strategies as st

from gregoreo.facts.domain import CheckDefined, CheckRemoved
from gregoreo.facts.domain.bundle import Accepted, Bundle, Refused
from gregoreo.facts.domain.checks import SeriesPhaseChanged
from gregoreo.facts.domain.checks.decisions import AlertChanged
from gregoreo.facts.domain.owed import Owed
from gregoreo.facts.domain.port import (
    Acknowledged,
    Block,
    EndCode,
    LabelledSamples,
    LabelledSeries,
    Samples,
    StreamEnded,
)
from gregoreo.facts.infrastructure.medium import MemoryMedium, SimulatedCrash
from gregoreo.facts.infrastructure.port_codec import OPENING, encode
from gregoreo.ingest import open_memory_store
from gregoreo.ingest.application.store import TimeSeriesStore
from tests import port_deliveries as reports
from tests.bundling import in_force
from tests.check_facts import HOT_60, HOT_65, NEW, UP
from tests.definitions_kept import Kept
from tests.faults import for_each_failure
from tests.medium_tools import files
from tests.port_bundles import BUNDLE, bundled, defined
from tests.port_client import (
    NO_REPORTS,
    Reported,
    StreamOver,
    by_id,
    labelled,
    socket_directory,
)
from tests.port_serving import (
    AT,
    LIMIT,
    Loop,
    Spied,
    a_byte_at_a_time,
    frames_of,
    heard,
    port_store,
    received,
    seeded,
    stuck,
    up_to,
    wide,
    written,
)
from tests.reported_kinds import define, remove
from tests.stores import copied, events_from, log_of, open_test_store
from tests.test_port_codec import framed
from tests.test_stream import Buggy, Outbox

VECTORS = Path(__file__).parent / "vectors" / "port"


@pytest.fixture
def path() -> Iterator[Path]:
    with socket_directory() as directory:
        yield directory / "port"


# --- the end of a stream --------------------------------------------------------------------


def test_a_half_closed_stream_is_settled_acknowledged_and_closed(path: Path) -> None:
    with port_store() as store, Loop(store, path) as loop:
        frames = [encode(labelled(time, "a")) for time in (1, 2, 3)]
        client = loop.raw(OPENING + frames[0] + frames[1] + frames[2][:-1])
        client.shutdown(socket.SHUT_WR)
        loop.settle()
        answer, ended = received(client)
        # The part of a frame is dropped without a word.
        assert [type(frame) for frame in frames_of(answer)] == [
            Owed.Summary,
            Acknowledged,
            Acknowledged,
        ]
        assert (up_to(frames_of(answer)), ended) == ([1, 2], True)
        assert written(store) == [("a", 1, 1.0), ("a", 2, 1.0)]
        assert loop.connections == 0


def test_a_half_closed_stream_ends_only_once_its_acknowledgements_are_read(path: Path) -> None:
    with port_store() as store, Loop(store, path) as loop:
        client, _ = stuck(loop, [encode(wide(time, "slow")) for time in (1, 2)])
        client.shutdown(socket.SHUT_WR)
        answer, ended = heard(loop, client)
        assert (up_to(frames_of(answer)), ended) == ([2_501, 5_002], True)
        assert loop.connections == 0


@pytest.mark.parametrize("sent", [b"", OPENING, OPENING + encode(NO_REPORTS)[:5]])
def test_a_client_that_leaves_without_a_whole_frame_leaves_nothing(path: Path, sent: bytes) -> None:
    medium = MemoryMedium()
    with port_store(medium) as store, Loop(store, path) as loop:
        before = files(medium)
        client = loop.raw(sent)
        loop.settle()
        client.shutdown(socket.SHUT_WR)
        loop.settle()
        assert received(client) == (b"", True)
        assert (files(medium), loop.connections) == (before, 0)


def _damaged() -> dict[str, tuple[bytes, int]]:
    """Every client's frame of the shared vectors that ends a stream, and its code."""
    found = {}
    for file in sorted(VECTORS.glob("*.json")):
        vector = json.loads(file.read_text(encoding="utf-8"))
        if vector["from"] == "client" and vector.get("ends_with", 1) != 1:
            found[file.stem] = bytes.fromhex(vector["bytes"]), vector["ends_with"]
    return found


DAMAGED = _damaged()


def test_a_bad_frame_ends_its_stream_with_its_code_and_nothing_of_it_is_written(
    path: Path,
) -> None:
    assert {code for _, code in DAMAGED.values()} == {2, 3, 4}
    with port_store() as store, Loop(store, path) as loop:
        for time, (name, (bad, code)) in enumerate(DAMAGED.items(), 1):
            before = len(written(store))
            good, after = encode(labelled(time, "a")), encode(labelled(time, "after"))
            client = loop.raw(OPENING + good + bad + after)
            loop.settle()
            answer, ended = received(client)
            *_, ack, last = frames_of(answer)
            assert isinstance(ack, Acknowledged), name
            assert isinstance(last, StreamEnded), name
            assert (ack.up_to, last.code, ended) == (1, code, True), name
            assert last.text, name
            assert written(store)[before:] == [("a", time, 1.0)], name
            assert loop.connections == 0, name


@pytest.mark.parametrize("code", [2, 3, 4])
def test_the_last_word_waits_for_a_client_whose_send_failed(path: Path, code: int) -> None:
    # Megabytes behind the bad frame: the stream ends while the client still sends. A
    # client that gave up at the failed send would never learn which frame to leave out,
    # and would end its next stream with it, and the next.
    bad = next(frame for frame, its in DAMAGED.values() if its == code)
    behind = encode(labelled(3, "after")) * 70_000
    assert len(behind) > 4 << 20

    def pushed(client: socket.socket, loop: Loop) -> None:
        """Send all of `behind`, as far as the loop makes room for it."""
        rest = memoryview(behind)
        for _ in range(1_000):
            with contextlib.suppress(BlockingIOError):
                rest = rest[client.send(rest) :]
            loop.settle()

    with port_store() as store, Loop(store, path) as loop:
        client = loop.raw(OPENING + b"".join(encode(labelled(t, "a")) for t in (1, 2)) + bad)
        with pytest.raises(BrokenPipeError):
            pushed(client, loop)
        answer, ended = received(client)
        owed, *acks, last = frames_of(answer)
        assert isinstance(owed, Owed.Summary)
        assert [ack.up_to for ack in acks if isinstance(ack, Acknowledged)] == [1, 2]
        assert len(acks) == 2
        assert isinstance(last, StreamEnded)
        assert (last.code, ended) == (code, True)
        assert written(store) == [("a", 1, 1.0), ("a", 2, 1.0)]


def _openings() -> list[bytes]:
    return [
        bytes.fromhex(json.loads(file.read_text(encoding="utf-8"))["bytes"])
        for file in sorted(VECTORS.glob("opening_*.json"))
    ]


@pytest.mark.parametrize("opening", _openings(), ids=lambda opening: opening.hex())
def test_a_bad_opening_ends_the_stream_and_no_frame_is_read(path: Path, opening: bytes) -> None:
    medium = MemoryMedium()
    with port_store(medium) as store, Loop(store, path) as loop:
        before = files(medium)
        client = loop.raw(opening + encode(labelled(1, "a")))
        loop.settle()
        answer, ended = received(client)
        [last] = frames_of(answer)
        assert isinstance(last, StreamEnded)
        assert (last.code, ended) == (EndCode.BAD_OPENING, True)
        assert loop.listener.accepted[0].received == len(OPENING)
        assert files(medium) == before


def test_a_frame_over_the_limit_is_refused_by_its_first_8_bytes(path: Path) -> None:
    with port_store() as store, Loop(store, path) as loop:
        client = loop.raw(OPENING + struct.pack("<IB3x", LIMIT + 1, 1))
        loop.settle()
        [last] = frames_of(received(client)[0])
        assert isinstance(last, StreamEnded)
        assert last.code == EndCode.TOO_LONG


def test_an_id_never_given_ends_the_stream_as_a_bad_body_does(path: Path) -> None:
    # Only the stream can say so, not the codec: the same end all the same.
    with port_store() as store, Loop(store, path) as loop:
        client = loop.client()
        [(series_id, _)] = client.report(labelled(1, "a")).series
        client.send(by_id(2, series_id, series_id + 1))
        with pytest.raises(StreamOver) as over:
            client.acknowledged()
        assert over.value.ended is not None
        assert over.value.ended.code == EndCode.BAD_BODY
        assert client.read() is None
        assert written(store) == [("a", 1, 1.0)]


def test_the_last_word_reaches_a_client_that_takes_a_byte_at_a_time(path: Path) -> None:
    with port_store() as store, Loop(store, path) as loop:
        client = loop.raw()
        [other_side] = loop.listener.accepted
        other_side.takes = a_byte_at_a_time()
        bad, code = DAMAGED["kind_127"]
        client.sendall(OPENING + encode(NO_REPORTS) + bad)
        answer, ended = heard(loop, client)
        *_, ack, last = frames_of(answer)
        assert isinstance(ack, Acknowledged)
        assert isinstance(last, StreamEnded)
        assert (last.code, ended, loop.connections) == (code, True, 0)


_GONE = [BrokenPipeError(), ConnectionResetError()]


@pytest.mark.parametrize("error", _GONE, ids=repr)
def test_an_acknowledgement_that_cannot_be_sent_changes_nothing(path: Path, error: OSError) -> None:
    with port_store() as store, Loop(store, path) as loop:
        good = loop.client()
        good.report(NO_REPORTS)
        client = loop.raw(OPENING)
        loop.settle()
        client.sendall(encode(labelled(1, "gone")))
        loop.listener.accepted[1].takes = lambda _offered: _raise(error)
        loop.settle()
        assert written(store) == [("gone", 1, 1.0)]
        assert loop.connections == 1
        assert good.report(labelled(2, "gone")).refused == ()


@pytest.mark.parametrize("error", _GONE, ids=repr)
def test_an_answer_to_a_bundle_that_cannot_be_sent_changes_nothing(
    path: Path, error: OSError
) -> None:
    """The bundle is in force, and its client gets the same LSNs when it asks again."""
    medium = MemoryMedium()
    with port_store(medium) as store, Loop(store, path) as loop:
        good = loop.client()
        good.report(NO_REPORTS)
        client = loop.raw(OPENING)
        loop.settle()
        bundle = Bundle(store.log_id, 0, (define(HOT_60), define(UP)))
        client.sendall(encode(bundle))
        loop.listener.accepted[1].takes = lambda _offered: _raise(error)
        loop.settle()
        assert loop.connections == 1
        held = in_force(store)
        assert held.keys() == {"hot", "up"}
        before = files(medium)
        assert good.report_bundle(bundle) == Accepted(2, (held["hot"], held["up"]))
        assert files(medium) == before


def _raise(error: BaseException) -> NoReturn:
    raise error


def test_a_client_gone_before_its_acknowledgement_changes_nothing(path: Path) -> None:
    # As the kernel has it: the frame is still there to read, the send is a broken pipe.
    with port_store() as store, Loop(store, path) as loop:
        client = loop.raw(OPENING + encode(labelled(1, "gone")))
        client.close()
        loop.settle()
        assert written(store) == [("gone", 1, 1.0)]
        assert loop.connections == 0


def test_a_client_that_left_leaves_nothing_behind(path: Path) -> None:
    # Or a client that reconnects for ever fills the memory. What the server keeps for a
    # connection is what it registered with it.
    with port_store() as store, Loop(store, path) as loop:
        client = loop.raw(OPENING)
        loop.settle()
        kept = weakref.ref(loop.selector.get_key(loop.listener.accepted[0]).data)
        assert kept() is not None
        client.close()
        loop.settle()
        gc.collect()
        assert kept() is None


@pytest.mark.parametrize(
    "error",
    [
        ConnectionResetError(errno.ECONNRESET, "Connection reset by peer"),
        OSError(errno.ENOBUFS, "No buffer space available"),
    ],
    ids=repr,
)
def test_a_receive_that_fails_costs_its_own_connection_only(path: Path, error: OSError) -> None:
    with port_store() as store, Loop(store, path) as loop:
        loop.raw(OPENING)
        loop.settle()
        client = loop.raw(OPENING)
        loop.settle()
        client.sendall(encode(labelled(1, "a")))
        loop.listener.accepted[1].fails = error
        loop.settle()
        assert (written(store), loop.connections) == ([], 1)


def test_an_accept_that_fails_ends_nothing(path: Path) -> None:
    # Too many open files, say. The client waits in the kernel, and is taken later.
    with port_store() as store, Loop(store, path) as loop:
        loop.listener.fails = OSError(errno.EMFILE, "Too many open files")
        assert loop.client().report(labelled(1, "a")).up_to == 1


_RAISED = [
    OSError(errno.EIO, "Input/output error"),
    OSError(errno.ENOSPC, "No space left on device"),
    BlockingIOError(errno.EAGAIN, "a disk that would block"),
    TypeError("a bug"),
    ValueError("another bug"),
]


@pytest.mark.parametrize("command", ["append_batch", "report_bundle"])
@pytest.mark.parametrize("error", _RAISED, ids=repr)
def test_what_the_store_raises_leaves_the_server_and_nobody_is_told(
    path: Path, error: Exception, command: str
) -> None:
    # It ends the process (serving.log_failure_exits). An OSError of the log
    # must not pass for one of a socket, which costs its own connection only.
    with port_store() as store, Loop(store, path) as loop:
        frames: dict[str, Any] = {
            "append_batch": labelled(1, "a"),
            "report_bundle": Bundle(store.log_id, 0, (define(UP),)),
        }
        client = loop.raw(OPENING + encode(frames[command]))
        vars(store)[command] = lambda _given: _raise(error)
        with pytest.raises(type(error)) as raised:
            loop.settle()
        assert raised.value is error
        assert loop.listener.accepted[0].sends == []
        assert received(client) == (b"", False)


def test_a_stopped_ingest_ends_its_streams_without_a_word(path: Path) -> None:
    with port_store() as store, Loop(store, path) as loop:
        client = loop.raw(OPENING + encode(labelled(1, "a")) + encode(NO_REPORTS)[:5])
        loop.settle()
        loop.server.close()
        answer, ended = received(client)
        assert ([type(f) for f in frames_of(answer)], ended) == ([Owed.Summary, Acknowledged], True)


def test_a_stop_does_not_wait_for_a_client_that_does_not_read(path: Path) -> None:
    # Its answer is cut, and it reports the frame again: that is what a stream that
    # ends without a word asks of it.
    with port_store() as store, Loop(store, path) as loop:
        client, other_side = stuck(loop, [encode(wide(1, "greedy"))])
        loop.settle()
        assert other_side.unsent > 0
        sends = list(other_side.sends)
        loop.server.close()
        answer, ended = received(client)
        assert ended
        assert len(answer) == sum(taken for _, taken in sends)
        assert other_side.sends == sends


# --- a death at any moment ---------------------------------------------------------------------

HOSTS = ("hot", "cold")
FACTS = [(time, 99.0 if time % 2 else 1.0) for time in range(1, 6)]


class _Source:
    """What a client reports, two hosts a frame, and how much of it is settled."""

    def __init__(self) -> None:
        self.settled = 0

    def report(self, loop: Loop) -> None:
        """All that is not settled, on a new stream: by labels first, then by id. All of it is
        sent before the first acknowledgement is read."""
        client, left, ids = loop.client(), FACTS[self.settled :], list[int]()
        for n, (time, value) in enumerate(left):
            frame = labelled(time, *HOSTS, value=value)
            if n == 0:
                ids = [series_id for series_id, _ in client.report(frame).series]
                self.settled += 1
            else:
                client.send(by_id(time, *ids, value=value))
        for _ in left[1:]:
            client.acknowledged()
            self.settled += 1


def _facts(medium: MemoryMedium) -> tuple[list[Any], list[Any]]:
    """What a restart finds: the samples in order, and what the check decided on them."""
    with _checked(medium) as store:
        return written(store), [
            (entry.event.series_id, entry.event.from_phase, entry.event.to_phase)
            for entry in events_from(log_of(store))
            if isinstance(entry.event, SeriesPhaseChanged)
        ]


def _checked(medium: MemoryMedium) -> TimeSeriesStore:
    return open_test_store(medium, [Buggy()], Outbox(), lambda: AT, segment_size=256)


def _uninterrupted(path: Path) -> tuple[list[Any], list[Any]]:
    medium = MemoryMedium()
    with _checked(medium) as store, Loop(store, path) as loop:
        _Source().report(loop)
    samples, decisions = _facts(medium.crash())
    assert samples == [(host, time, value) for time, value in FACTS for host in HOSTS]
    assert decisions
    return samples, decisions


def test_a_crash_at_any_write_loses_and_repeats_nothing(path: Path) -> None:
    expected = _uninterrupted(path)
    source = _Source()

    def scenario(medium: MemoryMedium) -> None:
        source.settled = 0
        with _checked(medium) as store, Loop(store, path) as loop:
            source.report(loop)

    def check(medium: MemoryMedium) -> None:
        settled = source.settled
        with _checked(medium) as store:
            assert len(written(store)) >= 2 * settled, "an acknowledged sample is gone"
            with Loop(store, path) as loop:
                source.report(loop)
        assert source.settled == len(FACTS)
        assert _facts(medium.crash()) == expected

    assert for_each_failure(scenario, check, deletes=True) > 10


@pytest.mark.parametrize("last", range(len(FACTS)))
def test_killed_after_the_sync_and_before_the_acknowledgement(path: Path, last: int) -> None:
    # The frame after `last` acknowledged ones is durable, and its client does not know.
    expected = _uninterrupted(path)
    medium, source = MemoryMedium(), _Source()

    answers = [0]

    def takes(offered: int) -> int:
        if answers[0] == last:
            raise SimulatedCrash
        answers[0] += 1
        return offered

    with _checked(medium) as store, Loop(store, path) as loop:
        accept = loop.listener.accept

        def accepted() -> tuple[socket.socket, Any]:
            connection, address = accept()
            assert isinstance(connection, Spied)
            connection.takes = takes
            return connection, address

        vars(loop.listener)["accept"] = accepted
        with pytest.raises(SimulatedCrash):
            source.report(loop)
        assert len(written(store)) == 2 * (last + 1)
    after = medium.crash()
    with _checked(after) as store, Loop(store, path) as loop:
        source.report(loop)
        assert len(written(store)) == 2 * len(FACTS)
    assert _facts(after.crash()) == expected


# --- and of checks defined, replaced and removed --------------------------------------------------


class _Operator:
    """A client that changes the checks between its samples. What was not answered it reports
    again on a new stream, as it was: it does not know how much of it `ingest` took."""

    def __init__(self) -> None:
        self.answers: list[Any] = []
        self.unanswered: Reported | Bundle | None = None

    def report(self, loop: Loop, store: TimeSeriesStore, upto: int = 7) -> None:
        client = loop.client()
        while len(self.answers) < upto:
            if self.unanswered is None:
                self.unanswered = self._next(store)
            again = self.unanswered
            if isinstance(again, Bundle):
                answer = client.report_bundle(again)
                assert isinstance(answer, Accepted), answer
                self.answers.append(answer.lsns)
            else:
                ack = client.report(again)
                assert ack.refused == ()
                self.answers.append(ack.series)
            self.unanswered = None

    def _next(self, store: TimeSeriesStore) -> Reported | Bundle:
        """Each frame from the answers before it, and up to where the audit goes by now."""

        def bundle(*reports: Bundle.Report) -> Bundle:
            read_up_to = max((entry.lsn for entry in store.audit()), default=0)
            return Bundle(store.log_id, read_up_to, reports)

        def temp(time: int, value: float) -> LabelledSamples:
            return LabelledSamples((LabelledSeries((("__name__", "temp"),), ((time, value),)),))

        match len(self.answers):
            case 0:
                return bundle(define(HOT_60), define(UP))
            case 1:
                return temp(1, 62.0)  # fires
            case 2:
                return bundle(define(HOT_65, self.answers[0][0]), define(NEW))
            case 3:
                return temp(2, 66.0)
            case 4:
                [(hot, _), (_, up)] = self.answers[2], self.answers[0]
                return bundle(remove("up", up), remove("hot", hot))
            case 5:
                return temp(3, 70.0)
            case _:
                return bundle(define(HOT_60))  # anew


def _served(medium: MemoryMedium, size: int) -> TimeSeriesStore:
    """A start that is told of no check: those of the log stay as they are."""
    return open_memory_store(medium, clock=lambda: AT, segment_size=size, definitions=None)


# Segments that never fill, and some that roll at every batch of samples.
_SIZES = [64 << 20, 300]


def _operated(path: Path, size: int) -> tuple[list[Any], list[Any]]:
    """The answers, and every fact of the log, when nothing goes wrong."""
    medium, operator = MemoryMedium(), _Operator()
    with _served(medium, size) as store, Loop(store, path) as loop:
        operator.report(loop, store)
    facts = Kept.of(medium).events
    decided = [entry.event for entry in facts if isinstance(entry.event, AlertChanged)]
    assert len(decided) == 3  # each version of `hot`, and `new`
    return operator.answers, facts


@pytest.mark.parametrize("size", _SIZES, ids=["one segment", "a roll at every batch"])
def test_a_crash_at_any_write_of_a_stream_of_bundles(path: Path, size: int) -> None:
    """What was answered is there, what was not is there whole or not at all, and once all is
    answered the log and the answers are those of a stream that nothing befell."""

    def numbered(answers: list[Any], events: list[Any]) -> tuple[list[Any], list[Any]]:
        """Each LSN by which of the definitions and removals it is, 0 for none: a roll that a
        crash prevented comes later, and moves the LSNs after it."""
        changed = [e.lsn for e in events if isinstance(e.event, (CheckDefined, CheckRemoved))]
        order = {0: 0} | {lsn: n for n, lsn in enumerate(changed, 1)}
        lsns = [
            tuple(map(order.__getitem__, one)) if n % 2 == 0 else one
            for n, one in enumerate(answers)
        ]
        return lsns, [entry.event for entry in events]

    answers, facts = numbered(*_operated(path, size))
    assert [answers[n] for n in (0, 2, 4, 6)] == [(1, 2), (3, 4), (5, 6), (7,)]
    operator = _Operator()
    whole = Counter[str]()

    def scenario(medium: MemoryMedium) -> None:
        nonlocal operator
        operator = _Operator()
        with _served(medium, size) as store, Loop(store, path) as loop:
            operator.report(loop, store)

    def check(medium: MemoryMedium) -> None:
        with _served(medium, size) as store, Loop(store, path) as loop:
            there = {fact.lsn for fact in Kept.of(medium).facts}
            answered = {lsn for n in (0, 2, 4, 6) for lsn in _lsns(operator.answers, n) if lsn}
            assert answered <= there, "an accepted fact is gone"
            expected = list(answers)
            if isinstance(operator.unanswered, Bundle):
                more = len(there - answered)
                assert more in (0, len(operator.unanswered.reports)), "a part of a bundle"
                whole["all" if more else "nothing"] += 1
                if more and len(operator.answers) == 4:
                    expected[4] = (0, 0)  # nothing is there to remove any more
            operator.report(loop, store)
        assert numbered(operator.answers, Kept.of(medium).events) == (expected, facts)

    assert for_each_failure(scenario, check, deletes=True) > 10
    assert whole.keys() == {"all", "nothing"}


def _lsns(answers: list[Any], n: int) -> tuple[int, ...]:
    return answers[n] if n < len(answers) else ()


@pytest.mark.parametrize("last", [0, 2, 4, 6])
def test_killed_after_the_sync_and_before_the_answer_to_a_bundle(path: Path, last: int) -> None:
    """The bundle is durable and its client does not know: it reports it again on a new
    stream, is answered with the same LSNs, and nothing is written."""
    answers, facts = _operated(path, _SIZES[0])
    medium, operator = MemoryMedium(), _Operator()
    with _served(medium, _SIZES[0]) as store, Loop(store, path) as loop:
        operator.report(loop, store, last)
        loop.settle()

        def dies(_offered: int) -> NoReturn:
            raise SimulatedCrash

        # On a stream of its own, whose first send is this answer.
        accept = loop.listener.accept

        def accepted() -> tuple[socket.socket, Any]:
            connection, address = accept()
            assert isinstance(connection, Spied)
            connection.takes = dies
            return connection, address

        vars(loop.listener)["accept"] = accepted
        with pytest.raises(SimulatedCrash):
            operator.report(loop, store, last + 1)
    assert operator.unanswered is not None
    after = medium.crash()
    with _served(after, _SIZES[0]) as store, Loop(store, path) as loop:
        before = files(after)
        operator.report(loop, store, last + 1)
        # The removals are of nothing by now, so they are answered with 0.
        assert operator.answers[last] == ((0, 0) if last == 4 else answers[last])
        assert files(after) == before
        operator.report(loop, store)
    assert Kept.of(after).events == facts


# --- any bytes at all -------------------------------------------------------------------------


@given(
    drawn=st.lists(
        st.tuples(
            st.sampled_from(["labels", "ids", "delivered", "failed", "bundle", "bundle"]),
            st.lists(st.integers(0, 1), min_size=1, max_size=5),
        ),
        min_size=1,
        max_size=4,
    ),
    which=st.integers(0, 3),
    # The head; what follows it, where the counts are; anywhere.
    where=st.integers(0, 7) | st.integers(8, 39) | st.integers(8, 200),
    byte=st.sampled_from([0, 1, 4, 128, 255]) | st.integers(0, 255),
    cuts=st.lists(st.integers(0, 400), max_size=4),
)
def test_a_damaged_stream_ends_and_the_process_lives(
    drawn: list[tuple[str, list[int]]], which: int, where: int, byte: int, cuts: list[int]
) -> None:
    medium, *ids = seeded()
    with port_store(copied(medium)) as twin:
        log_id = twin.log_id

    def frame_of(time: int, kind: str, series: list[int]) -> bytes:
        match kind:
            case "labels":
                return encode(labelled(time, *("ab"[i] for i in series)))
            case "ids":
                of = tuple(ids[i] for i in series)
                return encode(Samples((Block(time, 0, (1.0,) * len(series), of),)))
            case "bundle":  # a check named twice is refused, and one in force needs no write
                made_of = [defined((HOT_60, NEW)[i]) for i in series]
                return framed(BUNDLE, bundled(*made_of, log_id=log_id, read_up_to=0))
            case _:  # of notifications nobody owes: each is refused
                names = [reports.notification(about=i) for i in series]
                made = reports.delivered if kind == "delivered" else reports.failed
                number = reports.DELIVERED if kind == "delivered" else reports.DELIVERY_FAILED
                return framed(number, reports.body(*map(made, names)))

    frames = [frame_of(time, *of) for time, of in enumerate(drawn, 2)]
    which %= len(frames)
    damaged = bytearray(frames[which])
    damaged[where % len(damaged)] = byte
    data = OPENING + b"".join([*frames[:which], damaged, *frames[which + 1 :]])
    with (
        socket_directory() as directory,
        port_store(medium) as store,
        Loop(store, directory / "port") as loop,
    ):
        client = loop.raw()
        ends = sorted({min(cut, len(data)) for cut in cuts} | {len(data)})
        with contextlib.suppress(ConnectionError):  # it may end before all is sent
            for start, end in zip([0, *ends], ends, strict=False):
                client.sendall(data[start:end])
                loop.settle()
            client.shutdown(socket.SHUT_WR)
        answer, ended = heard(loop, client)
        told = [frame for frame in frames_of(answer) if not isinstance(frame, Owed.Summary)]
        acks = [f for f in told if isinstance(f, (Acknowledged, Accepted, Refused))]
        # Acknowledgements, then STREAM_ENDED or nothing.
        for last in told[len(acks) :]:
            assert last is told[-1]
            assert isinstance(last, StreamEnded)
            assert last.code in (EndCode.UNKNOWN_KIND, EndCode.TOO_LONG, EndCode.BAD_BODY)
            event(f"ended with code {last.code}")
        assert len(acks) >= which, "a good frame before the damaged one was lost"
        assert (ended, loop.connections) == (True, 0)
        # What is written is what was acknowledged, no more.
        settled = refused = up_to = 0
        accepted = set[int]()
        for ack in acks:
            reports_of_it, up_to = ack.up_to - up_to, ack.up_to
            match ack:
                case Acknowledged():
                    settled += reports_of_it
                    refused += len(ack.refused)
                case Accepted():
                    accepted |= {*ack.lsns} - {0}
                    event("a bundle accepted")
                case _:
                    event("a bundle refused")
        assert len(written(store)) - 2 <= settled - refused
        assert {fact.lsn for fact in Kept.of(medium).facts} == accepted
        assert loop.client().report(labelled(2**62, "z")).refused == ()
