"""A BUNDLE sent to the port of an `ingest` that serves: gregoreo/facts/docs/port.md, "BUNDLE",
"ACCEPTED" and "REFUSED", held on the wire.

How a bundle is judged is tests/test_judging_a_bundle.py's, what it does to a store is
tests/test_report_bundle.py's, and its bytes are tests/test_port_bundle_frames.py's. Here is
what lies between: a client defines, replaces and removes checks through a socket while
samples come, is answered once all of it is written and decided, and is told what the store
said, in the order it sent its frames.

A bundle's bytes are put together from the page (tests/port_bundles.py). An LSN is worked out
by hand: the first fact of a record lies 29 bytes into it, a first definition of d bytes takes
d + 4 of them, one that replaces another d + 12, the removal of a check whose name has n bytes
n + 30. Everything is counted, nothing is timed.
"""

import contextlib
import struct
from collections.abc import Iterator, Sequence
from pathlib import Path
from typing import Any

import pytest

from gregoreo.facts.domain import CheckDefined, CheckQuarantined, CheckRemoved
from gregoreo.facts.domain.bundle import Accepted, Bundle, BundleRefusal, Refused
from gregoreo.facts.domain.checks.base import AlertTransition
from gregoreo.facts.domain.owed import Owed
from gregoreo.facts.domain.port import (
    Acknowledged,
    EndCode,
    Frame,
    LabelledSamples,
    LabelledSeries,
    ProblemClosed,
    ProblemOpen,
    StreamEnded,
)
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.port_codec import OPENING, encode
from gregoreo.ingest.application.store import TimeSeriesStore
from tests.bundling import Read, at_most_pairs, end_of, in_force, on_disk
from tests.check_facts import (
    HOT_60,
    HOT_60_IDENTITY,
    HOT_65,
    HOT_70,
    NEW,
    UP,
    UP_07,
    UP_IDENTITY,
)
from tests.definitions_kept import Kept
from tests.medium_tools import PortSpy, files
from tests.port_bundles import (
    ACCEPTED,
    BUNDLE,
    REFUSED,
    accepted,
    bundled,
    defined,
    refused,
    removed,
)
from tests.port_client import NO_REPORTS, PortClient, StreamOver, labelled, socket_directory
from tests.port_serving import (
    LIMIT,
    Loop,
    Spied,
    a_byte_at_a_time,
    frames_of,
    heard,
    port_store,
    received,
    stuck,
    written,
)
from tests.reported_kinds import define, remove
from tests.shard_starts import Lives, Shard
from tests.stores import copied
from tests.test_checks_from_the_log import RaisesAtASeries
from tests.test_port_codec import framed
from tests.test_report_bundle import (
    WRITTEN,
    Calls,
    two_segments,  # noqa: F401  (that module's fixture)
)

FIRST = 29
SENT = ("send", "the client")
NOTHING_OWED = Owed.Summary(0, 0)


@pytest.fixture
def path() -> Iterator[Path]:
    with socket_directory() as directory:
        yield directory / "port"


@pytest.fixture
def shard(tmp_path: Path) -> Iterator[Shard]:
    data = tmp_path / "shard"
    data.mkdir()
    with Shard(data) as shard:
        yield shard


def sample(time: int, value: float, name: str = "up") -> LabelledSamples:
    return LabelledSamples((LabelledSeries((("__name__", name),), ((time, value),)),))


def of(store: TimeSeriesStore, *reports: bytes, read_up_to: int | None = None) -> bytes:
    """The BUNDLE of a client that has read all of this log, or up to `read_up_to`."""
    end = end_of(store) if read_up_to is None else read_up_to
    return framed(BUNDLE, bundled(*reports, log_id=store.log_id, read_up_to=end))


def reported(client: PortClient, store: TimeSeriesStore, *reports: Bundle.Report) -> Any:
    """What that client is answered."""
    return client.report_bundle(Bundle(store.log_id, end_of(store), reports))


def told(frame: Frame) -> tuple[int, list[tuple[int, int, int]]]:
    """UP_TO of a REFUSED, and of each refusal its place, code and LSN."""
    assert isinstance(frame, Refused), frame
    assert all(refusal.text for refusal in frame.refusals)
    return frame.up_to, [(one.place, one.code, one.lsn) for one in frame.refusals]


def noted(other_side: Spied, calls: Calls) -> None:
    """Each send of the server among the calls of its disk, where it happened."""

    def takes(offered: int) -> int:
        calls.calls.append(SENT)
        return offered

    other_side.takes = takes


# --- a bundle and its answer --------------------------------------------------------------------


def test_a_bundle_is_answered_once_it_is_written_and_decided(shard: Shard, path: Path) -> None:
    calls = Calls()
    store = shard.start(None, ops=calls)
    shard.sample(1_000, 0.9, {"__name__": "up"})
    with Loop(store, path) as loop:
        client = loop.raw(OPENING)
        loop.settle()
        [other_side] = loop.listener.accepted
        noted(other_side, calls)
        record = end_of(store)
        frame = of(store, defined(UP), read_up_to=0)
        assert len(frame) == 192  # as the page writes it out
        client.sendall(frame)
        # The record, the audit, and one send of all there is to say.
        assert calls.since(loop.settle) == ([*WRITTEN, SENT], 0)
        # OWED of nothing, then the LSN of the fact.
        fact = record + FIRST
        assert received(client) == (
            framed(132, bytes(16)) + framed(ACCEPTED, accepted(1, fact)),
            False,
        )
        assert shard.facts(CheckDefined)[-1].lsn == fact
        assert shard.owed() == []  # the sample was there before the check
        client.sendall(encode(sample(2_000, 0.9)))
        loop.settle()
        [fired] = [lsn for _, _, lsn, *_ in _owed(shard)]
        assert frames_of(received(client)[0]) == [
            Owed.Summary(1, fired),
            Acknowledged(2, ((1, 0),), ()),
        ]
    assert _owed(shard) == [(UP_IDENTITY, "firing", fired, 2_000, 0.9)]


def _owed(shard: Shard) -> list[Any]:
    """`Shard.owed` for a series with no host."""
    return [
        (f"{one.check}@{one.version}", one.to_state.value, one.lsn, one.timestamp, one.value)
        for one in shard.store.owed
        if isinstance(one, AlertTransition)
    ]


def test_a_refused_bundle_is_answered_by_refused_alone(shard: Shard, path: Path) -> None:
    calls = Calls()
    store = shard.start(None, ops=calls)
    shard.sample(1_000, 62.0)
    with Loop(store, path) as loop:
        client = loop.client()
        client.report(NO_REPORTS)
        before = on_disk(shard.data)
        noted(loop.listener.accepted[0], calls)
        client.send(
            Bundle(store.log_id, end_of(store), (define(UP), define(b"{}"), define(HOT_60)))
        )
        assert calls.since(loop.settle) == ([SENT], 0)
        frame = client.read()
        assert frame is not None
        # The two others had no fault, are not named, and are not written either.
        assert told(frame) == (3, [(2, 16, 0)])
        assert not client.over()
        assert (on_disk(shard.data), store.defined()) == (before, ())
        assert loop.client().report(sample(2_000, 1.0)).up_to == 1


def test_too_many_pairs_are_refused_on_the_wire_and_fewer_checks_then_pass(
    shard: Shard, path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls = Calls()
    store = shard.start(None, ops=calls)
    shard.sample(1_000, 62.0)
    at_most_pairs(monkeypatch, 1)
    with Loop(store, path) as loop:
        client = loop.raw(OPENING)
        loop.settle()
        before = on_disk(shard.data)
        both = Bundle(store.log_id, end_of(store), (define(HOT_60), define(NEW)))
        [refusal] = store.report_bundle(both)
        assert isinstance(refusal, BundleRefusal)
        noted(loop.listener.accepted[0], calls)
        client.sendall(of(store, defined(HOT_60), defined(NEW)))
        assert calls.since(loop.settle) == ([SENT], 0)
        # OWED of nothing, then UP_TO 2 and one refusal: PLACE 2, CODE 18, no LSN, its text.
        told_so = framed(REFUSED, refused(2, (2, 18, 0, refusal.text)))
        assert received(client) == (framed(132, bytes(16)) + told_so, False)
        assert on_disk(shard.data) == before
        # The stream goes on, and its count with it.
        for up_to, definition in ((3, HOT_60), (4, NEW)):
            fact = end_of(store) + FIRST
            client.sendall(of(store, defined(definition)))
            loop.settle()
            assert received(client) == (framed(ACCEPTED, accepted(up_to, fact)), False)


def test_every_refusal_of_a_bundle_is_told(path: Path) -> None:
    with port_store() as store, Loop(store, path) as loop:
        client = loop.client()
        reported(client, store, define(HOT_60))
        hot = in_force(store)["hot"]
        answer = reported(
            client, store, define(b"{"), define(HOT_65, hot + 1), define(HOT_70), define(UP)
        )
        assert told(answer) == (5, [(1, 16, 0), (2, 15, hot), (3, 17, 0)])
        # The first is not valid, so the second is the only one about the check.
        answer = reported(client, store, remove("hot", 0), define(HOT_65, hot))
        assert told(answer) == (7, [(1, 16, 0)])


def test_up_to_counts_every_report_of_every_frame(path: Path) -> None:
    with port_store() as store, Loop(store, path) as loop:
        client = loop.client()
        client.send(labelled(1, "a", "b"))
        client.send(Bundle(store.log_id, 0, (define(UP), define(b"{}"), define(HOT_60))))
        client.send(Bundle(store.log_id, 0, ()))
        client.send(Bundle(store.log_id, 0, (define(UP),)))
        client.send(labelled(2, "a"))
        assert client.acknowledged().up_to == 2
        answers = [client.answered() for _ in range(3)]
        assert [answer.up_to for answer in answers] == [5, 5, 6]
        assert [type(answer) for answer in answers] == [Refused, Accepted, Accepted]
        assert client.acknowledged().up_to == 7
        # Another stream counts its own.
        assert reported(loop.client(), store, define(HOT_60)).up_to == 1


def test_a_bundle_of_no_reports_is_accepted_and_told_the_state(path: Path) -> None:
    """Of whatever log and read up to whatever LSN: it says nothing that could be wrong."""
    spy = PortSpy(MemoryMedium())
    with port_store(spy) as store, Loop(store, path, spy.calls) as loop:
        client = loop.raw(OPENING)
        loop.settle()
        spy.calls.clear()
        client.sendall(framed(BUNDLE, bundled(log_id=b"\xff" * 16, read_up_to=2**64 - 1)))
        loop.settle()
        assert spy.calls == ["send"]
        assert frames_of(received(client)[0]) == [NOTHING_OWED, Accepted(0, ())]


def test_each_report_has_the_lsn_of_its_fact_in_the_order_sent(path: Path) -> None:
    """New ones, one known already between them, a removal, and a removal of nothing: 0."""
    with port_store() as store, Loop(store, path) as loop:
        client = loop.client()
        [hot, up] = reported(client, store, define(HOT_60), define(UP)).lsns
        assert up == hot + 149 + 4
        record = end_of(store)
        both = reported(client, store, define(NEW), define(HOT_60), remove("up", up))
        new = record + FIRST
        assert both == Accepted(5, (new, hot, new + 148 + 4))
        assert reported(client, store, remove("up", up), define(HOT_65, hot)).lsns == (
            0,
            end_of(store) - (149 + 12),
        )


def test_a_client_defines_replaces_and_removes_while_samples_come(path: Path) -> None:
    """A check judges the samples between its own fact and the one that ends it, by whichever
    stream they came."""
    with port_store() as store, Loop(store, path) as loop:
        checks, samples = loop.client(), loop.client()
        time = 0

        def owed_after(value: float) -> list[tuple[str, str]]:
            """What the shard has said so far, as one more sample is in."""
            nonlocal time
            time += 1
            assert samples.report(sample(time, value, "temp")).refused == ()
            assert samples.owed is not None
            assert samples.owed.count == len(store.owed)
            return [
                (one.check, one.to_state.value if isinstance(one, AlertTransition) else "closing")
                for one in store.owed
            ]

        assert owed_after(62.0) == []
        [first] = reported(checks, store, define(HOT_60)).lsns
        assert owed_after(62.0) == [("hot", "firing")]
        [second] = reported(checks, store, define(HOT_65, first)).lsns
        assert checks.owed == Owed.Summary(1, second)  # the closing, in the place of the alert
        assert owed_after(62.0) == [("hot", "closing")]
        assert owed_after(66.0) == [("hot", "closing"), ("hot", "firing")]
        [third] = reported(checks, store, remove("hot", second)).lsns
        assert checks.owed == Owed.Summary(2, second)
        assert owed_after(99.0) == [("hot", "closing"), ("hot", "closing")]
        assert third == store.owed[-1].lsn
        assert len(written(store)) == 5


# --- a problem that a bundle opens ----------------------------------------------------------------


def test_a_problem_opened_by_a_bundle_is_told_before_its_answer(path: Path) -> None:
    ill = Lives(hot=[RaisesAtASeries])
    medium = MemoryMedium()
    with port_store(medium, check_of=ill) as store, Loop(store, path) as loop:
        client, other = loop.client(), loop.client()
        client.report(sample(1, 62.0, "temp"))
        other.report(NO_REPORTS)
        record = end_of(store)
        client.send(Bundle(store.log_id, record, (define(HOT_60),)))
        frames = [client.read(), client.read()]
        [quarantined] = [
            e.lsn for e in Kept.of(medium).events if isinstance(e.event, CheckQuarantined)
        ]
        [opened, answer] = frames
        assert isinstance(opened, ProblemOpen)
        assert (opened.problem.id, opened.problem.subject) == (quarantined, HOT_60_IDENTITY)
        assert answer == Accepted(2, (record + FIRST,))
        # Any other client hears of it with its next answer, whatever that is.
        assert told(reported(other, store, define(b"{}"))) == (1, [(1, 16, 0)])
        assert other.problems == {quarantined: opened}


def test_a_problem_closed_by_a_bundle_is_told_before_its_answer(path: Path) -> None:
    """The quarantined version ends, and its problem with it; the one that comes is ill too."""
    ill = Lives(hot=[RaisesAtASeries, RaisesAtASeries])
    with port_store(check_of=ill) as store, Loop(store, path) as loop:
        client = loop.client()
        client.report(sample(1, 62.0, "temp"))
        [hot] = reported(client, store, define(HOT_60)).lsns
        [old] = client.problems
        client.send(Bundle(store.log_id, end_of(store), (define(HOT_65, hot),)))
        opened, closed, *rest = (client.read() for _ in range(4))
        assert isinstance(opened, ProblemOpen)
        assert opened.problem.id != old
        assert closed == ProblemClosed(old)
        assert [type(frame) for frame in rest] == [Owed.Summary, Accepted]


# --- the order of a stream -------------------------------------------------------------------------

BEFORE, AFTER = sample(1, 1.0), sample(2, 1.0)


@pytest.mark.parametrize("past", [0, 1], ids=["at the end", "one past the end"])
@pytest.mark.parametrize("cited", ["READ_UP_TO", "REPLACES"])
@pytest.mark.parametrize("before", [True, False], ids=["samples first", "the bundle first"])
@pytest.mark.parametrize("after", [True, False], ids=["samples after", "nothing after"])
def test_a_bundle_is_judged_at_its_place_in_the_stream(
    path: Path, past: int, cited: str, *, before: bool, after: bool
) -> None:
    """All of it is there at once, as from a client that does not wait. The end of the log is
    the one after the samples sent before the bundle, and those sent after it do not move it."""
    port_store(medium := MemoryMedium()).close()
    # The twin is told the same without the port, one after another.
    twin = copied(medium)
    with port_store(medium) as store, port_store(twin) as other, Loop(store, path) as loop:
        [hot] = reported(loop.client(), store, define(HOT_60)).lsns
        assert other.report_bundle(Bundle(other.log_id, 0, (define(HOT_60),))) == (hot,)
        if before:
            other.append_batch([({"__name__": "up"}, 1, 1.0)])
        end = end_of(other)
        assert (end > end_of(store)) == before
        if cited == "READ_UP_TO":
            bundle = Bundle(store.log_id, end + past, (define(UP),))
            answer: Any = [(1, 20, 0)] if past else (end + FIRST,)
        else:  # of a definition that is in force already, so 15 can only be for the LSN cited
            bundle = Bundle(store.log_id, 0, (define(HOT_60, end + past),))
            answer = [(1, 15, hot)] if past else (hot,)
        frames = [BEFORE] * before + [bundle] + [AFTER] * after
        client = loop.raw(OPENING + b"".join(encode(frame) for frame in frames))
        loop.settle()
        answers = [f for f in frames_of(received(client)[0]) if not isinstance(f, Owed.Summary)]
        assert len(answers) == len(frames)
        its = answers[before]
        if past:
            assert told(its) == (before + 1, answer)
        else:
            assert its == Accepted(before + 1, answer)
            other.report_bundle(bundle)
        if after:
            other.append_batch([({"__name__": "up"}, 2, 1.0)])
        assert files(medium) == files(twin)


def test_a_bundle_between_two_frames_of_samples_judges_the_second_alone(path: Path) -> None:
    with port_store() as store, Loop(store, path) as loop:
        client = loop.client()
        for frame in (
            sample(1, 0.9),
            Bundle(store.log_id, 0, (define(UP),)),
            sample(2, 0.9),
            Bundle(store.log_id, 0, (define(HOT_60), define(UP_07))),
            sample(3, 0.1),
        ):
            client.send(frame)
        assert client.acknowledged().up_to == 1
        assert client.owed == NOTHING_OWED
        assert isinstance(client.answered(), Accepted)
        assert client.owed == NOTHING_OWED
        client.acknowledged()
        [fired] = store.owed[:1]
        assert client.owed == Owed.Summary(1, fired.lsn)
        # `UP` is in force at an LSN that this report does not name.
        assert told(client.answered()) == (5, [(2, 15, in_force(store)["up"])])
        client.acknowledged()
        assert client.owed == Owed.Summary(2, fired.lsn)


# --- what a bundle costs ----------------------------------------------------------------------------


def test_a_bundle_on_a_full_hot_tail_is_answered_without_a_read_of_the_log(
    two_segments: tuple[Shard, Calls],  # noqa: F811
    path: Path,
) -> None:
    """Two full segments that a start would replay. A check is defined, replaced and removed,
    each with one record, one write of the audit and one send."""
    shard, calls = two_segments
    with Loop(shard.store, path) as loop:
        client = loop.client()
        client.report(NO_REPORTS)
        noted(loop.listener.accepted[0], calls)
        lsn = 0
        for report in (define(UP), define(UP_07), remove("up", 0)):
            bundle = Bundle(
                shard.store.log_id,
                end_of(shard.store),
                (Bundle.Report(report.kind, lsn, report.content),),
            )
            client.send(bundle)
            assert calls.since(loop.settle) == ([*WRITTEN, SENT], 0)
            answer = client.answered()
            assert isinstance(answer, Accepted)
            [now] = answer.lsns
            assert now > lsn
            client.send(bundle)  # again: only its answer
            assert calls.since(loop.settle) == ([SENT], 0)
            again = client.answered()
            assert isinstance(again, Accepted)
            assert again.lsns == ((0,) if report.content == b"up" else (now,))
            lsn = now


def test_the_largest_bundle_in_the_smallest_pieces(path: Path) -> None:
    """262,144 bytes of BODY, the most there can be, a byte at a time: each byte is received
    once, and all of it is judged once, when it is whole."""
    spy = PortSpy(MemoryMedium())
    with port_store(spy) as store, Loop(store, path, spy.calls) as loop:
        frame = _largest(store)
        client = loop.raw(OPENING)
        loop.settle()
        [other_side] = loop.listener.accepted
        judged = _judged(store)
        spy.calls.clear()
        for byte in frame[:-1]:
            client.sendall(bytes([byte]))
            loop.settle()
        assert (spy.calls, judged) == ([], [])
        client.sendall(frame[-1:])
        loop.settle()
        assert (spy.calls, judged) == (["send"], [16])
        assert other_side.received == len(OPENING) + len(frame)
        # For each byte one receive that gets it and one that finds nothing more, at most.
        assert len(other_side.reads) <= 2 * (len(frame) + len(OPENING))
        _, answer = frames_of(received(client)[0])
        # 4 definitions take 4 * (16,371 + 4) of a record's 65,524 bytes.
        assert told(answer) == (16, [(5, 12, 0)])


def _judged(store: TimeSeriesStore) -> list[int]:
    """How many reports each bundle has that the store is given from now on."""
    given: list[int] = []
    report_bundle = store.report_bundle

    def noting(bundle: Bundle) -> Any:
        given.append(len(bundle.reports))
        return report_bundle(bundle)

    vars(store)["report_bundle"] = noting
    return given


def _named(n: int, size: int) -> bytes:
    """A sound definition of `size` bytes, with a name of its own."""

    def spelled(values: Sequence[int]) -> bytes:
        labels = "".join(f',"l{i:03}":"{"x" * length}"' for i, length in enumerate(values))
        return (
            f'{{"debounce":null,"matcher":{{"__name__":"up"{labels}}},"max_gap":null,'
            f'"name":"c{n:02}","resolve_debounce":null,"semantics":1,"threshold":0.5,'
            f'"type":"threshold"}}'
        ).encode()

    room = size - len(spelled([]))
    count = -(-room // 265)  # a label takes 10 bytes beside its value of 255 at most
    each, over = divmod(room - 10 * count, count)
    definition = spelled([each + (i < over) for i in range(count)])
    assert len(definition) == size
    return definition


def _largest(store: TimeSeriesStore, more: int = 0) -> bytes:
    """16 definitions whose BODY has 262,144 bytes, 28 of its own and 11 more for each report;
    and `more` bytes behind them."""
    room = LIMIT - 28 - 16 * 11
    sizes = [room // 16] * 15
    reports = [defined(_named(n, size)) for n, size in enumerate([*sizes, room - sum(sizes)])]
    body = bundled(*reports, log_id=store.log_id, read_up_to=0)
    assert len(body) == LIMIT
    return framed(BUNDLE, body + bytes(more))


def test_a_full_frame_is_judged_and_one_byte_more_ends_the_stream_by_its_head(path: Path) -> None:
    medium = MemoryMedium()
    with port_store(medium) as store, Loop(store, path) as loop:
        before = files(medium)
        client = loop.client()
        client.send_bytes(_largest(store) + of(store, defined(b"{}")) + encode(NO_REPORTS))
        assert client.read() == NOTHING_OWED
        full, small = client.read(), client.read()
        assert full is not None
        assert small is not None
        assert told(full) == (16, [(5, 12, 0)])
        assert told(small) == (17, [(1, 16, 0)])  # the stream goes on
        assert client.read() == Acknowledged(17, (), ())

        over = loop.raw(OPENING + _largest(store, 1)[:8])
        loop.settle()
        answer, ended = received(over)
        [last] = frames_of(answer)
        assert isinstance(last, StreamEnded)
        assert (last.code, ended) == (EndCode.TOO_LONG, True)
        assert files(medium) == before


def test_every_report_of_the_longest_bundle_may_be_refused(path: Path) -> None:
    """4,096 of them, and an answer that fits a frame: a text for the first hundred alone."""
    with port_store() as store, Loop(store, path) as loop:
        client = loop.client()
        answer = reported(client, store, *[define(b"{}")] * 4_096)
        assert isinstance(answer, Refused)
        assert [(one.place, one.code) for one in answer.refusals] == [
            (place, 16) for place in range(1, 4_097)
        ]
        assert [bool(one.text) for one in answer.refusals] == [True] * 100 + [False] * 3_996
        assert client.report(sample(1, 1.0)).up_to == 4_097


# --- where a bundle ends ------------------------------------------------------------------------------


def _bundles(log_id: bytes) -> list[bytes]:
    """Defined, replaced, removed; the removal again; and one refused. On an empty log the
    record of each lies right after the one before it, 17 bytes of its own and 12 for AT and
    COUNT, so where the facts lie is known before they are written."""

    def frame(*reports: bytes) -> bytes:
        return framed(BUNDLE, bundled(*reports, log_id=log_id, read_up_to=0))

    with port_store() as store:
        first = end_of(store) + FIRST
    second = first + 149 + FIRST
    return [
        frame(defined(UP)),
        frame(defined(UP_07, replaces=first)),
        frame(removed("up", replaces=second)),
        frame(removed("up", replaces=second)),
        frame(defined(b"{}"), defined(HOT_60)),
    ]


def test_how_the_bytes_of_a_stream_of_bundles_arrive_changes_nothing(path: Path) -> None:
    """Glued in one send, cut in two at any byte, or a byte at a time."""
    seed = MemoryMedium()
    with port_store(seed) as store:
        log_id, first = store.log_id, end_of(store) + FIRST
    frames = _bundles(log_id)
    assert any(struct.unpack("<I", frame[:4])[0] % 8 for frame in frames), "none has padding"
    stream = OPENING + b"".join(frames)

    def served(*pieces: bytes) -> tuple[bytes, Any]:
        medium = copied(seed)
        with port_store(medium) as store, Loop(store, path) as loop:
            client = loop.raw()
            for piece in pieces:
                client.sendall(piece)
                loop.settle()
            answer, ended = received(client)
            assert not ended
            return answer, files(medium)

    whole = served(stream)
    owed, *answers, last = frames_of(whole[0])
    second = first + 149 + FIRST
    third = second + 157 + FIRST
    assert owed == NOTHING_OWED
    # `UP` had no alert, but whoever was told of it hears that its version ended.
    assert answers == [
        Accepted(1, (first,)),
        Owed.Summary(1, second),
        Accepted(2, (second,)),
        Owed.Summary(2, second),
        Accepted(3, (third,)),
        Accepted(4, (0,)),
    ]
    # `HOT_60` alone would be refused too: its client has not read of the removal.
    assert told(last) == (6, [(1, 16, 0), (2, 19, third)])
    assert served(*(bytes([byte]) for byte in stream)) == whole
    for cut in range(1, len(stream)):
        assert served(stream[:cut], stream[cut:]) == whole, f"cut at {cut}"


@pytest.mark.parametrize(
    ("bad", "code"),
    [
        (lambda _: struct.pack("<IB3x", 0, 6), EndCode.UNKNOWN_KIND),
        (lambda good: good[:36] + b"\3" + good[37:], EndCode.UNKNOWN_KIND),
        (lambda good: good[:4] + b"\6" + good[5:], EndCode.UNKNOWN_KIND),
        (lambda good: struct.pack("<I", LIMIT + 1) + good[4:], EndCode.TOO_LONG),
        (lambda good: good[:32] + struct.pack("<I", 4_097) + good[36:], EndCode.BAD_BODY),
        (lambda good: good[:32] + struct.pack("<I", 2) + good[36:], EndCode.BAD_BODY),
        (lambda good: good[:-1] + b"\xff", EndCode.BAD_BODY),
    ],
    ids=[
        "a kind 6 of no body",
        "a FACT_KIND 3",
        "a bundle that says it is of kind 6",
        "a byte over the limit",
        "4,097 reports",
        "one report fewer than said",
        "a definition that is not UTF-8",
    ],
)
def test_a_bad_bundle_ends_its_stream_and_nothing_of_it_is_written(
    path: Path, bad: Any, code: EndCode
) -> None:
    medium = MemoryMedium()
    with port_store(medium) as store, Loop(store, path) as loop:
        good, after = of(store, defined(UP)), of(store, defined(HOT_60))
        client = loop.raw(OPENING + good)
        loop.settle()
        assert received(client)[0]
        before = files(medium)
        client.sendall(bad(of(store, defined(NEW))) + after)
        loop.settle()
        answer, ended = received(client)
        # One frame: no answer to the bundle, so its reports stay open.
        [last] = frames_of(answer)
        assert isinstance(last, StreamEnded)
        assert (last.code, ended, bool(last.text)) == (code, True, True)
        assert (files(medium), loop.connections) == (before, 0)
        # And the client may say it again as it should be.
        assert reported(loop.client(), store, define(NEW)).up_to == 1


def test_a_stream_of_another_version_gets_no_bundle_judged(path: Path) -> None:
    medium = MemoryMedium()
    with port_store(medium) as store, Loop(store, path) as loop:
        before = files(medium)
        client = loop.raw(OPENING[:4] + struct.pack("<I", 2) + of(store, defined(UP)))
        loop.settle()
        answer, ended = received(client)
        [last] = frames_of(answer)
        assert isinstance(last, StreamEnded)
        assert (last.code, ended, files(medium)) == (EndCode.BAD_OPENING, True, before)


# --- a client that is slow, stops or leaves --------------------------------------------------------------

# A peer sends two bundles and stops: how many bytes of them it has sent, and how many of the
# answer to them it has read. The second is refused with some 90,000 bytes, more than its
# socket holds.
_MANY = 4_096
_STEPS = {
    "after the opening": (0, 0),
    "half a head": (192 + 4, 0),
    "a head": (192 + 8, 0),
    "a log id": (192 + 8 + 16, 0),
    "between two reports": (192 + 8 + 28 + 13 * 1_000, 0),
    "half a definition": (192 + 8 + 28 + 12, 0),
    "a body without its padding": (192 + 8 + 28 + 13 * _MANY, 0),
    "before the answer": (192 + 8 + 28 + 13 * _MANY + 4, 0),
    "with half of it read": (192 + 8 + 28 + 13 * _MANY + 4, 45_000),
}


@pytest.mark.parametrize("closes", [False, True], ids=["stalls", "closes"])
@pytest.mark.parametrize(("sent", "read"), _STEPS.values(), ids=_STEPS)
def test_a_peer_that_stalls_or_closes_at_any_step(
    path: Path, sent: int, read: int, *, closes: bool
) -> None:
    """Another client's samples and bundles go on meanwhile, and what the peer had sent whole
    is in force."""
    medium = MemoryMedium()
    with port_store(medium) as store, Loop(store, path) as loop:
        stream = of(store, defined(UP), read_up_to=0) + of(
            store, *[defined(b"{}")] * _MANY, read_up_to=0
        )
        assert len(stream) == 192 + 8 + 28 + 13 * _MANY + 4
        peer, other_side = stuck(loop, [stream[:sent]])
        loop.settle()
        answer = b""
        while len(answer) < read:
            answer += peer.recv(read - len(answer))
            loop.settle()
        assert bool(other_side.unsent) == (sent == len(stream))
        assert list(in_force(store)) == ["up"] * (sent > 0)
        if closes:
            peer.close()
            loop.settle()
            assert loop.connections == 0
        good = loop.client()
        assert good.report(labelled(1, "good")).refused == ()
        [hot] = reported(good, store, define(HOT_60)).lsns
        assert good.report(sample(1, 62.0, "temp")).refused == ()
        assert {one.check for one in store.owed} == {"hot"}
        [new] = reported(good, store, define(HOT_65, hot)).lsns
        assert in_force(store) == {"hot": new, **({"up": in_force(store)["up"]} if sent else {})}
        assert good.report(labelled(2, "good")).refused == ()
        if closes:
            return
        # The peer goes on where it stopped, and its stream is as if it never had.
        peer.sendall(stream[sent:])
        rest, ended = heard(loop, peer)
        first, second = [
            one for one in frames_of(answer + rest) if isinstance(one, (Accepted, Refused))
        ]
        assert first == Accepted(1, (in_force(store)["up"],))
        assert isinstance(second, Refused)
        assert (second.up_to, len(second.refusals), ended) == (1 + _MANY, _MANY, False)


def test_a_client_that_sends_bundles_and_reads_no_answer_stops_alone(path: Path) -> None:
    """Until its socket is full: then its next bundle is not judged before the answer to the
    last is out. Nobody else waits, nothing is lost, and nothing is judged twice."""
    count = 40
    with port_store() as store, Loop(store, path) as loop:
        lsns = list[int]()
        frames = [of(store, defined(UP), *[defined(b"{}")] * 300, read_up_to=0)] * count
        greedy, other_side = stuck(loop, [])
        judged = _judged(store)
        rest = memoryview(b"".join(frames))
        for _ in range(1_000):
            with contextlib.suppress(BlockingIOError):
                rest = rest[greedy.send(rest) :]
            if not loop.settle():
                break
        assert 0 < len(judged) < count, "its socket never filled"
        assert other_side.unsent
        reads, stopped = len(other_side.reads), len(judged)
        good = loop.client()
        for time in range(1, 6):
            assert good.report(labelled(time, "good")).refused == ()
            lsns += reported(good, store, define((HOT_60, HOT_65)[time % 2], sum(lsns[-1:]))).lsns
        assert len(set(lsns)) == 5
        assert (len(other_side.reads), len(judged)) == (reads, stopped + 5)
        # It reads after all, and sends the rest.
        answer = b""
        for _ in range(10_000):
            with contextlib.suppress(BlockingIOError):
                rest = rest[greedy.send(rest) :] if rest else rest
            got, ended = received(greedy)
            assert not ended
            answer += got
            if not loop.settle() and not got and not rest:
                break
        answers = [one for one in frames_of(answer) if isinstance(one, Refused)]
        assert [one.up_to for one in answers] == [301 * n for n in range(1, count + 1)]
        assert len(judged) == count + 5
        assert list(in_force(store)) == ["hot"]


def test_an_answer_that_leaves_a_byte_at_a_time_is_whole_before_the_next_bundle(path: Path) -> None:
    """`Spied` refuses a receive while any of it is unsent."""
    seed = MemoryMedium()
    with port_store(seed) as store:
        frames = _bundles(store.log_id)

    def told_by(takes: Any) -> bytes:
        with port_store(copied(seed)) as store, Loop(store, path) as loop:
            client = loop.raw()
            loop.listener.accepted[0].takes = takes
            client.sendall(OPENING + b"".join(frames))
            answer, ended = heard(loop, client)
            assert not ended
            return answer

    assert told_by(a_byte_at_a_time()) == told_by(None)


def test_a_client_that_closes_its_side_gets_the_answer_to_its_bundle(path: Path) -> None:
    with port_store() as store, Loop(store, path) as loop:
        client = loop.client()
        client.send(Bundle(store.log_id, 0, (define(UP),)))
        client.send_bytes(of(store, defined(HOT_60))[:-1])
        client.finish()
        assert isinstance(client.answered(), Accepted)
        with pytest.raises(StreamOver) as over:
            client.answered()
        assert over.value.ended is None
        assert list(in_force(store)) == ["up"]


# --- two clients ---------------------------------------------------------------------------------------------


def test_two_clients_in_flight_are_one_order(path: Path) -> None:
    """Both replace the same definition, and both bundles are there before either is read.
    `ingest` takes one after the other, and the second is told of the first."""
    medium = MemoryMedium()
    with port_store(medium) as store, Loop(store, path) as loop:
        clients = {HOT_65: loop.client(), HOT_70: loop.client()}
        [hot] = reported(clients[HOT_65], store, define(HOT_60)).lsns
        clients[HOT_70].report(NO_REPORTS)
        record, judged = end_of(store), list[bytes]()
        report_bundle = store.report_bundle

        def noting(bundle: Bundle) -> Any:
            judged.append(bundle.reports[0].content)
            return report_bundle(bundle)

        vars(store)["report_bundle"] = noting
        for content, client in clients.items():
            client.send(Bundle(store.log_id, record, (define(content, hot),)))
        loop.settle()
        first, second = judged
        assert {first, second} == {HOT_65, HOT_70}
        won = clients[first].answered()
        assert isinstance(won, Accepted)
        assert won.lsns == (record + FIRST,)
        lost = clients[second].answered()
        assert told(lost)[1] == [(1, 15, record + FIRST)]
        # Both are told of the closing, which is one.
        assert clients[first].owed == clients[second].owed == Owed.Summary(1, record + FIRST)
        facts = Kept.of(medium).facts
        assert [(fact.lsn, fact.context) for fact in facts] == [(hot, ()), (record + FIRST, (hot,))]
        [held] = store.defined()
        assert held.event.definition == first


def test_what_one_client_removes_the_other_does_not_bring_back(path: Path) -> None:
    """In flight together: a removal, and the definition again of a client that lost its answer."""
    medium = MemoryMedium()
    with port_store(medium) as store, Loop(store, path) as loop:
        one, other = loop.client(), loop.client()
        first = Bundle(store.log_id, 0, (define(HOT_60),))
        answer = one.report_bundle(first)
        assert isinstance(answer, Accepted)
        [hot] = answer.lsns
        assert reported(other, store, remove("hot", hot)) == Accepted(1, (end_of(store) - 33,))
        removed_at = end_of(store) - 33
        assert told(one.report_bundle(first)) == (2, [(1, 19, removed_at)])
        assert [type(fact.event) for fact in Kept.of(medium).facts] == [CheckDefined, CheckRemoved]


def test_a_client_that_lost_an_answer_may_name_the_fact_that_another_wrote_since(
    path: Path,
) -> None:
    """A defines and its answer is lost, B removes, C defines the same bytes. A repeats, and is
    told the LSN of C's fact, as that is what is in force. By that LSN it then redefines, though
    all it ever read is the empty log.

    That undoes nobody's change unseen: a client changes an entity only if its report names the
    fact in force, or it had read past the newest end. A names C's fact, and what is replaced
    are the very bytes that A had asked for."""
    medium = MemoryMedium()
    with port_store(medium) as store, Loop(store, path) as loop:
        a, b, c = loop.client(), loop.client(), loop.client()
        first = Bundle(store.log_id, end_of(store), (define(HOT_60),))
        a.report_bundle(first)
        a.close()  # it never saw the answer
        by_a = in_force(store)["hot"]
        assert reported(b, store, remove("hot", by_a)).lsns == (end_of(store) - 33,)
        [by_c] = reported(c, store, define(HOT_60)).lsns
        assert by_c > by_a
        a, before = loop.client(), files(medium)
        assert a.report_bundle(first) == Accepted(1, (by_c,))
        assert files(medium) == before
        # Its own fact, which it might have read of in the audit, is not the one in force.
        stale = Bundle(store.log_id, first.read_up_to, (define(HOT_70, by_a),))
        assert told(a.report_bundle(stale)) == (2, [(1, 15, by_c)])
        change = Bundle(store.log_id, first.read_up_to, (define(HOT_70, by_c),))
        answer = a.report_bundle(change)
        assert isinstance(answer, Accepted)
        assert in_force(store) == {"hot": answer.lsns[0]}
        facts = Kept.of(medium).facts
        assert [type(fact.event) for fact in facts] == [
            CheckDefined,
            CheckRemoved,
            CheckDefined,
            CheckDefined,
        ]
        assert facts[-1].context == (by_c,)


# --- what a client reads of the shard -----------------------------------------------------------------------------


def test_the_audit_says_all_that_the_next_bundle_needs(shard: Shard, path: Path) -> None:
    """LOG_ID, READ_UP_TO and REPLACES are read from the audit alone, as the page has a client
    do. So once an answer has come, a client that reads it then is not refused."""
    store = shard.start(None)
    with Loop(store, path) as loop:
        one, other = loop.client(), loop.client()
        for client, definition in ((one, HOT_60), (other, HOT_65), (one, None), (other, HOT_60)):
            shard.sample(end_of(store), 99.0, {"__name__": "temp", "host": "a"})
            read = Read.of(shard.data)
            lsn = read.in_force.get("hot", 0)
            assert read.in_force == in_force(store)
            report = remove("hot", lsn) if definition is None else define(definition, lsn)
            answer = client.report_bundle(read.bundle(report))
            assert isinstance(answer, Accepted), answer
            # Its own fact is in the audit by then too.
            assert Read.of(shard.data).read_up_to == answer.lsns[0]
        assert [type(fact.event) for fact in shard.facts(CheckRemoved)] == [CheckRemoved]
        assert len(shard.facts(CheckDefined)) == 3
