"""`LogWriter`'s lifecycle: what each of its methods answers or refuses, and when.

| state    | `recover` | last event read | `finish_recovery` | `close` |
|----------|-----------|-----------------|-------------------|---------|
| NEW      | READING   | -               | refused           | CLOSED  |
| READING  | READING   | READ            | refused           | CLOSED  |
| READ     | READING   | -               | WRITABLE          | CLOSED  |
| WRITABLE | READING   | -               | refused           | CLOSED  |
| CLOSED   | refused   | -               | refused           | CLOSED  |

A `finish_recovery` that fails leaves READING. While it repairs, the log answers as
in READ, and takes neither a write nor a second `finish_recovery`: it is WRITABLE
once every repair is made, so nothing leaves WRITABLE but `recover` and `close`.

And what is asked in each:

| state    | what `recover` makes known | the other reads | writes  |
|----------|----------------------------|-----------------|---------|
| NEW      | refused                    | refused         | refused |
| READING  | answered                   | refused         | refused |
| READ     | answered                   | answered        | refused |
| WRITABLE | answered                   | answered        | done    |
| CLOSED   | refused                    | refused         | refused |

A state has no public name: it is told by what the methods say. Every public name
of the class has a place in the tables here, or `test_every_public_name_has_a_rule`
fails.
"""

import contextlib
import itertools
from collections.abc import Callable, Iterator
from functools import cache
from typing import override

import pytest
from hypothesis import event, settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant

from gregoreo.facts.domain import (
    DomainEvent,
    Labels,
    Recorded,
    SampleAppended,
    SeriesDefined,
    SeriesId,
)
from gregoreo.facts.domain.series import Sample
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.segments import compacted_name, segment_name
from gregoreo.facts.infrastructure.wal import MAX_PAYLOAD_SIZE, WALCorrupted
from gregoreo.ingest.infrastructure.log_writer import LogWriter, empty_snapshot
from tests.drawn_types import rule
from tests.hypothesis_profiles import examples
from tests.log_states import (
    CLOSED,
    DROP,
    EDGES,
    FREE,
    IDLE_WRITES,
    KNOWN,
    LIFECYCLE,
    NO_WRITE,
    NOT_FINISHED,
    NOT_READ,
    PATHS,
    READS,
    WHOLE,
    WRITES,
    WRITTEN,
    Driven,
    Write,
    reached,
    refused,
    sample,
    samples_of,
    starts,
    state_of,
    taken,
    writer,
    written,
)
from tests.medium_tools import PortSpy, files, generations
from tests.stores import copied, memory_events


def test_every_public_name_has_a_rule() -> None:
    ruled = [*{w.name for w in WRITES}, *READS, *KNOWN, *LIFECYCLE, *FREE]
    public = [name for name in dir(LogWriter) if not name.startswith("_")]
    assert sorted(ruled) == sorted(public)
    assert [name for name in vars(writer(MemoryMedium())) if not name.startswith("_")] == []


# --- every method in every state ------------------------------------------------------


@pytest.mark.parametrize("read", [*KNOWN, *READS])
@pytest.mark.parametrize(("state", "path"), reached("READ", "WRITABLE"))
def test_a_read_answers_once_the_log_was_read(state: str, path: str, read: str) -> None:
    driven = Driven()
    driven.take(path)
    ask, expected = (KNOWN | READS)[read]
    before = files(driven.medium)
    assert ask(driven.log) == expected()
    assert files(driven.medium) == before
    assert state_of(driven.log) == state
    driven.close()


@pytest.mark.parametrize("read", list(KNOWN))
@pytest.mark.parametrize(("state", "path"), reached("READING"))
def test_what_recover_makes_known_is_answered_during_the_read(
    state: str, path: str, read: str
) -> None:
    driven = Driven()
    driven.take(path)
    ask, expected = KNOWN[read]
    assert ask(driven.log) == expected()
    assert state_of(driven.log) == state
    driven.close()


@pytest.mark.parametrize("read", list(READS))
@pytest.mark.parametrize(("state", "path"), reached("NEW", "READING", "CLOSED"))
def test_a_read_is_refused_while_the_log_is_not_read_or_closed(
    state: str, path: str, read: str
) -> None:
    driven = Driven()
    driven.take(path)
    refused(driven, READS[read][0], CLOSED if state == "CLOSED" else NOT_READ)
    driven.close()


@pytest.mark.parametrize("read", list(KNOWN))
@pytest.mark.parametrize(("state", "path"), reached("NEW", "CLOSED"))
def test_what_recover_makes_known_is_refused_before_it_and_once_closed(
    state: str, path: str, read: str
) -> None:
    driven = Driven()
    driven.take(path)
    refused(driven, KNOWN[read][0], CLOSED if state == "CLOSED" else "recover")
    driven.close()


def _write_id(write: Write) -> str:
    return f"{write.name}-{write.prepare.__name__.strip('_')}"


@pytest.mark.parametrize("write", [*WRITES, *IDLE_WRITES], ids=_write_id)
@pytest.mark.parametrize(("state", "path"), reached("NEW", "READING", "READ", "CLOSED"))
def test_a_write_is_refused_until_the_recovery_is_finished_and_once_closed(
    state: str, path: str, write: Write
) -> None:
    # A log that was writable had all the call needs, so only the state refuses it.
    driven = Driven(write.prepare)
    driven.take(path)
    refused(driven, write.call, CLOSED if state == "CLOSED" else NO_WRITE)
    driven.close()


@pytest.mark.parametrize("write", [*WRITES, *IDLE_WRITES], ids=_write_id)
@pytest.mark.parametrize(("state", "path"), reached("WRITABLE"))
def test_a_write_is_done_once_the_recovery_is_finished(state: str, path: str, write: Write) -> None:
    driven = Driven(write.prepare)
    driven.take(path)
    before = files(driven.medium)
    write.call(driven.log)
    assert (files(driven.medium) == before) == write.keeps
    assert state_of(driven.log) == state
    driven.close()


@pytest.mark.parametrize("state", list(PATHS))
def test_an_encoding_asks_no_state(state: str) -> None:
    driven = Driven()
    driven.take(PATHS[state][-1])
    assert driven.log.encode([SampleAppended(SeriesId(1), Sample(9, 9.0))]).newest == 9
    driven.close()


def _read_over_a_torn_tail() -> Driven:
    """READ, a write torn after the active segment's last record."""
    driven = Driven()
    driven.medium.tear(segment_name(starts()[-1]))
    driven.take("recover read")
    return driven


# What says where the log ends.
OF_THE_END = ["end", "segments"]


@pytest.mark.parametrize("read", OF_THE_END)
def test_the_end_is_refused_until_a_torn_tail_is_cut(read: str) -> None:
    # The active segment has no end until then.
    driven = _read_over_a_torn_tail()
    ask, expected = READS[read]
    refused(driven, ask, "not recovered yet")
    driven.finish()
    assert ask(driven.log) == expected()
    driven.close()


@pytest.mark.parametrize("read", sorted({*KNOWN, *READS} - {*OF_THE_END}))
def test_every_other_read_answers_over_a_torn_tail(read: str) -> None:
    driven = _read_over_a_torn_tail()
    ask, expected = (KNOWN | READS)[read]
    before = files(driven.medium)
    answer = ask(driven.log)
    if read == "size":  # the bytes on the medium, the torn ones too
        assert answer == sum(driven.medium.size(n) for n in driven.medium.names() if n != AUDIT)
    else:
        assert answer == expected()
    assert files(driven.medium) == before
    driven.close()


# --- its edges ------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("state", "path", "step"),
    [
        pytest.param(state, path, step, id=f"{state} ({path}) {step}")
        for state, step in EDGES
        for path in PATHS[state]
    ],
)
def test_every_edge(state: str, path: str, step: str) -> None:
    driven = Driven()
    driven.take(path)
    assert state_of(driven.log) == state
    after = taken(driven, state, step)
    assert state_of(driven.log) == after
    if after == "CLOSED":
        assert driven.spy.left_open == []
    driven.close()


# --- what is left of a state before ------------------------------------------------------


@pytest.mark.parametrize("read", ["not begun", "begun", "all but its end"])
@pytest.mark.parametrize("path", ["close", "recover", "recover read", "recover read finish"])
def test_the_events_of_an_earlier_recovery_move_no_state(path: str, read: str) -> None:
    # A caller may still hold them after the log was closed or recovered again:
    # reading them on may fail, but makes nothing READ, nor hands anything over.
    # The last event given, a read has no file left to fail on.
    whole = writer(copied(written()))
    events = sum(1 for _ in whole.recover()[1])
    whole.close()
    driven = Driven()
    earlier = driven.log.recover()[1]
    for _ in range({"not begun": 0, "begun": 1, "all but its end": events}[read]):
        next(earlier)
    driven.take(path)
    state, left = state_of(driven.log), sorted(driven.spy.left_open)
    with contextlib.suppress(RuntimeError):
        for _ in earlier:
            pass
    assert state_of(driven.log) == state
    assert sorted(driven.spy.left_open) == left
    if state == "READING":  # and the later one is read as if alone
        driven.read()
        driven.finish()
        assert samples_of(driven.log.replay(0)) == WRITTEN
    driven.close()


@pytest.mark.parametrize(
    "ask",
    [lambda log: log.replay(0), lambda log: log.append_encoded([sample(9)])],
    ids=["replay", "append_encoded"],
)
def test_a_generator_not_begun_at_the_close_is_refused_at_its_first_item(
    ask: Callable[[LogWriter], Iterator[object]],
) -> None:
    driven = Driven()
    driven.take(WHOLE)
    asked = ask(driven.log)
    driven.close()
    refused(driven, lambda _log: next(asked), CLOSED)


@pytest.mark.parametrize("path", ["close", "recover", "recover read"])
def test_a_batch_half_written_is_not_gone_on_with(path: str) -> None:
    # Too much for one record, so its second is written only when asked for: by
    # then the log may be closed, or read again and its tail not cut.
    driven = Driven()
    driven.take(WHOLE)
    batch = [sample(t) for t in range(10, 10 + 2 * MAX_PAYLOAD_SIZE // len(sample(9).data))]
    written_so_far = driven.log.append_encoded(batch)
    before = driven.medium.size(segment_name(starts()[-1]))
    next(written_so_far)
    grown = driven.medium.size(segment_name(starts()[-1])) - before
    assert 0 < grown < sum(len(encoded.data) for encoded in batch)
    driven.take(path)

    def goes_on(_log: LogWriter) -> None:
        for _ in written_so_far:
            pass

    refused(driven, goes_on, CLOSED if path == "close" else NO_WRITE)
    driven.close()


def test_a_log_recovered_again_has_no_compaction_open() -> None:
    # Its `.col` is a leftover the recovery deletes: the segment can begin anew.
    driven = Driven()
    driven.take(WHOLE)
    driven.log.begin_compaction(0)
    driven.take("recover read finish")
    assert compacted_name(0) not in driven.medium.names()
    assert driven.log.compactable() == 0
    driven.log.begin_compaction(0)
    driven.close()
    assert driven.spy.left_open == []


@pytest.mark.parametrize("at_once", [True, False], ids=["at recover", "in the read"])
def test_a_writable_log_refused_by_its_next_recovery_takes_no_write(*, at_once: bool) -> None:
    driven = Driven()
    driven.take(WHOLE)
    hot, active = starts()[-2:]
    name = segment_name(active if at_once else hot)
    sound = driven.medium.content(name)
    # Its head gone, or its last record: what a crash cannot do to either.
    driven.medium.replace(name, sound[1:] if at_once else sound[:-1], active if at_once else hot)
    with pytest.raises(WALCorrupted):
        driven.take("recover read")
    for write in WRITES:
        refused(driven, write.call, NO_WRITE)
    for ask, _ in READS.values():
        refused(driven, ask, NOT_READ)
    # Mended, it is recovered as from any other state.
    driven.medium.replace(name, sound, active if at_once else hot)
    driven.take("recover read finish")
    assert samples_of(driven.log.replay(0)) == WRITTEN
    driven.close()


# --- a drawn life -----------------------------------------------------------------------


class Life(RuleBasedStateMachine):
    """Any calls in any order, held to the tables: the state after each, what each
    answers, and at the end every sample whose write was let through, and no other."""

    def __init__(self) -> None:
        super().__init__()
        self.driven = Driven()
        self.state = "NEW"
        self.samples = list(WRITTEN)
        self.earlier: list[Iterator[Recorded[DomainEvent]]] = []

    def _take(self, step: str) -> None:
        event(f"{self.state} {step}")
        self.state = taken(self.driven, self.state, step)

    @rule()
    def recover(self) -> None:
        self._take("recover")

    # In one step: three in order, among so many rules, are seldom drawn.
    @rule()
    def start(self) -> None:
        if self.state != "CLOSED":
            self._take("recover")
            self._take("read")
            self._take("finish")

    @rule()
    def read(self) -> None:
        if self.state == "READING":
            self._take("read")

    @rule()
    def finish(self) -> None:
        self._take("finish")

    # One draw in eight: CLOSED is final, and a life that ends at once shows little.
    @rule(chance=st.integers(0, 7))
    def close(self, chance: int) -> None:
        if chance == 0:
            self._take("close")

    @rule()
    def recover_and_keep_the_events(self) -> None:
        if self.state != "CLOSED":
            self.earlier.append(self.driven.log.recover()[1])
            self._take("recover")

    @rule()
    def read_earlier_events(self) -> None:
        if self.earlier:
            event(f"{self.state}, earlier events read on")
            with contextlib.suppress(RuntimeError):
                for _ in self.earlier.pop():
                    pass

    @rule()
    def write_a_sample(self) -> None:
        t = self.samples[-1][1] + 1

        def write(log: LogWriter) -> None:
            list(log.append_encoded([sample(t)]))

        if self.state == "WRITABLE":
            write(self.driven.log)
            self.driven.log.audit([])
            self.samples.append((1, t, float(t)))
        else:
            refused(self.driven, write, CLOSED if self.state == "CLOSED" else NO_WRITE)
        event(f"{self.state} write")

    @rule()
    def roll(self) -> None:
        if self.state == "WRITABLE":
            rolled = self.driven.log.roll(empty_snapshot)
            event(f"rolled {rolled}")
        else:
            refused(
                self.driven,
                lambda log: log.roll(empty_snapshot),
                CLOSED if self.state == "CLOSED" else NO_WRITE,
            )

    @rule(name=st.sampled_from(sorted(w.name for w in WRITES)))
    def any_write_refused(self, name: str) -> None:
        if self.state == "WRITABLE":
            return
        for write in WRITES:
            if write.name == name:
                refused(self.driven, write.call, CLOSED if self.state == "CLOSED" else NO_WRITE)

    @rule(name=st.sampled_from(["next_series_id", "log_id", "replay", "read_series"]))
    def ask(self, name: str) -> None:
        call, expected = READS[name]
        event(f"{self.state} ask")
        if self.state in ("READ", "WRITABLE"):
            wanted = expected()
            if name == "replay":
                wanted = self.samples
            elif name == "read_series":
                wanted = [row for row in self.samples if row[1] < 10]
            assert call(self.driven.log) == wanted
        else:
            refused(self.driven, call, CLOSED if self.state == "CLOSED" else NOT_READ)

    @invariant()
    def the_state_is_the_table_s(self) -> None:
        assert state_of(self.driven.log) == self.state
        if self.state == "CLOSED":
            assert self.driven.spy.left_open == []

    @override
    def teardown(self) -> None:
        self.driven.close()
        assert self.driven.spy.left_open == []
        assert samples_of(iter(memory_events(self.driven.medium))) == self.samples


TestLife = Life.TestCase
TestLife.settings = settings(max_examples=examples(40), stateful_step_count=30, deadline=None)


# --- a finish that fails ------------------------------------------------------------------


NEW_SERIES = (3, 6, 6.0)


@cache
def _to_repair() -> MemoryMedium:
    """A log with all that `finish_recovery` repairs: the last write's definition not
    in the catalog, a `.col` left of a job, and a torn tail in all three files."""
    medium = copied(written())
    log = writer(medium)
    for _ in log.recover()[1]:
        pass
    log.finish_recovery()
    series_id, t, value = NEW_SERIES
    defined = SeriesDefined(SeriesId(series_id), Labels.of({"__name__": "disk"}))
    write = LogWriter.encode([defined, SampleAppended(defined.series_id, Sample(t, value))])
    list(log.append_encoded([write]))
    log.begin_compaction(0)
    log.close()
    [catalog] = generations(medium)
    medium.replace(catalog, medium.content(catalog)[:-1])
    for name in (catalog, AUDIT, segment_name(starts()[-1])):
        medium.tear(name)
    return medium


def test_a_finish_that_failed_is_not_gone_on_with() -> None:
    # Half its repairs are made, and made again they would define a series twice:
    # no second try, and no write, until the log is recovered again.
    def failed_at(n: int) -> str | None:
        medium = copied(_to_repair())
        spy = PortSpy(medium)
        log = writer(spy)
        for _ in log.recover()[1]:
            pass
        spy.fail_at(n)
        failure = None
        try:
            log.finish_recovery()
        except OSError as error:
            assert state_of(log) == "READING"
            before, calls = files(medium), len(spy.calls)
            with pytest.raises(RuntimeError, match=NOT_FINISHED):
                log.finish_recovery()
            with pytest.raises(RuntimeError, match=NO_WRITE):
                log.append(DROP)
            assert files(medium) == before
            assert len(spy.calls) == calls  # not even a repair begun
            failure = str(error).removeprefix("[Errno 5] injected at ")
            for _ in log.recover()[1]:
                pass
            log.finish_recovery()
        else:
            spy.fail_at(0)
        assert compacted_name(0) not in medium.names()
        assert samples_of(log.replay(0)) == [*WRITTEN, NEW_SERIES]
        log.close()
        assert spy.left_open == []
        # And the next start finds a log like any other.
        assert samples_of(iter(memory_events(medium))) == [*WRITTEN, NEW_SERIES]
        return failure

    failures = list(itertools.takewhile(bool, map(failed_at, itertools.count(1))))
    active, [catalog] = segment_name(starts()[-1]), generations(_to_repair())
    assert failures == [
        f"cut_tail {catalog}",
        f"cut_tail {active}",
        f"cut_tail {AUDIT}",
        f"delete {compacted_name(0)}",
        f"append {catalog}",
    ]


FINISH = Write("finish_recovery", LogWriter.finish_recovery)


@pytest.mark.parametrize("asked", [*WRITES, *IDLE_WRITES, FINISH], ids=_write_id)
def test_a_log_takes_no_write_while_it_is_repaired(asked: Write) -> None:
    # Asked at the port, before each call a repair makes there: the tail to append
    # after may be torn yet, and a repair begun again would be made twice.
    class AsksBack(PortSpy):
        asks = False

        @override
        def called(self, call: str, *, change: bool = False) -> None:
            super().called(call, change=change)
            if self.asks:
                self.asks = False  # not of what the question itself calls
                assert state_of(driven.log) == "READ"
                refused(driven, asked.call, NOT_FINISHED if asked is FINISH else NO_WRITE)
                asked_at.append(call)
                self.asks = True

    asked_at: list[str] = []
    driven = Driven()
    driven.medium = copied(_to_repair())
    driven.spy = spy = AsksBack(driven.medium)
    driven.log = writer(spy)
    driven.take("recover read")
    spy.asks = True
    driven.finish()
    spy.asks = False
    active, [catalog] = segment_name(starts()[-1]), generations(_to_repair())
    assert asked_at == [
        f"cut_tail {catalog}",
        f"cut_tail {active}",
        f"cut_tail {AUDIT}",
        f"delete {compacted_name(0)}",
        f"append {catalog}",
    ]
    assert state_of(driven.log) == "WRITABLE"
    assert samples_of(driven.log.replay(0)) == [*WRITTEN, NEW_SERIES]
    driven.close()
    assert spy.left_open == []


@pytest.mark.parametrize(
    ("path", "after"),
    [
        ("recover", "READING"),
        ("recover read", "READ"),
        ("recover read finish", "WRITABLE"),
        ("close", "CLOSED"),
    ],
)
def test_a_finish_overtaken_by_another_step_moves_no_state(path: str, after: str) -> None:
    # The step is taken inside the last repair, once it was made: nothing is left to
    # fail, and the log is no longer the one that was repaired.
    class Overtaken(PortSpy):
        path = ""

        @override
        def delete(self, name: str) -> None:
            super().delete(name)
            path, self.path = self.path, ""
            driven.take(path)

    driven = Driven()
    driven.medium.replace(compacted_name(0), [])  # one file to delete, the catalog whole
    driven.spy = spy = Overtaken(driven.medium)
    driven.log = writer(spy)
    driven.take("recover read")
    spy.path = path
    with pytest.raises(RuntimeError, match=CLOSED if path == "close" else NOT_FINISHED):
        driven.finish()
    assert spy.path == ""
    assert state_of(driven.log) == after
    driven.close()
    assert spy.left_open == []


def test_a_finish_that_was_interrupted_is_not_gone_on_with() -> None:
    # A Ctrl-C is no Exception, and leaves the same half of the repairs.
    class Interrupted(PortSpy):
        interrupts = True

        @override
        def delete(self, name: str) -> None:
            if self.interrupts:
                raise KeyboardInterrupt
            super().delete(name)

    medium = copied(_to_repair())
    spy = Interrupted(medium)
    log = writer(spy)
    for _ in log.recover()[1]:
        pass
    with pytest.raises(KeyboardInterrupt):
        log.finish_recovery()
    spy.interrupts = False
    assert state_of(log) == "READING"
    for _ in log.recover()[1]:
        pass
    log.finish_recovery()
    assert samples_of(log.replay(0)) == [*WRITTEN, NEW_SERIES]
    log.close()
    assert spy.left_open == []
