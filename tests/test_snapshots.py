"""Every segment begins with a header and a snapshot; recovery starts from the newest
(docs/adr/0027).

The rule in one line: a store recovered from a snapshot behaves exactly like
one that replays the whole log with the same checks configured.
"""

import contextlib
import dataclasses
import hashlib
import math
import struct
from collections.abc import Callable, Iterator, Mapping, Sequence
from typing import Any, ClassVar, override

import pytest
from hypothesis import settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, precondition

from bench.memlog import MemoryEventLog
from gregoreo.facts.domain import (
    CheckDefined,
    CheckRemoved,
    Delivered,
    DeliveryRestored,
    DropReason,
    Labels,
    OutOfOrderSample,
    Recorded,
    Sample,
    SampleAppended,
    ScrapingLeaderChanged,
    SeriesDefined,
    SeriesDropped,
    SeriesId,
)
from gregoreo.facts.domain.checks import (
    Alert,
    AlertTransition,
    Cause,
    Check,
    CheckClosing,
    Duration,
    MalformedState,
    Samples,
    SeriesState,
)
from gregoreo.facts.domain.checks.decisions import Decision
from gregoreo.facts.domain.checks.scratchpad import CheckScratchpad
from gregoreo.facts.domain.scraping import ScrapersConfig
from gregoreo.facts.domain.snapshot import Snapshot
from gregoreo.facts.infrastructure import compacted, snapshot_codec
from gregoreo.facts.infrastructure.catalog import catalog_name, encode_catalog
from gregoreo.facts.infrastructure.event_log import (
    RecordType,
    SegmentHeader,
    decode_segment_header,
    encode_segment_header,
)
from gregoreo.facts.infrastructure.medium import TORN, MemoryMedium, SimulatedCrash
from gregoreo.facts.infrastructure.segments import SegmentReader, base_of
from gregoreo.facts.infrastructure.wal import HEADER_SIZE, WALCorrupted
from gregoreo.ingest import open_memory_store
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.domain.registry import SeriesRegistry, UnknownSeries
from gregoreo.ingest.infrastructure.log_writer import LogWriter, empty_snapshot
from tests import medium_tools, restart_tools
from tests.delivering import hand_on, undelivering
from tests.drawn_types import rule
from tests.faults import for_each_failure
from tests.restart_tools import CPU, LOG_A, LOG_B, Receiver
from tests.stores import (
    FullReplay,
    KeepingLog,
    copied,
    delete_oldest,
    forge_snapshots,
    locked_reader,
    log_of,
    medium_of,
    memory_events,
    quarantined_check,
    read_segment,
    whole_records,
    writer_of,
)
from tests.test_quarantine import copy_of

# The first catalog generation (docs/adr/0030): every log here keeps it, since
# only retention compacts the catalog and these tests run none.
CATALOG = catalog_name(0)

MEM = {"__name__": "mem"}


def FullRead(*args: Any, **kwargs: Any) -> LogWriter:
    """A LogWriter that reads every retained segment at its start: the full read,
    the local start's oracle and `verify`'s read (docs/adr/0042, "The local start, step by step").

    For the refusals of damage in a closed segment older than the hot tail,
    which a local start doesn't read: they are the full read's (and so
    `verify`'s) to make. A local start checks those segments against the
    manifest by name, form and size (tests/test_local_recovery.py)."""
    return LogWriter(*args, **kwargs, new_reader=locked_reader(full_read=True))


class Reference(FullReplay):
    """The equivalence machines' reference log: it replays everything (FullReplay)
    and takes the subject's compactions without compacting (KeepingLog), so
    it gets the same SegmentCompacted facts at the same LSNs and keeps every
    segment as WAL (docs/adr/0040, "The hot tail")."""

    Log: ClassVar[type[LogWriter]] = KeepingLog
    keeps_segs: ClassVar[bool] = True


def _copy_file(src: MemoryMedium, dst: MemoryMedium, name: str) -> None:
    dst.replace(name, src.content(name), base_of(name))


def _rolled(log_id: bytes = LOG_A, values: Sequence[float] = (1.0, 2.0, 3.0)) -> MemoryMedium:
    """A log of several segments: at 32 bytes each append rolls."""
    m = MemoryMedium()
    with restart_tools.open_restarted_store(m, [], log_id=log_id) as s:
        for t, value in enumerate(values, 1):
            s.append(CPU, t, value)
    m = m.crash()
    assert len(medium_tools.segments(m)) == len(values) + 1
    return m


# --- the equivalence, by example ---------------------------------------------


@pytest.mark.parametrize("seed", range(50))
def test_restoring_from_snapshots_equals_replaying_everything(seed: int) -> None:
    # A never rolls, so a restart replays everything; B rolls after every
    # batch, so a restart starts from a snapshot. LSNs differ between the two
    # (B's segments hold headers and snapshots), so they are compared without.
    a, b = MemoryMedium(), MemoryMedium()
    sent = []
    for m, size in ((a, 1 << 30), (b, 512)):
        receiver = Receiver(seed, rate=0.1)
        with restart_tools.open_restarted_store(
            m, restart_tools.per_host(), receiver, segment_size=size
        ) as s:
            for batch in restart_tools.workload(seed):
                s.append_batch(batch)
        sent.append([restart_tools.without_lsn(n) for n in receiver.sent])
    assert sent[0] == sent[1]
    assert len(sent[0]) > 100

    def reopened(m: MemoryMedium, size: int) -> tuple[Any, ...]:
        checks = restart_tools.per_host()
        with restart_tools.open_restarted_store(
            m, checks, restart_tools.down(), segment_size=size
        ) as s:
            return restart_tools.state(s, checks, lsns=False)

    expected = reopened(a, 1 << 30)
    assert len(medium_tools.segments(b)) > 50
    assert reopened(b, 512) == expected

    # Only the newest segment left: its snapshot holds everything the
    # checks, delivery and the guard need; the catalog the series.
    log = LogWriter(b, 512)
    list(log.recover()[1])
    log.finish_recovery()
    while len(log.segments()) > 1:
        delete_oldest(log)
    log.close()
    assert reopened(b, 512) == expected


def test_restart_mid_count_window_equals_live() -> None:
    # A count of 2 of 3 in the snapshot, a restart, one more sample above:
    # it fires on exactly that sample, as the store that never stopped does.
    # Each append rolls (32-byte segments), and the MEM samples after the
    # count push both CPU samples out of the hot tail: the restart can only
    # know the count from the snapshot, not by replaying them.
    def checks() -> list[Any]:
        return [Check("hot", CPU, 50.0, debounce=Samples(3))]

    def history(s: TimeSeriesStore) -> None:
        s.append(CPU, 1, 60.0)
        s.append(CPU, 2, 60.0)
        for t in range(3, 7):
            s.append(MEM, t, 1.0)

    live_m, restarted_m = MemoryMedium(), MemoryMedium()
    live, restarted = Receiver(), Receiver()
    with restart_tools.open_restarted_store(live_m, checks(), live) as s:
        history(s)
        s.append(CPU, 7, 60.0)
    with restart_tools.open_restarted_store(restarted_m, checks(), restarted) as s:
        history(s)
    hot = checks()
    with restart_tools.open_restarted_store(restarted_m, hot, restarted) as s:
        events = list(log_of(s).replay(0))
        [cpu] = [
            r.event.series_id
            for r in events
            if isinstance(r.event, SeriesDefined) and r.event.labels == Labels.of(CPU)
        ]
        cpu_samples = [
            r.lsn
            for r in events
            if isinstance(r.event, SampleAppended) and r.event.series_id == cpu
        ]
        assert len(cpu_samples) == 2
        assert max(cpu_samples) < log_of(s).hot_tail_start()
        [state] = hot[0].states().values()
        assert isinstance(state, SeriesState.Pending | SeriesState.Resolving)
        assert (state.window.since, state.window.count) == (1, 2)
        s.append(CPU, 7, 60.0)
    assert [restart_tools.plain(n) for n in restarted.sent] == [
        restart_tools.plain(n) for n in live.sent
    ]
    assert [(n.check, n.to_state) for n in live.sent] == [("hot", Alert.State.FIRING)]


# --- the frame ---------------------------------------------------------------


def test_new_segment_begins_with_a_complete_snapshot() -> None:
    m = MemoryMedium()
    # Checks that fire at once, so the sample's decisions are owed in the snapshot.
    checks = [
        Check("hot", CPU, 50.0),
        Check("flappy", CPU, 50.0, debounce=Samples(1)),
    ]
    with restart_tools.open_restarted_store(m, checks) as s:
        first = s.append(CPU, 1, 99.0)  # rolls: the record is past 64 bytes
        identities = sorted(c.identity for c in checks)
    # The definitions' records and the sample's batch filled the first segment
    # (a start rolls nothing: the definitions wait for the batch's roll).
    names = medium_tools.segments(m)
    first_name, before, second_name = names[0], names[-2], names[-1]
    records = list(m.open(second_name, medium_tools.segment_start(second_name)).recover())
    assert [rtype for _, rtype, _ in records] == [
        RecordType.SEGMENT_HEADER,
        RecordType.SNAPSHOT,
        RecordType.SNAPSHOT_END,
    ]
    assert records[2][2] == b""
    # The header: this log, its start, and the hash of every record of the
    # segment before it, each as LSN|TYPE|LENGTH|payload.
    previous = hashlib.sha256()
    for lsn, rtype, payload in m.open(before, medium_tools.segment_start(before)).recover():
        previous.update(struct.pack("<QBI", lsn, rtype, len(payload)) + payload)
    header = decode_segment_header(records[0][1], records[0][2])
    assert header == SegmentHeader(
        LOG_A, medium_tools.segment_start(second_name), previous.digest()
    )
    # The first segment's header has no predecessor to hash.
    [head, *_] = m.open(first_name).recover()
    assert decode_segment_header(head[1], head[2]).prev_hash == bytes(32)

    snapshot = medium_tools.snapshot_of(m, second_name)
    assert snapshot.lsn == medium_tools.segment_start(second_name)
    assert sorted(snapshot.checks) == identities
    assert snapshot.last_timestamps == {SeriesId(1): 1}
    assert [d.event.identity for d in snapshot.definitions.values()] == identities
    # Nobody reported a delivery: what the sample decided is owed, and in the snapshot.
    assert [(n.check, n.lsn) for n in snapshot.owed] == [("flappy", first), ("hot", first)]


def test_a_snapshot_spans_several_records_in_order() -> None:
    m = MemoryMedium()
    with restart_tools.open_restarted_store(m, [], segment_size=1 << 20) as s:
        s.append_batch([({**CPU, "host": str(h)}, 1, 1.0) for h in range(5_000)])
    m = m.crash()
    with restart_tools.open_restarted_store(m, [], segment_size=1 << 20) as s:
        before = len(log_of(s).segments())
        s.roll_and_retain()  # the store's roll
        assert len(log_of(s).segments()) == before
    m = m.crash()
    with restart_tools.open_restarted_store(m, [], segment_size=1) as s:  # past the limit now: roll
        log = writer_of(s)
        assert len(log.segments()) == before
        s.roll_and_retain()
        assert len(log.segments()) == before + 1
        newest = log.segments()[-1].name
        snapshot = medium_tools.snapshot_of(m, newest)
    payloads = [r for r in m.open(newest, medium_tools.segment_start(newest)).recover()]
    assert sum(1 for _, rtype, _ in payloads if rtype == RecordType.SNAPSHOT) > 1
    assert len(snapshot.last_timestamps) == 5_000


def _big(m: MemoryMedium) -> None:
    # 5,000 series: their newest times alone take more than one 64 KiB record.
    with restart_tools.open_restarted_store(m, [], segment_size=1 << 16) as s:
        s.append_batch([({**CPU, "host": str(h)}, 1, 1.0) for h in range(5_000)])


def test_crash_inside_a_snapshot_drops_the_new_segment() -> None:
    probe = MemoryMedium()
    _big(probe)
    writes = sum(len(probe.content(name)) for name in probe.names())
    newest = medium_tools.segments(probe)[-1]
    rtypes = [r[1] for r in whole_records(probe, newest)]
    payloads = rtypes.count(RecordType.SNAPSHOT)
    assert payloads > 1
    assert rtypes[-1] == RecordType.SNAPSHOT_END
    # The roll's writes are the last ones: header, payloads, end.
    for j in range(1, payloads + 1):
        for torn in (False, True):
            m = MemoryMedium()
            m.fail_after(writes - payloads - 1 + j, torn=torn)
            with pytest.raises(SimulatedCrash):
                _big(m)
            m = m.crash()
            assert newest in m.names()  # a header and part of the snapshot
            with restart_tools.open_restarted_store(m, [], segment_size=1 << 16) as s:
                assert len(s.latest(CPU)) == 5_000
                # Dropped, and the segment before it active again. Still
                # full, it rolls at the next delivery (a start rolls
                # nothing), into a segment of the same name, now whole.
                assert newest not in m.names()
                s.roll_and_retain()
            assert len(medium_tools.snapshot_of(m, newest).last_timestamps) == 5_000


def test_empty_newest_segment_is_dropped() -> None:
    probe = MemoryMedium()
    _big(probe)
    writes = sum(len(probe.content(name)) for name in probe.names())
    header_write = writes - len(probe.content(medium_tools.segments(probe)[-1])) + 1
    for torn in (False, True):
        m = MemoryMedium()
        m.fail_after(header_write, torn=torn)
        with pytest.raises(SimulatedCrash):
            _big(m)
        m = m.crash()
        newest = medium_tools.segments(m)[-1]
        assert m.content(newest) in ([], [TORN])
        with restart_tools.open_restarted_store(m, [], segment_size=1 << 16) as s:
            assert len(s.latest(CPU)) == 5_000
            assert newest not in m.names()
            s.roll_and_retain()  # a start rolls nothing: the next delivery does
        assert len(medium_tools.snapshot_of(m, newest).last_timestamps) == 5_000


def test_a_crash_creating_the_log_starts_it_again() -> None:
    # Catalog header, catalog end, segment header, snapshot, its end.
    for n in (1, 2, 3, 4, 5):
        for torn in (False, True):
            m = MemoryMedium()
            m.fail_after(n, torn=torn)
            with pytest.raises(SimulatedCrash):
                restart_tools.open_restarted_store(m, [])
            m = m.crash()
            with restart_tools.open_restarted_store(m, [], log_id=LOG_B) as s:
                s.append(CPU, 1, 1.0)
            with restart_tools.open_restarted_store(m.crash(), [], log_id=LOG_B) as s:
                assert [x.timestamp for _, _, x in s.latest(CPU)] == [1]
            # The id of the catalog generation if it was written whole, else
            # a new one: a generation without its end is no generation.
            after = m.crash()
            assert medium_tools.generations(after) == [CATALOG]
            [catalog_header, *_] = after.open(CATALOG).recover()
            assert catalog_header[2][:16] == (LOG_A if n > 2 else LOG_B)


# --- what a snapshot restores ------------------------------------------------


class Buggy(Check):
    """Raises on the value 13: quarantined there, on every replay too."""

    @override
    def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
        if sample.value == 13.0:
            raise RuntimeError("bug")
        return super().evaluate(current, sample)


def test_quarantined_check_has_no_section_and_warms_up() -> None:
    m = MemoryMedium()
    with restart_tools.open_restarted_store(
        m, [Buggy("buggy", CPU, 50.0), Check("hot", CPU, 50.0)]
    ) as s:
        bad = s.append(CPU, 1, 13.0)
        s.append(CPU, 2, 99.0)
        [quarantine] = s.quarantined
        assert quarantine.lsn == bad
        hot = Check("hot", CPU, 50.0)
    snapshot = medium_tools.snapshot_of(m, medium_tools.segments(m)[-1])
    # A quarantined check's state is not to be trusted, so it has no section.
    assert list(snapshot.checks) == [hot.identity]

    checks = [Buggy("buggy", CPU, 50.0), Check("hot", CPU, 50.0)]
    with restart_tools.open_restarted_store(m.crash(), checks) as s:
        # It warmed up from the log and met its bug at the same record.
        assert [(q.projection, q.lsn) for q in s.quarantined] == [(checks[0], bad)]
        state = checks[1].state(SeriesId(1))
        assert state is not None
        assert state.firing
        s.append(CPU, 3, 10.0)  # the restored check is live again
        state = checks[1].state(SeriesId(1))
        assert state is not None
        assert not state.firing


class _DecidesNothing(CheckScratchpad):
    """A check's scratchpad (CheckScratchpad's three calls) for a check that decides nothing."""

    def __init__(self) -> None:
        pass  # no check, so no overlay: nothing it is asked touches one

    @override
    def define(self, series_id: SeriesId, labels: Labels) -> None:
        pass

    @override
    def decide(self, series_id: SeriesId, sample: Sample) -> list[Decision]:
        return []

    @override
    def undo(self) -> None:
        pass


def test_a_subscribed_check_has_no_section_and_stays_open_at_a_start_without_it() -> None:
    # No fact defines it, so none can end it: a section of it would hold open an alert that no
    # start could close. What it told stays open at the receivers, over a roll too.
    m, told = MemoryMedium(), Receiver()
    with restart_tools.open_restarted_store(m, [Check("hot", CPU, 50.0)], told) as s:
        s.subscribe(Check("sub", CPU, 50.0))
        s.append(CPU, 1, 99.0)
        s.roll_and_retain()
    assert sorted(n.check for n in told.sent) == ["hot", "sub"]
    snapshot = medium_tools.snapshot_of(m, medium_tools.segments(m)[-1])
    assert list(snapshot.checks) == [Check("hot", CPU, 50.0).identity]
    m = m.crash()
    before, told = memory_events(copied(m)), Receiver()
    with restart_tools.open_restarted_store(m, [Check("hot", CPU, 50.0)], told) as s:
        assert s.owed == ()
    assert told.sent == []
    assert memory_events(m) == before


def test_a_check_without_a_codec_warms_up() -> None:
    class Plain:
        """A DecidingProjection that is no Check: it has no section, so it replays everything."""

        name, version, identity = "plain", "v", "plain@v"

        def __init__(self) -> None:
            self.seen: list[int] = []

        def apply(self, entry: Recorded) -> None:
            self.seen.append(entry.lsn)

        def drain(self) -> list[AlertTransition]:
            return []

        def decided(self) -> list[Decision]:
            return []

        def scratchpad(self) -> CheckScratchpad:
            return _DecidesNothing()

        def alerts(self) -> list[Alert]:
            return []

    # It replays the hot tail: a check warms up from the last two segments
    # (docs/adr/0040, "The hot tail"), and a start reads nothing older
    # (docs/adr/0042), but the definitions of the series alive below it, from
    # the catalog. Before, it saw every event the live check had seen, then
    # everything but the samples before the hot tail.
    m = MemoryMedium()
    live = Plain()
    with restart_tools.open_restarted_store(m, [live]) as s:
        s.append(CPU, 1, 1.0)
        s.append(CPU, 2, 1.0)
        seen = list(live.seen)
        defined = {r.lsn for r in log_of(s).replay(0) if isinstance(r.event, SeriesDefined)}
    plain = Plain()
    with restart_tools.open_restarted_store(m.crash(), [plain]) as s:
        hot = log_of(s).hot_tail_start()
        expected = [lsn for lsn in seen if lsn >= hot or lsn in defined]
        assert expected != seen  # a sample before the hot tail was held back
        assert plain.seen[: len(expected)] == expected


def test_out_of_order_guard_survives_deleted_samples() -> None:
    m = MemoryMedium()
    with restart_tools.open_restarted_store(m, []) as s:
        s.append(CPU, 5, 1.0)
        s.append(CPU, 6, 1.0)
        s.append({"__name__": "mem"}, 1, 1.0)
    m = m.crash()
    log = LogWriter(m, 64)
    list(log.recover()[1])
    log.finish_recovery()
    while len(log.segments()) > 1:
        delete_oldest(log)
    log.close()
    with restart_tools.open_restarted_store(m, []) as s:
        assert s.latest(CPU) == []  # every sample of the series is gone...
        with pytest.raises(OutOfOrderSample):
            s.append(CPU, 6, 2.0)  # ...and still nothing at or before 6 gets in
        s.append(CPU, 7, 2.0)


def test_a_config_announcement_owed_in_a_snapshot_survives() -> None:
    # An announcement has no value (no sample decided it); owed, it is in the snapshot.
    m = MemoryMedium()
    with restart_tools.open_restarted_store(m, [], receiver=restart_tools.down()) as s:
        s.append(CPU, 1, 99.0)
    m = m.crash()
    with restart_tools.open_restarted_store(
        m, [Check("hot", CPU, 50.0)], restart_tools.down()
    ) as s:
        [announced] = s.owed
        assert isinstance(announced, AlertTransition)
        assert announced.value is None
        s.append(CPU, 2, 99.0)  # rolls, with the announcement owed
    m = m.crash()
    assert [
        restart_tools.plain(n)
        for n in medium_tools.snapshot_of(m, medium_tools.segments(m)[-1]).owed
    ] == [restart_tools.plain(announced)]
    with restart_tools.open_restarted_store(
        m, [Check("hot", CPU, 50.0)], restart_tools.down()
    ) as s:
        assert [restart_tools.plain(n) for n in s.owed] == [restart_tools.plain(announced)]


def test_an_alert_that_a_definition_announced_is_open_in_a_snapshot_at_the_definition() -> None:
    # Live and after a restart alike, though no sample has decided anything since.
    m = MemoryMedium()
    with restart_tools.open_restarted_store(m, []) as s:
        s.append(CPU, 1, 99.0)
    hot = Check("hot", CPU, 50.0)
    taken = []
    for _ in range(2):
        with restart_tools.open_restarted_store(m, [Check("hot", CPU, 50.0)]) as s:
            taken.append(s.snapshot(1 << 40))
    at = taken[0].definitions["hot"].lsn
    opened = (hot.identity, Labels.of({}), at, Alert.State.FIRING)
    assert [one.open_alerts.decided for one in taken] == [(opened,), (opened,)]


def test_a_snapshot_owes_only_the_one_that_failed_of_two_of_one_lsn() -> None:
    # Two checks decide at one sample; the first goes out, the second fails.
    # The first is delivered by its name, so neither the snapshot nor a restart owes it.
    m = MemoryMedium()
    receiver = Receiver(fail_on=(2,))
    checks = [Check("a", CPU, 50.0), Check("b", CPU, 50.0)]
    with restart_tools.open_restarted_store(m, checks, receiver) as s:
        # The store's snapshot, as it hands it to the log at each roll check.
        taken: list[Callable[[int], Snapshot]] = []
        roll = log_of(s).roll

        def rolled(snapshot: Callable[[int], Snapshot]) -> bool:
            taken.append(snapshot)
            return roll(snapshot)

        vars(log_of(s))["roll"] = rolled
        lsn = s.append(CPU, 1, 99.0)
        assert [n.check for n in receiver.sent] == ["a"]
        assert [n.check for n in s.owed] == ["b"]
        snapshot = taken[-1](0)
    assert [(n.check, n.lsn) for n in snapshot.owed] == [("b", lsn)]
    checks = [Check("a", CPU, 50.0), Check("b", CPU, 50.0)]
    with restart_tools.open_restarted_store(m.crash(), checks, restart_tools.down()) as s:
        assert [(n.check, n.lsn) for n in s.owed] == [("b", lsn)]


def test_a_section_that_is_not_the_check_type_s_is_corruption() -> None:
    class BadSection(Check):
        @override
        def snapshot(self) -> bytes:
            return b"\x01"  # a count of 1 and nothing after it

    m = MemoryMedium()
    with restart_tools.open_restarted_store(m, [BadSection("hot", CPU, 50.0)]) as s:
        s.append(CPU, 1, 1.0)
    m = m.crash()
    # The domain says what is wrong with the bytes...
    with pytest.raises(MalformedState):
        restart_tools.open_restarted_store(m, [Check("hot", CPU, 50.0)])
    # ...and opening a store reports it as what it is: a damaged log.
    before = medium_tools.files(m)
    with pytest.raises(WALCorrupted, match="snapshot"):
        open_memory_store(m, [Check("hot", CPU, 50.0)], segment_size=64)
    assert medium_tools.files(m) == before


def test_a_log_with_segments_but_no_snapshot_is_refused() -> None:
    # A log that keeps segments keeps the snapshot the first of them opens
    # with; a port that names a segment to replay from and gives no snapshot
    # is damaged, refused as a damaged snapshot is, and is given nothing.
    class StartsWithoutSnapshot(MemoryEventLog):
        @override
        def replay_starts(self) -> list[int]:
            return [0]

        @override
        def append_encoded(self, batch: Sequence[int]) -> Iterator[tuple[int, list[int]]]:
            raise AssertionError("a refused start writes nothing")

    log = StartsWithoutSnapshot()
    with pytest.raises(MalformedState, match="segment 0: no snapshot to replay from"):
        TimeSeriesStore(log, restart_tools.default_checks(), clock=lambda: 0)


def _forge_times_of_an_undefined_series(s: TimeSeriesStore) -> None:
    # No newest samples, as the codec requires of those times.
    forge_snapshots(
        writer_of(s),
        lambda taken: dataclasses.replace(
            taken, last_timestamps={SeriesId(99): 1}, newest_samples={}
        ),
    )


def test_a_snapshot_naming_an_undefined_series_is_refused() -> None:
    m = MemoryMedium()
    with restart_tools.open_restarted_store(m, []) as s:
        _forge_times_of_an_undefined_series(s)
        s.append(CPU, 1, 1.0)
    m = m.crash()
    # Damage in the snapshot, like a check section that isn't its type's...
    with pytest.raises(MalformedState, match="undefined series"):
        restart_tools.open_restarted_store(m, [])
    # ...so opening a store reports it as corruption, changing nothing.
    before = medium_tools.files(m)
    with pytest.raises(WALCorrupted, match=r"snapshot: .*undefined series 99"):
        open_memory_store(m, [], segment_size=32)
    assert medium_tools.files(m) == before


def _section_not_its_type_s() -> MemoryMedium:
    class BadSection(Check):
        @override
        def snapshot(self) -> bytes:
            return b"\x01"  # a count of 1 and nothing after it

    m = MemoryMedium()
    with restart_tools.open_restarted_store(m, [BadSection("hot", CPU, 50.0)]) as s:
        s.append(CPU, 1, 1.0)
    return m.crash()


def _undefined_series() -> MemoryMedium:
    m = MemoryMedium()
    with restart_tools.open_restarted_store(m, []) as s:
        _forge_times_of_an_undefined_series(s)
        s.append(CPU, 1, 1.0)
    return m.crash()


_REFUSED = {
    "section": (_section_not_its_type_s, [Check("hot", CPU, 50.0)], "snapshot"),
    "undefined": (_undefined_series, [], "undefined series"),
}


def _event_after_the_snapshot(m: MemoryMedium) -> MemoryMedium:
    log = LogWriter(m, 1 << 20)
    list(log.recover()[1])
    log.finish_recovery()
    log.append(DeliveryRestored(0))  # in the active segment, after its snapshot
    log.close()
    return m.crash()


def _catalog_lagging(m: MemoryMedium) -> None:
    """A drop in the active segment that the catalog lacks, as a crash between the WAL
    and it leaves."""
    kept = m.content(CATALOG)
    log = LogWriter(m, 1 << 20)
    list(log.recover()[1])
    log.finish_recovery()
    log.append(SeriesDropped((SeriesId(1),), DropReason.TTL, "", 0))
    log.close()
    m.replace(CATALOG, kept)


@pytest.mark.parametrize("refused", list(_REFUSED))
@pytest.mark.parametrize(
    ("pending", "events_after"),
    # A catalog lags by an event of the active segment, so by one after the snapshot.
    [("torn tail", False), ("torn tail", True), ("catalog repair", True)],
)
def test_a_snapshot_the_store_refuses_leaves_pending_repairs_unmade(
    refused: str, pending: str, *, events_after: bool
) -> None:
    # The store refuses a snapshot only while replaying (it restores the
    # snapshot once the registry is replayed up to it), after the log's own
    # checks passed. The log's repairs wait for that (finish_recovery), so
    # the medium is left exactly as found: with events after the snapshot
    # the store refuses in the middle of the replay, without them after it.
    make, checks, match = _REFUSED[refused]
    m = make()
    if events_after:
        m = _event_after_the_snapshot(m)
    if pending == "torn tail":
        m.tear(medium_tools.segments(m)[-1])
    else:
        _catalog_lagging(m)
    before = medium_tools.files(m)
    with pytest.raises(WALCorrupted, match=match):
        open_memory_store(m, checks, segment_size=64)
    assert medium_tools.files(m) == before


def test_registry_restores_newest_times_forward_only() -> None:
    registry = SeriesRegistry()
    with pytest.raises(UnknownSeries):
        registry.restore_last_timestamps({SeriesId(1): 5})
    for event in registry.record(Labels.of(CPU), Sample(7, 1.0)):
        registry.apply(event, 0)
    registry.restore_last_timestamps({SeriesId(1): 5})
    assert registry.last_timestamps() == {SeriesId(1): 7}
    registry.restore_last_timestamps({SeriesId(1): 9})
    assert registry.last_timestamp(SeriesId(1)) == 9
    with pytest.raises(OutOfOrderSample):
        registry.record(Labels.of(CPU), Sample(9, 1.0))


# --- refusals: every recovery check, the medium left as found ---------------


def test_a_damaged_record_is_corruption() -> None:
    names: tuple[Callable[[MemoryMedium], str], ...] = (
        lambda m: medium_tools.segments(m)[0],
        lambda m: medium_tools.segments(m)[-1],
    )
    for name in names:
        m = _rolled()
        entries = m.content(name(m))
        entries.insert(1, TORN)  # bad CRC, valid records after it
        m.replace(name(m), entries, base_of(name(m)))
        restart_tools.refuses(m, "corrupted", checks=[], log=FullRead)


def test_segment_from_another_log_is_corruption() -> None:
    a, b = _rolled(LOG_A), _rolled(LOG_B)
    assert medium_tools.segments(a) == medium_tools.segments(b)  # same records, same boundaries
    _copy_file(b, a, medium_tools.segments(a)[1])
    restart_tools.refuses(a, "another log", checks=[], log=FullRead)


def test_catalog_from_another_log_is_corruption() -> None:
    a, b = _rolled(LOG_A), _rolled(LOG_B)
    _copy_file(b, a, CATALOG)
    restart_tools.refuses(a, "another log", checks=[])


def test_closed_segment_cut_short_is_corruption() -> None:
    m = _rolled()
    name = medium_tools.segments(m)[1]
    m.replace(name, m.content(name)[:-1], base_of(name))  # its sample record
    restart_tools.refuses(m, "ends at", checks=[], log=FullRead)


def test_a_header_naming_another_start_is_corruption() -> None:
    m = _rolled()
    name = medium_tools.segments(m)[1]
    lsn, rtype, payload = whole_records(m, name)[0]
    header = decode_segment_header(rtype, payload)
    wrong = dataclasses.replace(header, start=header.start + 1)
    entries = m.content(name)
    entries[0] = (lsn, rtype, encode_segment_header(wrong))
    m.replace(name, entries, base_of(name))
    restart_tools.refuses(m, "says it starts", checks=[], log=FullRead)


def test_a_replaced_segment_breaks_the_hash_chain() -> None:
    m, other = _rolled(values=(1.0, 2.0, 3.0)), _rolled(values=(1.0, 7.0, 3.0))
    # Same layout, the middle sample differs: the copied segment is whole and
    # of this log, but not the one the next segment's header hashed.
    _copy_file(other, m, medium_tools.segments(m)[1])
    restart_tools.refuses(m, "does not follow", checks=[], log=FullRead)


def test_segments_from_two_forks_are_corruption() -> None:
    base = MemoryMedium()
    with restart_tools.open_restarted_store(base, []) as s:
        s.append(CPU, 1, 1.0)
    a, b = medium_tools.fork(base)
    for m, value in ((a, 2.0), (b, 3.0)):
        with restart_tools.open_restarted_store(m, []) as s:
            s.append(CPU, 2, value)
            s.append(CPU, 3, value)  # both rolled twice since the fork
    assert medium_tools.segments(a) == medium_tools.segments(b)
    _copy_file(b, a, medium_tools.segments(a)[-2])  # B's newest closed segment into A
    restart_tools.refuses(a, "does not follow", checks=[])


def test_forks_alone_each_recover() -> None:
    base = MemoryMedium()
    with restart_tools.open_restarted_store(base, []) as s:
        s.append(CPU, 1, 1.0)
    for m, value in zip(medium_tools.fork(base), (2.0, 3.0), strict=True):
        with restart_tools.open_restarted_store(m, []) as s:
            s.append(CPU, 2, value)
            s.append(CPU, 3, value)
        with restart_tools.open_restarted_store(m.crash(), []) as s:
            assert [x.value for _, _, x in s.latest(CPU)] == [value]


def test_catalog_disagreeing_with_a_segment_is_corruption() -> None:
    m = _rolled()
    entries = m.content(CATALOG)
    lsn, rtype, payload = whole_records(m, CATALOG)[
        2
    ]  # after the header and the end of an empty base
    assert rtype == RecordType.DEFINITIONS
    entries[2] = (lsn, rtype, payload.replace(b"cpu", b"mem"))
    m.replace(CATALOG, entries)
    restart_tools.refuses(m, "disagree", checks=[], log=FullRead)


def test_segments_without_a_catalog_are_corruption() -> None:
    m = _rolled()
    m.delete(CATALOG)
    restart_tools.refuses(m, "^segments without a catalog$", checks=[])
    m.open(CATALOG)  # there, but without its header
    restart_tools.refuses(m, "no complete catalog generation", checks=[])


def test_a_catalog_whose_segments_are_gone_is_corruption() -> None:
    m = _rolled()
    for name in medium_tools.segments(m):
        m.delete(name)
    restart_tools.refuses(m, "catalog holds definitions", checks=[])


def test_a_closed_segment_without_a_whole_snapshot_is_corruption() -> None:
    for keep in (0, 1, 2):  # nothing, the header, the header and the snapshot
        m = _rolled()
        name = medium_tools.segments(m)[1]
        m.replace(name, m.content(name)[:keep], base_of(name))
        # The segment before the end no longer meets the next one, but the
        # frame is checked first.
        restart_tools.refuses(m, "complete snapshot", checks=[], log=FullRead)


def test_a_snapshot_of_another_lsn_is_corruption() -> None:
    m = _rolled()
    name = medium_tools.segments(m)[-1]
    entries = m.content(name)
    lsn, rtype, _ = whole_records(m, name)[1]
    [payload] = snapshot_codec.encode(empty_snapshot(medium_tools.segment_start(name) + 1))
    entries[1] = (lsn, rtype, payload)
    m.replace(name, entries, base_of(name))
    restart_tools.refuses(m, "snapshot of LSN", checks=[])


def test_only_the_newest_segment_may_lack_a_whole_snapshot() -> None:
    m = _rolled()
    *_, before, newest = medium_tools.segments(m)
    m.replace(newest, m.content(newest)[:2], base_of(newest))  # crash during the roll...
    m.replace(before, m.content(before)[:2], base_of(before))  # ...and the one before damaged too
    restart_tools.refuses(m, "complete snapshot", checks=[])


def test_the_only_segment_without_a_snapshot_must_be_a_new_log() -> None:
    m = _rolled()
    *closed, newest = medium_tools.segments(m)
    for name in closed:
        m.delete(name)
    m.replace(newest, m.content(newest)[:1], base_of(newest))
    restart_tools.refuses(m, "only segment", checks=[])


def test_a_partial_newest_segment_of_another_log_is_not_deleted() -> None:
    a, b = _rolled(LOG_A), _rolled(LOG_B)
    newest = medium_tools.segments(a)[-1]
    _copy_file(b, a, newest)
    a.replace(newest, a.content(newest)[:1], base_of(newest))
    restart_tools.refuses(a, "another log", checks=[])


def test_a_refused_log_keeps_its_torn_catalog_tail() -> None:
    # A torn catalog tail is cut only once every segment has passed: the
    # foreign segment refuses the log, so the tail stays for whoever looks.
    a, b = _rolled(LOG_A), _rolled(LOG_B)
    _copy_file(b, a, medium_tools.segments(a)[1])
    a.tear(CATALOG)
    restart_tools.refuses(a, "another log", checks=[], log=FullRead)


def test_a_refused_log_keeps_its_torn_newest_segment_tail() -> None:
    # The catalog names a definition no segment holds, which is checked
    # after the newest segment is read: its torn tail must survive that.
    m = _rolled()
    newest = medium_tools.segments(m)[-1]
    ahead = encode_catalog(
        [(medium_tools.segment_start(newest) + 1, SeriesDefined(SeriesId(9), Labels.of(MEM)))]
    )
    catalog = m.open(CATALOG)
    list(catalog.recover())
    catalog.append(RecordType.DEFINITIONS, ahead)
    m.tear(newest)
    restart_tools.refuses(m, "catalog holds definitions", checks=[])


def test_a_refused_log_keeps_its_torn_partial_newest_segment() -> None:
    # A crash during a roll left the newest segment partial and torn; an
    # older segment then refuses the log, and the partial one is untouched.
    a, b = _rolled(LOG_A), _rolled(LOG_B)
    *_, newest = medium_tools.segments(a)
    a.replace(newest, a.content(newest)[:1], base_of(newest))
    a.tear(newest)
    _copy_file(b, a, medium_tools.segments(a)[1])
    restart_tools.refuses(a, "another log", checks=[])


def _stale_and_partial(m: MemoryMedium) -> tuple[str, str, str]:
    """Generation 0 written again, whole, as generation 5 (a compaction whose
    old file's delete didn't happen), and generation 9 begun but without its
    end (a crash while writing it). Returns (stale, current, partial)."""
    stale, current, partial = catalog_name(0), catalog_name(5), catalog_name(9)
    for name, count in ((current, None), (partial, 1)):
        m.replace(name, m.content(stale)[:count])
    return stale, current, partial


def test_recovery_keeps_the_newest_whole_generation_and_deletes_the_others() -> None:
    m = _rolled()
    _, current, _ = _stale_and_partial(m)
    with restart_tools.open_restarted_store(m, []) as s:
        s.append(CPU, 9, 9.0)  # cataloged in the generation recovery kept
    m = m.crash()
    assert medium_tools.generations(m) == [current]
    with restart_tools.open_restarted_store(m, []) as s:
        assert [x.value for _, _, x in s.latest(CPU)] == [9.0]


def test_a_refused_log_keeps_every_catalog_generation() -> None:
    # Deleting the stale and the partial generation is a repair, so it waits
    # for every check, like a torn tail's cut: here a foreign segment refuses.
    a, b = _rolled(LOG_A), _rolled(LOG_B)
    _stale_and_partial(a)
    _copy_file(b, a, medium_tools.segments(a)[1])
    restart_tools.refuses(a, "another log", checks=[], log=FullRead)


def test_a_partial_generation_of_another_log_is_not_deleted() -> None:
    # As for a partial newest segment: what is deleted as ours must be ours.
    a, b = _rolled(LOG_A), _rolled(LOG_B)
    partial = catalog_name(9)
    a.replace(partial, b.content(CATALOG)[:1])
    restart_tools.refuses(a, "catalog generation 9 belongs to another log", checks=[])


def test_a_stale_generation_of_another_log_is_not_deleted() -> None:
    # The stale older one is held to the same rule as the partial newer.
    a, b = _rolled(LOG_A), _rolled(LOG_B)
    stale, _, _ = _stale_and_partial(a)
    a.replace(stale, b.content(CATALOG))
    restart_tools.refuses(a, "catalog generation 0 belongs to another log", checks=[])


def test_torn_tails_are_cut_once_recovery_passes() -> None:
    m = _rolled()
    newest = medium_tools.segments(m)[-1]
    m.tear(CATALOG)
    m.tear(newest)
    with restart_tools.open_restarted_store(m, []) as s:
        s.append(CPU, 9, 9.0)  # writes after both tails were cut
    m = m.crash()
    assert all(TORN not in m.content(name) for name in m.names())
    with restart_tools.open_restarted_store(m, []) as s:
        assert [x.value for _, _, x in s.latest(CPU)] == [9.0]


# --- the segment frame, record by record -------------------------------------


def _reader(*records: tuple[int, bytes]) -> SegmentReader:
    return SegmentReader((i, rtype, payload) for i, (rtype, payload) in enumerate(records))


_HEADER = (RecordType.SEGMENT_HEADER, encode_segment_header(SegmentHeader(LOG_A, 0, bytes(32))))
_SNAP = (RecordType.SNAPSHOT, b"x")
_END = (RecordType.SNAPSHOT_END, b"")


@pytest.mark.parametrize(
    "records",
    [
        [_SNAP, _END],  # no header
        [(RecordType.SEGMENT_HEADER, b"short")],
        [_HEADER, (RecordType.EVENTS, b"x"), _END],  # an event inside the snapshot
        [_HEADER, _SNAP, (RecordType.SNAPSHOT_END, b"x")],
        [_HEADER, _END],  # an end without a snapshot
    ],
)
def test_a_head_out_of_frame_is_corruption(records: list[tuple[RecordType, bytes]]) -> None:
    with pytest.raises(WALCorrupted):
        _reader(*records).read_head()


@pytest.mark.parametrize("framing", [_HEADER, _SNAP, _END])
def test_framing_among_events_is_corruption(framing: tuple[RecordType, bytes]) -> None:
    reader = _reader(_HEADER, _SNAP, _END, (RecordType.EVENTS, b"x"), framing)
    assert reader.read_head()
    with pytest.raises(WALCorrupted, match="framing"):
        list(reader.rest())


def test_a_partial_head_is_no_snapshot() -> None:
    for records in ([], [_HEADER], [_HEADER, _SNAP]):
        assert not _reader(*records).read_head()
    with pytest.raises(RuntimeError):
        list(_reader(_HEADER).rest())


def test_a_header_is_written_only_with_ids_of_the_right_size() -> None:
    with pytest.raises(ValueError, match="log id or hash of the wrong size"):
        encode_segment_header(SegmentHeader(b"short", 0, bytes(32)))
    with pytest.raises(ValueError, match="log id or hash of the wrong size"):
        encode_segment_header(SegmentHeader(LOG_A, 0, b"short"))


def test_a_snapshot_for_another_lsn_is_never_written() -> None:
    m = MemoryMedium()
    log = LogWriter(m, 1)
    list(log.recover()[1])
    log.finish_recovery()
    log.append(DeliveryRestored(0))
    with pytest.raises(ValueError, match="snapshot at"):
        log.roll(lambda lsn: empty_snapshot(lsn + 1))


# --- a failure at every write, rolls and snapshots included ------------------


def _scenario_values() -> list[float]:
    # Both checks' alerts fire, resolve and fire again.
    return [99.0, 99.0, 99.0, 10.0, 10.0, 10.0, 99.0, 99.0, 99.0]


def _run(m: MemoryMedium, returned: list[int], receiver: Receiver) -> TimeSeriesStore:
    returned.clear()
    store = restart_tools.open_restarted_store(m, receiver=receiver)
    for t, value in enumerate(_scenario_values(), 1):
        store.append(CPU, t, value)
        returned.append(t)
    return store


def test_every_write_failure_during_rolls_and_snapshots_recovers() -> None:
    # The receiver fails its 2nd call: a turn stops halfway, the
    # rest is owed, and goes out a turn later.
    reference = Receiver(fail_on=(2,))
    store = _run(MemoryMedium(), [], reference)
    decided = {restart_tools.key(n) for n in (*reference.sent, *store.owed)}
    assert len(decided) > 4
    returned: list[int] = []

    def scenario(m: MemoryMedium) -> None:
        _run(m, returned, Receiver(fail_on=(2,))).close()

    def check(m: MemoryMedium) -> None:
        a, b = medium_tools.fork(m)
        # (1) recovery succeeds, and (2) from the snapshot it rebuilds what
        # replaying the whole log does.
        checks, full = restart_tools.default_checks(), restart_tools.default_checks()
        with (
            restart_tools.open_restarted_store(a, checks, restart_tools.down()) as subject,
            restart_tools.open_restarted_store(
                b, full, restart_tools.down(), log=FullReplay
            ) as ref,
        ):
            assert restart_tools.state(subject, checks) == restart_tools.state(ref, full)
            assert restart_tools.held(subject) == restart_tools.held(ref)
            durable = {r.lsn for r in log_of(subject).replay(0)}
            delivered = {
                restart_tools.key(d)
                for r in log_of(subject).replay(0)
                if isinstance(r.event, Delivered)
                for d in r.event.deliveries
            }
            owed = {restart_tools.key(n) for n in subject.owed}
            newest = {sid: x.timestamp for sid, _, x in subject.latest({})}
        # (3) nothing lost: every append that returned is there, and every
        # decision of a durable sample is delivered or owed.
        if returned:
            assert newest[SeriesId(1)] >= returned[-1]
        assert {k for k in decided if k[3] in durable} <= owed | delivered
        # (4) nothing invented: only samples the scenario made, only its decisions.
        assert set(newest.values()) <= set(range(1, len(_scenario_values()) + 1))
        assert owed <= decided

    assert for_each_failure(scenario, check) > 30


# --- owed is the same on every path ------------------------------------------


def _both(m: MemoryMedium, checks: Callable[[], Sequence[Check]]) -> tuple[Any, ...]:
    """What a restart from snapshots owes and holds, and what a full replay does."""
    a, b = medium_tools.fork(m)
    out = []
    for medium, log in ((a, LogWriter), (b, FullReplay)):
        given = checks()
        with restart_tools.open_restarted_store(medium, given, restart_tools.down(), log=log) as s:
            owed = [restart_tools.plain(n) for n in s.owed]
            out.append((owed, restart_tools.checked(s, given)))
    return tuple(out)


def test_a_closing_supersedes_owed_decisions_held_in_a_snapshot() -> None:
    # The FIRING is owed and in the snapshot when the check is removed; its
    # closing supersedes it on both paths, and a re-add announces afresh.

    def hot() -> list[Check]:
        return [Check("hot", CPU, 50.0)]

    m = MemoryMedium()
    with restart_tools.open_restarted_store(m, hot(), restart_tools.down()) as s:
        fired = s.append(CPU, 1, 99.0)
        s.append(CPU, 2, 99.0)  # rolls: the snapshot holds the owed FIRING
    m = m.crash()
    assert [n.lsn for n in medium_tools.snapshot_of(m, medium_tools.segments(m)[-1]).owed] == [
        fired
    ]
    with restart_tools.open_restarted_store(m, [], restart_tools.down()) as s:
        [closing] = s.owed
        assert isinstance(closing, CheckClosing)
    m = m.crash()
    subject, replayed = _both(m, hot)
    assert subject == replayed
    owed = subject[0]
    assert [p[0] for p in owed] == ["CheckClosing", "AlertTransition"]
    assert fired not in [p[6] for p in owed if p[0] == "AlertTransition"]  # its LSN


def test_a_subscribed_check_owes_nothing_across_a_restart() -> None:
    m = MemoryMedium()
    with restart_tools.open_restarted_store(m, [], restart_tools.down()) as s:
        s.append(CPU, 1, 1.0)
        s.subscribe(Check("hot", CPU, 50.0))
        s.append(CPU, 2, 99.0)  # owed live, and in the snapshot of this roll
        assert len(s.owed) == 1
    m = m.crash()
    assert len(medium_tools.snapshot_of(m, medium_tools.segments(m)[-1]).owed) == 1
    subject, replayed = _both(m, lambda: [Check("hot", CPU, 50.0)])
    assert subject == replayed
    # Not applied when it decided: nothing owed; configured now, it announces.
    assert [(p[0], p[5]) for p in subject[0]] == [("AlertTransition", Alert.State.FIRING)]


def test_decisions_at_one_lsn_go_out_in_the_same_order_live_and_replayed() -> None:
    # B is first in projection order but tracks only h1; A tracks both. In
    # the batch, h0 touches A first, so live drains A before B; replay
    # drains in check order, B before A. What is owed is in the order of
    # the notifications' names, (LSN, closings first, identity, group), so both agree.

    def checks() -> list[Check]:
        return [
            Check("b", {**CPU, "host": "h1"}, 50.0),
            Check("a", CPU, 50.0, independent_by=["host"]),
        ]

    m = MemoryMedium()
    with restart_tools.open_restarted_store(
        m, checks(), restart_tools.down(), segment_size=1 << 20
    ) as s:
        s.append_batch([({**CPU, "host": "h0"}, 1, 99.0), ({**CPU, "host": "h1"}, 1, 99.0)])
        live = [restart_tools.plain(n) for n in s.owed]
    assert [p[1] for p in live] == ["a", "a", "b"]
    subject, replayed = _both(m.crash(), checks)
    assert subject[0] == replayed[0] == live


def test_nothing_is_written_or_rolled_before_recovery_is_read() -> None:
    log = LogWriter(MemoryMedium(), 1)
    _, events = log.recover()
    with pytest.raises(RuntimeError, match="recovered event"):
        log.append(DeliveryRestored(0))
    with pytest.raises(RuntimeError, match="recovered event"):
        log.roll(empty_snapshot)
    with pytest.raises(RuntimeError, match="finish recovery once"):
        log.finish_recovery()
    list(events)
    # Read, but not yet repaired: the reader may still refuse the log.
    with pytest.raises(RuntimeError, match="recovered event"):
        log.append(DeliveryRestored(0))
    log.finish_recovery()
    log.append(DeliveryRestored(0))


def test_a_refusal_keeps_the_partial_newest_segment() -> None:
    m = _rolled()
    names = medium_tools.segments(m)
    # An older segment that doesn't follow its predecessor...
    entries = m.content(names[1])
    lsn, rtype, payload = whole_records(m, names[1])[0]
    header = decode_segment_header(rtype, payload)
    entries[0] = (
        lsn,
        rtype,
        encode_segment_header(dataclasses.replace(header, prev_hash=bytes(32))),
    )
    m.replace(names[1], entries, base_of(names[1]))
    # ...and a crash during a roll left a newest segment of a header only.
    active = whole_records(m, names[-1])
    end = active[-1][0] + HEADER_SIZE + len(active[-1][2])
    partial = m.open(f"wal/{end:020d}.seg", end)
    list(partial.recover())
    partial.append(rtype, encode_segment_header(SegmentHeader(LOG_A, end, bytes(32))))
    restart_tools.refuses(m, "does not follow", checks=[], log=FullRead)


# --- the equivalence, as a state machine -------------------------------------

CONFIGS: list[Callable[[], list[Check]]] = [
    lambda: [Check("hot", CPU, 50.0, debounce=Duration(1))],
    lambda: [
        Check("hot", CPU, 50.0, debounce=Duration(1)),
        Check("flap", CPU, 50.0, debounce=Samples(2)),
    ],
    lambda: [
        Check("hot", CPU, 70.0),
        Check("flap", CPU, 50.0, debounce=Samples(2)),
    ],
    lambda: [
        Check("hot", CPU, 70.0),
        Check("late", CPU, 50.0, debounce=Samples(1)),
    ],
    list,
    # One alert per host (docs/adr/0028), and the subscribed check configured.
    lambda: [
        Check("hot", CPU, 50.0, debounce=Duration(1), independent_by=["host"]),
        _sub(),
    ],
    # A check that raises in a bad environment (problems as facts).
    lambda: [Check("hot", CPU, 50.0, debounce=Duration(1)), Fragile()],
    # Debounces counted in samples, 1 to 4 to fire and 4 to 1 to resolve,
    # one alert per host: a restart lands inside count windows of each length.
    *(
        lambda k=k: [
            Check(
                "hot",
                CPU,
                50.0,
                debounce=Samples(k),
                resolve_debounce=Samples(5 - k),
                independent_by=["host"],
            )
        ]
        for k in range(1, 5)
    ),
]


class Fragile(Check):
    """A check that raises while `Fragile.bad` (an out of memory, say): live, not
    on replay. Only its fact keeps it quarantined across a restart."""

    bad = False

    def __init__(self) -> None:
        super().__init__("fragile", CPU, 50.0)

    @override
    def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
        if Fragile.bad:
            raise MemoryError("out of memory")
        return super().evaluate(current, sample)


def _sub() -> Check:
    """The check the machine subscribes at runtime; one config lists it too."""
    return Check("sub", CPU, 70.0, independent_by=["host"])


SIZE = 200

# The scrapers' configs a restart picks from (docs/adr/0034): a timeout of
# 2 ms, so a replica silent for a few batches is taken over from (every
# batch is a ms); a longer one; none, which keeps the leaders; and another
# cluster label, which the replicas' samples lack, so they are rejected.
SCRAPERS_CONFIGS = [
    ScrapersConfig(failover_timeout_ms=2),
    ScrapersConfig(failover_timeout_ms=4),
    None,
    ScrapersConfig(cluster_label="pair", failover_timeout_ms=2),
]


class SnapshotEquivalence(RuleBasedStateMachine):
    """Two stores in lockstep: one restarts from snapshots, the other replays the
    whole log. Same input, same checks: same notifications, the same check
    states and the same bytes. Config changes remove identities and bring
    them back; a check subscribed at runtime is gone or announced at the
    next start.

    Checks warm up from the hot tail: the reference's checks are each held to
    the hot tail of the moment they started (restart_tools.warming_from, `since`), which
    the subject's checks reach by their own path (a warm-up from the hot
    tail, or a snapshot section that carries one).

    Scraping clusters too (docs/adr/0034): two clusters of replicas a and b send
    samples now and then, a little late or on time, so leaders are elected,
    silent ones taken over from, late samples refused (electing nothing),
    and restarts change the scrapers' config. Both stores lead every
    cluster alike, and their snapshots, which carry the leaders, are the
    same bytes.

    Segment compaction too (the `compaction_*` rules: begin, slices, then
    commit or abort, with batches, rolls, restarts and crashes between
    them): the subject compacts its oldest compactable segment, the
    reference takes the same calls on a KeepingLog, which writes the same
    SegmentCompacted fact and keeps the `.seg`. "The same bytes" then means
    the same records: each `.col` expands to the reference's `.seg`
    (medium_tools.logical), but for the open job's partial one. A store that compacted
    restarts, warms up, decides and audits as one that never did.
    """

    # The clusters' series: cpu, so the checks see the leader's stream.
    SCRAPED: ClassVar[dict[str, str]] = CPU

    def __init__(self) -> None:
        super().__init__()
        self.media = [MemoryMedium(), MemoryMedium()]
        self.receivers = [Receiver(), Receiver()]
        self.config = 1
        self.scrapers = 0
        self.t = 0
        self.stores: list[TimeSeriesStore] = []
        # Every check object each store was given, at its start or by a
        # subscribe since: what `restart_tools.checked` reads states from.
        self.given: tuple[list[Check], list[Check]] = ([], [])
        # Identity -> the hot tail's start when its check last started: the
        # first sample the reference's check of it is to see.
        self.since: dict[str, int] = {}
        # The identities configured at the last start.
        self.running: set[str] = set()
        # Identity -> each check object of it the stores began, at a start
        # or a subscribe: (the log's end then, where its memory begins). A
        # snapshot section was written by the last one begun at or before
        # its LSN.
        self.incarnations: dict[str, list[tuple[int, int]]] = {}
        # The compaction open on both stores, begun and not yet committed,
        # aborted or cancelled: None between jobs, and after every start
        # (a closed store's job is gone; recovery resolves its `.col`).
        self.job: _Job | None = None
        self.start()

    def _checks(self) -> tuple[list[Check], list[Check]]:
        """This start's checks: the subject's, and the reference's held to the hot
        tail its state began at.

        As the subject's recovery decides, read from a copy of its log (the
        medium is left alone), before this start writes anything:
        - a check the newest snapshot has a section for, which no fact after
          the snapshot ended (its removal, or another definition of its name),
          is restored from it: its memory is that of the check object that
          wrote the section (the last one begun at or before the snapshot's
          LSN). A check removed and brought back, with no roll in between, is
          not restored (docs/adr/0040, "The hot tail"; _hold): the
          CheckRemoved follows the snapshot;
        - else one configured at the start before goes on: it is
          quarantined, whose decisions before its L the subject keeps from
          the snapshot, or started with no roll since, so it warms up from
          the same hot tail again;
        - else it starts now, from the hot tail as it is. So does a check
          subscribed since the start before: it is defined by no fact, so no
          snapshot has a section for it.
        Options were keying on the sections alone (wrong for a quarantined
        check) or on running alone (wrong for one that comes back to a
        section); the incarnations are what both need.
        """
        log = LogWriter(copy_of(self.media[0]), SIZE)
        try:
            snapshot, events = log.recover()
            removed: set[str] = set()
            for entry in events:
                fact = entry.event
                if isinstance(fact, CheckDefined | CheckRemoved) and entry.lsn > snapshot.lsn:
                    removed |= {
                        identity
                        for identity in snapshot.checks
                        if identity.rpartition("@")[0] == fact.check
                        and (isinstance(fact, CheckRemoved) or identity != fact.identity)
                    }
            log.finish_recovery()  # the active segment's end is known only then
            hot, end = log.hot_tail_start(), log.segments()[-1].end
        finally:
            log.close()
        subject, reference = CONFIGS[self.config](), CONFIGS[self.config]()
        froms = {}
        for check in subject:
            lives = self.incarnations.setdefault(check.identity, [])
            if check.identity in snapshot.checks and check.identity not in removed:
                # Begun at or before the snapshot's LSN: the last such
                # object wrote the section. Equality is an object begun at
                # the log's end with nothing written after it before the
                # roll that took the snapshot (a start that writes nothing,
                # for its checks are in force, then a delivery that rolls a
                # full segment: a start never rolls). That
                # object was running when the snapshot was taken, so its
                # memory is the section's. An object begun after a roll is
                # past the snapshot's LSN: the log end counts the new
                # segment's header and snapshot records.
                froms[check.identity] = [h for at, h in lives if at <= snapshot.lsn][-1]
            elif check.identity in self.running:
                froms[check.identity] = lives[-1][1]
            else:
                froms[check.identity] = hot
            # This start's check object, whatever its memory: the sections
            # it writes at later rolls carry that memory.
            lives.append((end, froms[check.identity]))
        self.since = froms
        self.running = {c.identity for c in subject}
        reference = [restart_tools.warming_from(c, froms[c.identity]) for c in reference]
        self.given = (subject, reference)
        return self.given

    def start(self) -> None:
        checks = self._checks()
        self.stores = [
            restart_tools.open_restarted_store(
                m,
                configured,
                n,
                segment_size=SIZE,
                log=log,
                scrapers=SCRAPERS_CONFIGS[self.scrapers],
            )
            for m, n, log, configured in zip(
                self.media, self.receivers, (LogWriter, Reference), checks, strict=True
            )
        ]

    def _batch(self, values: list[float]) -> list[Any]:
        self.t += 1
        return [({**CPU, "host": f"h{i}"}, self.t, v) for i, v in enumerate(values)]

    # At least two hosts per batch: the independent_by=["host"] config then
    # always has several alerts to split into.
    @rule(values=st.lists(st.sampled_from([10.0, 60.0, 99.0, math.nan]), min_size=2, max_size=3))
    def append(self, values: list[float]) -> None:
        batch = self._batch(values)
        for store in self.stores:
            store.append_batch(batch)

    # Hosts h0-h2 are in batches; h3 never is, so a drop of it is a no-op,
    # which must write nothing on either path.
    @rule(number=st.integers(0, 3), note=st.sampled_from(["", "decommissioned"]))
    def drop(self, number: int, note: str) -> None:
        for store in self.stores:
            store.drop_series({"host": f"h{number}"}, note)

    # One sample of a replica: on time, or 1 ms late (out of order if the
    # leader already sent then, a duplicate if with the same value).
    @rule(
        cluster=st.sampled_from(["c1", "c2"]),
        replica=st.sampled_from(["a", "b"]),
        late=st.integers(0, 1),
        value=st.sampled_from([10.0, 99.0]),
    )
    def replica_sends(self, cluster: str, replica: str, late: int, value: float) -> None:
        self.t += 1
        batch = [self._replica_sample(cluster, replica, late, value)]
        for store in self.stores:
            store.append_batch(batch)

    def _replica_sample(
        self, cluster: str, replica: str, late: int, value: float
    ) -> tuple[Any, ...]:
        labels = {**self.SCRAPED, "gregoreo_cluster": cluster, "__replica__": replica}
        return labels, self.t - late, value

    @rule()
    def receiver_goes_down_or_up(self) -> None:
        for n in self.receivers:
            n.down = not n.down

    # A batch in a bad environment: the fragile check, when configured,
    # raises in apply on both stores at the same LSN, and is quarantined
    # with a fact. Only that fact keeps it out after a restart.
    @rule(values=st.lists(st.sampled_from([10.0, 60.0, 99.0]), min_size=2, max_size=3))
    def raise_in_apply(self, values: list[float]) -> None:
        Fragile.bad = True
        try:
            self.append(values)
        finally:
            Fragile.bad = False

    @rule()
    def subscribe(self) -> None:
        # Added at runtime, defined by no fact: at the next start it is gone,
        # with no word of it, or defined and announced if configured then.
        subject, _ = self.stores
        # A name is taken once, by a check that is quarantined too.
        if not any(check.name == "sub" for check in self.given[0]):
            # It starts now, from the subject's hot tail; the reference's
            # log says the whole log is its hot tail, so the check itself
            # holds back what is before (restart_tools.warming_from).
            hot = log_of(subject).hot_tail_start()
            end = log_of(subject).segments()[-1].end
            self.incarnations.setdefault(_sub().identity, []).append((end, hot))
            self.since[_sub().identity] = hot
            for store, given in zip(self.stores, self.given, strict=True):
                check = _sub() if store is subject else restart_tools.warming_from(_sub(), hot)
                store.subscribe(check)
                given.append(check)

    # Compaction, a step at a time, as the serve loop will take it between
    # batches (compactor.py): begin, slices, then commit or abort, each its own
    # rule, so batches, rolls, retention, restarts and crashes land while a
    # job is open. The subject builds a `.col`; the reference takes the same
    # calls (KeepingLog): the same answers, the same fact at the same LSN,
    # its `.seg` kept. Built in this process, as the Compactor's child will
    # build it. Options were one rule for a whole job (compact_inline: no
    # interleaving, so a store that forgot an open job at a retention delete
    # passed) or these.
    @precondition(lambda self: self.job is None)
    @rule()
    def compaction_begin(self) -> None:
        subject, reference = self.stores
        start = subject.compactable()
        assert reference.compactable() == start
        if start is None:
            return
        built = []
        for store in self.stores:
            log = writer_of(store)
            built.append(compacted.build(log.log_id, start, read_segment(medium_of(store), start)))
            assert store.compaction_begin(start)
        self.job = _Job(start, built)

    # A slice of one record, or the rest: a job ends whole often enough to
    # commit, and stays open across other rules often enough to meet them.
    @precondition(lambda self: self.job is not None and not self.job.whole)
    @rule(size=st.sampled_from([1, None, None]))
    def compaction_write(self, size: int | None) -> None:
        job = self.job
        assert job is not None  # the precondition
        end = len(job.built[0].records) if size is None else job.written + size
        done = [
            store.compaction_write(job.start, b.records[job.written : end])
            for store, b in zip(self.stores, job.built, strict=True)
        ]
        assert done[0] == done[1]
        # False only when retention deleted the segment under the job.
        assert done[0] == (job.start in _starts_of(self.stores[0]))
        if done[0]:
            job.written = min(end, len(job.built[0].records))
        else:
            self.job = None

    # Commit: the slices not written yet, in one write, then the commit,
    # with the builder's hash or a wrong one. It succeeds exactly when the
    # job is still open and the hash honest. Options were a commit only
    # after compaction_write had written every slice (a job then takes
    # three rules in a row among a dozen, and most runs committed none) or
    # this. (A commit of a `.col` cut short is the unit tests'.)
    @precondition(lambda self: self.job is not None)
    @rule(honest=st.sampled_from([True, True, False]))
    def compaction_commit(self, *, honest: bool) -> None:
        started = self.job
        assert started is not None  # the precondition
        if not started.whole:
            self.compaction_write(None)
            if self.job is None:  # cancelled by retention: nothing to commit
                return
        job, self.job = self.job, None
        assert job is not None  # not cancelled: checked above
        open_ = job.start in _starts_of(self.stores[0])
        done = []
        for store, b in zip(self.stores, job.built, strict=True):
            hashed = b.physical_hash if honest else bytes(x ^ 0xFF for x in b.physical_hash)
            done.append(store.compaction_commit(job.start, hashed))
        assert done[0] == done[1]
        assert done[0] == (open_ and honest)

    # Abort, at any point of the job: the `.seg` kept, on both alike.
    @precondition(lambda self: self.job is not None)
    @rule()
    def compaction_abort(self) -> None:
        job, self.job = self.job, None
        assert job is not None  # the precondition
        for store in self.stores:
            store.compaction_abort(job.start)

    @rule()
    def deliver(self) -> None:
        for store in self.stores:
            store.roll_and_retain()

    @rule(
        config=st.integers(0, len(CONFIGS) - 1), scrapers=st.integers(0, len(SCRAPERS_CONFIGS) - 1)
    )
    def restart(self, config: int, scrapers: int = 0) -> None:
        # The live answer is what a restart at the same moment answers
        # (live equals restart, ADR 0029): the clock (self.t) doesn't move across it. Exact, on
        # each store; the retention machine inherits it, where retention
        # deleted and evicted before the restart.
        before = [restart_tools.latest(store) for store in self.stores]
        for store in self.stores:
            store.close()
        self.config = config
        self.scrapers = scrapers
        self.job = None  # closed with the stores; the restart resolves its `.col`
        self.start()
        assert [restart_tools.latest(store) for store in self.stores] == before

    @rule(
        values=st.lists(st.sampled_from([10.0, 99.0]), min_size=1, max_size=3),
        n=st.integers(1, 12),
        torn=st.booleans(),
    )
    def crash_during_a_batch(self, values: list[float], n: int, *, torn: bool) -> None:
        """The process dies at the n-th write of a batch or, if the batch has fewer, at the
        n-th of the report after it. Nobody reports unless both stores took the whole batch:
        a subject with retention may write more in it than its reference (a new generation of
        the catalog), and die where the reference lived. A report then taken by one alone
        would tell of an alert that the other forgot, that of a check added while running."""
        batch = self._batch(values)
        died = False
        for m, store in zip(self.media, self.stores, strict=True):
            undelivering(store)
            m.fail_after(n, torn=torn)
            try:
                store.append_batch(batch)
            except SimulatedCrash:
                died = True
        if not died:
            for m, store, receiver in zip(self.media, self.stores, self.receivers, strict=True):
                m.fail_after(n, torn=torn)
                with contextlib.suppress(SimulatedCrash):
                    hand_on(store, receiver, lambda: self.t)
        self.media = [m.crash() for m in self.media]
        self.job = None  # lost with the process; the restart resolves its `.col`
        self.start()

    @invariant()
    def the_same(self) -> None:
        subject, reference = self.stores
        sent = [[restart_tools.plain(n) for n in receiver.sent] for receiver in self.receivers]
        assert sent[0] == sent[1]
        assert [restart_tools.plain(n) for n in subject.owed] == [
            restart_tools.plain(n) for n in reference.owed
        ]
        assert restart_tools.checked(subject, self.given[0]) == restart_tools.checked(
            reference, self.given[1]
        )
        assert restart_tools.held(subject) == restart_tools.held(reference)
        # The audit too (docs/adr/0031): the same entries, and since the two
        # media must hold the same bytes, the same audit file.
        assert list(subject.audit()) == list(reference.audit())
        # Compacted or not, the same records: each `.col` expands to the
        # `.seg` the reference keeps.
        assert medium_tools.logical(self.media[0], self._open_job()) == medium_tools.logical(
            self.media[1]
        )
        assert restart_tools.leaders(subject) == restart_tools.leaders(reference)
        assert subject.problems() == reference.problems()
        assert _quarantined(subject) == _quarantined(reference)

    # A whole job in one step, beside the split rules: what most later steps
    # should meet is committed `.col` segments, and a job spread over the
    # rules above is often ended by a restart first (a few commits per 100
    # runs, against about a hundred with this rule).
    @precondition(lambda self: self.job is None)
    @rule()
    def compact(self) -> None:
        self.compaction_begin()
        if self.job is not None:
            self.compaction_commit(honest=True)

    def _open_job(self) -> int | None:
        return None if self.job is None else self.job.start

    @override
    def teardown(self) -> None:
        for store in self.stores:
            store.close()


@dataclasses.dataclass
class _Job:
    """A compaction the machine has open on both stores: what each built of the
    segment (the same records; built per store, from its own `.seg`), and how
    many records have been written so far."""

    start: int
    built: list[compacted.Built]
    written: int = 0

    @property
    def whole(self) -> bool:
        """Every record written: one more write would follow the end (a ValueError)."""
        return self.written == len(self.built[0].records)


def _starts_of(store: TimeSeriesStore) -> set[int]:
    return {s.start for s in log_of(store).segments()}


def _quarantined(store: TimeSeriesStore) -> list[Any]:
    return [(quarantined_check(q).identity, q.lsn, q.error) for q in store.quarantined]


TestSnapshotEquivalence = SnapshotEquivalence.TestCase
TestSnapshotEquivalence.settings = settings(max_examples=100, stateful_step_count=30, deadline=None)


def test_the_state_machine_sees_rolls_snapshots_and_restarts() -> None:
    # The machine is only as good as what it reaches: rolls must happen
    # within a run of a few batches at its segment size.
    machine = SnapshotEquivalence()
    for _ in range(6):
        machine.append([99.0, 10.0, 60.0])
    for store in machine.stores:
        store.close()
    machine.config = 2
    machine.start()  # a restart, from the snapshots
    machine.the_same()
    assert len(medium_tools.segments(machine.media[0])) > 2
    # Config 2's "hot" is a new identity: it warmed up from a hot tail past
    # the log's first samples, on both paths alike.
    assert machine.since[CONFIGS[2]()[0].identity] > 0
    machine.teardown()


def test_the_state_machine_leaves_a_subscribed_check_alike_on_both_paths() -> None:
    # What the subscribe rule is there for: no fact defines a runtime check, so a start
    # without it has nothing to remove, and neither path closes the FIRING that went out.
    machine = SnapshotEquivalence()
    machine.subscribe()
    machine.append([99.0, 10.0])
    machine.the_same()
    machine.restart(0)
    machine.the_same()
    for receiver in machine.receivers:
        assert [n.check for n in receiver.sent if isinstance(n, CheckClosing)] == ["flap"]
    machine.teardown()


def test_the_state_machine_drops_series_on_both_paths() -> None:
    # A drop closes h0's alert on both paths, and a restart from a snapshot
    # taken after it holds neither the series nor its alert.
    machine = SnapshotEquivalence()
    machine.restart(5)
    machine.append([99.0, 10.0])
    machine.append([99.0, 10.0])
    machine.drop(0, "decommissioned")
    machine.the_same()
    machine.drop(3, "")  # nothing matches
    machine.the_same()
    machine.restart(5)
    machine.the_same()
    for receiver in machine.receivers:
        closed = [n for n in receiver.sent if getattr(n, "cause", None) is Cause.SERIES_DROPPED]
        assert {(n.check, dict(n.group.pairs)["host"]) for n in closed} == {
            ("hot", "h0"),
            ("sub", "h0"),
        }
    machine.teardown()


def test_the_state_machine_splits_alerts_by_host_on_both_paths() -> None:
    # The independent_by config: h0's and h1's alerts fire and resolve on
    # their own, and both stores tell the same, across a restart.
    machine = SnapshotEquivalence()
    machine.restart(5)
    for values in ([99.0, 10.0], [99.0, 10.0], [10.0, 99.0], [10.0, 99.0]):
        machine.append(values)
        machine.the_same()
    machine.restart(5)
    machine.the_same()
    for receiver in machine.receivers:
        hot = [n for n in receiver.sent if not isinstance(n, CheckClosing) and n.check == "hot"]
        assert [(dict(n.group.pairs), n.to_state) for n in hot] == [
            ({"host": "h0"}, Alert.State.FIRING),
            ({"host": "h0"}, Alert.State.OK),
            ({"host": "h1"}, Alert.State.FIRING),
        ]
    machine.teardown()


def test_snapshot_and_full_replay_agree_on_leaders() -> None:
    # What the replica_sends rule is there for: an election, a takeover after a
    # silence, a refused late sample, across restarts that change the
    # scrapers' config, on both paths alike.
    machine = SnapshotEquivalence()
    machine.replica_sends("c1", "a", 0, 99.0)
    machine.replica_sends("c2", "b", 0, 10.0)
    for _ in range(3):
        machine.replica_sends("c1", "b", 0, 99.0)  # a is silent: b takes over c1
    machine.replica_sends("c1", "a", 1, 10.0)  # late and a non-leader's: dropped
    machine.the_same()
    machine.restart(1, 1)  # from the snapshots, with a longer timeout
    machine.the_same()
    for store in machine.stores:
        assert restart_tools.leaders(store)[0] == {"c1": ("b", 5), "c2": ("b", 2)}
        changes = [
            r.event for r in log_of(store).replay(0) if isinstance(r.event, ScrapingLeaderChanged)
        ]
        assert [(c.cluster, c.previous, c.leader) for c in changes] == [
            ("c1", None, "a"),
            ("c2", None, "b"),
            ("c1", "a", "b"),
        ]
    machine.restart(1, 2)  # no scrapers' config: the leaders stay
    machine.restart(1, 3)  # another cluster label: the replicas' samples are refused
    machine.replica_sends("c1", "b", 0, 99.0)
    machine.the_same()
    for store in machine.stores:
        assert restart_tools.leaders(store)[0] == {"c1": ("b", 5), "c2": ("b", 2)}
    assert len(medium_tools.segments(machine.media[0])) > 1
    machine.teardown()


def test_the_state_machine_quarantines_alike_from_a_snapshot_and_from_the_whole_log() -> None:
    # What the raise_in_apply rule is there for: the fragile check raises
    # live only, then both stores restart from logs that roll and snapshot.
    machine = SnapshotEquivalence()
    machine.restart(6)
    machine.append([99.0, 10.0])
    machine.raise_in_apply([10.0, 10.0])
    machine.receiver_goes_down_or_up()
    for _ in range(4):
        machine.append([99.0, 10.0])
    machine.the_same()
    machine.restart(6)
    machine.the_same()
    for store in machine.stores:
        assert [i for i, *_ in _quarantined(store)] == [Fragile().identity]
        assert sorted(p.kind for p in store.problems()) == ["check_quarantined", "delivery_failed"]
    assert len(medium_tools.segments(machine.media[0])) > 2
    machine.teardown()


def test_the_state_machine_compacts_on_one_path_only() -> None:
    # What the compact rule is there for: the subject's older segments
    # become `.col`, the reference's stay `.seg` under the same facts, and
    # both restart into the same state, from a snapshot and from the whole
    # log, with a check that warms up over compacted history.
    machine = SnapshotEquivalence()
    for _ in range(8):
        machine.append([99.0, 10.0, 60.0])
    machine.compact()
    machine.compact()
    machine.the_same()
    cols = [n for n in medium_tools.segments(machine.media[0]) if n.endswith(".col")]
    assert len(cols) == 2
    assert not [n for n in medium_tools.segments(machine.media[1]) if n.endswith(".col")]
    machine.restart(2)  # a new identity: it warms up from the hot tail
    machine.the_same()
    machine.crash_during_a_batch([99.0, 99.0], 3, torn=True)
    machine.the_same()
    machine.compact()
    machine.restart(1)
    machine.the_same()
    machine.teardown()


class _Asked(Check):
    """A check that lists which of its methods the store called, in order."""

    def __init__(self) -> None:
        super().__init__("hot", CPU, 50.0)
        self.asked: list[str] = []

    @override
    def apply(self, entry: Recorded[Any]) -> None:
        self.asked.append("apply")
        super().apply(entry)

    @override
    def scratchpad(self) -> CheckScratchpad:
        self.asked.append("scratchpad")
        return super().scratchpad()

    @override
    def drain(self) -> list[AlertTransition]:
        self.asked.append("drain")
        return super().drain()

    @override
    def decided(self) -> list[Decision]:
        self.asked.append("decided")
        return super().decided()

    @override
    def restore(self, data: bytes, labels: Mapping[SeriesId, Labels]) -> None:
        self.asked.append("restore")
        super().restore(data, labels)


def test_a_check_held_until_its_snapshot_is_asked_nothing_before_its_restore() -> None:
    # A check the snapshot has a section for sits out of replay until the
    # snapshot's LSN (docs/adr/0027): out of dispatch, and out of every list
    # of the store's checks, so nothing replay does before that LSN (a drain,
    # a drop's closings, a mismatch) reaches it. Its first call is `restore`.
    m = MemoryMedium()
    with restart_tools.open_restarted_store(
        m, [Check("hot", CPU, 50.0)], restart_tools.down()
    ) as s:
        s.append(CPU, 1, 99.0)
        s.append({**CPU, "host": "a"}, 2, 99.0)
        s.drop_series({"host": "a"}, "gone")
        s.append(CPU, 3, 10.0)  # rolls: the newest snapshot holds a section of hot
    m = m.crash()
    assert (
        "hot@" + Check("hot", CPU, 50.0).version
        in medium_tools.snapshot_of(m, medium_tools.segments(m)[-1]).checks
    )
    asked = _Asked()
    with restart_tools.open_restarted_store(m, [asked], restart_tools.down()):
        pass
    assert asked.asked[0] == "restore", asked.asked


def test_a_check_back_from_its_hold_keeps_its_configured_place() -> None:
    # A check held until its snapshot comes back in configured order, before
    # a check configured after it that sat out nothing (new in the config,
    # no section). Seen where the store's order of checks is observable: a
    # series defined in a batch goes to the checks in that order, so two
    # checks raising at its first sample are quarantined in that order.
    m = MemoryMedium()
    with restart_tools.open_restarted_store(
        m, [Buggy("held", CPU, 50.0)], restart_tools.down()
    ) as s:
        s.append(CPU, 1, 99.0)
        s.append(CPU, 2, 10.0)
        s.append(CPU, 3, 10.0)
    assert (
        "held@" + Buggy("held", CPU, 50.0).version
        in medium_tools.snapshot_of(m, medium_tools.segments(m)[-1]).checks
    )
    checks = [Buggy("held", CPU, 50.0), Buggy("new", CPU, 50.0)]
    with restart_tools.open_restarted_store(m.crash(), checks, restart_tools.down()) as s:
        s.append({**CPU, "host": "b"}, 4, 13.0)
        assert [q.projection for q in s.quarantined] == checks
