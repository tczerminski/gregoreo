"""Dropping series on an operator's command (docs/adr/0030).

The rule in one line: a dropped series is gone from reads, checks and every
restart, and an alert it held open is closed by the drop, which says so.
"""

import contextlib
import dataclasses
import itertools
from collections.abc import Callable, Iterable, Sequence
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

from gregoreo.facts.domain import (
    DomainEvent,
    DropReason,
    Labels,
    Projection,
    Recorded,
    Sample,
    SampleAppended,
    SeriesDefined,
    SeriesDropped,
    SeriesId,
)
from gregoreo.facts.domain.checks import Alert, AlertTransition, Cause, Check, Duration, SeriesPhase
from gregoreo.facts.domain.scraping import ScrapersConfig
from gregoreo.facts.infrastructure.catalog import (
    CatalogDrop,
    CatalogHeader,
    catalog_name,
    decode_catalog_drops,
    decode_catalog_end,
    decode_catalog_header,
    encode_catalog_drops,
    encode_catalog_end,
    encode_catalog_header,
)
from gregoreo.facts.infrastructure.event_log import Encoded, RecordType
from gregoreo.facts.infrastructure.log_reader import LogReader
from gregoreo.facts.infrastructure.medium import Medium, MemoryMedium, SimulatedCrash
from gregoreo.facts.infrastructure.wal import MAX_PAYLOAD_SIZE, WALCorrupted
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from gregoreo.ingest.application.ports import EventLog
from gregoreo.ingest.domain.registry import DuplicateSeries, SeriesRegistry
from gregoreo.ingest.infrastructure.catalog_writer import CatalogWriter
from gregoreo.ingest.infrastructure.log_writer import LogWriter, empty_snapshot
from tests import medium_tools, restart_tools
from tests.delivering import Receiver, delivering
from tests.faults import for_each_failure
from tests.stores import (
    FullReplay,
    copied,
    delete_oldest,
    forge_snapshots,
    holds,
    locked_reader,
    log_of,
    open_test_store,
    whole_records,
    with_log,
    writer_of,
    written,
)
from tests.test_compacted import with_offsets
from tests.test_retention import Clock, Recorder, Uncompacted

CPU = {"__name__": "cpu"}
LOG = bytes(16)
# The first catalog generation (docs/adr/0030): what every log here keeps
# unless a test says it compacted.
CATALOG = catalog_name(0)
OK, FIRING = Alert.State.OK, Alert.State.FIRING
# A note that leaves room for one series per record: a drop of n series is
# then n records, each with its own catalog entry (event_log._split_drop).
_ONE_PER_RECORD = "n" * (MAX_PAYLOAD_SIZE - 1 - 8 - 2 - 4 - 8)


def host(name: str) -> dict[str, str]:
    return {**CPU, "host": name}


def store_on(
    m: MemoryMedium,
    clock: Clock,
    checks: Iterable[Projection] = (),
    receiver: Receiver | None = None,
    *,
    segment_size: int = 1 << 20,
    retention: Retention | None = None,
    log: Callable[..., EventLog[Encoded]] = LogWriter,
    scrapers: ScrapersConfig | None = None,
) -> TimeSeriesStore:
    shard_log = log(m, segment_size, new_log_id=lambda: LOG)
    try:
        return with_log(
            delivering(
                TimeSeriesStore(
                    shard_log,
                    list(checks),
                    clock=clock,
                    retention=retention,
                    scrapers=scrapers,
                ),
                receiver,
                clock,
            ),
            shard_log,
            m,
        )
    except BaseException:
        shard_log.close()
        raise


def _drops(store: TimeSeriesStore) -> list[Recorded[SeriesDropped]]:
    return [r for r in log_of(store).replay(0) if holds(r, SeriesDropped)]


def _hosts(store: TimeSeriesStore) -> dict[str, SeriesId]:
    """Host -> series ID of every series the store reads."""
    return {dict(labels.pairs)["host"]: sid for sid, labels, _ in store.latest(CPU)}


def _log_only(m: Medium, *, full_read: bool = False) -> LogWriter:
    """The medium's log, recovered, without a store: to write what a store never would."""
    log = LogWriter(m, 1 << 20, new_reader=locked_reader(full_read=full_read))
    list(log.recover()[1])
    log.finish_recovery()
    return log


# --- the operator's command ---------------------------------------------------------


def test_drop_series_closes_the_alert_and_says_so() -> None:
    clock, receiver = Clock(1_000), restart_tools.Receiver()
    with store_on(MemoryMedium(), clock, [Check("hot", CPU, 50.0)], receiver) as s:
        s.append(host("a"), 1, 99.0)
        s.append(host("b"), 1, 10.0)
        clock.now = 2_000
        dropped = s.drop_series({"host": "a"}, "decommissioned")
        [drop] = _drops(s)
    assert dropped == [(SeriesId(1), Labels.of(host("a")))]
    assert drop.event == SeriesDropped((SeriesId(1),), DropReason.OPERATOR, "decommissioned", 2_000)
    assert [(n.to_state, n.cause) for n in receiver.sent] == [
        (FIRING, Cause.SAMPLE),
        (OK, Cause.SERIES_DROPPED),
    ]
    closed = receiver.sent[1]
    assert (closed.value, closed.lsn, closed.timestamp) == (None, drop.lsn, 2_000)
    assert (closed.series_id, closed.labels) == (SeriesId(1), Labels.of(host("a")))


def test_an_empty_matcher_is_refused_and_nothing_is_written() -> None:
    m = MemoryMedium()
    with store_on(m, Clock()) as s:
        s.append(host("a"), 1, 1.0)
        before = medium_tools.files(m)
        with pytest.raises(ValueError, match="empty matcher"):
            s.drop_series({}, "everything, by a typo")
        assert medium_tools.files(m) == before
        assert _hosts(s) == {"a": SeriesId(1)}


@pytest.mark.parametrize("matcher", [{"host": "z"}, {"host": "a", "dc": "x"}, {"__name__": "mem"}])
def test_no_match_writes_nothing(matcher: dict[str, str]) -> None:
    m = MemoryMedium()
    with store_on(m, Clock(), [Check("hot", CPU, 50.0)], restart_tools.Receiver()) as s:
        s.append(host("a"), 1, 99.0)
        before = medium_tools.files(m)
        assert s.drop_series(matcher, "nothing there") == []
        assert medium_tools.files(m) == before
        assert _hosts(s) == {"a": SeriesId(1)}


def test_a_dropped_series_is_gone_from_reads() -> None:
    with store_on(MemoryMedium(), Clock()) as s:
        for name in ("a", "b", "c"):
            s.append(host(name), 1, 1.0)
        dropped = s.drop_series({"__name__": "cpu"} | {"host": "b"}, "")
        assert dropped == [(SeriesId(2), Labels.of(host("b")))]
        assert _hosts(s) == {"a": SeriesId(1), "c": SeriesId(3)}
        assert s.latest({"host": "b"}) == []
        # Several at once, in ID order, whatever order they were matched in.
        assert [sid for sid, _ in s.drop_series(CPU, "the rest")] == [SeriesId(1), SeriesId(3)]
        assert s.latest(CPU) == []


def test_a_series_without_samples_in_ram_is_selected_too() -> None:
    # Retention evicts samples from RAM, not series: an evicted series is
    # still there to drop, though `latest` has nothing to show for it.
    registry = SeriesRegistry()
    for event in registry.record(Labels.of(host("a")), Sample(1, 1.0)):
        registry.apply(event, 0)
    registry.evict_before(5)
    assert registry.latest(CPU) == []
    assert registry.select(CPU) == [(SeriesId(1), Labels.of(host("a")))]
    assert registry.select({}) == [(SeriesId(1), Labels.of(host("a")))]
    assert registry.select({"host": "b"}) == []


def test_the_same_labels_after_a_drop_are_a_new_series() -> None:
    # The same labels after a drop are a new series: a new ID, the check
    # starts it from initial(), and its alert opens again after
    # debounce, as for any new series.
    hot = Check("hot", CPU, 50.0, debounce=Duration(2))
    receiver = restart_tools.Receiver()
    with store_on(MemoryMedium(), Clock(), [hot], receiver) as s:
        s.append(host("a"), 1, 99.0)
        s.append(host("a"), 3, 99.0)  # FIRING
        s.drop_series({"host": "a"}, "")
        # Older than the dropped series' newest sample: a new series has no past.
        s.append(host("a"), 2, 99.0)
        assert _hosts(s) == {"a": SeriesId(2)}
        assert list(hot.states()) == [SeriesId(2)]
        state = hot.state(SeriesId(2))
        assert state is not None
        assert state.phase is SeriesPhase.PENDING
        s.append(host("a"), 4, 99.0)
    assert [(n.to_state, n.cause, n.series_id) for n in receiver.sent] == [
        (FIRING, Cause.SAMPLE, SeriesId(1)),
        (OK, Cause.SERIES_DROPPED, SeriesId(1)),
        (FIRING, Cause.SAMPLE, SeriesId(2)),
    ]


def test_an_undelivered_firing_then_a_drop_delivers_both_in_order() -> None:
    # The drop doesn't supersede the FIRING it closes, live or after a
    # restart on either path.
    def hot() -> list[Check]:
        return [Check("hot", CPU, 50.0)]

    m = MemoryMedium()
    with store_on(m, Clock(), hot(), restart_tools.down()) as s:
        s.append(host("a"), 1, 99.0)
        s.drop_series({"host": "a"}, "")
        assert all(isinstance(n, AlertTransition) for n in s.owed)  # no check removed
        owed = [(n.to_state, n.cause) for n in s.owed if isinstance(n, AlertTransition)]
        assert owed == [(FIRING, Cause.SAMPLE), (OK, Cause.SERIES_DROPPED)]
    for log in (LogWriter, FullReplay):
        receiver = restart_tools.Receiver()
        with store_on(m.crash(), Clock(), hot(), receiver, log=log):
            pass
        assert [(n.to_state, n.cause) for n in receiver.sent] == owed


def test_one_drop_closing_two_groups_goes_out_by_group_not_by_id() -> None:
    # The check emits a drop's closings in series-ID order (b, defined
    # first, then a); the store delivers by (LSN, closings first, identity,
    # group), so a's group goes first, as it would on every recovery path.
    receiver = restart_tools.Receiver()
    hot = Check("hot", CPU, 50.0, independent_by=["host"])
    with store_on(MemoryMedium(), Clock(), [hot], receiver) as s:
        s.append(host("b"), 1, 99.0)
        s.append(host("a"), 1, 99.0)
        assert _hosts(s) == {"b": SeriesId(1), "a": SeriesId(2)}
        s.drop_series(CPU, "")
    closings = [n for n in receiver.sent if n.cause is Cause.SERIES_DROPPED]
    assert [dict(n.group.pairs) for n in closings] == [{"host": "a"}, {"host": "b"}]
    assert closings[0].lsn == closings[1].lsn


def test_a_drop_for_a_warming_up_check_sends_nothing() -> None:
    # A FIRING and its drop in the history a check warms up from are
    # decisions about the past, whether the check is subscribed or new in
    # the config at a restart.
    m = MemoryMedium()
    receiver = restart_tools.Receiver()
    with store_on(m, Clock(), [], receiver) as s:
        s.append(host("a"), 1, 99.0)
        s.append(host("b"), 1, 10.0)
        s.drop_series({"host": "a"}, "")
        hot = Check("hot", CPU, 50.0)
        s.subscribe(hot)
        assert list(hot.states()) == [SeriesId(2)]
        assert s.owed == ()
        s.append(host("b"), 2, 10.0)  # its route is there, a's is gone
    assert receiver.sent == []
    with store_on(m.crash(), Clock(), [Check("hot", CPU, 50.0)], receiver):
        pass
    assert receiver.sent == []


def test_a_drop_split_into_records_survives_a_crash_between_them() -> None:
    # Whatever records of a split drop are durable, the recovered store
    # has dropped exactly their series; a second command drops the rest.
    def scenario(m: MemoryMedium) -> None:
        with store_on(m, Clock(), [], restart_tools.Receiver()) as s:
            for name in ("a", "b", "c"):
                s.append(host(name), 1, 1.0)
            s.drop_series(CPU, _ONE_PER_RECORD)

    def check(m: MemoryMedium) -> None:
        with store_on(m, Clock()) as s:
            drops = [r.event for r in _drops(s)]
            gone = [sid for d in drops for sid in d.series_ids]
            alive = sorted(_hosts(s).values())
            assert all(len(d.series_ids) == 1 for d in drops)
            if s.latest(CPU) or gone:  # the series were written
                # A prefix, in ID order: records are written in order.
                assert gone + alive == [SeriesId(i) for i in range(1, len(gone + alive) + 1)]
                s.drop_series(CPU, "the rest")
                assert s.latest(CPU) == []

    assert for_each_failure(scenario, check) >= 6  # three records, three catalog entries


def test_a_dropped_series_stays_dropped_after_restart_on_every_path() -> None:
    # Full replay, a restart from a snapshot after a roll, and a restart
    # after retention deleted the segment with its definition, then the one
    # with its drop: the catalog alone then knows of either.
    clock = Clock(1)
    m = MemoryMedium()
    ttl = Retention(ttl_ms=4)
    seen = set()
    with store_on(m, clock, segment_size=64, retention=ttl) as s:
        s.append(host("a"), 1, 1.0)
        s.append(host("b"), 1, 1.0)
        s.drop_series({"host": "a"}, "")
        drop = _drops(s)[0].lsn
        defined = next(r.lsn for r in log_of(s).replay(0) if isinstance(r.event, SeriesDefined))
    for t in range(2, 20):
        clock.now = t
        m = m.crash()
        for log in (FullReplay, LogWriter):
            m, other = medium_tools.fork(m)
            with store_on(other, clock, retention=ttl, segment_size=64, log=log) as s:
                assert _hosts(s) == {"b": SeriesId(2)}
        # What this start's recovery reads: the oldest segment on the medium
        # before it opens. A start never rolls, and here no crash left a
        # deletion fact whose delete it would complete (_delete_up_to), so
        # it deletes nothing and after would read the same; before is what
        # the recovery saw, whatever the start does.
        first = min(medium_tools.segment_start(n) for n in medium_tools.segments(m))
        seen.add((first > defined, first > drop))  # definition gone, drop gone
        with store_on(m, clock, segment_size=64, retention=ttl) as s:
            s.append(host("b"), t, 1.0)
    assert {(True, False), (True, True)} <= seen
    # IDs are never reused: the catalog still counts the dropped one.
    with store_on(m.crash(), clock, segment_size=64, retention=ttl) as s:
        s.append(host("a"), 30, 1.0)
        assert _hosts(s) == {"a": SeriesId(3), "b": SeriesId(2)}


def _aged_out_drop() -> tuple[MemoryMedium, Clock, int]:
    """A log where a (ID 1) was dropped and retention then deleted the segments
    holding its definition and its drop; b (ID 2) lives. Returns the drop's LSN.

    The catalog is not compacted (Uncompacted): it still holds a's definition
    and drop, as it does between the delete and the compaction that follows
    in the same pass, if a crash comes in between."""
    clock = Clock(1)
    m = MemoryMedium()
    with store_on(m, clock, segment_size=32, retention=_TTL, log=Uncompacted) as s:
        s.append(host("a"), 1, 1.0)
        s.drop_series({"host": "a"}, "")
        drop = _drops(s)[0].lsn
        for t in range(2, 10):
            clock.now = t
            s.append(host("b"), t, 1.0)
        assert log_of(s).segments()[0].start > drop
    return m.crash(), clock, drop


_TTL = Retention(ttl_ms=2)


def test_an_aged_out_drop_reaches_nobody_as_an_event() -> None:
    # Its record went with its segment, like a RetentionForced does: the
    # catalog keeps a's definition and drop only to keep a dropped, and to
    # check them. Nothing is made up for them: no definition, no drop, to
    # the registry, a configured or subscribed check, a plain projection,
    # or a reader of the log.
    m, clock, _ = _aged_out_drop()
    for log in (LogWriter, FullReplay):
        m, other = medium_tools.fork(m)
        recorder = Recorder()
        hot = Check("hot", CPU, 50.0)
        with store_on(other, clock, [hot, recorder], segment_size=32, retention=_TTL, log=log) as s:
            sub = Check("sub", CPU, 50.0)
            s.subscribe(sub)
            assert list(hot.states()) == list(sub.states()) == [SeriesId(2)]
            read = [r.event for r in log_of(s).replay(0)]
            assert _hosts(s) == {"b": SeriesId(2)}
        for events in (recorder.events, read):
            assert not any(isinstance(e, SeriesDropped) for e in events)
            defined = [e.series_id for e in events if isinstance(e, SeriesDefined)]
            assert defined == [SeriesId(2)]


def test_ids_are_not_reused_after_the_highest_aged_out_with_its_drop() -> None:
    # 1..3 defined, 3 dropped, retention deleted both its definition's and
    # its drop's segments: a restart doesn't hear of 3, yet a new series
    # gets 4, on both paths.
    clock = Clock(1)
    m = MemoryMedium()
    with store_on(m, clock, segment_size=32, retention=_TTL, log=Uncompacted) as s:
        for name in ("a", "b", "c"):
            s.append(host(name), 1, 1.0)
        s.drop_series({"host": "c"}, "")
        drop = _drops(s)[0].lsn
        for t in range(2, 10):
            clock.now = t
            s.append_batch([(host("a"), t, 1.0), (host("b"), t, 1.0)])
        assert log_of(s).segments()[0].start > drop
    m = m.crash()
    for log in (LogWriter, FullReplay):
        m, other = medium_tools.fork(m)
        with store_on(other, clock, segment_size=32, retention=_TTL, log=log) as s:
            assert _hosts(s) == {"a": SeriesId(1), "b": SeriesId(2)}
            s.append(host("c"), 10, 1.0)
            assert _hosts(s)["c"] == SeriesId(4)


def test_an_aged_out_drop_of_a_series_dropped_again_is_refused() -> None:
    m, _, drop = _aged_out_drop()
    _catalog_append(m, encode_catalog_drops(drop + 1, (SeriesId(1),)))
    restart_tools.refuses(m, "series 1 dropped twice", checks=[])


def test_a_note_too_big_for_any_record_is_refused_before_anything_is_written() -> None:
    m = MemoryMedium()
    with store_on(m, Clock()) as s:
        s.append(host("a"), 1, 1.0)
        before = medium_tools.files(m)
        with pytest.raises(ValueError, match="note"):
            s.drop_series(CPU, _ONE_PER_RECORD + "n")
        assert medium_tools.files(m) == before
        assert _hosts(s) == {"a": SeriesId(1)}


def test_every_failure_around_a_drop_recovers_without_losing_or_inventing() -> None:
    # append, a FIRING, the drop (its record, then its catalog entry), the
    # report of its closing, a roll. After any crash the drop is either not there
    # at all (no record: a is alive, its FIRING owed or delivered) or whole
    # (a gone, the closing owed or delivered); never the catalog alone,
    # which recovery would refuse.
    receiver = restart_tools.Receiver()

    def scenario(m: MemoryMedium) -> None:
        nonlocal receiver
        receiver = restart_tools.Receiver(fail_on=(2,))  # the closing waits a turn
        with store_on(m, Clock(5), [Check("hot", CPU, 50.0)], receiver, segment_size=64) as s:
            s.append(host("a"), 1, 99.0)
            s.append(host("b"), 1, 10.0)
            s.drop_series({"host": "a"}, "")
            s.append(host("b"), 2, 10.0)

    def check(m: MemoryMedium) -> None:
        with store_on(m, Clock(5), [Check("hot", CPU, 50.0)], restart_tools.down()) as s:
            records = list(log_of(s).replay(0))
            assert all(isinstance(n, AlertTransition) for n in s.owed)  # no check removed
            owed = {(n.to_state, n.cause, n.lsn) for n in s.owed if isinstance(n, AlertTransition)}
            sent = {(n.to_state, n.cause, n.lsn) for n in receiver.sent}
            hosts = _hosts(s)
        fired = [
            r.lsn
            for r in records
            if isinstance(r.event, SampleAppended) and r.event.series_id == SeriesId(1)
        ]
        drops = [r.lsn for r in records if isinstance(r.event, SeriesDropped)]
        # Nothing invented: a's FIRING and the drop's closing, nothing else.
        assert {(state, cause) for state, cause, _ in owed} <= {
            (FIRING, Cause.SAMPLE),
            (OK, Cause.SERIES_DROPPED),
        }
        # Nothing lost: each decision of a durable record went out or is owed.
        for lsn in fired:
            assert (FIRING, Cause.SAMPLE, lsn) in sent | owed
        if drops:
            [drop] = drops
            assert "a" not in hosts
            assert (OK, Cause.SERIES_DROPPED, drop) in sent | owed
        else:
            assert not fired or "a" in hosts

    assert for_each_failure(scenario, check) > 10


# --- the catalog's drop entries ------------------------------------------------------


def test_a_drop_is_cataloged_after_its_record() -> None:
    m = MemoryMedium()
    with store_on(m, Clock()) as s:
        s.append(host("a"), 1, 1.0)
        s.append(host("b"), 1, 1.0)
        s.drop_series(CPU, "")
        [drop] = _drops(s)
    _, *records = m.open(CATALOG).recover()
    assert records[-1][1] == RecordType.CATALOG_DROPS
    assert decode_catalog_drops(records[-1][1], records[-1][2]) == (
        drop.lsn,
        (SeriesId(1), SeriesId(2)),
    )


def test_a_crash_between_the_drop_and_its_catalog_entry_is_repaired() -> None:
    m = MemoryMedium()
    with store_on(m, Clock()) as s:
        s.append(host("a"), 1, 1.0)
        m.fail_after(2)  # the record goes through, its catalog entry doesn't
        with pytest.raises(SimulatedCrash):
            s.drop_series(CPU, "")
    m = m.crash()
    _, _, *records = m.open(CATALOG).recover()  # after the header and the end
    assert [r[1] for r in records] == [RecordType.DEFINITIONS]
    with store_on(m, Clock()) as s:
        assert s.latest(CPU) == []
        [drop] = _drops(s)
    _, _, *records = m.crash().open(CATALOG).recover()
    assert decode_catalog_drops(records[-1][1], records[-1][2]) == (drop.lsn, (SeriesId(1),))


def test_a_catalog_lagging_by_definitions_and_drops_is_caught_up_in_lsn_order() -> None:
    # Not reachable through a store (every recovery repairs before the next
    # write), but the repair must keep the catalog in LSN order whatever it
    # lacks: a definition, a drop, then a definition again.
    m = MemoryMedium()
    log = _log_only(m)
    kept = len(m.content(CATALOG))
    a, b = Labels.of(host("a")), Labels.of(host("b"))
    for sid, labels in ((1, a), (2, b)):
        list(log.append_encoded([log.encode([SeriesDefined(SeriesId(sid), labels)])]))
        if sid == 1:
            log.append(SeriesDropped((SeriesId(1),), DropReason.OPERATOR, "", 0))
    log.close()
    m = m.crash()
    # The catalog cut back to what it held before the writes: every entry lags.
    assert len(m.content(CATALOG)) == kept + 3
    m.replace(CATALOG, m.content(CATALOG)[:kept])
    with store_on(m, Clock()) as s:
        assert [r.event for r in log_of(s).replay(0)][1:] == [
            SeriesDropped((SeriesId(1),), DropReason.OPERATOR, "", 0),
            SeriesDefined(SeriesId(2), b),
        ]
    _, _, *records = m.crash().open(CATALOG).recover()
    assert [r[1] for r in records] == [
        RecordType.DEFINITIONS,
        RecordType.CATALOG_DROPS,
        RecordType.DEFINITIONS,
    ]


def test_delete_segment_refuses_a_segment_with_an_uncataloged_drop() -> None:
    m = MemoryMedium()
    with store_on(m, Clock(), segment_size=32) as s:
        s.append(host("a"), 1, 1.0)
        s.drop_series(CPU, "")
        s.append(host("b"), 2, 1.0)
        drop = _drops(s)[0].lsn
    m = m.crash()
    # The catalog lost the drop's entry: damage a local start doesn't see, as
    # the drop's segment is older than the hot tail.
    records = whole_records(m, CATALOG)
    kept = [(t, p) for _, t, p in records if t != RecordType.CATALOG_DROPS]
    assert len(kept) == len(records) - 1
    m.replace(CATALOG, with_offsets(kept))
    # A segment this process read (a read of the whole log): its delete would
    # bring series a back.
    log = _log_only(copied(m))
    assert drop in [r.lsn for r in log.replay(0)]

    def delete_up_to_the_drop() -> None:
        while log.segments()[0].start <= drop:
            delete_oldest(log)

    with pytest.raises(RuntimeError, match=rf"catalog lacks: \[{drop}\]"):
        delete_up_to_the_drop()
    assert log.segments()[0].start <= drop  # still there
    # One it never read (a local start's older segment) is deleted unread:
    # its catalog check is the full read's, `verify`'s.
    spy = medium_tools.ReadSpy(m)
    log = _log_only(spy)
    deleted = []
    while (oldest := log.segments()[0]).start <= drop:
        deleted.append(oldest.name)
        delete_oldest(log)
    assert deleted
    assert not spy.reads.keys() & set(deleted)


def test_catalog_drop_entries_round_trip_and_refuse_what_we_never_write() -> None:
    ids = (SeriesId(1), SeriesId(5))
    payload = encode_catalog_drops(77, ids)
    assert decode_catalog_drops(RecordType.CATALOG_DROPS, payload) == (77, ids)
    with pytest.raises(WALCorrupted, match="catalog record type"):
        decode_catalog_drops(RecordType.DEFINITIONS, payload)
    for bad in (
        payload[:-1],  # truncated
        payload + b"\x00",  # trailing
        payload[:4],  # no count
        encode_catalog_drops(77, ids)[:12],  # a count of 2, no ids
    ):
        with pytest.raises(WALCorrupted, match="catalog drop"):
            decode_catalog_drops(RecordType.CATALOG_DROPS, bad)
    with pytest.raises(WALCorrupted, match="catalog drop"):
        decode_catalog_drops(RecordType.CATALOG_DROPS, encode_catalog_drops(77, ()))
    unsorted = encode_catalog_drops(77, (SeriesId(5), SeriesId(1)))
    with pytest.raises(WALCorrupted, match="catalog drop"):
        decode_catalog_drops(RecordType.CATALOG_DROPS, unsorted)


@given(st.integers(0, 2**64 - 1), st.sets(st.integers(0, 2**64 - 1), min_size=1, max_size=20))
def test_any_valid_catalog_drop_round_trips(lsn: int, ids: set[int]) -> None:
    series = tuple(SeriesId(i) for i in sorted(ids))
    payload = encode_catalog_drops(lsn, series)
    assert decode_catalog_drops(RecordType.CATALOG_DROPS, payload) == (lsn, series)


# --- refusals: every new recovery check, the medium left as found -----------------


def _dropped_a() -> MemoryMedium:
    """A log where a (ID 1) was defined, sampled and dropped; b (ID 2) lives."""
    m = MemoryMedium()
    with store_on(m, Clock()) as s:
        s.append(host("a"), 1, 1.0)
        s.append(host("b"), 1, 1.0)
        s.drop_series({"host": "a"}, "")
    return m.crash()


def _written(m: MemoryMedium, events: Sequence[DomainEvent]) -> MemoryMedium:
    """`m` with `events` written as one record, past every check a store makes."""
    log = _log_only(m)
    list(log.append_encoded([log.encode(events)]))
    log.close()
    return m.crash()


def test_a_drop_of_a_series_never_defined_is_refused() -> None:
    m = MemoryMedium()
    with store_on(m, Clock()) as s:
        s.append(host("a"), 1, 1.0)
    m = m.crash()
    log = _log_only(m)
    log.append(SeriesDropped((SeriesId(2),), DropReason.OPERATOR, "", 0))
    log.close()
    restart_tools.refuses(m.crash(), "drop of series 2, never defined", checks=[])


def test_a_series_dropped_twice_is_refused() -> None:
    m = _dropped_a()
    log = _log_only(m)
    log.append(SeriesDropped((SeriesId(1),), DropReason.OPERATOR, "", 0))
    log.close()
    restart_tools.refuses(m.crash(), "series 1 dropped twice", checks=[])


def test_a_sample_of_a_series_after_its_drop_is_refused() -> None:
    m = _written(_dropped_a(), [SampleAppended(SeriesId(1), Sample(2, 1.0))])
    restart_tools.refuses(m, "sample of series 1, dropped or never defined", checks=[])


def test_a_definition_repeating_the_labels_of_a_live_series_is_refused() -> None:
    m = _written(
        _dropped_a(),
        [
            SeriesDefined(SeriesId(3), Labels.of(host("b"))),
            SampleAppended(SeriesId(3), Sample(2, 1.0)),
        ],
    )
    restart_tools.refuses(m, "labels of series 2, not dropped", checks=[])


def test_a_definition_reusing_an_id_is_refused() -> None:
    # Refusal 7: a's labels are free again, its ID never is.
    m = _written(
        _dropped_a(),
        [
            SeriesDefined(SeriesId(1), Labels.of(host("a"))),
            SampleAppended(SeriesId(1), Sample(2, 1.0)),
        ],
    )
    restart_tools.refuses(m, "series 1 defined again", checks=[])


def test_the_registry_refuses_an_id_handed_out_before() -> None:
    registry = SeriesRegistry()
    one, two = Labels.of(host("a")), Labels.of(host("b"))
    registry.apply(SeriesDefined(SeriesId(1), one), 0)
    registry.apply(SeriesDefined(SeriesId(2), two), 0)
    registry.apply(SeriesDropped((SeriesId(1),), DropReason.OPERATOR, "", 0), 0)
    with pytest.raises(DuplicateSeries, match="handed out before"):
        registry.apply(SeriesDefined(SeriesId(1), one), 0)
    assert registry.labels() == {SeriesId(2): two}
    registry.apply(SeriesDefined(SeriesId(3), one), 0)


def _stale_snapshot(stale: str) -> MemoryMedium:
    """A log whose snapshot after a's drop still holds a, in a check or in the newest times."""
    m = MemoryMedium()
    hot = Check("hot", CPU, 50.0)
    with store_on(m, Clock(), [hot], restart_tools.Receiver()) as s:
        newest = {
            SeriesId(1): (Sample(1, 99.0), written(s, host("a"), 1, 99.0)),
            SeriesId(2): (Sample(1, 10.0), written(s, host("b"), 1, 10.0)),
        }
        held = hot.snapshot()
        s.drop_series({"host": "a"}, "")
    m, hot = m.crash(), Check("hot", CPU, 50.0)
    # Restarted with a limit the next batch passes, so it rolls.
    with store_on(m, Clock(), [hot], restart_tools.Receiver(), segment_size=1) as s:
        if stale == "check":
            vars(hot)["snapshot"] = lambda: held
        else:
            # The newest samples alike, as the codec requires them to agree.
            times = {sid: sample.timestamp for sid, (sample, _) in newest.items()}
            forge_snapshots(
                writer_of(s),
                lambda taken: dataclasses.replace(
                    taken, last_timestamps=times, newest_samples=newest
                ),
            )
        s.append(host("b"), 2, 10.0)
    m = m.crash()
    assert len(medium_tools.segments(m)) == 2
    return m


@pytest.mark.parametrize(
    ("stale", "match"),
    [("check", "names series 1 with no labels"), ("times", "undefined series 1")],
)
def test_a_snapshot_after_a_drop_that_still_holds_the_series_is_refused(
    stale: str, match: str
) -> None:
    def opener(m: MemoryMedium, checks: Iterable[Projection]) -> TimeSeriesStore:
        return open_test_store(m, checks, segment_size=1 << 20)

    restart_tools.refuses(
        _stale_snapshot(stale),
        f"snapshot: .*{match}",
        opener=opener,
        checks=[Check("hot", CPU, 50.0)],
    )


def _catalog_append(m: MemoryMedium, payload: bytes) -> None:
    catalog = m.open(CATALOG)
    list(catalog.recover())
    catalog.append(RecordType.CATALOG_DROPS, payload)


def _rewrite_catalog_drop(m: MemoryMedium, lsn: int, ids: tuple[SeriesId, ...]) -> None:
    *rest, last = m.content(CATALOG)
    assert isinstance(last, tuple)  # a whole record, not a torn one
    record_lsn, rtype, _ = last
    assert rtype == RecordType.CATALOG_DROPS
    m.replace(CATALOG, [*rest, (record_lsn, rtype, encode_catalog_drops(lsn, ids))])


def test_a_catalog_drop_naming_other_series_than_its_record_is_refused() -> None:
    m = _dropped_a()
    with store_on(m, Clock()) as s:
        drop = _drops(s)[0].lsn
    m = m.crash()
    _rewrite_catalog_drop(m, drop, (SeriesId(2),))
    restart_tools.refuses(m, f"catalog and segment disagree at LSN {drop}", checks=[])


def test_a_catalog_drop_with_no_record_at_its_lsn_is_refused() -> None:
    m = _dropped_a()
    with store_on(m, Clock()) as s:
        drop = _drops(s)[0].lsn
    m = m.crash()
    _rewrite_catalog_drop(m, drop + 1, (SeriesId(1),))
    restart_tools.refuses(m, "catalog holds a drop the log doesn't", checks=[])


def test_a_catalog_drop_without_any_segment_is_refused() -> None:
    m = MemoryMedium()
    log = _log_only(m)
    log.close()
    m = m.crash()
    m.delete(medium_tools.segments(m)[0])
    _catalog_append(m, encode_catalog_drops(1, (SeriesId(1),)))
    restart_tools.refuses(m, "catalog holds a drop the log doesn't", checks=[])


def test_a_catalog_only_drop_of_a_series_never_defined_is_refused() -> None:
    # Below the first segment the catalog is all there is, and it is held
    # to the same rule as the log.
    m = MemoryMedium()
    clock = Clock(1)
    with store_on(m, clock, segment_size=32, retention=Retention(ttl_ms=2)) as s:
        for t in range(1, 8):
            clock.now = t
            s.append(host("b"), t, 1.0)
        first = log_of(s).segments()[0].start
    m = m.crash()
    _catalog_append(m, encode_catalog_drops(first - 1, (SeriesId(7),)))
    restart_tools.refuses(m, "drop of series 7, never defined", checks=[])


def test_a_restart_from_the_composition_root_reads_drops_too() -> None:
    m = _dropped_a()
    with contextlib.closing(open_test_store(m)) as s:
        assert _hosts(s) == {"b": SeriesId(2)}


# --- the catalog shrinks: generations (docs/adr/0030) ----------------------------------


def _entries(m: MemoryMedium, name: str) -> dict[int, SeriesDefined | CatalogDrop]:
    """A generation's entries, base and appended: WAL LSN -> definition or drop."""
    return medium_tools.catalog_entries(m, name)


def _highest_compacted() -> tuple[MemoryMedium, Clock]:
    """a, b, c (IDs 1-3) defined, c dropped; a and b go on until retention has
    deleted c's drop's segment and the catalog was compacted without c."""
    clock, m = Clock(1), MemoryMedium()
    with store_on(m, clock, segment_size=32, retention=_TTL) as s:
        s.append_batch([(host(name), 1, 1.0) for name in "abc"])
        s.drop_series({"host": "c"}, "")
        for t in range(2, 10):
            clock.now = t
            s.append_batch([(host("a"), t, 1.0), (host("b"), t, 1.0)])
    return m.crash(), clock


def test_a_dropped_definition_leaves_the_catalog_once_its_drop_segment_is_gone() -> None:
    m, clock = MemoryMedium(), Clock(1)
    with store_on(m, clock, segment_size=32, retention=_TTL) as s:
        s.append_batch([(host("a"), 1, 1.0), (host("b"), 1, 1.0)])
        s.drop_series({"host": "a"}, "")
        drop = _drops(s)[0].lsn
        before = m.size(CATALOG)
        for t in range(2, 20):
            if log_of(s).segments()[0].start > drop:
                break
            # Kept while any retained segment may still hold a's records.
            assert medium_tools.generations(m) == [CATALOG]
            clock.now = t
            s.append(host("b"), t, 1.0)
        else:
            pytest.fail("retention never deleted the drop's segment")
        # In the same pass as the delete: a new generation, without a.
        [current] = medium_tools.generations(m)
        assert current != CATALOG
        assert list(_entries(m, current).values()) == [
            SeriesDefined(SeriesId(2), Labels.of(host("b")))
        ]
        assert m.size(current) < before
        header, *_ = m.open(current).recover()
        assert decode_catalog_header(header[1], header[2]) == CatalogHeader(LOG, 3)
        assert _hosts(s) == {"b": SeriesId(2)}
    with store_on(m.crash(), clock) as s:
        assert _hosts(s) == {"b": SeriesId(2)}


def test_ids_are_not_reused_after_the_highest_was_compacted_away() -> None:
    # 1..3 defined, 3 dropped and compacted away: no file holds ID 3 any
    # more but the generation's header, and a new series still gets 4.
    m, clock = _highest_compacted()
    [current] = medium_tools.generations(m)
    assert current != CATALOG
    # Definitions only: a drop left in the generation fails the comparison.
    entries = _entries(m, current).values()
    assert [e.series_id if isinstance(e, SeriesDefined) else e for e in entries] == [
        SeriesId(1),
        SeriesId(2),
    ]
    for log in (LogWriter, FullReplay):
        m, other = medium_tools.fork(m)
        with store_on(other, clock, segment_size=32, retention=_TTL, log=log) as s:
            assert _hosts(s) == {"a": SeriesId(1), "b": SeriesId(2)}
            s.append(host("c"), clock.now, 1.0)
            assert _hosts(s)["c"] == SeriesId(4)


def test_ids_are_not_reused_after_a_second_generation_without_the_highest() -> None:
    # c (ID 3) leaves in one generation, b in the next, whose entries no longer
    # say that 3 was given: its header takes it from the counter, not from them.
    m, clock = MemoryMedium(), Clock(1)
    with store_on(m, clock, segment_size=32, retention=_TTL) as s:
        s.append_batch([(host(name), 1, 1.0) for name in "abc"])
        for dropped, kept in (("c", "ab"), ("b", "a")):
            s.drop_series({"host": dropped}, "")
            before = medium_tools.generations(m)
            for t in range(clock.now + 1, clock.now + 20):
                clock.now = t
                s.append_batch([(host(name), t, 1.0) for name in kept])
                if medium_tools.generations(m) != before:
                    break
            else:
                pytest.fail(f"{dropped} never left the catalog")
    with store_on(m.crash(), clock, segment_size=32, retention=_TTL) as s:
        assert _hosts(s) == {"a": SeriesId(1)}
        s.append(host("d"), clock.now, 1.0)
        assert _hosts(s)["d"] == SeriesId(4)


def test_a_crash_while_writing_a_generation_keeps_the_previous_one() -> None:
    # The new generation's header, its base (b's definition), its end: a
    # crash at any of them leaves a generation without an end, which
    # recovery deletes, going on with the previous one as it was.
    for n in (1, 2, 3):
        for torn in (False, True):
            m, clock, _ = _aged_out_drop()
            before = medium_tools.files(m)[CATALOG]
            log = _log_only(m)
            m.fail_after(n, torn=torn)
            with pytest.raises(SimulatedCrash):
                log.compact_catalog(3)
            m = m.crash()
            assert len(medium_tools.generations(m)) == 2
            with store_on(m, clock) as s:
                assert _hosts(s) == {"b": SeriesId(2)}
            m = m.crash()
            assert medium_tools.generations(m) == [CATALOG]
            assert medium_tools.files(m)[CATALOG] == before


def test_a_crash_after_the_new_generation_and_before_the_old_delete_keeps_the_new_one() -> None:
    for torn in (False, True):  # the old file still there, or gone
        m, clock, _ = _aged_out_drop()
        log = _log_only(m)
        m.fail_after(4, torn=torn, deletes=True)  # header, base, end, then the delete
        with pytest.raises(SimulatedCrash):
            log.compact_catalog(3)
        m = m.crash()
        *old, new = medium_tools.generations(m)
        assert old == ([] if torn else [CATALOG])
        assert list(_entries(m, new).values()) == [SeriesDefined(SeriesId(2), Labels.of(host("b")))]
        with store_on(m, clock) as s:
            assert _hosts(s) == {"b": SeriesId(2)}
        assert medium_tools.generations(m.crash()) == [new]


def test_a_drop_that_left_the_catalog_leaves_it_once() -> None:
    m, _, _ = _aged_out_drop()
    log = _log_only(m)
    assert log.compact_catalog(3) is True
    after = medium_tools.files(m)
    assert log.compact_catalog(3) is False
    assert medium_tools.files(m) == after


def test_a_generation_whose_old_file_stays_is_the_catalog_from_its_end_on() -> None:
    # The old file's delete fails, an I/O error, and the process lives on: the
    # new header has promised the IDs below 7, so none may be handed out.
    for n in itertools.count(1):
        spy = medium_tools.PortSpy(_aged_out_drop()[0])
        log = _log_only(spy)
        assert log.next_series_id() == 3
        spy.fail_at(n)
        with pytest.raises(OSError, match="injected at") as failure:
            log.compact_catalog(7)
        if "delete" in str(failure.value):
            assert log.next_series_id() == 7
            return


def test_two_generations_by_one_writer_leave_the_second_alone() -> None:
    # Each deletes the one before it, and the next series ID only rises.
    m, _, _ = _aged_out_drop()
    log = LogWriter(m, 1)
    list(log.recover()[1])
    log.finish_recovery()
    log.audit([])

    def catalogs() -> list[str]:
        return [name for name in m.names() if name.endswith(".catalog")]

    end = log.segments()[-1].end
    assert log.compact_catalog(7) is True
    assert catalogs() == [catalog_name(end)]
    log.append(SeriesDropped((SeriesId(2),), DropReason.OPERATOR, "", 0))
    log.audit([])
    dropped_in = log.segments()[-1].start
    assert log.roll(empty_snapshot)
    while log.segments()[0].start <= dropped_in:
        delete_oldest(log)
        log.audit([])
    later = log.segments()[-1].end
    assert log.compact_catalog(4) is True
    assert catalogs() == [catalog_name(later)]
    assert log.next_series_id() == 7
    log.close()


def test_a_closed_log_compacts_no_catalog() -> None:
    # A closed log is refused every write, also when nothing can leave,
    # where an open one answers False.
    m, _, _ = _aged_out_drop()
    log = _log_only(m)
    assert log.compact_catalog(3) is True
    assert log.compact_catalog(3) is False
    before = medium_tools.files(m)
    log.close()
    with pytest.raises(RuntimeError, match="the log is closed"):
        log.compact_catalog(3)
    assert medium_tools.files(m) == before


def test_a_new_generation_forgets_what_left_the_catalog() -> None:
    # A log that drops series for years: what it knows of one goes with it.
    medium, _, drop = _aged_out_drop()
    reader = LogReader(medium, locked=True)
    for _ in reader.recover()[1]:
        pass
    catalog = CatalogWriter(medium, reader.take_over())
    first = min(int(n[4:-4]) for n in medium.names() if n.startswith("wal/"))
    held = {lsn for lsn in range(first) if lsn in catalog}
    assert drop in held
    # Only a segment that starts after the drop holds nothing of its series.
    assert not catalog.compact(drop, 1_000_000, 3)
    assert catalog.compact(first, 1_000_000, 3)
    left = held - {lsn for lsn in range(first) if lsn in catalog}
    assert drop in left
    assert len(left) == 2  # the drop, and the definition of its series
    catalog.close()


def test_compaction_refuses_a_next_series_id_already_handed_out_before_writing() -> None:
    # The header would promise IDs from 2 on, though the catalog holds
    # series 2: a generation recovery would refuse, so none is written.
    m, _, _ = _aged_out_drop()
    log = _log_only(m)
    before = medium_tools.files(m)
    with pytest.raises(ValueError, match="next series ID 2, yet series 2 exist"):
        log.compact_catalog(2)
    assert medium_tools.files(m) == before


def test_compaction_refuses_a_generation_at_the_current_one_s_lsn() -> None:
    # Named by the log's end, a second compaction with nothing written in
    # between would write its generation into the file it replaces. The
    # store never does (a roll comes between), so it is a bug, refused
    # before anything is written.
    # Reached by a catalog file renamed to the log's end: its aged-out drop
    # can leave, and the next generation would take the file's own name.
    m, _, _ = _aged_out_drop()
    log = _log_only(m)
    end = log.segments()[-1].end
    log.close()
    m.replace(catalog_name(end), m.content(CATALOG))
    m.delete(CATALOG)
    log = _log_only(m)
    before = medium_tools.files(m)
    with pytest.raises(RuntimeError, match="a generation at LSN"):
        log.compact_catalog(3)
    assert medium_tools.files(m) == before


def test_every_failure_around_catalog_compaction_recovers() -> None:
    # a and b defined in one record, a dropped, then b alone roll after roll
    # until retention deletes the drop's segment and the catalog is
    # compacted. After a crash at any write or delete: recovery succeeds,
    # one generation is left, a stays dropped once its drop is durable
    # anywhere, and a new series never gets an ID handed out before.
    clock = Clock()

    def scenario(m: MemoryMedium) -> None:
        clock.now = 1
        with store_on(m, clock, segment_size=32, retention=_TTL) as s:
            s.append_batch([(host("a"), 1, 1.0), (host("b"), 1, 1.0)])
            s.drop_series({"host": "a"}, "")
            for t in range(2, 10):
                clock.now = t
                s.append(host("b"), t, 1.0)

    def check(m: MemoryMedium) -> None:
        with store_on(m, Clock(clock.now)) as s:  # no retention: it compacts nothing itself
            [generation] = medium_tools.generations(m)
            records = [r.event for r in log_of(s).replay(0)]
            entries = _entries(m, generation).values()
            hosts = _hosts(s)
            s.append(host("z"), 99, 1.0)
            z = _hosts(s)["z"]
        defined = generation != CATALOG or any(isinstance(e, SeriesDefined) for e in entries)
        dropped = (
            generation != CATALOG
            or any(isinstance(e, SeriesDropped) for e in records)
            or any(isinstance(e, CatalogDrop) for e in entries)
        )
        assert z == (SeriesId(3) if defined else SeriesId(1))
        if dropped:
            assert "a" not in hosts
        elif defined:
            assert "a" in hosts

    whole = MemoryMedium()
    scenario(whole)
    assert medium_tools.generations(whole) != [CATALOG]  # it does compact
    assert for_each_failure(scenario, check, deletes=True) > 40


def test_restart_after_the_drop_segment_is_gone_but_before_compaction_keeps_the_series_dropped() -> (
    None
):
    # The catalog still holds a's definition and drop, and no segment
    # anything of a: a stays dropped, and the next roll compacts.
    m, clock, _ = _aged_out_drop()
    assert medium_tools.generations(m) == [CATALOG]
    for log in (LogWriter, FullReplay):
        m, other = medium_tools.fork(m)
        later = Clock(clock.now + 1)
        with store_on(other, later, segment_size=32, retention=_TTL, log=log) as s:
            assert _hosts(s) == {"b": SeriesId(2)}
            s.append(host("b"), later.now, 1.0)  # its roll compacts
            assert _hosts(s) == {"b": SeriesId(2)}
        [current] = medium_tools.generations(other)
        assert current != CATALOG
        kept = _entries(other, current).values()
        assert all(isinstance(e, SeriesDefined) for e in kept)  # no drop left either
        assert SeriesId(1) not in {e.series_id for e in kept if isinstance(e, SeriesDefined)}
        with store_on(other.crash(), later, log=log) as s:
            assert _hosts(s) == {"b": SeriesId(2)}


# --- refusals of a generation, the medium left as found ----------------------------------


def _generation(m: MemoryMedium) -> tuple[str, list[Any]]:
    """The medium's one generation and its records, to damage and put back."""
    [name] = medium_tools.generations(m)
    return name, m.content(name)


def test_catalog_files_without_a_complete_generation_are_refused() -> None:
    m, _ = _highest_compacted()
    name, records = _generation(m)
    end = next(i for i, r in enumerate(records) if r[1] == RecordType.CATALOG_END)
    _, rtype, payload = records[end]
    del records[end:]  # as a crash while writing it would leave it, with no older one
    m.replace(name, records)
    restart_tools.refuses(m, "no complete catalog generation", checks=[])
    m.replace(name, [(0, rtype, payload)])  # an end that ends nothing: damage, no crash's
    restart_tools.refuses(m, "^no complete catalog generation$", checks=[])


def test_a_catalog_end_counting_other_records_is_refused() -> None:
    m, _ = _highest_compacted()
    name, records = _generation(m)
    i, (lsn, rtype, payload) = next(
        (i, r) for i, r in enumerate(records) if r[1] == RecordType.CATALOG_END
    )
    count, digest = decode_catalog_end(rtype, payload)
    records[i] = (lsn, rtype, encode_catalog_end(count + 1, digest))
    m.replace(name, records)
    restart_tools.refuses(m, f"counts {count + 1} records, not {count}", checks=[])


def test_a_catalog_end_with_another_hash_is_refused() -> None:
    # A base record damaged but whole (its CRC taken after the damage): only
    # the end's hash tells.
    m, _ = _highest_compacted()
    name, records = _generation(m)
    lsn, rtype, payload = records[1]
    assert rtype == RecordType.DEFINITIONS
    records[1] = (lsn, rtype, payload.replace(b"cpu", b"mem"))
    m.replace(name, records)
    restart_tools.refuses(m, "does not hash to its end", checks=[])


def test_a_catalog_header_with_a_next_series_id_too_low_is_refused() -> None:
    m, _ = _highest_compacted()
    name, records = _generation(m)
    lsn, rtype, payload = records[0]
    header = decode_catalog_header(rtype, payload)
    assert header.next_series_id == 4
    records[0] = (lsn, rtype, encode_catalog_header(CatalogHeader(header.log_id, 2)))
    m.replace(name, records)
    restart_tools.refuses(m, "next series ID 2, yet holds series 2", checks=[])


def test_a_generation_of_another_log_is_refused() -> None:
    m, _ = _highest_compacted()
    name, records = _generation(m)
    lsn, rtype, payload = records[0]
    header = decode_catalog_header(rtype, payload)
    records[0] = (lsn, rtype, encode_catalog_header(CatalogHeader(bytes([7]) * 16, 4)))
    assert header.log_id == LOG
    m.replace(name, records)
    restart_tools.refuses(m, "belongs to another log", checks=[])


def test_a_definition_reusing_a_compacted_id_is_refused() -> None:
    # 3 is in no file but the header: the generation says no series defined
    # after it may get less than 4, and the log is held to that.
    m, _ = _highest_compacted()
    m = _written(
        m,
        [
            SeriesDefined(SeriesId(3), Labels.of(host("c"))),
            SampleAppended(SeriesId(3), Sample(10, 1.0)),
        ],
    )
    restart_tools.refuses(m, "series 3 defined at LSN .* below 4", checks=[])


def test_a_generation_s_base_holds_only_definitions_and_drops() -> None:
    # A second end, or a header, among the base or the appended records is
    # no record a generation has.
    for rtype in (RecordType.CATALOG_END, RecordType.CATALOG_HEADER):
        m, _ = _highest_compacted()
        [name] = medium_tools.generations(m)
        catalog = m.open(name)
        list(catalog.recover())
        catalog.append(rtype, b"x")
        restart_tools.refuses(m, "unknown catalog record type", checks=[])
