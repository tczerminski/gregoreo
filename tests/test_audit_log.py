"""The audit log: every domain fact but raw data, kept past retention (docs/adr/0031).

The rule in one line: whatever the WAL ages out, `audit()` still says what
was decided, dropped, configured, forced and delivered, with labels, never
bare IDs; and a crash between the WAL and the audit loses nothing and
repeats nothing.
"""

import dataclasses
import struct
import typing
from collections.abc import Callable, Iterable
from typing import Any

import pytest

from gregoreo.facts.domain import (
    CheckQuarantined,
    Delivered,
    DeliveryFailed,
    DeliveryRestored,
    DomainEvent,
    DropReason,
    ErrorValue,
    Labels,
    Projection,
    QuarantineCause,
    Recorded,
    ScrapersConfigApplied,
    ScrapingLeaderChanged,
    SeriesDropped,
    SeriesId,
    events,
)
from gregoreo.facts.domain.audit import (
    Audited,
    AuditEntry,
    CheckDefinedEntry,
    CheckQuarantinedEntry,
    CheckRemovedEntry,
    DecidingSample,
    DeliveredEntry,
    DeliveryFailedEntry,
    DeliveryRestoredEntry,
    DropCause,
    OperatorDropEntry,
    PhaseEntry,
    RetentionEntry,
    ScrapersConfigEntry,
    ScrapingLeaderEntry,
    SegmentCompactedEntry,
    TransitionEntry,
    TTLDropEntry,
)
from gregoreo.facts.domain.checks import (
    Alert,
    AlertChanged,
    AlertTransition,
    Cause,
    Check,
    CheckClosing,
    Samples,
    SeriesPhase,
    SeriesPhaseChanged,
)
from gregoreo.facts.domain.checks.base import STATE_CODE
from gregoreo.facts.domain.checks.definition import CheckDefined, CheckRemoved, canonical
from gregoreo.facts.domain.checks.phases import Window
from gregoreo.facts.domain.events import RetentionForced
from gregoreo.facts.domain.scraping import ScrapersConfig
from gregoreo.facts.infrastructure.audit_codec import (
    CHUNK,
    AuditKind,
    decode_body,
    decode_write,
    encode_audit_header,
    encode_audit_record,
    encode_body,
    encode_write,
    write_records,
)
from gregoreo.facts.infrastructure.audit_log import (
    AUDIT,
    AUDITED,
    DATA_EVENTS,
    encode_entry,
)
from gregoreo.facts.infrastructure.audit_scanner import AuditScanner
from gregoreo.facts.infrastructure.event_log import RecordType, encode_scraping_leader_changed
from gregoreo.facts.infrastructure.medium import TORN, MemoryMedium
from gregoreo.facts.infrastructure.wal import HEADER_SIZE, MAX_PAYLOAD_SIZE, WALCorrupted
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from gregoreo.ingest.infrastructure.log_writer import LogWriter, empty_snapshot
from tests import audit_entries as ae
from tests import restart_tools
from tests.audit_entries import delivered, delivery
from tests.bundle_bytes import entry_of, stored_of
from tests.check_facts import (
    AT,
    OTHER_SEMANTICS,
    UP,
    UP_07,
    UP_07_REPLACING,
    UP_DEFINED,
    UP_REMOVED_ENTRY,
)
from tests.definitions_kept import Kept
from tests.delivering import report_all
from tests.drawn_definitions import up_with
from tests.faults import for_each_failure
from tests.stores import append_reported, definitions, events_from, forget, log_of, whole_records
from tests.test_drop_series import host, store_on
from tests.test_event_log import FAILED, QUARANTINED, RESTORED
from tests.test_retention import Clock

CPU = {"__name__": "cpu"}
OK, FIRING = Alert.State.OK, Alert.State.FIRING


def _hot() -> Check:
    return Check("hot", CPU, 50.0)


def _of[T](store: TimeSeriesStore, kind: type[T]) -> list[T]:
    return [e for e in store.audit() if isinstance(e, kind)]


def _audit_records(m: MemoryMedium) -> list[Any]:
    return m.content(AUDIT)


# --- what goes in -----------------------------------------------------------------


def test_every_domain_event_type_is_audited_or_data(monkeypatch: pytest.MonkeyPatch) -> None:
    # A new event type in the union without an audit encoder fails here, so
    # it can't be skipped silently (docs/adr/0031). The union names Delivered
    # only for type checkers (events.py imports it under TYPE_CHECKING, to
    # avoid a cycle), so it is put in scope to evaluate the alias.
    monkeypatch.setattr(events, "Delivered", Delivered, raising=False)
    # So is a check's definition, whose module imports the checks (docs/adr/0085).
    from gregoreo.facts.domain.checks.definition import CheckDefined

    monkeypatch.setattr(events, "CheckDefined", CheckDefined, raising=False)
    monkeypatch.setattr(events, "CheckRemoved", CheckRemoved, raising=False)
    # A check's decisions are domain events too, recorded in their sample's
    # WAL record (docs/adr/0049): named here so that leaving them out of the
    # union, or out of AUDITED, fails. Put in scope as Delivered is, in case
    # the union names them only for type checkers.
    monkeypatch.setattr(events, "SeriesPhaseChanged", SeriesPhaseChanged, raising=False)
    monkeypatch.setattr(events, "AlertChanged", AlertChanged, raising=False)
    union = set(typing.get_args(DomainEvent.__value__))
    assert {SeriesPhaseChanged, AlertChanged} <= union
    assert {SeriesPhaseChanged, AlertChanged} <= set(AUDITED)
    assert not {SeriesPhaseChanged, AlertChanged} & DATA_EVENTS
    assert {CheckDefined, CheckRemoved} <= union
    assert {CheckDefined, CheckRemoved} <= set(AUDITED)
    members = union | {AlertTransition, CheckClosing}
    assert members <= set(AUDITED) | DATA_EVENTS
    assert set(AUDITED) | DATA_EVENTS == members
    assert not set(AUDITED) & DATA_EVENTS


def test_an_event_type_without_an_encoder_is_refused_not_skipped() -> None:
    class Escalated:
        pass

    with pytest.raises(TypeError, match="no audit encoder"):
        # Not a domain event: the refusal of a type with no encoder is under test.
        encode_entry(Audited(0, Escalated()))  # type: ignore[arg-type]


def test_a_trigger_and_resolve_are_audited_with_their_samples() -> None:
    with store_on(MemoryMedium(), Clock(1_000), [_hot()]) as s:
        fired = s.append(host("a"), 1, 99.0)
        resolved = s.append(host("a"), 2, 10.0)
        plain = s.append(host("a"), 3, 10.0)
        transitions = _of(s, TransitionEntry)
        lsns = {e.lsn for e in s.audit()}
    labels = Labels.of(host("a"))
    assert [
        (t.lsn, t.from_state, t.to_state, t.timestamp, t.cause, t.sample, t.drop)
        for t in transitions
    ] == [
        (fired, OK, FIRING, 1, Cause.SAMPLE, DecidingSample(labels, 99.0), None),
        (resolved, FIRING, OK, 2, Cause.SAMPLE, DecidingSample(labels, 10.0), None),
    ]
    assert {(t.check, t.group) for t in transitions} == {("hot", Labels(()))}
    assert plain not in lsns  # a plain sample is raw data


def test_a_drop_closing_is_audited_with_reason_and_note() -> None:
    clock = Clock(1_000)
    with store_on(MemoryMedium(), clock, [_hot()]) as s:
        s.append(host("a"), 1, 99.0)
        clock.now = 2_000
        s.drop_series({"host": "a"}, "decommissioned")
        drop, closing = [
            e for e in s.audit() if isinstance(e, OperatorDropEntry | TransitionEntry)
        ][1:]
    assert isinstance(drop, OperatorDropEntry)
    assert isinstance(closing, TransitionEntry)
    assert closing.lsn == drop.lsn
    assert (closing.from_state, closing.to_state, closing.cause) == (
        FIRING,
        OK,
        Cause.SERIES_DROPPED,
    )
    assert (closing.timestamp, closing.sample) == (2_000, None)
    assert closing.drop == DropCause(DropReason.OPERATOR, "decommissioned", Labels.of(host("a")))


def test_an_operator_drop_is_audited_with_every_series_labels() -> None:
    clock = Clock(1_000)
    with store_on(MemoryMedium(), clock) as s:
        s.append(host("a"), 1, 1.0)
        s.append(host("b"), 1, 1.0)
        s.append({"__name__": "mem"}, 1, 1.0)
        dropped = s.drop_series(CPU, "rack 7 is gone")
        [entry] = _of(s, OperatorDropEntry)
    assert entry == OperatorDropEntry(
        entry.lsn, 1_000, "rack 7 is gone", tuple(labels for _, labels in dropped)
    )
    assert entry.labels == (Labels.of(host("a")), Labels.of(host("b")))


def test_a_ttl_drop_is_audited_as_a_count_and_id_range() -> None:
    clock = Clock(1)
    m = MemoryMedium()
    with store_on(m, clock, segment_size=32, retention=Retention(ttl_ms=10)) as s:
        for name in ("a", "b", "c"):
            s.append(host(name), 1, 1.0)
        clock.now = 100
        s.append(host("d"), 100, 1.0)  # rolls; a, b and c are past the TTL
        [entry] = _of(s, TTLDropEntry)
        [record] = [r for r in log_of(s).replay(0) if isinstance(r.event, SeriesDropped)]
    assert entry == TTLDropEntry(record.lsn, 100, 3, SeriesId(1), SeriesId(3))


def test_a_ttl_drop_closing_names_its_series() -> None:
    # The TTL drop's own entry is a count and a range; its closings read on
    # their own all the same: each names the series whose drop closed it,
    # which no catalog may know any more once it has been compacted.
    clock = Clock(1)
    checks = [Check("hot", CPU, 50.0, independent_by=["host"])]
    with store_on(
        MemoryMedium(), clock, checks, segment_size=32, retention=Retention(ttl_ms=10)
    ) as s:
        for name in ("a", "b"):
            s.append(host(name), 1, 99.0)
        clock.now = 100
        s.append(host("c"), 100, 1.0)  # rolls; a and b are past the TTL
        [drop] = _of(s, TTLDropEntry)
        closings = [e for e in _of(s, TransitionEntry) if e.lsn == drop.lsn]
    assert [c.drop for c in closings] == [
        DropCause(DropReason.TTL, "", Labels.of(host(name))) for name in ("a", "b")
    ]


def test_check_defined_check_removed_retention_forced_and_delivered_are_audited() -> None:
    m, clock, receiver = MemoryMedium(), Clock(1_000), restart_tools.Receiver()
    with store_on(m, clock, [_hot()], receiver, segment_size=32) as s:
        s.append(host("a"), 1_000, 99.0)
        [first] = _of(s, CheckDefinedEntry)
        delivered = _of(s, DeliveredEntry)
    assert first.defined == CheckDefined.of(canonical(_hot()), 1_000)
    assert [d.delivered.deliveries[0].state for d in delivered if d.delivered.deliveries] == [
        FIRING
    ]
    limit = Retention(ttl_ms=10**9, max_disk_bytes=1)
    clock.now = 2_000
    with store_on(m.crash(), clock, [], receiver, segment_size=32, retention=limit) as s:
        s.append(host("a"), 1_001, 1.0)  # rolls: over the limit, a segment is forced out
        removed = _of(s, CheckRemovedEntry)
        definitions = _of(s, CheckDefinedEntry)
        forced = _of(s, RetentionEntry)
    # The removal is one entry, the fact's: it is not told a second time as its own closing.
    assert [(r.check, r.version, r.at) for r in removed] == [("hot", _hot().version, 2_000)]
    assert removed[0].lsn > first.lsn
    assert definitions == [first]
    # Every deletion audited: the limit of one byte forces out every closed
    # segment but the newest. (A restart rolls nothing, so its
    # removal waits in the active segment for the append's roll: no segment
    # of it alone, with no sample, for the TTL to take first.)
    assert [f.forced.reason for f in forced] == ["max_disk_bytes"] * 2


def test_a_definition_s_announcement_is_audited_without_a_sample() -> None:
    m, clock = MemoryMedium(), Clock(1_000)
    with store_on(m, clock) as s:
        s.append(host("a"), 1, 99.0)
    with store_on(m.crash(), clock, [_hot()]) as s:
        [definition] = _of(s, CheckDefinedEntry)
        [announced] = _of(s, TransitionEntry)
    assert announced.lsn == definition.lsn
    assert (announced.cause, announced.to_state, announced.sample, announced.drop) == (
        Cause.CHECK_DEFINED,
        FIRING,
        None,
        None,
    )


def test_a_store_without_decisions_writes_only_the_header() -> None:
    m = MemoryMedium()
    with store_on(m, Clock(1_000), segment_size=32) as s:
        for t in range(1, 5):
            s.append(host("a"), t, 1.0)
        assert list(s.audit()) == []
    [(_, rtype, _)] = _audit_records(m)
    assert rtype == RecordType.AUDIT_HEADER


def test_the_audit_is_not_counted_against_the_disk_limit() -> None:
    # It is never deleted, so counting it would make a limit that retention
    # can only meet by deleting segments ever faster (docs/adr/0031).
    m = MemoryMedium()
    with store_on(m, Clock(1_000), [_hot()]) as s:
        for t in range(1, 5):
            s.append(host("a"), t, 99.0 if t % 2 else 1.0)
        size = log_of(s).size()
    assert size == sum(m.size(n) for n in m.names() if n != AUDIT)


# --- it outlives the log ----------------------------------------------------------


def test_the_audit_outlives_the_segments_and_the_catalog_entries() -> None:
    clock = Clock(1_000)
    m = MemoryMedium()
    retention = Retention(ttl_ms=100)
    with store_on(m, clock, [_hot()], segment_size=32, retention=retention) as s:
        s.append(host("a"), 1_000, 99.0)
        s.drop_series({"host": "a"}, "decommissioned")
        for t in range(1_001, 1_010):
            s.append(host("b"), t, 1.0)
        clock.now = 1_500
        for t in range(1_500, 1_505):
            s.append(host("b"), t, 1.0)
        # The drop's segment is gone, and with it the definition of a.
        assert not [
            r
            for r in log_of(s).replay(0)
            if isinstance(r.event, SeriesDropped) and r.event.reason is DropReason.OPERATOR
        ]
        assert [d.labels for d in definitions(s)] == [Labels.of(host("b"))]
        audit = list(s.audit())
    with store_on(m.crash(), clock, [_hot()], segment_size=32, retention=retention) as s:
        assert list(s.audit()) == audit
    a = Labels.of(host("a"))
    [fired, closed] = [e for e in audit if isinstance(e, TransitionEntry)]
    assert fired.sample == DecidingSample(a, 99.0)
    assert closed.drop == DropCause(DropReason.OPERATOR, "decommissioned", a)
    [drop] = [e for e in audit if isinstance(e, OperatorDropEntry)]
    assert drop.labels == (a,)


# --- crashes ------------------------------------------------------------------------

_CONFIGS: dict[str, Callable[[], list[Check]]] = {
    "both": lambda: [_hot(), Check("flap", CPU, 50.0, debounce=Samples(2))],
    "hot": lambda: [_hot()],
}


_LONG_NOTE = "n" * (MAX_PAYLOAD_SIZE - 30)


def _scenario(m: MemoryMedium) -> None:
    """Decisions, a drop, a config change, deliveries (one failing), rolls,
    TTL deletes and a TTL drop, over two starts."""
    clock = Clock(1_000)
    retention = Retention(ttl_ms=50)
    receiver = restart_tools.Receiver(fail_on=(2,))
    with store_on(
        m, clock, _CONFIGS["both"](), receiver, segment_size=200, retention=retention
    ) as s:
        s.append_batch([(host("a"), 1_000, 99.0), (host("b"), 1_000, 99.0)])
        s.append_batch([(host("a"), 1_001, 99.0), (host("b"), 1_001, 10.0)])
        # A note that makes the drop's audit write span records, so the sweep
        # also tears an audit write mid-way (docs/adr/0031).
        s.drop_series({"host": "a"}, _LONG_NOTE)
    with store_on(
        m, clock, _CONFIGS["hot"](), receiver, segment_size=200, retention=retention
    ) as s:
        s.append_batch([(host("b"), 1_002, 99.0), (host("c"), 1_002, 10.0)])
        clock.now = 1_100  # b and c fall past the TTL: the next roll drops them
        for t in range(1_100, 1_110):
            s.append_batch([(host("d"), t, 99.0 if t % 2 else 10.0)])


def _uncrashed() -> list[Any]:
    m = MemoryMedium()
    _scenario(m)
    m = m.crash()
    with store_on(m, Clock(1_000), _config_in_force(m)(), restart_tools.down()) as s:
        return list(s.audit())


def _config_in_force(m: MemoryMedium) -> Callable[[], list[Check]]:
    """The checks in force at the log's end, so a restart writes no fact of any. Each fact is
    a record of its own, so a crash leaves any of them without the next."""
    held = {entry.event.identity for entry in Kept.of(m).in_force.values()}
    return lambda: [c for c in _CONFIGS["both"]() if c.identity in held]


def _wal_end(m: MemoryMedium) -> int:
    log = LogWriter(m, 200)
    try:
        list(log.recover()[1])
        log.finish_recovery()
        return log.segments()[-1].end
    finally:
        log.close()


def test_a_crash_between_the_wal_and_the_audit_is_caught_up_once() -> None:
    every = _uncrashed()
    assert {type(e) for e in every} >= {
        TransitionEntry,
        CheckRemovedEntry,
        CheckDefinedEntry,
        OperatorDropEntry,
        TTLDropEntry,
        DeliveredEntry,
    }

    def check(m: MemoryMedium) -> None:
        # What the WAL kept of the run, the audit holds exactly once: the
        # uncrashed run's entries up to the log's end, no more, no fewer.
        # What the restart itself writes comes after it, and is exactly the
        # facts it wrote to its WAL past the end: at most one, delivery's
        # transition. A DeliveryFailed if the crash took back the run's own
        # (its receiver is down, something is owed); a DeliveryRestored if
        # the crash took back the run's Restored and nothing is owed.
        config, end = _config_in_force(m), _wal_end(m)
        with store_on(m, Clock(1_000), config(), restart_tools.down()) as s:
            audit = list(s.audit())
            written = list(events_from(log_of(s), end))
        assert [e for e in audit if e.lsn < end] == [e for e in every if e.lsn < end]
        tail = [e for e in audit if e.lsn >= end]
        assert len(tail) <= 1
        assert tail == [
            (
                DeliveryFailedEntry(r.lsn, r.event)
                if isinstance(r.event, DeliveryFailed)
                else DeliveryRestoredEntry(r.lsn, r.event)
            )
            for r in written
            if isinstance(r.event, (DeliveryFailed, DeliveryRestored))
        ]
        assert all(isinstance(r.event, (DeliveryFailed, DeliveryRestored)) for r in written)

    assert for_each_failure(_scenario, check, deletes=True) > 50


def _owed_closing(m: MemoryMedium) -> None:
    """A drop's closing still owed (the receiver is down) when retention
    deletes the drop's segment, and nothing audited after the drop.

    Down from the start, so delivery's problem opens at the FIRING's turn,
    before the drop: had it opened at the drop's turn, its DeliveryFailed
    would be audited after the drop, and the audit would not end at it."""
    clock, receiver = Clock(1), restart_tools.Receiver()
    receiver.down = True
    with store_on(m, clock, [_hot()], receiver, segment_size=64, retention=_SHORT) as s:
        s.append(host("a"), 1, 99.0)  # FIRING, owed: DeliveryFailed
        s.append(host("b"), 1, 10.0)
        s.drop_series({"host": "a"}, "decommissioned")  # its closing owed too
        for t in range(2, 40):
            clock.now = t
            s.append(host("b"), t, 10.0)


_SHORT = Retention(ttl_ms=5)


def _restart_owed(m: MemoryMedium) -> list[Any]:
    with store_on(
        m, Clock(40), [_hot()], restart_tools.down(), segment_size=64, retention=_SHORT
    ) as s:
        return list(s.audit())


def test_a_drop_closing_owed_past_its_segment_restarts() -> None:
    # Found in review: the audit's last SOURCE_LSN was the drop's, the
    # snapshot still owed its closing, and the catch-up took entries at
    # that LSN too: the closing, whose drop had gone with its segment, so
    # it couldn't be encoded and no start succeeded again.
    #
    # Every deletion is now a fact, audited before its segment goes, so the
    # deletion that takes the drop's segment is audited after the drop: the
    # audit can no longer end at the drop once its segment is gone. The
    # restart is still held to the rest: it starts, and starts again alike.
    m = MemoryMedium()
    _owed_closing(m)
    m = m.crash()
    end = _wal_end(m)
    first = _restart_owed(m)
    drop = next(e for e in first if isinstance(e, OperatorDropEntry))
    # Nothing audited after it but the deletions' facts. The restart writes
    # no DeliveryFailed of its own though its receiver is down: the old
    # one's segment is gone, but the snapshot's problems say delivery's
    # problem is open.
    after = [e for e in first if drop.lsn < e.lsn < end]
    assert after
    assert all(isinstance(e, RetentionEntry) for e in after)
    assert {e.forced.reason for e in after} == {"ttl"}
    # The restart's own writes: only deletions, the TTL's (its delivery
    # rolls the segment the facts filled, and retention runs at the roll).
    assert all(isinstance(e, RetentionEntry) for e in first if e.lsn >= end)
    assert not [
        n for n in LogWriter(m, 64).recover()[1] if isinstance(n.event, SeriesDropped)
    ]  # its segment is gone
    assert _restart_owed(m.crash()) == first


def test_a_crash_with_a_drop_closing_owed_is_caught_up_once() -> None:
    m = MemoryMedium()
    _owed_closing(m)
    every = _restart_owed(m.crash())

    def check(m: MemoryMedium) -> None:
        # What the WAL kept, the audit holds exactly once; what the restart
        # itself writes (a config the crash took back) comes after it.
        end = _wal_end(m)
        caught_up = [e for e in _restart_owed(m) if e.lsn < end]
        assert caught_up == [e for e in every if e.lsn < end]

    assert for_each_failure(_owed_closing, check, deletes=True) > 50


def _audited_as_found(m: MemoryMedium) -> list[Any]:
    """The audit's whole writes on a medium as a crash left it, read without a
    start: what a reader of audit.log alone (the audit dashboard) sees."""
    if AUDIT not in m.names():
        return []
    records = m.open(AUDIT).recover(cut=False)
    next(records, None)  # the header
    scanner = AuditScanner()
    return [e for lsn, rtype, payload in records for e in scanner.feed(lsn, rtype, payload)]


def test_every_segment_retention_deleted_is_in_the_audit_at_every_crash() -> None:
    # Retention writes its fact, audits it, then deletes the file
    # (the retention pass of TimeSeriesStore.roll_and_retain). At every crash point, before any start
    # could catch the audit up: every segment gone from the medium is
    # explained by a RetentionEntry already in audit.log, so the audit,
    # read alone, never holds less than the medium lost. A delete before
    # the audit would leave a crash with the file gone and the audit silent
    # until the next start.
    def check(m: MemoryMedium) -> None:
        starts = sorted(int(n[4:-4]) for n in m.names() if n.startswith("wal/"))
        if not starts:
            return
        covered = 0
        for forced in sorted(
            (e.forced for e in _audited_as_found(m) if isinstance(e, RetentionEntry)),
            key=lambda f: f.start,
        ):
            assert forced.start == covered, (forced, covered)
            covered = forced.end
        assert covered >= starts[0], f"segments below {starts[0]} gone, audited to {covered}"

    assert for_each_failure(_owed_closing, check, deletes=True) > 50


def test_a_crash_creating_the_log_leaves_one_audit_header() -> None:
    def check(m: MemoryMedium) -> None:
        with store_on(m, Clock(0)) as s:
            assert list(s.audit()) == []
        [(_, rtype, _)] = _audit_records(m)
        assert rtype == RecordType.AUDIT_HEADER

    assert for_each_failure(lambda m: store_on(m, Clock(0)).close(), check) > 2


def _fragmented(checks: Iterable[Projection] | None = None) -> tuple[MemoryMedium, list[Any]]:
    """A drop whose note makes its audit write span records (docs/adr/0031)."""
    m, clock = MemoryMedium(), Clock(1_000)
    with store_on(m, clock, [_hot()] if checks is None else checks, restart_tools.down()) as s:
        s.append(host("a"), 1, 99.0)
        s.drop_series({"host": "a"}, _LONG_NOTE)
        return m, list(s.audit())


def test_a_write_too_big_for_a_record_spans_several_and_reads_whole() -> None:
    m, audit = _fragmented()
    closing = audit[-1]
    assert isinstance(closing, TransitionEntry)
    assert closing.drop is not None
    assert closing.drop.note == _LONG_NOTE
    # The header, the definition's write, the trigger's, its report's
    # (the receiver is down: DeliveryFailed), then the drop's write: the
    # drop, its series' phase closing (out of FIRING, docs/adr/0049) and its
    # alert's closing, each with the note, in four records.
    assert len(_audit_records(m)) == 1 + 1 + 1 + 1 + 4


def test_an_unfinished_write_at_the_tail_is_cut_then_derived_again() -> None:
    m, audit = _fragmented()
    m = m.crash()
    *_, last = _audit_records(m)
    entries = m.content(AUDIT)
    entries.remove(last)  # the crash came before the write's last record
    m.replace(AUDIT, entries)
    with store_on(m, Clock(1_000), [_hot()], restart_tools.down()) as s:
        assert list(s.audit()) == audit
    assert _audit_records(m)[-1] == last


def test_an_unfinished_write_whose_check_is_gone_is_cut_and_the_next_start_succeeds() -> None:
    # The exact sequence: a crash in the middle of the drop's audit
    # write; a restart with a config that lacks the check, so its closing
    # can't be derived again; then a second restart. The torn write is cut
    # like a torn tail, the drop itself is derived again, and the file stays
    # well-formed: every write whole, which the second start checks.
    m, audit = _fragmented()
    m = m.crash()
    m.replace(AUDIT, m.content(AUDIT)[:-1])
    with store_on(m, Clock(1_000), [], restart_tools.down()) as s:
        first = list(s.audit())
    m = m.crash()
    with store_on(m, Clock(1_000), [], restart_tools.down()) as s:
        assert list(s.audit()) == first
    drop = next(e for e in audit if isinstance(e, OperatorDropEntry))
    assert drop in first
    assert not [e for e in first if isinstance(e, TransitionEntry) and e.lsn == drop.lsn]
    removed = [e for e in first if isinstance(e, CheckRemovedEntry)]
    assert [(r.check, r.lsn > drop.lsn) for r in removed] == [("hot", True)]
    *_, (_, _, payload) = _audit_records(m)
    assert payload[0] == 0  # the last record ends its write


def test_records_of_one_write_are_cut_at_the_chunk_size() -> None:
    closing = TransitionEntry(
        7,
        "hot",
        "v",
        Labels(()),
        FIRING,
        OK,
        1,
        Cause.SERIES_DROPPED,
        None,
        DropCause(DropReason.OPERATOR, "x" * 0xFFFF, Labels(())),
    )
    entries: list[AuditEntry] = [CheckRemovedEntry(5, "c", "v", 1), closing]
    stream = encode_write(entries)
    records = write_records(entries)
    assert [len(r) for r in records[:-1]] == [MAX_PAYLOAD_SIZE] * (len(records) - 1)
    assert [r[0] for r in records] == [1] * (len(records) - 1) + [0]
    assert b"".join(r[1:] for r in records) == stream
    assert decode_write(stream) == entries


def test_a_write_deciding_many_alerts_adds_one_audit_record() -> None:
    # Group commit (docs/adr/0013): one store write, one audit record,
    # one sync, however many decisions it made; the same for a
    # report, a drop and a retention pass.
    per_host = Check("hot", CPU, 50.0, independent_by=["host"])
    clock = Clock(1_000)
    m = MemoryMedium()
    retention = Retention(ttl_ms=100)
    hosts = [host(f"h{i:02d}") for i in range(50)]
    with store_on(
        m, clock, [per_host], restart_tools.down(), segment_size=1 << 20, retention=retention
    ) as s:
        before = len(_audit_records(m))
        s.append_batch([(h, 1_000, 99.0) for h in hosts])
        # The write's, then the report's: a report is a write of its own, and
        # the receiver being down, it writes a DeliveryFailed.
        assert len(_audit_records(m)) == before + 2
        assert len(_of(s, TransitionEntry)) == 50
        before = len(_audit_records(m))
        s.drop_series(CPU, "all of them")  # 50 closings
        assert len(_audit_records(m)) == before + 1
    m = m.crash()
    before = len(_audit_records(m))
    receiver = restart_tools.Receiver()
    with store_on(m, clock, [per_host], receiver, segment_size=1 << 20):
        pass  # the 100 owed decisions are reported at once
    assert len(receiver.sent) == 100
    [(_, _, payload)] = _audit_records(m)[before:]
    # The report and the fact it ends in, delivery working again: one write.
    [told, restored] = decode_write(payload[1:])
    assert isinstance(told, DeliveredEntry)
    assert len(told.delivered.deliveries) == 100
    assert isinstance(restored, DeliveryRestoredEntry)
    assert restored.lsn > told.lsn


def test_a_retention_pass_is_one_audit_write() -> None:
    clock = Clock(1)
    m = MemoryMedium()
    checks = [Check("hot", CPU, 50.0, independent_by=["host"])]
    with store_on(
        m, clock, checks, restart_tools.down(), segment_size=32, retention=Retention(ttl_ms=10)
    ) as s:
        for name in ("a", "b", "c"):
            s.append(host(name), 1, 99.0)
        clock.now = 100
        before = len(_audit_records(m))
        deleted = len(_of(s, RetentionEntry))
        s.append(host("d"), 100, 1.0)  # rolls: a TTL drop closing three alerts
        # The batch decided nothing; each segment the TTL deleted is a fact
        # audited before its delete, one write each; then the drop and its
        # three closings, one write.
        deleted = len(_of(s, RetentionEntry)) - deleted
        assert deleted > 0
        assert len(_audit_records(m)) == before + deleted + 1
        [drop] = _of(s, TTLDropEntry)
        closings = [e for e in _of(s, TransitionEntry) if e.lsn == drop.lsn]
    assert len(closings) == 3


# --- the guard: never behind across a roll -----------------------------------------


def test_a_segment_the_audit_has_not_reached_is_not_deleted() -> None:
    m = MemoryMedium()
    log = LogWriter(m, 32, new_log_id=lambda: restart_tools.LOG_A)
    list(log.recover()[1])
    log.finish_recovery()
    log.audit([])
    for t in (1, 2):
        list(log.append_encoded([log.encode([*_defined(t), *_sampled(t)])]))
        log.roll(empty_snapshot)
    first = log.segments()[0].start
    forget(log, first)  # its fact durable, as retention writes it
    with pytest.raises(RuntimeError, match="audit"):
        log.delete_segment(first)
    log.audit([])  # nothing to audit in those writes: the audit has reached them
    log.delete_segment(first)
    log.close()


def _defined(t: int) -> list[Any]:
    from gregoreo.facts.domain import SeriesDefined

    return [SeriesDefined(SeriesId(t), Labels.of(host(str(t))))]


def _sampled(t: int) -> list[Any]:
    from gregoreo.facts.domain import Sample, SampleAppended

    return [SampleAppended(SeriesId(t), Sample(t, 1.0))]


# --- recovery refusals: each leaves the medium as it was -------------------------


def _audited_medium() -> MemoryMedium:
    """A log of LOG_A with a decision, a drop and its closing in the audit, the
    drop's write last (nothing is delivered)."""
    m = MemoryMedium()
    with restart_tools.open_restarted_store(m, [_hot()], restart_tools.down()) as s:
        s.append(host("a"), 1, 99.0)
        s.drop_series({"host": "a"}, "gone")
    return m.crash()


def _append_audit(m: MemoryMedium, *payloads: bytes, rtype: int = RecordType.AUDIT) -> None:
    f = m.open(AUDIT)
    list(f.recover())
    for payload in payloads:
        f.append(rtype, payload)


def _last_entry(
    m: MemoryMedium,
) -> AuditEntry:
    """The last entry of the audit's last write."""
    return decode_write(_audit_records(m)[-1][2][1:])[-1]


def test_an_audit_header_of_another_log_is_refused() -> None:
    m = _audited_medium()
    entries = m.content(AUDIT)
    entries[0] = (0, RecordType.AUDIT_HEADER, encode_audit_header(restart_tools.LOG_B))
    m.replace(AUDIT, entries)
    restart_tools.refuses(m, "audit log belongs to another log", checks=[_hot()])


def test_an_audit_not_beginning_with_its_header_is_refused() -> None:
    m = _audited_medium()
    lsn, _, payload = whole_records(m, AUDIT)[0]
    m.replace(AUDIT, [(lsn, RecordType.AUDIT, payload), *m.content(AUDIT)[1:]])
    restart_tools.refuses(m, "audit log does not begin with a header", checks=[_hot()])


def test_a_bad_audit_header_is_refused() -> None:
    m = _audited_medium()
    m.replace(AUDIT, [(0, RecordType.AUDIT_HEADER, b"short"), *m.content(AUDIT)[1:]])
    restart_tools.refuses(m, "bad audit header", checks=[_hot()])


def test_a_record_of_another_type_in_the_audit_is_refused() -> None:
    m = _audited_medium()
    _append_audit(m, b"x", rtype=RecordType.EVENTS)
    restart_tools.refuses(m, "record of type", checks=[_hot()])


def test_source_lsns_going_back_are_refused() -> None:
    m = _audited_medium()
    entry = CheckRemovedEntry(1, "hot", "v", 1)
    _append_audit(m, *write_records([entry]))
    restart_tools.refuses(m, "out of order", checks=[_hot()])


def test_a_second_fact_at_one_lsn_is_refused() -> None:
    m = _audited_medium()
    source = _last_entry(m).lsn  # the drop's closing
    forced = RetentionEntry(source, _forced())
    _append_audit(m, *write_records([forced]))
    restart_tools.refuses(m, "out of order", checks=[_hot()])


def _forced() -> RetentionForced:
    from gregoreo.facts.domain import RetentionForced

    return RetentionForced(0, 1, "max_disk_bytes", 0)


def test_a_repeated_decision_is_refused() -> None:
    m = _audited_medium()
    _, _, payload = _audit_records(m)[-1]
    _append_audit(m, payload)  # the drop's write, again
    restart_tools.refuses(m, "out of order", checks=[_hot()])


@pytest.mark.parametrize(
    "decision",
    [
        TransitionEntry(
            0, "hot", "v", Labels(()), OK, FIRING, 1, Cause.CHECK_DEFINED, None, None
        ),  # an announcement, no definition
        TransitionEntry(
            0,
            "hot",
            "v",
            Labels(()),
            FIRING,
            OK,
            1,
            Cause.SERIES_DROPPED,
            None,
            DropCause(DropReason.TTL, "", Labels(())),
        ),  # a drop's closing, no drop
    ],
)
def test_a_decision_without_the_fact_that_caused_it_is_refused(decision: TransitionEntry) -> None:
    # A removal alone at its LSN is no such decision: it is the fact itself
    # (tests/test_audit_contradicts.py).
    m = _audited_medium()
    end = _wal_end_of_snap(m)
    _append_audit(m, *write_records([dataclasses.replace(decision, lsn=end - 1)]))
    restart_tools.refuses(m, "without the record that caused it", checks=[_hot()])


@pytest.mark.parametrize(
    "fact",
    [
        RetentionEntry(0, _forced()),
        OperatorDropEntry(0, 1, "a note", (Labels(()),)),
    ],
)
def test_a_removal_after_a_fact_that_removes_no_check_is_refused(
    fact: RetentionEntry | OperatorDropEntry,
) -> None:
    # One LSN is one fact: a removal beside another is a decision, and neither of these makes it.
    m = _audited_medium()
    lsn = _wal_end_of_snap(m) - 1
    removal = CheckRemovedEntry(lsn, "hot", "v", 1)
    _append_audit(m, *write_records([dataclasses.replace(fact, lsn=lsn), removal]))
    restart_tools.refuses(m, "without the record that caused it", checks=[_hot()])


def test_a_drop_closing_whose_reason_is_not_its_drop_s_is_refused() -> None:
    m = _audited_medium()
    source = _last_entry(m).lsn
    closing = TransitionEntry(
        source,
        "zzz",
        "v",
        Labels(()),
        FIRING,
        OK,
        1,
        Cause.SERIES_DROPPED,
        None,
        DropCause(DropReason.OPERATOR, "another note", Labels(())),
    )
    _append_audit(m, *write_records([closing]))
    restart_tools.refuses(m, "without the record that caused it", checks=[_hot()])


def _wal_end_of_snap(m: MemoryMedium) -> int:
    """The end of the newest segment's last record, read without recovering."""
    newest = max(n for n in m.names() if n.startswith("wal/"))
    lsn, _, payload = whole_records(m, newest)[-1]
    return lsn + HEADER_SIZE + len(payload)


def test_an_audit_leading_the_wal_is_refused() -> None:
    m = _audited_medium()
    end = _wal_end_of_snap(m)
    _append_audit(m, *write_records([RetentionEntry(end, _forced())]))
    restart_tools.refuses(m, "audit leads the log", checks=[_hot()])


def test_an_unknown_audit_kind_is_refused() -> None:
    m = _audited_medium()
    _append_audit(
        m, encode_audit_record(more=False, chunk=struct.pack("<QBI", 10**6, 0x7F, 1) + b"x")
    )
    restart_tools.refuses(m, "unknown audit kind", checks=[_hot()])


def test_a_damaged_audit_body_is_refused() -> None:
    m = _audited_medium()
    entry = struct.pack("<QBI", 10**6, AuditKind.CHECK_REMOVED, 1) + b"\x05"
    _append_audit(m, encode_audit_record(more=False, chunk=entry))
    restart_tools.refuses(m, "truncated", checks=[_hot()])


def test_a_truncated_audit_record_is_refused() -> None:
    m = _audited_medium()
    _append_audit(m, encode_audit_record(more=False, chunk=b"\x01\x02"))
    restart_tools.refuses(m, "truncated audit entry", checks=[_hot()])


def test_an_entry_longer_than_its_write_is_refused() -> None:
    m = _audited_medium()
    entry = struct.pack("<QBI", 10**6, AuditKind.CHECK_REMOVED, 5) + b"\x05"
    _append_audit(m, encode_audit_record(more=False, chunk=entry))
    restart_tools.refuses(m, "truncated audit entry", checks=[_hot()])


def test_an_audit_record_with_a_bad_flag_is_refused() -> None:
    m = _audited_medium()
    _append_audit(m, b"\x02" + bytes(20))
    restart_tools.refuses(m, "bad audit record flag", checks=[_hot()])


def test_an_entry_cut_where_the_encoder_never_cuts_is_refused() -> None:
    m = _audited_medium()
    end = _wal_end_of_snap(m)
    first, rest = write_records([_big_closing(end - 1)])
    _append_audit(m, first[:-1], rest)
    restart_tools.refuses(m, "cut where the encoder never cuts", checks=[_hot()])


def test_an_empty_audit_fragment_is_refused() -> None:
    m = _audited_medium()
    _append_audit(m, b"")
    restart_tools.refuses(m, "empty audit record", checks=[_hot()])


def _big_closing(lsn: int) -> TransitionEntry:
    return TransitionEntry(
        lsn,
        "hot",
        "v",
        Labels(()),
        FIRING,
        OK,
        1,
        Cause.SERIES_DROPPED,
        None,
        DropCause(DropReason.OPERATOR, "x" * CHUNK, Labels(())),
    )


def test_segments_without_an_audit_log_are_refused() -> None:
    m = _audited_medium()
    m.delete(AUDIT)
    restart_tools.refuses(m, "segments without an audit log", checks=[_hot()])


def test_an_audit_log_without_its_header_beside_segments_is_refused() -> None:
    m = _audited_medium()
    m.replace(AUDIT, [])
    restart_tools.refuses(m, "audit log without its header", checks=[_hot()])


def test_an_audit_log_without_a_catalog_is_refused() -> None:
    m = MemoryMedium()
    _append_audit(m, encode_audit_header(restart_tools.LOG_A), rtype=RecordType.AUDIT_HEADER)
    restart_tools.refuses(m, "audit log without a catalog", checks=[])


def _without_segments(m: MemoryMedium) -> MemoryMedium:
    for name in m.names():
        if name.startswith("wal/"):
            m.delete(name)
    return m


def _configured() -> MemoryMedium:
    """A log of one segment, no samples: the audit holds the config only."""
    m = MemoryMedium()
    with restart_tools.open_restarted_store(m, [_hot()], restart_tools.down()):
        pass
    return m.crash()


def test_an_audit_with_entries_but_no_segments_is_refused() -> None:
    # Found in review: the log was created again (segment 0, the audit's
    # cut) before replay found the audit leading it.
    m = _without_segments(_configured())
    restart_tools.refuses(m, "an audit log with entries but no segments", checks=[_hot()])


def test_an_audit_with_entries_beside_a_segment_never_begun_is_refused() -> None:
    # A crash creating the log leaves segment 0 without its snapshot, and
    # nothing yet in the audit: with entries there it is damage, refused
    # before the segment is deleted to be created again.
    m = _configured()
    first, *rest = sorted(n for n in m.names() if n.startswith("wal/"))
    for name in rest:
        m.delete(name)
    m.replace(first, m.content(first)[:1])  # the header only
    restart_tools.refuses(m, "an audit log with entries but no segments", checks=[_hot()])


def test_an_unfinished_audit_write_but_no_segments_is_refused() -> None:
    m = MemoryMedium()
    with restart_tools.open_restarted_store(m, [], restart_tools.down()):
        pass
    m = _without_segments(m.crash())
    _append_audit(m, encode_audit_record(more=True, chunk=bytes(CHUNK)))
    restart_tools.refuses(m, "an audit log with entries but no segments", checks=[])


def test_an_audit_beside_a_catalog_never_finished_is_refused() -> None:
    # The audit is created after the first generation's end is durable, so
    # with it there an unfinished one is damage, refused before the
    # generation is deleted as a crash creating the log would be.
    m = MemoryMedium()
    with restart_tools.open_restarted_store(m, [], restart_tools.down()):
        pass
    m = _without_segments(m.crash())
    [name] = [n for n in m.names() if n.endswith(".catalog")]
    m.replace(name, m.content(name)[:1])  # the header only, no CATALOG_END
    restart_tools.refuses(m, "no complete catalog generation", checks=[])


def test_a_refused_log_keeps_its_torn_audit_tail() -> None:
    m = _audited_medium()
    m.tear(AUDIT)
    entries = m.content(AUDIT)
    assert entries[-1] is TORN
    m.replace(AUDIT, entries[1:])  # and a damage that refuses it
    restart_tools.refuses(m, "audit log does not begin with a header", checks=[_hot()])


def test_a_torn_audit_tail_is_cut_and_caught_up() -> None:
    # One segment: a crash that tears the drop's audit write leaves no roll
    # after it (a roll comes after its write's audit), so no snapshot lies
    # past the drop, and the start derives every entry of the write again:
    # the drop, its series' phase closing and its alert's closing. With a
    # roll after the drop, the drop's phase closing would be the snapshot's
    # to know, and no crash leaves that state.
    m = MemoryMedium()
    with restart_tools.open_restarted_store(
        m, [_hot()], restart_tools.down(), segment_size=1 << 20
    ) as s:
        s.append(host("a"), 1, 99.0)
        s.drop_series({"host": "a"}, "gone")
        audit = list(s.audit())
    m = m.crash()
    *_, last = _audit_records(m)
    m.replace(AUDIT, [*m.content(AUDIT)[:-1], TORN])  # the last entry's write was torn
    with restart_tools.open_restarted_store(
        m, [_hot()], restart_tools.down(), segment_size=1 << 20
    ) as s:
        assert list(s.audit()) == audit
    assert _audit_records(m)[-1] == last


# --- the readable form ------------------------------------------------------------


def test_entries_refuse_what_the_store_never_decides() -> None:
    labels = Labels(())
    with pytest.raises(ValueError, match="an alert goes from OK to FIRING or back"):
        TransitionEntry(0, "c", "v", labels, OK, OK, 1, Cause.SAMPLE, None, None)
    with pytest.raises(
        ValueError, match="a sample is there exactly when a sample decided"
    ):  # a sample's decision without the sample
        TransitionEntry(0, "c", "v", labels, OK, FIRING, 1, Cause.SAMPLE, None, None)
    with pytest.raises(
        ValueError, match="a dropped series closes an alert, it can't open one"
    ):  # a drop opening an alert
        TransitionEntry(
            0,
            "c",
            "v",
            labels,
            OK,
            FIRING,
            1,
            Cause.SERIES_DROPPED,
            None,
            DropCause(DropReason.TTL, "", Labels(())),
        )
    with pytest.raises(ValueError, match="a NaN sample decides nothing"):  # a NaN decides nothing
        TransitionEntry(
            0,
            "c",
            "v",
            labels,
            OK,
            FIRING,
            1,
            Cause.SAMPLE,
            DecidingSample(labels, float("nan")),
            None,
        )
    with pytest.raises(ValueError, match="a TTL drop has no note"):
        DropCause(DropReason.TTL, "a note", Labels(()))
    with pytest.raises(ValueError, match="a drop names at least one series"):
        OperatorDropEntry(0, 0, "", ())
    range_, one = "not a count of series in that range", "one series is a range of one ID"
    for count, low, high, reason in (
        (0, 1, 1, range_),
        (2, 1, 1, range_),
        (1, 1, 2, one),
        (3, 1, 2, range_),
        (1, 2, 1, range_),
    ):
        with pytest.raises(ValueError, match=reason):
            TTLDropEntry(0, 0, count, SeriesId(low), SeriesId(high))


def test_an_audited_closing_needs_its_drop_and_an_operator_drop_its_labels() -> None:
    closing = AlertTransition(
        "c", "v", Labels(()), FIRING, OK, 5, 1, SeriesId(1), Labels(()), None, Cause.SERIES_DROPPED
    )
    with pytest.raises(ValueError, match=r"^a drop's closing at LSN 5 without its drop$"):
        encode_entry(Audited(5, closing))
    drop = SeriesDropped((SeriesId(1),), DropReason.OPERATOR, "", 0)
    with pytest.raises(ValueError, match="labels"):
        encode_entry(Audited(5, drop))


def test_a_check_s_closing_handed_over_without_its_definition_s_time_is_not_encoded() -> None:
    with pytest.raises(
        ValueError, match=r"^a check's closing at LSN 5 without its definition's time$"
    ):
        encode_entry(Audited(5, CheckClosing("c", "v", 5)))


def test_a_delivery_report_reads_as_it_was_written() -> None:
    told = delivered(9, delivery(3), delivery(4, group=None, state=OK), delivery(5, to=()))
    [record] = write_records([told])
    assert decode_write(record[1:]) == [told]


def _closing_body() -> bytearray:
    """A TTL drop's closing of check "c@v", empty group: FROM at 10, TO 11,
    CAUSE 12, TIMESTAMP 13-20, REASON 21."""
    entry = TransitionEntry(
        0,
        "c",
        "v",
        Labels(()),
        FIRING,
        OK,
        1,
        Cause.SERIES_DROPPED,
        None,
        DropCause(DropReason.TTL, "", Labels(())),
    )
    return bytearray(encode_body(entry))


def test_the_cause_of_a_transition_is_one_byte_of_its_own() -> None:
    announced = TransitionEntry(
        0, "c", "v", Labels(()), OK, FIRING, 1, Cause.CHECK_DEFINED, None, None
    )
    assert encode_body(announced)[12] == 1
    assert _closing_body()[12] == 2


def _patched(at: int, value: int) -> bytes:
    body = _closing_body()
    body[at] = value
    return bytes(body)


@pytest.mark.parametrize(
    ("kind", "body", "match"),
    [
        (AuditKind.TRANSITION, _patched(10, 9), "unknown state"),
        (AuditKind.TRANSITION, _patched(12, 9), "unknown cause"),
        (AuditKind.TRANSITION, _patched(21, 9), "unknown drop reason"),
        (AuditKind.TRANSITION, _patched(11, STATE_CODE[FIRING]), "not as we write them"),
        (AuditKind.TRANSITION, bytes(_closing_body()[:15]), "truncated audit entry"),
        (
            AuditKind.CHECK_REMOVED,
            encode_body(CheckRemovedEntry(0, "c", "v", 1)) + b"x",
            "trailing",
        ),
        (AuditKind.SERIES_DROPPED_TTL, bytes(28), "not as we write them"),
        (AuditKind.SERIES_DROPPED_TTL, bytes(27), "bad TTL drop"),
        (99, b"x", "unknown audit kind"),
    ],
)
def test_a_damaged_entry_body_is_corruption(kind: int, body: bytes, match: str) -> None:
    with pytest.raises(WALCorrupted, match=match):
        decode_body(kind, body, 0)


def test_an_entry_a_layout_can_t_hold_is_refused_before_it_is_written() -> None:
    entry = TransitionEntry(
        0, "c", "v", Labels(()), FIRING, OK, -1, Cause.CHECK_DEFINED, None, None
    )
    with pytest.raises(ValueError, match="can't be encoded"):
        encode_body(entry)
    with pytest.raises(ValueError, match="wrong size"):
        encode_audit_header(b"short")
    with pytest.raises(ValueError, match="drop is there exactly"):
        TransitionEntry(
            0,
            "c",
            "v",
            Labels(()),
            FIRING,
            OK,
            1,
            Cause.CHECK_DEFINED,
            None,
            DropCause(DropReason.TTL, "", Labels(())),
        )


# --- scraping clusters (docs/adr/0034) ---------------------------------------


_SCRAPED_SAMPLE = DecidingSample(Labels.of({"__name__": "cpu", "gregoreo_cluster": "prod-eu"}), 0.5)


def test_scraping_audit_kinds_are_the_ones_the_spec_fixes() -> None:
    assert (AuditKind.SCRAPING_LEADER_CHANGED, AuditKind.SCRAPERS_CONFIG_APPLIED) == (7, 8)


@pytest.mark.parametrize(
    ("event", "entry"),
    [
        (
            ScrapingLeaderChanged("prod-eu", "a", "b", 33_000),
            ScrapingLeaderEntry(
                4096, ScrapingLeaderChanged("prod-eu", "a", "b", 33_000), _SCRAPED_SAMPLE
            ),
        ),
        (
            ScrapingLeaderChanged("prod-eu", None, "a", 1_000),
            ScrapingLeaderEntry(
                4096, ScrapingLeaderChanged("prod-eu", None, "a", 1_000), _SCRAPED_SAMPLE
            ),
        ),
        (
            ScrapersConfigApplied(ScrapersConfig(), 1_700_000_000_000),
            ScrapersConfigEntry(4096, ScrapersConfigApplied(ScrapersConfig(), 1_700_000_000_000)),
        ),
        (ScrapersConfigApplied(None, 5), ScrapersConfigEntry(4096, ScrapersConfigApplied(None, 5))),
    ],
)
def test_scraping_facts_are_audited_and_read_on_their_own(
    event: DomainEvent, entry: AuditEntry
) -> None:
    # "Why did this alert resolve at 03:12": replica a went silent, b took
    # over at 33 s. The entry says so without the WAL record it came from.
    assert encode_entry(Audited(4096, event, sample=_SCRAPED_SAMPLE)) == entry
    [record] = write_records([entry])
    assert decode_write(record[1:]) == [entry]


@pytest.mark.parametrize(
    ("kind", "body", "match"),
    [
        (AuditKind.SCRAPING_LEADER_CHANGED, b"\x00" * 5, "truncated leader change"),
        (
            AuditKind.SCRAPING_LEADER_CHANGED,
            encode_body(
                ScrapingLeaderEntry(0, ScrapingLeaderChanged("c", None, "a", 1), _SCRAPED_SAMPLE)
            )
            + b"x",
            "trailing bytes in audit entry",
        ),
        (
            AuditKind.SCRAPING_LEADER_CHANGED,
            struct.pack("<QB", 1, 1) + b"".join(struct.pack("<H", 1) + b"a" for _ in range(3)),
            "not as we write them",
        ),
        (
            AuditKind.SCRAPERS_CONFIG_APPLIED,
            struct.pack("<qB", 0, 3),
            "bad scrapers' config flag 3",
        ),
        (AuditKind.SCRAPERS_CONFIG_APPLIED, struct.pack("<qB", 0, 0) + b"x", "trailing bytes"),
    ],
)
def test_a_damaged_scraping_entry_is_corruption(kind: int, body: bytes, match: str) -> None:
    with pytest.raises(WALCorrupted, match=match):
        decode_body(kind, body, 0)


def _bits(v: float) -> bytes:
    return struct.pack("<d", v)


_STALENESS = struct.unpack("<d", struct.pack("<Q", 0x7FF0000000000002))[0]


@pytest.mark.parametrize("value", [0.5, _STALENESS], ids=["a value", "a staleness marker"])
def test_scraping_leader_entry_round_trips_its_sample(value: float | Any) -> None:
    # Dataclass == is False for NaN, so the value is compared by its bits. A
    # staleness marker that reaches the log can elect a leader (unlike a
    # transition's sample, which a NaN never decides), so the entry keeps NaN
    # and its exact payload. Options were refusing NaN (an audit that can't
    # record a real election) or this.
    change = ScrapingLeaderChanged("prod-eu", "a", "b", 33_000)
    labels = Labels.of({"__name__": "cpu", "gregoreo_cluster": "prod-eu"})
    entry = ScrapingLeaderEntry(7, change, DecidingSample(labels, value))
    [back] = decode_write(encode_write([entry]))
    assert isinstance(back, ScrapingLeaderEntry)
    assert back.change == change
    assert back.sample.labels == labels
    assert _bits(back.sample.value) == _bits(value)
    assert decode_body(AuditKind.SCRAPING_LEADER_CHANGED, encode_body(entry), 7).lsn == 7


def test_scraping_leader_entry_without_its_sample_is_refused() -> None:
    # An entry of the old layout (the WAL payload alone) is damage, never
    # misread: the labels' count is missing, so decoding runs out of bytes.
    # The medium is left as it was.
    m = _audited_medium()
    change = ScrapingLeaderChanged("eu", None, "a", 1)
    old = encode_scraping_leader_changed(change)
    entry = struct.pack("<QBI", 10**6, AuditKind.SCRAPING_LEADER_CHANGED, len(old)) + old
    _append_audit(m, encode_audit_record(more=False, chunk=entry))
    restart_tools.refuses(m, "truncated", checks=[_hot()])


def test_a_scraping_leader_change_handed_over_without_its_sample_is_not_encoded() -> None:
    # Why a refusal and not an empty sample: an entry that hides that its cause
    # is unknown is worse than a write that fails loudly (the drop's labels
    # are refused the same way).
    with pytest.raises(ValueError, match=r"^a scraping leader change at LSN 1 without its sample$"):
        encode_entry(Audited(1, ScrapingLeaderChanged("eu", None, "a", 1)))


def test_leader_change_reads_on_its_own_in_the_audit() -> None:
    from gregoreo.facts.domain.audit import PhaseEntry

    # Written by the store: the change at its own LSN, before the sample it
    # let in and what that sample decided; what the start wrote before it (the
    # scrapers' config, the check's definition); what was then reported last. Nothing else is needed to
    # read "a leads eu from 1 ms". The sample's decisions are its series'
    # phase entry, then its alert's transition (docs/adr/0049).
    store = store_on(MemoryMedium(), Clock(1_000), [_hot()], scrapers=ScrapersConfig())
    with store as s:
        [lsn] = s.append_batch(
            [({**CPU, "gregoreo_cluster": "eu", "__replica__": "a"}, 1, 99.0)]
        ).lsns
        report_all(s)
        entries = list(s.audit())
    assert [type(e) for e in entries] == [
        ScrapersConfigEntry,
        CheckDefinedEntry,
        ScrapingLeaderEntry,
        PhaseEntry,
        TransitionEntry,
        DeliveredEntry,
    ]
    assert entries[0] == ScrapersConfigEntry(
        entries[0].lsn, ScrapersConfigApplied(ScrapersConfig(), 1_000)
    )
    change = entries[2]
    # The sample that caused it: the stored labels (the cluster kept, the
    # replica label removed, ADR 0035) and its value.
    assert change == ScrapingLeaderEntry(
        change.lsn,
        ScrapingLeaderChanged("eu", None, "a", 1),
        DecidingSample(Labels.of({**CPU, "gregoreo_cluster": "eu"}), 99.0),
    )
    assert change.lsn < entries[3].lsn == entries[4].lsn == lsn


# --- Problems as facts: quarantine, failing and restored delivery ---------------


def test_problem_audit_kinds_are_the_ones_the_plan_fixes() -> None:
    # Stored codes: changing one would change what an existing audit means.
    assert (
        AuditKind.CHECK_QUARANTINED,
        AuditKind.DELIVERY_FAILED,
        AuditKind.DELIVERY_RESTORED,
    ) == (9, 10, 11)


_PROBLEMS = [
    *((q, CheckQuarantinedEntry) for q in QUARANTINED),
    *((f, DeliveryFailedEntry) for f in FAILED),
    *((r, DeliveryRestoredEntry) for r in RESTORED),
]


@pytest.mark.parametrize(("fact", "entry_type"), _PROBLEMS)
def test_problem_facts_are_audited_whole_and_read_on_their_own(
    fact: DomainEvent, entry_type: Callable[[int, DomainEvent], AuditEntry]
) -> None:
    entry = encode_entry(Audited(4096, fact))
    assert entry == entry_type(4096, fact)
    # The body is the fact's own WAL payload, byte for byte: bytes, not
    # events, as a cause's NaN != NaN.
    [record] = write_records([entry])
    [back] = decode_write(record[1:])
    assert encode_body(back) == encode_body(entry)
    assert back.lsn == 4096


def test_a_quarantine_audit_entry_keeps_its_cause_nan_bit_for_bit() -> None:
    odd = struct.unpack("<d", struct.pack("<Q", 0x7FF8_0000_0000_0001))[0]
    fact = CheckQuarantined(
        "cpu@1", 7, QuarantineCause(Labels.of(CPU), 1, odd, 7), ErrorValue("E", "m"), 3
    )
    [back] = decode_write(encode_write([encode_entry(Audited(7, fact))]))
    assert isinstance(back, CheckQuarantinedEntry)
    assert back.fact.cause is not None
    assert _bits(back.fact.cause.value) == _bits(odd)


@pytest.mark.parametrize(
    ("kind", "body", "match"),
    [
        (AuditKind.CHECK_QUARANTINED, b"\x00" * 3, "truncated quarantine"),
        (
            AuditKind.CHECK_QUARANTINED,
            encode_body(CheckQuarantinedEntry(0, QUARANTINED[1])) + b"x",
            "trailing bytes in quarantine",
        ),
        (AuditKind.DELIVERY_FAILED, b"\x00" * 3, "truncated delivery failed"),
        (
            AuditKind.DELIVERY_FAILED,
            encode_body(DeliveryFailedEntry(0, FAILED[1])) + b"x",
            "trailing bytes in delivery failed",
        ),
        (AuditKind.DELIVERY_RESTORED, b"\x00" * 3, "truncated delivery restored"),
        (AuditKind.DELIVERY_RESTORED, b"\x00" * 9, "trailing bytes in delivery restored"),
    ],
)
def test_a_damaged_problem_entry_is_corruption(kind: int, body: bytes, match: str) -> None:
    with pytest.raises(WALCorrupted, match=match):
        decode_body(kind, body, 0)


def test_a_log_holding_problem_facts_recovers_with_their_audit_entries() -> None:
    # A log holding problem facts must recover with its audit, so each fact
    # has an audit encoder (docs/adr/0038). The facts are appended through
    # the log API, as the store appends them.
    m = MemoryMedium()
    log = LogWriter(m, 4096, new_log_id=lambda: restart_tools.LOG_A)
    list(log.recover()[1])
    log.finish_recovery()
    # A quarantine failed at LSN 0, below its own (refused otherwise).
    facts = [QUARANTINED[2], FAILED[0], RESTORED[0]]
    recorded: list[Recorded[DomainEvent]] = [
        *log.append(QUARANTINED[2]),
        *log.append(FAILED[0]),
        *log.append(RESTORED[0]),
    ]
    log.audit([Audited(r.lsn, r.event) for r in recorded])
    log.close()

    again = LogWriter(m.crash(), 4096, new_log_id=lambda: restart_tools.LOG_A)
    try:
        _, events = again.recover()
        assert [r.event for r in events] == facts
        problems = CheckQuarantinedEntry | DeliveryFailedEntry | DeliveryRestoredEntry
        assert [(e.lsn, e.fact) if isinstance(e, problems) else e for e in again.read_audit()] == [
            (r.lsn, r.event) for r in recorded
        ]
        assert again.audited_to() == recorded[-1].lsn
    finally:
        again.close()


def test_a_segment_compacted_is_audited_whole_and_read_back() -> None:
    from gregoreo.facts.domain import SegmentCompacted

    fact = SegmentCompacted(0, 10, bytes(range(32)), 4321)
    entry = encode_entry(Audited(4096, fact))
    assert entry == SegmentCompactedEntry(4096, fact)
    # Stored code 12: changing it would change what an existing audit means.
    assert AuditKind.SEGMENT_COMPACTED.value == 12
    assert decode_body(AuditKind.SEGMENT_COMPACTED, encode_body(entry), 4096) == entry


def test_no_name_lives_in_the_code_only_for_the_tests() -> None:
    """Tests import what production code uses, from where it lives: an alias
    kept only for the tests (`_Scanner`, `PAGE_RENDERERS`, a re-export of the
    feed's changes from the cache) is code no caller runs and a second name
    for one thing."""
    from gregoreo.facts.infrastructure import audit_log
    from gregoreo.query.application import fragments, series_cache

    # `_Scanner = AuditScanner` was one. No test can take it through
    # `private_uses`, but the dead line itself passes every gate: vulture
    # reports no unused variable whose name starts with one underscore (with
    # two it does, and an attribute set on an instance with one too).
    assert "_Scanner" not in vars(audit_log)
    # The codec lives in audit_codec; audit_log keeps none of it for callers.
    codec = {
        "AUDIT_FORMAT_VERSION",
        "CHUNK",
        "AuditKind",
        "decode_audit_record",
        "decode_body",
        "decode_write",
        "encode_audit_record",
        "encode_body",
        "encode_write",
        "kind_of",
    }
    assert {name for name in codec if hasattr(audit_log, name)} == set()
    assert codec.isdisjoint(audit_log.__all__)
    assert not hasattr(fragments, "PAGE_RENDERERS")
    assert "PAGE_RENDERERS" not in fragments.__all__
    assert not hasattr(series_cache, "Cataloged")
    assert not hasattr(series_cache, "Rolled")


# --- the series lifecycle: one entry per edge (docs/adr/0049) -------------------------
#
# PhaseEntry, kind 13: CHECK str | VERSION str | FROM u8 | TO u8 | CAUSE u8 |
# HAS_WINDOW u8 | TIMESTAMP u64 | SINCE u64 | COUNT u32, then for a sample
# LABELS | VALUE f64, for a drop REASON u8 | NOTE str | LABELS. Every byte
# below is written by hand from that layout, never taken from the encoder.

_V = "0123456789abcdef"  # a 16-digit version, as Check.version makes them
_SERIES = Labels.of({"__name__": "cpu", "host": "a"})
_PENDING, _RESOLVING = SeriesPhase.PENDING, SeriesPhase.RESOLVING
_P_OK, _P_FIRING = SeriesPhase.OK, SeriesPhase.FIRING

# A sample's PENDING -> FIRING of {__name__="cpu", host="a"} at 70 000 ms, value
# 97.5, after a window of 3 samples since 40 000 ms; check "cpu", version _V.
_SAMPLE_BODY = bytes.fromhex(
    "0300" "637075"  # CHECK "cpu"
    "1000" "30313233343536373839616263646566"  # VERSION, 16 bytes
    "01" "02" "00" "01"  # FROM PENDING, TO FIRING, CAUSE sample, HAS_WINDOW
    "7011010000000000"  # TIMESTAMP 70 000
    "409c000000000000"  # SINCE 40 000
    "03000000"  # COUNT 3
    "02000000"  # LABELS: two pairs, sorted by name
    "0800" "5f5f6e616d655f5f" "0300" "637075"  # __name__ = cpu
    "0400" "686f7374" "0100" "61"  # host = a
    "0000000000605840"  # VALUE 97.5
)  # fmt: skip
# An operator's drop ("gone", at 5 000 ms) closing that series out of FIRING:
# no window, so SINCE and COUNT are 0.
_DROP_BODY = bytes.fromhex(
    "0300" "637075"
    "1000" "30313233343536373839616263646566"
    "02" "00" "02" "00"  # FROM FIRING, TO OK, CAUSE series dropped, no window
    "8813000000000000"  # TIMESTAMP 5 000: the drop's `at`
    "0000000000000000" "00000000"  # SINCE, COUNT: none
    "01" "0400" "676f6e65"  # REASON operator, NOTE "gone"
    "02000000"
    "0800" "5f5f6e616d655f5f" "0300" "637075"
    "0400" "686f7374" "0100" "61"
)  # fmt: skip


def _phase_entry(**changes: Any) -> PhaseEntry:
    """The PhaseEntry _SAMPLE_BODY holds at SOURCE_LSN 4096, with `changes`."""
    entry = PhaseEntry(
        lsn=4096,
        check="cpu",
        version=_V,
        series=_SERIES,
        from_phase=_PENDING,
        to_phase=_P_FIRING,
        timestamp=70_000,
        window=Window(40_000, 3),
        cause=Cause.SAMPLE,
        sample=DecidingSample(_SERIES, 97.5),
        drop=None,
    )
    return dataclasses.replace(entry, **changes)


def _drop_entry(**changes: Any) -> PhaseEntry:
    """The PhaseEntry _DROP_BODY holds at SOURCE_LSN 4096, with `changes`."""
    fields = dict(
        from_phase=_P_FIRING,
        to_phase=_P_OK,
        timestamp=5_000,
        window=None,
        cause=Cause.SERIES_DROPPED,
        sample=None,
        drop=DropCause(DropReason.OPERATOR, "gone", _SERIES),
    )
    return _phase_entry(**fields | changes)


def test_the_phase_entry_kind_and_fields_are_the_ones_the_spec_fixes() -> None:
    from gregoreo.facts.domain.audit import PhaseEntry

    # A stored code: changing it would change what an existing audit means.
    assert AuditKind.SERIES_PHASE_CHANGED.value == 13
    assert [f.name for f in dataclasses.fields(PhaseEntry)] == [
        "lsn",
        "check",
        "version",
        "series",
        "from_phase",
        "to_phase",
        "timestamp",
        "window",
        "cause",
        "sample",
        "drop",
    ]


def test_phase_entry_bytes_by_hand() -> None:
    entry = _phase_entry()
    assert encode_body(entry) == _SAMPLE_BODY
    assert decode_body(13, _SAMPLE_BODY, 4096) == entry
    # With its 13-byte head (SOURCE_LSN u64 | KIND u8 | LENGTH u32), a
    # sample's entry is 65 + n + L bytes: n the check name's bytes, L the
    # series' encoded labels (4 + 2 + 8 + 2 + 3 + 2 + 4 + 2 + 1 = 28).
    stream = encode_write([entry])
    assert stream == bytes.fromhex("0010000000000000" "0d" "53000000") + _SAMPLE_BODY  # fmt: skip
    assert len(stream) == 65 + 3 + 28
    assert decode_write(stream) == [entry]


def test_a_drop_s_phase_entry_bytes_by_hand() -> None:
    entry = _drop_entry()
    assert encode_body(entry) == _DROP_BODY
    assert decode_body(13, _DROP_BODY, 4096) == entry
    # A TTL drop of a PENDING series: the window open at the drop, no note.
    ttl = _drop_entry(
        from_phase=_PENDING,
        window=Window(40_000, 2),
        drop=DropCause(DropReason.TTL, "", _SERIES),
    )
    body = (
        _DROP_BODY[:23]
        + bytes.fromhex("01" "00" "02" "01" "8813000000000000" "409c000000000000" "02000000")
        + bytes.fromhex("00" "0000")
        + _DROP_BODY[-28:]
    )  # fmt: skip
    assert encode_body(ttl) == body
    assert decode_body(13, body, 4096) == ttl


def _patch(body: bytes, at: int, raw: bytes) -> bytes:
    return body[:at] + raw + body[at + len(raw) :]


# Offsets in both bodies: FROM 23, TO 24, CAUSE 25, HAS_WINDOW 26, TIMESTAMP
# 27, SINCE 35, COUNT 43, then the tail at 47: a sample's LABELS (pairs at 51
# and 66) and VALUE at 75; a drop's REASON at 47, NOTE at 48, LABELS at 54.
#
# Each case: a valid control body, and the same body damaged in one place.
# The control must decode, so a decoder refusing everything fails here.
_COUNT_2 = _patch(_SAMPLE_BODY, 43, b"\x02")  # PENDING -> FIRING after 2 samples
_NO_WAIT_2 = _patch(_COUNT_2, 23, b"\x00")  # OK -> FIRING, a window of 2: FIRED allows it
_ENTERED = _patch(_patch(_SAMPLE_BODY, 23, b"\x02\x03"), 43, b"\x01")  # FIRING -> RESOLVING
_PHASE_REFUSALS = [
    ("unknown phase code", _SAMPLE_BODY, _patch(_SAMPLE_BODY, 24, b"\x07")),
    ("a pair not in the table (OK -> RESOLVING)", _ENTERED, _patch(_ENTERED, 23, b"\x00")),
    ("a pair not in the table (FIRING -> PENDING)", _SAMPLE_BODY, _patch(_SAMPLE_BODY, 23, b"\x02\x01")),
    ("a config causes no series move", _SAMPLE_BODY, _patch(_SAMPLE_BODY, 25, b"\x01")),
    ("unknown cause", _SAMPLE_BODY, _patch(_SAMPLE_BODY, 25, b"\x09")),
    ("HAS_WINDOW past 1", _SAMPLE_BODY, _patch(_SAMPLE_BODY, 26, b"\x02")),
    ("no window on a sample's edge", _SAMPLE_BODY, _patch(_patch(_SAMPLE_BODY, 26, b"\x00"), 35, bytes(12))),
    ("a window on a drop out of FIRING", _DROP_BODY, _patch(_patch(_DROP_BODY, 26, b"\x01"), 35, _SAMPLE_BODY[35:47])),
    ("SINCE with no window", _DROP_BODY, _patch(_DROP_BODY, 35, b"\x01")),
    ("COUNT with no window", _DROP_BODY, _patch(_DROP_BODY, 43, b"\x01")),
    ("a window of no samples", _SAMPLE_BODY, _patch(_SAMPLE_BODY, 43, b"\x00")),
    ("an opened window of two samples (WINDOW_RESTARTED)", _COUNT_2, _patch(_COUNT_2, 24, b"\x01")),
    ("an opened window of two samples (PENDING_ENTERED)", _NO_WAIT_2, _patch(_NO_WAIT_2, 24, b"\x01")),
    ("a NaN sample decides nothing", _SAMPLE_BODY, _patch(_SAMPLE_BODY, 75, bytes.fromhex("000000000000f87f"))),
    ("a sample's labels not sorted", _SAMPLE_BODY, _SAMPLE_BODY[:51] + _SAMPLE_BODY[66:75] + _SAMPLE_BODY[51:66] + _SAMPLE_BODY[75:]),
    ("check not UTF-8", _SAMPLE_BODY, _patch(_SAMPLE_BODY, 2, b"\xff")),
    ("unknown drop reason", _DROP_BODY, _patch(_DROP_BODY, 47, b"\x02")),
    ("a TTL drop with a note", _DROP_BODY[:47] + b"\x00\x00\x00" + _DROP_BODY[54:], _patch(_DROP_BODY, 47, b"\x00")),
    ("cut short", _SAMPLE_BODY, _SAMPLE_BODY[:-1]),
    ("a byte after", _SAMPLE_BODY, _SAMPLE_BODY + b"\x00"),
]  # fmt: skip


@pytest.mark.parametrize(
    ("control", "damaged"), [c[1:] for c in _PHASE_REFUSALS], ids=[c[0] for c in _PHASE_REFUSALS]
)
def test_a_damaged_phase_entry_is_corruption(control: bytes, damaged: bytes) -> None:  # fmt: skip
    entry = decode_body(13, control, 4096)
    assert encode_body(entry) == control
    with pytest.raises(WALCorrupted):
        decode_body(13, damaged, 4096)


def test_a_phase_entry_refuses_what_no_check_decides() -> None:
    _phase_entry()  # the controls: valid
    _drop_entry()
    sampled: list[tuple[str, dict[str, Any]]] = [
        # not in the table
        ("OK -> RESOLVING caused by SAMPLE", dict(from_phase=_P_OK, to_phase=_RESOLVING)),
        # staying in FIRING is no fact
        ("FIRING -> FIRING caused by SAMPLE", dict(from_phase=_P_FIRING, to_phase=_P_FIRING)),
        # a definition moves no series
        ("PENDING -> FIRING caused by CHECK_DEFINED", dict(cause=Cause.CHECK_DEFINED, sample=None)),
        # a sample's edge always has its window
        ("FIRED out of PENDING has the wrong window", dict(window=None)),
        # opened: one sample
        (
            "PENDING_ENTERED opens a window with its first sample only",
            dict(from_phase=_P_OK, to_phase=_PENDING, window=Window(70_000, 2)),
        ),
        # a sample's edge without its sample
        ("a sample is there exactly when a sample decided", dict(sample=None)),
        # and a drop as well
        (
            "a drop is there exactly when a drop decided",
            dict(drop=DropCause(DropReason.OPERATOR, "gone", _SERIES)),
        ),
        ("a NaN sample decides nothing", dict(sample=DecidingSample(_SERIES, float("nan")))),
        # another series than its sample's
        ("the series is the one its cause names", dict(series=Labels.of({"host": "b"}))),
    ]
    for reason, changes in sampled:
        with pytest.raises(ValueError, match=reason):
            _phase_entry(**changes)
    dropped: list[tuple[str, dict[str, Any]]] = [
        # out of FIRING, nothing was open
        ("DROPPED out of FIRING has the wrong window", dict(window=Window(40_000, 2))),
        # out of PENDING, its window was open
        ("DROPPED out of PENDING has the wrong window", dict(from_phase=_PENDING)),
        # a drop's closing without its drop
        ("a drop is there exactly when a drop decided", dict(drop=None)),
        # and a sample as well
        (
            "a sample is there exactly when a sample decided",
            dict(sample=DecidingSample(_SERIES, 1.0)),
        ),
        # another series than the dropped one
        ("the series is the one its cause names", dict(series=Labels.of({"host": "b"}))),
    ]
    for reason, changes in dropped:
        with pytest.raises(ValueError, match=reason):
            _drop_entry(**changes)


def test_a_phase_entry_a_layout_can_t_hold_is_refused_before_it_is_written() -> None:
    for entry in (
        _phase_entry(timestamp=-1),
        _phase_entry(window=Window(-1, 3)),
        _phase_entry(window=Window(40_000, 2**32)),
        _drop_entry(timestamp=2**64),
    ):
        with pytest.raises(ValueError, match="can't be encoded"):
            encode_body(entry)


# --- what the store hands over: the recorded decisions ---------------------------


def test_a_sample_s_phase_change_is_audited_with_its_sample_and_time() -> None:
    change = SeriesPhaseChanged("cpu", _V, SeriesId(7), _PENDING, _P_FIRING, Window(40_000, 3))
    sample = DecidingSample(_SERIES, 97.5)
    entry = encode_entry(Audited(4096, change, sample=sample, timestamp=70_000))
    assert entry == _phase_entry()
    with pytest.raises(
        ValueError, match=r"^a phase change at LSN 4096 without its sample and time$"
    ):  # the labels and value are not in the decision
        encode_entry(Audited(4096, change, timestamp=70_000))
    with pytest.raises(
        ValueError, match=r"^a phase change at LSN 4096 without its sample and time$"
    ):  # nor is the sample's time
        encode_entry(Audited(4096, change, sample=sample))


def test_a_drop_s_phase_change_is_audited_with_its_drop_and_the_series_labels() -> None:
    change = SeriesPhaseChanged(
        "cpu", _V, SeriesId(7), _P_FIRING, _P_OK, None, Cause.SERIES_DROPPED
    )
    drop = SeriesDropped((SeriesId(3), SeriesId(7)), DropReason.OPERATOR, "gone", 5_000)
    entry = encode_entry(Audited(4096, change, labels=(_SERIES,), drop=drop))
    assert entry == _drop_entry()
    with pytest.raises(
        ValueError, match=r"^a drop's phase change at LSN 4096 without its drop$"
    ):  # the reason and the note are the drop's
        encode_entry(Audited(4096, change, labels=(_SERIES,)))
    with pytest.raises(
        ValueError, match=r"^a drop's phase change at LSN 4096 without its drop$"
    ):  # the decision names no labels
        encode_entry(Audited(4096, change, drop=drop))
    with pytest.raises(
        ValueError, match=r"^a drop's phase change at LSN 4096 without its drop$"
    ):  # exactly the dropped series' labels
        encode_entry(Audited(4096, change, labels=(_SERIES, _SERIES), drop=drop))
    # Its time is the drop's `at`: a sample's time, handed over too, is not read.
    assert encode_entry(Audited(4096, change, labels=(_SERIES,), drop=drop, timestamp=1)) == entry


@pytest.mark.parametrize("group", [Labels(()), Labels.of({"host": "a"})])
@pytest.mark.parametrize(("frm", "to"), [(OK, FIRING), (FIRING, OK)])
def test_an_alert_change_makes_the_same_entry_as_its_transition(
    group: Labels, frm: Alert.State, to: Alert.State
) -> None:
    # The audit says what was recorded (AlertChanged), in the entry it has
    # always had for the decision as delivered (AlertTransition): kind 0,
    # byte for byte, so a reader of the audit sees no difference.
    recorded = AlertChanged("cpu", _V, group, SeriesId(7), frm, to)
    delivered = AlertTransition(
        "cpu", _V, group, frm, to, 4096, 70_000, SeriesId(7), _SERIES, 97.5, Cause.SAMPLE
    )
    sample = DecidingSample(_SERIES, 97.5)
    entry = encode_entry(Audited(4096, recorded, sample=sample, timestamp=70_000))
    assert isinstance(entry, TransitionEntry)
    assert entry == encode_entry(Audited(4096, delivered))
    assert encode_body(entry) == encode_body(encode_entry(Audited(4096, delivered)))
    with pytest.raises(
        ValueError, match=r"^an alert change at LSN 4096 without its sample and time$"
    ):
        encode_entry(Audited(4096, recorded, timestamp=70_000))
    with pytest.raises(
        ValueError, match=r"^an alert change at LSN 4096 without its sample and time$"
    ):
        encode_entry(Audited(4096, recorded, sample=sample))


# --- the order at one SOURCE_LSN --------------------------------------------------
#
# Per identity ascending: its phase entries (by series), then its alert's
# transitions (by group). A sample's phase entry has no fact before it; a
# drop's has its drop, of the same reason (and note).


def _scanned(*entries: AuditEntry) -> list[Any]:
    scanner = AuditScanner()
    return [e for r in write_records(entries) for e in scanner.feed(0, RecordType.AUDIT, r)]


def _operator_drop(lsn: int, *series: Labels) -> OperatorDropEntry:
    return OperatorDropEntry(lsn, 1_000 + lsn, "gone", series)


_TTL_DROP = TTLDropEntry(500, 1_500, 1, SeriesId(7), SeriesId(7))

OK_PHASE, PENDING_PHASE, FIRING_PHASE = (
    SeriesPhase.OK,
    SeriesPhase.PENDING,
    SeriesPhase.FIRING,
)


def _sampled_phase(lsn: int, frm: SeriesPhase, to: SeriesPhase, value: float) -> PhaseEntry:
    """A sample's edge of series WEB of `cpu` at `lsn`, time `lsn * 10`; the
    window the table asks for: opened, or no wait (that sample alone)."""
    from gregoreo.facts.domain.audit import PhaseEntry

    t = lsn * 10
    sample = DecidingSample(ae.WEB, value)
    return PhaseEntry(
        lsn, "cpu", ae.V1, ae.WEB, frm, to, t, Window(t, 1), Cause.SAMPLE, sample, None
    )


def _orders() -> dict[str, tuple[Any, ...]]:
    """Name: (control, the same damaged in one place, what the refusal says).
    Built when a test runs: PhaseEntry is new, and a module that fails to
    import would hide every other test in it."""
    op, ttl = DropReason.OPERATOR, DropReason.TTL
    by_series = [
        _operator_drop(500, ae.DB, ae.WEB),
        ae.phase(500, series=ae.DB, dropped=op),
        ae.phase(500, series=ae.WEB, dropped=op),
        ae.resolved(500, group=ae.WEB, cause=Cause.SERIES_DROPPED),
    ]
    return {
        "a transition before its phase entry": (
            [ae.phase(500), ae.firing(500)],
            [ae.firing(500), ae.phase(500)],
            # Refused at the transition, which has no phase entry before it,
            # or at the phase entry after it: either is the damage.
            "out of order|without its phase entry",
        ),
        "a phase entry twice": (
            [ae.phase(500), ae.firing(500)],
            [ae.phase(500), ae.phase(500), ae.firing(500)],
            "out of order",
        ),
        "identities not ascending": (
            [ae.phase(500, "cpu"), ae.phase(500, "mem")],
            [ae.phase(500, "mem"), ae.phase(500, "cpu")],
            "out of order",
        ),
        "a transition after another identity's phase entry": (
            [ae.phase(500, "cpu"), ae.firing(500, "cpu"), ae.phase(500, "mem")],
            [ae.phase(500, "cpu"), ae.phase(500, "mem"), ae.firing(500, "cpu")],
            "out of order",
        ),
        "a sample's phase entry after a fact at its LSN": (
            [ae.running(499), ae.phase(500)],
            [ae.running(500), ae.phase(500)],
            "without the record that caused it",
        ),
        "a drop's closing without its drop": (
            [_operator_drop(500, ae.WEB), ae.phase(500, dropped=op)],
            [ae.phase(500, dropped=op)],
            "without the record that caused it",
        ),
        "a drop's closing with another note than its drop's": (
            [_operator_drop(500, ae.WEB), ae.phase(500, dropped=op)],
            [_operator_drop(500, ae.WEB), ae.phase(500, dropped=op, note="other")],
            "without the record that caused it",
        ),
        "a TTL closing after an operator's drop": (
            [_TTL_DROP, ae.phase(500, dropped=ttl)],
            [_operator_drop(500, ae.WEB), ae.phase(500, dropped=ttl)],
            "without the record that caused it",
        ),
        "an operator's closing after a TTL drop": (
            [_operator_drop(500, ae.WEB), ae.phase(500, dropped=op)],
            [_TTL_DROP, ae.phase(500, dropped=op)],
            "without the record that caused it",
        ),
        "a drop's phase entries not by series": (
            by_series,
            [by_series[0], by_series[2], by_series[1], by_series[3]],
            "out of order",
        ),
        "a drop's phase entry after its identity's closing": (
            by_series,
            [by_series[0], by_series[1], by_series[3], by_series[2]],
            "out of order",
        ),
        # A sample's alert transition comes right after its series' phase
        # entry of the same identity, which crosses FIRING the same way: the
        # store records them so (docs/adr/0049), as the WAL's decoder holds
        # the alert change to its phase change.
        "a sample's transition with no phase entry": (
            [ae.phase(500), ae.firing(500)],
            [ae.firing(500)],
            "without its phase entry",
        ),
        "a sample's transition after another series' phase entry": (
            [ae.phase(500, series=ae.WEB), ae.firing(500, group=ae.WEB)],
            [ae.phase(500, series=ae.DB), ae.firing(500, group=ae.WEB)],
            "without its phase entry",
        ),
        "a sample's transition after a phase entry not crossing FIRING": (
            [ae.phase(500), ae.firing(500)],
            [_sampled_phase(500, OK_PHASE, PENDING_PHASE, 0.97), ae.firing(500)],
            "without its phase entry",
        ),
        "a sample's resolve after a phase entry that fires": (
            [_sampled_phase(500, FIRING_PHASE, OK_PHASE, 0.12), ae.resolved(500)],
            [ae.phase(500), ae.resolved(500)],
            "without its phase entry",
        ),
    }


_ORDER_NAMES = [
    "a transition before its phase entry",
    "a phase entry twice",
    "identities not ascending",
    "a transition after another identity's phase entry",
    "a sample's phase entry after a fact at its LSN",
    "a drop's closing without its drop",
    "a drop's closing with another note than its drop's",
    "a TTL closing after an operator's drop",
    "an operator's closing after a TTL drop",
    "a drop's phase entries not by series",
    "a drop's phase entry after its identity's closing",
    "a sample's transition with no phase entry",
    "a sample's transition after another series' phase entry",
    "a sample's transition after a phase entry not crossing FIRING",
    "a sample's resolve after a phase entry that fires",
]


@pytest.mark.parametrize("name", _ORDER_NAMES)
def test_the_scanner_orders_phase_entries_before_their_transitions(name: str) -> None:
    cases = _orders()
    assert list(cases) == _ORDER_NAMES
    control, damaged, match = cases[name]
    assert _scanned(*control) == control
    with pytest.raises(WALCorrupted, match=match):
        _scanned(*damaged)


# --- a check's definition ---------------------------------------------------------


def test_a_definition_is_audited_with_its_bytes() -> None:
    from gregoreo.facts.domain.audit import CheckDefinedEntry
    from gregoreo.facts.domain.checks.definition import CheckDefined

    fact = CheckDefined.of(UP, AT)
    entry = encode_entry(Audited(4096, fact))
    assert entry == CheckDefinedEntry(4096, fact)
    # Stored code 14, the first one free: 12 and 13 have a meaning in an existing audit.
    assert AuditKind.CHECK_DEFINED.value == 14
    assert encode_body(entry) == UP_DEFINED
    assert write_records([entry]) == [b"\0" + entry_of(4096, UP_DEFINED)]
    assert decode_body(14, UP_DEFINED, 4096) == entry


def test_a_replacing_definition_is_audited_with_what_it_replaced() -> None:
    fact = CheckDefined.of(UP_07, AT)
    entry = encode_entry(Audited(900, fact, context=(500,)))
    assert entry == CheckDefinedEntry(900, fact, (500,))
    assert encode_body(entry) == UP_07_REPLACING
    assert write_records([entry]) == [b"\0" + entry_of(900, UP_07_REPLACING)]
    assert decode_body(14, UP_07_REPLACING, 900) == entry


@pytest.mark.parametrize("cited", [(4096,), (4097,), (1, 2), (-1,)])
def test_a_definition_that_cites_no_earlier_lsn_is_not_audited(cited: tuple[int, ...]) -> None:
    # Before a byte of the write: the entry before it does not go in alone.
    fact = CheckDefined.of(UP_07, AT)
    sound = encode_entry(Audited(500, CheckDefined.of(UP, AT)))
    with pytest.raises(ValueError, match="can't be encoded"):
        write_records([sound, encode_entry(Audited(4096, fact, context=cited))])


def test_a_removal_is_audited_with_its_time() -> None:

    # The entry a config's closing has, whose time is that config's. The cause is not in it.
    fact = CheckRemoved("up", "e1b2d5cd41b197ca", AT)
    entry = encode_entry(Audited(4096, fact))
    assert entry == CheckRemovedEntry(4096, "up", "e1b2d5cd41b197ca", AT)
    assert encode_body(entry) == UP_REMOVED_ENTRY
    assert write_records([entry]) == [b"\0" + entry_of(4096, UP_REMOVED_ENTRY, 1)]
    assert decode_body(1, UP_REMOVED_ENTRY, 4096) == entry


def test_a_closing_derived_again_at_a_later_start_keeps_its_config_s_time() -> None:
    # A crash after the config was durable and before its audit write. The next start writes
    # the entries again, and its own clock has nothing to do with when the check went.
    m, clock = MemoryMedium(), Clock(1_000)
    with store_on(m, clock, [_hot()]):
        pass
    m = m.crash()
    whole = m.content(AUDIT)
    clock.now = 2_000
    with store_on(m, clock, []) as s:
        written = _of(s, CheckRemovedEntry)
    assert [(entry.check, entry.at) for entry in written] == [("hot", 2_000)]
    m = m.crash()
    m.replace(AUDIT, whole)
    clock.now = 3_000
    with store_on(m, clock, []) as s:
        assert _of(s, CheckRemovedEntry) == written


def test_two_closings_derived_in_one_start_have_each_the_time_of_its_own_config() -> None:
    m, clock = MemoryMedium(), Clock(1_000)
    a, b = Check("a", CPU, 50.0), Check("b", CPU, 50.0)
    with store_on(m, clock, [a, b]):
        pass
    m = m.crash()
    before = _audit_records(m)
    for clock.now, checks in ((2_000, [Check("b", CPU, 50.0)]), (3_000, [])):
        with store_on(m, clock, checks):
            pass
        m = m.crash()
    live = _audit_records(m)
    assert live[: len(before)] == before
    # Neither removal is in the audit now, so one start derives both.
    m.replace(AUDIT, before)
    clock.now = 9_000
    with store_on(m, clock, []) as s:
        closed = [(entry.check, entry.at) for entry in _of(s, CheckRemovedEntry)]
        assert closed == [("a", 2_000), ("b", 3_000)]
    # The entries byte for byte. Their framing differs: live each start wrote a record of
    # its own (its flag, then its entries), and this one writes all of them in one.
    late = _audit_records(m.crash())
    assert [len(records) - len(before) for records in (live, late)] == [2, 1]
    assert b"".join(payload[1:] for _, _, payload in late[len(before) :]) == b"".join(
        payload[1:] for _, _, payload in live[len(before) :]
    )


@pytest.mark.parametrize("version", [2, 3, 4, 5, 7])
def test_an_audit_of_another_format_is_refused_by_its_number(version: int) -> None:
    # Nobody reads a 5 as a 6 whose definitions replaced nothing: refused, as found.
    m = MemoryMedium()
    with restart_tools.open_restarted_store(m, [_hot()]) as s:
        s.append(host("a"), 1, 99.0)
    m = m.crash()
    entries = m.content(AUDIT)
    entries[0] = (0, RecordType.AUDIT_HEADER, bytes([version]) + restart_tools.LOG_A)
    m.replace(AUDIT, entries)
    restart_tools.refuses(m, f"unknown audit format version {version}$", checks=[_hot()])


def _log_with_definitions() -> tuple[MemoryMedium, list[Recorded[DomainEvent]]]:
    """Two definitions in the log and in its audit, one write each."""
    from gregoreo.facts.domain.checks.definition import CheckDefined

    m = MemoryMedium()
    log = LogWriter(m, 4096, new_log_id=lambda: restart_tools.LOG_A)
    list(log.recover()[1])
    log.finish_recovery()
    recorded: list[Recorded[DomainEvent]] = []
    for definition in (UP, OTHER_SEMANTICS):
        one = append_reported(log, CheckDefined.of(definition, AT), *(r.lsn for r in recorded))
        log.audit([Audited(one.lsn, one.event, context=one.context)])
        recorded.append(one)
    log.close()
    return m, recorded


def test_a_log_holding_definitions_recovers_with_their_audit_entries() -> None:
    from gregoreo.facts.domain.audit import CheckDefinedEntry

    m, recorded = _log_with_definitions()
    again = LogWriter(m.crash(), 4096, new_log_id=lambda: restart_tools.LOG_A)
    try:
        _, found = again.recover()
        assert list(found) == recorded
        entries = list(again.read_audit())
        assert all(isinstance(entry, CheckDefinedEntry) for entry in entries)
        assert [(entry.lsn, encode_body(entry)) for entry in entries] == [
            (recorded[0].lsn, UP_DEFINED),
            (recorded[1].lsn, stored_of(OTHER_SEMANTICS, AT, recorded[0].lsn)),
        ]
        assert again.audited_to() == recorded[-1].lsn
    finally:
        again.close()


def test_an_audit_with_a_definition_of_no_semantics_refuses_the_start() -> None:
    # Whole records, so no CRC tells: the entry's own rule does.
    m, recorded = _log_with_definitions()
    entries = m.content(AUDIT)
    last = whole_records(m, AUDIT)[-1]
    body = stored_of(up_with(semantics=b"0"))
    entries[-1] = (last[0], RecordType.AUDIT, b"\0" + entry_of(recorded[1].lsn, body))
    m.replace(AUDIT, entries)
    restart_tools.refuses(m, "semantics", checks=[])
