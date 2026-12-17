"""The audit log: every domain fact but raw data, kept past retention (docs/adr/0031).

The rule in one line: whatever the WAL ages out, `audit()` still says what
was decided, dropped, configured, forced and delivered, with labels, never
bare IDs; and a crash between the WAL and the audit loses nothing and
repeats nothing.
"""

import struct
import typing

import pytest

from gregoreo.application import TimeSeriesStore
from gregoreo.config import Retention
from gregoreo.domain import (
    CheckQuarantined,
    ConfigApplied,
    Delivered,
    DeliveryFailing,
    DeliveryRestored,
    DomainEvent,
    DropReason,
    ErrorValue,
    HaConfigApplied,
    HaLeaderChanged,
    Labels,
    QuarantineCause,
    SeriesDropped,
    SeriesId,
    events,
)
from gregoreo.domain.audit import (
    Audited,
    CheckQuarantinedEntry,
    CheckRemovedEntry,
    ConfigEntry,
    DecidingSample,
    DeliveredEntry,
    DeliveryFailingEntry,
    DeliveryRestoredEntry,
    DropCause,
    HaConfigEntry,
    HaLeaderEntry,
    OperatorDropEntry,
    RetentionEntry,
    SegmentCompactedEntry,
    TransitionEntry,
    TtlDropEntry,
)
from gregoreo.domain.checks import (
    AlertTransition,
    Cause,
    CheckRemoved,
    CheckState,
    Samples,
    ThresholdCheck,
)
from gregoreo.domain.checks.base import STATE_CODE
from gregoreo.domain.ha import HaConfig
from gregoreo.infrastructure.audit_log import (
    AUDIT,
    AUDITED,
    CHUNK,
    DATA_EVENTS,
    AuditKind,
    AuditScanner,
    decode_body,
    decode_write,
    encode_audit_header,
    encode_audit_record,
    encode_body,
    encode_entry,
    encode_write,
    write_records,
)
from gregoreo.infrastructure.event_log import RecordType, encode_ha_leader_changed
from gregoreo.infrastructure.medium import MemoryMedium
from gregoreo.infrastructure.tenant_log import TenantLog
from gregoreo.infrastructure.wal import HEADER_SIZE, MAX_PAYLOAD_SIZE, WalCorrupted
from tests import test_snapshots as snap
from tests.faults import for_each_failure
from tests.stores import events_from, forget
from tests.test_drop_series import _store, host
from tests.test_event_log import FAILING, QUARANTINED, RESTORED
from tests.test_retention import Clock

CPU = {"__name__": "cpu"}
OK, FIRING = CheckState.OK, CheckState.FIRING


def _hot() -> ThresholdCheck:
    return ThresholdCheck("hot", CPU, 50.0)


def _of[T](store: TimeSeriesStore, kind: type[T]) -> list[T]:
    return [e for e in store.audit() if isinstance(e, kind)]


def _audit_records(m: MemoryMedium) -> list:
    return list(m._files[AUDIT].entries)


# --- what goes in -----------------------------------------------------------------


def test_every_domain_event_type_is_audited_or_data(monkeypatch):
    # A new event type in the union without an audit encoder fails here, so
    # it can't be skipped silently (docs/adr/0031). The union names Delivered
    # only for type checkers (events.py imports it under TYPE_CHECKING, to
    # avoid a cycle), so it is put in scope to evaluate the alias.
    monkeypatch.setattr(events, "Delivered", Delivered, raising=False)
    members = set(typing.get_args(DomainEvent.__value__)) | {AlertTransition, CheckRemoved}
    assert members <= set(AUDITED) | DATA_EVENTS
    assert set(AUDITED) | DATA_EVENTS == members
    assert not set(AUDITED) & DATA_EVENTS


def test_an_event_type_without_an_encoder_is_refused_not_skipped():
    class Escalated:
        pass

    with pytest.raises(TypeError, match="no audit encoder"):
        encode_entry(Audited(0, Escalated()))  # type: ignore[arg-type]


def test_a_trigger_and_resolve_are_audited_with_their_samples():
    with _store(MemoryMedium(), Clock(1_000), [_hot()]) as s:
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


def test_a_drop_closing_is_audited_with_reason_and_note():
    clock = Clock(1_000)
    with _store(MemoryMedium(), clock, [_hot()]) as s:
        s.append(host("a"), 1, 99.0)
        clock.now = 2_000
        s.drop_series({"host": "a"}, "decommissioned")
        drop, closing = [
            e for e in s.audit() if isinstance(e, OperatorDropEntry | TransitionEntry)
        ][1:]
    assert isinstance(drop, OperatorDropEntry)
    assert closing.lsn == drop.lsn
    assert (closing.from_state, closing.to_state, closing.cause) == (
        FIRING,
        OK,
        Cause.SERIES_DROPPED,
    )
    assert (closing.timestamp, closing.sample) == (2_000, None)
    assert closing.drop == DropCause(DropReason.OPERATOR, "decommissioned", Labels.of(host("a")))


def test_an_operator_drop_is_audited_with_every_series_labels():
    clock = Clock(1_000)
    with _store(MemoryMedium(), clock) as s:
        s.append(host("a"), 1, 1.0)
        s.append(host("b"), 1, 1.0)
        s.append({"__name__": "mem"}, 1, 1.0)
        dropped = s.drop_series(CPU, "rack 7 is gone")
        [entry] = _of(s, OperatorDropEntry)
    assert entry == OperatorDropEntry(
        entry.lsn, 1_000, "rack 7 is gone", tuple(labels for _, labels in dropped)
    )
    assert entry.labels == (Labels.of(host("a")), Labels.of(host("b")))


def test_a_ttl_drop_is_audited_as_a_count_and_id_range():
    clock = Clock(1)
    m = MemoryMedium()
    with _store(m, clock, segment_size=32, retention=Retention(ttl_ms=10)) as s:
        for name in ("a", "b", "c"):
            s.append(host(name), 1, 1.0)
        clock.now = 100
        s.append(host("d"), 100, 1.0)  # rolls; a, b and c are past the TTL
        [entry] = _of(s, TtlDropEntry)
        [record] = [r for r in s._log.replay(0) if isinstance(r.event, SeriesDropped)]
    assert entry == TtlDropEntry(record.lsn, 100, 3, SeriesId(1), SeriesId(3))


def test_a_ttl_drop_closing_names_its_series():
    # The TTL drop's own entry is a count and a range; its closings read on
    # their own all the same: each names the series whose drop closed it,
    # which no catalog may know any more once it has been compacted.
    clock = Clock(1)
    checks = [ThresholdCheck("hot", CPU, 50.0, independent_by=["host"])]
    with _store(
        MemoryMedium(), clock, checks, segment_size=32, retention=Retention(ttl_ms=10)
    ) as s:
        for name in ("a", "b"):
            s.append(host(name), 1, 99.0)
        clock.now = 100
        s.append(host("c"), 100, 1.0)  # rolls; a and b are past the TTL
        [drop] = _of(s, TtlDropEntry)
        closings = [e for e in _of(s, TransitionEntry) if e.lsn == drop.lsn]
    assert [c.drop for c in closings] == [
        DropCause(DropReason.TTL, "", Labels.of(host(name))) for name in ("a", "b")
    ]


def test_config_check_removed_retention_forced_and_delivered_are_audited():
    m, clock, notifier = MemoryMedium(), Clock(1_000), snap.Notifier()
    with _store(m, clock, [_hot()], notifier, segment_size=32) as s:
        s.append(host("a"), 1_000, 99.0)
        [first_config] = _of(s, ConfigEntry)
        delivered = _of(s, DeliveredEntry)
    assert first_config.config == ConfigApplied("", ("hot@" + _hot().version,), 1_000)
    assert [d.delivered.deliveries[0].state for d in delivered if d.delivered.deliveries] == [
        FIRING
    ]
    limit = Retention(ttl_ms=10**9, max_disk_bytes=1)
    with _store(m.crash(), clock, [], notifier, segment_size=32, retention=limit) as s:
        s.append(host("a"), 1_001, 1.0)  # rolls: over the limit, a segment is forced out
        removed = _of(s, CheckRemovedEntry)
        configs = _of(s, ConfigEntry)
        forced = _of(s, RetentionEntry)
    assert [(r.check, r.version) for r in removed] == [("hot", _hot().version)]
    assert removed[0].lsn == configs[1].lsn
    assert configs[1].config.identities == ()
    # Every deletion audited: the limit of one byte forces out every closed
    # segment but the newest. (A restart rolls nothing, so its config and
    # closings wait in the active segment for the append's roll: no segment
    # of them alone, with no sample, for the TTL to take first.)
    assert [f.forced.reason for f in forced] == ["max_disk_bytes"] * 2


def test_a_config_announcement_is_audited_without_a_sample():
    m, clock = MemoryMedium(), Clock(1_000)
    with _store(m, clock) as s:
        s.append(host("a"), 1, 99.0)
    with _store(m.crash(), clock, [_hot()]) as s:
        [config] = _of(s, ConfigEntry)
        [announced] = _of(s, TransitionEntry)
    assert announced.lsn == config.lsn
    assert (announced.cause, announced.to_state, announced.sample, announced.drop) == (
        Cause.CONFIG,
        FIRING,
        None,
        None,
    )


def test_a_store_without_decisions_writes_only_the_header():
    m = MemoryMedium()
    with _store(m, Clock(1_000), segment_size=32) as s:
        for t in range(1, 5):
            s.append(host("a"), t, 1.0)
        assert list(s.audit()) == []
    [(_, rtype, _)] = _audit_records(m)
    assert rtype == RecordType.AUDIT_HEADER


def test_the_audit_is_not_counted_against_the_disk_limit():
    # It is never deleted, so counting it would make a limit that retention
    # can only meet by deleting segments ever faster (docs/adr/0031).
    m = MemoryMedium()
    with _store(m, Clock(1_000), [_hot()]) as s:
        for t in range(1, 5):
            s.append(host("a"), t, 99.0 if t % 2 else 1.0)
        size = s._log.size()
    assert size == sum(m.size(n) for n in m.names() if n != AUDIT)


# --- it outlives the log ----------------------------------------------------------


def test_the_audit_outlives_the_segments_and_the_catalog_entries():
    clock = Clock(1_000)
    m = MemoryMedium()
    retention = Retention(ttl_ms=100)
    with _store(m, clock, [_hot()], segment_size=32, retention=retention) as s:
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
            for r in s._log.replay(0)
            if isinstance(r.event, SeriesDropped) and r.event.reason is DropReason.OPERATOR
        ]
        assert Labels.of(host("a")) not in s._registry.labels().values()
        audit = list(s.audit())
    with _store(m.crash(), clock, [_hot()], segment_size=32, retention=retention) as s:
        assert list(s.audit()) == audit
    a = Labels.of(host("a"))
    [fired, closed] = [e for e in audit if isinstance(e, TransitionEntry)]
    assert fired.sample == DecidingSample(a, 99.0)
    assert closed.drop == DropCause(DropReason.OPERATOR, "decommissioned", a)
    [drop] = [e for e in audit if isinstance(e, OperatorDropEntry)]
    assert drop.labels == (a,)


# --- crashes ------------------------------------------------------------------------

_CONFIGS = {
    "both": lambda: [_hot(), ThresholdCheck("flap", CPU, 50.0, debounce=Samples(2))],
    "hot": lambda: [_hot()],
}


_LONG_NOTE = "n" * (MAX_PAYLOAD_SIZE - 30)


def _scenario(m: MemoryMedium) -> None:
    """Decisions, a drop, a config change, deliveries (one failing), rolls,
    TTL deletes and a TTL drop, over two starts."""
    clock = Clock(1_000)
    retention = Retention(ttl_ms=50)
    notifier = snap.Notifier(fail_on=(2,))
    with _store(m, clock, _CONFIGS["both"](), notifier, segment_size=200, retention=retention) as s:
        s.append_batch([(host("a"), 1_000, 99.0), (host("b"), 1_000, 99.0)])
        s.append_batch([(host("a"), 1_001, 99.0), (host("b"), 1_001, 10.0)])
        # A note that makes the drop's audit write span records, so the sweep
        # also tears an audit write mid-way (docs/adr/0031).
        s.drop_series({"host": "a"}, _LONG_NOTE)
    with _store(m, clock, _CONFIGS["hot"](), notifier, segment_size=200, retention=retention) as s:
        s.append_batch([(host("b"), 1_002, 99.0), (host("c"), 1_002, 10.0)])
        clock.now = 1_100  # b and c fall past the TTL: the next roll drops them
        for t in range(1_100, 1_110):
            s.append_batch([(host("d"), t, 99.0 if t % 2 else 10.0)])


def _uncrashed() -> list:
    m = MemoryMedium()
    _scenario(m)
    m = m.crash()
    with _store(m, Clock(1_000), _config_in_force(m)(), snap._down()) as s:
        return list(s.audit())


def _config_in_force(m: MemoryMedium):
    """The checks the log's last ConfigApplied names, so a restart writes none."""
    log = TenantLog(m, 200)
    try:
        # The snapshot's, unless one follows it: retention may have deleted
        # the segment of the last ConfigApplied.
        snapshot, events = log.recover()
        applied = [c for c in (snapshot.config,) if c is not None]
        applied += [r.event for r in events if isinstance(r.event, ConfigApplied)]
    finally:
        log.close()
    identities = applied[-1].identities if applied else ()
    for make in (*_CONFIGS.values(), list):
        if tuple(sorted(c.identity for c in make())) == identities:
            return make
    raise AssertionError(f"no config for {identities}")


def _wal_end(m: MemoryMedium) -> int:
    log = TenantLog(m, 200)
    try:
        list(log.recover()[1])
        log.finish_recovery()
        return log.segments()[-1].end
    finally:
        log.close()


def test_a_crash_between_the_wal_and_the_audit_is_caught_up_once():
    every = _uncrashed()
    assert {type(e) for e in every} >= {
        TransitionEntry,
        CheckRemovedEntry,
        ConfigEntry,
        OperatorDropEntry,
        TtlDropEntry,
        DeliveredEntry,
    }

    def check(m: MemoryMedium) -> None:
        # What the WAL kept of the run, the audit holds exactly once: the
        # uncrashed run's entries up to the log's end, no more, no fewer.
        # What the restart itself writes comes after it, and is exactly the
        # facts it wrote to its WAL past the end: at most one, delivery's
        # transition. A DeliveryFailing if the crash took back the run's own
        # (its notifier is down, something is owed); a DeliveryRestored if
        # the crash took back the run's Restored and nothing is pending.
        config, end = _config_in_force(m), _wal_end(m)
        with _store(m, Clock(1_000), config(), snap._down()) as s:
            audit = list(s.audit())
            written = list(events_from(s._log, end))
        assert [e for e in audit if e.lsn < end] == [e for e in every if e.lsn < end]
        tail = [e for e in audit if e.lsn >= end]
        assert len(tail) <= 1
        assert tail == [
            (
                DeliveryFailingEntry(r.lsn, r.event)
                if isinstance(r.event, DeliveryFailing)
                else DeliveryRestoredEntry(r.lsn, r.event)
            )
            for r in written
            if isinstance(r.event, (DeliveryFailing, DeliveryRestored))
        ]
        assert all(isinstance(r.event, (DeliveryFailing, DeliveryRestored)) for r in written)

    assert for_each_failure(_scenario, check, deletes=True) > 50


def _owed_closing(m: MemoryMedium) -> None:
    """A drop's closing still owed (the notifier is down) when retention
    deletes the drop's segment, and nothing audited after the drop.

    Down from the start, so delivery's problem opens at the FIRING's round,
    before the drop: had it opened at the drop's round, its DeliveryFailing
    would be audited after the drop, and the audit would not end at it."""
    clock, notifier = Clock(1), snap.Notifier()
    notifier.down = True
    with _store(m, clock, [_hot()], notifier, segment_size=64, retention=_SHORT) as s:
        s.append(host("a"), 1, 99.0)  # FIRING, owed: DeliveryFailing
        s.append(host("b"), 1, 10.0)
        s.drop_series({"host": "a"}, "decommissioned")  # its closing owed too
        for t in range(2, 40):
            clock.now = t
            s.append(host("b"), t, 10.0)


_SHORT = Retention(ttl_ms=5)


def _restart_owed(m: MemoryMedium) -> list:
    with _store(m, Clock(40), [_hot()], snap._down(), segment_size=64, retention=_SHORT) as s:
        return list(s.audit())


def test_a_drop_closing_owed_past_its_segment_restarts():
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
    # no DeliveryFailing of its own though its notifier is down: the old
    # one's segment is gone, but the snapshot's problems say delivery's
    # problem is open.
    after = [e for e in first if drop.lsn < e.lsn < end]
    assert after and all(isinstance(e, RetentionEntry) for e in after)
    assert {e.forced.reason for e in after} == {"ttl"}
    # The restart's own writes: only deletions, the TTL's (its delivery
    # rolls the segment the facts filled, and retention runs at the roll).
    assert all(isinstance(e, RetentionEntry) for e in first if e.lsn >= end)
    assert not [
        n for n in TenantLog(m, 64).recover()[1] if isinstance(n.event, SeriesDropped)
    ]  # its segment is gone
    assert _restart_owed(m.crash()) == first


def test_a_crash_with_a_drop_closing_owed_is_caught_up_once():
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


def _audited_as_found(m: MemoryMedium) -> list:
    """The audit's whole writes on a medium as a crash left it, read without a
    start: what a reader of audit.log alone (the audit dashboard) sees."""
    if AUDIT not in m.names():
        return []
    records = m.open(AUDIT).recover(cut=False)
    next(records, None)  # the header
    scanner = AuditScanner()
    return [e for lsn, rtype, payload in records for e in scanner.feed(lsn, rtype, payload)]


def test_every_segment_retention_deleted_is_in_the_audit_at_every_crash():
    # Retention writes its fact, audits it, then deletes the file
    # (TimeSeriesStore._forget). At every crash point, before any start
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


def test_a_crash_creating_the_log_leaves_one_audit_header():
    def check(m: MemoryMedium) -> None:
        with _store(m, Clock(0)) as s:
            assert list(s.audit()) == []
        [(_, rtype, _)] = _audit_records(m)
        assert rtype == RecordType.AUDIT_HEADER

    assert for_each_failure(lambda m: _store(m, Clock(0)).close(), check) > 2


def _fragmented(checks=None) -> tuple[MemoryMedium, list]:
    """A drop whose note makes its audit write span records (docs/adr/0031)."""
    m, clock = MemoryMedium(), Clock(1_000)
    with _store(m, clock, [_hot()] if checks is None else checks, snap._down()) as s:
        s.append(host("a"), 1, 99.0)
        s.drop_series({"host": "a"}, _LONG_NOTE)
        return m, list(s.audit())


def test_a_write_too_big_for_a_record_spans_several_and_reads_whole():
    m, audit = _fragmented()
    closing = audit[-1]
    assert isinstance(closing, TransitionEntry) and closing.drop is not None
    assert closing.drop.note == _LONG_NOTE
    # The header, the config's write, the trigger's write, its round's
    # (the notifier is down: DeliveryFailing), then the drop's write: the
    # drop and its closing, each with the note, in three records.
    assert len(_audit_records(m)) == 1 + 1 + 1 + 1 + 3


def test_an_unfinished_write_at_the_tail_is_cut_then_derived_again():
    m, audit = _fragmented()
    m = m.crash()
    *_, last = _audit_records(m)
    m._files[AUDIT].entries.remove(last)  # the crash came before the write's last record
    with _store(m, Clock(1_000), [_hot()], snap._down()) as s:
        assert list(s.audit()) == audit
    assert _audit_records(m)[-1] == last


def test_an_unfinished_write_whose_check_is_gone_is_cut_and_the_next_start_succeeds():
    # The exact sequence: a crash in the middle of the drop's audit
    # write; a restart with a config that lacks the check, so its closing
    # can't be derived again; then a second restart. The torn write is cut
    # like a torn tail, the drop itself is derived again, and the file stays
    # well-formed: every write whole, which the second start checks.
    m, audit = _fragmented()
    m = m.crash()
    del m._files[AUDIT].entries[-1]
    with _store(m, Clock(1_000), [], snap._down()) as s:
        first = list(s.audit())
    m = m.crash()
    with _store(m, Clock(1_000), [], snap._down()) as s:
        assert list(s.audit()) == first
    drop = next(e for e in audit if isinstance(e, OperatorDropEntry))
    assert drop in first
    assert not [e for e in first if isinstance(e, TransitionEntry) and e.lsn == drop.lsn]
    removed = [e for e in first if isinstance(e, CheckRemovedEntry)]
    assert [(r.check, r.lsn > drop.lsn) for r in removed] == [("hot", True)]
    *_, (_, _, payload) = _audit_records(m)
    assert payload[0] == 0  # the last record ends its write


def test_records_of_one_write_are_cut_at_the_chunk_size():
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
    entries = [CheckRemovedEntry(5, "c", "v"), closing]
    stream = encode_write(entries)
    records = write_records(entries)
    assert [len(r) for r in records[:-1]] == [MAX_PAYLOAD_SIZE] * (len(records) - 1)
    assert [r[0] for r in records] == [1] * (len(records) - 1) + [0]
    assert b"".join(r[1:] for r in records) == stream
    assert decode_write(stream) == entries


def test_a_write_deciding_many_alerts_adds_one_audit_record():
    # Group commit (docs/adr/0013): one store write, one audit record,
    # one sync, however many decisions it made; the same for the delivery
    # round, a drop and a retention pass.
    per_host = ThresholdCheck("hot", CPU, 50.0, independent_by=["host"])
    clock = Clock(1_000)
    m = MemoryMedium()
    retention = Retention(ttl_ms=100)
    hosts = [host(f"h{i:02d}") for i in range(50)]
    with _store(m, clock, [per_host], snap._down(), segment_size=1 << 20, retention=retention) as s:
        before = len(_audit_records(m))
        s.append_batch([(h, 1_000, 99.0) for h in hosts])
        # The write's, then its round's: the round is a write of its own, and
        # the notifier being down, it writes a DeliveryFailing.
        assert len(_audit_records(m)) == before + 2
        assert len(_of(s, TransitionEntry)) == 50
        before = len(_audit_records(m))
        s.drop_series(CPU, "all of them")  # 50 closings
        assert len(_audit_records(m)) == before + 1
    m = m.crash()
    before = len(_audit_records(m))
    notifier = snap.Notifier()
    with _store(m, clock, [per_host], notifier, segment_size=1 << 20):
        pass  # the start delivers the 100 owed decisions in one round
    assert len(notifier.sent) == 100
    [(_, _, payload)] = _audit_records(m)[before:]
    # The round and the fact it ends in, delivery working again: one write.
    [round_, restored] = decode_write(payload[1:])
    assert isinstance(round_, DeliveredEntry) and len(round_.delivered.deliveries) == 100
    assert isinstance(restored, DeliveryRestoredEntry) and restored.lsn > round_.lsn


def test_a_retention_pass_is_one_audit_write():
    clock = Clock(1)
    m = MemoryMedium()
    checks = [ThresholdCheck("hot", CPU, 50.0, independent_by=["host"])]
    with _store(
        m, clock, checks, snap._down(), segment_size=32, retention=Retention(ttl_ms=10)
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
        [drop] = _of(s, TtlDropEntry)
        closings = [e for e in _of(s, TransitionEntry) if e.lsn == drop.lsn]
    assert len(closings) == 3


# --- the guard: never behind across a roll -----------------------------------------


def test_a_segment_the_audit_has_not_reached_is_not_deleted():
    m = MemoryMedium()
    log = TenantLog(m, 32, new_log_id=lambda: snap.LOG_A)
    list(log.recover()[1])
    log.finish_recovery()
    log.audit([])
    for t in (1, 2):
        list(log.append_encoded([log.encode([*_defined(t), *_sampled(t)])]))
        log.roll(lambda lsn: snap.empty_snapshot(lsn))
    first = log.segments()[0].start
    forget(log, first)  # its fact durable, as retention writes it
    with pytest.raises(RuntimeError, match="audit"):
        log.delete_segment(first)
    log.audit([])  # nothing to audit in those writes: the audit has reached them
    log.delete_segment(first)
    log.close()


def _defined(t: int) -> list:
    from gregoreo.domain import SeriesDefined

    return [SeriesDefined(SeriesId(t), Labels.of(host(str(t))))]


def _sampled(t: int) -> list:
    from gregoreo.domain import Sample, SampleAppended

    return [SampleAppended(SeriesId(t), Sample(t, 1.0))]


# --- recovery refusals: each leaves the medium as it was -------------------------


def _audited_medium() -> MemoryMedium:
    """A log of LOG_A with a decision, a drop and its closing in the audit, the
    drop's write last (nothing is delivered)."""
    m = MemoryMedium()
    with snap._open(m, [_hot()], snap._down()) as s:
        s.append(host("a"), 1, 99.0)
        s.drop_series({"host": "a"}, "gone")
    return m.crash()


def _append_audit(m: MemoryMedium, *payloads: bytes, rtype: int = RecordType.AUDIT) -> None:
    f = m.open(AUDIT)
    list(f.recover())
    for payload in payloads:
        f.append(rtype, payload)


def _last_entry(m: MemoryMedium):
    """The last entry of the audit's last write."""
    return decode_write(_audit_records(m)[-1][2][1:])[-1]


def test_an_audit_header_of_another_log_is_refused():
    m = _audited_medium()
    m._files[AUDIT].entries[0] = (0, RecordType.AUDIT_HEADER, encode_audit_header(snap.LOG_B))
    snap._refuses(m, "audit log belongs to another log", checks=[_hot()])


def test_an_audit_not_beginning_with_its_header_is_refused():
    m = _audited_medium()
    lsn, _, payload = m._files[AUDIT].entries[0]
    m._files[AUDIT].entries[0] = (lsn, RecordType.AUDIT, payload)
    snap._refuses(m, "audit log does not begin with a header", checks=[_hot()])


def test_a_bad_audit_header_is_refused():
    m = _audited_medium()
    m._files[AUDIT].entries[0] = (0, RecordType.AUDIT_HEADER, b"short")
    snap._refuses(m, "bad audit header", checks=[_hot()])


def test_a_record_of_another_type_in_the_audit_is_refused():
    m = _audited_medium()
    _append_audit(m, b"x", rtype=RecordType.EVENTS)
    snap._refuses(m, "record of type", checks=[_hot()])


def test_source_lsns_going_back_are_refused():
    m = _audited_medium()
    entry = CheckRemovedEntry(1, "hot", "v")
    _append_audit(m, *write_records([entry]))
    snap._refuses(m, "out of order", checks=[_hot()])


def test_a_second_fact_at_one_lsn_is_refused():
    m = _audited_medium()
    source = _last_entry(m).lsn  # the drop's closing
    forced = RetentionEntry(source, _forced())
    _append_audit(m, *write_records([forced]))
    snap._refuses(m, "out of order", checks=[_hot()])


def _forced():
    from gregoreo.domain import RetentionForced

    return RetentionForced(0, 1, "max_disk_bytes", 0)


def test_a_repeated_decision_is_refused():
    m = _audited_medium()
    _, _, payload = _audit_records(m)[-1]
    _append_audit(m, payload)  # the drop's write, again
    snap._refuses(m, "out of order", checks=[_hot()])


@pytest.mark.parametrize(
    "decision",
    [
        CheckRemovedEntry(0, "hot", "v"),  # a closing of a removed check, no config
        TransitionEntry(
            0, "hot", "v", Labels(()), OK, FIRING, 1, Cause.CONFIG, None, None
        ),  # an announcement, no config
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
def test_a_decision_without_the_fact_that_caused_it_is_refused(decision):
    m = _audited_medium()
    end = _wal_end_of_snap(m)
    _append_audit(m, *write_records([snap.dataclasses.replace(decision, lsn=end - 1)]))
    snap._refuses(m, "without the record that caused it", checks=[_hot()])


def test_a_drop_closing_whose_reason_is_not_its_drop_s_is_refused():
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
    snap._refuses(m, "without the record that caused it", checks=[_hot()])


def _wal_end_of_snap(m: MemoryMedium) -> int:
    """The end of the newest segment's last record, read without recovering."""
    newest = max(n for n in m.names() if n.startswith("wal/"))
    lsn, _, payload = m._files[newest].entries[-1]
    return lsn + HEADER_SIZE + len(payload)


def test_an_audit_leading_the_wal_is_refused():
    m = _audited_medium()
    end = _wal_end_of_snap(m)
    _append_audit(m, *write_records([RetentionEntry(end, _forced())]))
    snap._refuses(m, "audit leads the log", checks=[_hot()])


def test_an_unknown_audit_kind_is_refused():
    m = _audited_medium()
    _append_audit(m, encode_audit_record(False, struct.pack("<QBI", 10**6, 0x7F, 1) + b"x"))
    snap._refuses(m, "unknown audit kind", checks=[_hot()])


def test_a_damaged_audit_body_is_refused():
    m = _audited_medium()
    entry = struct.pack("<QBI", 10**6, AuditKind.CHECK_REMOVED, 1) + b"\x05"
    _append_audit(m, encode_audit_record(False, entry))
    snap._refuses(m, "truncated", checks=[_hot()])


def test_a_truncated_audit_record_is_refused():
    m = _audited_medium()
    _append_audit(m, encode_audit_record(False, b"\x01\x02"))
    snap._refuses(m, "truncated audit entry", checks=[_hot()])


def test_an_entry_longer_than_its_write_is_refused():
    m = _audited_medium()
    entry = struct.pack("<QBI", 10**6, AuditKind.CHECK_REMOVED, 5) + b"\x05"
    _append_audit(m, encode_audit_record(False, entry))
    snap._refuses(m, "truncated audit entry", checks=[_hot()])


def test_an_audit_record_with_a_bad_flag_is_refused():
    m = _audited_medium()
    _append_audit(m, b"\x02" + bytes(20))
    snap._refuses(m, "bad audit record flag", checks=[_hot()])


def test_an_entry_cut_where_the_encoder_never_cuts_is_refused():
    m = _audited_medium()
    end = _wal_end_of_snap(m)
    first, rest = write_records([_big_closing(end - 1)])
    _append_audit(m, first[:-1], rest)
    snap._refuses(m, "cut where the encoder never cuts", checks=[_hot()])


def test_an_empty_audit_fragment_is_refused():
    m = _audited_medium()
    _append_audit(m, b"")
    snap._refuses(m, "empty audit record", checks=[_hot()])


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


def test_segments_without_an_audit_log_are_refused():
    m = _audited_medium()
    del m._files[AUDIT]
    snap._refuses(m, "segments without an audit log", checks=[_hot()])


def test_an_audit_log_without_its_header_beside_segments_is_refused():
    m = _audited_medium()
    m._files[AUDIT].entries.clear()
    snap._refuses(m, "audit log without its header", checks=[_hot()])


def test_an_audit_log_without_a_catalog_is_refused():
    m = MemoryMedium()
    _append_audit(m, encode_audit_header(snap.LOG_A), rtype=RecordType.AUDIT_HEADER)
    snap._refuses(m, "audit log without a catalog", checks=[])


def _without_segments(m: MemoryMedium) -> MemoryMedium:
    for name in m.names():
        if name.startswith("wal/"):
            m.delete(name)
    return m


def _configured() -> MemoryMedium:
    """A log of one segment, no samples: the audit holds the config only."""
    m = MemoryMedium()
    with snap._open(m, [_hot()], snap._down()):
        pass
    return m.crash()


def test_an_audit_with_entries_but_no_segments_is_refused():
    # Found in review: the log was created again (segment 0, the audit's
    # cut) before replay found the audit leading it.
    m = _without_segments(_configured())
    snap._refuses(m, "an audit log with entries but no segments", checks=[_hot()])


def test_an_audit_with_entries_beside_a_segment_never_begun_is_refused():
    # A crash creating the log leaves segment 0 without its snapshot, and
    # nothing yet in the audit: with entries there it is damage, refused
    # before the segment is deleted to be created again.
    m = _configured()
    first, *rest = sorted(n for n in m.names() if n.startswith("wal/"))
    for name in rest:
        m.delete(name)
    del m._files[first].entries[1:]  # the header only
    snap._refuses(m, "an audit log with entries but no segments", checks=[_hot()])


def test_an_unfinished_audit_write_but_no_segments_is_refused():
    m = MemoryMedium()
    with snap._open(m, [], snap._down()):
        pass
    m = _without_segments(m.crash())
    _append_audit(m, encode_audit_record(True, bytes(CHUNK)))
    snap._refuses(m, "an audit log with entries but no segments", checks=[])


def test_an_audit_beside_a_catalog_never_finished_is_refused():
    # The audit is created after the first generation's end is durable, so
    # with it there an unfinished one is damage, refused before the
    # generation is deleted as a crash creating the log would be.
    m = MemoryMedium()
    with snap._open(m, [], snap._down()):
        pass
    m = _without_segments(m.crash())
    [name] = [n for n in m.names() if n.endswith(".catalog")]
    del m._files[name].entries[1:]  # the header only, no CATALOG_END
    snap._refuses(m, "no complete catalog generation", checks=[])


def test_a_refused_log_keeps_its_torn_audit_tail():
    m = _audited_medium()
    m.tear(AUDIT)
    _append_audit_raw = m._files[AUDIT].entries
    assert _append_audit_raw[-1] is snap._TORN
    del m._files[AUDIT].entries[0]  # and a damage that refuses it
    snap._refuses(m, "audit log does not begin with a header", checks=[_hot()])


def test_a_torn_audit_tail_is_cut_and_caught_up():
    m = _audited_medium()
    with snap._open(m, [_hot()], snap._down()) as s:
        audit = list(s.audit())
    m = m.crash()
    *_, last = _audit_records(m)
    m._files[AUDIT].entries[-1] = snap._TORN  # the last entry's write was torn
    with snap._open(m, [_hot()], snap._down()) as s:
        assert list(s.audit()) == audit
    assert _audit_records(m)[-1] == last


# --- the readable form ------------------------------------------------------------


def test_entries_refuse_what_the_store_never_decides():
    labels = Labels(())
    with pytest.raises(ValueError):
        TransitionEntry(0, "c", "v", labels, OK, OK, 1, Cause.SAMPLE, None, None)
    with pytest.raises(ValueError):  # a sample's decision without the sample
        TransitionEntry(0, "c", "v", labels, OK, FIRING, 1, Cause.SAMPLE, None, None)
    with pytest.raises(ValueError):  # a drop opening an alert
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
    with pytest.raises(ValueError):  # a NaN decides nothing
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
    with pytest.raises(ValueError):
        DropCause(DropReason.TTL, "a note", Labels(()))
    with pytest.raises(ValueError):
        OperatorDropEntry(0, 0, "", ())
    for count, low, high in ((0, 1, 1), (2, 1, 1), (1, 1, 2), (3, 1, 2), (1, 2, 1)):
        with pytest.raises(ValueError):
            TtlDropEntry(0, 0, count, SeriesId(low), SeriesId(high))


def test_an_audited_closing_needs_its_drop_and_an_operator_drop_its_labels():
    closing = AlertTransition(
        "c", "v", Labels(()), FIRING, OK, 5, 1, SeriesId(1), Labels(()), None, Cause.SERIES_DROPPED
    )
    with pytest.raises(ValueError, match="drop"):
        encode_entry(Audited(5, closing))
    drop = SeriesDropped((SeriesId(1),), DropReason.OPERATOR, "", 0)
    with pytest.raises(ValueError, match="labels"):
        encode_entry(Audited(5, drop))


def test_a_delivery_round_reads_as_it_was_written():
    delivered = Delivered(3, ())
    [record] = write_records([DeliveredEntry(9, delivered)])
    assert decode_write(record[1:]) == [DeliveredEntry(9, delivered)]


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
        (AuditKind.CHECK_REMOVED, encode_body(CheckRemovedEntry(0, "c", "v")) + b"x", "trailing"),
        (AuditKind.SERIES_DROPPED_TTL, bytes(28), "not as we write them"),
        (AuditKind.SERIES_DROPPED_TTL, bytes(27), "bad TTL drop"),
        (99, b"x", "unknown audit kind"),
    ],
)
def test_a_damaged_entry_body_is_corruption(kind, body, match):
    with pytest.raises(WalCorrupted, match=match):
        decode_body(kind, body, 0)


def test_an_entry_a_layout_can_t_hold_is_refused_before_it_is_written():
    entry = TransitionEntry(0, "c", "v", Labels(()), FIRING, OK, -1, Cause.CONFIG, None, None)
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
            Cause.CONFIG,
            None,
            DropCause(DropReason.TTL, "", Labels(())),
        )


# --- HA (docs/adr/0034) ---------------------------------------------------------------


_HA_SAMPLE = DecidingSample(Labels.of({"__name__": "cpu", "gregoreo_cluster": "prod-eu"}), 0.5)


def test_ha_audit_kinds_are_the_ones_the_spec_fixes():
    assert (AuditKind.HA_LEADER_CHANGED, AuditKind.HA_CONFIG_APPLIED) == (7, 8)


@pytest.mark.parametrize(
    ("event", "entry"),
    [
        (
            HaLeaderChanged("prod-eu", "a", "b", 33_000),
            HaLeaderEntry(4096, HaLeaderChanged("prod-eu", "a", "b", 33_000), _HA_SAMPLE),
        ),
        (
            HaLeaderChanged("prod-eu", None, "a", 1_000),
            HaLeaderEntry(4096, HaLeaderChanged("prod-eu", None, "a", 1_000), _HA_SAMPLE),
        ),
        (
            HaConfigApplied(HaConfig(), 1_700_000_000_000),
            HaConfigEntry(4096, HaConfigApplied(HaConfig(), 1_700_000_000_000)),
        ),
        (HaConfigApplied(None, 5), HaConfigEntry(4096, HaConfigApplied(None, 5))),
    ],
)
def test_ha_facts_are_audited_and_read_on_their_own(event, entry):
    # "Why did this alert resolve at 03:12": replica a went silent, b took
    # over at 33 s. The entry says so without the WAL record it came from.
    assert encode_entry(Audited(4096, event, sample=_HA_SAMPLE)) == entry
    [record] = write_records([entry])
    assert decode_write(record[1:]) == [entry]


@pytest.mark.parametrize(
    ("kind", "body", "match"),
    [
        (AuditKind.HA_LEADER_CHANGED, b"\x00" * 5, "truncated leader change"),
        (
            AuditKind.HA_LEADER_CHANGED,
            encode_body(HaLeaderEntry(0, HaLeaderChanged("c", None, "a", 1), _HA_SAMPLE)) + b"x",
            "trailing bytes in audit entry",
        ),
        (
            AuditKind.HA_LEADER_CHANGED,
            struct.pack("<QB", 1, 1) + b"".join(struct.pack("<H", 1) + b"a" for _ in range(3)),
            "not as we write them",
        ),
        (AuditKind.HA_CONFIG_APPLIED, struct.pack("<qB", 0, 3), "bad HA config flag 3"),
        (AuditKind.HA_CONFIG_APPLIED, struct.pack("<qB", 0, 0) + b"x", "trailing bytes"),
    ],
)
def test_a_damaged_ha_entry_is_corruption(kind, body, match):
    with pytest.raises(WalCorrupted, match=match):
        decode_body(kind, body, 0)


def _bits(v: float) -> bytes:
    return struct.pack("<d", v)


_STALENESS = struct.unpack("<d", struct.pack("<Q", 0x7FF0000000000002))[0]


@pytest.mark.parametrize("value", [0.5, _STALENESS], ids=["a value", "a staleness marker"])
def test_ha_leader_entry_round_trips_its_sample(value):
    # Dataclass == is False for NaN, so the value is compared by its bits. A
    # staleness marker that reaches the log can elect a leader (unlike a
    # transition's sample, which a NaN never decides), so the entry keeps NaN
    # and its exact payload. Options were refusing NaN (an audit that can't
    # record a real election) or this.
    change = HaLeaderChanged("prod-eu", "a", "b", 33_000)
    labels = Labels.of({"__name__": "cpu", "gregoreo_cluster": "prod-eu"})
    entry = HaLeaderEntry(7, change, DecidingSample(labels, value))
    [back] = decode_write(encode_write([entry]))
    assert isinstance(back, HaLeaderEntry)
    assert back.change == change
    assert back.sample.labels == labels
    assert _bits(back.sample.value) == _bits(value)
    assert decode_body(AuditKind.HA_LEADER_CHANGED, encode_body(entry), 7).lsn == 7


def test_ha_leader_entry_without_its_sample_is_refused():
    # An entry of the old layout (the WAL payload alone) is damage, never
    # misread: the labels' count is missing, so decoding runs out of bytes.
    # The medium is left as it was.
    m = _audited_medium()
    change = HaLeaderChanged("eu", None, "a", 1)
    old = encode_ha_leader_changed(change)
    entry = struct.pack("<QBI", 10**6, AuditKind.HA_LEADER_CHANGED, len(old)) + old
    _append_audit(m, encode_audit_record(False, entry))
    snap._refuses(m, "truncated", checks=[_hot()])


def test_an_ha_change_handed_over_without_its_sample_is_not_encoded():
    # Why a refusal and not an empty sample: an entry that hides that its cause
    # is unknown is worse than a write that fails loudly (the drop's labels
    # are refused the same way).
    with pytest.raises(ValueError, match="without its sample"):
        encode_entry(Audited(1, HaLeaderChanged("eu", None, "a", 1)))


def test_leader_change_reads_on_its_own_in_the_audit():
    # Written by the store: the change at its own LSN, before the sample it
    # let in and what that sample decided; the HA config applied at the
    # start before it; the delivery round last. Nothing else is needed to
    # read "a leads eu from 1 ms".
    store = _store(MemoryMedium(), Clock(1_000), [_hot()], ha=HaConfig())
    with store as s:
        [lsn] = s.append_batch(
            [({**CPU, "gregoreo_cluster": "eu", "__replica__": "a"}, 1, 99.0)]
        ).lsns
        entries = list(s.audit())
    assert [type(e) for e in entries] == [
        HaConfigEntry,
        ConfigEntry,
        HaLeaderEntry,
        TransitionEntry,
        DeliveredEntry,
    ]
    assert entries[0] == HaConfigEntry(entries[0].lsn, HaConfigApplied(HaConfig(), 1_000))
    change = entries[2]
    # The sample that caused it: the stored labels (the cluster kept, the
    # replica label removed, ADR 0035) and its value.
    assert change == HaLeaderEntry(
        change.lsn,
        HaLeaderChanged("eu", None, "a", 1),
        DecidingSample(Labels.of({**CPU, "gregoreo_cluster": "eu"}), 99.0),
    )
    assert change.lsn < entries[3].lsn == lsn


# --- Problems as facts: quarantine, failing and restored delivery ---------------


def test_problem_audit_kinds_are_the_ones_the_plan_fixes():
    # Stored codes: changing one would change what an existing audit means.
    assert (
        AuditKind.CHECK_QUARANTINED,
        AuditKind.DELIVERY_FAILING,
        AuditKind.DELIVERY_RESTORED,
    ) == (9, 10, 11)


_PROBLEMS = [
    *((q, CheckQuarantinedEntry) for q in QUARANTINED),
    *((f, DeliveryFailingEntry) for f in FAILING),
    *((r, DeliveryRestoredEntry) for r in RESTORED),
]


@pytest.mark.parametrize(("fact", "entry_type"), _PROBLEMS)
def test_problem_facts_are_audited_whole_and_read_on_their_own(fact, entry_type):
    entry = encode_entry(Audited(4096, fact))
    assert entry == entry_type(4096, fact)
    # The body is the fact's own WAL payload, byte for byte: bytes, not
    # events, as a cause's NaN != NaN.
    [record] = write_records([entry])
    [back] = decode_write(record[1:])
    assert encode_body(back) == encode_body(entry)
    assert back.lsn == 4096


def test_a_quarantine_audit_entry_keeps_its_cause_nan_bit_for_bit():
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
        (AuditKind.DELIVERY_FAILING, b"\x00" * 3, "truncated delivery failing"),
        (
            AuditKind.DELIVERY_FAILING,
            encode_body(DeliveryFailingEntry(0, FAILING[1])) + b"x",
            "trailing bytes in delivery failing",
        ),
        (AuditKind.DELIVERY_RESTORED, b"\x00" * 3, "truncated delivery restored"),
        (AuditKind.DELIVERY_RESTORED, b"\x00" * 9, "trailing bytes in delivery restored"),
    ],
)
def test_a_damaged_problem_entry_is_corruption(kind, body, match):
    with pytest.raises(WalCorrupted, match=match):
        decode_body(kind, body, 0)


def test_a_log_holding_problem_facts_recovers_with_their_audit_entries():
    # A log holding problem facts must recover with its audit, so each fact
    # has an audit encoder (docs/adr/0038). The facts are appended through
    # the log API, as the store appends them.
    m = MemoryMedium()
    log = TenantLog(m, 4096, new_log_id=lambda: snap.LOG_A)
    list(log.recover()[1])
    log.finish_recovery()
    # A quarantine failed at LSN 0, below its own (refused otherwise).
    facts = [QUARANTINED[2], FAILING[0], RESTORED[0]]
    recorded = [r for fact in facts for r in log.append(fact)]
    log.audit([Audited(r.lsn, r.event) for r in recorded])
    log.close()

    again = TenantLog(m.crash(), 4096, new_log_id=lambda: snap.LOG_A)
    try:
        _, events = again.recover()
        assert [r.event for r in events] == facts
        assert [(e.lsn, e.fact) for e in again.read_audit()] == [(r.lsn, r.event) for r in recorded]
        assert again.audited_to() == recorded[-1].lsn
    finally:
        again.close()


def test_a_segment_compacted_is_audited_whole_and_read_back():
    from gregoreo.domain import SegmentCompacted

    fact = SegmentCompacted(0, 10, bytes(range(32)), 4321)
    entry = encode_entry(Audited(4096, fact))
    assert entry == SegmentCompactedEntry(4096, fact)
    # Stored code 12: changing it would change what an existing audit means.
    assert AuditKind.SEGMENT_COMPACTED == 12
    assert decode_body(AuditKind.SEGMENT_COMPACTED, encode_body(entry), 4096) == entry


def test_no_name_lives_in_the_code_only_for_the_tests():
    """Tests import what production code uses, from where it lives: an alias
    kept only for the tests (`_Scanner`, `PAGE_RENDERERS`, a re-export of the
    feed's changes from the cache) is code no caller runs and a second name
    for one thing."""
    from gregoreo.application import fragments, series_cache
    from gregoreo.infrastructure import audit_log

    assert not hasattr(audit_log, "_Scanner")
    assert not hasattr(fragments, "PAGE_RENDERERS")
    assert "PAGE_RENDERERS" not in fragments.__all__
    assert not hasattr(series_cache, "Cataloged") and not hasattr(series_cache, "Rolled")
