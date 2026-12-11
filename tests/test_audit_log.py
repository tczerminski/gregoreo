"""The audit log: every domain fact but raw data, kept past retention (docs/adr/0031).

The spec in one line: whatever the WAL ages out, `audit()` still says what
was decided, dropped, configured, forced and delivered, with labels, never
bare IDs; and a crash between the WAL and the audit loses nothing and
repeats nothing.
"""

import typing

import pytest

from gregoreo import open_store
from gregoreo.application import TimeSeriesStore
from gregoreo.config import Retention
from gregoreo.domain import (
    ConfigApplied,
    Delivered,
    DomainEvent,
    DropReason,
    Labels,
    SeriesDropped,
    SeriesId,
    events,
)
from gregoreo.domain.audit import (
    Audited,
    CheckRemovedEntry,
    ConfigEntry,
    DecidingSample,
    DeliveredEntry,
    DropCause,
    OperatorDropEntry,
    RetentionEntry,
    TransitionEntry,
    TtlDropEntry,
)
from gregoreo.domain.checks import (
    AlertTransition,
    Cause,
    CheckRemoved,
    CheckState,
    NOfMCheck,
    ThresholdCheck,
)
from gregoreo.domain.checks.base import STATE_CODE
from gregoreo.infrastructure.audit_log import (
    AUDIT,
    AUDITED,
    CHUNK,
    DATA_EVENTS,
    AuditKind,
    decode_body,
    encode_audit_header,
    encode_audit_record,
    encode_body,
    encode_entry,
    entry_records,
)
from gregoreo.infrastructure.event_log import RecordType
from gregoreo.infrastructure.medium import MemoryMedium
from gregoreo.infrastructure.tenant_log import TenantLog
from gregoreo.infrastructure.wal import HEADER_SIZE, MAX_PAYLOAD_SIZE, WalCorrupted
from tests import test_snapshots as snap
from tests.faults import for_each_failure
from tests.test_drop_series import _store, host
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
    assert closing.drop == DropCause(DropReason.OPERATOR, "decommissioned")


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
        [record] = [r for r in s._log.read() if isinstance(r.event, SeriesDropped)]
    assert entry == TtlDropEntry(record.lsn, 100, 3, SeriesId(1), SeriesId(3))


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
    assert forced and all(f.forced.reason == "max_disk_bytes" for f in forced)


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
            for r in s._log.read()
            if isinstance(r.event, SeriesDropped) and r.event.reason is DropReason.OPERATOR
        ]
        assert Labels.of(host("a")) not in s._registry.labels().values()
        audit = list(s.audit())
    with _store(m.crash(), clock, [_hot()], segment_size=32, retention=retention) as s:
        assert list(s.audit()) == audit
    a = Labels.of(host("a"))
    [fired, closed] = [e for e in audit if isinstance(e, TransitionEntry)]
    assert fired.sample == DecidingSample(a, 99.0)
    assert closed.drop == DropCause(DropReason.OPERATOR, "decommissioned")
    [drop] = [e for e in audit if isinstance(e, OperatorDropEntry)]
    assert drop.labels == (a,)


# --- crashes ------------------------------------------------------------------------

_CONFIGS = {
    "both": lambda: [_hot(), NOfMCheck("flap", CPU, 50.0, 2, 3)],
    "hot": lambda: [_hot()],
}


def _scenario(m: MemoryMedium) -> None:
    """Decisions, a drop, a config change, deliveries (one failing), rolls,
    TTL deletes and a TTL drop, over two starts."""
    clock = Clock(1_000)
    retention = Retention(ttl_ms=50)
    notifier = snap.Notifier(fail_on=(2,))
    with _store(m, clock, _CONFIGS["both"](), notifier, segment_size=200, retention=retention) as s:
        s.append_batch([(host("a"), 1_000, 99.0), (host("b"), 1_000, 99.0)])
        s.append_batch([(host("a"), 1_001, 99.0), (host("b"), 1_001, 10.0)])
        s.drop_series({"host": "a"}, "gone")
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
        config, end = _config_in_force(m), _wal_end(m)
        with _store(m, Clock(1_000), config(), snap._down()) as s:
            assert list(s.audit()) == [e for e in every if e.lsn < end]

    assert for_each_failure(_scenario, check, deletes=True) > 50


def test_a_crash_creating_the_log_leaves_one_audit_header():
    def check(m: MemoryMedium) -> None:
        with _store(m, Clock(0)) as s:
            assert list(s.audit()) == []
        [(_, rtype, _)] = _audit_records(m)
        assert rtype == RecordType.AUDIT_HEADER

    assert for_each_failure(lambda m: _store(m, Clock(0)).close(), check) > 2


def _fragmented() -> tuple[MemoryMedium, list]:
    """A drop closing whose note makes its entry span records (docs/adr/0031)."""
    m, clock = MemoryMedium(), Clock(1_000)
    with _store(m, clock, [_hot()], snap._down()) as s:
        s.append(host("a"), 1, 99.0)
        s.drop_series({"host": "a"}, "n" * (MAX_PAYLOAD_SIZE - 30))
        return m, list(s.audit())


def test_an_entry_too_big_for_a_record_spans_several_and_reads_whole():
    m, audit = _fragmented()
    closing = audit[-1] if isinstance(audit[-1], TransitionEntry) else audit[-2]
    assert closing.drop is not None and len(closing.drop.note) == MAX_PAYLOAD_SIZE - 30
    # The header, then a record per entry, and one more for each of the
    # drop and its closing, the two that carry the note.
    assert len(_audit_records(m)) == 1 + len(audit) + 2


def test_a_crash_inside_a_fragmented_entry_is_completed():
    m, audit = _fragmented()
    m = m.crash()
    *_, last = _audit_records(m)
    m._files[AUDIT].entries.remove(last)  # the crash came before the last fragment
    with _store(m, Clock(1_000), [_hot()], snap._down()) as s:
        assert list(s.audit()) == audit
    assert _audit_records(m)[-1] == last


def test_records_of_one_entry_are_cut_at_the_chunk_size():
    entry = TransitionEntry(
        7,
        "hot",
        "v",
        Labels(()),
        FIRING,
        OK,
        1,
        Cause.SERIES_DROPPED,
        None,
        DropCause(DropReason.OPERATOR, "x" * 0xFFFF),
    )
    body = encode_body(entry)
    records = entry_records(entry)
    assert [len(r) for r in records[:-1]] == [MAX_PAYLOAD_SIZE] * (len(records) - 1)
    assert b"".join(r[9:] for r in records) == body


# --- the guard: never behind across a roll -----------------------------------------


def test_a_segment_the_audit_has_not_reached_is_not_deleted():
    m = MemoryMedium()
    log = TenantLog(m, 32, new_log_id=lambda: snap.LOG_A)
    list(log.recover()[1])
    log.audit([])
    for t in (1, 2):
        list(log.append_encoded([log.encode([*_defined(t), *_sampled(t)])]))
        log.roll(lambda lsn: snap.empty_snapshot(lsn))
    first = log.segments()[0].start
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
    """A log of LOG_A with a decision, a drop and its closing in the audit."""
    m = MemoryMedium()
    with snap._open(m, [_hot()], snap.Notifier()) as s:
        s.append(host("a"), 1, 99.0)
        s.drop_series({"host": "a"}, "gone")
    return m.crash()


def _append_audit(m: MemoryMedium, *payloads: bytes, rtype: int = RecordType.AUDIT) -> None:
    f = m.open(AUDIT)
    list(f.recover())
    for payload in payloads:
        f.append(rtype, payload)


def _last_entry(m: MemoryMedium) -> tuple[int, int, bytes]:
    return _audit_records(m)[-1]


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
    _append_audit(m, *entry_records(entry))
    snap._refuses(m, "out of order", checks=[_hot()])


def test_a_second_fact_at_one_lsn_is_refused():
    m = _audited_medium()
    lsn, _, payload = _last_entry(m)  # the drop's closing
    source = int.from_bytes(payload[:8], "little")
    forced = RetentionEntry(source, _forced())
    _append_audit(m, *entry_records(forced))
    snap._refuses(m, "out of order", checks=[_hot()])


def _forced():
    from gregoreo.domain import RetentionForced

    return RetentionForced(0, 1, "max_disk_bytes", 0)


def test_a_repeated_decision_is_refused():
    m = _audited_medium()
    _, _, payload = _last_entry(m)
    _append_audit(m, payload)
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
            DropCause(DropReason.TTL, ""),
        ),  # a drop's closing, no drop
    ],
)
def test_a_decision_without_the_fact_that_caused_it_is_refused(decision):
    m = _audited_medium()
    end = _wal_end_of_snap(m)
    _append_audit(m, *entry_records(snap.dataclasses.replace(decision, lsn=end - 1)))
    snap._refuses(m, "without the record that caused it", checks=[_hot()])


def test_a_drop_closing_whose_reason_is_not_its_drop_s_is_refused():
    m = _audited_medium()
    _, _, payload = _last_entry(m)
    source = int.from_bytes(payload[:8], "little")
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
        DropCause(DropReason.OPERATOR, "another note"),
    )
    _append_audit(m, *entry_records(closing))
    snap._refuses(m, "without the record that caused it", checks=[_hot()])


def _wal_end_of_snap(m: MemoryMedium) -> int:
    """The end of the newest segment's last record, read without recovering."""
    newest = max(n for n in m.names() if n.startswith("wal/"))
    lsn, _, payload = m._files[newest].entries[-1]
    return lsn + HEADER_SIZE + len(payload)


def test_an_audit_leading_the_wal_is_refused():
    m = _audited_medium()
    end = _wal_end_of_snap(m)
    _append_audit(m, *entry_records(RetentionEntry(end, _forced())))
    snap._refuses(m, "audit leads the log", checks=[_hot()])


def test_an_unknown_audit_kind_is_refused():
    m = _audited_medium()
    _append_audit(m, encode_audit_record(10**6, 0x7F, b"x"))
    snap._refuses(m, "unknown audit kind", checks=[_hot()])


def test_a_damaged_audit_body_is_refused():
    m = _audited_medium()
    _append_audit(m, encode_audit_record(10**6, AuditKind.CHECK_REMOVED, b"\x05"))
    snap._refuses(m, "truncated", checks=[_hot()])


def test_a_truncated_audit_record_is_refused():
    m = _audited_medium()
    _append_audit(m, b"\x01\x02")
    snap._refuses(m, "truncated audit record", checks=[_hot()])


def test_an_unfinished_entry_followed_by_another_is_refused():
    m = _audited_medium()
    end = _wal_end_of_snap(m)
    first, *_ = entry_records(_big_closing(end - 2))
    _append_audit(m, first, *entry_records(CheckRemovedEntry(end - 1, "x", "v")))
    snap._refuses(m, "unfinished", checks=[_hot()])


def test_an_entry_cut_where_the_encoder_never_cuts_is_refused():
    m = _audited_medium()
    end = _wal_end_of_snap(m)
    first, rest = entry_records(_big_closing(end - 1))
    _append_audit(m, first[:-1], rest)
    snap._refuses(m, "cut where the encoder never cuts", checks=[_hot()])


def test_an_empty_audit_fragment_is_refused():
    m = _audited_medium()
    _append_audit(m, encode_audit_record(10**6, AuditKind.CHECK_REMOVED, b""))
    snap._refuses(m, "empty audit fragment", checks=[_hot()])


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
        DropCause(DropReason.OPERATOR, "x" * CHUNK),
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
            DropCause(DropReason.TTL, ""),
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
        DropCause(DropReason.TTL, "a note")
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
    [record] = entry_records(DeliveredEntry(9, delivered))
    assert record[8] == AuditKind.DELIVERED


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
        DropCause(DropReason.TTL, ""),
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
            DropCause(DropReason.TTL, ""),
        )


def test_a_log_that_deletes_nothing_keeps_no_audit(tmp_path):
    # docs/adr/0031: the single-file WAL keeps every fact in its own records.
    with open_store(tmp_path / "wal", [_hot()]) as s:
        s.append(host("a"), 1, 99.0)
        assert list(s.audit()) == []
    assert sorted(p.name for p in tmp_path.iterdir()) == ["wal"]
