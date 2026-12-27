"""What a restart owes: every notification decided, less those whose last record says it went.

A restart decides again what the log says was decided, and then takes away the names of
what was delivered. Here are the logs in which a name delivered is not one owed (a check no
config lists any more, a check nobody configured, a name delivered twice), a delivery cut in
two by a crash, and a power cut at every write and every system call of a report.
"""

import dataclasses
import itertools
import struct
import zlib
from collections.abc import Callable
from pathlib import Path

import pytest

from gregoreo.facts.domain import (
    CheckRemoved,
    Delivered,
    Delivery,
    DomainEvent,
    Receipt,
    Recorded,
)
from gregoreo.facts.domain.checks import AlertChanged, Check
from gregoreo.facts.domain.checks.definition import CheckDefined
from gregoreo.facts.domain.delivery import NotificationName
from gregoreo.facts.domain.owed import AuditedNotification, Owed, audited
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.facts.infrastructure.medium import Medium, MemoryMedium, SimulatedCrash
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest.application import TimeSeriesStore
from tests import restart_tools
from tests.delivered_bytes import delivery_bytes, labels_bytes, payload_of, text
from tests.disk_faults import CachingOps, for_each_syscall_failure
from tests.faults import for_each_failure
from tests.medium_tools import files
from tests.restart_tools import down
from tests.stores import (
    copied,
    disk_events,
    holds,
    log_of,
    memory_events,
    open_test_store,
    whole_records,
)
from tests.test_reported_deliveries import (
    ALICE,
    FIRING,
    Taking,
    cpu,
    facts,
    firing,
    host,
    names,
    opened,
    owing,
    sent,
)

# Sixteen receipts of four full fields: more than a record, so a delivery in two parts.
MOST = tuple(Receipt(f"{i:02}" + "x" * 1_022, *["y" * 1_024] * 3) for i in range(16))


@pytest.fixture
def medium() -> MemoryMedium:
    return MemoryMedium()


def closed_at(medium: MemoryMedium, check: Check) -> NotificationName:
    """The name of `check`'s closing by the newest removal of the log."""
    [*_, removal] = [
        r.lsn for r in memory_events(copied(medium)) if isinstance(r.event, CheckRemoved)
    ]
    return NotificationName(check.name, check.version, None, removal)


def _with_payload(
    medium: MemoryMedium,
    file: str,
    rtype: RecordType,
    change: Callable[[bytes, int], bytes],
    lsn: int,
) -> None:
    """The one record of `rtype` in `file` holds what `change` makes of it for `lsn`, with a
    right checksum."""
    entries = medium.content(file)
    [at] = [i for i, (_, one, _) in enumerate(whole_records(medium, file)) if one == rtype]
    own, _, payload = whole_records(medium, file)[at]
    entries[at] = (own, rtype, change(payload, lsn))
    medium.replace(file, entries, base_of(file))


def test_a_delivery_of_a_check_no_config_lists_any_more_is_passed_over(
    medium: MemoryMedium,
) -> None:
    with opened(medium) as store:
        [a, b] = owing(store, "a", "b")
        store.report_delivered([sent(a)])
    # Without the check nothing decides `a` or `b` again: the log's delivery names nothing
    # owed. The closing is owed, for whoever heard of either.
    with opened(medium := medium.crash(), []) as store:
        closing = closed_at(medium, cpu())
        assert closing.lsn > b.lsn
        assert names(store) == [closing]
    with opened(medium := medium.crash(), []) as store:
        assert names(store) == [closing]
        store.report_delivered([sent(closing)])
    # The check comes back, and its alerts are announced anew: neither `a` nor the
    # closing, which are delivered, nor `b`, which the closing superseded.
    with opened(medium := medium.crash()) as store:
        [*_, again] = [r for r in memory_events(copied(medium)) if holds(r, CheckDefined)]
        assert names(store) == [firing("a", again.lsn), firing("b", again.lsn)]


@pytest.mark.parametrize("receipts", [(ALICE,), ()], ids=["told", "nobody"])
def test_a_delivery_of_a_check_added_while_running_is_passed_over(
    medium: MemoryMedium, receipts: tuple[Receipt, ...]
) -> None:
    # No fact defines the check, so the log has none to end: nothing is owed of it at a start
    # without it, and its delivery names an alert that nobody decided.
    with opened(medium, []) as store:
        store.subscribe(cpu())
        [a, b] = owing(store, "a", "b")
        assert names(store) == [a, b]
        store.report_delivered([sent(a, *receipts)])
    before = files(medium := medium.crash())
    with opened(medium, []) as store:
        assert names(store) == []
    assert files(medium) == before


@pytest.mark.parametrize(("durable", "told"), [(0, False), (1, False), (2, True)])
def test_the_leading_part_of_a_delivery_tells_nobody_of_the_alert(
    medium: MemoryMedium, durable: int, *, told: bool
) -> None:
    # A crash between the two records of one delivery. Until the last part is in the log the
    # notification is not delivered, so it is owed still.
    with opened(medium) as store:
        [a] = owing(store, "a")
        medium.fail_after(durable + 1)
        with pytest.raises(SimulatedCrash):
            store.report_delivered([sent(a, *MOST)])
    medium = medium.crash()
    parts = [
        one for fact in facts(medium) if isinstance(fact, Delivered) for one in fact.deliveries
    ]
    assert [one.last for one in parts] == [False, True][:durable]
    with opened(medium) as store:
        assert names(store) == ([] if told else [a])


def test_a_name_delivered_twice_is_delivered_once(medium: MemoryMedium) -> None:
    # A log no store writes, as the second is refused, but which a reader may meet.
    with opened(medium) as store:
        [a, b] = owing(store, "a", "b")
        store.report_delivered([sent(a, ALICE)])
        log_of(store).append(Delivered((Delivery(a, FIRING, 9, ()),)))
    medium = medium.crash()
    for _ in range(2):
        with opened(medium, [cpu()]) as store:
            assert names(store) == [b]
        medium = medium.crash()


def test_a_log_whose_delivery_names_an_lsn_over_an_i64_is_refused_as_it_is(
    medium: MemoryMedium,
) -> None:
    def forged(_: bytes, lsn: int) -> bytes:
        name = dataclasses.replace(a, lsn=lsn)
        return payload_of([delivery_bytes(Delivery(name, FIRING, 500, (ALICE,)))])

    # Its checksum is right, so only its meaning is wrong. Were it taken, the start would go
    # well and the next snapshot, which keeps an alert's LSN in an i64, would never be written.
    with opened(medium) as store:
        [a] = owing(store, "a")
        store.report_delivered([sent(a, ALICE)])
    medium = medium.crash()
    [segment] = [name for name in medium.names() if name.startswith("wal/")]
    for lsn in (2**63, 2**64 - 1):
        _with_payload(medium, segment, RecordType.DELIVERED, forged, lsn)
        restart_tools.refuses(medium, "LSN", checks=[cpu()])


def test_a_log_whose_snapshot_owes_from_an_lsn_over_an_i64_is_refused_as_it_is(
    medium: MemoryMedium,
) -> None:
    def forged(payload: bytes, lsn: int) -> bytes:
        version, _, _ = struct.unpack_from("<BQI", payload)
        body = bytearray(payload[13:])
        assert a.group is not None
        # CHECK, VERSION and GROUP of the first one owed, FROM|TO|CAUSE, then its LSN.
        before = text(a.check) + text(a.version) + labels_bytes(a.group)
        at = body.index(before) + len(before) + 3
        assert struct.unpack_from("<q", body, at) == (a.lsn,)
        struct.pack_into("<Q", body, at, lsn)
        return struct.pack("<BQI", version, len(body), zlib.crc32(body)) + body

    with open_test_store(medium, [cpu()], down(), segment_size=512) as store:
        [a] = owing(store, "a")
        for at in range(2, 60):
            store.append(host("b"), at, 0.1)
    medium = medium.crash()
    newest = max(name for name in medium.names() if name.startswith("wal/"))
    for lsn in (2**63, 2**64 - 1):
        copy = copied(medium)
        _with_payload(copy, newest, RecordType.SNAPSHOT, forged, lsn)
        restart_tools.refuses(copy, "owed", checks=[cpu()], segment_size=512)


def test_what_went_out_beside_a_failure_is_not_sent_again_after_a_restart(
    medium: MemoryMedium,
) -> None:
    # Two checks decide at one LSN; the first notification goes out and the second fails.
    checks = [Check("a", {"__name__": "cpu"}, 0.9), cpu()]
    first = Taking(1)
    with opened(medium, checks, first) as store:
        store.append(host("x"), 1, 1.0)
        [left] = names(store)
        assert [name.lsn for name in first.told] == [left.lsn]
    again = Taking(9)
    checks = [Check("a", {"__name__": "cpu"}, 0.9), cpu()]
    with opened(medium.crash(), checks, again):
        assert again.told == [left]


# --- a power cut anywhere in a report -------------------------------------------------------


def _decided(recorded: list[Recorded[DomainEvent]]) -> list[NotificationName]:
    """What the log says the check decided."""
    return [
        NotificationName(r.event.check, r.event.version, r.event.group, r.cause)
        for r in recorded
        if isinstance(r.event, AlertChanged) and r.cause is not None
    ]


def _delivered(recorded: list[Recorded[DomainEvent]]) -> set[NotificationName]:
    """The names whose last part the log holds."""
    return {
        one.name
        for r in recorded
        if isinstance(r.event, Delivered)
        for one in r.event.deliveries
        if one.last
    }


def _report(store: TimeSeriesStore) -> None:
    """Four owed, reported at once: two in one record each, and two that no record holds."""
    owed = names(store)
    assert len(owed) == 4
    a, b, c, d = owed
    assert store.report_delivered([sent(a), sent(b, *MOST), sent(c, *MOST), sent(d)]) == []


def _holds(store: TimeSeriesStore, recorded: list[Recorded[DomainEvent]]) -> int:
    """That `store` owes what the log it started from leaves, and so does a reader of its
    audit; how many that is."""
    delivered = _delivered(recorded)
    expected = [name for name in _decided(recorded) if name not in delivered]
    assert names(store) == expected
    reader = Owed[AuditedNotification]()
    for entry in store.audit():
        audited(reader, entry, lambda told: told)
    assert [name for name, _ in reader] == expected
    return len(expected)


def _open(medium: Medium) -> TimeSeriesStore:
    return open_test_store(medium, [cpu()], Taking(), lambda: 7)


def test_a_crash_at_any_write_of_a_report_owes_what_it_did_not_tell() -> None:
    prepared = MemoryMedium()
    with _open(prepared) as store:
        owing(store, "a", "b", "c", "d")
    left: list[int] = []

    def scenario(medium: MemoryMedium) -> None:
        for name in prepared.names():
            medium.replace(name, prepared.content(name), base_of(name))
        store = _open(medium)
        _report(store)
        store.close()

    def check(medium: MemoryMedium) -> None:
        recorded = memory_events(copied(medium))
        for _ in range(2):  # and so does the restart after that one
            with _open(medium) as store:
                left.append(_holds(store, recorded))
            medium = medium.crash()

    writes = for_each_failure(scenario, check)
    # At least three records of deliveries, the problem closed, and the audit of them.
    assert writes >= 3 + 1 + 1
    # The report was cut before, between and after its records.
    assert left == sorted(left, reverse=True)
    assert (left[0], left[-1]) == (4, 0)
    assert len(set(left)) >= 3


def test_a_power_cut_at_any_system_call_of_a_report_owes_what_it_did_not_tell() -> None:
    left: set[int] = set()

    def scenario(ops: CachingOps) -> None:
        with (
            DiskMedium(ops.root, base_of, ops=ops) as medium,
            _open(medium) as store,
        ):
            owing(store, "a", "b", "c", "d")
            _report(store)

    def check(root: Path) -> None:
        recorded = disk_events(root)
        with DiskMedium(root, base_of) as medium, _open(medium) as store:
            left.add(_holds(store, recorded))

    for_each_syscall_failure(scenario, check)
    assert {0, 4} < left


def test_the_report_of_the_sweeps_is_several_records(medium: MemoryMedium) -> None:
    with _open(medium) as store:
        owed = owing(store, "a", "b", "c", "d")
        _report(store)
    parts = [
        [(one.name, one.last) for one in fact.deliveries]
        for fact in facts(medium)
        if isinstance(fact, Delivered)
    ]
    a, b, c, d = owed
    assert len(parts) >= 3
    whole = [name for name, last in itertools.chain(*parts) if last]
    assert whole == [a, b, c, d]
    cut = [name for name, last in itertools.chain(*parts) if not last]
    assert cut == [b, c]
