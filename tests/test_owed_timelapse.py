"""What is owed outlives the segments it was decided in.

A receiver is down for a day. The alerts it was not told of were decided in segments that
have been compacted and then deleted by retention, so only the snapshot at the head of each
new segment says that they are owed. Then the receiver is back, and each is accepted by its
name: none is lost with its segment, and none is told twice after a restart.
"""

import dataclasses

import pytest

from gregoreo.facts.domain import Labels
from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.delivery import NotificationName, ReportedDelivery
from gregoreo.facts.infrastructure import snapshot_codec
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from tests.medium_tools import segment_start, segments
from tests.restart_tools import snapshot_now
from tests.stores import compact_inline, open_test_store
from tests.test_reported_deliveries import ALICE, Taking, not_owed, refusals
from tests.test_retention import Clock

MINUTE = 60_000
HOUR = 60 * MINUTE
START = 1_796_990_400_000
TTL = 3 * HOUR

# One owed alert in a snapshot: KIND, CHECK, VERSION, the group {host}, the states, the cause,
# LSN, time, series, a flag and the value, and the labels {__name__, host} of the series.
_HOST = 2 + 4 + 2 + 4
OWED_BYTES = 1 + (2 + 3) + (2 + 16) + (4 + _HOST) + (3 + 8 + 8 + 8 + 1 + 8) + (4 + 15 + _HOST)


def _check() -> Check:
    return Check("cpu", {"__name__": "cpu"}, 0.9, independent_by=["host"])


def _host(n: int) -> dict[str, str]:
    return {"__name__": "cpu", "host": f"h{n:03}"}


def _lapse(alerts: int, hours: int) -> None:
    clock, medium = Clock(START), MemoryMedium()

    def opened() -> TimeSeriesStore:
        return open_test_store(
            medium, [_check()], Taking(), clock, retention=Retention(TTL), segment_size=16 * 1024
        )

    def owed() -> list[NotificationName]:
        return [NotificationName.of(notification) for notification in store.owed]

    store = opened()
    lsns = store.append_batch([(_host(n), START, 1.0) for n in range(alerts)]).lsns
    names = []
    for n, lsn in enumerate(lsns):
        assert lsn is not None
        names.append(
            NotificationName("cpu", _check().version, Labels.of({"host": f"h{n:03}"}), lsn)
        )
    assert owed() == names
    compactions = 0
    for minute in range(1, hours * 60 + 1):
        # The hosts go on, and stay above the threshold: nothing more is decided.
        clock.now = START + minute * MINUTE
        store.append_batch([(_host(n), clock.now, 1.0) for n in range(alerts)])
        while compact_inline(store) is not None:
            compactions += 1
        if minute % 60 == 0:
            # Every hour a few are told, never the oldest, and `ingest` starts again.
            told = names[-2:]
            reports = [ReportedDelivery(name, clock.now, (ALICE,)) for name in told]
            if len(names) > alerts // 2:
                assert store.report_delivered(reports) == []
                names = names[:-2]
            store.close()
            medium = medium.crash()
            store = opened()
            assert owed() == names, f"hour {minute // 60}"
    # It met what it is for: every segment that held a decision is gone.
    assert compactions > hours // 2
    assert segment_start(segments(medium)[0]) > names[-1].lsn, "retention left the decisions"
    snapshot = snapshot_now(store)
    with_owed = sum(map(len, snapshot_codec.encode(snapshot)))
    without = sum(map(len, snapshot_codec.encode(dataclasses.replace(snapshot, owed=()))))
    each = (with_owed - without) / len(names)
    print(f"\n{len(names)} owed: {with_owed} B of snapshot, {each:.1f} B for each owed")
    assert each == OWED_BYTES
    # The receiver is back. The newest goes first: order is the sender's affair.
    reports = [ReportedDelivery(name, clock.now, (ALICE,)) for name in reversed(names)]
    assert store.report_delivered(reports) == []
    assert (store.owed, store.problems()) == ((), ())
    assert refusals(store.report_delivered(reports)) == not_owed(*range(len(names)))
    for _ in range(2):
        store.close()
        medium = medium.crash()
        store = opened()
        assert (store.owed, store.problems()) == ((), ())
    store.close()


def test_what_is_owed_outlives_its_segments() -> None:
    _lapse(alerts=20, hours=8)


@pytest.mark.timelapse
def test_a_backlog_of_two_days_outlives_its_segments() -> None:
    _lapse(alerts=300, hours=48)
