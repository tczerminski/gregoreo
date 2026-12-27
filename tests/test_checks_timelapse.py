"""A definition over simulated weeks: written once, and in force long after its record went.

The log rolls, is compacted and forgets what is past its TTL, `ingest` restarts, and one of
two checks is changed on the way. What is in force comes from the snapshots alone by then;
the audit, which is never deleted, keeps every byte it had.
"""

import pytest

from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from gregoreo.verify import verify_log
from tests.check_facts import CPU_80_IDENTITY, CPU_90_IDENTITY, UP_IDENTITY
from tests.definitions_kept import InForce, Kept, cpu, up
from tests.medium_tools import files, segments, snapshot_of
from tests.stores import compact_inline, open_test_store
from tests.test_retention import Clock

MINUTE = 60_000
HOUR = 60 * MINUTE
DAY = 24 * HOUR
START = 1_796_990_400_000


def _identities(in_force: InForce) -> list[str]:
    return [entry.event.identity for entry in in_force.values()]


def _lapse(days: int, every: int, restarts: int, ttl: int) -> None:
    """A sample `every` minutes, a restart every `restarts` hours, and `cpu_high` changed at
    half time."""
    clock, medium = Clock(START), MemoryMedium()

    def opened(threshold: float) -> TimeSeriesStore:
        checks = [up(), cpu(threshold)]
        return open_test_store(
            medium, checks, None, clock, retention=Retention(ttl), segment_size=2 * 1024
        )

    store, compactions, below = opened(90.0), 0, 0
    defined = Kept.of(medium).in_force
    assert _identities(defined) == [CPU_90_IDENTITY, UP_IDENTITY]
    snapshots = [{}, defined]  # what the newest may hold: none before the first roll
    audit = medium.content(AUDIT)
    for minute in range(every, days * 24 * 60 + 1, every):
        clock.now = START + minute * MINUTE
        # Never above a threshold, so the audit has nothing to say but the store's own acts.
        store.append_batch(
            [({"__name__": "up", "host": f"h{host}"}, clock.now, 0.25) for host in range(4)]
        )
        store.roll_and_retain()
        while compact_inline(store) is not None:
            compactions += 1
        if minute == days * 12 * 60:
            store.close()
            store = opened(80.0)
            changed = Kept.of(medium).in_force
            assert _identities(changed) == [CPU_80_IDENTITY, UP_IDENTITY]
            assert changed["up"] == defined["up"]
            defined = changed
            snapshots.append(changed)
        elif minute % (restarts * 60) == 0:
            store.close()
            before = files(medium)
            store = opened(90.0 if CPU_90_IDENTITY in _identities(defined) else 80.0)
            assert files(medium) == before
        if minute % 60 == 0:
            assert store.snapshot(1 << 40).definitions == defined
            assert snapshot_of(medium, segments(medium)[-1]).definitions in snapshots
            if minute % (24 * 60) == 12 * 60:
                snapshots = [defined]  # it has rolled many times since the last change
            # Whatever retention deleted, the audit only ever grew.
            grown = medium.content(AUDIT)
            assert grown[: len(audit)] == audit
            audit = grown
            below += min(entry.lsn for entry in defined.values()) < Kept.of(medium).first.lsn
    store.close()
    assert compactions > days
    assert below > days  # hours in which a definition in force was older than the log
    kept = Kept.of(medium)
    assert kept.in_force == kept.in_force_by_audit == defined
    assert min(entry.lsn for entry in defined.values()) < kept.first.lsn
    verify_log(medium, None)


def test_a_definition_over_two_days_of_rolls_compaction_and_retention() -> None:
    _lapse(days=2, every=20, restarts=7, ttl=6 * HOUR)


@pytest.mark.timelapse
def test_a_definition_over_two_weeks_of_rolls_compaction_and_retention() -> None:
    _lapse(days=14, every=5, restarts=11, ttl=DAY)
