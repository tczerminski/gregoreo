"""What a projection subscribed late is told: the facts the store told the same sort of
projection as it went, of every kind a log can hold.

The dispatch and the warm-up choose who hears of a fact each by a rule of its own, so a kind
may be kept from the checks by one and handed to them by the other. A check that decided by
such a fact would then decide otherwise for having been added later. One log here holds a
fact of every kind, and the kinds are read from the audit's own list of them
(tests/test_audit_log.py holds that list to be every event), so a new kind fails here until
the log below has one, and then until both rules agree on it.
"""

from collections.abc import Callable

import pytest

from gregoreo.facts.domain.audit import DATA_EVENTS
from gregoreo.facts.domain.checks import AlertTransition, Check, CheckClosing
from gregoreo.facts.domain.checks.definition import CheckDefined, CheckRemoved
from gregoreo.facts.domain.scraping import ScrapersConfig
from gregoreo.facts.infrastructure.audit_log import AUDITED
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.ingest import open_memory_store
from tests.check_facts import AT, UP
from tests.delivering import report_all
from tests.stores import (
    append_reported,
    compact_inline,
    delete_oldest,
    log_of,
    open_test_store,
    writer_of,
)
from tests.test_routing import (
    CPU_A,
    CPU_B,
    FAILED,
    QUARANTINED,
    RESTORED,
    Told,
    ToldCheck,
    ToldDecider,
    ToldObserver,
)

# The audit has two decisions besides, which are derived and never in the log.
KINDS = (set(AUDITED) | DATA_EVENTS) - {AlertTransition, CheckClosing}

SORTS: dict[str, Callable[[str], Told | ToldCheck]] = {
    "plain": lambda _: Told(),
    "observer": lambda _: ToldObserver(),
    "check": ToldCheck,
    "check that names no series": lambda name: ToldDecider(name, absent=True),
}


@pytest.fixture(scope="module")
def log() -> MemoryMedium:
    """A log with a fact of every kind in the segments a start replays. Only asked: each
    test starts on a copy."""
    m = MemoryMedium()
    with open_test_store(m, segment_size=300) as store:
        for t in range(1, 40):  # closed segments, to compact one and to delete one
            store.append(CPU_B, t, 0.1)
    cpu = Check("cpu", {"__name__": "cpu"}, 0.9)
    with open_test_store(m, [cpu], scrapers=ScrapersConfig()) as store:
        store.append({**CPU_A, "gregoreo_cluster": "eu", "__replica__": "a"}, 50, 1.0)
        assert len(report_all(store)) == 1
        store.drop_series(CPU_A, "gone")
        assert compact_inline(store) == 0
        delete_oldest(writer_of(store))
        # What the store writes on a failure, or not yet at all.
        log_of(store).append(FAILED)
        log_of(store).append(QUARANTINED)
        log_of(store).append(RESTORED)
        definition = append_reported(log_of(store), CheckDefined.of(UP, AT))
        removal = CheckRemoved(definition.event.check, definition.event.version, AT + 1)
        append_reported(log_of(store), removal, definition.lsn)
    return m


@pytest.mark.parametrize("sort", SORTS)
def test_what_is_told_late_is_what_was_told_live(log: MemoryMedium, sort: str) -> None:
    every, live, late = Told(), SORTS[sort]("live"), SORTS[sort]("late")
    with open_memory_store(log.crash(), [every, live], scrapers=ScrapersConfig()) as store:
        store.append(CPU_B, 60, 1.0)
        store.subscribe(late)
        assert store.quarantined == ()
    assert {type(entry.event) for entry in every.entries} == KINDS
    # The kinds first: a failure then names the one the two rules differ on.
    assert {type(entry.event) for entry in late.entries} == {
        type(entry.event) for entry in live.entries
    }
    assert late.entries == live.entries
