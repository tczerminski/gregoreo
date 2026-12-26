"""A definition written again while it is held: the later record counts, for everyone.

`ingest` writes none that it holds, so these logs are by the log's own writer. The bytes of the
two are the same but for the time, so what is in force does not change, only the record that
says so. That is one rule or a disagreement: a reader that kept the first LSN would refuse the
snapshots of a store that takes the last (docs/adr/0085).
"""

from functools import partial
from pathlib import Path

import pytest

from gregoreo.facts.domain import Recorded
from gregoreo.facts.domain.checks.definition import CheckDefined
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.verify import verify_log
from tests.check_facts import AT, CPU_90, CPU_90_IDENTITY, UP, UP_IDENTITY
from tests.definitions_in_force import (
    Fact,
    InForce,
    append_fact,
    config_of,
    snapshot_at,
    state_of,
)
from tests.definitions_kept import Kept, cpu, up
from tests.log_tools import recovered, refused_as_found, verify_refuses
from tests.medium_tools import files, segments, snapshot_of
from tests.readers import answer_of, caught_up, page_of, query_of
from tests.stores import copied, holds, open_test_store

AGAIN = AT + 9
CONFIG = config_of(CPU_90, UP)
# The facts, and None where the log rolls.
LOGS: dict[str, list[Fact | None]] = {
    "before the config": [(CPU_90, AT), (UP, AT), (CPU_90, AGAIN), CONFIG],
    "after the config": [(CPU_90, AT), (UP, AT), CONFIG, (CPU_90, AGAIN)],
    "after a roll": [(CPU_90, AT), (UP, AT), CONFIG, None, (CPU_90, AGAIN)],
    "on both sides of a roll": [
        (CPU_90, AT),
        (UP, AT),
        CONFIG,
        (CPU_90, AT + 5),
        None,
        (CPU_90, AGAIN),
    ],
}
logs = pytest.mark.parametrize("facts", LOGS.values(), ids=LOGS.keys())


def _write(medium: MemoryMedium | DiskMedium, facts: list[Fact | None]) -> list[int]:
    """The log and its audit; the LSNs of the records of `CPU_90`."""
    log, live, lsns = recovered(medium, 1), InForce(), []
    for fact in facts:
        if fact is None:
            assert log.roll(live.snapshot)
            continue
        for entry in append_fact(log, fact):
            live.met(entry)
            if holds(entry, CheckDefined) and entry.event.identity == CPU_90_IDENTITY:
                lsns.append(entry.lsn)
    log.close()
    assert len(lsns) > 1
    return lsns


@logs
def test_the_store_and_its_snapshot_take_the_later_record(facts: list[Fact | None]) -> None:
    medium = MemoryMedium()
    later = Recorded(_write(medium, facts)[-1], CheckDefined.of(CPU_90, AGAIN))
    before = files(medium)
    checks = [cpu(90.0), up()]
    with open_test_store(medium, checks, None, lambda: AT + 20, segment_size=1) as store:
        assert files(medium) == before  # held, so not written once more
        held = store.snapshot(1 << 40).definitions
        assert held[CPU_90_IDENTITY] == later
        rolled = len(segments(medium))
        store.append({"__name__": "up"}, AT + 20, 0.1)
        store.roll_and_retain()
        assert len(segments(medium)) == rolled + 1
        assert snapshot_of(medium, segments(medium)[-1]).definitions == held
    with open_test_store(medium, checks, None, lambda: AT + 21) as store:
        assert store.snapshot(1 << 40).definitions == held
    verify_log(medium, None)


@logs
def test_a_reader_holds_the_next_snapshot_to_the_later_record(facts: list[Fact | None]) -> None:
    medium = MemoryMedium()
    lsns = _write(medium, facts)
    config, definitions = state_of(medium, full_read=True)
    assert definitions[CPU_90_IDENTITY].lsn == lsns[-1]

    def rolled(lsn: int, at: int) -> MemoryMedium:
        """The log with one more segment, whose snapshot has `CPU_90` at `lsn`."""
        its = copied(medium)
        log = recovered(its, 1)
        entry = Recorded(lsn, CheckDefined.of(CPU_90, at))
        said = (config, definitions | {CPU_90_IDENTITY: entry})
        assert log.roll(partial(snapshot_at, said=said))
        log.close()
        return its

    sound = rolled(lsns[-1], AGAIN)
    verify_log(sound, None)
    recovered(sound).close()
    first = rolled(lsns[0], AT)
    verify_refuses(first, "definitions")
    refused_as_found(first, "definitions")


@logs
def test_the_audit_has_each_and_query_shows_one(tmp_path: Path, facts: list[Fact | None]) -> None:
    with DiskMedium(tmp_path, base_of) as medium:
        lsns = _write(medium, facts)
    with DiskMedium(tmp_path, base_of) as medium:
        kept = Kept.of(medium)
    assert [
        entry.lsn
        for entry in kept.audited
        if holds(entry, CheckDefined) and entry.event.identity == CPU_90_IDENTITY
    ] == lsns
    assert kept.in_force == kept.in_force_by_audit
    assert sorted(kept.in_force) == [CPU_90_IDENTITY, UP_IDENTITY]
    assert kept.in_force[CPU_90_IDENTITY].lsn == lsns[-1]
    with query_of(tmp_path) as live:
        answer = answer_of(caught_up(live), "/api/checks/cpu_high")
        assert answer["live_identity"] == CPU_90_IDENTITY
        assert list(answer["definitions"]) == [CPU_90_IDENTITY]
        page = page_of(live, "/checks/cpu_high")
        assert page.count("&quot;threshold&quot;: 90.0") == 1
