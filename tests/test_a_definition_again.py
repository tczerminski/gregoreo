"""A definition written while the same one is in force: no log `ingest` writes has it, so a log
that does is refused (docs/adr/0086).

`ingest` writes none that is in force, so these logs are by the log's own writer. Taken in, the
later record would move the LSN that a removal must cite: one reader would refuse what another
wrote. The refusal names the check and the place, and leaves every file as it was.
"""

from collections.abc import Sequence
from pathlib import Path

import pytest

from gregoreo.facts.domain import DeliveryRestored
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.medium import Medium, MemoryMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.facts.infrastructure.wal import WALCorrupted
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.verify import verify_log
from tests.check_facts import AT, CPU_80, CPU_90, CPU_90_IDENTITY, UP
from tests.definitions_in_force import Fact, Gone, InForce, append_fact
from tests.definitions_kept import cpu, up
from tests.deliver_runs import tree
from tests.log_tools import recovered, verify_refuses
from tests.medium_tools import files, segments
from tests.stores import open_test_store

AGAIN = AT + 9
# The facts, and None where the log rolls.
LOGS: dict[str, list[Fact | None]] = {
    "at once": [(CPU_90, AT), (CPU_90, AGAIN)],
    "at the same time of day": [(CPU_90, AGAIN), (CPU_90, AGAIN)],
    "after another check": [(CPU_90, AT), (UP, AT), (CPU_90, AGAIN)],
    "after a roll": [(CPU_90, AT), (UP, AT), None, (CPU_90, AGAIN)],
    "in force again": [(CPU_90, AT), (CPU_80, AT), (CPU_90, AT), None, (CPU_90, AGAIN)],
}
logs = pytest.mark.parametrize("facts", LOGS.values(), ids=LOGS.keys())


def _write(medium: Medium, facts: Sequence[Fact | None]) -> int:
    """The log and its audit; the LSN of the last definition."""
    log, live, last = recovered(medium, 1), InForce(), -1
    for fact in facts:
        if fact is None:
            assert log.roll(live.snapshot)
        else:
            lsn = append_fact(log, live, fact).lsn
            last = lsn if isinstance(fact, tuple) else last
    log.close()
    return last


def _start(medium: Medium) -> TimeSeriesStore:
    return open_test_store(medium, [cpu(90.0), up()], None, lambda: AT + 20)


@logs
def test_a_start_and_verify_refuse_it_and_change_nothing(facts: list[Fact | None]) -> None:
    medium = MemoryMedium()
    lsn = _write(medium, facts)
    before = files(medium)
    for _ in range(2):  # a supervisor starts it again, and it is refused again
        with pytest.raises(WALCorrupted, match=rf"{CPU_90_IDENTITY}.* at LSN {lsn}\b"):
            _start(medium)
        assert files(medium) == before
    verify_refuses(medium, rf"{CPU_90_IDENTITY}.* at LSN {lsn}\b")


@logs
def test_a_directory_with_it_is_left_as_it_was(tmp_path: Path, facts: list[Fact | None]) -> None:
    with DiskMedium(tmp_path, base_of) as medium:
        lsn = _write(medium, facts)
    before = tree(tmp_path)
    with (
        DiskMedium(tmp_path, base_of) as medium,
        pytest.raises(WALCorrupted, match=rf"\b{lsn}\b"),
    ):
        _start(medium)
    assert tree(tmp_path) == before


def test_in_a_segment_a_start_does_not_read_verify_finds_it() -> None:
    # The start begins with the snapshot of the newest closed segment, which has the later
    # record. The facts before it are for `verify`.
    medium = MemoryMedium()
    on: Fact = DeliveryRestored(AT)
    lsn = _write(medium, [(UP, AT), (CPU_90, AT), (CPU_90, AGAIN), None, on, None, on, None])
    before = files(medium)
    assert len(segments(medium)) == 4
    with _start(medium) as store:
        assert store.snapshot(1 << 40).definitions["cpu_high"].lsn == lsn
    assert files(medium) == before
    verify_refuses(medium, rf"{CPU_90_IDENTITY}.* at LSN {lsn}\b")


@pytest.mark.parametrize("between", [(CPU_80, AT + 1), Gone("cpu_high", AT + 1)], ids=str)
def test_after_another_version_or_a_removal_it_is_a_definition_like_any(between: Fact) -> None:
    medium = MemoryMedium()
    lsn = _write(medium, [(CPU_90, AT), (UP, AT), between, (CPU_90, AGAIN)])
    before = files(medium)
    with _start(medium) as store:
        held = store.snapshot(1 << 40).definitions["cpu_high"]
        assert (held.lsn, held.event.at) == (lsn, AGAIN)
    assert files(medium) == before
    verify_log(medium, None)
