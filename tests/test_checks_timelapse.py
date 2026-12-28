"""A definition over simulated weeks: written once, and in force long after its record went.

The log rolls, is compacted and forgets what is past its TTL, `ingest` restarts, and one of
two checks is changed on the way. What is in force comes from the snapshots alone by then;
the audit, which is never deleted, keeps every byte it had.

Then the same with alerts and bundles over a stream of the port: one check is never touched,
one is redefined and one removed and defined again, each time after the log forgot the
definition that this ends.
"""

import itertools
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from gregoreo.facts.domain.audit import CheckRemovedEntry, TransitionEntry
from gregoreo.facts.domain.bundle import Accepted
from gregoreo.facts.domain.checks import Alert, Check, canonical
from gregoreo.facts.domain.delivery import ReportedDelivery
from gregoreo.facts.domain.port import ReportedDelivered
from gregoreo.facts.infrastructure import snapshot_codec
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.segments import SegmentReader
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from gregoreo.verify import verify_log
from tests.bundling import bundle_of, changes
from tests.check_facts import CPU_80_IDENTITY, CPU_90_IDENTITY, UP_IDENTITY
from tests.definitions_kept import InForce, Kept, cpu, up
from tests.medium_tools import files, logical, segment_start, segments, snapshot_of
from tests.owed_tools import entries_of, in_store
from tests.port_client import Reporter, socket_directory
from tests.port_serving import Loop
from tests.stores import compact_inline, open_test_store
from tests.test_reported_deliveries import ALICE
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
    verify_log(medium)


def test_a_definition_over_two_days_of_rolls_compaction_and_retention() -> None:
    _lapse(days=2, every=20, restarts=7, ttl=6 * HOUR)


@pytest.mark.timelapse
def test_a_definition_over_two_weeks_of_rolls_compaction_and_retention() -> None:
    _lapse(days=14, every=5, restarts=11, ttl=DAY)


# --- bundles over a stream, with alerts ---------------------------------------------------------


@pytest.fixture
def path() -> Iterator[Path]:
    with socket_directory() as directory:
        yield directory / "port"


def _check(name: str, threshold: float) -> Check:
    return Check(name, {"__name__": "temp"}, threshold, independent_by=["host"])


def _bundles(path: Path, days: int, every: int, restarts: int, ttl: int) -> None:
    """Two hosts, each over every threshold for two hours of six, and in turn. Every one and a
    half TTL a bundle redefines `turned` and removes `gone`, and an hour later another defines
    `gone` again: the definition that each of them ends is older than the log by then."""
    clock, medium = Clock(START), MemoryMedium()
    period = ttl * 3 // 2
    # The model: in force by name, the hosts that fire of each, what was decided, and what each
    # bundle ended, as its LSN, the line `verify` has for it and the LSN of what it ended.
    in_force: dict[str, tuple[int, Check]] = {}
    firing: dict[str, set[str]] = {}
    decided: list[tuple[int, str, str, bool]] = []
    ended: list[tuple[int, str, int]] = []
    closed: list[tuple[int, str]] = []
    removals: list[int] = []
    both = compactions = 0
    audit: list[Any] = []

    def opened() -> TimeSeriesStore:
        # The opener takes out what it is not given: with what is in force it writes nothing.
        return open_test_store(
            medium,
            [check for _, check in in_force.values()],
            clock=clock,
            retention=Retention(ttl),
            segment_size=4 * 1024,
        )

    def wanted(minute: int) -> dict[str, Check | None]:
        """What a client asks for in this minute, by name."""
        turn, into = divmod(minute * MINUTE, period)
        if into == 0:
            turned = _check("turned", 0.5 + turn % 2 / 10)
            return (
                {"turned": turned, "gone": None}
                if turn
                else {"old": _check("old", 0.9), "turned": turned}
            )
        return {"gone": _check("gone", 0.7)} if into == HOUR else {}

    def change(asked: dict[str, Check | None]) -> None:
        reports = changes(
            store, {name: None if one is None else canonical(one) for name, one in asked.items()}
        )
        answer = client.report_bundle(bundle_of(store, *reports))
        assert isinstance(answer, Accepted), answer
        for (name, check), lsn in zip(asked.items(), answer.lsns, strict=True):
            if name in in_force:
                cited, before = in_force.pop(name)
                closed.append((lsn, before.identity))
                said, what = ("removed", "its definition")
                if check is not None:
                    said, what = "defined", "the definition it replaced"
                of = before if check is None else check
                line = f"{of.identity} {said} at LSN {lsn}: {what} at LSN {cited}"
                ended.append((lsn, f"{line} is beyond retention", cited))
            if check is None:
                removals.append(lsn)
            else:
                in_force[name] = lsn, check
                firing[name] = set()

    def sample(minute: int) -> None:
        values = {
            host: 0.95 if (minute // 60 + shift) % 6 < 2 else 0.25
            for host, shift in (("a", 0), ("b", 3))
        }
        given = [({"__name__": "temp", "host": host}, value) for host, value in values.items()]
        assert reporter.report(clock.now, given) == []
        for (name, (_, check)), host in itertools.product(in_force.items(), values):
            over = values[host] == 0.95
            if over != (host in firing[name]):
                (firing[name].add if over else firing[name].remove)(host)
                decided.append((clock.now, check.identity, host, over))

    def deliver() -> None:
        if owed := in_store(store):
            reports = tuple(ReportedDelivery(name, clock.now, (ALICE,)) for name in owed)
            assert client.report(ReportedDelivered(reports)).refused == ()
            assert store.owed == ()

    minutes = range(0, days * 24 * 60, every)
    for start in range(0, len(minutes), restarts * 60 // every):
        before = files(medium)
        store = opened()
        assert start == 0 or files(medium) == before
        with store, Loop(store, path) as loop:
            client = loop.client()
            reporter = Reporter(client)
            for minute in minutes[start : start + restarts * 60 // every]:
                clock.now = START + minute * MINUTE
                if asked := wanted(minute):
                    change(asked)
                sample(minute)
                deliver()
                while compact_inline(store) is not None:
                    compactions += 1
            assert len(loop.listener.accepted) == 1, "more than one stream"

        # What is left of it all, whatever retention deleted meanwhile.
        grown = medium.content(AUDIT)
        assert grown[: len(audit)] == audit
        audit = grown
        for name, records in logical(medium).items():  # a `.col` as the `.seg` it holds
            if name.startswith("wal/"):
                head = SegmentReader(iter(records))
                assert head.read_head()
                assert head.snapshot is not None
                newest = max((lsn for lsn in removals if lsn < segment_start(name)), default=0)
                assert snapshot_codec.decode(head.snapshot).newest_end == newest
        report = verify_log(medium)
        beyond = [line for lsn, line, cited in ended if cited < report.start <= lsn]
        assert (report.beyond_retention, report.quarantined) == (tuple(beyond), ())
        both += len(beyond) == 2
        kept = Kept.of(medium)
        assert {name: one.lsn for name, one in kept.in_force.items()} == {
            name: lsn for name, (lsn, _) in in_force.items()
        }
        assert kept.in_force == kept.in_force_by_audit

    entries = entries_of(medium)
    transitions = [entry for entry in entries if isinstance(entry, TransitionEntry)]
    assert sorted(
        (
            entry.timestamp,
            f"{entry.check}@{entry.version}",
            dict(entry.group.pairs)["host"],
            entry.to_state is Alert.State.FIRING,
        )
        for entry in transitions
    ) == sorted(decided)
    assert [
        (entry.lsn, f"{entry.check}@{entry.version}")
        for entry in entries
        if isinstance(entry, CheckRemovedEntry)
    ] == closed
    # It met what it is for.
    turns = len(removals)
    print(
        f"{turns} turns, {len(decided)} transitions, {compactions} compactions, {both} times both"
    )
    assert turns == (days * DAY - 1) // period > 1
    assert both >= turns
    assert compactions > days
    old, _ = in_force["old"]
    oldest = segment_start(segments(medium)[0])
    assert old < oldest, "the definition of `old` is still in the log"
    assert max(entry.lsn for entry in transitions if entry.check == "old") > oldest


def test_bundles_over_two_days_of_rolls_compaction_and_retention(path: Path) -> None:
    _bundles(path, days=2, every=10, restarts=4, ttl=6 * HOUR)


@pytest.mark.timelapse
def test_bundles_over_two_weeks_of_rolls_compaction_and_retention(path: Path) -> None:
    _bundles(path, days=14, every=5, restarts=11, ttl=DAY)
