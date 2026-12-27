"""Checks removed, redefined and defined by one start, while the log rolls, is compacted and
forgets (docs/adr/0086).

The facts of such a start outlive their segments: a snapshot carries what is in force, and the
audit keeps every fact. So a crash anywhere in that life loses nothing that was acknowledged,
and the next start completes the rest once.
"""

from collections.abc import Callable
from functools import partial
from pathlib import Path
from typing import Any

import pytest

from gregoreo.facts.domain import Labels
from gregoreo.facts.domain.checks import Check, canonical
from gregoreo.facts.domain.checks.definition import CheckDefined, CheckRemoved
from gregoreo.facts.domain.delivery import NotificationName
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.medium import Medium, MemoryMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.facts.infrastructure.wal import WALCorrupted
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from gregoreo.verify import verify_log
from tests.board_tools import tree
from tests.bundle_bytes import BUNDLE, FIRST, payload_of, removal_of
from tests.definitions_kept import Kept
from tests.disk_faults import CachingOps, Unsynced, for_each_syscall_failure
from tests.explain_store import WALL, A, Receipts, hot, warm
from tests.faults import for_each_failure
from tests.medium_tools import append_record, files, segments
from tests.readers import answer_of, caught_up, explained, page_of, query_of
from tests.stores import compact_inline, copied, open_disk_store, open_test_store
from tests.test_retention import Clock

TTL = 1_000
T0 = 1_000_000
CPU = {"__name__": "cpu"}


def _check(name: str, threshold: float) -> Check:
    return Check(name, CPU, threshold, independent_by=["host"])


def _group(host: str) -> Labels:
    return Labels.of({"host": host})


def _before() -> list[Check]:
    return [_check("kept", 0.9), _check("mem", 0.5), _check("rule", 0.5)]


def _after() -> list[Check]:
    return [_check("came", 0.9), _check("kept", 0.9), _check("rule", 0.6)]


def _open(medium: Medium, checks: list[Check], clock: Clock) -> TimeSeriesStore:
    return open_test_store(medium, checks, None, clock, segment_size=700, retention=Retention(TTL))


def _append(store: TimeSeriesStore, clock: Clock, host: str, value: float) -> None:
    clock.now += 1
    store.append({**CPU, "host": host}, clock.now, value)


def _seed(medium: Medium) -> None:
    """`mem` and `rule` fire for host a in the first of two segments; nothing is delivered."""
    clock = Clock(T0)
    with _open(medium, _before(), clock) as store:
        _append(store, clock, "a", 0.7)
        while len(segments(medium)) < 2:
            _append(store, clock, "a", 0.7)


def _change(medium: Medium, acknowledged: list[str]) -> None:
    """A start that removes `mem`, gives `rule` another threshold and defines `came`; then the
    log rolls, is compacted, and retention deletes every segment those facts are in."""
    clock = Clock(T0 + 500)
    with _open(medium, _after(), clock) as store:
        acknowledged.append("facts")
        _append(store, clock, "b", 0.7)  # fires under `rule`, in its later version
        acknowledged.append("b")
        while len(segments(medium)) < 4:
            _append(store, clock, "a", 0.7)
        while compact_inline(store) is not None:
            pass
        clock.now += TTL
        last = store.snapshot(1 << 40).definitions["rule"].lsn
        while base_of(segments(medium)[0]) <= last:
            _append(store, clock, "a", 0.7)
            _append(store, clock, "b", 0.7)
            store.roll_and_retain()
        acknowledged.append("forgotten")


def _names(store: TimeSeriesStore) -> list[NotificationName]:
    return [NotificationName.of(one) for one in store.owed]


class _Whole:
    """The change with no crash, held to what is worked out by hand: the oracle of the rest."""

    def __init__(self, seed: MemoryMedium | DiskMedium) -> None:
        self.known = len(Kept.of(seed).audited)

    def run(self, medium: MemoryMedium | DiskMedium) -> None:
        _change(medium, [])
        kept = Kept.of(medium)
        self.audited = kept.audited
        at = T0 + 500
        assert [fact for _, fact in kept.audited[self.known :]] == [
            CheckRemoved("mem", _check("mem", 0.5).version, at),
            CheckDefined.of(canonical(_check("came", 0.9)), at),
            CheckDefined.of(canonical(_check("rule", 0.6)), at),
        ]
        [(removed, _), _, (redefined, _)] = kept.audited[self.known :]
        # By the time it ends, no segment has any of the definitions.
        assert kept.facts == []
        assert list(kept.in_force) == ["came", "kept", "rule"]
        self.in_force = kept.in_force
        old, new = _check("rule", 0.5).version, _check("rule", 0.6).version
        with _open(medium, _after(), Clock(at + 10 * TTL)) as store:
            self.owed = _names(store)
        [*closings, b, a] = self.owed
        assert closings == [
            NotificationName("mem", _check("mem", 0.5).version, None, removed),
            NotificationName("rule", old, None, redefined),
        ]
        # Each host fires at its first sample under the later version.
        assert b == NotificationName("rule", new, _group("b"), b.lsn)
        assert a == NotificationName("rule", new, _group("a"), a.lsn)
        assert redefined < b.lsn < a.lsn

    def check(self, medium: MemoryMedium | DiskMedium, acknowledged: list[str]) -> int:
        """What a crash left, and the start after it; how many facts of the change were there."""
        left = Kept.of(medium)
        written = max(len(left.audited), self.known + len(left.facts))
        # A beginning of what the change writes, in the audit and in what the log still has.
        assert left.audited == self.audited[: len(left.audited)]
        assert set(left.said) <= set(self.audited)
        if acknowledged:
            assert left.audited == self.audited
        clock = Clock(T0 + 500)
        with _open(medium, _after(), clock) as store:
            owed = _names(store)
        again = Kept.of(medium)
        assert again.audited == self.audited  # each fact once, at the LSN and time it had
        assert again.in_force == again.in_force_by_audit == self.in_force
        assert owed == self.owed[: len(owed)]
        assert len(owed) >= {0: 2, 1: 2, 2: 3, 3: 4}[len(acknowledged)]
        with _open(medium, _after(), clock) as store:
            assert _names(store) == owed
        assert Kept.of(medium).audited == self.audited
        verify_log(medium)
        return min(written, len(self.audited)) - self.known


def test_a_crash_at_any_write_or_delete_of_the_change_and_the_life_after_it() -> None:
    seed = MemoryMedium()
    _seed(seed)
    whole = _Whole(seed)
    whole.run(copied(seed))
    acknowledged: list[str] = []
    seen = set()

    def scenario(medium: MemoryMedium) -> None:
        for name in seed.names():
            medium.replace(name, seed.content(name), base_of(name))
        acknowledged.clear()
        _change(medium, acknowledged)

    def check(medium: MemoryMedium) -> None:
        whole.check(medium, acknowledged)
        seen.add(tuple(acknowledged))

    assert for_each_failure(scenario, check, deletes=True) > 40
    assert seen == {(), ("facts",), ("facts", "b"), ("facts", "b", "forgotten")}


def test_a_power_cut_at_any_call_of_the_change_and_the_life_after_it(tmp_path: Path) -> None:
    seed, done = tmp_path / "seed", tmp_path / "done"
    seed.mkdir()
    with DiskMedium(seed, base_of) as medium:
        _seed(medium)
        whole = _Whole(medium)
    probe = CachingOps(done, seed=seed)
    with DiskMedium(probe.root, base_of, ops=probe) as medium:
        whole.run(medium)
    acknowledged: list[str] = []

    def scenario(ops: CachingOps) -> None:
        acknowledged.clear()
        with DiskMedium(ops.root, base_of, ops=ops) as medium:
            _change(medium, acknowledged)

    def check(root: Path) -> None:
        with DiskMedium(root, base_of, ops=Unsynced()) as medium:
            whole.check(medium, acknowledged)

    calls = for_each_syscall_failure(scenario, check, ops=partial(CachingOps, seed=seed))
    assert calls > 100


# --- a check that comes back ------------------------------------------------------------------


def test_a_check_that_comes_back_takes_nothing_of_its_first_life_from_a_snapshot() -> None:
    """The snapshot holds the check as it ran before its removal, with host b firing. Defined
    again, it is given no sample from before that. A restart
    replays from that snapshot, and the check is to know of b what it knew live: nothing. So
    b's next high sample opens its alert."""
    medium, clock = MemoryMedium(), Clock(T0)

    def opened(*checks: Check) -> TimeSeriesStore:
        return open_test_store(medium, checks, None, clock, segment_size=1)

    with opened(_check("mem", 0.5)) as store:
        _append(store, clock, "b", 0.9)
        for _ in range(3):
            _append(store, clock, "a", 0.1)
            store.roll_and_retain()
    with opened():
        pass
    with opened(_check("mem", 0.5)) as store:
        live = store.snapshot(1 << 40)
    with opened(_check("mem", 0.5)) as store:
        again = store.snapshot(1 << 40)
        assert (again.checks, again.open_alerts) == (live.checks, live.open_alerts)
        [closing] = _names(store)
        assert closing.group is None
        _append(store, clock, "b", 0.9)
        assert [name.group for name in _names(store)] == [None, _group("b")]


# --- a definition that a crash left alone -----------------------------------------------------


def test_a_check_a_crash_left_defined_has_its_removal_on_the_pages(tmp_path: Path) -> None:
    """The start defined `hot` and died before anything else; the next has a config without
    it. The check ran for no sample, and its page says both facts."""
    data = tmp_path / "data"
    with open_disk_store(data, [warm()], Receipts(), lambda: WALL):
        pass
    audit = (data / AUDIT).read_bytes()
    with open_disk_store(data, [hot(), warm()], Receipts(), lambda: WALL + 1):
        pass
    (data / AUDIT).write_bytes(audit)  # written after the log, so a crash can leave it behind
    with open_disk_store(data, [warm()], Receipts(), lambda: WALL + 2):
        pass
    with query_of(data) as live:
        caught_up(live)
        answer = answer_of(live, "/api/checks/hot")
        page = tree(page_of(live, "/checks/hot"))
    assert (answer["section"], answer["live_identity"], answer["episodes"]) == ("removed", None, [])
    [*rows, told] = answer["facts"]
    assert [(row["kind"], row["at"], row["identity"]) for row in rows] == [
        ("check_defined", WALL + 1, hot().identity),
        ("check_removed", WALL + 2, hot().identity),
    ]
    [closing] = told["deliveries"]
    assert (closing["decision_lsn"], closing["group"]) == (rows[1]["lsn"], None)
    [period] = answer["periods"]
    assert [period["from"], period["to"]] == [row["lsn"] for row in rows]
    assert "check defined hot@" in page.text()
    assert "check removed hot@" in page.text()


def segments_on(data: Path) -> list[str]:
    return sorted(str(path.relative_to(data)) for path in (data / "wal").iterdir())


# --- the audit derived again ------------------------------------------------------------------


def test_the_removal_of_a_forgotten_definition_is_derived_again_byte_for_byte(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """`hot`'s definition was compacted, then deleted. Its removal cites an LSN that nobody can
    look up, and `verify` says so. The audit loses all from the removal on, and a start writes
    the same bytes again; what `explain` says of the check does not change."""
    data, clock = tmp_path / "data", Clock(WALL)
    retention = Retention(TTL)

    # Nobody takes a notification: a delivery would be a second write of the audit, and what
    # a start derives is one write, of the same entries.
    def opened(*checks: Check) -> TimeSeriesStore:
        return open_disk_store(data, checks, None, clock, retention=retention, segment_size=1_024)

    def sample(store: TimeSeriesStore, value: float) -> None:
        clock.now += 1
        store.append(A, clock.now, value)

    with opened(hot(), warm()) as store:
        sample(store, 0.95)
        defined = store.snapshot(1 << 40).definitions["hot"]
        while len(segments_on(data)) < 4:
            sample(store, 0.95)
        assert compact_inline(store) == 0  # the segment the definition is in
        clock.now += TTL
        sample(store, 0.95)
        while segments_on(data)[0] <= f"wal/{defined.lsn:020}":
            sample(store, 0.95)
            store.roll_and_retain()
    before = (data / AUDIT).read_bytes()
    with opened(warm()):
        pass
    with DiskMedium(data, base_of, read_only=True) as medium:
        [line] = verify_log(medium).beyond_retention
    [removal] = [entry for entry in _kept(data).facts if isinstance(entry.event, CheckRemoved)]
    assert removal.context == (defined.lsn,)
    assert line == (
        f"{hot().identity} removed at LSN {removal.lsn}: "
        f"its definition at LSN {defined.lsn} is beyond retention"
    )
    whole = (data / AUDIT).read_bytes()
    assert whole.startswith(before)
    arguments = ("hot", "--group", "host=a")
    said = explained(capsys, data, *arguments), explained(capsys, data, *arguments, "--json")
    assert "check removed" in said[0]

    (data / AUDIT).write_bytes(before)
    with opened(warm()):
        pass
    assert (data / AUDIT).read_bytes() == whole
    with DiskMedium(data, base_of, read_only=True) as medium:
        assert verify_log(medium).beyond_retention == (line,)
    again = explained(capsys, data, *arguments), explained(capsys, data, *arguments, "--json")
    assert again == said


def _kept(data: Path) -> Kept:
    with DiskMedium(data, base_of) as medium:
        return Kept.of(medium)


# --- logs that no start takes -----------------------------------------------------------------


def _refused(medium: MemoryMedium, says: str) -> None:
    before = files(medium)
    for checks in ([], [_check("rule", 0.5)], _after()):
        with pytest.raises(WALCorrupted, match=says):
            _open(medium, checks, Clock(T0 + 500))
        assert files(medium) == before


def test_a_removal_that_cites_an_earlier_definition_of_the_same_rule_refuses_the_log() -> None:
    """0.5, then 0.6, then 0.5 again: two definitions of one identity. A removal ends the one
    in force, so to cite the first is wrong, though it is a definition of what is removed."""
    medium, defined = MemoryMedium(), []
    for threshold in (0.5, 0.6, 0.5):
        with _open(medium, [_check("rule", threshold)], Clock(T0)) as store:
            defined.append(store.snapshot(1 << 40).definitions["rule"].lsn)
    [name] = segments(medium)
    end = base_of(name) + medium.size(name)

    def removed(cited: int) -> MemoryMedium:
        log = copied(medium)
        version = _check("rule", 0.5).version
        payload = payload_of(removal_of(end + FIRST - cited, check="rule", version=version))
        assert append_record(log, name, BUNDLE, payload) == end
        return log

    _refused(removed(defined[0]), rf"rule@.*\b{defined[0]}\b")
    _refused(removed(defined[1]), rf"rule@.*\b{defined[1]}\b")
    # What the refusals are held against: the same hand, and the right LSN.
    with _open(removed(defined[2]), [], Clock(T0)) as store:
        assert store.snapshot(1 << 40).definitions == {}


@pytest.mark.parametrize("given", [_seed, lambda medium: _open(medium, [], Clock(T0)).close()])
def test_a_log_with_a_record_of_type_10_is_refused_as_it_is(
    given: Callable[[Medium], Any],
) -> None:
    # What it held in the release that wrote it: an empty hash, a time and no checks.
    medium = MemoryMedium()
    given(medium)
    append_record(medium, segments(medium)[-1], 10, b"\0\0" + T0.to_bytes(8, "little") + b"\0" * 4)
    _refused(medium, "unknown record type 10")
