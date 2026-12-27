"""`ingest` and `query` say one thing of the shard's checks and of its problems, from the same
facts: live, after a crash, and after any number of starts (docs/adr/0086).
"""

import itertools
import math
from collections.abc import Callable
from functools import partial
from pathlib import Path
from typing import Any

import pytest

from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.checks.definition import CheckDefined
from gregoreo.facts.domain.problems import Problem
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.query import open_explorer
from gregoreo.query.application.live_shard import LiveShard
from tests.board_tools import tree
from tests.definitions_kept import Kept
from tests.disk_faults import CachingOps, Unsynced, for_each_syscall_failure
from tests.explain_store import TEMP, WALL, A, B, NanBuggy, hot, nanny, warm
from tests.page_tools import answered
from tests.readers import answer_of, caught_up, page_of, query_of
from tests.sized_checks import sized
from tests.stores import open_disk_store, open_test_store
from tests.test_retention import Clock

# --- a problem that ends ------------------------------------------------------------------


def _roll(store: TimeSeriesStore, at: int) -> None:
    """Two rolls: a start warms up from the last two segments, so what is before them it has
    from a snapshot alone."""
    for host in (A, B):
        store.append(host, at, 0.1)
        store.roll_and_retain()


def _seen(data: Path) -> tuple[Problem, ...]:
    with open_explorer(data) as explorer:
        explorer.refresh()
        return explorer.view.problems()


@pytest.mark.parametrize("rolled", ["never", "before the end", "after the end", "both"])
@pytest.mark.parametrize("fixed", [None, 0.8], ids=["removed", "redefined"])
def test_an_open_problem_ends_with_its_check_wherever_it_is_read(
    tmp_path: Path, fixed: float | None, rolled: str
) -> None:
    """The quarantine is over at the removal, or the redefinition, of its check: in the store
    that writes the fact, after a restart from the log alone or from a snapshot (of before the
    fact, of after it), and in the view."""
    data = tmp_path / "data"
    size = 64 << 20 if rolled == "never" else 1
    opened = partial(open_disk_store, data, clock=lambda: WALL, segment_size=size)
    with opened([NanBuggy(), warm()]) as store:
        store.append(A, WALL, math.nan)
        [problem] = store.problems()
        assert (problem.kind, problem.subject) == ("check_quarantined", nanny().identity)
        if rolled in ("before the end", "both"):
            _roll(store, WALL + 1)
    assert [(one.kind, one.subject, one.id) for one in _seen(data)] == [
        ("check_quarantined", nanny().identity, problem.id)
    ]

    def checks() -> list[Check]:
        if fixed is None:
            return [warm()]
        return [Check("nanny", TEMP, fixed, independent_by=["host"]), warm()]

    with opened(checks()) as store:
        assert (store.problems(), store.quarantined) == ((), ())
        assert _seen(data) == ()
        if rolled in ("after the end", "both"):
            _roll(store, WALL + 2)
    for _ in range(2):
        with opened(checks()) as store:
            assert (store.problems(), store.quarantined) == ((), ())
        assert _seen(data) == ()
    # Asked for again, it is a check like any other: what ended does not come back.
    with opened([nanny(), warm()]) as store:
        assert (store.problems(), store.quarantined) == ((), ())
    assert _seen(data) == ()


# --- a start cut short, and the config put back -----------------------------------------------


def _told(answer: dict[str, Any]) -> list[tuple[int, str, str]]:
    """The definitions and the removals in a check's answer, in its order."""
    return [
        (row["lsn"], row["kind"], row["identity"])
        for row in answer["facts"]
        if row["kind"] in ("check_defined", "check_removed")
    ]


def _one_version(live: LiveShard, data: Path, config: dict[str, str], running: set[str]) -> None:
    """The page, the running store and the log name the version of `config` of each check, and
    the rows are the log's facts in the order of their LSNs."""
    with DiskMedium(data, base_of, read_only=True) as medium:
        kept = Kept.of(medium)
    assert running == set(config.values())
    assert {name: one.event.identity for name, one in kept.in_force.items()} == config
    for name in {fact.event.check for fact in kept.facts}:
        logged = [
            (
                fact.lsn,
                "check_defined" if isinstance(fact.event, CheckDefined) else "check_removed",
                fact.event.identity,
            )
            for fact in kept.facts
            if fact.event.check == name
        ]
        answer = answer_of(live, f"/api/checks/{name}")
        assert _told(answer) == logged
        assert answer["live_identity"] == config.get(name)
        assert (answer["section"] == "removed") == (name not in config)
        # A period is a life of the name, which another version does not end.
        born = [
            lsn
            for at, (lsn, kind, _) in enumerate(logged)
            if kind == "check_defined" and (at == 0 or logged[at - 1][1] == "check_removed")
        ]
        periods = answer["periods"]
        assert [period["from"] for period in periods] == born
        assert (periods[-1]["to"] is None) == (name in config)
        _, kind, identity = logged[-1]
        text = tree(page_of(live, f"/checks/{name}")).text()
        # The page cuts an identity after four digits of its version.
        assert f"{kind.replace('_', ' ')} {identity[: len(name) + 5]}…" in text


def _tried(checks: list[Callable[[], Check]], ops: CachingOps) -> None:
    with DiskMedium(ops.root, base_of, ops=ops) as medium:
        open_test_store(medium, [make() for make in checks], None, lambda: WALL + 1).close()


def _put_back(root: Path, before: list[Callable[[], Check]]) -> int:
    """Three starts with the checks that were, after one with others was cut. The number of
    facts there are more than one of each check."""
    config = {check.name: check.identity for check in (make() for make in before)}
    with query_of(root) as live:
        logs, running = [], set[str]()
        for at in range(WALL + 2, WALL + 5):
            with DiskMedium(root, base_of, ops=Unsynced()) as medium:
                checks = [make() for make in before]
                with open_test_store(medium, checks, None, Clock(at)) as store:
                    definitions = store.snapshot(1 << 40).definitions.values()
                    running = {one.event.identity for one in definitions}
                logs.append(Kept.of(medium).facts)
            _one_version(caught_up(live), root, config, running)
    assert logs[0] == logs[1] == logs[2]
    with query_of(root) as late:
        _one_version(caught_up(late), root, config, running)
    return len(logs[0]) - len(before)


@pytest.mark.parametrize(
    ("before", "tried", "left"),
    # `left`: how many facts the cut start may have written.
    [
        pytest.param([warm], [warm, hot], {0, 1}, id="a check that came"),
        pytest.param([hot, warm], [partial(hot, 0.8), warm], {0, 1}, id="a check redefined"),
        # One record, so both or neither.
        pytest.param([hot, warm], [partial(hot, 0.8)], {0, 2}, id="one redefined, one removed"),
    ],
)
def test_a_start_cut_anywhere_and_the_config_put_back_leave_one_version(
    tmp_path: Path, before: list[Any], tried: list[Any], left: set[int]
) -> None:
    """A start with another config dies at any call it makes of the disk; then the first config
    comes back and stays, over three starts. The first of them undoes what the cut one had
    written, the others write nothing, and a reader that was there all along says the same as
    one that comes last."""
    seed = tmp_path / "seed"
    with open_disk_store(seed, [make() for make in before], None, lambda: WALL) as store:
        store.append(A, WALL, 0.85)  # above hot's later threshold, below its first
    undone = []

    def check(root: Path) -> None:
        undone.append(_put_back(root, before))

    started = partial(_tried, tried)
    assert for_each_syscall_failure(started, check, ops=partial(CachingOps, seed=seed)) > 5
    # Every fact the cut start wrote has one that undoes it.
    assert set(undone) == {2 * count for count in left}


def test_a_start_cut_between_two_records_and_the_config_put_back_leave_one_version(
    tmp_path: Path,
) -> None:
    """Three of the greatest definitions fill a record, so the cut start had redefined three
    checks of the four, and those alone are put back."""

    def _four(threshold: float) -> list[Callable[[], Check]]:
        return [partial(sized, name, 16_384, threshold) for name in "abcd"]

    before, tried = _four(0.5), _four(0.6)
    seed = tmp_path / "seed"
    open_disk_store(seed, [make() for make in before], None, lambda: WALL).close()
    for call in itertools.count(1):
        ops = CachingOps(tmp_path / f"{call}", seed=seed)
        ops.fail_after(call)
        with pytest.raises(OSError, match="injected"):  # until the cut is where it is wanted
            _tried(tried, ops)
        root = ops.crash()
        with DiskMedium(root, base_of, ops=Unsynced()) as medium:
            written = len(Kept.of(medium).facts) - len(before)
        assert written in (0, 3)
        if written:
            assert _put_back(root, before) == 2 * 3
            return


# --- a first start of several checks ------------------------------------------------------------


@pytest.mark.parametrize("sampled", [False, True], ids=["an empty shard", "a shard with samples"])
@pytest.mark.parametrize(
    ("made", "known"),
    [
        ([hot, nanny, warm], [0, 3]),
        # Three of the greatest definitions fill a record.
        ([partial(sized, name, 16_384) for name in "abcde"], [0, 3, 5]),
    ],
    ids=["one record", "two records"],
)
def test_no_check_of_a_first_start_was_removed_before_it_was_defined(
    tmp_path: Path, made: list[Callable[[], Check]], known: list[int], *, sampled: bool
) -> None:
    """The audit gets a write for each record, so a reader may be before or after any of them: a
    check not defined yet is not there at all, and one that is has its definition for its first
    fact. `known`: how many are defined at each such place."""
    data = tmp_path / "data"
    with open_disk_store(data, [], None, lambda: WALL) as store:
        if sampled:
            store.append(A, WALL, 0.95)
    checks = {check.name: check.identity for check in (make() for make in made)}
    before = (data / AUDIT).read_bytes()
    with open_disk_store(data, [make() for make in reversed(made)], None, lambda: WALL + 1):
        pass
    whole = (data / AUDIT).read_bytes()
    assert whole.startswith(before)
    with open_explorer(data) as explorer:
        starts = sorted({offset for _, offset in explorer.read().entries})
    ends = [*starts[1 - len(known) :], len(whole)]
    assert ends[0] == len(before)
    for count, end in zip(known, ends, strict=True):
        (data / AUDIT).write_bytes(whole[:end])
        with query_of(data) as live:
            caught_up(live)
            for at, (name, identity) in enumerate(checks.items()):
                if at >= count:
                    assert answered(live, "GET", f"/checks/{name}").status == 404
                    continue
                answer = answer_of(live, f"/api/checks/{name}")
                assert [row[1:] for row in _told(answer)] == [("check_defined", identity)]
                assert answer["live_identity"] == identity
                assert [period["to"] for period in answer["periods"]] == [None]
                assert "check removed" not in page_of(live, f"/checks/{name}")
            assert "removed" not in tree(page_of(live, "/")).text()
