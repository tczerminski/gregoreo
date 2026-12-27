"""A crash, a failed write and a full disk at every step of a start that removes a check,
redefines another and defines a third (docs/adr/0086).

The rule: whatever the crash left, the next start with the same checks ends with the log
and the audit of a start that met no crash, byte for byte. So no fact is written twice or is
missing, and what an alert's closing says is said once.
"""

import errno
import shutil
from collections.abc import Callable
from functools import partial
from pathlib import Path
from typing import Any

import pytest

from gregoreo.facts.domain.checks import Alert, Check, CheckClosing
from gregoreo.facts.domain.checks.base import AlertTransition
from gregoreo.facts.domain.checks.definition import CheckDefined, CheckRemoved
from gregoreo.facts.domain.events import Recorded
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.medium import Medium, MemoryMedium, SimulatedCrash
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.verify import verify_log
from tests.check_facts import AT, CPU_90, CPU_90_IDENTITY, HOT_60, HOT_65, NEW, NEW_IDENTITY, UP
from tests.definitions_kept import Kept, cpu, up
from tests.disk_faults import CachingOps, Unsynced, for_each_syscall_failure
from tests.faults import for_each_failure
from tests.log_tools import recovered
from tests.medium_tools import files
from tests.stores import append_reported, copied, open_test_store

LATER = AT + 60_000
CPU = {"__name__": "cpu", "job": "api"}


def _start(medium: Medium, *checks: Check, at: int = LATER) -> TimeSeriesStore:
    return open_test_store(medium, checks, None, lambda: at)


# What a start finds. Each is a log a real writer made, at `AT`; the start that crashes, and
# the one after it, are at `LATER`, so what they write shows.


def _nothing(medium: Medium) -> None:
    pass


def _mem() -> Check:
    return Check("mem", {"job": "api"}, 70.0)


def _other_checks(medium: Medium) -> None:
    """`cpu_high` at 80 and `mem`, each with an alert firing and owed: the start removes
    `mem`, redefines `cpu_high` and defines `up`, so both alerts close, each at the fact that
    ends its check."""
    with _start(medium, _mem(), cpu(80.0), at=AT) as store:
        store.append(CPU, AT, 95.0)
        store.append(CPU, AT + 10_000, 95.0)
        assert [(n.check, n.to_state) for n in store.owed if isinstance(n, AlertTransition)] == [
            ("mem", Alert.State.FIRING),
            ("cpu_high", Alert.State.FIRING),
        ]


_FOUND = {
    "nothing": _nothing,
    "other checks": _other_checks,
}
found = pytest.mark.parametrize("given", _FOUND.values(), ids=_FOUND.keys())


def _written(given: Callable[[Medium], None]) -> list[Any]:
    """The facts of the start, written by hand, in their order."""
    defined = [CheckDefined.of(CPU_90, LATER), CheckDefined.of(UP, LATER)]
    if given is _nothing:
        return defined
    return [CheckRemoved("mem", _mem().version, LATER), *defined]


def _finished(medium: Medium) -> tuple[Any, ...]:
    """What the start tells of itself once it is done."""
    with _start(medium, up(), cpu(90.0)) as store:
        return store.snapshot(1 << 40), store.owed, store.problems()


def _closed(owed: Any) -> list[str]:
    return [n.check for n in owed if isinstance(n, CheckClosing)]


# --- a crash at every write of the log --------------------------------------------------------


def _seeded(given: Callable[[Medium], None]) -> MemoryMedium:
    seed = MemoryMedium()
    given(seed)
    return seed


def _copy_into(medium: MemoryMedium, seed: MemoryMedium) -> None:
    for name in seed.names():  # `replace` is no write an armed failure counts
        medium.replace(name, seed.content(name), base_of(name))


@found
def test_a_crash_at_any_write_of_a_defining_start_recovers(
    given: Callable[[Medium], None],
) -> None:
    seed = _seeded(given)
    known = len(Kept.of(seed).facts) if seed.names() else 0
    whole = copied(seed)
    told = _finished(whole)
    kept = Kept.of(whole)
    assert [entry.event for entry in kept.facts[known:]] == _written(given)
    assert _closed(told[1]) == (["mem", "cpu_high"] if given is _other_checks else [])
    if given is _other_checks:
        # Beside its closing, the redefined check is announced by its later rule: one LSN.
        [removal, redefinition, _] = kept.facts[known:]
        assert [(n.check, n.lsn) for n in told[1] if n.lsn >= removal.lsn] == [
            ("mem", removal.lsn),
            ("cpu_high", redefinition.lsn),
            ("cpu_high", redefinition.lsn),
        ]
    partly = set()

    def scenario(medium: MemoryMedium) -> None:
        _copy_into(medium, seed)
        _finished(medium)

    def check(medium: MemoryMedium) -> None:
        left = Kept.of(medium)
        # What the crash left is a beginning of what the start writes.
        assert left.facts == kept.facts[: len(left.facts)]
        assert left.audited == kept.audited[: len(left.audited)]
        partly.add((len(left.facts) - known, len(left.audited) - known))
        assert _finished(medium) == told
        again = Kept.of(medium)
        assert (again.facts, again.audit) == (kept.facts, kept.audit)
        if seed.names():  # a log begun anew has an id of its own
            assert files(medium) == files(whole)
        assert again.in_force == again.in_force_by_audit == told[0].definitions
        assert verify_log(medium, None).segments == 1

    writes = for_each_failure(scenario, check)
    # A write in the log and one in the audit for every fact, and a crash after each.
    facts = len(_written(given))
    assert writes >= 2 * facts
    assert partly == {(n, n) for n in range(facts + 1)} | {(n + 1, n) for n in range(facts)}


@found
def test_a_start_without_checks_after_a_crash_has_no_definition_in_force(
    given: Callable[[Medium], None],
) -> None:
    seed = _seeded(given)

    def scenario(medium: MemoryMedium) -> None:
        _copy_into(medium, seed)
        _finished(medium)

    def check(medium: MemoryMedium) -> None:
        with _start(medium, at=LATER + 1) as store:
            assert store.snapshot(1 << 40).definitions == {}
        kept = Kept.of(medium)
        assert kept.in_force == kept.in_force_by_audit == {}
        # And with the checks again: each is defined, whatever is left of the crash.
        with _start(medium, up(), cpu(90.0), at=LATER + 2) as store:
            in_force = store.snapshot(1 << 40).definitions
        kept = Kept.of(medium)
        assert list(in_force) == ["cpu_high", "up"]
        assert in_force == kept.in_force == kept.in_force_by_audit
        verify_log(medium, None)

    assert for_each_failure(scenario, check) > 0


def test_a_crash_between_two_definitions_writes_only_the_second_next_time() -> None:
    # Two writes a definition, the log's and the audit's: the third is the second one's.
    medium = copied(_seeded(lambda m: _start(m, at=AT).close()))
    medium.fail_after(3)
    with pytest.raises(SimulatedCrash):
        _start(medium, up(), cpu(90.0))
    medium = medium.crash()
    [first] = Kept.of(medium).facts
    assert first.event == CheckDefined.of(CPU_90, LATER)
    with _start(medium, up(), cpu(90.0), at=LATER + 1) as store:
        in_force = store.snapshot(1 << 40).definitions
    kept = Kept.of(medium)
    assert kept.facts[0] == first
    assert [entry.event for entry in kept.facts[1:]] == [CheckDefined.of(UP, LATER + 1)]
    assert in_force == {"cpu_high": first, "up": kept.facts[1]}
    assert kept.audited == kept.said


def test_a_crash_after_a_definition_and_then_a_config_without_it_removes_the_check() -> None:
    medium = copied(_seeded(lambda m: _start(m, at=AT).close()))
    medium.fail_after(3)
    with pytest.raises(SimulatedCrash):
        _start(medium, up(), cpu(90.0))
    medium = medium.crash()
    _start(medium, up(), at=LATER + 1).close()
    kept = Kept.of(medium)
    [lone, removal, defined] = kept.facts
    assert [entry.event for entry in kept.facts] == [
        CheckDefined.of(CPU_90, LATER),
        CheckRemoved("cpu_high", CPU_90_IDENTITY.partition("@")[2], LATER + 1),
        CheckDefined.of(UP, LATER + 1),
    ]
    assert removal.context == (lone.lsn,)
    assert kept.ended == [(removal.lsn, CPU_90_IDENTITY)]
    assert kept.in_force == kept.in_force_by_audit == {"up": defined}
    verify_log(medium, None)


def test_a_second_crash_at_any_write_of_the_start_after_one_recovers() -> None:
    # The start after a crash is a start that writes too, so it is cut in its turn.
    seed = _seeded(_other_checks)
    whole = copied(seed)
    told = _finished(whole)

    def left_by(write: int, *, torn: bool) -> MemoryMedium | None:
        medium = copied(seed)
        medium.fail_after(write, torn=torn)
        try:
            _finished(medium)
        except SimulatedCrash:
            return medium.crash()
        return None

    def check(medium: MemoryMedium) -> None:
        assert _finished(medium) == told
        assert files(medium) == files(whole)

    crashes = 0
    for torn in (False, True):
        write = 1
        while (left := left_by(write, torn=torn)) is not None:

            def scenario(medium: MemoryMedium, left: MemoryMedium = left) -> None:
                _copy_into(medium, left)
                _finished(medium)

            for_each_failure(scenario, check)
            write += 1
            crashes += 1
    assert crashes >= 12  # six writes, clean and torn


# --- a power cut at every system call, and a disk that fails ------------------------------------


def _seed_directory(given: Callable[[Medium], None], root: Path) -> Path:
    root.mkdir()
    if given is not _nothing:
        with DiskMedium(root, base_of) as medium:
            given(medium)
    return root


def _start_on(ops: CachingOps) -> None:
    with DiskMedium(ops.root, base_of, ops=ops) as medium:
        _finished(medium)


def _tree(root: Path) -> dict[str, bytes]:
    return {
        str(path.relative_to(root)): path.read_bytes()
        for path in sorted(root.rglob("*"))
        if path.is_file()
    }


def _on_disk(root: Path) -> tuple[tuple[Any, ...], Kept]:
    """The next start on the files as they are, and what it leaves."""
    with DiskMedium(root, base_of, ops=Unsynced()) as medium:
        told = _finished(medium)
    with DiskMedium(root, base_of, read_only=True) as medium:
        verify_log(medium, None)
    with DiskMedium(root, base_of, ops=Unsynced()) as medium:
        return told, Kept.of(medium)


@found
def test_a_crash_at_any_write_or_sync_of_a_defining_start_recovers(
    given: Callable[[Medium], None], tmp_path: Path
) -> None:
    seed = _seed_directory(given, tmp_path / "seed")
    whole = tmp_path / "whole"
    shutil.copytree(seed, whole)
    told, kept = _on_disk(whole)
    facts = _written(given)
    assert [entry.event for entry in kept.facts[-len(facts) :]] == facts
    bytes_after = _tree(whole)

    def check(root: Path) -> None:
        now, again = _on_disk(root)
        assert now == told
        assert (again.facts, again.audit) == (kept.facts, kept.audit)
        if given is not _nothing:  # a log begun anew has an id of its own
            assert _tree(root) == bytes_after

    calls = for_each_syscall_failure(_start_on, check, ops=partial(CachingOps, seed=seed))
    assert calls > 4 * len(facts)  # a write and a sync, in the log and in the audit


@pytest.mark.parametrize(
    ("call", "partly", "code"),
    [
        ("write", False, errno.ENOSPC),
        ("write", True, None),
        ("fsync", False, errno.EIO),
        ("fsync", True, errno.EIO),
    ],
    ids=["full-disk", "short-write", "failed-sync", "failed-sync-that-synced"],
)
@found
def test_a_write_that_fails_or_is_short_or_meets_a_full_disk_writes_no_half_definition(
    given: Callable[[Medium], None],
    tmp_path: Path,
    call: str,
    code: int | None,
    *,
    partly: bool,
) -> None:
    # The process lives on, unlike after a power cut, and so does the page cache: the
    # start raises, and the next one is on the files as they stand, or as a power cut
    # after it leaves them.
    seed = _seed_directory(given, tmp_path / "seed")
    probe = CachingOps(tmp_path / "probe", seed=seed)
    _start_on(probe)
    whole = probe.crash()
    told, kept = _on_disk(whole)
    after = _tree(whole)
    failing = [n for n, name in enumerate(probe.calls, 1) if name == call]
    assert len(failing) >= 2 * len(_written(given))
    for n in failing:
        for powered in (True, False):
            ops = CachingOps(tmp_path / f"run-{n}-{powered}", seed=seed)
            ops.fail_after(n, torn=partly, dies=False)
            with pytest.raises(OSError, match=r"injected at|short write") as raised:
                _start_on(ops)
            assert not ops.failure_pending
            if code is not None:
                assert raised.value.errno == code
            root = ops.crash(writeback=powered)
            now, again = _on_disk(root)
            assert now == told
            assert (again.facts, again.audit) == (kept.facts, kept.audit)
            if given is not _nothing:
                assert _tree(root) == after
            shutil.rmtree(root)


@pytest.mark.parametrize(
    ("before", "after", "size"),
    [((), (up,), 17 + 12 + 149), ((up,), (), 17 + 12 + 32)],
    ids=["a definition", "a removal"],
)
def test_a_fact_cut_at_any_byte_is_written_again(
    tmp_path: Path,
    before: tuple[Callable[[], Check], ...],
    after: tuple[Callable[[], Check], ...],
    size: int,
) -> None:
    # Every length a crash can leave of the last record, not half of it alone. The log and
    # the audit are cut apart: the log is written first, so it is never behind.
    whole, seed = tmp_path / "whole", tmp_path / "seed"
    seed.mkdir()
    with DiskMedium(seed, base_of) as medium:
        _start(medium, *(check() for check in before), at=AT).close()
    shutil.copytree(seed, whole)
    with DiskMedium(whole, base_of) as medium:
        _start(medium, *(check() for check in after)).close()
        [log] = [name for name in medium.names() if name.startswith("wal/")]
    written = _tree(whole)
    begins, audit_begins = len(_tree(seed)[log]), len(_tree(seed)[AUDIT])
    ends = len(written[log])
    assert ends - begins == size

    def restarted(log_size: int, audit_size: int) -> None:
        root = tmp_path / "cut"
        shutil.copytree(whole, root)
        for name, kept in ((log, log_size), (AUDIT, audit_size)):
            with (root / name).open("r+b") as file:
                file.truncate(kept)
        with DiskMedium(root, base_of, ops=Unsynced()) as medium:
            _start(medium, *(check() for check in after)).close()
        assert _tree(root) == written, (log_size, audit_size)
        shutil.rmtree(root)

    for cut in range(begins, ends + 1):
        restarted(cut, audit_begins)
    # The audit's record of it, with the log's record whole.
    for cut in range(audit_begins, len(written[AUDIT])):
        restarted(ends, cut)


# --- several facts in one record ----------------------------------------------------------------


def _hot_and_new(medium: Medium) -> list[Recorded[Any]]:
    log = recovered(medium, 1 << 20)
    try:
        return [append_reported(log, CheckDefined.of(one, AT)) for one in (HOT_60, NEW)]
    finally:
        log.close()


def _three_facts(medium: Medium, hot: int, new: int) -> list[Recorded[Any]]:
    log = recovered(medium, 1 << 20)
    name, version = NEW_IDENTITY.split("@")
    try:
        return list(
            log.append_bundle(
                [
                    (CheckDefined.of(UP, LATER), ()),
                    (CheckDefined.of(HOT_65, LATER), (hot,)),
                    (CheckRemoved(name, version, LATER), (new,)),
                ],
                LATER,
            )
        )
    finally:
        log.close()


def _wanted() -> tuple[Check, Check]:
    return up(), Check("hot", {"__name__": "temp"}, 65.0)


def _facts_found(root: Path) -> list[Recorded[Any]]:
    """What a start's reading finds, the torn tail cut away; then what the start of a store
    with the checks of the bundle makes of it is the same, whatever was left."""
    with DiskMedium(root, base_of, ops=Unsynced()) as medium:
        found = Kept.of(medium).facts
        with _start(medium, *_wanted()) as store:
            held = store.snapshot(1 << 40).definitions
    assert {name: entry.event for name, entry in held.items()} == {
        "hot": CheckDefined.of(HOT_65, LATER),
        "up": CheckDefined.of(UP, LATER),
    }
    return found


def test_a_bundle_cut_at_any_byte_is_whole_or_not_there(tmp_path: Path) -> None:
    whole = tmp_path / "whole"
    whole.mkdir()
    with DiskMedium(whole, base_of) as medium:
        before = _hot_and_new(medium)
        [name] = [name for name in medium.names() if name.startswith("wal/")]
        begins = medium.size(name)
        bundle = _three_facts(medium, *(entry.lsn for entry in before))
        assert medium.size(name) == begins + 372
    for cut in range(372 + 1):
        root = tmp_path / "cut"
        shutil.copytree(whole, root)
        with (root / name).open("r+b") as file:
            file.truncate(begins + cut)
        assert _facts_found(root) == before + (bundle if cut == 372 else []), cut
        shutil.rmtree(root)


def test_a_crash_at_the_write_or_the_sync_of_a_bundle_leaves_all_of_it_or_nothing(
    tmp_path: Path,
) -> None:
    seed = tmp_path / "seed"
    seed.mkdir()
    with DiskMedium(seed, base_of) as medium:
        before = _hot_and_new(medium)
    answered: list[Recorded[Any]] = []
    left = set()

    def scenario(ops: CachingOps) -> None:
        answered.clear()
        with DiskMedium(ops.root, base_of, ops=ops) as medium:
            answered.extend(_three_facts(medium, *(entry.lsn for entry in before)))

    def check(root: Path) -> None:
        found = _facts_found(root)
        assert found[:2] == before
        left.add((len(answered), len(found) - 2))
        if answered:  # what was answered is there
            assert found[2:] == answered

    for_each_syscall_failure(scenario, check, ops=partial(CachingOps, seed=seed))
    assert (0, 0) in left
    assert (3, 3) in left
    # Never a part of it; whole and not answered, where the crash came after the sync.
    assert left <= {(0, 0), (0, 3), (3, 3)}
