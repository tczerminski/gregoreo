"""A bundle on a disk that fails, at every call and at every byte (docs/adr/0024, docs/adr/0087).

One bundle replaces `hot`, whose alert is open and owed, removes `up` and defines `new`. The
power is cut at each system call of it, the disk fails at each, and the log and the audit are
cut at each of their bytes. After each the three are as before the bundle or as after it, never
between.

A client that lost the answer sends the same bundle again. It is accepted, each of its facts is
in the log once, and the samples that follow decide what they would have: in the end every file
is, byte for byte, that of a store that met no failure.
"""

import errno
import shutil
from functools import partial
from pathlib import Path
from typing import NamedTuple

import pytest

from gregoreo.facts.domain import DomainEvent, Recorded, SampleAppended
from gregoreo.facts.domain.bundle import Bundle
from gregoreo.facts.domain.checks import Check
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.disk_medium import DiskMedium, FileOps
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.verify import verify_log
from tests.bundling import bundle_of, change, changes, end_of, in_force, on_disk
from tests.check_facts import (
    HOT_60,
    HOT_60_IDENTITY,
    HOT_65,
    HOT_65_IDENTITY,
    NEW,
    NEW_IDENTITY,
    UP,
    UP_IDENTITY,
)
from tests.definitions_kept import Kept, records
from tests.disk_faults import CachingOps, Unsynced, for_each_syscall_failure
from tests.shard_starts import Lives, Shard
from tests.test_a_start_in_bundles import Trace

SEGMENT = 1 << 20
FIRST = 29
# The record: its first fact, then the 161 bytes of `HOT_65`, the 32 of the removal and the 152
# of `NEW`.
RECORD = FIRST + 161 + 32 + 152


class Bundled(NamedTuple):
    """A shard before the bundle, the bundle, and the shard after it and after what follows."""

    before: Path
    bundle: Bundle
    lsns: tuple[int, ...]
    after: Path
    ended: Path
    owed: tuple[object, ...]


def _open(data: Path, ops: FileOps | None = None) -> Shard:
    shard = Shard(data, segment_size=SEGMENT)
    try:
        shard.start(None, ops=ops or Unsynced())
    except BaseException:
        shard.stop()
        raise
    return shard


def _go_on(shard: Shard) -> None:
    """Over the threshold of all, then under it for `hot`."""
    shard.sample(3_000, 66.0)
    shard.sample(4_000, 64.0)


@pytest.fixture(scope="module")
def bundled(tmp_path_factory: pytest.TempPathFactory) -> Bundled:
    root = tmp_path_factory.mktemp("bundled")
    before, after, ended = root / "before", root / "after", root / "ended"
    before.mkdir()
    with _open(before) as shard:
        change(shard.store, {"hot": HOT_60, "up": UP})
        shard.sample(1_000, 66.0)
        bundle = bundle_of(
            shard.store, *changes(shard.store, {"hot": HOT_65, "up": None, "new": NEW})
        )
        record = end_of(shard.store)
    shutil.copytree(before, after)
    with _open(after) as shard:
        lsns = shard.store.report_bundle(bundle)
        assert lsns == (record + FIRST, record + FIRST + 161, record + FIRST + 193)
        hot, up, new = lsns
        assert end_of(shard.store) == record + RECORD
        shutil.copytree(after, ended)
    with _open(ended) as shard:
        _go_on(shard)
        [_, fired, resolved] = [entry.lsn for entry in shard.facts(SampleAppended)]
        # By hand: both that are left fire at the first sample, and `hot` resolves at the next.
        owed = shard.owed()
        assert owed == [
            (HOT_60_IDENTITY, "closing", hot),
            (UP_IDENTITY, "closing", up),
            (HOT_65_IDENTITY, "firing", fired, 3_000, 66.0, "a"),
            (NEW_IDENTITY, "firing", fired, 3_000, 66.0, "a"),
            (HOT_65_IDENTITY, "ok", resolved, 4_000, 64.0, "a"),
        ]
        assert isinstance(new, int)
    return Bundled(before, bundle, (hot, up, new), after, ended, tuple(owed))


def _whole_or_nothing(bundled: Bundled, store: TimeSeriesStore) -> bool:
    """Whether the bundle is there; if it is, all of it."""
    hot, _, new = bundled.lsns
    held = in_force(store)
    if held == {"hot": hot, "new": new}:
        return True
    assert set(held) == {"hot", "up"}
    assert max(held.values()) < hot
    return False


def _the_same_in_the_end(bundled: Bundled, data: Path) -> bool:
    """A start on what the failure left; then the client and the samples go on. Whether the
    bundle was there at the start."""
    with _open(data) as shard:
        there = _whole_or_nothing(bundled, shard.store)
        assert on_disk(data) == on_disk(bundled.after if there else bundled.before)
        hot, _, new = bundled.lsns
        so_already = (hot, 0, new)  # of `up` nothing is in force that a repeat could name
        first = shard.store.report_bundle(bundled.bundle)
        assert first == (so_already if there else bundled.lsns)
        assert shard.store.report_bundle(bundled.bundle) == so_already
        assert on_disk(data) == on_disk(bundled.after)
        _go_on(shard)
        assert tuple(shard.owed()) == bundled.owed
    assert on_disk(data) == on_disk(bundled.ended)
    with DiskMedium(data, base_of, ops=Unsynced()) as medium:
        [_, (_, _, told)] = records(medium)
        assert tuple(fact.lsn for fact in told) == bundled.lsns
        verify_log(medium)
    return there


def test_a_power_cut_at_every_call_leaves_all_of_a_bundle_or_nothing(bundled: Bundled) -> None:
    left: list[bool] = []

    def scenario(ops: CachingOps) -> None:
        with _open(ops.root, ops) as shard:
            shard.store.report_bundle(bundled.bundle)

    calls = for_each_syscall_failure(
        scenario,
        lambda root: left.append(_the_same_in_the_end(bundled, root)),
        ops=partial(CachingOps, seed=bundled.before),
    )
    # Two cuts at each call, and the run that met none. Once it is there it is there for good.
    assert len(left) == 2 * calls + 1
    assert left == sorted(left)
    assert {True, False} == set(left)


@pytest.mark.parametrize("file", ["the log", "the audit"])
def test_a_bundle_cut_at_every_byte_is_there_or_is_not(
    bundled: Bundled, tmp_path: Path, file: str
) -> None:
    """Of the log: none of it is there but with the last byte. Of the audit: the log is whole,
    so all of the bundle is there, and the start audits it."""
    if file == "the log":
        [name] = [name for name in on_disk(bundled.after) if name.endswith(".seg")]
    else:
        name = AUDIT
    whole = (bundled.after / name).read_bytes()
    since = (bundled.before / name).stat().st_size
    assert since < len(whole)
    if file == "the log":
        assert len(whole) - since == RECORD
    for size in range(since, len(whole) + 1):
        data = tmp_path / "cut"
        shutil.copytree(bundled.before if file == "the log" else bundled.after, data)
        (data / name).write_bytes(whole[:size])
        there = _the_same_in_the_end(bundled, data)
        assert there == (file == "the audit" or size == len(whole)), f"cut at {size - since}"
        shutil.rmtree(data)


FAILURES = pytest.mark.parametrize(
    ("call", "partly", "code"),
    [
        ("write", False, errno.ENOSPC),
        ("write", True, None),
        ("fsync", False, errno.EIO),
        ("fsync", True, errno.EIO),
    ],
    ids=["a full disk", "a short write", "a failed sync", "a failed sync that synced"],
)


def _calls_of_a_bundle(bundled: Bundled, scratch: Path) -> list[str]:
    """The calls that a bundle makes, on a store that is open."""
    probe = CachingOps(scratch, seed=bundled.before)
    with _open(probe.root, probe) as shard:
        opened = len(probe.calls)
        shard.store.report_bundle(bundled.bundle)
        return probe.calls[opened:]


@FAILURES
@pytest.mark.parametrize("power_cut", [False, True], ids=["restart", "power cut"])
@pytest.mark.parametrize("which", [0, 1], ids=["the log", "the audit"])
def test_a_disk_that_fails_leaves_all_of_a_bundle_or_nothing(
    bundled: Bundled,
    tmp_path: Path,
    call: str,
    code: int | None,
    which: int,
    *,
    partly: bool,
    power_cut: bool,
) -> None:
    """The process lives on, and raises: nobody is told that the bundle passed. The next start
    is on the files as they stand, or as a power cut after it leaves them."""
    calls = _calls_of_a_bundle(bundled, tmp_path / "probe")
    assert calls.count("write") == calls.count("fsync") == 2
    failing = [n for n, name in enumerate(calls, 1) if name == call][which]
    ops = CachingOps(tmp_path / "run", seed=bundled.before)
    with _open(ops.root, ops) as shard:
        ops.fail_after(failing, torn=partly, dies=False)
        with pytest.raises(OSError, match=r"injected at|short write") as raised:
            shard.store.report_bundle(bundled.bundle)
        assert not ops.failure_pending
        assert code is None or raised.value.errno == code
    _the_same_in_the_end(bundled, ops.crash(writeback=not power_cut))


@FAILURES
def test_a_store_whose_log_failed_took_nothing_in(
    bundled: Bundled, tmp_path: Path, call: str, code: int | None, *, partly: bool
) -> None:
    """Before the record is durable nothing of it is in memory: no check begins or ends, no
    alert is closed, and nothing is owed or audited. After a refused write the store takes the bundle still; after
    the others its log takes no write at all, a sample's as little as a bundle's."""
    calls = _calls_of_a_bundle(bundled, tmp_path / "probe")
    lives = Lives()
    ops = CachingOps(tmp_path / "run", seed=bundled.before)
    with Shard(ops.root, segment_size=SEGMENT) as shard:
        shard.start(None, lives, ops=ops)
        built, owed, audit = len(lives.made), shard.owed(), list(shard.store.audit())
        held, state = shard.store.defined(), shard.snapshot()
        ops.fail_after(calls.index(call) + 1, torn=partly, dies=False)
        with pytest.raises(OSError, match=r"injected at|short write"):
            shard.store.report_bundle(bundled.bundle)
        assert len(lives.made) == built
        assert (shard.store.defined(), shard.snapshot()) == (held, state)
        assert (shard.owed(), list(shard.store.audit())) == (owed, audit)
        if code == errno.ENOSPC:
            # Both that the bundle would have ended are given their samples still.
            end = end_of(shard.store)
            ats = [shard.sample(3_000, 66.0), shard.sample(3_000, 0.1, {"__name__": "up"})]
            assert {check.identity: check.samples[-1:] for check in lives.made} == {
                HOT_60_IDENTITY: [ats[0]],
                UP_IDENTITY: [ats[1]],
            }
            later = end_of(shard.store) - end
            assert shard.store.report_bundle(bundled.bundle) == tuple(
                lsn + later for lsn in bundled.lsns
            )
            return
        for write in (
            lambda: shard.store.report_bundle(bundled.bundle),
            lambda: shard.sample(3_000, 66.0),
        ):
            with pytest.raises(OSError, match="WAL - "):
                write()
        assert shard.store.defined() == held


@FAILURES
def test_a_store_whose_audit_failed_owes_what_its_log_says(
    bundled: Bundled, tmp_path: Path, call: str, code: int | None, *, partly: bool
) -> None:
    """The record is durable by then, so the bundle is in force. The store says so as the next
    start will, its closings with it, though it could not audit them."""
    calls = _calls_of_a_bundle(bundled, tmp_path / "probe")
    [_, failing] = [n for n, name in enumerate(calls, 1) if name == call]
    hot, up, _ = bundled.lsns
    ops = CachingOps(tmp_path / "run", seed=bundled.before)
    with _open(ops.root, ops) as shard:
        ops.fail_after(failing, torn=partly, dies=False)
        with pytest.raises(OSError, match=r"injected at|short write") as raised:
            shard.store.report_bundle(bundled.bundle)
        assert code is None or raised.value.errno == code
        assert _whole_or_nothing(bundled, shard.store)
        assert shard.owed() == [(HOT_60_IDENTITY, "closing", hot), (UP_IDENTITY, "closing", up)]
        owed, state = shard.owed(), shard.snapshot()
    with _open(ops.crash(writeback=True)) as shard:
        assert (shard.owed(), shard.snapshot()) == (owed, state)


def test_the_log_is_synced_before_anything_comes_of_the_bundle(
    bundled: Bundled, tmp_path: Path
) -> None:
    """At the moment a check is built, and at that a projection is told, the record is on the
    disk and the audit has nothing of it."""
    shutil.copytree(bundled.before, tmp_path / "data")
    trace, met = Trace(), list[list[tuple[str, str]]]()
    lives = Lives()

    def check_of(definition: bytes) -> Check:
        met.append(list(trace.calls))
        return lives(definition)

    class _Told:
        def apply(self, _: Recorded[DomainEvent]) -> None:
            met.append(list(trace.calls))

    with Shard(tmp_path / "data", segment_size=SEGMENT) as shard:
        shard.start(None, check_of, ops=trace)
        shard.store.subscribe(_Told())
        trace.calls.clear()
        met.clear()
        shard.store.report_bundle(bundled.bundle)
    assert met == [[("write", "log"), ("sync", "log")]] * 5  # two are built, three are told


class _Heard:
    """A plain projection, that keeps the facts it is told."""

    def __init__(self) -> None:
        self.facts: list[Recorded[DomainEvent]] = []

    def apply(self, entry: Recorded[DomainEvent]) -> None:
        self.facts.append(entry)


def test_nobody_is_told_of_a_fact_that_a_power_cut_takes_back(bundled: Bundled) -> None:
    heard, met = _Heard(), set()

    def scenario(ops: CachingOps) -> None:
        heard.facts.clear()
        with _open(ops.root, ops) as shard:
            shard.store.subscribe(heard)
            shard.store.report_bundle(bundled.bundle)

    def check(root: Path) -> None:
        with DiskMedium(root, base_of, ops=Unsynced()) as medium:
            kept = [fact for fact in Kept.of(medium).facts if fact.lsn >= bundled.lsns[0]]
        told = [fact for fact in heard.facts if fact.lsn >= bundled.lsns[0]]
        assert told == kept[: len(told)]
        met.add((len(told), len(kept)))

    for_each_syscall_failure(scenario, check, ops=partial(CachingOps, seed=bundled.before))
    # Not at all, or written and told of; and between the two the cut after the sync.
    assert met - {(0, 3)} == {(0, 0), (3, 3)}
