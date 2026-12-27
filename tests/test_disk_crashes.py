"""A power cut at every system call of a store on disk (docs/adr/0039).

The memory model's sweeps (tests/faults.py) prove LogWriter's rules over
MemoryMedium; they can't see DiskMedium's own calls: a create whose
directory was never synced, an unlink a power cut undoes, bytes written but
not yet synced. Here every call DiskMedium and WriteAheadLog make goes
through CachingOps (tests/disk_faults.py), which keeps what is only in the
page cache apart from what is durable, and the sweep cuts the power at each
call in turn. It proves our calls, not a filesystem's behaviour (the LazyFS
job does that).
"""

import contextlib
import errno
import os
import shutil
from collections import Counter
from collections.abc import Callable, Iterator
from os import PathLike
from pathlib import Path
from typing import Any, Literal, override

import pytest

from gregoreo import ingest
from gregoreo.facts.domain import (
    Delivered,
    Labels,
    Receipt,
    SampleAppended,
    SeriesDefined,
    SeriesDropped,
)
from gregoreo.facts.domain.audit import DeliveredEntry
from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.delivery import NotificationName
from gregoreo.facts.domain.port import (
    LabelledSamples,
    LabelledSeries,
    RefusalCode,
    ReportedDelivered,
)
from gregoreo.facts.infrastructure.catalog import catalog_name
from gregoreo.facts.infrastructure.disk_medium import DiskMedium, FileOps
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests import test_reported_deliveries as deliveries
from tests.check_facts import CPU_90, UP
from tests.definitions_kept import cpu, up
from tests.delivering import delivering
from tests.disk_faults import ALLOCATING, CachingOps, Unsynced, for_each_syscall_failure
from tests.explain_store import Receipts
from tests.port_client import StreamOver
from tests.serving import Exited
from tests.serving_port import Serving, serving_port
from tests.stores import events_from, log_of, open_test_store, with_log
from tests.test_retention import Clock

CPU = {"__name__": "cpu"}
A = {**CPU, "host": "a"}
B = {**CPU, "host": "b"}
# Small enough to roll every two or three batches, so the scenario starts
# several segments (each with a snapshot), deletes some by TTL and writes a
# catalog generation, in a few hundred calls: the sweep runs it once per call.
_SEGMENT_SIZE = 64
_TTL = 3
_LAST = 7


def _batch(t: int) -> list[tuple[dict[str, str], int, float]]:
    """Batch t's samples: b at every t, and a series of its own, so that each
    acknowledged batch has a sample `latest` can show (b alone would show
    only the newest)."""
    if t == 1:
        return [(A, 1, 1.0), (B, 1, 1.0)]
    return [(B, t, float(t)), ({**CPU, "batch": str(t)}, t, -float(t))]


def _store(m: DiskMedium, clock: Clock, retention: Retention | None = None) -> TimeSeriesStore:
    # The roots' one builder as the tests build it (open_test_store), with
    # the settings one by one: some runs need no retention, which a Config
    # can't say.
    # Two checks, of no series of the scenario: every start writes, or finds, their
    # definitions (docs/adr/0086).
    checks = [up(), cpu(90.0)]
    return open_test_store(m, checks, None, clock, segment_size=_SEGMENT_SIZE, retention=retention)


Op = tuple[str, int]


class Journal:
    """What the scenario asked for: calls that returned, in order, and the one that
    raised, with where it came among them (a restart may write more after it)."""

    def __init__(self) -> None:
        self.acked: list[Op] = []
        self.inflight: Op | None = None
        self.inflight_at = 0
        self.opened = 0

    def reset(self) -> None:
        self.acked.clear()
        self.inflight = None

    def start(self, op: Op) -> None:
        self.inflight, self.inflight_at = op, len(self.acked)

    def done(self) -> None:
        assert self.inflight is not None
        self.acked.append(self.inflight)
        self.inflight = None

    def send(self, s: TimeSeriesStore, t: int) -> None:
        self.start(("batch", t))
        result = s.append_batch(_batch(t))
        assert not result.rejected
        self.done()

    def drop(self, s: TimeSeriesStore) -> None:
        self.start(("drop", 0))
        s.drop_series({"host": "a"}, "decommissioned")
        self.done()

    def histories(self) -> list[list[Op]]:
        """Every order of ops the log may hold: without the one in flight, and with it."""
        if self.inflight is None:
            return [self.acked]
        at = self.inflight_at
        return [self.acked, [*self.acked[:at], self.inflight, *self.acked[at:]]]


Sample = tuple[Labels, int, float]


def _samples(history: list[Op]) -> list[Sample]:
    return [
        (Labels.of(lbl), t, v) for kind, b in history if kind == "batch" for lbl, t, v in _batch(b)
    ]


def _scenario(journal: Journal) -> Callable[[CachingOps], None]:
    def scenario(ops: CachingOps) -> None:
        journal.reset()
        clock = Clock(1)
        with (
            DiskMedium(ops.root, base_of, ops=ops) as m,
            _store(m, clock, Retention(ttl_ms=_TTL)) as s,
        ):
            journal.send(s, 1)
            journal.drop(s)
            for t in range(2, _LAST + 1):
                clock.now = t
                journal.send(s, t)

    return scenario


def _recovered(root: str | PathLike[str]) -> tuple[dict[Labels, tuple[int, float]], list[Sample]]:
    """What a new process reads: the newest sample of every series, and every
    sample record the log still holds, in LSN order."""
    # On the real files the crash left, through the real calls, but without
    # their syncs: the directory is deleted once checked, so the restart's
    # own durability is not under test, and syncs cost time for nothing the
    # sweep checks. The cost is a measurement taken on macOS before ADR 0052
    # (Linux only), where each sync was an F_FULLFSYNC of milliseconds, two
    # thirds of the sweep's time; on Linux it has not been measured. Options
    # were real syncs (about 3x slower there) or this.
    #
    # A recovery that raises is a failed check too, not an error of the
    # test: a missing file between two segments, say, is WALCorrupted.
    try:
        with DiskMedium(root, base_of, ops=Unsynced()) as m, _store(m, Clock(_LAST)) as s:
            latest = {labels: (x.timestamp, x.value) for _, labels, x in s.latest(CPU)}
            in_force = {name: d.event.definition for name, d in s.snapshot(0).definitions.items()}
            assert in_force == {"cpu_high": CPU_90, "up": UP}
            # From the catalog (definitions of series whose segment is gone)
            # through every surviving segment.
            labels: dict[int, Labels] = {}
            logged: list[Sample] = []
            for record in log_of(s).replay(0):
                event = record.event
                if isinstance(event, SeriesDefined):
                    labels[event.series_id] = event.labels
                elif isinstance(event, SampleAppended):
                    x = event.sample
                    logged.append((labels[event.series_id], x.timestamp, x.value))
            return latest, logged
    except Exception as error:
        raise AssertionError(f"recovery failed: {error!r}") from error


def _check(journal: Journal) -> Callable[[Path], None]:
    """The acknowledgement rule: every call that returned is there, the one that
    raised may or may not be, and nothing never written is."""

    def check(root: Path) -> None:
        seen, logged = _recovered(root)
        # Sample by sample: the log holds exactly what was acknowledged, from
        # the first sample retention kept on, with the one in flight in its
        # place or not at all. No duplicate, no gap, nothing invented. Only
        # a prefix may be gone (TTL deletes the oldest segments); latest,
        # below, says how much of it had to stay.
        assert any(
            logged == full[len(full) - len(logged) :] for full in map(_samples, journal.histories())
        ), f"the log's samples are no suffix of what was written: {logged}"
        possible = [*journal.acked, *([journal.inflight] if journal.inflight else [])]
        batches = [t for kind, t in possible if kind == "batch"]
        # A suffix may also be too short: every acknowledged sample retention
        # could not have deleted (its segment's newest sample is at least
        # this one's, within the TTL) must be among them.
        now = max((t for t in batches if t <= _LAST), default=0)  # the scenario's clock
        kept = set(logged)
        for sample in _samples(journal.acked):
            assert sample[1] < now - _TTL or sample in kept, f"lost from the log: {sample}"
        acked = [t for kind, t in journal.acked if kind == "batch"]
        written = {(Labels.of(lbl), t, v) for b in batches for lbl, t, v in _batch(b)}
        # Nothing invented: each series shows a sample some batch wrote.
        for labels, (t, v) in seen.items():
            assert (labels, t, v) in written, f"never written: {labels} {t} {v}"
        if not acked:
            return
        # The newest acknowledged batch, or the one in flight after it.
        assert seen.get(Labels.of(B), (0,))[0] >= max(acked), f"batch {max(acked)} missing"
        # Every acknowledged batch's own series, unless the TTL may have
        # dropped it: silent since t, it goes at a roll with now - TTL > t.
        for t in acked:
            if t > 1 and t >= now - _TTL:
                assert Labels.of({**CPU, "batch": str(t)}) in seen, f"batch {t} missing"
        if ("drop", 0) in journal.acked:
            assert Labels.of(A) not in seen, "an acknowledged drop came back"
        elif ("batch", 1) in journal.acked and journal.inflight != ("drop", 0) and now - _TTL <= 1:
            assert Labels.of(A) in seen, "batch 1 missing"

    return check


def test_the_scenario_rolls_deletes_drops_and_starts_a_catalog_generation(tmp_path: Path) -> None:
    # What the sweep below cuts the power in: without a failure, every part
    # of the disk medium's life (several segments, TTL deletes, a drop, a
    # catalog generation past the first) is in it.
    journal = Journal()
    ops = CachingOps(tmp_path / "data")
    _scenario(journal)(ops)
    root = ops.crash()
    with DiskMedium(root, base_of) as m:
        names = m.names()
        with _store(m, Clock(_LAST)) as s:
            segments = log_of(s).segments()
    assert len(segments) > 2
    assert segments[0].start > 0  # TTL deleted the oldest
    assert catalog_name(0) not in names
    assert sum(n.startswith("series.") for n in names) == 1
    assert len(journal.acked) == _LAST + 1
    _check(journal)(root)
    # A few hundred calls: the sweep runs the scenario once per call.
    assert 100 < len(ops.calls) < 400


# FileOps' calls, as CachingOps.calls names them (an O_CREAT open is "create").
_CALL_KINDS = frozenset(
    {"open", "create", "write", "pread", "fsync", "truncate", "unlink"}
    | {"sync_directory", "listdir", "mkdir", "fstat_size", "lock", "close"}
)


def test_every_system_call_crash_recovers() -> None:
    journal = Journal()
    # Every kind of call but truncate, which only a recovery that cuts a torn
    # tail makes: the checks' restarts, and the ENOSPC restarts below on
    # CachingOps.
    kinds = {*_CALL_KINDS} - {"truncate"}
    calls = for_each_syscall_failure(_scenario(journal), _check(journal), calls=kinds)
    assert calls > 100


class ForgetsCreateSync(CachingOps):
    """A mutant DiskMedium: a new file's directory is never synced.

    Through the file ops, where WriteAheadLog makes the call (DiskMedium
    hands it the ops): the sync right after an O_EXCL create returns
    without doing anything.
    """

    strict = False  # it breaks the model's rule on purpose
    _created = False

    @override
    def open(self, path: str | PathLike[str], flags: int, mode: int = 0o644) -> int:
        fd = super().open(path, flags, mode)
        self._created = bool(flags & os.O_EXCL)
        return fd

    @override
    def sync_directory(self, path: str | PathLike[str]) -> None:
        if self._created:
            self._created = False
            return
        super().sync_directory(path)


class ForgetsMkdirSync(CachingOps):
    """A mutant DiskMedium: wal/ is made but neither it nor the root is synced."""

    _skip = 0

    @override
    def mkdir(self, path: str | PathLike[str]) -> None:
        super().mkdir(path)
        self._skip = 2

    @override
    def sync_directory(self, path: str | os.PathLike[str]) -> None:
        if self._skip:
            self._skip -= 1
            return
        super().sync_directory(path)


class ForgetsUnlinkSync(CachingOps):
    """A mutant DiskMedium: a delete's directory sync is skipped."""

    strict = False  # it breaks the model's rule on purpose
    _unlinked = False

    @override
    def unlink(self, path: str | PathLike[str]) -> None:
        super().unlink(path)
        self._unlinked = True

    @override
    def sync_directory(self, path: str | PathLike[str]) -> None:
        if self._unlinked:
            self._unlinked = False
            return
        super().sync_directory(path)


class ForgetsFsync(CachingOps):
    """A mutant WriteAheadLog: an append returns without its bytes being durable."""

    @override
    def fsync(self, fd: int) -> None:
        if self._call("fsync"):
            raise self._fail("fsync")


@pytest.mark.parametrize("mutant", [ForgetsCreateSync, ForgetsMkdirSync])
def test_a_forgotten_directory_sync_is_caught(mutant: type[CachingOps]) -> None:
    # The sweep is only worth its runtime if it fails on the bugs it exists
    # for. A forgotten create sync: a segment whose records were synced, in a
    # directory whose entry for it was not, is gone after a power cut, and
    # its batches with it (or the catalog, synced later, names series the
    # log lost). The same for wal/ itself.
    journal = Journal()
    with pytest.raises(AssertionError, match=r"missing|recovery failed"):
        for_each_syscall_failure(_scenario(journal), _check(journal), ops=mutant)


def test_a_forgotten_unlink_sync_is_repaired_by_its_deletion_fact() -> None:
    # A deleted segment that comes back after a power cut, beside the
    # catalog generation that outlived it. Its RetentionForced was durable
    # before the unlink, in the active segment, so the next start deletes it
    # again; and a start deletes such a segment unread (its catalog check is
    # the full read's, `verify`'s, see LogWriter.delete_segment). Before,
    # that delete read it, found definitions the catalog had let go, and
    # refused: the sweep caught this mutant so. Now the mutant is repaired,
    # not caught, and the sync after an unlink stays for the window before
    # the next start: a full read (`verify`) of the directory in it reads
    # the segment back.
    journal = Journal()
    for_each_syscall_failure(_scenario(journal), _check(journal), ops=ForgetsUnlinkSync)


def test_a_forgotten_fsync_is_caught() -> None:
    # An append that returns before its bytes are durable. (An unsynced
    # truncate is not caught, and needn't be: it brings back a torn tail
    # recovery cuts again, and the next append's fsync syncs the size
    # anyway; no crash can tell the two apart.)
    journal = Journal()
    with pytest.raises(AssertionError, match=r"missing|recovery failed"):
        for_each_syscall_failure(_scenario(journal), _check(journal), ops=ForgetsFsync)


@pytest.mark.parametrize("partly", [False, True], ids=["refused", "partly-done"])
def test_enospc_fails_the_store_and_recovers(tmp_path: Path, *, partly: bool) -> None:
    # The disk fills up during an append or a roll. ENOSPC
    # is not a power cut: the process lives on, and so does the page cache.
    # The store must raise (ingest's fail-stop, docs/adr/0039), and a new process
    # must recover every acknowledged batch, from the cache as it stands
    # and from what a power cut after it would leave. A full disk refuses
    # the whole call, or does part of it: a short write, or a file created
    # whose fd never came back. Both, at every call that allocates.
    journal = Journal()
    probe = CachingOps(tmp_path / "probe")
    _scenario(journal)(probe)
    allocating = [i for i, call in enumerate(probe.calls, 1) if call in ALLOCATING]
    assert {probe.calls[i - 1] for i in allocating} == ALLOCATING
    cuts = 0
    for n in allocating:
        ops = CachingOps(tmp_path / f"run-{n}")
        ops.fail_after(n, torn=partly, dies=False)
        with pytest.raises(
            OSError, match=r"No space left on device \(injected at|short write"
        ) as raised:
            _scenario(journal)(ops)
        assert not ops.failure_pending
        if partly and probe.calls[n - 1] == "write":
            assert "short write" in str(raised.value)
        else:
            assert raised.value.errno == errno.ENOSPC
        # A restart after the fail-stop, with the cache still there: the
        # recovery runs on the same files, cutting what a short write left,
        # and the log takes writes again.
        before = len(ops.calls)
        with DiskMedium(ops.root, base_of, ops=ops) as m, _store(m, Clock(_LAST)) as s:
            s.append_batch(_batch(_LAST + 1))
        cuts += "truncate" in ops.calls[before:]
        journal.acked.append(("batch", _LAST + 1))
        _check(journal)(ops.crash())
    # A short write leaves a torn tail that recovery cuts; a refused one doesn't.
    assert bool(cuts) == partly


def _through_ingest(journal: Journal, ops: CachingOps) -> BaseException | None:
    """Batches 1.. as frames of a client of the port; what ended `serve`, if the log failed.
    `journal.opened` is the calls made opening the store."""
    journal.reset()
    clock = Clock(1)
    with DiskMedium(ops.root, base_of, ops=ops) as m:
        store = _store(m, clock, Retention(ttl_ms=_TTL))
        journal.opened = len(ops.calls)
        with serving_port(store) as served:
            client = served.client()
            for t in range(1, _LAST + 1):
                clock.now = t
                journal.start(("batch", t))
                try:
                    assert client.report(_frame(_batch(t))).refused == ()
                except StreamOver:  # not acknowledged: the process is gone
                    return served.death()
                journal.done()
        return None


def _frame(batch: list[tuple[dict[str, str], int, float]]) -> LabelledSamples:
    return LabelledSamples(
        tuple(LabelledSeries(tuple(labels.items()), ((t, value),)) for labels, t, value in batch)
    )


@pytest.mark.parametrize(
    ("call", "partly"),
    [("write", False), ("write", True), ("fsync", False), ("fsync", True)],
    ids=["enospc", "short-write", "fsync-eio", "fsync-eio-after-sync"],
)
def test_a_log_failure_fail_stops_ingest_and_recovers(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, call: str, *, partly: bool
) -> None:
    # Fail-stop is the serve loop's, not the store's (port/serving.py): the
    # store raises and would take the next batch, e.g. after a refused write,
    # where nothing is wrong with the file, or after a failed sync of the
    # audit log, whose poisoned handle refuses only its own appends. Its
    # memory may be half applied, which only the loop knows to distrust: it
    # answers nobody and exits (ingest's exit 70, docs/adr/0039).
    # At every write (ENOSPC, refused or short) and every fsync (EIO, the
    # bytes durable or not) once the store is open: the failed batch gets no
    # answer, the process ends, and a restart, on the cache as it stands and
    # after a power cut, recovers every acknowledged batch.
    journal = Journal()
    probe = CachingOps(tmp_path / "probe")
    assert _through_ingest(journal, probe) is None
    targets = [i for i, c in enumerate(probe.calls, 1) if c == call and i > journal.opened]
    assert len(targets) > _LAST
    for n in targets:
        ops = CachingOps(tmp_path / f"run-{n}")
        ops.fail_after(n, torn=partly, dies=False)
        caplog.clear()
        ended = _through_ingest(journal, ops)
        assert isinstance(ended, Exited), f"no fail-stop at {call} {n}: {ended!r}"
        cause = "Input/output error" if call == "fsync" else "No space left on device"
        assert ("short write" if partly and call == "write" else cause) in caplog.text
        # "fsync-eio" passes partly because CachingOps is optimistic about a
        # failed fsync: the bytes stay in its cache, still dirty, and the
        # restart's recover() syncs them for real. Linux may instead mark
        # them clean without writing them (fsyncgate), which no restart in
        # the same boot can see; ADR 0039 names that limit. What this shows
        # is the fail-stop and a recovery that holds every acknowledged
        # batch, not that a lost write is found.
        with DiskMedium(ops.root, base_of, ops=ops) as m, _store(m, Clock(_LAST)) as s:
            s.append_batch(_batch(_LAST + 1))
        journal.acked.append(("batch", _LAST + 1))
        _check(journal)(ops.crash())


def test_a_store_alone_takes_the_next_batch_after_a_refused_write(tmp_path: Path) -> None:
    # Why the serve loop ends the process: the store raises ENOSPC at the
    # batch's own write, and nothing in it refuses the next one.
    probe = CachingOps(tmp_path / "probe")
    with DiskMedium(probe.root, base_of, ops=probe) as m, _store(m, Clock(1)) as s:
        opened = len(probe.calls)
        s.append_batch(_batch(1))
    write = probe.calls.index("write", opened) + 1 - opened
    bare = CachingOps(tmp_path / "bare")
    with DiskMedium(bare.root, base_of, ops=bare) as m, _store(m, Clock(1)) as s:
        bare.fail_after(write, dies=False)
        with pytest.raises(OSError, match="No space left on device") as refused:
            s.append_batch(_batch(1))
        assert refused.value.errno == errno.ENOSPC
        assert s.append_batch(_batch(2)).lsns[0] is not None


def test_a_store_alone_still_owes_what_a_refused_write_was_to_say(tmp_path: Path) -> None:
    # Forgotten before the write, the notification would be gone with nothing in the log that
    # says so: the next report of it is refused, and only a restart owes it again.
    def owing(m: DiskMedium) -> tuple[TimeSeriesStore, list[NotificationName]]:
        store = open_test_store(m, [deliveries.cpu()], None, Clock(7))
        return store, deliveries.owing(store, "a", "b")

    probe = CachingOps(tmp_path / "probe")
    with DiskMedium(probe.root, base_of, ops=probe) as m:
        store, owed = owing(m)
        with store:
            before = len(probe.calls)
            assert store.report_delivered([deliveries.sent(owed[0])]) == []
    write = probe.calls.index("write", before) + 1 - before
    bare = CachingOps(tmp_path / "bare")
    with DiskMedium(bare.root, base_of, ops=bare) as m:
        store, owed = owing(m)
        with store:
            bare.fail_after(write, dies=False)
            with pytest.raises(OSError, match="No space left on device") as refused:
                store.report_delivered([deliveries.sent(owed[0])])
            assert refused.value.errno == errno.ENOSPC
            assert deliveries.names(store) == owed
            assert store.report_delivered([deliveries.sent(owed[0])]) == []
            assert deliveries.names(store) == owed[1:]
            told = [e.event for e in events_from(log_of(store)) if isinstance(e.event, Delivered)]
            assert [one.name for fact in told for one in fact.deliveries] == owed[:1]


# --- a report of deliveries on a disk that fails -------------------------------------


@contextlib.contextmanager
def _ingest_with_alerts(
    root: str | PathLike[str], ops: FileOps
) -> Iterator[tuple[TimeSeriesStore, Serving]]:
    """An `ingest` whose check fires for each host, and its loop."""
    with (
        DiskMedium(root, base_of, ops=ops) as m,
        open_test_store(m, [deliveries.cpu()], None, Clock(7)) as store,
        serving_port(store) as served,
    ):
        yield store, served


@pytest.mark.parametrize("power_cut", [False, True], ids=["restart", "power-cut"])
@pytest.mark.parametrize("partly", [False, True], ids=["refused", "partly-done"])
def test_a_report_of_deliveries_that_fails_at_any_call_is_accepted_once(
    tmp_path: Path, *, partly: bool, power_cut: bool
) -> None:
    # Ten of the largest receipts are 41 KB, so the two deliveries take two records; the
    # outage they end is a third, and the audit comes after the log. Every system call of
    # the frame fails in turn: a write refused (ENOSPC) or short, any other before its
    # effect or after it (EIO). Then the process ends without a word to the client, and the
    # next one starts on the cache as it stands, or on what a power cut leaves of it.
    receipts = (Receipt(*["x" * 1_024] * 4),) * 10

    def alerts(store: TimeSeriesStore) -> tuple[list[NotificationName], ReportedDelivered]:
        """What is owed, with an outage open, and the report that it went out."""
        owed = deliveries.owing(store, "a", "b")
        assert store.report_delivery_failed([deliveries.failed(owed[0])]) == []
        return owed, ReportedDelivered(tuple(deliveries.sent(name, *receipts) for name in owed))

    probe = Traced(tmp_path / "probe")
    with _ingest_with_alerts(probe.root, probe) as (store, served):
        _, frame = alerts(store)
        before = len(probe.calls)
        assert served.client().report(frame).refused == ()
        calls = probe.calls[before:]
    writes = {n: probe.on[before + n] for n, call in enumerate(calls, 1) if call == "write"}
    first, second, _, *audited = writes
    assert [is_segment(path) for path in writes.values()] == [True] * 3 + [False] * len(audited)
    assert {writes[n] for n in audited} == {"audit.log"}
    assert [calls[n] for n in writes] == ["fsync"] * len(writes)  # the call after each

    for n in range(1, len(calls) + 1):
        ops = CachingOps(tmp_path / f"run-{n}")
        with _ingest_with_alerts(ops.root, ops) as (store, served):
            owed, frame = alerts(store)
            ops.fail_after(n, torn=partly, dies=False)
            with pytest.raises(StreamOver) as over:
                served.client().report(frame)
            assert over.value.ended is None
            assert isinstance(served.death(), Exited), f"no fail-stop at call {n}"
            assert not ops.failure_pending
        # A record is there once its write was whole; over a power cut, once it was synced.
        there = sum(
            n > write + 1 or (n == write + 1 and partly) if power_cut else n > write
            for write in (first, second)
        )
        root = ops.crash() if power_cut else ops.root
        again = Unsynced() if power_cut else ops
        with _ingest_with_alerts(root, again) as (store, served):
            assert deliveries.names(store) == owed[there:], f"failed at call {n}"
            ack = served.client().report(frame)
            assert [(r.place, r.code) for r in ack.refused] == [
                (place, RefusalCode.NOT_OWED) for place in range(1, there + 1)
            ]
            assert (store.owed, store.problems()) == ((), ())
            in_log = [r.event for r in events_from(log_of(store))]
            in_audit = [e.delivered for e in store.audit() if isinstance(e, DeliveredEntry)]
            for told in ([e for e in in_log if isinstance(e, Delivered)], in_audit):
                assert [one.name for fact in told for one in fact.deliveries] == owed
        with _ingest_with_alerts(root, again) as (store, _):
            assert store.owed == ()


# --- a power cut inside the restart: the two-phase sweep ---------------------------
#
# The sweep above starts from an empty directory, and its checks restart
# without faults. So no cut ever lands inside a recovery on disk: its sync of
# what it read, a torn tail's truncate and sync, finish_recovery's deletes (a
# newest segment without a whole snapshot, a catalog generation partial or
# stale), or the first roll after it. Here the scenario is cut once at a
# chosen point (phase 1), and then the restart, with a batch that rolls, is
# swept call by call on what that cut left (phase 2), under the same rule.
#
# Why chosen points rather than phase 1 at every call: every call times every
# restart call is some 300 x 300 x 2 runs, minutes; the points below are the
# ones that leave a recovery something to repair, the rest leave a log
# recovery only reads. Options were that product, random pairs (a seed to
# chase when one fails), or these.


class Traced(CachingOps):
    """CachingOps noting the path each open, write, unlink and directory sync acted on,
    by the call's number (as fail_after counts them)."""

    def __init__(self, root: str | os.PathLike[str], **kwargs: Any) -> None:
        super().__init__(root, **kwargs)
        self.on: dict[int, str] = {}
        self._fd_paths: dict[int, str] = {}

    def _note(self, path: str | os.PathLike[str]) -> None:
        self.on[len(self.calls)] = os.path.relpath(os.fspath(path), self.root)

    @override
    def open(self, path: str | os.PathLike[str], flags: int, mode: int = 0o644) -> int:
        fd = super().open(path, flags, mode)
        self._fd_paths[fd] = os.fspath(path)
        self._note(path)
        return fd

    @override
    def write(self, fd: int, data: bytes) -> int:
        wrote = super().write(fd, data)
        self._note(self._fd_paths[fd])
        return wrote

    @override
    def unlink(self, path: str | PathLike[str]) -> None:
        super().unlink(path)
        self._note(path)

    @override
    def sync_directory(self, path: str | PathLike[str]) -> None:
        super().sync_directory(path)
        self._note(path)


def is_segment(path: str) -> bool:
    return path.startswith("wal/") and path.endswith(".seg")


def second_write_after_create(probe: Traced, kind: Callable[[str], bool], skip: str) -> int:
    """The second write to the first file `kind` accepts created after the start
    (not `skip`): a cut there leaves the file begun, its header only."""
    for n, call in enumerate(probe.calls, 1):
        path = probe.on.get(n, "")
        if call == "create" and kind(path) and path != skip:
            writes = [m for m in range(n + 1, len(probe.calls) + 1) if probe.on.get(m) == path]
            writes = [m for m in writes if probe.calls[m - 1] == "write"]
            return writes[1]
    raise AssertionError(f"no {skip!r}-like file created")


def sync_after_unlink(probe: Traced, kind: Callable[[str], bool]) -> int:
    """The directory sync right after the first unlink of a file `kind` accepts:
    cut cleanly there, the unlink is undone."""
    for n, call in enumerate(probe.calls, 1):
        if call == "unlink" and kind(probe.on[n]):
            assert probe.calls[n] == "sync_directory"
            return n + 1
    raise AssertionError("no such unlink")


# Each point: where in phase 1 it cuts, and what a restart on what it left must
# do (a kind of call the unfaulted restart makes), so the sweep is shown to cut
# inside it. A roll ("create") always: the batch after the restart rolls.
_POINTS: dict[str, tuple[Callable[[Traced], int], set[str]]] = {
    # The last batch's write: torn, a torn tail the restart truncates.
    "mid-append": (lambda p: max(n for n, c in enumerate(p.calls, 1) if c == "write"), set()),
    # A new segment with its header and no whole snapshot: deleted at
    # finish_recovery (a clean cut leaves it with the header only).
    "mid-roll": (
        lambda p: second_write_after_create(p, is_segment, "wal/" + "0" * 20 + ".seg"),
        {"unlink"},
    ),
    # A TTL delete undone (clean; torn, the sync made it durable): the
    # segment is back, and goes again at the next roll.
    "unlink-segment": (lambda p: sync_after_unlink(p, is_segment), {"unlink"}),
    # The old catalog generation's delete undone (clean): stale, deleted at
    # finish_recovery.
    "unlink-catalog": (
        lambda p: sync_after_unlink(p, lambda path: path.startswith("series.")),
        {"unlink"},
    ),
    # A generation begun and not ended: partial, deleted at finish_recovery.
    "mid-compaction": (
        lambda p: second_write_after_create(
            p, lambda path: path.startswith("series."), catalog_name(0)
        ),
        {"unlink"},
    ),
}


def _first_cut(tmp_path: Path, n: int, *, torn: bool) -> tuple[Journal, Path]:
    """Phase 1: the scenario cut at call n; its journal (the batch in flight
    resolved by what the cut left) and the directory."""
    journal = Journal()
    ops = CachingOps(tmp_path / "first")
    ops.fail_after(n, torn=torn)
    with pytest.raises(OSError, match="injected at"):  # the cut, whichever call met it
        _scenario(journal)(ops)
    assert not ops.failure_pending
    root = ops.crash(writeback=torn)
    _check(journal)(copy_tree(root, tmp_path / "checked"))
    # The batch in flight is in the log or not, for good: the restart can
    # neither add it nor (it is the newest) let retention take it. Resolved
    # once, on a copy, so phase 2's rule has one uncertain batch, its own.
    if journal.inflight is not None:
        _, logged = _recovered(copy_tree(root, tmp_path / "resolved"))
        assert journal.inflight[0] == "batch", "a point cut the drop"
        if set(_samples([journal.inflight])) <= set(logged):
            journal.done()
        journal.inflight = None
    return journal, root


def copy_tree(root: Path, to: Path) -> Path:
    shutil.copytree(root, to)
    return to


def _restart(base: list[Op], journal: Journal) -> Callable[[CachingOps], None]:
    """Phase 2: a new process on the cut directory, and two batches (a roll).

    At the clock of the newest batch phase 1 acknowledged, as the rule's
    `now` assumes: a later clock would let retention take that batch too,
    which the rule (rightly, at its clock) calls lost."""
    clock = max((t for kind, t in base if kind == "batch"), default=1)

    def scenario(ops: CachingOps) -> None:
        journal.acked, journal.inflight = list(base), None
        with (
            DiskMedium(ops.root, base_of, ops=ops) as m,
            _store(m, Clock(clock), Retention(ttl_ms=_TTL)) as s,
        ):
            for t in (_LAST + 1, _LAST + 2):
                journal.send(s, t)

    return scenario


@pytest.mark.parametrize("point", list(_POINTS))
@pytest.mark.parametrize("torn", [False, True], ids=["clean", "torn"])
def test_a_power_cut_inside_the_restart_after_a_power_cut_recovers(
    tmp_path: Path, point: str, *, torn: bool
) -> None:
    probe = Traced(tmp_path / "probe")
    _scenario(Journal())(probe)
    where, repairs = _POINTS[point]
    journal, root = _first_cut(tmp_path, where(probe), torn=torn)
    base = list(journal.acked)
    # The restart, unfaulted, makes the repairs this point needs, and rolls;
    # a torn write mid-append leaves a tail it cuts.
    sample = Traced(tmp_path / "sample", seed=root)
    _restart(base, Journal())(sample)
    made = set(sample.calls)
    expected = {"create", "fsync"} | repairs
    if torn and point.startswith("unlink"):
        expected -= repairs  # the torn sync made the delete durable: nothing back
    if torn and point == "mid-append":
        expected |= {"truncate"}
    assert expected <= made, sorted(expected - made)
    assert any(is_segment(p) for n, p in sample.on.items() if sample.calls[n - 1] == "create")
    calls = for_each_syscall_failure(
        _restart(base, journal),
        _check(journal),
        ops=lambda r: CachingOps(r, seed=root),
    )
    assert calls == len(sample.calls)


def test_the_restart_sweep_catches_a_restart_that_forgets_its_fsyncs(tmp_path: Path) -> None:
    # Phase 2's rule has teeth: a restart whose appends return before their
    # bytes are durable loses an acknowledged batch, or the snapshot of the
    # segment its batches' roll began, at a later cut (the log then holds a
    # history no run wrote: "no suffix").
    probe = Traced(tmp_path / "probe")
    _scenario(Journal())(probe)
    journal, root = _first_cut(tmp_path, _POINTS["mid-roll"][0](probe), torn=False)
    base = list(journal.acked)
    with pytest.raises(AssertionError, match=r"missing|lost|no suffix|recovery failed"):
        for_each_syscall_failure(
            _restart(base, journal), _check(journal), ops=lambda r: ForgetsFsync(r, seed=root)
        )


# --- batches holding decisions, and a check that does not reproduce them ---------------
#
# docs/adr/0049. Each sample's decisions are in its record, and a check whose
# applied decisions differ from its recorded ones is quarantined at that
# sample, as a fact. A cut anywhere must leave the record whole or gone, and
# a recovery whose state (events, check states, quarantines, audit entries,
# pending notifications) is the uncrashed run's after the same ops; a second
# recovery changes no byte. `forgetful` records nothing and fires when it
# applies, `liar` records each window one ms early (mismatches in the second
# batch, quarantined live in that write, and by recovery when the cut came
# before its fact, its recorded entries audited all the same); `hot` waits
# two samples.

_DECIDING_SIZE = 600
# One step of the scenario: a batch of samples, an operator's drop by a
# matcher, or a compaction.
type _DecidingOp = (
    tuple[Literal["batch"], list[tuple[dict[str, str], int, float]]]
    | tuple[Literal["drop"], dict[str, str]]
    | tuple[Literal["compact"], None]
)
_DECIDING_OPS: list[_DecidingOp] = [
    ("batch", [(A, 1, 10.0), (B, 1, 10.0)]),
    ("batch", [(A, 2, 99.0), (B, 2, 99.0)]),  # hot PENDING twice; forgetful mismatches at a2
    ("batch", [(A, 3, 99.0), (B, 3, 10.0)]),  # hot fires a, cancels b: the receiver is down
    ("drop", {"host": "a"}),  # a FIRING series: its closing is derived, never recorded
    ("batch", [(A, 4, 10.0), (B, 4, 99.0)]),  # b PENDING
    ("drop", {"host": "b"}),  # a PENDING series
    ("batch", [(A, 5, 10.0), (B, 5, 99.0)]),
    ("compact", None),
    ("batch", [(A, 6, 99.0), (B, 6, 10.0)]),
]


def _deciding_checks() -> list[Any]:
    from gregoreo.facts.domain.checks import Check, Samples
    from tests.test_decision_mismatch import Liar
    from tests.test_decisions_recorded import Forgetful

    return [
        Forgetful("forgetful", CPU, 50.0),
        Liar("liar", CPU, 50.0),
        Check("hot", CPU, 50.0, debounce=Samples(2), independent_by=["host"]),
    ]


def _deciding_store(m: DiskMedium, checks: list[Any] | None = None) -> TimeSeriesStore:
    from tests import restart_tools

    checks = _deciding_checks() if checks is None else checks
    # One log ID for every run, so the references' `.col` hashes are the crashed runs'.
    log = LogWriter(m, _DECIDING_SIZE, new_log_id=lambda: bytes(16))
    try:
        return with_log(
            delivering(
                TimeSeriesStore(log, checks, Clock(1_000)), restart_tools.down(), Clock(1_000)
            ),
            log,
            m,
        )
    except BaseException:
        log.close()
        raise


def _deciding_scenario(
    journal: list[int], upto: int = len(_DECIDING_OPS)
) -> Callable[[CachingOps], None]:
    """The ops up to `upto`; `journal` counts those that returned."""
    from tests.stores import compact_inline

    def scenario(ops: CachingOps) -> None:
        journal.clear()
        with DiskMedium(ops.root, base_of, ops=ops) as m, _deciding_store(m) as s:
            journal.append(0)  # the store opened
            for op in _DECIDING_OPS[:upto]:
                match op:
                    case ("batch", samples):
                        assert not s.append_batch(samples).rejected
                    case ("drop", matcher):
                        assert s.drop_series(matcher, "gone")
                    case ("compact", _):
                        assert compact_inline(s) is not None
                journal.append(len(journal))

    return scenario


def _deciding_state(root: Path) -> tuple[Any, ...]:
    """What a start of `root` makes of it, through the real calls without syncs."""
    from tests.stores import events_from

    m = DiskMedium(root, base_of, ops=Unsynced())
    try:
        checks = _deciding_checks()
        with _deciding_store(m, checks) as s:
            events = [(r.lsn, r.event, r.cause) for r in events_from(log_of(s))]
            quarantined = []
            for q in s.quarantined:
                assert isinstance(q.projection, Check)  # only checks are configured
                quarantined.append((q.projection.name, q.lsn, q.error))
            return (
                events,
                [c.snapshot() for c in checks if c.name not in {n for n, _, _ in quarantined}],
                quarantined,
                list(s.audit()),
                s.owed,
            )
    finally:
        m.close()


def _deciding_references(tmp_path: Path) -> list[tuple[Any, ...]]:
    """The uncrashed run's state after each number of ops (0: the store opened)."""
    references = []
    for upto in range(len(_DECIDING_OPS) + 1):
        ops = CachingOps(tmp_path / f"reference-{upto}")
        _deciding_scenario([], upto)(ops)
        root = ops.crash()
        references.append(_deciding_state(root))
        shutil.rmtree(root)
    return references


def test_the_deciding_scenario_records_rolls_compacts_and_quarantines_a_mismatch(
    tmp_path: Path,
) -> None:
    from gregoreo.facts.domain import CheckQuarantined
    from gregoreo.facts.domain.checks import AlertChanged, SeriesPhaseChanged

    journal: list[int] = []
    ops = CachingOps(tmp_path / "data")
    _deciding_scenario(journal)(ops)
    root = ops.crash()
    events, _, quarantined, audit, pending = _deciding_state(root)
    kinds = {type(e) for _, e, _ in events}
    assert {SeriesPhaseChanged, AlertChanged, CheckQuarantined} <= kinds
    a2 = next(
        lsn for lsn, e, _ in events if isinstance(e, SampleAppended) and e.sample.timestamp == 2
    )
    assert sorted((name, lsn, error.type) for name, lsn, error in quarantined) == [
        ("forgetful", a2, "DecisionMismatch"),
        ("liar", a2, "DecisionMismatch"),
    ]
    assert pending
    assert audit
    # Both drops' closings are audited: out of FIRING (no window) and out of
    # PENDING (the window it held), at their drops.
    from gregoreo.facts.domain.audit import PhaseEntry
    from gregoreo.facts.domain.checks import Cause, SeriesPhase

    drops = [lsn for lsn, e, _ in events if isinstance(e, SeriesDropped)]
    closings = [e for e in audit if isinstance(e, PhaseEntry) and e.cause is Cause.SERIES_DROPPED]
    assert [(e.lsn, e.from_phase, e.to_phase) for e in closings] == [
        (drops[0], SeriesPhase.FIRING, SeriesPhase.OK),
        (drops[1], SeriesPhase.PENDING, SeriesPhase.OK),
    ]
    with DiskMedium(root, base_of) as m, _deciding_store(m) as s:
        assert len(log_of(s).segments()) > 2
        assert any(segment.compacted for segment in log_of(s).segments())
    assert len(journal) == len(_DECIDING_OPS) + 1


def test_every_system_call_crash_of_a_deciding_batch_recovers_its_state(tmp_path: Path) -> None:
    from gregoreo.facts.domain import CheckQuarantined
    from tests.stores import disk_events

    references = _deciding_references(tmp_path)
    journal: list[int] = []
    # The cuts that left the mismatching batch durable and its fact not: the
    # quarantine is then recovery's to make and write. Counted, so the sweep
    # is known to reach them.
    fact_left_to_recovery = 0
    # And those that left a drop durable and its closings not yet audited:
    # derived, never recorded, so recovery derives them again from the drop.
    closings_left_to_recovery = 0

    def check(root: Path) -> None:
        nonlocal fact_left_to_recovery, closings_left_to_recovery
        in_flight = len(journal) - 1
        if in_flight < len(_DECIDING_OPS) and _DECIDING_OPS[in_flight][0] == "drop":
            from gregoreo.facts.domain.audit import PhaseEntry
            from gregoreo.facts.infrastructure.audit_follower import AuditFollower

            peek = copy_tree(root, tmp_path / "peek")
            drops = [e.lsn for e in disk_events(peek) if isinstance(e.event, SeriesDropped)]
            follower = AuditFollower(DiskMedium(peek, read_only=True))
            audited = {e.lsn for e in follower.poll() if isinstance(e, PhaseEntry)}
            shutil.rmtree(peek)
            if drops and drops[-1] not in audited:
                closings_left_to_recovery += 1
        if len(journal) - 1 == 1:  # one batch returned: the mismatching one in flight
            found = disk_events(copy_tree(root, tmp_path / "peek"))
            shutil.rmtree(tmp_path / "peek")
            durable = any(
                isinstance(e.event, SampleAppended) and e.event.sample.timestamp == 2 for e in found
            )
            if durable and not any(isinstance(e.event, CheckQuarantined) for e in found):
                fact_left_to_recovery += 1
        state = _deciding_state(root)
        done = len(journal) - 1  # ops that returned; the one in flight may be in or out
        allowed = references[max(done, 0) : done + 2]
        assert state in allowed, f"after {done} ops: a state no run of the ops leaves"
        tree = tree_bytes(root)
        assert _deciding_state(root) == state
        assert tree_bytes(root) == tree, "a second recovery changed the directory"

    calls = for_each_syscall_failure(_deciding_scenario(journal), check)
    assert calls > 100
    # 6 of 206 calls when written: the clean and torn cuts at the facts' writes and syncs.
    assert fact_left_to_recovery > 0, "no cut came between the batch and its fact"
    assert closings_left_to_recovery > 0, "no cut came between a drop and its closings"


def test_a_deciding_record_and_its_fact_cut_at_any_byte_recover_whole_or_not_at_all(
    tmp_path: Path,
) -> None:
    # The second batch's record (samples and decisions) and the fact of the
    # quarantine it causes, cut at every byte, with the audit as it was
    # before the batch: the state is the one before the batch or after it.
    ops = CachingOps(tmp_path / "base")
    _deciding_scenario([], 1)(ops)
    base = ops.crash()
    ops = CachingOps(tmp_path / "full")
    _deciding_scenario([], 2)(ops)
    full = ops.crash()
    # The segment the batch's record went to: base's active one, which it
    # grew (a roll after the batch began another, which the cut leaves out).
    [segment] = [
        os.path.join("wal", name)
        for name in os.listdir(base / "wal")
        if name.endswith(".seg")
        and (full / "wal" / name).read_bytes() != (base / "wal" / name).read_bytes()
    ]
    start = len((base / segment).read_bytes())
    data = (full / segment).read_bytes()
    assert data[:start] == (base / segment).read_bytes()
    assert len(data) > start
    without = _deciding_state(copy_tree(base, tmp_path / "without"))
    whole = _deciding_state(copy_tree(full, tmp_path / "whole"))
    assert without != whole
    for cut in range(start, len(data) + 1):
        crashed = copy_tree(base, tmp_path / f"cut-{cut}")
        (crashed / segment).write_bytes(data[:cut])
        state = _deciding_state(crashed)
        assert state in (without, whole), cut
        if cut in (start, start + 1, len(data) - 1, len(data)):
            tree = tree_bytes(crashed)
            assert _deciding_state(crashed) == state, cut
            assert tree_bytes(crashed) == tree, cut
        shutil.rmtree(crashed)


# --- a failed sync at every sync of a deciding history --------------------------


class _FailsOneSync(FileOps):
    """Real calls, but the `at`-th fsync (the WAL's fdatasync) fails with EIO.
    Every write, truncate and fsync on the descriptor it failed on, until that
    descriptor is closed (its number may be reused after), is counted in
    `after`. `syncs` counts every fsync asked for."""

    def __init__(self, at: int) -> None:
        self.at, self.syncs = at, 0
        self.poisoned: int | None = None
        self.after: list[str] = []

    @override
    def fsync(self, fd: int) -> None:
        self.syncs += 1
        if fd == self.poisoned:
            self.after.append("fsync")
        if self.syncs == self.at:
            self.poisoned = fd
            raise OSError(errno.EIO, "injected EIO")
        super().fsync(fd)

    @override
    def write(self, fd: int, data: bytes) -> int:
        if fd == self.poisoned:
            self.after.append("write")
        return super().write(fd, data)

    @override
    def truncate(self, fd: int, size: int) -> None:
        if fd == self.poisoned:
            self.after.append("truncate")
        super().truncate(fd, size)

    @override
    def close(self, fd: int) -> None:
        if fd == self.poisoned:
            self.poisoned = None
        super().close(fd)


def _sweep_checks() -> list[Any]:
    from gregoreo.facts.domain.checks import Check, Samples

    return [
        Check("hot", CPU, 0.9, independent_by=["host"]),
        Check("slow", CPU, 0.5, Samples(2), Samples(2), independent_by=["host"]),
    ]


# Hosts a and b in turn. hot fires and resolves on a more than once, slow
# goes to PENDING and back and fires; b is at OK when it is dropped (after
# the seventh sample), and comes back after the restart.
_SWEEP_VALUES = [0.95, 0.6, 0.7, 0.2, 0.97, 0.1, 0.1, 0.8, 0.95, 0.3]
# Small enough that the history rolls its segment: a snapshot is written.
_SWEEP_SEGMENT_SIZE = 600


def _sweep_history(root: Path, ops: FileOps) -> None:
    """Two runs of the store (a restart between), each appending _SWEEP_VALUES
    one by one and dropping b once, the receiver up. Raises what the store
    raises, and makes no call after it: fail-stop is the serve loop's,
    which ends the process at a log failure (port/serving.py). A close after a
    failure is allowed to fail too, and says nothing more."""
    t = 0
    for _ in range(2):
        os.makedirs(root, exist_ok=True)
        m = DiskMedium(root, base_of, ops=ops)
        try:
            s = delivering(
                ingest.open_store_over(
                    LogWriter(m, _SWEEP_SEGMENT_SIZE),
                    _sweep_checks(),
                    Clock(1_000),
                    retention=None,
                    scrapers=None,
                ),
                Receipts(),
                Clock(1_000),
            )
            try:
                for i, value in enumerate(_SWEEP_VALUES):
                    t += 1_000
                    s.append({**CPU, "host": "ab"[i % 2]}, t, value)
                    if i == 6:
                        s.drop_series({"host": "b"}, "retired")
            finally:
                with contextlib.suppress(Exception):
                    s.close()
        finally:
            with contextlib.suppress(Exception):
                m.close()


def _sweep_decisions(root: Path) -> tuple[Counter[Any], Counter[Any], int]:
    """After recovery by a new store: the WAL's recorded decisions and the
    audit's, each counted by the LSN of the sample that caused them, and the
    number of segments."""
    from gregoreo.facts.domain.audit import PhaseEntry, TransitionEntry
    from gregoreo.facts.domain.checks import AlertChanged, SeriesPhaseChanged
    from tests.stores import events_from

    with DiskMedium(root, base_of) as m:
        s = open_test_store(
            m,
            _sweep_checks(),
            Receipts(),
            Clock(1_000),
            segment_size=64 << 20,
            retention=None,
            scrapers=None,
        )
        try:
            wal = Counter(
                r.cause
                for r in events_from(log_of(s))
                if isinstance(r.event, SeriesPhaseChanged | AlertChanged)
            )
            audit = Counter(e.lsn for e in s.audit() if isinstance(e, PhaseEntry | TransitionEntry))
            segments = len(log_of(s).segments())
        finally:
            s.close()
    return wal, audit, segments


def test_a_failed_sync_anywhere_in_a_deciding_history_raises_and_recovers(tmp_path: Path) -> None:
    """A failed fdatasync at each sync of a history that decides, drops a
    series, rolls a segment (its snapshot) and restarts (docs/adr/0039): the
    call that synced raises the EIO, and a new store recovers a log whose
    audit holds exactly the WAL's recorded decisions. The history makes no
    call after the failure, so this cannot see a missing poison (a handle
    that goes on taking writes); that is pinned in tests/test_wal.py."""
    clean = _FailsOneSync(0)
    _sweep_history(tmp_path / "clean", clean)
    wal, audit, segments = _sweep_decisions(tmp_path / "clean")
    assert wal
    assert wal == audit
    assert segments > 1, "the history never rolled its segment"
    assert clean.syncs > 20
    for at in range(1, clean.syncs + 1):
        root = tmp_path / f"fail-{at}"
        ops = _FailsOneSync(at)
        with pytest.raises(OSError, match="injected EIO") as raised:
            _sweep_history(root, ops)
        assert raised.value.errno == errno.EIO, (at, raised.value)
        assert ops.after == [], (at, ops.after)
        wal, audit = _sweep_decisions(root)[:2]
        assert wal == audit, (at, wal - audit, audit - wal)


# --- the model itself: CachingOps keeps only what a power cut keeps -------------


def tree_bytes(root: Path) -> dict[str, bytes | None]:
    found: dict[str, bytes | None] = {}
    for parent, dirs, files in os.walk(root):
        for d in dirs:
            found[os.path.relpath(os.path.join(parent, d), root)] = None
        for f in files:
            with open(os.path.join(parent, f), "rb") as raw:
                found[os.path.relpath(os.path.join(parent, f), root)] = raw.read()
    return found


_NEW = os.O_RDWR | os.O_APPEND | os.O_CREAT | os.O_EXCL


def test_an_unsynced_create_is_lost_and_a_synced_one_kept(tmp_path: Path) -> None:
    ops = CachingOps(tmp_path / "d", strict=False)
    root = str(ops.root)
    kept = ops.open(f"{root}/kept", _NEW)
    ops.write(kept, b"abc")
    ops.fsync(kept)
    ops.sync_directory(root)
    lost = ops.open(f"{root}/lost", _NEW)
    ops.write(lost, b"xyz")
    ops.fsync(lost)  # its data, not its name
    assert tree_bytes(ops.crash()) == {"kept": b"abc"}


def test_unsynced_bytes_are_lost_unless_written_back(tmp_path: Path) -> None:
    for writeback, expected in ((False, b"ab"), (True, b"abcd")):
        ops = CachingOps(tmp_path / f"wb-{writeback}")
        root = str(ops.root)
        fd = ops.open(f"{root}/f", _NEW)
        ops.sync_directory(root)
        ops.write(fd, b"ab")
        ops.fsync(fd)
        ops.write(fd, b"cd")
        assert ops.fstat_size(fd) == 4
        assert ops.pread(fd, 3, 1) == b"bcd"
        assert tree_bytes(ops.crash(writeback=writeback)) == {"f": expected}


def test_an_unsynced_unlink_or_truncate_is_undone(tmp_path: Path) -> None:
    ops = CachingOps(tmp_path / "d", strict=False)
    root = str(ops.root)
    ops.mkdir(f"{root}/sub")
    ops.sync_directory(root)
    fd = ops.open(f"{root}/sub/f", _NEW)
    ops.write(fd, b"abcd")
    ops.fsync(fd)
    ops.sync_directory(f"{root}/sub")
    ops.truncate(fd, 1)
    ops.close(fd)
    ops.unlink(f"{root}/sub/f")
    assert ops.listdir(f"{root}/sub") == []
    assert tree_bytes(ops.crash()) == {"sub": None, "sub/f": b"abcd"}


def test_an_unsynced_mkdir_takes_its_files_with_it(tmp_path: Path) -> None:
    ops = CachingOps(tmp_path / "d", strict=False)
    root = str(ops.root)
    ops.mkdir(f"{root}/sub")
    fd = ops.open(f"{root}/sub/f", _NEW)
    ops.fsync(fd)
    ops.sync_directory(f"{root}/sub")
    assert tree_bytes(ops.crash()) == {}


def test_the_model_refuses_what_the_system_would(tmp_path: Path) -> None:
    ops = CachingOps(tmp_path / "d", strict=False)
    root = str(ops.root)
    fd = ops.open(f"{root}/f", _NEW)
    with pytest.raises(FileExistsError):
        ops.open(f"{root}/f", _NEW)
    with pytest.raises(FileExistsError):
        ops.mkdir(f"{root}/f")
    with pytest.raises(FileNotFoundError):
        ops.open(f"{root}/g", os.O_RDONLY)
    with pytest.raises(FileNotFoundError):
        ops.unlink(f"{root}/g")
    with pytest.raises(NotADirectoryError):
        ops.open(f"{root}/f/x", _NEW)
    with pytest.raises(NotADirectoryError):
        ops.open(f"{root}/f", os.O_RDONLY | os.O_DIRECTORY)
    with pytest.raises(NotADirectoryError):
        ops.listdir(f"{root}/f")
    with pytest.raises(IsADirectoryError):
        ops.open(root, os.O_RDWR)
    with pytest.raises(OSError, match="outside"):
        ops.open(str(tmp_path), os.O_RDONLY)
    # One flock per file: a second holder is refused until the first closes.
    first = ops.open(root, os.O_RDONLY | os.O_DIRECTORY)
    second = ops.open(root, os.O_RDONLY | os.O_DIRECTORY)
    ops.lock(first)
    with pytest.raises(BlockingIOError):
        ops.lock(second)
    ops.close(first)
    ops.lock(second)
    ops.close(fd)
    with pytest.raises(OSError, match="Bad file descriptor") as closed:
        ops.close(fd)
    assert closed.value.errno == errno.EBADF


def test_a_crashed_model_refuses_every_call(tmp_path: Path) -> None:
    # Like MemoryMedium after crash(): the old process's handles are dead,
    # and a test that used them would see a state no restart could.
    ops = CachingOps(tmp_path / "d")
    fd = ops.open(str(ops.root), os.O_RDONLY | os.O_DIRECTORY)
    ops.crash()
    with pytest.raises(RuntimeError):
        ops.listdir(str(ops.root))
    with pytest.raises(RuntimeError):
        ops.crash()
    ops.close(fd)  # closing a dead process's handle changes nothing


def _pending(ops: CachingOps) -> bool:
    """Whether a failure waits, read anew: a call may have used it up, which
    the type checker, narrowing by the assert before the call, can't see."""
    return ops.failure_pending


def test_fail_after_counts_every_call_and_fires_once(tmp_path: Path) -> None:
    ops = CachingOps(tmp_path / "d")
    with pytest.raises(ValueError, match="fail_after counts calls from 1"):
        ops.fail_after(0)
    ops.fail_after(2, dies=False)
    root = str(ops.root)
    assert ops.failure_pending
    ops.listdir(root)
    with pytest.raises(OSError, match=r"Input/output error \(injected at listdir\)") as failed:
        ops.listdir(root)
    assert failed.value.errno == errno.EIO
    assert not _pending(ops)  # read anew: the failed call cleared it
    assert ops.listdir(root) == []  # the process lives on
    assert ops.calls == ["listdir"] * 3


def test_a_power_cut_kills_the_process_mid_call(tmp_path: Path) -> None:
    # Torn: the call reached the disk (for a write, half its bytes reached
    # the cache), then the power went before it returned. Every later call
    # fails: the process is gone.
    ops = CachingOps(tmp_path / "d")
    root = str(ops.root)
    fd = ops.open(f"{root}/f", _NEW)
    ops.sync_directory(root)
    ops.fail_after(1, torn=True)
    with pytest.raises(OSError, match=r"No space left on device \(injected at write\)") as failed:
        ops.write(fd, b"abcd")
    assert failed.value.errno == errno.ENOSPC
    with pytest.raises(RuntimeError):
        ops.fsync(fd)
    ops.close(fd)
    assert tree_bytes(ops.crash(writeback=True)) == {"f": b"ab"}


def test_a_torn_call_that_fails_by_itself_still_cuts_the_power(tmp_path: Path) -> None:
    # The WAL's O_EXCL create of a file that exists fails by itself; as the
    # torn call of a power cut it must still cut, or the process would live
    # on past its own death and the sweep would think the scenario caught it.
    ops = CachingOps(tmp_path / "d", strict=False)
    root = str(ops.root)
    ops.close(ops.open(f"{root}/f", _NEW))
    ops.fail_after(1, torn=True)
    with pytest.raises(OSError, match=r"No space left on device \(injected at create\)") as failed:
        ops.open(f"{root}/f", _NEW)
    assert failed.value.errno == errno.ENOSPC
    with pytest.raises(RuntimeError):
        ops.listdir(root)


def test_a_create_or_unlink_not_followed_by_its_sync_is_refused(tmp_path: Path) -> None:
    # The model's own rule (see CachingOps): a call between the change and
    # its sync would open states it can't produce.
    ops = CachingOps(tmp_path / "d")
    root = str(ops.root)
    ops.mkdir(f"{root}/sub")
    fd = ops.open(f"{root}/sub/f", _NEW)
    with pytest.raises(AssertionError, match="write after a create"):
        ops.write(fd, b"x")
    ops = CachingOps(tmp_path / "e")
    root = str(ops.root)
    ops.mkdir(f"{root}/sub")
    ops.open(f"{root}/sub/f", _NEW)
    with pytest.raises(AssertionError, match="synced after a create"):
        ops.sync_directory(root)
    ops = CachingOps(tmp_path / "f")
    root = str(ops.root)
    fd = ops.open(f"{root}/f", _NEW)
    ops.sync_directory(root)  # the rule met: the next call may be anything
    ops.close(fd)
    ops.unlink(f"{root}/f")
    with pytest.raises(AssertionError, match="listdir after an unlink"):
        ops.listdir(root)


def test_a_seeded_model_starts_from_the_directory_all_of_it_durable(tmp_path: Path) -> None:
    # The two-phase sweep restarts on what a first crash left: the model
    # loads it, every entry and byte durable, so a cut before any sync of
    # the restart still finds it whole.
    seed = tmp_path / "seed"
    (seed / "sub").mkdir(parents=True)
    (seed / "sub" / "f").write_bytes(b"abc")
    (seed / "g").write_bytes(b"")
    ops = CachingOps(tmp_path / "d", seed=seed)
    root = str(ops.root)
    assert sorted(ops.listdir(root)) == ["g", "sub"]
    fd = ops.open(f"{root}/sub/f", os.O_RDWR | os.O_APPEND)
    assert ops.pread(fd, 3, 0) == b"abc"
    ops.write(fd, b"de")  # unsynced: gone after the cut
    assert tree_bytes(ops.crash()) == tree_bytes(seed)
