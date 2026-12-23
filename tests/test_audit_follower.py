"""The audit follower: audit.log read-only, beside its writer, one whole write at a time.

Every test appends through a real AuditLog on a DiskMedium and follows with
a second, read-only medium on the same directory: the pair `ingest` and
`query` are.
"""

import os
from os import PathLike
from pathlib import Path
from typing import override

import pytest

from gregoreo.facts.domain import DeliveryRestored
from gregoreo.facts.domain.audit import (
    Audited,
    CheckQuarantinedEntry,
    CheckRemovedEntry,
    ConfigEntry,
    DeliveredEntry,
    DeliveryFailingEntry,
    DeliveryRestoredEntry,
    OperatorDropEntry,
    PhaseEntry,
    RetentionEntry,
    ScrapersConfigEntry,
    ScrapingLeaderEntry,
    SegmentCompactedEntry,
    TransitionEntry,
    TTLDropEntry,
)
from gregoreo.facts.infrastructure.audit_codec import CHUNK, write_records
from gregoreo.facts.infrastructure.audit_follower import AuditFollower
from gregoreo.facts.infrastructure.audit_log import AUDIT, AuditLog, encode_entry
from gregoreo.facts.infrastructure.disk_medium import DiskMedium, FileOps
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.facts.infrastructure.wal import HEADER_SIZE, WriteAheadLog

LOG = bytes(range(16))
OTHER = bytes(range(1, 17))


def facts(first: int, count: int = 1) -> list[Audited]:
    return [Audited(first + i, DeliveryRestored(first + i)) for i in range(count)]


class _WriterMedium(DiskMedium):
    """A writer's medium that closes, with itself, every file opened of it: a test
    keeps the files, and closes only the medium."""

    def __init__(self, path: Path) -> None:
        super().__init__(path)
        self._files: list[WriteAheadLog] = []

    @override
    def open(self, name: str, base: int = 0) -> WriteAheadLog:
        self._files.append(super().open(name, base))
        return self._files[-1]

    @override
    def close(self) -> None:
        for file in self._files:
            file.close()
        super().close()


def writer(path: Path) -> tuple[DiskMedium, AuditLog]:
    medium = _WriterMedium(path)
    audit = AuditLog(medium.open(AUDIT))
    audit.recover(LOG)
    audit.finish(LOG)
    return medium, audit


def _reader(path: Path) -> AuditFollower:
    return AuditFollower(DiskMedium(path, read_only=True))


def _problem(follower: AuditFollower) -> str | None:
    """The follower's problem, read afresh: after an assert on it, a poll
    may change what the checker still takes as narrowed."""
    return follower.problem


def _behind(follower: AuditFollower) -> bool:
    """Whether the follower is behind, read afresh (see _problem)."""
    return follower.behind


def _lsns(
    entries: list[
        TransitionEntry
        | PhaseEntry
        | CheckRemovedEntry
        | ConfigEntry
        | OperatorDropEntry
        | TTLDropEntry
        | RetentionEntry
        | SegmentCompactedEntry
        | DeliveredEntry
        | ScrapingLeaderEntry
        | ScrapersConfigEntry
        | CheckQuarantinedEntry
        | DeliveryFailingEntry
        | DeliveryRestoredEntry
    ],
) -> list[int]:
    return [e.lsn for e in entries]


def test_follower_returns_each_whole_write_once(tmp_path: Path) -> None:
    medium, audit = writer(tmp_path)
    follower = _reader(tmp_path)
    assert follower.lsn == -1
    audit.append(facts(10, 2))
    audit.append(facts(20))
    assert _lsns(follower.poll()) == [10, 11, 20]
    assert follower.lsn == 20
    assert follower.poll() == []
    audit.append(facts(30))
    assert _lsns(follower.poll()) == [30]
    assert follower.problem is None
    medium.close()


def test_follower_waits_for_the_last_record_of_a_multi_record_write(tmp_path: Path) -> None:
    medium, _ = writer(tmp_path)
    follower = _reader(tmp_path)
    big = facts(100, 7000)
    records = write_records([encode_entry(a) for a in big])
    assert len(records) >= 3
    assert all(len(r) == CHUNK + 1 for r in records[:-1])
    file = medium.open(AUDIT)
    list(file.recover())
    for payload in records[:-1]:
        file.append(RecordType.AUDIT, payload)
        assert follower.poll() == []
        assert follower.lsn == -1
    file.append(RecordType.AUDIT, records[-1])
    got = follower.poll()
    assert _lsns(got) == [a.lsn for a in big]
    assert follower.lsn == big[-1].lsn
    assert follower.poll() == []
    medium.close()


def test_torn_tail_is_read_again_next_poll(tmp_path: Path) -> None:
    medium, audit = writer(tmp_path)
    follower = _reader(tmp_path)
    audit.append(facts(1))
    assert _lsns(follower.poll()) == [1]
    audit.append(facts(2))
    path = os.path.join(tmp_path, AUDIT)
    whole = os.path.getsize(path)
    audit.append(facts(3))
    full = os.path.getsize(path)
    # The writer's last record, as a reader may catch it: half there.
    with open(path, "r+b") as raw:
        raw.truncate(whole + (full - whole) // 2)
    assert _lsns(follower.poll()) == [2]
    assert follower.problem is None
    medium.close()
    # The writer restarts, cuts the torn record and writes it whole: the next poll reads it.
    with open(path, "r+b") as raw:
        raw.truncate(whole)
    medium, audit = writer(tmp_path)
    audit.append(facts(3))
    assert _lsns(follower.poll()) == [3]
    assert follower.problem is None
    medium.close()


def test_ingest_restart_cut_and_append_resumes_without_duplicates(tmp_path: Path) -> None:
    medium, audit = writer(tmp_path)
    follower = _reader(tmp_path)
    audit.append(facts(1))
    # A write cut short by a crash: its first record only (more=True).
    records = write_records([encode_entry(a) for a in facts(10, 7000)])
    file = medium.open(AUDIT)
    list(file.recover())
    file.append(RecordType.AUDIT, records[0])
    assert _lsns(follower.poll()) == [1]
    medium.close()
    # Restart: recovery cuts the unfinished write, then appends anew.
    medium, audit = writer(tmp_path)
    assert audit.last == 1
    audit.append(facts(10, 3))
    assert _lsns(follower.poll()) == [10, 11, 12]
    assert follower.poll() == []
    assert follower.problem is None
    medium.close()


def _damage_record_at(path: str, lsn: int) -> None:
    """Flip a payload byte of the record that starts at `lsn`."""
    with open(path, "r+b") as raw:
        raw.seek(lsn + HEADER_SIZE)
        byte = raw.read(1)
        raw.seek(lsn + HEADER_SIZE)
        raw.write(bytes([byte[0] ^ 0xFF]))


def test_corruption_before_the_tail_sets_problem_and_keeps_state(tmp_path: Path) -> None:
    medium, audit = writer(tmp_path)
    follower = _reader(tmp_path)
    path = os.path.join(tmp_path, AUDIT)
    audit.append(facts(1))
    audit.append(facts(2))
    assert _lsns(follower.poll()) == [1, 2]
    damaged = os.path.getsize(path)  # where the record of LSN 3 starts
    audit.append(facts(3))
    audit.append(facts(4))  # a valid record after it: damage, not a torn tail
    _damage_record_at(path, damaged)
    assert follower.poll() == []
    assert follower.problem is None  # one verdict is a suspicion (a restart's race)
    assert follower.poll() == []
    assert _problem(follower) is not None  # the same one again is damage
    assert follower.lsn == 2  # what was returned stays valid
    assert follower.poll() == []
    medium.close()


def test_damage_to_a_write_not_yet_returned_keeps_the_writes_before_it(tmp_path: Path) -> None:
    medium, audit = writer(tmp_path)
    follower = _reader(tmp_path)
    path = os.path.join(tmp_path, AUDIT)
    audit.append(facts(1))  # A
    damaged = os.path.getsize(path)
    audit.append(facts(2))  # B
    audit.append(facts(3))  # C
    _damage_record_at(path, damaged)
    assert _lsns(follower.poll()) == [1]  # the write before the damage is returned at once
    assert follower.problem is None
    assert follower.poll() == []
    assert _problem(follower) is not None
    assert follower.lsn == 1
    medium.close()


def test_another_log_id_sets_problem(tmp_path: Path) -> None:
    medium, audit = writer(tmp_path)
    follower = _reader(tmp_path)
    audit.append(facts(1))
    assert _lsns(follower.poll()) == [1]
    medium.close()
    os.unlink(os.path.join(tmp_path, AUDIT))
    medium = _WriterMedium(tmp_path)
    audit = AuditLog(medium.open(AUDIT))
    audit.recover(OTHER)
    audit.finish(OTHER)
    audit.append(facts(1))
    assert follower.poll() == []
    assert follower.problem is not None
    assert "log" in follower.problem
    assert follower.lsn == 1
    medium.close()


def test_a_shrink_below_a_returned_write_sets_problem(tmp_path: Path) -> None:
    medium, audit = writer(tmp_path)
    follower = _reader(tmp_path)
    audit.append(facts(1))
    assert _lsns(follower.poll()) == [1]
    medium.close()
    path = os.path.join(tmp_path, AUDIT)
    with open(path, "r+b") as raw:
        raw.truncate(os.path.getsize(path) - 1)
    assert follower.poll() == []
    assert follower.problem is not None
    assert follower.lsn == 1


def test_a_vanished_audit_after_reading_sets_problem(tmp_path: Path) -> None:
    medium, audit = writer(tmp_path)
    follower = _reader(tmp_path)
    audit.append(facts(1))
    follower.poll()
    medium.close()
    os.unlink(os.path.join(tmp_path, AUDIT))
    assert follower.poll() == []
    assert follower.problem is not None


def test_a_log_that_is_not_an_audit_sets_problem(tmp_path: Path) -> None:
    medium = _WriterMedium(tmp_path)
    file = medium.open(AUDIT)
    list(file.recover())
    file.append(RecordType.AUDIT, b"\x00x")  # no header first
    follower = _reader(tmp_path)
    assert follower.poll() == []
    assert follower.problem is not None
    medium.close()


def test_no_audit_file_yet_returns_nothing(tmp_path: Path) -> None:
    follower = _reader(tmp_path)
    assert follower.poll() == []
    assert follower.problem is None
    assert follower.lsn == -1
    # Created and headed only: nothing yet, then the first write.
    medium, audit = writer(tmp_path)
    assert follower.poll() == []
    audit.append(facts(5))
    assert _lsns(follower.poll()) == [5]
    medium.close()


def test_an_empty_audit_file_returns_nothing(tmp_path: Path) -> None:
    medium = _WriterMedium(tmp_path)
    medium.open(AUDIT)  # created, the header not yet written
    follower = _reader(tmp_path)
    assert follower.poll() == []
    assert follower.problem is None
    medium.close()


def test_follower_takes_no_lock(tmp_path: Path) -> None:
    medium, audit = writer(tmp_path)  # holds the directory's flock throughout
    follower = _reader(tmp_path)
    audit.append(facts(1))
    assert _lsns(follower.poll()) == [1]
    medium.close()


def test_last_offsets_name_the_first_record_of_each_entrys_write(tmp_path: Path) -> None:
    medium, audit = writer(tmp_path)
    follower = _reader(tmp_path)
    audit.append(facts(1, 2))
    audit.append(facts(5))
    entries = follower.poll()
    assert len(follower.last_offsets) == len(entries) == 3
    assert follower.last_offsets[0] == follower.last_offsets[1] < follower.last_offsets[2]
    # The header record's end: its FORMAT_VERSION byte, then the log id.
    assert follower.last_offsets[0] == HEADER_SIZE + 1 + len(LOG)
    medium.close()


class _CountingOps(FileOps):
    """FileOps that counts every call by name: what a follower may do is a short list."""

    def __init__(self) -> None:
        self.calls: dict[str, int] = {}

    def _count(self, name: str) -> None:
        self.calls[name] = self.calls.get(name, 0) + 1

    @override
    def pread(self, fd: int, n: int, offset: int) -> bytes:
        self._count("pread")
        return super().pread(fd, n, offset)

    @override
    def open(self, path: str | PathLike[str], flags: int, mode: int = 0o644) -> int:
        self._count("open")
        return super().open(path, flags, mode)

    @override
    def write(self, fd: int, data: bytes) -> int:
        self._count("write")
        return super().write(fd, data)

    @override
    def fsync(self, fd: int) -> None:
        self._count("fsync")
        super().fsync(fd)

    @override
    def truncate(self, fd: int, size: int) -> None:
        self._count("truncate")
        super().truncate(fd, size)

    @override
    def unlink(self, path: str | PathLike[str]) -> None:
        self._count("unlink")
        super().unlink(path)

    @override
    def sync_directory(self, path: str | PathLike[str]) -> None:
        self._count("sync_directory")
        super().sync_directory(path)

    @override
    def mkdir(self, path: str | PathLike[str]) -> None:
        self._count("mkdir")
        super().mkdir(path)

    @override
    def lock(self, fd: int) -> None:
        self._count("lock")
        super().lock(fd)


def _preads_of_one_new_write_after(tmp_path: Path, old_writes: int) -> int:
    medium, audit = writer(tmp_path)
    ops = _CountingOps()
    follower = AuditFollower(DiskMedium(tmp_path, read_only=True, ops=ops))
    for i in range(old_writes):
        audit.append(facts(10 + i))
    assert len(follower.poll()) == old_writes
    ops.calls.clear()
    audit.append(facts(10_000))
    assert _lsns(follower.poll()) == [10_000]
    medium.close()
    return ops.calls["pread"]


def test_a_poll_reads_the_new_writes_only(tmp_path: Path) -> None:
    (tmp_path / "few").mkdir()
    (tmp_path / "many").mkdir()
    few = _preads_of_one_new_write_after(tmp_path / "few", 5)
    many = _preads_of_one_new_write_after(tmp_path / "many", 200)
    # What a poll reads does not grow with what was returned before: the
    # same records (header probe, the last one returned, the new one).
    assert few == many
    assert many < 20


def test_a_poll_beside_an_idle_audit_reads_a_constant_few_records(tmp_path: Path) -> None:
    medium, audit = writer(tmp_path)
    ops = _CountingOps()
    follower = AuditFollower(DiskMedium(tmp_path, read_only=True, ops=ops))
    for i in range(100):
        audit.append(facts(10 + i))
    follower.poll()
    ops.calls.clear()
    assert follower.poll() == []
    assert ops.calls["pread"] < 10
    medium.close()


def test_follower_never_writes(tmp_path: Path) -> None:
    medium, audit = writer(tmp_path)
    ops = _CountingOps()
    follower = AuditFollower(DiskMedium(tmp_path, read_only=True, ops=ops))
    path = os.path.join(tmp_path, AUDIT)
    audit.append(facts(1))
    follower.poll()
    follower.poll()
    audit.append(facts(2))
    with open(path, "ab") as raw:  # a torn tail: half a record header
        raw.write(b"\x07" * (HEADER_SIZE - 1))
    assert _lsns(follower.poll()) == [2]
    follower.poll()
    for forbidden in ("write", "truncate", "fsync", "sync_directory", "lock", "unlink", "mkdir"):
        assert forbidden not in ops.calls
    assert ops.calls["pread"] > 0
    medium.close()


def test_shrink_then_regrow_to_the_same_boundary_sets_problem(tmp_path: Path) -> None:
    medium, audit = writer(tmp_path)
    follower = _reader(tmp_path)
    path = os.path.join(tmp_path, AUDIT)
    audit.append(facts(1))
    before_last = os.path.getsize(path)
    audit.append(facts(2))
    assert _lsns(follower.poll()) == [1, 2]
    after_last = os.path.getsize(path)
    medium.close()
    # A restore or a hand edit: the last write replaced by another of the same
    # length, so the file's end is where the follower left off.
    with open(path, "r+b") as raw:
        raw.truncate(before_last)
    medium, audit = writer(tmp_path)
    audit.append(facts(3))
    assert os.path.getsize(path) == after_last
    assert follower.poll() == []
    assert follower.problem is not None
    assert follower.lsn == 2
    medium.close()


def test_an_audit_emptied_after_reading_sets_problem(tmp_path: Path) -> None:
    medium, audit = writer(tmp_path)
    follower = _reader(tmp_path)
    audit.append(facts(1))
    follower.poll()
    medium.close()
    with open(os.path.join(tmp_path, AUDIT), "r+b") as raw:
        raw.truncate(0)
    assert follower.poll() == []
    assert follower.problem is not None
    assert follower.lsn == 1


class _FailingOps(_CountingOps):
    """pread fails with OSError for the next `fail` calls."""

    def __init__(self) -> None:
        super().__init__()
        self.fail = 0
        self.error = OSError(5, "Input/output error")

    @override
    def pread(self, fd: int, n: int, offset: int) -> bytes:
        if self.fail:
            self.fail -= 1
            raise self.error
        return super().pread(fd, n, offset)


class NoOpen(_CountingOps):
    """Opening audit.log fails with `error` for the next `fail` opens."""

    def __init__(self, error: OSError) -> None:
        super().__init__()
        self.error = error
        self.fail = 0

    @override
    def open(self, path: str | PathLike[str], flags: int, mode: int = 0o644) -> int:
        if self.fail and str(path).endswith(AUDIT):
            self.fail -= 1
            raise self.error
        return super().open(path, flags, mode)


EMFILE = OSError(24, "Too many open files")
EACCES = PermissionError(13, "Permission denied")


def _failing(kind: str) -> _FailingOps | NoOpen:
    if kind == "pread EIO":
        return _FailingOps()
    return NoOpen(EMFILE if kind == "open EMFILE" else EACCES)


@pytest.mark.parametrize("polls", [1, 2, 3, 4, 5])
@pytest.mark.parametrize("kind", ["pread EIO", "open EMFILE", "open EACCES"])
def test_an_io_error_is_a_doubt_however_long_it_lasts(
    tmp_path: Path, kind: str, polls: int
) -> None:
    """An OSError is the environment (too many open files under a burst of
    streams, a permission during a deploy, a network file system's EIO),
    not the file: the same error at the same place twice says nothing about
    the bytes. It stays a doubt, named while it lasts, and the follower
    reads on once it goes away; it is never a problem."""
    medium, audit = writer(tmp_path)
    ops = _failing(kind)
    follower = AuditFollower(DiskMedium(tmp_path, read_only=True, ops=ops))
    audit.append(facts(1))
    assert _lsns(follower.poll()) == [1]
    audit.append(facts(2))
    ops.fail = polls
    for _ in range(polls):
        assert follower.poll() == []  # never raises
        assert follower.problem is None
        assert follower.doubt == str(ops.error), follower.doubt
    assert ops.fail == 0
    assert _lsns(follower.poll()) == [2]
    assert follower.problem is None
    assert follower.doubt is None
    audit.append(facts(3))
    assert _lsns(follower.poll()) == [3]
    medium.close()


def test_a_verdict_that_goes_away_is_forgotten(tmp_path: Path) -> None:
    # A writer restart cuts a write and appends inside the old size: a poll can
    # see "a valid record after an invalid one" once. The next poll, seeing the
    # file as it is, must not hold the earlier one against it.
    medium, audit = writer(tmp_path)
    path = os.path.join(tmp_path, AUDIT)
    audit.append(facts(1))
    damaged = os.path.getsize(path)
    audit.append(facts(2))
    audit.append(facts(3))
    with open(path, "rb") as raw:
        good = raw.read()
    _damage_record_at(path, damaged)
    follower = _reader(tmp_path)
    assert _lsns(follower.poll()) == [1]
    assert follower.problem is None
    with open(path, "wb") as raw:  # the file is as it should be again
        raw.write(good)
    assert _lsns(follower.poll()) == [2, 3]
    assert follower.problem is None
    medium.close()


class _FailingFrom(FileOps):
    """pread fails with EIO at and past file offset `at` (None: never). The
    follower reads a record at a time (header, then payload), so a poll gives
    every whole write before `at` and fails at the first record from it."""

    def __init__(self) -> None:
        self.at: int | None = None

    @override
    def pread(self, fd: int, n: int, offset: int) -> bytes:
        if self.at is not None and offset >= self.at:
            raise OSError(5, "Input/output error")
        return super().pread(fd, n, offset)


def test_the_same_failure_at_a_new_place_is_doubted_again(tmp_path: Path) -> None:
    # The second look counts only at the same place: a poll that moved on and
    # then failed again with the same text met a new failure, which may be a
    # restart's rewrite at the new end as much as the first one was.
    medium, audit = writer(tmp_path)
    path = os.path.join(tmp_path, AUDIT)
    ops = _FailingFrom()
    follower = AuditFollower(DiskMedium(tmp_path, read_only=True, ops=ops))
    audit.append(facts(1))
    assert _lsns(follower.poll()) == [1]
    first = os.path.getsize(path)
    audit.append(facts(2))
    second = os.path.getsize(path)
    audit.append(facts(3))
    ops.at = first
    assert follower.poll() == []
    assert follower.problem is None
    ops.at = second  # the same error, one write further on
    assert _lsns(follower.poll()) == [2]
    assert follower.problem is None
    assert follower.poll() == []  # the same error at the same place: an I/O
    assert follower.problem is None  # error is never believed (second_look.py)
    assert follower.doubt == "[Errno 5] Input/output error"
    assert follower.lsn == 2
    ops.at = None
    assert _lsns(follower.poll()) == [3]
    medium.close()


def test_a_file_overwritten_with_noise_of_the_same_size_sets_problem(tmp_path: Path) -> None:
    medium, audit = writer(tmp_path)
    follower = _reader(tmp_path)
    path = os.path.join(tmp_path, AUDIT)
    audit.append(facts(1))
    audit.append(facts(2))
    follower.poll()
    medium.close()
    size = os.path.getsize(path)
    with open(path, "wb") as raw:
        raw.write(b"\x00" * size)
    assert follower.poll() == []
    assert follower.problem is not None
    assert follower.lsn == 2


def test_the_last_record_returned_gone_without_a_shrink_sets_problem(tmp_path: Path) -> None:
    medium, audit = writer(tmp_path)
    follower = _reader(tmp_path)
    path = os.path.join(tmp_path, AUDIT)
    audit.append(facts(1))
    anchor = os.path.getsize(path)
    audit.append(facts(2))
    follower.poll()
    medium.close()
    with open(path, "r+b") as raw:  # its header's bytes zeroed; nothing valid after it
        raw.seek(anchor)
        raw.write(b"\x00" * HEADER_SIZE)
    assert follower.poll() == []
    assert follower.problem is not None
    assert follower.lsn == 2


# A bounded poll: the first catch-up in chunks.


def test_a_bounded_poll_returns_at_most_that_many_whole_writes_and_says_it_is_behind(
    tmp_path: Path,
) -> None:
    """`query`'s poller folds a long audit a few writes at a time, so the lock the
    readers share is never held for the whole file. Each chunk ends at a write
    boundary, and the next poll goes on from there: nothing twice, nothing lost."""
    medium, audit = writer(tmp_path)
    follower = _reader(tmp_path)
    assert follower.behind  # nothing read yet: whatever is there is still to come
    for i in range(5):
        audit.append(facts(10 * (i + 1), 2))
    first = follower.poll(max_writes=2)
    assert _lsns(first) == [10, 11, 20, 21]
    assert follower.behind
    assert follower.last_offsets[0] == follower.last_offsets[1] < follower.last_offsets[2]
    assert _lsns(follower.poll(max_writes=2)) == [30, 31, 40, 41]
    assert follower.behind
    assert _lsns(follower.poll(max_writes=2)) == [50, 51]
    assert not _behind(follower)  # stopped by the file's end, not the bound
    assert follower.poll(max_writes=2) == []
    assert not _behind(follower)
    audit.append(facts(60))
    assert _lsns(follower.poll()) == [60]
    assert not _behind(follower)
    medium.close()


def test_a_bounded_poll_that_ends_exactly_at_the_files_end_is_behind_once(tmp_path: Path) -> None:
    """The bound reached is "maybe more": the next poll finds out, and is empty."""
    medium, audit = writer(tmp_path)
    follower = _reader(tmp_path)
    audit.append(facts(1))
    audit.append(facts(2))
    assert _lsns(follower.poll(max_writes=2)) == [1, 2]
    assert follower.behind
    assert follower.poll(max_writes=2) == []
    assert not _behind(follower)
    medium.close()


def test_a_bounded_poll_of_a_missing_file_or_a_problem_is_not_behind(tmp_path: Path) -> None:
    follower = _reader(tmp_path)
    assert follower.poll(max_writes=1) == []
    assert not follower.behind  # no audit.log yet: nothing waits
    medium, audit = writer(tmp_path)
    audit.append(facts(1))
    audit.append(facts(2))
    assert _lsns(follower.poll(max_writes=1)) == [1]
    medium.close()
    os.remove(os.path.join(tmp_path, AUDIT))
    assert follower.poll(max_writes=1) == []
    assert follower.problem == "audit.log is gone"
    assert not follower.behind  # stopped: nothing more will be read


def test_a_write_that_breaks_its_order_partway_and_is_rewritten_is_read_whole(
    tmp_path: Path,
) -> None:
    """A restart's cut and re-append, seen mid-way: on the first look a write
    whose entries go out of order partway (10, 11, then 9: the old torn
    write's bytes under the new one's); on the second, the write as the
    restarted writer made it (10, 11, 12). The first look's ordering state
    must not outlive its verdict: else 10 reads as "not after 11", and a
    valid write is damage."""
    medium, audit = writer(tmp_path)
    follower = _reader(tmp_path)
    path = os.path.join(tmp_path, AUDIT)
    audit.append(facts(1))
    assert _lsns(follower.poll()) == [1]
    medium.close()
    whole = os.path.getsize(path)
    broken = [Audited(n, DeliveryRestored(n)) for n in (10, 11, 9)]
    medium = _WriterMedium(tmp_path)
    file = medium.open(AUDIT)
    list(file.recover())
    for payload in write_records([encode_entry(a) for a in broken]):
        file.append(RecordType.AUDIT, payload)
    medium.close()
    assert follower.poll() == []
    assert follower.problem is None
    with open(path, "r+b") as raw:  # the restart: cut, and the write again
        raw.truncate(whole)
    medium, audit = writer(tmp_path)
    audit.append(facts(10, 3))
    assert _lsns(follower.poll()) == [10, 11, 12]
    assert follower.problem is None
    medium.close()
