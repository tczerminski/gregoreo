"""The audit follower: audit.log read-only, beside its writer, one whole write at a time.

Every test appends through a real AuditLog on a DiskMedium and follows with
a second, read-only medium on the same directory: the pair `ingest` and
`query` are.
"""

import os

from gregoreo.domain import DeliveryRestored
from gregoreo.domain.audit import Audited
from gregoreo.infrastructure.audit_follower import AuditFollower
from gregoreo.infrastructure.audit_log import (
    AUDIT,
    CHUNK,
    AuditLog,
    encode_entry,
    write_records,
)
from gregoreo.infrastructure.disk_medium import DiskMedium, FileOps
from gregoreo.infrastructure.event_log import RecordType
from gregoreo.infrastructure.wal import HEADER_SIZE

LOG = bytes(range(16))
OTHER = bytes(range(1, 17))


def _facts(first: int, count: int = 1) -> list[Audited]:
    return [Audited(first + i, DeliveryRestored(first + i)) for i in range(count)]


def _writer(path) -> tuple[DiskMedium, AuditLog]:
    medium = DiskMedium(path)
    audit = AuditLog(medium.open(AUDIT))
    audit.recover(LOG)
    audit.finish(LOG)
    return medium, audit


def _reader(path) -> AuditFollower:
    return AuditFollower(DiskMedium(path, read_only=True))


def _lsns(entries) -> list[int]:
    return [e.lsn for e in entries]


def test_follower_returns_each_whole_write_once(tmp_path):
    medium, audit = _writer(tmp_path)
    follower = _reader(tmp_path)
    assert follower.lsn == -1
    audit.append(_facts(10, 2))
    audit.append(_facts(20))
    assert _lsns(follower.poll()) == [10, 11, 20]
    assert follower.lsn == 20
    assert follower.poll() == []
    audit.append(_facts(30))
    assert _lsns(follower.poll()) == [30]
    assert follower.problem is None
    medium.close()


def test_follower_waits_for_the_last_record_of_a_multi_record_write(tmp_path):
    medium, audit = _writer(tmp_path)
    follower = _reader(tmp_path)
    big = _facts(100, 7000)
    records = write_records([encode_entry(a) for a in big])
    assert len(records) >= 3 and all(len(r) == CHUNK + 1 for r in records[:-1])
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


def test_torn_tail_is_read_again_next_poll(tmp_path):
    medium, audit = _writer(tmp_path)
    follower = _reader(tmp_path)
    audit.append(_facts(1))
    assert _lsns(follower.poll()) == [1]
    audit.append(_facts(2))
    path = os.path.join(tmp_path, AUDIT)
    whole = os.path.getsize(path)
    audit.append(_facts(3))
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
    medium, audit = _writer(tmp_path)
    audit.append(_facts(3))
    assert _lsns(follower.poll()) == [3]
    assert follower.problem is None
    medium.close()


def test_ingest_restart_cut_and_append_resumes_without_duplicates(tmp_path):
    medium, audit = _writer(tmp_path)
    follower = _reader(tmp_path)
    audit.append(_facts(1))
    # A write cut short by a crash: its first record only (more=True).
    records = write_records([encode_entry(a) for a in _facts(10, 7000)])
    file = medium.open(AUDIT)
    list(file.recover())
    file.append(RecordType.AUDIT, records[0])
    assert _lsns(follower.poll()) == [1]
    medium.close()
    # Restart: recovery cuts the unfinished write, then appends anew.
    medium, audit = _writer(tmp_path)
    assert audit.last == 1
    audit.append(_facts(10, 3))
    assert _lsns(follower.poll()) == [10, 11, 12]
    assert follower.poll() == []
    assert follower.problem is None
    medium.close()


def _damage_record_at(path, lsn: int) -> None:
    """Flip a payload byte of the record that starts at `lsn`."""
    with open(path, "r+b") as raw:
        raw.seek(lsn + HEADER_SIZE)
        byte = raw.read(1)
        raw.seek(lsn + HEADER_SIZE)
        raw.write(bytes([byte[0] ^ 0xFF]))


def test_corruption_before_the_tail_sets_problem_and_keeps_state(tmp_path):
    medium, audit = _writer(tmp_path)
    follower = _reader(tmp_path)
    path = os.path.join(tmp_path, AUDIT)
    audit.append(_facts(1))
    audit.append(_facts(2))
    assert _lsns(follower.poll()) == [1, 2]
    damaged = os.path.getsize(path)  # where the record of LSN 3 starts
    audit.append(_facts(3))
    audit.append(_facts(4))  # a valid record after it: damage, not a torn tail
    _damage_record_at(path, damaged)
    assert follower.poll() == []
    assert follower.problem is None  # one verdict is a suspicion (a restart's race)
    assert follower.poll() == []
    assert follower.problem is not None  # the same one again is damage
    assert follower.lsn == 2  # what was returned stays valid
    assert follower.poll() == []
    medium.close()


def test_damage_to_a_write_not_yet_returned_keeps_the_writes_before_it(tmp_path):
    medium, audit = _writer(tmp_path)
    follower = _reader(tmp_path)
    path = os.path.join(tmp_path, AUDIT)
    audit.append(_facts(1))  # A
    damaged = os.path.getsize(path)
    audit.append(_facts(2))  # B
    audit.append(_facts(3))  # C
    _damage_record_at(path, damaged)
    assert _lsns(follower.poll()) == [1]  # the write before the damage is returned at once
    assert follower.problem is None
    assert follower.poll() == []
    assert follower.problem is not None
    assert follower.lsn == 1
    medium.close()


def test_another_log_id_sets_problem(tmp_path):
    medium, audit = _writer(tmp_path)
    follower = _reader(tmp_path)
    audit.append(_facts(1))
    assert _lsns(follower.poll()) == [1]
    medium.close()
    os.unlink(os.path.join(tmp_path, AUDIT))
    medium = DiskMedium(tmp_path)
    audit = AuditLog(medium.open(AUDIT))
    audit.recover(OTHER)
    audit.finish(OTHER)
    audit.append(_facts(1))
    assert follower.poll() == []
    assert follower.problem is not None and "log" in follower.problem
    assert follower.lsn == 1
    medium.close()


def test_a_shrink_below_a_returned_write_sets_problem(tmp_path):
    medium, audit = _writer(tmp_path)
    follower = _reader(tmp_path)
    audit.append(_facts(1))
    assert _lsns(follower.poll()) == [1]
    medium.close()
    path = os.path.join(tmp_path, AUDIT)
    with open(path, "r+b") as raw:
        raw.truncate(os.path.getsize(path) - 1)
    assert follower.poll() == []
    assert follower.problem is not None
    assert follower.lsn == 1


def test_a_vanished_audit_after_reading_sets_problem(tmp_path):
    medium, audit = _writer(tmp_path)
    follower = _reader(tmp_path)
    audit.append(_facts(1))
    follower.poll()
    medium.close()
    os.unlink(os.path.join(tmp_path, AUDIT))
    assert follower.poll() == []
    assert follower.problem is not None


def test_a_log_that_is_not_an_audit_sets_problem(tmp_path):
    medium = DiskMedium(tmp_path)
    file = medium.open(AUDIT)
    list(file.recover())
    file.append(RecordType.AUDIT, b"\x00x")  # no header first
    follower = _reader(tmp_path)
    assert follower.poll() == []
    assert follower.problem is not None
    medium.close()


def test_no_audit_file_yet_returns_nothing(tmp_path):
    follower = _reader(tmp_path)
    assert follower.poll() == []
    assert follower.problem is None
    assert follower.lsn == -1
    # Created and headed only: nothing yet, then the first write.
    medium, audit = _writer(tmp_path)
    assert follower.poll() == []
    audit.append(_facts(5))
    assert _lsns(follower.poll()) == [5]
    medium.close()


def test_an_empty_audit_file_returns_nothing(tmp_path):
    medium = DiskMedium(tmp_path)
    medium.open(AUDIT)  # created, the header not yet written
    follower = _reader(tmp_path)
    assert follower.poll() == []
    assert follower.problem is None
    medium.close()


def test_follower_takes_no_lock(tmp_path):
    medium, audit = _writer(tmp_path)  # holds the directory's flock throughout
    follower = _reader(tmp_path)
    audit.append(_facts(1))
    assert _lsns(follower.poll()) == [1]
    medium.close()


def test_last_offsets_name_the_first_record_of_each_entrys_write(tmp_path):
    medium, audit = _writer(tmp_path)
    follower = _reader(tmp_path)
    audit.append(_facts(1, 2))
    audit.append(_facts(5))
    entries = follower.poll()
    assert len(follower.last_offsets) == len(entries) == 3
    assert follower.last_offsets[0] == follower.last_offsets[1] < follower.last_offsets[2]
    assert follower.last_offsets[0] == HEADER_SIZE + len(LOG)  # the header record's end
    medium.close()


class _CountingOps(FileOps):
    """FileOps that counts every call by name: what a follower may do is a short list."""

    def __init__(self) -> None:
        self.calls: dict[str, int] = {}

    def _count(self, name: str) -> None:
        self.calls[name] = self.calls.get(name, 0) + 1

    def pread(self, fd, n, offset):
        self._count("pread")
        return super().pread(fd, n, offset)

    def open(self, path, flags, mode=0o644):
        self._count("open")
        return super().open(path, flags, mode)

    def write(self, fd, data):
        self._count("write")
        return super().write(fd, data)

    def fsync(self, fd):
        self._count("fsync")
        super().fsync(fd)

    def truncate(self, fd, size):
        self._count("truncate")
        super().truncate(fd, size)

    def unlink(self, path):
        self._count("unlink")
        super().unlink(path)

    def sync_directory(self, path):
        self._count("sync_directory")
        super().sync_directory(path)

    def mkdir(self, path):
        self._count("mkdir")
        super().mkdir(path)

    def lock(self, fd):
        self._count("lock")
        super().lock(fd)


def _preads_of_one_new_write_after(tmp_path, old_writes: int) -> int:
    medium, audit = _writer(tmp_path)
    ops = _CountingOps()
    follower = AuditFollower(DiskMedium(tmp_path, read_only=True, ops=ops))
    for i in range(old_writes):
        audit.append(_facts(10 + i))
    assert len(follower.poll()) == old_writes
    ops.calls.clear()
    audit.append(_facts(10_000))
    assert _lsns(follower.poll()) == [10_000]
    medium.close()
    return ops.calls["pread"]


def test_a_poll_reads_the_new_writes_only(tmp_path):
    (tmp_path / "few").mkdir()
    (tmp_path / "many").mkdir()
    few = _preads_of_one_new_write_after(tmp_path / "few", 5)
    many = _preads_of_one_new_write_after(tmp_path / "many", 200)
    # What a poll reads does not grow with what was returned before: the
    # same records (header probe, the last one returned, the new one).
    assert few == many
    assert many < 20


def test_a_poll_beside_an_idle_audit_reads_a_constant_few_records(tmp_path):
    medium, audit = _writer(tmp_path)
    ops = _CountingOps()
    follower = AuditFollower(DiskMedium(tmp_path, read_only=True, ops=ops))
    for i in range(100):
        audit.append(_facts(10 + i))
    follower.poll()
    ops.calls.clear()
    assert follower.poll() == []
    assert ops.calls["pread"] < 10
    medium.close()


def test_follower_never_writes(tmp_path):
    medium, audit = _writer(tmp_path)
    ops = _CountingOps()
    follower = AuditFollower(DiskMedium(tmp_path, read_only=True, ops=ops))
    path = os.path.join(tmp_path, AUDIT)
    audit.append(_facts(1))
    follower.poll()
    follower.poll()
    audit.append(_facts(2))
    with open(path, "ab") as raw:  # a torn tail: half a record header
        raw.write(b"\x07" * (HEADER_SIZE - 1))
    assert _lsns(follower.poll()) == [2]
    follower.poll()
    for forbidden in ("write", "truncate", "fsync", "sync_directory", "lock", "unlink", "mkdir"):
        assert forbidden not in ops.calls
    assert ops.calls["pread"] > 0
    medium.close()


def test_shrink_then_regrow_to_the_same_boundary_sets_problem(tmp_path):
    medium, audit = _writer(tmp_path)
    follower = _reader(tmp_path)
    path = os.path.join(tmp_path, AUDIT)
    audit.append(_facts(1))
    before_last = os.path.getsize(path)
    audit.append(_facts(2))
    assert _lsns(follower.poll()) == [1, 2]
    after_last = os.path.getsize(path)
    medium.close()
    # A restore or a hand edit: the last write replaced by another of the same
    # length, so the file's end is where the follower left off.
    with open(path, "r+b") as raw:
        raw.truncate(before_last)
    medium, audit = _writer(tmp_path)
    audit.append(_facts(3))
    assert os.path.getsize(path) == after_last
    assert follower.poll() == []
    assert follower.problem is not None
    assert follower.lsn == 2
    medium.close()


def test_an_audit_emptied_after_reading_sets_problem(tmp_path):
    medium, audit = _writer(tmp_path)
    follower = _reader(tmp_path)
    audit.append(_facts(1))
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

    def pread(self, fd, n, offset):
        if self.fail:
            self.fail -= 1
            raise OSError(5, "Input/output error")
        return super().pread(fd, n, offset)


def test_an_io_error_once_is_not_a_problem_and_twice_is(tmp_path):
    medium, audit = _writer(tmp_path)
    ops = _FailingOps()
    follower = AuditFollower(DiskMedium(tmp_path, read_only=True, ops=ops))
    audit.append(_facts(1))
    ops.fail = 1
    assert follower.poll() == []  # does not raise
    assert follower.problem is None
    assert _lsns(follower.poll()) == [1]  # and the next poll goes on
    audit.append(_facts(2))
    ops.fail = 2
    assert follower.poll() == []
    assert follower.problem is None
    assert follower.poll() == []
    assert follower.problem is not None and "Input/output" in follower.problem
    medium.close()


def test_an_open_that_fails_is_judged_like_a_read_that_fails(tmp_path):
    medium, audit = _writer(tmp_path)

    class _NoOpen(_CountingOps):
        broken = False

        def open(self, path, flags, mode=0o644):
            if self.broken and str(path).endswith(AUDIT):
                raise PermissionError(13, "Permission denied")
            return super().open(path, flags, mode)

    ops = _NoOpen()
    follower = AuditFollower(DiskMedium(tmp_path, read_only=True, ops=ops))
    audit.append(_facts(1))
    ops.broken = True
    assert follower.poll() == []
    assert follower.problem is None
    assert follower.poll() == []
    assert follower.problem is not None
    medium.close()


def test_a_verdict_that_goes_away_is_forgotten(tmp_path):
    # A writer restart cuts a write and appends inside the old size: a poll can
    # see "a valid record after an invalid one" once. The next poll, seeing the
    # file as it is, must not hold the earlier one against it.
    medium, audit = _writer(tmp_path)
    path = os.path.join(tmp_path, AUDIT)
    audit.append(_facts(1))
    damaged = os.path.getsize(path)
    audit.append(_facts(2))
    audit.append(_facts(3))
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

    def pread(self, fd, n, offset):
        if self.at is not None and offset >= self.at:
            raise OSError(5, "Input/output error")
        return super().pread(fd, n, offset)


def test_the_same_failure_at_a_new_place_is_doubted_again(tmp_path):
    # The second look counts only at the same place: a poll that moved on and
    # then failed again with the same text met a new failure, which may be a
    # restart's rewrite at the new end as much as the first one was.
    medium, audit = _writer(tmp_path)
    path = os.path.join(tmp_path, AUDIT)
    ops = _FailingFrom()
    follower = AuditFollower(DiskMedium(tmp_path, read_only=True, ops=ops))
    audit.append(_facts(1))
    assert _lsns(follower.poll()) == [1]
    first = os.path.getsize(path)
    audit.append(_facts(2))
    second = os.path.getsize(path)
    audit.append(_facts(3))
    ops.at = first
    assert follower.poll() == []
    assert follower.problem is None
    ops.at = second  # the same error, one write further on
    assert _lsns(follower.poll()) == [2]
    assert follower.problem is None
    assert follower.poll() == []  # the same error at the same place: believed
    assert follower.problem == "[Errno 5] Input/output error"
    assert follower.lsn == 2
    medium.close()


def test_a_file_overwritten_with_noise_of_the_same_size_sets_problem(tmp_path):
    medium, audit = _writer(tmp_path)
    follower = _reader(tmp_path)
    path = os.path.join(tmp_path, AUDIT)
    audit.append(_facts(1))
    audit.append(_facts(2))
    follower.poll()
    medium.close()
    size = os.path.getsize(path)
    with open(path, "wb") as raw:
        raw.write(b"\x00" * size)
    assert follower.poll() == []
    assert follower.problem is not None
    assert follower.lsn == 2


def test_the_last_record_returned_gone_without_a_shrink_sets_problem(tmp_path):
    medium, audit = _writer(tmp_path)
    follower = _reader(tmp_path)
    path = os.path.join(tmp_path, AUDIT)
    audit.append(_facts(1))
    anchor = os.path.getsize(path)
    audit.append(_facts(2))
    follower.poll()
    medium.close()
    with open(path, "r+b") as raw:  # its header's bytes zeroed; nothing valid after it
        raw.seek(anchor)
        raw.write(b"\x00" * HEADER_SIZE)
    assert follower.poll() == []
    assert follower.problem is not None
    assert follower.lsn == 2


# A bounded poll: the first catch-up in chunks.


def test_a_bounded_poll_returns_at_most_that_many_whole_writes_and_says_it_is_behind(tmp_path):
    """`query`'s poller folds a long audit a few writes at a time, so the lock the
    readers share is never held for the whole file. Each chunk ends at a write
    boundary, and the next poll goes on from there: nothing twice, nothing lost."""
    medium, audit = _writer(tmp_path)
    follower = _reader(tmp_path)
    assert follower.behind  # nothing read yet: whatever is there is still to come
    for i in range(5):
        audit.append(_facts(10 * (i + 1), 2))
    first = follower.poll(max_writes=2)
    assert _lsns(first) == [10, 11, 20, 21]
    assert follower.behind
    assert follower.last_offsets[0] == follower.last_offsets[1] < follower.last_offsets[2]
    assert _lsns(follower.poll(max_writes=2)) == [30, 31, 40, 41]
    assert follower.behind
    assert _lsns(follower.poll(max_writes=2)) == [50, 51]
    assert not follower.behind  # stopped by the file's end, not the bound
    assert follower.poll(max_writes=2) == []
    assert not follower.behind
    audit.append(_facts(60))
    assert _lsns(follower.poll()) == [60]
    assert not follower.behind
    medium.close()


def test_a_bounded_poll_that_ends_exactly_at_the_files_end_is_behind_once(tmp_path):
    """The bound reached is "maybe more": the next poll finds out, and is empty."""
    medium, audit = _writer(tmp_path)
    follower = _reader(tmp_path)
    audit.append(_facts(1))
    audit.append(_facts(2))
    assert _lsns(follower.poll(max_writes=2)) == [1, 2]
    assert follower.behind
    assert follower.poll(max_writes=2) == []
    assert not follower.behind
    medium.close()


def test_a_bounded_poll_of_a_missing_file_or_a_problem_is_not_behind(tmp_path):
    follower = _reader(tmp_path)
    assert follower.poll(max_writes=1) == []
    assert not follower.behind  # no audit.log yet: nothing waits
    medium, audit = _writer(tmp_path)
    audit.append(_facts(1))
    audit.append(_facts(2))
    assert _lsns(follower.poll(max_writes=1)) == [1]
    medium.close()
    os.remove(os.path.join(tmp_path, AUDIT))
    assert follower.poll(max_writes=1) == []
    assert follower.problem == "audit.log is gone"
    assert not follower.behind  # stopped: nothing more will be read
