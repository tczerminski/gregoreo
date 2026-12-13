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
from gregoreo.infrastructure.disk_medium import DiskMedium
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


def test_corruption_before_the_tail_sets_problem_and_keeps_state(tmp_path):
    medium, audit = _writer(tmp_path)
    follower = _reader(tmp_path)
    audit.append(_facts(1))
    audit.append(_facts(2))
    assert _lsns(follower.poll()) == [1, 2]
    audit.append(_facts(3))
    path = os.path.join(tmp_path, AUDIT)
    with open(path, "r+b") as raw:  # damage the record of LSN 2, a valid one follows
        raw.seek(os.path.getsize(path) // 2)
        raw.write(b"\xff\xff\xff\xff")
    assert follower.poll() == []
    assert follower.problem is not None
    assert follower.lsn == 2  # what was returned stays valid
    assert follower.poll() == []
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
