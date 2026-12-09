import os

import pytest

from gregoreo.infrastructure.wal import WalCorrupted, WriteAheadLog


@pytest.fixture
def path(tmp_path):
    return tmp_path / "wal.bin"


@pytest.fixture
def wal(path):
    log = WriteAheadLog(path)
    list(log.recover())
    yield log
    log.close()


def test_append_and_read_before_recover_are_refused(path):
    log = WriteAheadLog(path)
    with pytest.raises(RuntimeError):
        log.append(0, b"x")
    with pytest.raises(RuntimeError):
        list(log.read())
    log.close()


def test_records_carry_their_lsn(wal):
    first = wal.append(1, b"abc")
    second = wal.append(0, b"")
    assert list(wal.read()) == [(first, 1, b"abc"), (second, 0, b"")]
    assert list(wal.read(start=second)) == [(second, 0, b"")]


def test_recover_truncates_torn_tail(path, wal):
    first = wal.append(0, b"first")
    good_end = wal.end
    wal.append(0, b"second")
    os.truncate(path, wal.end - 3)

    assert list(wal.recover()) == [(first, 0, b"first")]
    assert wal.end == good_end
    assert os.path.getsize(path) == good_end


def test_read_never_modifies_the_file(path, wal):
    wal.append(0, b"first")
    end = wal.end
    with open(path, "ab") as f:
        f.write(b"garbage past the durable end")

    assert len(list(wal.read())) == 1
    assert wal.end == end
    assert os.path.getsize(path) > end


def test_recover_rejects_corruption_before_tail(path, wal):
    wal.append(0, b"first")
    wal.append(0, b"y" * 60_000)
    wal.append(0, b"z" * 60_000)
    data = bytearray(path.read_bytes())
    data[25] ^= 0xFF  # flip a byte in the first record: not tail, so fatal
    path.write_bytes(bytes(data))

    with pytest.raises(WalCorrupted):
        list(wal.recover())


def test_recover_rejects_corruption_followed_by_valid_records_near_the_end(path, wal):
    # Small records: the corrupted one sits well within the last 64 KiB,
    # where a byte-window heuristic would have mistaken it for a torn write.
    lsns = [wal.append(0, b"sample") for _ in range(100)]
    data = bytearray(path.read_bytes())
    data[lsns[95] + 20] ^= 0xFF  # corrupt the 96th of 100 records
    path.write_bytes(bytes(data))

    with pytest.raises(WalCorrupted):
        list(wal.recover())


def test_recover_truncates_garbage_after_last_record(path, wal):
    first = wal.append(0, b"first")
    good_end = wal.end
    with open(path, "ab") as f:
        f.write(b"\x00" * 40)  # e.g. file extended by a crash, data never written

    assert list(wal.recover()) == [(first, 0, b"first")]
    assert os.path.getsize(path) == good_end


def test_sync_method_matches_the_platform():
    import fcntl

    from gregoreo.infrastructure.wal import SYNC_METHOD

    expected = "F_FULLFSYNC" if hasattr(fcntl, "F_FULLFSYNC") else "fdatasync"
    assert expected == SYNC_METHOD


def test_sync_directory_accepts_a_directory(tmp_path):
    from gregoreo.infrastructure.wal import sync_directory

    sync_directory(tmp_path)  # must not raise


def test_creating_the_log_syncs_its_directory_once(tmp_path, monkeypatch):
    import gregoreo.infrastructure.wal as wal_module

    synced = []
    monkeypatch.setattr(wal_module, "sync_directory", synced.append)
    path = tmp_path / "wal.bin"
    WriteAheadLog(path).close()
    WriteAheadLog(path).close()  # opening an existing log changes no directory entry
    assert synced == [str(tmp_path)]
