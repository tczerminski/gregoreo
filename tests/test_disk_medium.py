"""The disk medium: LogWriter's files in a directory (docs/adr/0039).

What the shared contract (test_medium_contract.py) can't say, because the
model has no directory: which directory entries are synced and when, the
one-writer lock, the names it lists and refuses, and stray files.
"""

import contextlib
import os
import re
from collections.abc import Callable
from os import PathLike
from pathlib import Path
from typing import override

import pytest

from gregoreo.facts.domain import SegmentCompacted
from gregoreo.facts.domain.audit import OperatorDropEntry
from gregoreo.facts.infrastructure import compacted
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.catalog import catalog_name
from gregoreo.facts.infrastructure.disk_medium import DirectoryLocked, DiskMedium, FileOps
from gregoreo.facts.infrastructure.medium import Medium
from gregoreo.facts.infrastructure.segments import base_of, compacted_name, segment_name
from gregoreo.facts.infrastructure.wal import HEADER_SIZE
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests.stores import locked_reader, log_of, with_log
from tests.test_retention import Clock

CPU = {"__name__": "cpu"}


def _tree(root: str | PathLike[str]) -> dict[str, bytes | None]:
    """Every entry under `root` with its bytes (None: a directory): what "unchanged" means."""
    found: dict[str, bytes | None] = {}
    for parent, dirs, files in os.walk(root):
        for d in dirs:
            found[os.path.relpath(os.path.join(parent, d), root)] = None
        for f in files:
            path = os.path.join(parent, f)
            with open(path, "rb") as raw:
                found[os.path.relpath(path, root)] = raw.read()
    return found


class Recording(FileOps):
    """The real calls, each one noted: which call, on what."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, str]] = []
        self._paths: dict[int, str] = {}

    @override
    def open(self, path: str | PathLike[str], flags: int, mode: int = 0o644) -> int:
        fd = super().open(path, flags, mode)
        self._paths[fd] = os.fspath(path)
        created = bool(flags & os.O_CREAT)
        self.calls.append(("create" if created else "open", os.fspath(path)))
        return fd

    @override
    def mkdir(self, path: str | PathLike[str]) -> None:
        self.calls.append(("mkdir", os.fspath(path)))
        super().mkdir(path)

    @override
    def unlink(self, path: str | PathLike[str]) -> None:
        self.calls.append(("unlink", os.fspath(path)))
        super().unlink(path)

    @override
    def sync_directory(self, path: str | PathLike[str]) -> None:
        self.calls.append(("sync_directory", os.fspath(path)))
        super().sync_directory(path)

    @override
    def fsync(self, fd: int) -> None:
        self.calls.append(("fsync", self._paths[fd]))
        super().fsync(fd)


def test_create_and_delete_sync_the_directory(tmp_path: Path) -> None:
    # A file's existence is in its directory's entry: created or unlinked
    # without a sync of that directory, a power cut can lose a whole synced
    # segment, or bring back a deleted one. wal/ itself is an entry of the
    # root, and is synced too the first time it is needed.
    ops = Recording()
    m = DiskMedium(tmp_path, base_of, ops=ops)
    root, wal = str(tmp_path), str(tmp_path / "wal")
    seg, cat = segment_name(0), catalog_name(0)
    ops.calls.clear()  # the lock's open is not under test here
    m.open(seg).close()
    m.open(cat).close()
    assert ops.calls == [
        ("mkdir", wal),
        ("sync_directory", wal),
        ("sync_directory", root),
        ("create", str(tmp_path / seg)),
        ("sync_directory", wal),
        ("create", str(tmp_path / cat)),
        ("sync_directory", root),
    ]
    ops.calls.clear()
    m.delete(seg)
    m.delete(cat)
    assert ops.calls == [
        ("unlink", str(tmp_path / seg)),
        ("sync_directory", wal),
        ("unlink", str(tmp_path / cat)),
        ("sync_directory", root),
    ]
    m.close()


def test_reopening_a_file_changes_no_directory_entry(tmp_path: Path) -> None:
    with DiskMedium(tmp_path, base_of) as m:
        m.open(segment_name(0)).close()
    ops = Recording()
    with DiskMedium(tmp_path, base_of, ops=ops) as m:
        ops.calls.clear()
        m.open(segment_name(0)).close()
        m.open(segment_name(0)).close()
    # wal/ is synced once per medium (it may be an entry a crash left
    # unsynced), the existing file's directory never.
    assert [c for c in ops.calls if c[0] in ("sync_directory", "mkdir")] == [
        ("mkdir", str(tmp_path / "wal")),
        ("sync_directory", str(tmp_path / "wal")),
        ("sync_directory", str(tmp_path)),
    ]
    # Both opens find the file (its O_EXCL create fails first, unrecorded).
    assert [c[0] for c in ops.calls if c[0] in ("open", "create")] == ["open", "open"]


class _FailingSync(FileOps):
    fail = False

    @override
    def sync_directory(self, path: str | PathLike[str]) -> None:
        if self.fail:
            raise OSError("sync failed")
        super().sync_directory(path)


def test_opening_the_medium_syncs_the_root_once(tmp_path: Path) -> None:
    # A previous process may have created audit.log or a catalog and died
    # before its root sync returned: this medium makes the root's entries
    # durable before anything relies on them, whatever it opens first.
    ops = Recording()
    with DiskMedium(tmp_path, base_of, ops=ops) as m:
        assert ops.calls == [("open", str(tmp_path)), ("sync_directory", str(tmp_path))]
        ops.calls.clear()
        m.names()
        assert ops.calls == []


def test_a_root_that_cannot_be_synced_is_not_opened(tmp_path: Path) -> None:
    ops = _FailingSync()
    ops.fail = True
    before = len(os.listdir("/dev/fd"))
    with pytest.raises(OSError, match="sync failed"):
        DiskMedium(tmp_path, base_of, ops=ops)
    assert len(os.listdir("/dev/fd")) == before
    with DiskMedium(tmp_path, base_of) as m:  # nor left locked
        assert m.names() == []


def test_a_failing_directory_sync_fails_the_open_and_leaks_nothing(tmp_path: Path) -> None:
    ops = _FailingSync()
    before = len(os.listdir("/dev/fd"))
    with DiskMedium(tmp_path, base_of, ops=ops) as m:
        ops.fail = True
        with pytest.raises(OSError, match="sync failed"):
            m.open(catalog_name(0))
        with pytest.raises(OSError, match="sync failed"):
            m.open(segment_name(0))
    assert len(os.listdir("/dev/fd")) == before


def test_a_failing_directory_sync_after_unlink_fails_the_delete(tmp_path: Path) -> None:
    class Failing(FileOps):
        fail = False

        @override
        def sync_directory(self, path: str | PathLike[str]) -> None:
            if self.fail:
                raise OSError("sync failed")
            super().sync_directory(path)

    ops = Failing()
    with DiskMedium(tmp_path, base_of, ops=ops) as m:
        m.open(AUDIT).close()
        ops.fail = True
        with pytest.raises(OSError, match="sync failed"):
            m.delete(AUDIT)


def test_a_second_disk_medium_on_the_directory_is_refused(tmp_path: Path) -> None:
    first = DiskMedium(tmp_path, base_of)
    f = first.open(segment_name(0))
    list(f.recover())
    f.append(1, b"a")
    before = _tree(tmp_path)
    with pytest.raises(DirectoryLocked):
        DiskMedium(tmp_path, base_of)
    assert _tree(tmp_path) == before
    f.close()
    first.close()
    # The lock goes with the medium that held it: no lock file is left behind.
    with DiskMedium(tmp_path, base_of) as again:
        assert again.names() == [segment_name(0)]
    assert _tree(tmp_path) == before


def test_a_lock_that_fails_otherwise_is_raised_and_leaks_nothing(tmp_path: Path) -> None:
    # Not "in use" (ENOLCK on a filesystem without locks, say): the error
    # itself, not DirectoryLocked, which would send the operator looking
    # for a second process that isn't there.
    class NoLocks(FileOps):
        @override
        def lock(self, fd: int) -> None:
            raise OSError("no locks available")

    before = len(os.listdir("/dev/fd"))
    with pytest.raises(OSError, match="no locks available"):
        DiskMedium(tmp_path, base_of, ops=NoLocks())
    assert len(os.listdir("/dev/fd")) == before
    assert _tree(tmp_path) == {}


def test_a_missing_data_directory_is_refused(tmp_path: Path) -> None:
    # Creating it is not the medium's job: a typo in --data would otherwise
    # start an empty log somewhere nobody looks.
    with pytest.raises(FileNotFoundError):
        DiskMedium(tmp_path / "nowhere", base_of)
    assert _tree(tmp_path) == {}


def test_a_file_as_the_data_directory_is_refused(tmp_path: Path) -> None:
    (tmp_path / "data").write_bytes(b"x")
    with pytest.raises(NotADirectoryError):
        DiskMedium(tmp_path / "data", base_of)
    assert _tree(tmp_path) == {"data": b"x"}


def test_stray_files_are_ignored_and_kept(tmp_path: Path) -> None:
    # Files that aren't ours are ignored and kept: an editor's swap file,
    # .DS_Store, a leftover from another tool, a name LogWriter never
    # writes. Listed, LogWriter would refuse its log over them; deleted,
    # we'd destroy what isn't ours.
    strays = {
        ".DS_Store": b"finder",
        ".audit.log.swp": b"vim",
        "series.1.catalog": b"short digits",
        "series.00000000000000000000.catalog.bak": b"backup",
        "notes/readme": b"another tool",
        "wal/5.seg": b"short digits",
        "wal/.DS_Store": b"finder",
        "wal/nested/00000000000000000000.seg": b"deeper",
    }
    for name, data in strays.items():
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / name).write_bytes(data)
    clock = Clock(1)
    with DiskMedium(tmp_path, base_of) as m:
        assert m.names() == []
        with _store(m, clock, segment_size=64) as s:
            for t in range(1, 6):
                clock.now = t
                s.append(CPU, t, float(t))
        assert all(not n.startswith((".", "notes", "wal/5", "wal/.")) for n in m.names())
        for name in m.names():
            m.delete(name)
        assert m.names() == []
    after = _tree(tmp_path)
    assert {n: after[n] for n in strays} == strays


def test_the_wal_entry_as_a_file_is_refused_and_kept(tmp_path: Path) -> None:
    # By names(), which recovery calls before it creates anything, so a
    # store over it is refused with the directory as found.
    (tmp_path / "wal").write_bytes(b"not a directory")
    with DiskMedium(tmp_path, base_of) as m:
        with pytest.raises(NotADirectoryError):
            m.names()
        with pytest.raises(NotADirectoryError):
            m.open(segment_name(0))
    assert _tree(tmp_path) == {"wal": b"not a directory"}


@pytest.mark.parametrize(
    "name",
    ["f", "../outside", "wal/../audit.log", "wal/5.seg", "series.1.catalog", "audit.log/x"],
)
def test_a_name_the_log_would_not_write_is_refused(tmp_path: Path, name: str) -> None:
    # Refused rather than created: names() would never list it, so the file
    # would be invisible to the log that wrote it, unlike on the model.
    refused = re.escape(f"{name!r} is not a name the log writes")
    with DiskMedium(tmp_path, base_of) as m:
        with pytest.raises(ValueError, match=refused):
            m.open(name)
        with pytest.raises(ValueError, match=refused):
            m.size(name)
        with pytest.raises(ValueError, match=refused):
            m.delete(name)
    assert _tree(tmp_path) == {}


def test_a_new_file_whose_base_disagrees_with_its_name_is_refused(tmp_path: Path) -> None:
    # Disk only: the model takes the base it is given for a new file, while
    # here the name is where the base lives, so a disagreement is the
    # caller's bug from the start.
    with DiskMedium(tmp_path, base_of) as m:
        with pytest.raises(
            ValueError, match=r"wal/00000000000000001000\.seg starts at 1000, not 0"
        ):
            m.open(segment_name(1000), 0)
        with pytest.raises(ValueError, match=r"audit\.log starts at 0, not 5"):
            m.open(AUDIT, 5)
    assert _tree(tmp_path) == {}


def test_without_base_of_every_name_has_base_zero(tmp_path: Path) -> None:
    with DiskMedium(tmp_path) as m:
        f = m.open(segment_name(1000))
        list(f.recover())
        assert f.append(1, b"a") == 0
        f.close()
        with pytest.raises(
            ValueError, match=r"wal/00000000000000001000\.seg starts at 0, not 1000"
        ):
            m.open(segment_name(1000), 1000)


def test_a_closed_medium_refuses_everything(tmp_path: Path) -> None:
    m = DiskMedium(tmp_path, base_of)
    m.open(AUDIT).close()
    m.close()
    m.close()  # closing twice is harmless, as for a file
    for call in (m.names, lambda: m.open(AUDIT), lambda: m.delete(AUDIT), lambda: m.size(AUDIT)):
        with pytest.raises(RuntimeError):
            call()
    assert _tree(tmp_path) == {"audit.log": b""}


def test_size_and_delete_of_a_missing_file_raise(tmp_path: Path) -> None:
    with DiskMedium(tmp_path, base_of) as m:
        with pytest.raises(FileNotFoundError):
            m.size(AUDIT)
        with pytest.raises(FileNotFoundError):
            m.delete(AUDIT)


def test_base_of_reads_a_segment_name_and_nothing_else() -> None:
    assert base_of(segment_name(0)) == 0
    assert base_of(segment_name(1234)) == 1234
    assert base_of(segment_name(2**64 - 1)) == 2**64 - 1
    for name in (AUDIT, catalog_name(1234), "wal/5.seg", "wal/x.seg", "wal/" + "٣" * 20 + ".seg"):
        assert base_of(name) == 0


def _store(
    m: Medium,
    clock: Callable[[], int],
    *,
    segment_size: int,
    retention: Retention | None = None,
) -> TimeSeriesStore:
    log = LogWriter(m, segment_size)
    try:
        return with_log(TimeSeriesStore(log, [], clock=clock, retention=retention), log, m)
    except BaseException:
        log.close()
        raise


def test_a_log_writer_on_disk_survives_close_and_reopen(tmp_path: Path) -> None:
    # Rolls, retention, a drop with its audit, and a catalog generation past
    # the first; then a new process (a new medium) recovers the same state.
    clock = Clock(1)
    ttl = Retention(ttl_ms=4)
    with DiskMedium(tmp_path, base_of) as m:
        with _store(m, clock, segment_size=64, retention=ttl) as s:
            s.append({**CPU, "host": "a"}, 1, 1.0)
            s.append({**CPU, "host": "b"}, 1, 1.0)
            s.drop_series({"host": "a"}, "decommissioned")
            for t in range(2, 20):
                clock.now = t
                s.append({**CPU, "host": "b"}, t, float(t))
            latest = s.latest(CPU)
            segments = log_of(s).segments()
            audit = list(s.audit())
        names = m.names()
    assert len(segments) > 1
    assert segments[0].start > 0  # retention deleted the oldest
    assert catalog_name(0) not in names  # a later catalog generation replaced the first
    assert sum(n.startswith("series.") for n in names) == 1
    assert AUDIT in names
    assert [e.note for e in audit if isinstance(e, OperatorDropEntry)] == ["decommissioned"]
    with DiskMedium(tmp_path, base_of) as m, _store(m, clock, segment_size=64) as s:
        assert s.latest(CPU) == latest
        assert log_of(s).segments() == segments
        assert list(s.audit()) == audit
        assert m.size(segment_name(segments[-1].start)) == (segments[-1].end - segments[-1].start)


def test_a_segment_file_holds_exactly_its_records(tmp_path: Path) -> None:
    # On disk as in the model: no header, the base is in the name.
    with DiskMedium(tmp_path, base_of) as m:
        f = m.open(segment_name(500), 500)
        list(f.recover())
        f.append(1, b"abc")
        f.close()
    assert (tmp_path / segment_name(500)).stat().st_size == HEADER_SIZE + 3


def test_a_stale_catalog_generation_is_read_for_its_header_only_and_not_synced(
    tmp_path: Path,
) -> None:
    # A stale older generation (a compaction whose old file's delete never
    # happened) is only checked for its log id, then deleted: reading it to
    # its end would sync it (recover() syncs a non-strict file it read
    # whole), a sync of a file about to go. A partial
    # newer generation (a crash while one was written) must still be found
    # partial, which takes reading it to its end.
    clock = Clock(1)
    with DiskMedium(tmp_path, base_of) as m, _store(m, clock, segment_size=64) as s:
        for t in range(1, 4):
            s.append({**CPU, "host": "b"}, t, float(t))
        latest = s.latest(CPU)
    first = (tmp_path / catalog_name(0)).read_bytes()
    # Generation 0 again, whole, as generation 5; generation 9 begun with
    # its header only. 0 is now stale, 5 current, 9 partial.
    (tmp_path / catalog_name(5)).write_bytes(first)
    header_size = HEADER_SIZE + int.from_bytes(first[4:8], "little")
    (tmp_path / catalog_name(9)).write_bytes(first[:header_size])
    ops = Recording()
    with DiskMedium(tmp_path, base_of, ops=ops) as m, _store(m, clock, segment_size=64) as s:
        assert s.latest(CPU) == latest
        assert m.names().count(catalog_name(5)) == 1
        assert [n for n in m.names() if n.startswith("series.")] == [catalog_name(5)]
    stale = str(tmp_path / catalog_name(0))
    assert ("fsync", stale) not in ops.calls
    assert ("unlink", stale) in ops.calls
    assert ("unlink", str(tmp_path / catalog_name(9))) in ops.calls


def test_unknown_names_still_ignored(tmp_path: Path) -> None:
    # A compacted segment's name is listed (and opened) like a segment's;
    # anything merely like one is not, and is kept, as every unknown file.
    for name in ("wal/5.col", "wal/x.col.tmp", "wal/00000000000000000000.col.tmp"):
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / name).write_bytes(b"not ours")
    with DiskMedium(tmp_path, base_of) as m:
        assert m.names() == []
        m.open(compacted_name(0)).close()
        assert m.names() == [compacted_name(0)]
        for name in ("wal/5.col", "wal/x.col.tmp"):
            with pytest.raises(
                ValueError, match=re.escape(f"{name!r} is not a name the log writes")
            ):
                m.open(name)
    assert base_of(compacted_name(7)) == 0  # offsets in a `.col` are its own


def test_a_compacted_segment_on_disk_is_recovered_strict_and_unsynced(tmp_path: Path) -> None:
    # docs/adr/0039: recovery syncs a non-strict file it read whole. A whole
    # `.col` is read strict, as a closed segment is: no drive flush per start.
    clock = Clock(1)
    with DiskMedium(tmp_path, base_of) as m:
        with _store(m, clock, segment_size=64) as s:
            for t in range(1, 6):
                s.append(CPU, t, float(t))
        log = LogWriter(m, segment_size=64)
        list(log.recover()[1])
        log.finish_recovery()
        before = list(log.replay(0))
        while (start := log.compactable()) is not None:
            with contextlib.closing(m.open(segment_name(start), start)) as seg_file:
                records = list(seg_file.recover(strict=True))
            built = compacted.build(log.log_id, start, records)
            log.begin_compaction(start)
            log.write_compaction(built.records)
            end = next(seg.end for seg in log.segments() if seg.start == start)
            log.append(SegmentCompacted(start, end, *log.seal_compaction()))
            log.retire_segment(start)
        # A partial `.col` beside the newest closed `.seg`, written by hand
        # (that one is never compacted; it stands for a crash mid-write), for
        # recovery to delete. Read for its header only, so not synced either
        # (as a stale catalog generation, docs/adr/0030).
        partial = log.segments()[2].start
        with contextlib.closing(m.open(segment_name(partial), partial)) as seg_file:
            records = list(seg_file.recover(strict=True))
        log_id = log.log_id
        log.close()
        f = m.open(compacted_name(partial))
        list(f.recover())
        for rtype, payload in compacted.build(log_id, partial, records).records[:3]:
            f.append(rtype, payload)
        f.close()
    ops = Recording()
    with DiskMedium(tmp_path, base_of, ops=ops) as m:
        # The full read, which reads every `.col` (a local start reads none
        # older than the hot tail, so syncs none either).
        log = LogWriter(m, segment_size=64, new_reader=locked_reader(full_read=True))
        events = list(log.recover()[1])
        log.finish_recovery()
        assert [r for r in events if not isinstance(r.event, SegmentCompacted)] == before
        assert [seg.compacted for seg in log.segments()] == [True, True, False, False]
        assert compacted_name(partial) not in m.names()
        log.close()
    assert not [c for c in ops.calls if c[0] == "fsync" and c[1].endswith(".col")]
    # Nor a closed `.seg`, read whole and strict too.
    assert not [c for c in ops.calls if c[0] == "fsync" and c[1].endswith(segment_name(partial))]


# --- read-only: verify's medium, beside ingest -------------------------------------------


def _written_log(root: Path) -> None:
    with DiskMedium(root, base_of) as medium:
        store = _store(medium, Clock(), segment_size=256)
        for t in range(1, 20):
            store.append(CPU, t, 0.5)
        store.close()


def test_a_read_only_medium_takes_no_lock_and_syncs_nothing(tmp_path: Path) -> None:
    _written_log(tmp_path)
    with DiskMedium(tmp_path, base_of):  # a writer holds the directory
        ops = Recording()
        with DiskMedium(tmp_path, base_of, ops=ops, read_only=True) as medium:
            names = medium.names()
            for name in names:
                medium.open(name, base_of(name)).close()
                assert medium.size(name) == os.path.getsize(tmp_path / name)
    assert names
    assert [c for c, _ in ops.calls] == ["open"] * (len(names) + 1 + len(names))


def test_a_read_only_medium_refuses_delete_and_creates_nothing(tmp_path: Path) -> None:
    _written_log(tmp_path)
    before = _tree(tmp_path)
    with DiskMedium(tmp_path, base_of, read_only=True) as medium:
        with pytest.raises(PermissionError, match="read-only"):
            medium.delete(AUDIT)
        with pytest.raises(FileNotFoundError):
            medium.open(catalog_name(10**6))
        with pytest.raises(FileNotFoundError):
            medium.open(segment_name(10**9), 10**9)
    assert _tree(tmp_path) == before


def test_a_read_only_medium_does_not_create_wal(tmp_path: Path) -> None:
    with DiskMedium(tmp_path, base_of, read_only=True) as medium:
        assert medium.names() == []
        with pytest.raises(FileNotFoundError):
            medium.open(segment_name(0))
    assert os.listdir(tmp_path) == []


def test_a_read_only_medium_of_a_missing_directory_is_refused(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        DiskMedium(tmp_path / "nowhere", base_of, read_only=True)
    assert os.listdir(tmp_path) == []
