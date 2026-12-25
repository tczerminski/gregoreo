"""Disk media that skip one sync, for tests/lazyfs/driver.py, whose docstring says why these."""

import os
from typing import override

from gregoreo.facts.infrastructure.disk_medium import FileOps
from gregoreo.facts.infrastructure.segments import SEGMENT_SUFFIX


class SkipSegmentFsync(FileOps):
    """Syncs a segment only when the next one is created: batches are acknowledged unsynced.

    The bug of a log that syncs on rotation instead of on every append.
    Options were never syncing a segment (the first try: a cut then loses
    a closed segment's snapshot, and recovery refuses the whole log with
    WALCorrupted before the acknowledgement rule is asked) or this: every
    closed segment is complete, so recovery succeeds (a newest segment
    whose snapshot didn't survive is deleted, as after a cut mid-roll) and
    the acknowledged batches of the active one are gone: the rule finds
    them missing, or, when the audit or the catalog (both synced) holds an
    entry of one of them, recovery refuses first, as the log lacks it.

    A `.col` is left alone. Its `.seg` is deleted once it is sealed, so a cut
    after an unsynced seal leaves neither, and recovery refuses the empty `.col`
    of a closed segment, before the rule is asked.

    By fd: `fsync` gets no path, so the fds `open` returned for segments are
    remembered (and forgotten on `close`, as the number is reused).
    """

    def __init__(self) -> None:
        self._segments: set[int] = set()

    @override
    def open(self, path: str | os.PathLike[str], flags: int, mode: int = 0o644) -> int:
        if os.path.basename(os.path.dirname(os.fspath(path))) != "wal":
            return super().open(path, flags, mode)
        # The rotation: the segments before are synced now, and before the
        # new file exists. After, a cut between the create and the sync
        # would leave an empty newest segment behind an incomplete one:
        # WALCorrupted, not the rule.
        for older in self._segments:
            super().fsync(older)
        fd = super().open(path, flags, mode)
        if os.fspath(path).endswith(SEGMENT_SUFFIX):
            self._segments.add(fd)
        return fd

    @override
    def close(self, fd: int) -> None:
        self._segments.discard(fd)
        super().close(fd)

    @override
    def fsync(self, fd: int) -> None:
        if fd not in self._segments:
            super().fsync(fd)


MUTANTS: dict[str, type[FileOps]] = {"skip-segment-fsync": SkipSegmentFsync}


class SkipTruncateSync(FileOps):
    """Skips the sync that follows a truncate: a cut tail is cut in the cache only.

    By fd, as SkipSegmentFsync: a truncate marks its fd, and the next sync
    of that fd is skipped. Every other sync (each append's) is made.
    """

    def __init__(self) -> None:
        self._truncated: set[int] = set()

    @override
    def truncate(self, fd: int, size: int) -> None:
        super().truncate(fd, size)
        self._truncated.add(fd)

    @override
    def fsync(self, fd: int) -> None:
        if fd in self._truncated:
            self._truncated.discard(fd)
            return
        super().fsync(fd)


SHRINK_MUTANTS: dict[str, type[FileOps]] = {"skip-truncate-sync": SkipTruncateSync}
