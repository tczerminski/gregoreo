"""Following audit.log from a process that never writes it (docs/adr/0031).

`query` and `gregoreo explain` read the audit while `ingest` appends to it.
The follower is the one reader they share: each `poll` returns the entries of
the whole writes that arrived since the last, and nothing of one that is
still arriving.

Why whole writes: a write is the unit the audit is atomic in (audit_log.py).
Its records may reach the file one at a time, and a crash can leave the
first ones without the last, which recovery cuts. Entries read from a write
that is cut later would be entries the audit never held, so the follower
hands out a write only once its last record is there, and reads the write
again from its first record while it isn't.

Why no lock and no recovery: it opens the medium read-only (DiskMedium,
read_only=True), as `gregoreo verify` does, so it runs beside the writer
that holds the directory, and no byte changes through it. The tail may be
torn at any poll, a write in flight; that is the normal case, not damage
(WriteAheadLog.recover(cut=False) leaves it where it is). Damage is a
valid record after an invalid one, and is `problem`, not an exception: a
dashboard must go on showing what it already showed, with the reason beside it.

Options for following the file:

- Read it from the start at every poll and diff against what was returned:
  simple, and decodes every entry of the file again each time, O(file) in
  CPU and memory, an audit that is never deleted and only grows.
- Follow by offset (this): the position is the LSN of the first record of
  the next write the follower hasn't returned, always at a write boundary.
  Records before it are checked (the file is recovered as a whole each poll,
  which is how damage anywhere is seen) but not decoded or kept. What it
  still costs is the read and checksum of the file, because a RecordFile has
  no way to start reading at an offset without having recovered first;
  starting there is a change to the medium, left until it is measured to matter.
- inotify and kqueue to know when to poll: not portable (the target runs on
  macOS and Linux), and a poll that finds nothing new is cheap enough.
"""

from gregoreo.domain.audit import AuditEntry
from gregoreo.infrastructure.audit_log import AUDIT, AuditScanner, decode_audit_header
from gregoreo.infrastructure.medium import Medium
from gregoreo.infrastructure.wal import HEADER_SIZE, WalCorrupted


class AuditFollower:
    """Entries of `audit.log`, as its writer appends them, read-only.

    `medium` must open without writing (DiskMedium(..., read_only=True)): the
    follower asks for the file by name at each poll and closes it again, so a
    file that is replaced is seen as it is now.
    """

    def __init__(self, medium: Medium) -> None:
        self._medium = medium
        self._scanner = AuditScanner()
        self._log_id: bytes | None = None
        # LSN of the first record of the next write to return; only meaningful
        # once the header has been seen (it is the header's end, then).
        self._offset = 0
        self._problem: str | None = None
        self.last_offsets: list[int] = []
        """For the entries the last `poll` returned, the LSN of the first record
        of the write each is in (the same for every entry of one write)."""

    @property
    def lsn(self) -> int:
        """The last whole write's last SOURCE_LSN returned so far, -1 before any."""
        return self._scanner.last

    @property
    def problem(self) -> str | None:
        """Why following stopped (damage, another log, a shrink), else None.

        Sticky: what was returned before stays valid, and nothing after the
        damage is trusted. The reader's remedy is a restart on a repaired file.
        """
        return self._problem

    def poll(self) -> list[AuditEntry]:
        """The entries of the whole writes appended since the last poll, in file order."""
        self.last_offsets = []
        if self._problem is not None:
            return []
        try:
            file = self._medium.open(AUDIT)
        except FileNotFoundError:
            # Not there yet is the writer's first start still to come; gone
            # after it was read is a file somebody deleted (gregoreo never does).
            if self._log_id is not None:
                self._problem = "audit.log is gone"
            return []
        entries: list[AuditEntry] = []
        offsets: list[int] = []
        valid_end = 0
        try:
            write_start = self._offset
            for lsn, rtype, payload in file.recover(cut=False):
                valid_end = lsn + HEADER_SIZE + len(payload)
                if lsn == 0:  # the header, every poll: a replaced file is found at once
                    self._check_header(rtype, payload, valid_end)
                    continue
                if lsn < self._offset:
                    continue
                if self._scanner.unfinished_at is None:
                    write_start = lsn
                done = self._scanner.feed(lsn, rtype, payload)
                if done:
                    entries += done
                    offsets += [write_start] * len(done)
                    self._offset = valid_end
            if self._log_id is not None and valid_end < self._offset:
                self._problem = "audit.log is shorter than what was already read"
        except WalCorrupted as error:
            self._problem = str(error)
        finally:
            file.close()
        # A write still arriving is read again from its first record next time.
        self._scanner.forget_unfinished()
        self.last_offsets = offsets
        return entries

    def _check_header(self, rtype: int, payload: bytes, end: int) -> None:
        log_id = decode_audit_header(rtype, payload)
        if self._log_id is None:
            self._log_id = log_id
            self._offset = end
        elif log_id != self._log_id:
            raise WalCorrupted("audit.log belongs to another log than the one followed")
