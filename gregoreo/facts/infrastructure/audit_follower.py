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
that holds the directory, and no byte changes through it. It reads with
`RecordFile.follow`, which has no write state to recover. The tail may be
torn at any poll, a write in flight; that is the normal case, not damage.
Damage is a valid record after an invalid one, and is `problem`, not an
exception: a dashboard must go on showing what it already showed, with the
reason beside it.

Why damage needs the same verdict twice: a writer restart cuts an unfinished
write and appends again inside the old size, so a poll in the middle can
read an invalid record and, after it, a valid one that is not there a moment
later. Real damage stays. So the first verdict only makes the poll return
what is whole before it; the same verdict at the same place on the next poll
is `problem`. An OSError (EIO, EMFILE, EACCES) is a doubt however long it
lasts, retried each poll: it says nothing about the bytes. Options were
failing at once (a dashboard that cries wolf at every restart) or a count
of polls or a time (a rule to tune); this needs no parameter. What is not
doubted, because the writer never rewrites a write already returned:
another log id, bytes that changed where the follower has read, a file
shorter than what it returned, a file that is gone. The rule is one machine
for both followers: second_look.py.

Options for following the file:

- Read it from the start at every poll and diff against what was returned:
  simple, and reads, checksums and decodes every record of the file again
  each time, O(file) for an audit that is never deleted and only grows.
- Follow by offset (this): the position is the LSN of the first record of
  the next write the follower hasn't returned, always at a write boundary,
  and a poll follows from the last record it returned, so it costs what is
  new plus two records read again as anchors: the header, for the log id,
  and the last record returned, to prove the file still has the same bytes
  before the offset. While a torn tail stays in place (a crashed `ingest`
  not yet restarted) each poll also runs the torn-tail rule's look-ahead
  over it, a check of every byte position for a valid record, over at most
  one record's length, 64 KiB: bounded, and paid only while the tail is torn.
- inotify (and kqueue) to know when to poll: first rejected as not portable,
  before ADR 0052 made Linux the only target. It stays rejected because a
  poll that finds nothing new is cheap enough, and a poll has one path with
  no watch to lose. inotify is a later candidate, as its own change.

What this gives up: damage in bytes already returned is not seen. A
reader that checks the whole file is `gregoreo verify`; "corruption before
the tail" here means damage in the part not yet returned, which the next
poll finds when it reaches it. What the anchor still catches is the file
being replaced, shrunk or rewritten up to the offset (a restore, a hand
edit): the same bytes at the same offset or a `problem`. Options for that
check were the file's length alone (a shrink that is regrown to the same
length goes unseen), a hash of everything returned (O(file) again) or the
last record's bytes (this: O(1), and a rewrite that keeps that one record
and changes an older one is not caught, which `verify` is for).
"""

import copy

from gregoreo.facts.domain.audit import AuditEntry
from gregoreo.facts.infrastructure.audit_codec import decode_audit_header
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.audit_scanner import AuditScanner
from gregoreo.facts.infrastructure.medium import Medium
from gregoreo.facts.infrastructure.second_look import Look, Outcome, SecondLook, judge
from gregoreo.facts.infrastructure.wal import HEADER_SIZE, WALCorrupted


class _Changed(Exception):
    """The file is not what was followed: no second look needed."""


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
        # The last record returned (the header before any write): LSN, type and
        # payload. The next poll starts there and finds the same record, or the
        # file is not the one that was followed. Bytes, not a digest: at most
        # 64 KiB kept, compared by ==, and nothing to get wrong.
        self._anchor: tuple[int, int, bytes] = (0, 0, b"")
        self.look = SecondLook()
        """The second look's state (second_look.py), judged once per poll."""
        self._checkpoint = copy.copy(self._scanner)
        self.unreadable: OSError | None = None
        """The error that stopped the last `poll`, if one did. `doubt` has its text; its
        kind tells a file that is not the reader's to read from a disk that fails."""
        self.last_offsets: list[int] = []
        """For the entries the last `poll` returned, the LSN of the first record
        of the write each is in (the same for every entry of one write)."""
        self.behind = True
        """Whether whole writes may wait unread: the last `poll` stopped at its
        `max_writes`, or none has run yet. False once a poll reached the file's
        end, found no file, or stopped on a `problem`."""

    @property
    def log_id(self) -> bytes | None:
        """The id of the log this audit is of, None until its header was read."""
        return self._log_id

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
        return self.look.verdict if self.look.look is Look.STOPPED else None

    @property
    def doubt(self) -> str | None:
        """Why the last poll stopped short, while that is not believed (an
        OSError never is; damage until its second look), else None."""
        return self.look.verdict if self.look.look is Look.DOUBTING else None

    def poll(self, max_writes: int | None = None) -> list[AuditEntry]:
        """The entries of the whole writes appended since the last poll, in file order;
        at most `max_writes` (a positive count) writes of them, all with None.

        Why a bound: `query` folds what a poll returns under the lock its
        readers share, and its first poll is the whole audit, which only
        grows. Bounded, the first catch-up is a run of short folds with the
        readers served between them (`behind` says one stopped at the
        bound). A poll stops only at a write's end, where the next one goes
        on as after any whole write. Options were a bound in bytes (a write
        can't be cut, so a byte bound is a write bound rounded up) or in
        writes (this: a write is what the fold applies at once).
        """
        self.last_offsets = []
        self.unreadable = None
        self.behind = False
        if self.look.look is Look.STOPPED:
            return []
        known = self._log_id is not None
        entries: list[AuditEntry] = []
        offsets: list[int] = []
        outcome, verdict = Outcome.CLEAN, None

        # The phases: the read (its header check beside it, a sibling), then
        # its outcome judged and the scanner kept or rolled back.
        def _check_header(rtype: int, payload: bytes, end: int) -> None:
            try:
                log_id = decode_audit_header(rtype, payload)
            except WALCorrupted as error:
                raise _Changed(str(error)) from None
            if self._log_id is None:
                self._log_id = log_id
                self._offset = end
                self._anchor = (0, rtype, payload)
            elif log_id != self._log_id:
                raise _Changed("audit.log belongs to another log than the one followed")

        def _read() -> None:
            anchor_lsn, anchor_type, anchor_payload = self._anchor
            if known and self._medium.size(AUDIT) < anchor_lsn + HEADER_SIZE + len(anchor_payload):
                raise _Changed("audit.log is shorter than what was already read")
            file = self._medium.open(AUDIT)
            try:
                if known and anchor_lsn != 0:
                    # The header, again: a replaced file is another log at once.
                    first = next(file.follow(0), None)
                    if first is None:
                        raise _Changed("audit.log has no header any more")
                    _check_header(first[1], first[2], 0)
                found_anchor = False
                write_start = self._offset
                writes = 0
                for lsn, rtype, payload in file.follow(anchor_lsn if known else 0):
                    end = lsn + HEADER_SIZE + len(payload)
                    if lsn == 0:  # the header
                        _check_header(rtype, payload, end)
                    if known and lsn == anchor_lsn:
                        found_anchor = True
                        if (rtype, payload) != (anchor_type, anchor_payload):
                            raise _Changed("audit.log changed where it was already read")
                    if lsn < self._offset:
                        continue  # the header and the anchor: seen, not returned again
                    if self._scanner.unfinished_at is None:
                        write_start = lsn
                    done = self._scanner.feed(lsn, rtype, payload)
                    if done:
                        entries.extend(done)
                        offsets.extend([write_start] * len(done))
                        self._offset = end
                        self._anchor = (lsn, rtype, payload)
                        self._checkpoint = copy.copy(self._scanner)
                        writes += 1
                        if writes == max_writes:
                            self.behind = True
                            break
                if known and not found_anchor:
                    raise _Changed("audit.log is shorter than what was already read")
            finally:
                file.close()

        self._checkpoint = copy.copy(self._scanner)
        try:
            _read()
        except FileNotFoundError:
            # Not there yet is the writer's first start still to come; gone
            # after it was read is a file somebody deleted (gregoreo never does).
            if known:
                outcome, verdict = Outcome.CHANGED, "audit.log is gone"
        except _Changed as changed:
            outcome, verdict = Outcome.CHANGED, str(changed)
        except WALCorrupted as error:
            outcome, verdict = Outcome.DAMAGED, str(error)
        except OSError as error:
            outcome, verdict = Outcome.UNREADABLE, str(error)
            self.unreadable = error
        self.look = judge(self.look, outcome, self._offset, verdict)
        # A write still arriving, or one that broke off, is read again from its
        # first record next time, with the ordering state as after the last
        # whole write (the scanner may have taken in some of its entries).
        # Options were a scanner that applies a write's ordering only once the
        # whole write has passed (a change to recovery's code for a reader's
        # sake) or this copy per whole write, a few fields.
        if outcome is not Outcome.CLEAN:
            self._scanner = self._checkpoint
        self._scanner.forget_unfinished()
        self.last_offsets = offsets
        return entries
