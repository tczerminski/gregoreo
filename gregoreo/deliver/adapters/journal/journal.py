"""`Journal`: the `NotificationSink` port as a local file, one compact JSON line per
notification (gregoreo/deliver/docs/journal.md, docs/adr/0065).

It is output and nothing else. No start asks it where to go on: that is what the audit
says is owed (docs/adr/0083). So whatever the file holds is kept and appended to, also what
this writer did not write, and a deleted journal changes nothing of what is told next. Each
line carries the audit position it came from, as evidence for whoever reads the file.

Why fsync per line: once a line is reported, `ingest` has its notification as delivered and
nobody tells it again, so the line must be on the disk before. Options were a sync per
portion (100 times cheaper in a storm, but one that fails leaves open which of 100 lines are
there, so the failure could not name its notification) or none (the page cache decides).
One sync per notification is the cost, paid per alert transition,
which is rare next to samples.

Why the torn-line seal: `deliver` killed mid-write leaves a last line
without "\\n". Appending after it would glue the next line onto the torn
one, and both would be lost to a reader. So a torn tail is sealed with
"\\n" at open. The notification of a torn line was never reported, so it is told
again, on a line of its own. Options were truncating
the torn line (a rewrite of bytes already written: the journal is
append-only) or leaving it (the glued line). The seal is not synced on its
own: the next line's sync covers it, and a crash before that leaves the
tail torn again, sealed at the next open.
"""

import json
import os
from collections.abc import Sequence
from contextlib import suppress
from enum import Enum
from pathlib import Path
from types import MappingProxyType

from gregoreo.deliver.domain.audit_position import AuditPosition
from gregoreo.deliver.domain.lifecycle import step
from gregoreo.facts.domain.audit import TransitionEntry
from gregoreo.facts.domain.delivery import Receipt
from gregoreo.facts.domain.owed import AuditedNotification
from gregoreo.facts.domain.status_json import number


class Journal:
    """A `NotificationSink` appending to the file at `path`, created if missing."""

    # The tail's machine, inside the class whose state it is (ADR 0066).
    class Tail(Enum):
        EMPTY = "empty"
        COMPLETE = "complete"
        TORN = "torn"
        UNSYNCED = "unsynced"

    class Event(Enum):
        SEALED = "sealed"
        APPENDED = "appended"
        SYNCED = "synced"

    TRANSITIONS = MappingProxyType(
        {
            (Tail.TORN, Event.SEALED): Tail.COMPLETE,
            (Tail.EMPTY, Event.APPENDED): Tail.UNSYNCED,
            (Tail.COMPLETE, Event.APPENDED): Tail.UNSYNCED,
            (Tail.UNSYNCED, Event.SYNCED): Tail.COMPLETE,
        }
    )

    def __init__(self, path: Path) -> None:
        # Append mode: every write goes to the end, whatever was read. Not a
        # `with`: the file stays open until `close`.
        self._file = open(path, "a+b")  # noqa: SIM115 (open until close, not a with)
        # The file's name and not its path, which may be longer than a receipt's field. A
        # name can be bytes that are no text; a receipt refused for them after the line was
        # written would have the notification told again at each start.
        name = os.fsencode(path.name).decode(errors="replace")
        self._receipt = Receipt("journal", "journal", name)
        if self._file.seek(0, os.SEEK_END) == 0:
            self._tail = Journal.Tail.EMPTY
            return
        self._file.seek(-1, os.SEEK_END)
        if self._file.read(1) == b"\n":
            self._tail = Journal.Tail.COMPLETE
            return
        self._tail = Journal.Tail.TORN
        self._file.write(b"\n")
        self._file.flush()
        self._tail = step(Journal.TRANSITIONS, self._tail, Journal.Event.SEALED)

    @property
    def tail(self) -> Journal.Tail:
        return self._tail

    def notify(
        self, notification: AuditedNotification, position: AuditPosition
    ) -> Sequence[Receipt]:
        """Append `notification`'s line and sync it. The one receipt says that this file has it.

        A write, flush or sync that fails leaves the tail UNSYNCED, so every
        later `notify` is refused until a reopen: the line may be anywhere
        between nothing and whole in the file, and only a new open, which
        reads the real tail, can tell.
        """
        # UNSYNCED is taken before any byte is written, and after `step` has
        # refused an illegal append (which writes nothing). Why before, not
        # once the write returned: a write that fails partway leaves half a
        # line, and a tail still COMPLETE would let the next line be glued
        # onto it in this process. Options were taking it after the write
        # (that glue) or reading the file's end again after a failure (a
        # second reading of the tail, which the reopen already is). No new
        # edge: the half line is a torn tail, which the next open seals.
        self._tail = step(Journal.TRANSITIONS, self._tail, Journal.Event.APPENDED)
        offset, index = position
        line: dict[str, object] = {
            "notification": (
                "alert_transition" if isinstance(notification, TransitionEntry) else "check_removed"
            ),
            "audit_offset": offset,
            "audit_index": index,
            "lsn": notification.lsn,
            "check": notification.check,
            "version": notification.version,
        }
        if isinstance(notification, TransitionEntry):
            series, value = None, None
            if notification.sample is not None:
                series = dict(notification.sample.labels.pairs)
                value = number(notification.sample.value)
            elif notification.drop is not None:
                series = dict(notification.drop.series.pairs)
            line |= {
                "group": dict(notification.group.pairs),
                "from": notification.from_state.value,
                "to": notification.to_state.value,
                "timestamp": notification.timestamp,
                "cause": notification.cause.value,
                "series": series,
                "value": value,
            }
        # Wire data: compact, and labels in their own characters.
        encoded = json.dumps(line, separators=(",", ":"), ensure_ascii=False) + "\n"
        self._file.write(encoded.encode("utf-8"))
        self._file.flush()
        os.fsync(self._file.fileno())
        self._tail = step(Journal.TRANSITIONS, self._tail, Journal.Event.SYNCED)
        return (self._receipt,)

    def close(self) -> None:
        # After a write or flush that failed (a full disk), its bytes are still in the file
        # object, which tries them once more here and raises again. That error would take the
        # place of the first, and of the exit code 70. It closes the file all the same.
        # Nothing that counts can be lost: a line counts once `notify` returned, and then it
        # is synced and the file object holds nothing.
        with suppress(OSError):
            self._file.close()
