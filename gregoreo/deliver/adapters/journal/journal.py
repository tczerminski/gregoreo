"""`Journal`: the `NotificationSink` port as a local file, one compact JSON line per
notification (gregoreo/deliver/docs/journal.md, docs/adr/0065).

Each line carries the audit position it came from, so the journal is also
where `deliver` resumes: its last complete line's position. It is the
adapter's output, not a second source of truth: deleted, it loses nothing,
and the next start journals again all that the audit still owes.

Why fsync per line: the line is what `deliver` resumes from, so a line that
is lost after it was reported written would be a notification never handed
on. Options were a sync per poll (one per batch: cheaper, and a crash loses
a batch the next start does not journal again only if its lines were not
there, which is exactly what it cannot tell) or none (the page cache
decides). One sync per notification is the cost, paid per alert transition,
which is rare next to samples. What would change it: a sink that reports
`Delivered` through the ingest port, which would make the WAL, not this
file, the record.

Why a line is a notification exactly when its bytes parse as a JSON object:
"\\n" terminates a line, it does not commit one. A `deliver` killed between
an object's closing brace and its "\\n" has written the whole notification,
and the bytes after the seal are those of a whole line, so no reader could
tell the two apart; counting it on one open and not on the next would make
the first open and a reopen disagree. Options were "\\n" as the commit
marker (then a sealed whole object is indistinguishable from a whole line,
and the rule cannot be kept) or this.

Why the torn-line seal: `deliver` killed mid-write leaves a last line
without "\\n". Appending after it would glue the next line onto the torn
one, and both would be lost to a reader. So a torn tail is sealed with
"\\n" at open. A torn line is journaled again after the seal unless its JSON
object was already whole; then it counts, and the seal only ends it. A
fragment cut before the closing brace (or inside a character) is no JSON
object, which no reader takes for a notification. Options were truncating
the torn line (a rewrite of bytes already written: the journal is
append-only) or leaving it (the glued line). The seal is not synced on its
own: the next line's sync covers it, and a crash before that leaves the
tail torn again, sealed at the next open.
"""

import json
import os
from enum import Enum
from pathlib import Path
from types import MappingProxyType

from gregoreo.deliver.domain.audit_position import AuditPosition
from gregoreo.deliver.domain.lifecycle import step
from gregoreo.facts.domain.audit import TransitionEntry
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

    class Refused(ValueError):
        """The journal's last line is JSON but no notification line: a file this
        writer did not write. Nothing in it was changed."""

    def __init__(self, path: Path) -> None:
        def last_written(held: bytes) -> AuditPosition | None:
            """The position on the last line that is JSON, the piece after the last
            "\\n" included (a whole object missing only its newline counts, before
            the seal as after it, so every open agrees); None for no such line.

            What is no JSON is skipped, as a torn line is: a fragment cut before
            its closing brace or inside a character, the empty piece after a
            final "\\n", a number past Python's digit limit, nesting past its
            recursion limit. Decoded as UTF-8 first: `json.loads` on bytes
            guesses UTF-16 or UTF-32 from the byte pattern, and would read a line
            no UTF-8 writer wrote. A line that is JSON but no notification line
            (an object whose `audit_offset` and `audit_index` are integers in
            [0, 2**64), booleans not counted) is refused: a file this writer did
            not write, which resuming from would skip or repeat notifications at
            random. Options were skipping it too (silently resuming from an
            earlier line, or from the start) or refusing (this): an operator
            pointed `--journal` at the wrong file. The bound is unsigned 64-bit,
            as a Rust reader will hold positions.
            """
            pieces = held.split(b"\n")
            for counted in range(len(pieces), 0, -1):
                try:
                    written = json.loads(pieces[counted - 1].decode("utf-8"))
                except ValueError, RecursionError:  # UnicodeDecodeError is a ValueError
                    continue
                if isinstance(written, dict) and all(
                    type(written.get(key)) is int and 0 <= written[key] < 2**64
                    for key in ("audit_offset", "audit_index")
                ):
                    return written["audit_offset"], written["audit_index"]
                raise Journal.Refused(f"line {counted} is not a notification")
            return None

        # Append mode: every write goes to the end, whatever was read. Not a
        # `with`: the file stays open until `close`.
        self._file = open(path, "a+b")  # noqa: SIM115 (open until close, not a with)
        self._file.seek(0)
        held = self._file.read()
        # The whole file is read once, at open: the reference reads plainly
        # (ADR 0022). A reader of only its last lines would be the faster one.
        if not held:
            self._tail = Journal.Tail.EMPTY
        elif held.endswith(b"\n"):
            self._tail = Journal.Tail.COMPLETE
        else:
            self._tail = Journal.Tail.TORN
        try:
            self._last = last_written(held)
        except Journal.Refused:
            # Refused before the seal: a file this writer did not write keeps
            # every byte it had, and the descriptor is not left open.
            self._file.close()
            raise
        if self._tail is Journal.Tail.TORN:
            self._file.write(b"\n")
            self._file.flush()
            self._tail = step(Journal.TRANSITIONS, self._tail, Journal.Event.SEALED)

    @property
    def tail(self) -> Journal.Tail:
        return self._tail

    def last_position(self) -> AuditPosition | None:
        return self._last

    def notify(self, notification: AuditedNotification, position: AuditPosition) -> None:
        """Append `notification`'s line and sync it.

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
        # Only a write that returned holds the whole line: the position moves then.
        self._last = position
        self._file.flush()
        os.fsync(self._file.fileno())
        self._tail = step(Journal.TRANSITIONS, self._tail, Journal.Event.SYNCED)

    def close(self) -> None:
        self._file.close()
