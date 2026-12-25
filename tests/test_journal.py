"""The journal adapter: one compact JSON line per notification, synced, on a local file.

What the sink contract (tests/test_notification_sink_contract.py) cannot
say: the exact bytes of each line shape, one sync per notification, and the
torn last line a killed `deliver` leaves (sealed with "\\n" at open, so the
next line is never glued onto it, and never taken as the last position
unless its bytes are a whole JSON object), and a write that fails partway.

The expected lines are built here from each entry's own values, by
`line_of`, never from the journal's output.
"""

import errno
import json
import math
import os
from pathlib import Path

import pytest

from gregoreo.deliver.adapters.journal.journal import Journal
from gregoreo.deliver.domain.audit_position import AuditPosition
from gregoreo.deliver.domain.lifecycle import IllegalTransition
from gregoreo.facts.domain import DropReason, Labels
from gregoreo.facts.domain.audit import (
    CheckRemovedEntry,
    DecidingSample,
    DropCause,
    TransitionEntry,
)
from gregoreo.facts.domain.checks.base import Alert, Cause
from gregoreo.facts.domain.owed import AuditedNotification
from gregoreo.facts.domain.status_json import number
from tests.deliver_fakes import JOURNAL_OPEN, WriteFailure, removal, transition

VERSION = "943957419da6c4e1"
UNICODE = Labels.of({"__name__": "temp", "host": "zażółć-🔥", "rack": "東京"})


def line_of(notification: AuditedNotification, position: AuditPosition) -> str:
    """The journal line `notification` at `position` must be: the reference encoder."""
    offset, index = position
    head: dict[str, object] = {
        "notification": (
            "check_removed" if isinstance(notification, CheckRemovedEntry) else "alert_transition"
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
        head |= {
            "group": dict(notification.group.pairs),
            "from": notification.from_state.value,
            "to": notification.to_state.value,
            "timestamp": notification.timestamp,
            "cause": notification.cause.value,
            "series": series,
            "value": value,
        }
    return json.dumps(head, separators=(",", ":"), ensure_ascii=False) + "\n"


def _one_line(tmp_path: Path, notification: AuditedNotification, position: AuditPosition) -> bytes:
    path = tmp_path / "journal"
    journal = Journal(path)
    journal.notify(notification, position)
    journal.close()
    return path.read_bytes()


def test_a_sample_transition_is_one_line_with_every_key(tmp_path: Path) -> None:
    entry = TransitionEntry(
        812,
        "hot",
        VERSION,
        Labels.of({"host": "a"}),
        Alert.State.OK,
        Alert.State.FIRING,
        1_765_000_000_000,
        Cause.SAMPLE,
        DecidingSample(Labels.of({"__name__": "temp", "host": "a"}), 0.95),
        None,
    )
    raw = _one_line(tmp_path, entry, (40960, 0))
    assert raw.count(b"\n") == 1
    assert raw.endswith(b"\n")
    line = json.loads(raw)
    assert line == {
        "notification": "alert_transition",
        "audit_offset": 40960,
        "audit_index": 0,
        "lsn": 812,
        "check": "hot",
        "version": VERSION,
        "group": {"host": "a"},
        "from": "ok",
        "to": "firing",
        "timestamp": 1_765_000_000_000,
        "cause": "sample",
        "series": {"__name__": "temp", "host": "a"},
        "value": 0.95,
    }
    assert list(line) == [
        "notification",
        "audit_offset",
        "audit_index",
        "lsn",
        "check",
        "version",
        "group",
        "from",
        "to",
        "timestamp",
        "cause",
        "series",
        "value",
    ]
    assert raw.decode() == line_of(entry, (40960, 0))


def test_a_config_announcement_has_no_series_and_no_value(tmp_path: Path) -> None:
    entry = TransitionEntry(
        170, "hot", VERSION, Labels.of({}), Alert.State.OK, Alert.State.FIRING, 5_000,
        Cause.CONFIG, None, None,
    )  # fmt: skip
    raw = _one_line(tmp_path, entry, (34, 2))
    line = json.loads(raw)
    assert (line["cause"], line["series"], line["value"]) == ("config", None, None)
    assert raw.decode() == line_of(entry, (34, 2))


def test_a_dropped_series_closing_names_the_dropped_series(tmp_path: Path) -> None:
    dropped = Labels.of({"__name__": "temp", "host": "b"})
    entry = TransitionEntry(
        640, "hot", VERSION, Labels.of({"host": "b"}), Alert.State.FIRING, Alert.State.OK,
        9_000, Cause.SERIES_DROPPED, None, DropCause(DropReason.OPERATOR, "decommissioned", dropped),
    )  # fmt: skip
    raw = _one_line(tmp_path, entry, (2048, 1))
    line = json.loads(raw)
    assert line["cause"] == "series_dropped"
    assert line["series"] == {"__name__": "temp", "host": "b"}
    assert line["value"] is None
    assert raw.decode() == line_of(entry, (2048, 1))


def test_a_check_removal_is_its_own_shape(tmp_path: Path) -> None:
    entry = CheckRemovedEntry(900, "hot", VERSION)
    raw = _one_line(tmp_path, entry, (45056, 1))
    assert json.loads(raw) == {
        "notification": "check_removed",
        "audit_offset": 45056,
        "audit_index": 1,
        "lsn": 900,
        "check": "hot",
        "version": VERSION,
    }
    assert raw.decode() == line_of(entry, (45056, 1))


@pytest.mark.parametrize(("value", "spelled"), [(math.inf, "+Inf"), (-math.inf, "-Inf")])
def test_a_non_finite_value_is_written_as_prometheus_spells_it(
    tmp_path: Path, value: float, spelled: str
) -> None:
    entry = transition(7, value=value)
    raw = _one_line(tmp_path, entry, (100, 0))
    assert json.loads(raw)["value"] == spelled
    assert b"Infinity" not in raw  # JSON has no infinity: never Python's spelling
    assert raw.decode() == line_of(entry, (100, 0))


def test_labels_keep_their_unicode(tmp_path: Path) -> None:
    entry = transition(7, series=UNICODE, group=Labels.of({"rack": "東京"}))
    raw = _one_line(tmp_path, entry, (100, 0))
    assert "zażółć-🔥".encode() in raw
    assert "東京".encode() in raw
    assert b"\\u" not in raw
    assert json.loads(raw)["series"] == dict(UNICODE.pairs)
    assert raw.decode() == line_of(entry, (100, 0))


def test_each_notification_is_synced_once(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    synced: list[int] = []
    real = os.fsync

    def counting(fd: int) -> None:
        synced.append(fd)
        real(fd)

    monkeypatch.setattr(os, "fsync", counting)
    journal = Journal(tmp_path / "journal")
    for i in range(3):
        before = len(synced)
        journal.notify(transition(i), (100 + i, 0))
        assert len(synced) == before + 1
    journal.close()


def test_a_torn_last_line_is_closed_before_the_next(tmp_path: Path) -> None:
    path = tmp_path / "journal"
    whole = line_of(transition(1), (10, 0)).encode()
    torn = line_of(transition(2), (20, 0)).encode()[:17]
    path.write_bytes(whole + torn)
    journal = Journal(path)
    assert journal.tail is Journal.Tail.COMPLETE
    assert path.read_bytes() == whole + torn + b"\n"
    journal.notify(removal(3), (30, 0))
    journal.close()
    assert path.read_bytes() == whole + torn + b"\n" + line_of(removal(3), (30, 0)).encode()


def test_a_new_or_whole_journal_gets_no_extra_newline(tmp_path: Path) -> None:
    path = tmp_path / "journal"
    journal = Journal(path)
    assert journal.tail is Journal.Tail.EMPTY
    assert path.read_bytes() == b""  # created, and nothing written yet
    journal.notify(transition(1), (10, 0))
    journal.close()
    first = line_of(transition(1), (10, 0)).encode()
    assert path.read_bytes() == first
    journal = Journal(path)
    assert journal.tail is Journal.Tail.COMPLETE
    assert path.read_bytes() == first
    journal.close()
    path.write_bytes(b"")
    journal = Journal(path)
    assert journal.tail is Journal.Tail.EMPTY
    journal.close()
    assert path.read_bytes() == b""


def test_lines_are_appended_never_rewritten(tmp_path: Path) -> None:
    path = tmp_path / "journal"
    written = b""
    for opening in range(3):
        journal = Journal(path)
        for i in range(2):
            n = opening * 2 + i
            journal.notify(transition(n), (n * 100, 0))
            now = path.read_bytes()
            assert now.startswith(written)
            written = now
        journal.close()
    assert written == b"".join(line_of(transition(n), (n * 100, 0)).encode() for n in range(6))


@pytest.mark.parametrize(
    "cut",
    [1, 30, -2, "mid-character"],
    ids=["first byte", "inside", "all but the closing brace", "inside a character"],
)
def test_a_torn_last_line_is_not_the_last_position(tmp_path: Path, cut: int | str) -> None:
    path = tmp_path / "journal"
    whole = line_of(transition(1), (10, 0)).encode()
    full = line_of(transition(2, series=UNICODE), (20, 3)).encode()
    if isinstance(cut, str):
        assert cut == "mid-character"
        cut = full.index("🔥".encode()) + 2  # two of the emoji's four bytes
    torn = full[:cut]
    assert not torn.endswith(b"\n")
    path.write_bytes(whole + torn)
    journal = Journal(path)
    assert journal.last_position() == (10, 0)
    journal.close()
    # Sealed now, the torn line ends in "\n": still no line, on every later open.
    journal = Journal(path)
    assert journal.last_position() == (10, 0)
    journal.close()
    # Only a torn line: no position at all.
    path.write_bytes(torn)
    journal = Journal(path)
    assert journal.last_position() is None
    journal.close()


def test_a_whole_object_missing_only_its_newline_is_the_last_position_on_every_open(
    tmp_path: Path,
) -> None:
    # A line is a notification when its bytes parse as a JSON object; "\n"
    # ends a line, it does not commit one. Killed between the object and its
    # newline, the object is whole: it is the last position, before the seal
    # and after it.
    path = tmp_path / "journal"
    first = line_of(transition(1), (10, 0)).encode()
    second = line_of(removal(2), (20, 3)).encode()
    path.write_bytes(first + second[:-1])
    journal = Journal(path)
    assert journal.last_position() == (20, 3)
    assert journal.tail is Journal.Tail.COMPLETE
    journal.close()
    assert path.read_bytes() == first + second
    journal = Journal(path)
    assert journal.last_position() == (20, 3)
    journal.notify(transition(3), (30, 0))
    journal.close()
    journal = Journal(path)
    assert journal.last_position() == (30, 0)
    journal.close()


def test_a_write_that_fails_partway_refuses_the_next_line(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    hook = WriteFailure()
    monkeypatch.setattr(JOURNAL_OPEN, hook.open, raising=False)
    path = tmp_path / "journal"
    first = line_of(transition(1), (10, 0)).encode()
    journal = Journal(path)
    journal.notify(transition(1), (10, 0))
    hook.armed = True
    with pytest.raises(OSError, match="No space left on device") as raised:
        journal.notify(removal(2), (20, 0))
    assert raised.value.errno == errno.ENOSPC
    # The tail took UNSYNCED before the write: the line may be anywhere
    # between nothing and whole, so nothing goes after it in this process.
    assert journal.tail is Journal.Tail.UNSYNCED
    half = hook.written
    assert half
    assert not half.endswith(b"\n")
    held = path.read_bytes()
    assert held == first + half
    with pytest.raises(IllegalTransition):
        journal.notify(transition(3), (30, 0))
    assert (journal.tail, path.read_bytes()) == (Journal.Tail.UNSYNCED, held)
    journal.close()
    # Reopened: the half line is sealed, and it is no position.
    journal = Journal(path)
    assert journal.tail is Journal.Tail.COMPLETE
    assert journal.last_position() == (10, 0)
    journal.notify(removal(2), (20, 0))
    journal.close()
    raw = path.read_bytes()
    assert raw == first + half + b"\n" + line_of(removal(2), (20, 0)).encode()
    assert json.loads(raw.split(b"\n")[-2]) == json.loads(line_of(removal(2), (20, 0)))
    journal = Journal(path)
    assert journal.last_position() == (20, 0)
    journal.close()


# What the journal's reader takes from a file it did not write: the last line
# that is JSON must be a notification line, or the open is refused.

MAX_POSITION = 2**64
"""Audit positions are unsigned 64-bit, as the Rust reader will hold them: one
at or past this is no position this writer wrote."""


def reference_last_position(raw: bytes) -> tuple[int, int] | None:
    """The reference reader: what `Journal(path)` must say about `raw`.

    A piece between two "\\n" that is not JSON in UTF-8 (a torn line, a
    character cut in two, a number past Python's digit limit, nesting past
    its recursion limit) is skipped, as a torn line is. The last piece that
    is JSON is the last line: a notification line (an object whose
    `audit_offset` and `audit_index` are integers, booleans not counted, in
    [0, 2**64)) gives the position; anything else is refused with
    `Journal.Refused("line N is not a notification")`, N counted from 1. No
    JSON piece at all: None.
    """
    pieces = raw.split(b"\n")
    for counted in range(len(pieces), 0, -1):
        try:
            value = json.loads(pieces[counted - 1].decode("utf-8"))
        except ValueError, RecursionError:  # UnicodeDecodeError is a ValueError
            continue
        if isinstance(value, dict) and all(
            type(value.get(key)) is int and 0 <= value[key] < MAX_POSITION
            for key in ("audit_offset", "audit_index")
        ):
            return value["audit_offset"], value["audit_index"]
        raise Journal.Refused(f"line {counted} is not a notification")
    return None


VALID = b'{"audit_offset":10,"audit_index":0}\n'
HOSTILE = [
    b"123\n",
    b"{}\n",
    b"null\n",
    b"[1]\n",
    b'"text"\n',
    b"NaN\n",
    b'{"audit_offset":"x","audit_index":0}\n',
    b'{"audit_offset":10}\n',
    b'{"audit_offset":-1,"audit_index":0}\n',
    b'{"audit_offset":10,"audit_index":-3}\n',
    b'{"audit_offset":true,"audit_index":0}\n',
    b'{"audit_offset":10,"audit_index":false}\n',
    b'{"audit_offset":10.0,"audit_index":0}\n',
    b'{"audit_offset":1e3,"audit_index":0}\n',
    b'{"audit_offset":18446744073709551616,"audit_index":0}\n',
    b'{"audit_offset":' + b"9" * 5000 + b',"audit_index":0}\n',
    b'{"audit_offset":null,"audit_index":0}\n',
    b'{"audit_offset":[10],"audit_index":0}\n',
    b"\xff\xfe\xfd\n",
    b'{"audit_offset":1,"audit_index":0,"check":"\xc3"}\n',
    '{"audit_offset":1,"audit_index":0}'.encode("utf-16-le") + b"\n",
    b"[" * 100_000 + b"\n",
    b"{" + b"\n",
]


@pytest.mark.parametrize("hostile", HOSTILE, ids=range(len(HOSTILE)))
@pytest.mark.parametrize("before", [b"", VALID], ids=["alone", "after a valid line"])
def test_a_journal_line_not_written_by_this_writer_is_refused_or_skipped(
    tmp_path: Path, before: bytes, hostile: bytes
) -> None:
    """The open gives the reference's position, or refuses with its exact
    reason, and a refused open changes no byte (it seals no torn tail
    either)."""
    path = tmp_path / "journal"
    for raw in (before + hostile, before + hostile[:-1]):  # whole, and its newline missing
        path.write_bytes(raw)
        try:
            expected, refusal = reference_last_position(raw), None
        except Journal.Refused as error:
            expected, refusal = None, str(error)
        if refusal is not None:
            with pytest.raises(Journal.Refused) as refused:
                Journal(path)
            assert str(refused.value) == refusal
            assert path.read_bytes() == raw
            continue
        journal = Journal(path)
        assert journal.last_position() == expected
        journal.close()


def test_the_refusal_names_the_last_json_line(tmp_path: Path) -> None:
    path = tmp_path / "journal"
    raw = VALID + b"{}\n" + b'{"audit_off\n'  # a torn line after the bad one
    path.write_bytes(raw)
    with pytest.raises(Journal.Refused, match=r"^line 2 is not a notification$"):
        Journal(path)
    assert path.read_bytes() == raw
    assert issubclass(Journal.Refused, ValueError)


def test_a_utf16_object_is_no_line(tmp_path: Path) -> None:
    # json.loads on bytes guesses UTF-16 and UTF-32 from the byte pattern;
    # the journal is UTF-8 only, so these bytes are no JSON and no position.
    path = tmp_path / "journal"
    path.write_bytes(VALID + '{"audit_offset":99,"audit_index":0}'.encode("utf-16-le") + b"\n")
    journal = Journal(path)
    assert journal.last_position() == (10, 0)
    journal.close()


def test_the_largest_position_is_a_position(tmp_path: Path) -> None:
    path = tmp_path / "journal"
    path.write_bytes(b'{"audit_offset":18446744073709551615,"audit_index":0}\n')
    journal = Journal(path)
    assert journal.last_position() == (MAX_POSITION - 1, 0)
    journal.close()


def test_a_refused_open_closes_its_file(tmp_path: Path) -> None:
    from tests.test_deliver_main import open_files

    path = tmp_path / "journal"
    path.write_bytes(b"{}\n")
    with pytest.raises(Journal.Refused) as refused:
        Journal(path)
    # `refused` keeps the traceback, and with it __init__'s frame, its `self`
    # and that object's file: only an explicit close lets the fd go here.
    assert refused.value.__traceback__ is not None
    assert open_files(path) == []
