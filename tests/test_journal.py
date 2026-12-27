"""The journal adapter: one compact JSON line per notification, synced, on a local file.

What the sink contract (tests/test_notification_sink_contract.py) cannot
say: the exact bytes of each line shape, one sync per notification, and the
torn last line a killed `deliver` leaves (sealed with "\\n" at open, so the
next line is never glued onto it), and a write that fails partway. The file is read only to
see whether its last line is ended: nothing resumes from what it says, so whatever it holds
is left as it is and appended to.

The expected lines are built here from each entry's own values, by
`line_of`, never from the journal's output.
"""

import errno
import json
import math
import os
import re
from contextlib import closing
from pathlib import Path

import pytest

from gregoreo.deliver.adapters.journal.journal import Journal
from gregoreo.deliver.domain.audit_position import AuditPosition
from gregoreo.deliver.domain.lifecycle import IllegalTransition
from gregoreo.facts.domain import DropReason, Labels, Receipt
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

ROOT = Path(__file__).resolve().parent.parent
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


def test_a_definition_s_announcement_has_no_series_and_no_value(tmp_path: Path) -> None:
    entry = TransitionEntry(
        170, "hot", VERSION, Labels.of({}), Alert.State.OK, Alert.State.FIRING, 5_000,
        Cause.CHECK_DEFINED, None, None,
    )  # fmt: skip
    raw = _one_line(tmp_path, entry, (34, 2))
    line = json.loads(raw)
    assert (line["cause"], line["series"], line["value"]) == ("check_defined", None, None)
    assert raw.decode() == line_of(entry, (34, 2))


@pytest.mark.parametrize("doc", ["deliver/docs/journal.md", "facts/docs/checks.md"])
def test_the_docs_name_each_cause_that_a_line_may_have(doc: str) -> None:
    text = (ROOT / "gregoreo" / doc).read_text(encoding="utf-8")
    [named] = re.findall(r"`cause`:\s(.*?)\.\s", text, flags=re.DOTALL)
    assert set(re.findall(r"`(\w+)`", named)) == {"sample", "check_defined", "series_dropped"}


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
    entry = CheckRemovedEntry(900, "hot", VERSION, 1_900)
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
    # Reopened: the half line is sealed.
    journal = Journal(path)
    assert journal.tail is Journal.Tail.COMPLETE
    journal.notify(removal(2), (20, 0))
    journal.close()
    raw = path.read_bytes()
    assert raw == first + half + b"\n" + line_of(removal(2), (20, 0)).encode()
    assert json.loads(raw.split(b"\n")[-2]) == json.loads(line_of(removal(2), (20, 0)))


HOSTILE = [
    b"123\n",
    b"{}\n",
    b'{"audit_offset":"x","audit_index":0}\n',
    b'{"audit_offset":10,"audit_index":0}',
    b'{"audit_offset":18446744073709551616,"audit_index":0}\n',
    b"\xff\xfe\xfd\n",
    b"\xc3",
    b"[" * 100_000,
    b"\n\n",
    b"\r",
]
"""What no journal holds: other JSON, no JSON, no text."""


@pytest.mark.parametrize("held", HOSTILE, ids=range(len(HOSTILE)))
def test_whatever_the_file_holds_is_kept_and_appended_to(tmp_path: Path, held: bytes) -> None:
    path = tmp_path / "journal"
    path.write_bytes(held)
    journal = Journal(path)
    assert journal.tail is Journal.Tail.COMPLETE
    journal.notify(removal(2), (20, 0))
    journal.close()
    ended = held if held.endswith(b"\n") else held + b"\n"
    assert path.read_bytes() == ended + line_of(removal(2), (20, 0)).encode()


@pytest.mark.parametrize("name", ["journal.jsonl", "ż" * 127, "j" * 255])
def test_the_receipt_says_that_the_journal_has_it(tmp_path: Path, name: str) -> None:
    # The file's name and not its path, which may be longer than a receipt's field.
    journal = Journal(tmp_path / name)
    given = [journal.notify(transition(1), (10, 0)), journal.notify(removal(2), (20, 0))]
    journal.close()
    assert [list(receipts) for receipts in given] == [[Receipt("journal", "journal", name)]] * 2


def test_a_file_name_that_is_no_text_still_gives_a_receipt(tmp_path: Path) -> None:
    # Any bytes but "/" and NUL name a file on Linux, and a receipt is UTF-8. One refused
    # after the line was written would tell the same notification at each start.
    path = tmp_path / os.fsdecode(b"journal-\xff")
    with closing(Journal(path)) as journal:
        [receipt] = journal.notify(transition(1), (10, 0))
    assert path.read_bytes() == line_of(transition(1), (10, 0)).encode()
    # What is no text is seen in it: without a trace it would be the name of another file.
    assert receipt.target.encode().startswith(b"journal-")
    assert receipt.target != "journal-"
