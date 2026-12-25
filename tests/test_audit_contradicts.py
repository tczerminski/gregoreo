"""An audit whose bytes decode and whose facts contradict each other is damaged.

`Owed` refuses a decision older than the last one, and one that is owed already. The order of
the audit rules both out before anything is folded: an entry's LSN never goes down, and at one
LSN no two decisions have one name. So `deliver` hears of such an audit from its follower, as
of any damage, and exits with 65 and the audit's name.
"""

import itertools
import threading
from pathlib import Path

import pytest

from gregoreo.__main__ import main
from gregoreo.facts.domain.audit import AuditEntry
from gregoreo.facts.domain.checks.base import Cause
from gregoreo.facts.domain.owed import Owed, audited
from gregoreo.facts.infrastructure.audit_codec import write_records
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.audit_scanner import AuditScanner
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.facts.infrastructure.wal import WALCorrupted
from tests.answering_port import AnsweringPort, Said, ack
from tests.audit_entries import config, firing, phase, removed
from tests.deliver_runs import NEWS, arguments, assert_journaled, config_in, written
from tests.port_client import socket_directory


@pytest.mark.parametrize("again", [-1, -2], ids=["a decision twice", "an older one after it"])
def test_deliver_blames_the_audit_and_exits_65(
    again: int, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    config, data, journal = config_in(tmp_path), tmp_path / "data", tmp_path / "journal.jsonl"
    data.mkdir()
    fired, resolved = written(config, data)
    with DiskMedium(data) as medium:
        file = medium.open(AUDIT)
        # The bytes that the store wrote for a decision, once more.
        file.append(RecordType.AUDIT, [payload for _, _, payload in file.recover()][again])
        file.close()
    # The follower looks twice before it believes damage.
    waits = iter(range(10))
    monkeypatch.setattr(threading.Event, "wait", lambda *_: next(waits) < 0)
    with (
        socket_directory() as directory,
        AnsweringPort(directory / "port", Said(NEWS, ack(2))) as peer,
    ):
        monkeypatch.setattr("gregoreo.deliver.compose.connect", peer.connect)
        given = arguments(data, journal, directory / "port")
        assert main(given, on_signal=lambda *_: None) == 65
    err = capsys.readouterr().err
    assert err.startswith(f"data directory {data}: audit.log can't be followed: ")
    assert err.count("\n") == 1
    assert_journaled(journal, config, fired, resolved)  # all before it was told


def test_what_the_order_of_the_audit_allows_contradicts_nothing() -> None:
    entries: list[AuditEntry] = []
    for n in (1, 2):
        entries += [config(n), removed(n), phase(n), firing(n), firing(n, cause=Cause.CONFIG)]
    accepted = 0
    for some in itertools.product(entries, repeat=4):
        [payload] = write_records(some)
        try:
            read = AuditScanner().feed(100, RecordType.AUDIT, payload)
        except WALCorrupted:
            continue
        accepted += 1
        owed = Owed[AuditEntry]()
        for entry in read:
            audited(owed, entry, lambda told: told)  # a ValueError for a contradiction
        assert len(owed) > 0
    assert accepted > 0
