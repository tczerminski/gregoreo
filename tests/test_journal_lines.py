"""Every notification there can be is one line of the journal that reads back as it was.

A line is read here as any reader of it would: as JSON in UTF-8, ended by a "\n". What it must
say is taken from the notification itself, key by key.
"""

import json
import struct

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from gregoreo.deliver.adapters.journal.journal import Journal
from gregoreo.deliver.domain.audit_position import AuditPosition
from gregoreo.facts.domain import Labels
from gregoreo.facts.domain.audit import CheckRemovedEntry
from gregoreo.facts.domain.checks.base import Alert, Cause
from gregoreo.facts.domain.owed import AuditedNotification
from tests.test_lifecycle import KINDS, notifications

POSITIONS = st.tuples(st.integers(0, 2**64 - 1), st.integers(0, 2**16))


@settings(deadline=None)
@given(st.lists(st.tuples(notifications(KINDS[:-1]), POSITIONS), min_size=1, max_size=4))
def test_a_line_reads_back_as_the_notification(
    tmp_path_factory: pytest.TempPathFactory, told: list[tuple[AuditedNotification, AuditPosition]]
) -> None:
    path = tmp_path_factory.mktemp("journal") / "journal"
    journal = Journal(path)
    for notification, position in told:
        journal.notify(notification, position)
    journal.close()
    *lines, rest = path.read_bytes().split(b"\n")
    assert (len(lines), rest) == (len(told), b"")
    for line, (notification, position) in zip(lines, told, strict=True):
        read = json.loads(line.decode())
        assert (read["audit_offset"], read["audit_index"]) == position
        assert (read["lsn"], read["check"], read["version"]) == (
            notification.lsn,
            notification.check,
            notification.version,
        )
        if isinstance(notification, CheckRemovedEntry):
            assert read["notification"] == "check_removed"
            assert len(read) == 6
            continue
        assert read["notification"] == "alert_transition"
        assert Labels.of(read["group"]) == notification.group
        assert Alert.State(read["from"]) is notification.from_state
        assert Alert.State(read["to"]) is notification.to_state
        assert read["timestamp"] == notification.timestamp
        assert Cause(read["cause"]) is notification.cause
        if notification.sample is not None:
            assert Labels.of(read["series"]) == notification.sample.labels
            value = float(read["value"])  # "+Inf" and "-Inf" too, as Prometheus spells them
            assert struct.pack("<d", value) == struct.pack("<d", notification.sample.value)
        else:
            drop = notification.drop
            assert read["series"] == (None if drop is None else dict(drop.series.pairs))
            assert read["value"] is None
