"""A threshold's spelling across restart, compaction and retention: a time-lapse.

A check's identity is its name and a hash of its definition (ADR 0026), and a
definition holds the threshold as a number, never as the text a file spells
it with: `70`, `70.0` and `7e1` are one check. If the spelling reached the
identity, a restart with the file reformatted would be a config change: a
`ConfigApplied`, the check new, its open alert fired again. Here one check
runs for four simulated days of minute samples, the series above the
threshold for one hour a day; each day, in the middle of that hour, the
process restarts with the threshold spelled the next way. Retention (a TTL
of a day) deletes the segment that held the first `ConfigApplied`, and every
closed segment is compacted. No start writes a `ConfigApplied`, and each
day's alert fires once and resolves once.

Last, a threshold no float holds (2**53 + 1) is refused before anything is
opened: the medium stays byte for byte as it was.
"""

import json
from pathlib import Path

import pytest

from gregoreo.facts.domain import ConfigApplied
from gregoreo.facts.domain.checks import Alert, AlertTransition, Check, Notification
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import load_config
from tests.medium_tools import files, segments
from tests.stores import compact_inline, copied, log_of, memory_events, open_test_configured_store
from tests.test_retention import Clock

pytestmark = pytest.mark.timelapse

CPU = {"__name__": "cpu", "host": "a"}
MINUTE, HOUR, DAY = 60_000, 3_600_000, 86_400_000
EPOCH = 1_700_000_000_000
# The spelling of each day's restart, in the middle of its firing hour.
SPELLINGS = ["70", "70.0", "7e1", "70", "70.0"]


class Sent:
    """A receiver that keeps what it was sent."""

    def __init__(self) -> None:
        self.sent: list[Notification] = []

    def notify(self, notification: Notification) -> tuple[()]:
        self.sent.append(notification)
        return ()


def _configure(directory: Path, threshold: str) -> None:
    """The shard's files: a TTL of a day, small segments, one check whose
    threshold is written exactly as `threshold`."""
    (directory / "checks").mkdir(parents=True, exist_ok=True)
    (directory / "shard.json").write_text(json.dumps({"retention": "1d", "segment_size": 8192}))
    check = json.dumps({"type": "threshold", "name": "cpu_high", "matcher": CPU, "threshold": 0})
    (directory / "checks" / "cpu.json").write_text(
        check.replace('"threshold": 0', f'"threshold": {threshold}')
    )


def _value(t: int) -> float:
    """Above 70 from 05:00 to 06:00 of each day, below it otherwise."""
    return 80.0 if 5 * HOUR <= (t - EPOCH) % DAY < 6 * HOUR else 50.0


def test_a_threshold_respelled_at_every_restart_is_one_check_over_days(tmp_path: Path) -> None:
    medium, sent, clock = MemoryMedium(), Sent(), Clock(EPOCH)
    identities: list[str] = []

    def opened(threshold: str) -> TimeSeriesStore:
        _configure(tmp_path, threshold)
        config = load_config(tmp_path)
        [check] = config.checks
        assert isinstance(check, Check)
        identities.append(check.identity)
        return open_test_configured_store(medium, config, sent, clock)

    def written_since(lsn: int) -> list[object]:
        return [r.event for r in memory_events(copied(medium)) if r.lsn >= lsn]

    store = opened(SPELLINGS[0])
    t = EPOCH
    for day, spelling in enumerate(SPELLINGS[1:]):
        restart = EPOCH + day * DAY + 5 * HOUR + 30 * MINUTE
        while t < restart:
            clock.now = t
            store.append(CPU, t, _value(t))
            while (start := store.compactable()) is not None:
                compact_inline(store, start)
            t += MINUTE
        # A restart in the middle of the firing hour, with nothing owed.
        store.roll_and_retain()
        assert store.owed == ()
        end = log_of(store).segments()[-1].end
        store.close()
        medium = medium.crash()
        store = opened(spelling)
        assert not [e for e in written_since(end) if isinstance(e, ConfigApplied)]
    store.close()

    assert len(set(identities)) == 1
    # Each day's alert fired once, at 05:00, and resolved once, at 06:00,
    # never fired again by a restart; the last restart came at 05:30 of the
    # fourth day, its alert still open.
    FIRING, OK = Alert.State.FIRING, Alert.State.OK
    assert [n.to_state for n in sent.sent if isinstance(n, AlertTransition)] == [
        FIRING,
        OK,
        FIRING,
        OK,
        FIRING,
        OK,
        FIRING,
    ]
    # Retention and compaction both ran: the first segment, which held the
    # first ConfigApplied, is gone, and closed segments are `.col`s.
    names = segments(medium)
    assert min(int(n.removeprefix("wal/")[:-4]) for n in names) > 0  # its start, either form
    assert any(n.endswith(".col") for n in names)

    # A threshold no float holds is refused before anything is opened.
    before = files(medium)
    with pytest.raises(ValueError, match="is not exact as a float"):
        opened(str(2**53 + 1))
    assert files(medium) == before
