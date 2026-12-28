"""Weeks of a shard whose checks come, change, go and come back, all of one week the same.

The log rolls every few hours, is compacted, and forgets what is older than a day, so a
definition is often older than the log, and so is what a removal cites. In each week a receiver
is down for a day, a check is quarantined, a series goes silent until the TTL drops it, and
another is dropped by the operator. `ingest` starts again twice a day at least.

A plain model says what is in force, which alerts are open and what is owed: a check fires for a
host while the host's last value is over its threshold. At each start the log, the audit, a
`query` that has followed since the first day and one that starts now, `explain` and `verify`
are held to it. As the weeks are the same, what stays bounded has the same size at the same
hour of each.

What was there before: one change of one check over two weeks, with no alert
(tests/test_checks_timelapse.py); a backlog that outlives its segments
(tests/test_owed_timelapse.py); the drop of a series and the sizes over a week, with a check
that only comes (tests/test_compaction_store.py).
"""

import json
import random
from collections import Counter
from contextlib import ExitStack
from itertools import pairwise
from pathlib import Path
from typing import override

import pytest

from gregoreo.facts.domain import Sample
from gregoreo.facts.domain.audit import (
    CheckQuarantinedEntry,
    CheckRemovedEntry,
    OperatorDropEntry,
    TTLDropEntry,
)
from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.checks.definition import CheckDefined
from gregoreo.facts.domain.checks.series_state import SeriesState
from gregoreo.facts.domain.delivery import NotificationName
from gregoreo.facts.infrastructure import snapshot_codec
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from gregoreo.query.application.live_shard import LiveShard
from gregoreo.verify import verify_log
from tests.definitions_kept import Kept
from tests.explain_store import Switch
from tests.owed_tools import handed_on, in_audit, in_store, view_of
from tests.readers import answer_of, caught_up, explained, page_of, query_of
from tests.restart_tools import snapshot_now
from tests.stores import compact_inline, open_disk_store
from tests.test_retention import Clock

MINUTE = 60_000
HOUR = 60 * MINUTE
DAY = 24 * HOUR
START = 1_796_990_400_000
HOSTS = ["a", "b", "c", "d"]
POISON = 0.99
KINDS = ("live", "quarantined", "removed")

# What is owed: the check, its threshold, the host (None: the check is closed) and the state.
type Owes = tuple[str, float, str | None, str]


class Fragile(Check):
    """Raises on one value."""

    @override
    def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
        if sample.value == POISON:
            raise ZeroDivisionError("bug in fragile")
        return super().evaluate(current, sample)


def check_of(name: str, threshold: float) -> Check:
    kind = Fragile if name == "fragile" else Check
    return kind(name, {"__name__": "temp"}, threshold, independent_by=["host"])


class Life:
    """The shard, and the model of it."""

    def __init__(self, data: Path, capsys: pytest.CaptureFixture[str], step: int) -> None:
        self.data, self._capsys, self._step = data, capsys, step
        self.clock = Clock(START)
        self.receiver = Switch(up=True)
        self.checks = {"hot": 0.9, "kept": 0.9}
        self.values: dict[str, float] = {}
        self.silent: set[str] = set()
        self.quarantined: set[str] = set()
        self.known = dict.fromkeys(self.checks, 1)  # how often each check was defined
        self.rules: dict[str, float] = {}  # of each identity there ever was
        self.open: set[tuple[str, str]] = set()
        self.owed: list[Owes] = []
        self.removals = 0
        self.beyond = 0  # removals seen that cite what the log has forgotten
        self.forgotten = 0  # starts with a definition in force older than the log
        # At (day of the week, hour), week by week.
        self.sizes: dict[tuple[int, int], list[tuple[int, int, int]]] = {}
        self.audit_sizes: list[int] = []
        self._remember()
        self.store = self._opened()

    def _remember(self) -> None:
        for name, threshold in self.checks.items():
            self.rules[check_of(name, threshold).identity] = threshold

    def _opened(self) -> TimeSeriesStore:
        return open_disk_store(
            self.data,
            [check_of(*one) for one in self.checks.items()],
            self.receiver,
            self.clock,
            segment_size=60 * 1024 // self._step,  # some hours of samples
            retention=Retention(DAY),
        )

    # What happens, to the model first.

    def _decide(self, told: Owes) -> None:
        name, threshold, host, _ = told
        if host is None:
            self.owed = [one for one in self.owed if one[:2] != (name, threshold)]
        self.owed.append(told)

    def _see(self, name: str, host: str) -> None:
        """The check holds the host's last value to its threshold."""
        if name in self.quarantined:
            return
        over = self.values.get(host, 0.0) > self.checks[name]
        if over is not ((name, host) in self.open):
            (self.open.add if over else self.open.discard)((name, host))
            self._decide((name, self.checks[name], host, "firing" if over else "ok"))

    def _close(self, name: str, threshold: float) -> None:
        self.quarantined.discard(name)
        self.open = {one for one in self.open if one[0] != name}
        self._decide((name, threshold, None, "ok"))

    def _handed_on(self) -> None:
        if self.receiver.up:
            self.owed.clear()

    def configure(self, **checks: float) -> None:
        """`ingest` starts again with these checks. Between its two runs all is held to the
        model."""
        owed = in_store(self.store)
        self.store.close()
        self._stage(owed)
        before, self.checks = self.checks, dict(checks)
        for name in sorted(before.keys() - checks.keys()):
            self._close(name, before[name])
            self.removals += 1
        for name in sorted(checks):
            if before.get(name) != checks[name]:
                self.known[name] = self.known.get(name, 0) + 1
                if name in before:
                    self._close(name, before[name])
                for host in HOSTS:
                    if host in self.values:
                        self._see(name, host)
        self._remember()
        self.store = self._opened()
        self._handed_on()

    def restart(self) -> None:
        self.configure(**self.checks)

    def samples(self, values: dict[str, float]) -> None:
        for host, value in values.items():
            if host in self.silent:
                continue
            self.values[host] = value
            for name in self.checks:
                if name == "fragile" and value == POISON:
                    self.quarantined.add(name)
                self._see(name, host)
        self.store.append_batch(
            [
                ({"__name__": "temp", "host": host}, self.clock.now, value)
                for host, value in values.items()
                if host not in self.silent
            ]
        )
        self.store.roll_and_retain()
        while compact_inline(self.store) is not None:
            pass
        self._handed_on()

    def dropped(self, host: str) -> None:
        """The series is gone, and with it its alerts."""
        del self.values[host]
        for name in self.checks:
            self._see(name, host)

    def drop(self, host: str) -> None:
        self.dropped(host)
        assert len(self.store.drop_series({"host": host}, "decommissioned")) == 1
        self._handed_on()

    # What is held to the model.

    def _stage(self, owed: list[NotificationName]) -> None:
        """While no `ingest` runs; `owed` is what the one before owed as it stopped."""
        with DiskMedium(self.data, base_of) as medium:
            kept = Kept.of(medium)
        with DiskMedium(self.data, base_of, read_only=True) as medium:
            report = verify_log(medium)
            names = in_audit(medium)
            assert owed == names
            assert handed_on(medium) == names
            assert view_of(medium).owed() == len(names)
        live = {name: check_of(*one).identity for one in self.checks.items() for name in one[:1]}
        for held in (kept.in_force, kept.in_force_by_audit):
            assert {name: one.event.identity for name, one in held.items()} == live
        floor = kept.heads[0]
        self.forgotten += any(one.lsn < floor for one in kept.in_force.values())
        gone = [
            f"{entry.event.identity} defined at LSN {entry.lsn}: the definition it replaced at "
            f"LSN {cited} is beyond retention"
            if isinstance(entry.event, CheckDefined)
            else f"{entry.event.identity} removed at LSN {entry.lsn}: its definition at LSN "
            f"{cited} is beyond retention"
            for entry in kept.facts
            for cited in entry.context
            if cited < floor
        ]
        assert list(report.beyond_retention) == gone
        self.beyond += len(gone)
        thresholds = [
            (name.check, self.rules[f"{name.check}@{name.version}"], name.group) for name in names
        ]
        assert Counter(
            (check, threshold, None if group is None else dict(group.pairs)["host"])
            for check, threshold, group in thresholds
        ) == Counter(one[:3] for one in self.owed)

    def said_by(self, live: LiveShard) -> None:
        """What `live`, which has followed since the first day, says is what a reader that
        starts now says, what `explain` says, and what the model does."""
        shard = answer_of(caught_up(live), "/api/shard")
        assert shard["checks"] == {
            "live": sorted(self.checks.keys() - self.quarantined),
            "quarantined": sorted(self.quarantined),
            "removed": sorted(self.known.keys() - self.checks.keys()),
        }
        alerts = {(one["check"], one["group"]["host"]) for one in shard["open_alerts"]}
        assert alerts == self.open
        paths = [
            "/api/shard",
            *(f"{at}/checks/{name}" for at in ("", "/api") for name in self.known),
        ]
        with query_of(self.data) as fresh:
            caught_up(fresh)
            # A reader knows the newest sample once it has drawn a chart, so both are asked
            # twice.
            for reader in (live, fresh):
                for path in paths:
                    page_of(reader, path)
            for path in paths:
                assert page_of(caught_up(live), path) == page_of(caught_up(fresh), path), path
        for name in self.known:
            answer = answer_of(live, f"/api/checks/{name}")
            identity = check_of(name, self.checks[name]).identity if name in self.checks else None
            assert answer["live_identity"] == identity
            rules = {
                its["identity"]: its["definition"]["threshold"] for its in answer["definitions"]
            }
            assert len(rules) == len(answer["definitions"])
            assert rules == {
                one: rule for one, rule in self.rules.items() if one.startswith(f"{name}@")
            }
            assert json.loads(explained(self._capsys, self.data, name, "--json")) == answer

    def measure(self, week: int, at: tuple[int, int]) -> None:
        """The bytes of a snapshot written now, of the segments, and of what is neither a
        segment nor the audit."""
        snapshot = sum(map(len, snapshot_codec.encode(snapshot_now(self.store))))
        sizes = {
            str(path.relative_to(self.data)): path.stat().st_size
            for path in self.data.rglob("*")
            if path.is_file()
        }
        wal = sum(size for name, size in sizes.items() if name.startswith("wal/"))
        rest = sum(sizes.values()) - wal - sizes[AUDIT]
        assert len(self.sizes.setdefault(at, [])) == week
        self.sizes[at].append((snapshot, wal, rest))


def _level(day: int, hour: int, host: str) -> float:
    """Every three hours another, the same in each week."""
    return random.Random(f"{day}-{hour // 3}-{host}").choice([0.1, 0.6, 0.85, 0.95])


def _lapse(tmp_path: Path, capsys: pytest.CaptureFixture[str], weeks: int, step: int) -> Life:
    life = Life(tmp_path / "data", capsys, step)
    usual = {"hot": 0.9, "kept": 0.9}
    with ExitStack() as stack:
        stack.callback(lambda: life.store.close())
        live = stack.enter_context(query_of(life.data))
        for week in range(weeks):
            for day in range(7):
                for hour in range(24):
                    for minute in range(0, 60, step):
                        now = START + (((week * 7 + day) * 24 + hour) * 60 + minute) * MINUTE
                        life.clock.now = now
                        if minute == 0:
                            _happens(life, usual, day, hour)
                        values = {host: _level(day, hour, host) for host in HOSTS}
                        if (day, hour) == (2, 0):
                            values["d"] = 0.95  # its last: it is open until it is dropped
                        if (day, hour, minute) == (5, 6, 0):
                            values["a"] = POISON
                        life.samples(values)
                    if hour % 12 == 11:
                        life.said_by(live)
                        life.measure(week, (day, hour))
            life.audit_sizes.append((life.data / AUDIT).stat().st_size)
    return life


def _happens(life: Life, usual: dict[str, float], day: int, hour: int) -> None:
    match day, hour:
        case 0, 0:
            life.configure(**usual, mem=0.5)
        case 1, 0:
            life.configure(kept=0.9, hot=0.8, mem=0.5)
        case 1, 12:
            life.receiver.up = False
            life.restart()
        case 2, 0:  # with what nobody was told of it
            life.configure(kept=0.9, hot=0.8)
        case 2, 1:
            life.silent.add("d")
        case 3, 11:  # silent for more than a day, and the log has rolled since
            life.dropped("d")
        case 3, 12:
            life.restart()
            life.receiver.up = True
        case 4, 0:
            life.configure(**usual, fragile=0.7)
        case 5, 12:
            life.drop("c")
        case 6, 0:
            life.silent.discard("d")
            life.configure(**usual)
        case _, (0 | 12):
            life.restart()
        case _:
            pass


def _held(life: Life, weeks: int) -> None:
    """It met what it is for, and what stays bounded does."""
    with DiskMedium(life.data, base_of) as medium:
        audit = Kept.of(medium).audit
    kinds = Counter(type(entry) for entry in audit)
    assert kinds[TTLDropEntry] == kinds[OperatorDropEntry] == weeks
    assert kinds[CheckQuarantinedEntry] == weeks
    assert life.removals == 2 * weeks
    assert kinds[CheckRemovedEntry] == 4 * weeks  # and the two versions of `hot`
    assert life.known == {"hot": 2 * weeks + 1, "kept": 1, "mem": weeks, "fragile": weeks}
    assert life.beyond
    assert life.forgotten >= 10 * weeks


def test_a_week_of_checks_that_come_change_go_and_come_back(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    life = _lapse(tmp_path, capsys, weeks=1, step=60)
    _held(life, 1)


@pytest.mark.timelapse
def test_four_weeks_of_checks_that_come_change_go_and_come_back(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    life = _lapse(tmp_path, capsys, weeks=4, step=10)
    _held(life, 4)
    # By the end of the first week each check has come and gone once. From then on nothing that
    # a start reads whole grows: not a byte in a snapshot, nor in what is no segment.
    for at, (_, *later) in life.sizes.items():
        assert len({(snapshot, rest) for snapshot, _, rest in later}) == 1, (at, later)
        # The segments from the third week on: the first began with an empty log, so in the
        # second they end at other samples. They are packed, and a few bytes longer or shorter.
        [_, third, fourth] = [wal for _, wal, _ in later]
        assert abs(third - fourth) < third / 100, (at, later)
    # The audit is never deleted, so it grows, by the same each week.
    weeks = [after - before for before, after in pairwise(life.audit_sizes)]
    assert len(set(weeks)) == 1, weeks
    print(f"a week adds {weeks[0]} B to the audit, and nothing to the rest: {life.sizes}")
