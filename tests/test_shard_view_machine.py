"""The explorer equals the store, live and after a restart, at every step of a
random history on a real disk store.

The store (`ingest`'s, in this process) takes samples that fire and resolve
alerts in groups, config changes that add, remove, re-add and re-version
checks, drops, a check that raises on a NaN (a quarantine), a receiver that
goes down and comes back (a delivery problem), scraping leader changes, and a
check added with `subscribe` (a test tool, in no config). Beside it, `query`'s
`LiveShard` follows audit.log read-only, a bounded chunk per tick, and its
audit reads can fail once or twice (an OSError at the next read, or after a
count of reads that succeed).

After every step:

- **Model**: a fresh fold of audit.log (a `query` started now) says what the
  store's own state says: every check named, live, quarantined or removed as
  the config and the store's open problems make it; the open alerts are the
  FIRING alerts of the checks the store runs; a subscribed check, whose
  deliveries the audit holds and whose decisions it does not, is removed.
- **Owed**: the view counts what `Owed` makes of the same audit, and that is what the
  store owes, a subscribed check's alerts apart; each episode with a decision owed is
  among the check's episodes with a decision owed, and no other. The oldest one owed is the
  first of `Owed`'s, with the opening of the episode that holds its decision.
- **Problems**: the shard answer's problem rows are the store's `/status`
  rows, minus `impact` and `remedy` (what only the store's live queue state
  says, and the audit does not hold).
- **Live equals restart** while the live reader has no problem and its last
  poll read cleanly; otherwise **live is a prefix of restart**: every answer
  of the live view is what a fold of the audit up to the live position
  gives, never a state the audit didn't pass through.
- **An OSError is a doubt, never a problem** (the second-look machine,
  gregoreo/facts/infrastructure/second_look.py): a failed audit read, once or any
  number of polls in a row, at the same place or past one, leaves
  `audit_problem` null and names the error as `audit_doubt` while it lasts;
  the next clean poll clears it and catches up. Only damage is believed on
  the second look, and this machine injects none.
"""

import errno
import math
import shutil
import sys
import tempfile
from collections import Counter
from collections.abc import Callable, Iterable, Mapping
from pathlib import Path
from typing import Any, override

import pytest
from hypothesis import HealthCheck, event, settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, precondition

from gregoreo.facts.domain import Delivered, Recorded
from gregoreo.facts.domain.audit import ScrapingLeaderEntry, TransitionEntry
from gregoreo.facts.domain.checks import Alert, Check
from gregoreo.facts.domain.delivery import NotificationName
from gregoreo.facts.domain.owed import Owed, audited
from gregoreo.facts.domain.scraping import ScrapersConfig
from gregoreo.facts.infrastructure.audit_follower import AuditFollower
from gregoreo.facts.infrastructure.disk_medium import DiskMedium, FileOps
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.query import open_explorer
from gregoreo.query.application.evidence import shard
from gregoreo.query.application.explorer import Explorer
from gregoreo.query.application.live_shard import LiveShard
from gregoreo.query.application.series_cache import SeriesCache
from gregoreo.query.domain.shard_view import ShardView
from gregoreo.query.infrastructure.series_follower import LogFollower
from tests.audit_entries import decided_in, owed_episodes
from tests.drawn_types import initialize, rule
from tests.explain_store import TEMP, WALL, NanBuggy, Switch, hot, warm
from tests.hypothesis_profiles import examples
from tests.port_serving import gateway_status
from tests.restart_tools import snapshot_now
from tests.stores import open_disk_store
from tests.test_shard_view import everything

FAULT = str(OSError(errno.EIO, "Input/output error"))
"""What a failed read says: the audit follower's doubt while it lasts."""

HOSTS = "ab"
# Biased values: each threshold's both sides (warm 0.5, hot 0.9, hot@0.5),
# NaN (no sample for a threshold, a raise for NanBuggy: the quarantine), and
# the infinities, which a finite threshold still compares.
VALUES = [0.1, 0.6, 0.95, 2.0, math.nan, math.inf, -math.inf]

# The configs a restart of `ingest` may run. Each a function: checks are
# stateful, one set per store. Names are what the model reads: "hot" lives
# in most, is removed by "none" and re-added after it, and changes version
# in "hot@0.5" (the same name, another definition); "warm" comes and goes;
# "nanny" raises on a NaN.
CONFIGS: dict[str, Callable[[], list[Check]]] = {
    "hot": lambda: [hot()],
    "hot+warm": lambda: [hot(), warm()],
    "none": list,
    "hot@0.5": lambda: [hot(0.5)],
    "nanny+hot": lambda: [NanBuggy(), hot()],
}
# Drawn twice as often: the quarantine is the rare path (a NaN must meet
# the one config that raises on it), and the one the frozen-alert rules hang on.
CONFIG_DRAWS = [*sorted(CONFIGS), "nanny+hot"]
PROBE = "probe"
# How many preads `a_read_fails_after` lets succeed at most: a poll reads the
# header and the anchor again (a header and a payload each), then two per
# record, so 15 reaches past a few whole writes; 0 fails where it stood.
PREADS_PASSED = 15


def _probe() -> Check:
    return Check(PROBE, TEMP, 0.9, independent_by=["host"])


class FailingReads(FileOps):
    """A reader's FileOps whose next `fail` preads raise EIO; or, with `after`
    set, the one pread after `after` that succeed. `fired` says whether one
    raised since it was last cleared."""

    def __init__(self) -> None:
        self.fail = 0
        self.after: int | None = None
        self.fired = False

    @override
    def pread(self, fd: int, n: int, offset: int) -> bytes:
        if self.after == 0:
            self.after = None
            self.fail = 1
        elif self.after is not None:
            self.after -= 1
        if self.fail:
            self.fail -= 1
            self.fired = True
            raise OSError(errno.EIO, "Input/output error")
        return super().pread(fd, n, offset)


class DeliveredNames:
    """A plain projection: the check of every delivery the store recorded. The
    store's own events, so the model needs no guess about which subscribed
    alert went out (the receiver may be down). Kept across the store's
    restarts (a set: the hot tail replayed again adds nothing)."""

    def __init__(self) -> None:
        self.names: set[str] = set()

    def apply(self, entry: Recorded) -> None:
        if isinstance(entry.event, Delivered):
            self.names.update(d.name.check for d in entry.event.deliveries)


def _name(identity: str) -> str:
    return identity.rpartition("@")[0]


def _without_impact(row: Mapping[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in row.items() if k not in ("impact", "remedy")}


class ShardMachine(RuleBasedStateMachine):
    @initialize(chunk=st.sampled_from([1, 2, 1000]), config=st.sampled_from(CONFIG_DRAWS))
    def start(self, chunk: int, config: str) -> None:
        self.root = Path(tempfile.mkdtemp(prefix="shard-machine-"))
        self.data = self.root / "data"
        self.t = 0
        self.receiver = Switch(up=True)
        self.delivered = DeliveredNames()
        self.config = config
        self.ever: set[str] = set()
        self.checks: list[Any] = []
        self.subscribed = False
        # Episodes the model expects per (check name, group): an alert that
        # was not open after one step and is after the next opened one. A new
        # version of an open alert's check keeps it open: no new episode.
        self.was_open: set[Any] = set()
        self.opened: Counter[Any] = Counter()
        self.closed: Counter[Any] = Counter()  # (name, group, closed_by)
        self._open()
        self.chunk = chunk
        self._open_live()

    @override
    def teardown(self) -> None:
        if getattr(self, "root", None) is None:
            return
        try:
            store: TimeSeriesStore | None = getattr(self, "store", None)
            if store is not None:  # opened: the first step may fail before it is
                store.close()
            self._close_live()
        finally:
            shutil.rmtree(self.root)

    # The two sides.

    def _open(self) -> None:
        self.checks = CONFIGS[self.config]()
        self.ever |= {check.name for check in self.checks}
        self.store: TimeSeriesStore = open_disk_store(
            self.data,
            [*self.checks, self.delivered],
            self.receiver,
            lambda: WALL + self.t,
            scrapers=ScrapersConfig(failover_timeout_ms=10),
        )
        self.subscribed = False
        self._track("start")

    def _open_live(self) -> None:
        """A `query` started now: its own read-only media, the audit's reads failable."""
        self.reads = FailingReads()
        self.audit_medium = DiskMedium(self.data, base_of, read_only=True, ops=self.reads)
        self.series_medium = DiskMedium(self.data, base_of, read_only=True)
        cache = SeriesCache(LogFollower(self.series_medium))
        cache.poll()
        explorer = Explorer(AuditFollower(self.audit_medium))
        self.live: LiveShard = LiveShard(explorer, cache, writes_per_poll=self.chunk)
        # The model of the reader: failed polls in a row since the last clean
        # one (a doubt while there are any).
        self.failed_polls = 0
        self._follow()

    def _close_live(self) -> None:
        self.audit_medium.close()
        self.series_medium.close()

    def _follow(self) -> None:
        """Ticks until the live reader caught up: what its poller does after a write."""
        for _ in range(10_000):
            if not self.live.tick():
                break
        else:
            raise AssertionError("the live reader never caught up")
        self.failed_polls = 0
        self._track()

    def _firing(self) -> set[Any]:
        # Open alerts: what the store decided last per alert (OpenAlerts: its
        # own record of the decisions it kept), for the identities it runs, a
        # quarantined one's included (frozen where it raised). Not the checks'
        # alerts(): a check that raised while it warmed up is FIRING inside
        # and announced nothing, so no fact says it fired.
        running = {check.identity for check in self.checks}
        return {
            (_name(identity), group)
            for identity, group, _, state in snapshot_now(self.store).open_alerts.decided
            if identity in running and state is not Alert.State.OK
        }

    def _track(self, cause: str | None = None) -> None:
        """Count the alerts that opened and closed since the last look, a closing
        by what the step did (`cause`: "sample", "drop", "start"; None for
        a step that closes nothing). Called after every store call, so an
        alert opened and closed within one rule is counted."""
        firing = self._firing()
        self.opened.update(firing - self.was_open)
        running = {check.name for check in self.checks}
        for name, group in self.was_open - firing:
            # A start closes the alerts of the identities it leaves out: a name that
            # still runs got another definition, one that does not was removed.
            by = ("defined" if name in running else "removed") if cause == "start" else cause
            self.closed[name, group, by] += 1
        self.was_open = firing

    # The store's steps; each followed by the live reader.

    def _batch(self, samples: Iterable[tuple[dict[str, str], float]]) -> None:
        self.t += 1
        self.store.append_batch([(labels, self.t, value) for labels, value in samples])
        self._track("sample")

    @rule(
        hosts=st.lists(st.sampled_from(HOSTS), min_size=1, max_size=2, unique=True),
        values=st.lists(st.sampled_from(VALUES), min_size=2, max_size=2),
    )
    def append(self, hosts: list[str], values: list[float]) -> None:
        self._batch([({**TEMP, "host": h}, v) for h, v in zip(hosts, values, strict=False)])
        self._follow()

    @precondition(lambda self: any(check.name == "nanny" for check in self.checks))
    @rule(host=st.sampled_from(HOSTS), before=st.sampled_from([0.1, 0.95]))
    def nanny_raises(self, host: str, before: float) -> None:
        # The rare path the frozen alerts hang on, made common: a value (an
        # alert that may be open), then the NaN that quarantines its check.
        self._batch([({**TEMP, "host": host}, before)])
        self._batch([({**TEMP, "host": host}, math.nan)])
        self._follow()

    @rule(host=st.sampled_from(HOSTS))
    def drop(self, host: str) -> None:
        self.store.drop_series({**TEMP, "host": host}, "machine")
        self._track("drop")
        self._follow()

    @rule(config=st.sampled_from(CONFIG_DRAWS))
    def restart_ingest(self, config: str) -> None:
        # `ingest` restarted with a config: a ConfigApplied when its checks
        # differ, removals of the identities it leaves out.
        self.store.close()
        self.config = config
        self._open()
        self._follow()

    @precondition(lambda self: any(check.name == "hot" for check in self.checks))
    @rule(host=st.sampled_from(HOSTS))
    def hot_changes_version_while_firing(self, host: str) -> None:
        # Another rare path made common: an alert open while its check gets a
        # new definition, which continues the episode (one alert, two versions).
        self._batch([({**TEMP, "host": host}, 0.95)])
        self.store.close()
        self.config = "hot" if self.config == "hot@0.5" else "hot@0.5"
        self._open()
        self._follow()

    @rule(up=st.booleans())
    def receiver_up_or_down(self, *, up: bool) -> None:
        self.receiver.up = up
        self.store.roll_and_retain()
        self._follow()

    @rule(replica=st.sampled_from("xy"))
    def scraper_sample(self, replica: str) -> None:
        # Past the failover timeout: a sample of the other replica takes over.
        self.t += 20
        labels = {"__name__": "up", "gregoreo_cluster": "eu", "__replica__": replica}
        self.store.append_batch([(labels, self.t, 1.0)])
        self._follow()

    @precondition(lambda self: not self.subscribed)
    @rule()
    def subscribe_probe(self) -> None:
        self.store.subscribe(_probe())
        self.subscribed = True
        self._follow()

    # The reader's steps.

    @rule()
    def a_read_fails(self) -> None:
        """One tick whose audit read fails at its first pread."""
        self.reads.fail = 1
        self.live.tick()
        self.reads.fail = 0
        self.failed_polls += 1
        event(f"failed polls in a row: {min(self.failed_polls, 3)}")

    @rule(
        host=st.sampled_from(HOSTS),
        passed=st.integers(min_value=6, max_value=11)
        | st.integers(min_value=0, max_value=PREADS_PASSED),
        doubt_first=st.booleans(),
    )
    def a_read_fails_after(self, host: str, passed: int, *, doubt_first: bool) -> None:
        """New writes, then one tick whose audit read fails after `passed` preads
        that succeed: past one or more whole writes, or at the place it
        stopped before. Either way a doubt, however many polls fail in a row:
        an OSError is never believed, at a new place or at the same one.

        The rare path this rule is for, a failure past an earlier one's
        place, is made common: `doubt_first` fails a tick where the reader
        stands before the writes, and `passed` is drawn half the time from
        6 to 11, past the first new write and short of the last of the
        four (the header and the anchor take four preads, a record two)."""
        if doubt_first:
            self.a_read_fails()
        # A value over every threshold, then one under: transitions whenever a
        # check runs, so there are writes to move past.
        self._batch([({**TEMP, "host": host}, 0.95)])
        self._batch([({**TEMP, "host": host}, 0.1)])
        before = self.live.position
        self.reads.fired, self.reads.after = False, passed
        self.live.tick()
        fired, moved = self.reads.fired, self.live.position != before
        self.reads.fired, self.reads.after = False, None
        if not fired:
            # The tick read cleanly (to the end, or to its bound): caught up as
            # after any clean tick.
            event("a read fails after: not reached")
            self._follow()
            return
        where = "moved" if moved else "same place"
        event(f"a read fails after: {where}, {'past a doubt' if self.failed_polls else 'first'}")
        self.failed_polls += 1

    @rule()
    def a_clean_tick(self) -> None:
        self._follow()

    @rule()
    def restart_query(self) -> None:
        self._close_live()
        self._open_live()

    # The invariants.

    @invariant()
    def the_explorer_equals_the_store(self) -> None:
        with open_explorer(self.data) as restart:
            restart.refresh()
            view = restart.view
            self._model(view)
            self._owed(view)
            self._problems(view)
            self._live_is_restart_or_its_prefix(view)

    def _model(self, view: ShardView) -> None:
        checks = view.checks()
        live_names = {check.name for check in self.checks}
        quarantined = {
            _name(p.subject) for p in self.store.problems() if p.kind == "check_quarantined"
        }
        # A subscribed check is named by its deliveries alone (the audit holds
        # no decision of it); a configured name by its config.
        named = self.ever | self.delivered.names
        assert set(checks) == named, (sorted(checks), sorted(named))
        for name, summary in checks.items():
            if name in quarantined:
                expected = "quarantined"
            elif name in live_names:
                expected = "live"
            else:
                expected = "removed"
            assert summary.section == expected, (name, summary)
        if PROBE in checks:
            event("subscribed check shown, removed")
            assert view.episodes(PROBE) == []
        firing = self._firing()
        shown = {(episode.check, episode.group) for episode in view.open_alerts()}
        assert shown == firing, (sorted(shown, key=str), sorted(firing, key=str))
        counted = Counter(
            (name, episode.group) for name in checks for episode in view.episodes(name)
        )
        assert counted == self.opened, (counted, self.opened)
        closings = Counter(
            (name, episode.group, episode.closed_by)
            for name in checks
            for episode in view.episodes(name)
            if episode.closed_by is not None
        )
        assert closings == self.closed, (closings, self.closed)
        event(f"open alerts: {min(len(shown), 3)}")
        # The rare paths the fold's rules are for, as this run reached them.
        closed = {
            e.closed_by for name in checks for e in view.episodes(name) if e.closed_by is not None
        }
        event(f"episodes closed by: {sorted(closed)}")
        continued = any(
            len({f.version for f in e.facts if isinstance(f, TransitionEntry)}) > 1
            for name in checks
            for e in view.episodes(name)
        )
        event(f"an episode continued across a version change: {continued}")
        leaders = any(isinstance(e, ScrapingLeaderEntry) for e in view.timeline(None, 10**6))
        event(f"scraping leader change folded: {leaders}")
        event(f"sections: {sorted({s.section for s in checks.values()})}")

    def _owed(self, view: ShardView) -> None:
        owed = Owed[None]()
        with DiskMedium(self.data, base_of, read_only=True) as medium:
            for entry in AuditFollower(medium).poll():
                audited(owed, entry, lambda _: None)
        names = [name for name, _ in owed]
        # The audit holds no decision of a subscribed check, but a config closes one.
        of_the_store = [NotificationName.of(notification) for notification in self.store.owed]
        known = [name for name in of_the_store if name.check != PROBE or name.group is None]
        assert names == known
        assert view.owed() == len(names)
        for check in view.checks():
            assert owed_episodes(view, check) == {
                (episode.group_key, episode.opening_lsn)
                for episode in view.episodes(check)
                if decided_in(episode) & set(names)
            }
        oldest = view.oldest_owed()
        if not names:
            assert oldest is None
        else:
            holding = [
                episode.opening_lsn
                for episode in view.episodes(names[0].check)
                if names[0].group is not None and names[0] in decided_in(episode)
            ]
            assert oldest == (names[0], holding[0] if holding else None)
            event(f"the oldest owed has an episode: {bool(holding)}")
        event(f"owed: {min(len(names), 3)}")
        if len(known) < len(of_the_store):
            event("owed of a subscribed check, which the audit does not know")
        if any(name.group is None for name in names):
            event("a closing is owed")

    def _problems(self, view: ShardView) -> None:
        _, body = gateway_status(self.store)
        rows = [_without_impact(row) for row in body["problems"]]
        assert shard(view)["problems"] == rows
        event(f"problems: {sorted({row['kind'] for row in rows})}")

    def _live_is_restart_or_its_prefix(self, restart: ShardView) -> None:
        live_state, reader, position = self.live.snapshot(everything)
        assert reader["audit_problem"] is None
        assert reader["audit_doubt"] == (FAULT if self.failed_polls else None), reader
        assert reader["series_problem"] is None
        assert reader["poller_failure"] is None
        clean = self.failed_polls == 0
        if clean:
            event("live: equal to restart")
            assert position == restart.position
            assert _same(live_state, everything(restart))
            answer = {k: v for k, v in self.live.shard().items() if k != "reader"}
            assert answer == shard(restart)
            return
        event(f"live: prefix (a doubt, {min(self.failed_polls, 3)} failed polls)")
        assert position <= restart.position
        assert _same(live_state, everything(_folded_up_to(self.data, position)))


def _same(live: tuple[Any, ...], restart: tuple[Any, ...]) -> bool:
    """Equal answers, a NaN equal to a NaN: a quarantine's cause keeps its
    sample's value, and two folds decode two NaN objects, which == calls
    unequal (and a tuple compares by identity first, so one fold equals
    itself). By repr: every answer is dataclasses, tuples and dicts built in
    one order, whose repr shows each value, -0.0 and 0.0 apart."""
    return live == restart or repr(live) == repr(restart)


def _folded_up_to(data: Path, position: tuple[int, int]) -> ShardView:
    """A fresh fold of audit.log, stopped once it reached `position`."""
    view = ShardView()
    with DiskMedium(data, base_of, read_only=True) as medium:
        follower = AuditFollower(medium)
        entries = follower.poll()
        offsets = follower.last_offsets
    for entry, offset in zip(entries, offsets, strict=True):
        if view.position == position:
            break
        view.apply(entry, offset)
    assert view.position == position, (view.position, position)
    return view


ShardMachine.TestCase.settings = settings(
    max_examples=examples(40),
    stateful_step_count=50,
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large],
)
test_the_explorer_equals_the_store_live_and_after_a_restart = ShardMachine.TestCase


def test_two_failed_reads_at_one_place_stay_a_doubt(monkeypatch: pytest.MonkeyPatch) -> None:
    """A run the machine found once the second look stopped believing an
    OSError: a read that fails where the reader stands, then again at the
    same place after new writes. Both are doubts; the next clean tick reads
    everything, and the live view equals a restart again. Driven by hand, so
    Hypothesis's `event` (only for a test it runs) is a no-op here."""
    monkeypatch.setattr(sys.modules[__name__], "event", lambda *_: None)
    machine = ShardMachine()
    try:
        machine.start(chunk=1, config="hot")
        machine.the_explorer_equals_the_store()
        machine.a_read_fails_after(doubt_first=True, host="a", passed=0)
        assert machine.failed_polls == 2
        machine.the_explorer_equals_the_store()
        machine.a_clean_tick()
        machine.the_explorer_equals_the_store()
    finally:
        machine.teardown()


def test_an_alert_frozen_by_a_quarantine_mid_batch_stays_open_in_the_explorer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A run the machine found: nanny's apply raises on a's NaN, after its
    tentative side had decided b's resolve in the same batch. The store holds
    b's alert frozen FIRING; the explorer, live and from a restart, must too.
    Driven by hand, so the failure needs no example database."""
    monkeypatch.setattr(sys.modules[__name__], "event", lambda *_: None)
    machine = ShardMachine()
    try:
        machine.start(chunk=1, config="nanny+hot")
        machine.the_explorer_equals_the_store()
        machine.append(hosts=["a", "b"], values=[0.1, 0.95])
        machine.the_explorer_equals_the_store()
        machine.append(hosts=["a", "b"], values=[math.nan, 0.1])
        machine.the_explorer_equals_the_store()
        machine.restart_ingest(config="nanny+hot")
        machine.the_explorer_equals_the_store()
    finally:
        machine.teardown()
