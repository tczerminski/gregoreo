"""A shard's whole life on the disk model: everything that a definition meets, in one machine.

Checks with a debounce and checks that raise are defined, redefined and removed, by the config
of a start or by a bundle that a client reports to the store as it runs, while series are
dropped, two scrapers' replicas take over from each other under a config that changes too,
notifications go out, the log rolls and forgets, and the power is cut at any system call of
any of it. The other machines have each a part, over records that are written whole or torn;
here a file, its name and its bytes are durable only once synced (tests/disk_faults.py).

There is no model of what the checks decide: that is tests/test_checks_replay_machine.py. What
holds after each step is what any history keeps:

- a power cut now would lose nothing: a start from the synced bytes alone is the live store,
  and writes nothing;
- the definitions in force are the config's, as the bundles since left them, by the log and by
  the audit;
- the lives of the checks that `query` folds from the audit are those that the log's
  definitions and removals say, kept here as they are written, for the log forgets them;
- an alert open or owed is of a definition in force, and a check that is out is configured;
- a `deliver` that starts now, with the audit alone, tells what `ingest` owes;
- `verify` finds nothing.
"""

import contextlib
import copy
import dataclasses
import tempfile
from collections import Counter
from collections.abc import Callable
from pathlib import Path
from typing import Any, ClassVar, override

import pytest
from hypothesis import event, settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, run_state_machine_as_test

from gregoreo.facts.domain import Sample
from gregoreo.facts.domain.bundle import Bundle
from gregoreo.facts.domain.checks import Alert, Check, Duration, canonical
from gregoreo.facts.domain.checks.definition import CheckDefined, CheckRemoved, check_of
from gregoreo.facts.domain.checks.series_state import SeriesState
from gregoreo.facts.domain.delivery import ReportedDelivery
from gregoreo.facts.domain.scraping import ScrapersConfig
from gregoreo.facts.domain.snapshot import Snapshot
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest import open_store_over
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from gregoreo.query.domain.check_lives import CheckSummary
from gregoreo.verify import verify_log
from tests import restart_tools
from tests.bundling import accepted, bundle_of, in_force
from tests.definitions_kept import Kept, records
from tests.disk_faults import CachingOps, Unsynced
from tests.drawn_types import rule
from tests.hypothesis_profiles import examples
from tests.owed_tools import handed_on, in_store, view_of
from tests.reported_kinds import define, remove
from tests.shard_starts import made
from tests.stores import leave_in_force, log_of, quarantined_check, with_log
from tests.test_retention import Clock

CPU = {"__name__": "cpu"}
POISON = 666.0
TTL = 1_000


class Fragile(Check):
    """Raises on POISON."""

    @override
    def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
        if sample.value == POISON:
            raise ZeroDivisionError
        return super().evaluate(current, sample)


def _check(name: str, threshold: float) -> Check:
    """`hot` fires at once, `slow` waits both ways, `weak` breaks."""
    by = ["host"]
    if name == "slow":
        wait = Duration(2)
        return Check(name, CPU, threshold, debounce=wait, resolve_debounce=wait, independent_by=by)
    return (Fragile if name == "weak" else Check)(name, CPU, threshold, independent_by=by)


def _built(definition: bytes) -> Check:
    check = check_of(definition)
    return made(Fragile, definition) if check.name == "weak" else check


type Config = tuple[tuple[str, float], ...]
SCRAPERS = [ScrapersConfig(failover_timeout_ms=2), ScrapersConfig(failover_timeout_ms=50)]
_THRESHOLDS = st.sampled_from([None, 0.4, 0.8, 0.8])  # None: not configured
_CONFIGS = st.tuples(_THRESHOLDS, _THRESHOLDS, _THRESHOLDS).map(
    lambda drawn: tuple(
        (name, threshold)
        for name, threshold in zip(("hot", "slow", "weak"), drawn, strict=True)
        if threshold is not None
    )
)
# Host "a" writes for itself; "b" is scraped by two replicas, of which the leader is heard.
SENDERS: dict[str, dict[str, str]] = {
    "a": {**CPU, "host": "a"},
    "b1": {**CPU, "host": "b", "gregoreo_cluster": "eu", "__replica__": "r1"},
    "b2": {**CPU, "host": "b", "gregoreo_cluster": "eu", "__replica__": "r2"},
}
_MOVES = st.dictionaries(
    st.sampled_from(sorted(SENDERS)), st.sampled_from([0.1, 0.6, 0.9, 0.9, 0.9, POISON]), min_size=1
)
# The first calls are the record of the log, and all that a small batch makes.
_CUTS = st.tuples(st.integers(1, 2) | st.integers(1, 12), st.booleans(), st.booleans())
# A report is a record of the log and one of the audit: each a write and a sync.
_CUTS_OF_A_REPORT = st.tuples(st.integers(1, 4), st.booleans(), st.booleans())

REACHED = {
    "a check quarantined",
    "a quarantined check redefined",
    "a quarantined check removed",
    "a debounce running at a change",
    "a series dropped with its alert open",
    "another leader",
    "the scrapers' config and a check changed at once",
    "delivered",
    "a roll",
    "a definition no longer in the log",
    "a check back as it was",
    "a start's record of 1",
    "a start's record of 2",
    "a start's record of more than 2",
    "a bundle's record of 1",
    "a bundle's record of 2",
    "a bundle's record of more than 2",
    "a bundle of nothing new",
    "a bundle with a series' alert open",
    "the power cut in a bundle",
    "the power cut in a start",
    "the power cut in a batch",
    "the power cut in a drop",
    "the power cut in a report",
}


class OnDisk(RuleBasedStateMachine):
    # Over the examples of a run, for the test of the reach below.
    reached: ClassVar[Counter[str]] = Counter()

    def __init__(self) -> None:
        super().__init__()
        self.directory = tempfile.TemporaryDirectory()
        self.boots = 0
        self.clock = Clock(1_000_000)
        self.ops = CachingOps(self._root())
        # Not none: what then holds of no check would be all that some examples meet.
        self.config: Config = (("hot", 0.4),)
        self.scrapers = SCRAPERS[0]
        # Whether a start is told of the config, or runs what the log says.
        self.told = True
        # Whether the store took a bundle since the last look at the records.
        self.bundled = False
        # Every definition and removal there was, by LSN.
        self.facts: dict[int, CheckDefined | CheckRemoved] = {}
        self._start()

    def _reach(self, what: str) -> None:
        OnDisk.reached[what] += 1
        event(what)

    def _root(self) -> Path:
        """Of the next machine the shard boots on."""
        self.boots += 1
        return Path(self.directory.name) / str(self.boots)

    def _opened(self, medium: DiskMedium) -> TimeSeriesStore:
        log = LogWriter(medium, 700)
        wanted = {name: canonical(_check(name, threshold)) for name, threshold in self.config}
        store = open_store_over(
            log,
            (),
            self.clock,
            retention=Retention(TTL),
            scrapers=self.scrapers,
            check_of=_built,
        )
        with_log(store, log, medium)
        return leave_in_force(store, wanted) if self.told else store

    def _start(self) -> None:
        self.medium = DiskMedium(self.ops.root, base_of, ops=self.ops)
        self.store = self._opened(self.medium)

    def _facts(self) -> tuple[int, dict[str, tuple[str, int]]]:
        """How many segments there are, and the leader of each cluster."""
        leaders = restart_tools.snapshot_now(self.store).scraping_leaders
        return len(log_of(self.store).segments()), dict(leaders)

    def _cut(self, what: str, cut: tuple[int, bool, bool], act: Callable[[], Any]) -> None:
        """`act`, with the power cut at a call of it, and the start after that. `writeback`:
        the kernel had written the cached bytes, half a record among them."""
        call, torn, writeback = cut
        self.ops.fail_after(call, torn=torn)
        with contextlib.suppress(OSError):
            act()
        if not self.ops.failure_pending:
            self._reach(f"the power cut in {what}")
        self.ops = CachingOps(self._root(), seed=self.ops.crash(writeback=writeback))
        self._start()

    # --- the steps -----------------------------------------------------------------------

    def _batch(self, moves: dict[str, float]) -> Callable[[], Any]:
        self.clock.now += 1
        batch = [(SENDERS[one], self.clock.now, value) for one, value in sorted(moves.items())]
        return lambda: self.store.append_batch(batch)

    @rule(moves=_MOVES)
    def append(self, moves: dict[str, float]) -> None:
        segments, leaders = self._facts()
        out = len(self.store.quarantined)
        self._batch(moves)()
        if len(self.store.quarantined) > out:
            self._reach("a check quarantined")
        now, led = self._facts()
        if now > segments:
            self._reach("a roll")
        if leaders and led["eu"][0] != leaders["eu"][0]:
            self._reach("another leader")

    @rule(moves=st.lists(_MOVES, min_size=3, max_size=6))
    def go_on(self, moves: list[dict[str, float]]) -> None:
        for one in moves:
            self.append(one)

    @rule(moves=_MOVES, host=st.sampled_from("ab"))
    def drop(self, moves: dict[str, float], host: str) -> None:
        self.append(moves)
        self._fires_for(host)
        self.store.drop_series({"host": host}, "gone")

    def _fires_for(self, host: str) -> None:
        """`hot` does, or a series would seldom be dropped with its alert open."""
        self._hot_is_there()
        self.append({one: 0.9 for one in SENDERS if one.startswith(host)})
        opened = restart_tools.snapshot_now(self.store).open_alerts.decided
        if any(g.pairs == (("host", host),) and s is Alert.State.FIRING for _, g, _, s in opened):
            self._reach("a series dropped with its alert open")

    # What is reported follows a batch, or there would seldom be something to report.
    @rule(moves=_MOVES, picks=st.lists(st.integers(0, 7), min_size=1, max_size=3))
    def deliver(self, moves: dict[str, float], picks: list[int]) -> None:
        self.append(moves)
        self._report(picks)()

    def _report(self, picks: list[int]) -> Callable[[], Any]:
        owed = in_store(self.store)
        names = dict.fromkeys(owed[pick % len(owed)] for pick in picks) if owed else {}
        if names:
            self._reach("delivered")
        reports = [ReportedDelivery(name, self.clock.now, ()) for name in names]
        return lambda: self.store.report_delivered(reports)

    @rule()
    def take_over(self) -> None:
        """Each replica is silent for longer than any config waits, and the other one leads."""
        for one in ("b1", "b2", "b1"):
            self.clock.now += 50
            self.append({one: 0.1})

    @rule()
    def forget(self) -> None:
        """What is closed goes past the TTL; a host that writes no more goes with it."""
        # Twice, as the newest closed segment stays whatever its age.
        for _ in range(2):
            self.clock.now += TTL
            for _ in range(24):  # enough that the log rolls
                self._batch({"a": 0.1})()

    @rule(config=_CONFIGS, scrapers=st.sampled_from(SCRAPERS))
    def restart(self, config: Config, scrapers: ScrapersConfig) -> None:
        self._change(config, scrapers)
        self._start()

    def _with(self, name: str, threshold: float | None) -> Config:
        """The config, but for this check: with this threshold, or without it."""
        held: dict[str, float | None] = {**dict(self.config), name: threshold}
        return tuple((one, at) for one in ("hot", "slow", "weak") if (at := held.get(one)))

    def _hot_is_there(self) -> None:
        if "hot" not in dict(self.config):
            self.restart(self._with("hot", 0.4), self.scrapers)

    @rule(versions=st.permutations([0.4, 0.8]))
    def break_and_change(self, versions: list[float]) -> None:
        """`weak` fires and breaks, and is changed as it is; it breaks again, is taken out, and
        comes back as it was."""
        for version, then in zip(versions, (versions[1], None), strict=True):
            self.restart(self._with("weak", version), self.scrapers)
            self.append({"a": 0.9})
            self.append({"a": POISON})
            self.restart(self._with("weak", then), self.scrapers)
        self.restart(self._with("weak", versions[1]), self.scrapers)

    @rule(threshold=st.sampled_from([0.4, 0.8]), then=_THRESHOLDS)
    def change_in_a_debounce(self, threshold: float, then: float | None) -> None:
        """`slow` is changed or taken out when a host is high, and not yet for long enough."""
        self.restart(self._with("slow", threshold), self.scrapers)
        for value in (0.1, 0.1, 0.1, 0.9):
            self.append({"a": value})
        self.restart(self._with("slow", then), self.scrapers)

    def _reports(self, config: Config) -> list[Bundle.Report]:
        """What a client reports that wants these checks."""
        held = in_force(self.store)
        gone = [remove(name, lsn) for name, lsn in held.items() if name not in dict(config)]
        # A repeat of one that is in force already, too.
        return gone + [
            define(canonical(_check(name, threshold)), held.get(name, 0))
            for name, threshold in config
        ]

    @rule(config=_CONFIGS)
    def report(self, config: Config) -> None:
        self._reach_of_a_change(config, self.scrapers)
        if self.config == config:
            self._reach("a bundle of nothing new")
        if restart_tools.snapshot_now(self.store).open_alerts.decided:
            self._reach("a bundle with a series' alert open")
        accepted(self.store, *self._reports(config))
        self.config, self.bundled = config, True

    @rule(config=_CONFIGS, moves=st.lists(_MOVES, min_size=1, max_size=4))
    def report_between_batches(self, config: Config, moves: list[dict[str, float]]) -> None:
        self.go_on(moves)
        self.report(config)
        self.go_on(moves)

    @rule(config=_CONFIGS, cut=_CUTS_OF_A_REPORT)
    def cut_in_a_bundle(self, config: Config, cut: tuple[int, bool, bool]) -> None:
        """The record is there or it is not, and the next start is told nothing of the checks
        but what the log says; it is the config of the starts after it."""
        if config == self.config:  # it would write nothing, so there is nothing to cut
            config = self._with("hot", None if "hot" in dict(config) else 0.4)
        before, bundle = self.config, bundle_of(self.store, *self._reports(config))
        self.told, self.bundled = False, True
        self._cut("a bundle", cut, lambda: self.store.report_bundle(bundle))
        self.told = True
        there = {entry.event.identity for entry in self.store.defined()}
        after = {_check(name, threshold).identity for name, threshold in config}
        self.config = config if there == after else before

    @rule(config=_CONFIGS, scrapers=st.sampled_from(SCRAPERS), cut=_CUTS)
    def cut_in_a_start(
        self, config: Config, scrapers: ScrapersConfig, cut: tuple[int, bool, bool]
    ) -> None:
        self._change(config, scrapers)
        self._cut("a start", cut, self._start)

    @rule(moves=_MOVES, cut=_CUTS)
    def cut_in_a_batch(self, moves: dict[str, float], cut: tuple[int, bool, bool]) -> None:
        # With one of `a`, as nothing is written of a replica that does not lead.
        self._cut("a batch", cut, self._batch({"a": 0.1} | moves))

    @rule(host=st.sampled_from("ab"), cut=_CUTS)
    def cut_in_a_drop(self, host: str, cut: tuple[int, bool, bool]) -> None:
        self._cut("a drop", cut, lambda: self.store.drop_series({"host": host}, "gone"))

    # Once `hot` fires for a host, so that something is owed.
    @rule(picks=st.lists(st.integers(0, 7), min_size=1, max_size=3), cut=_CUTS_OF_A_REPORT)
    def cut_in_a_report(self, picks: list[int], cut: tuple[int, bool, bool]) -> None:
        self._hot_is_there()
        self.go_on([{"a": 0.1}, {"a": 0.9}])
        self._cut("a report", cut, self._report(picks))

    @rule(
        config=_CONFIGS,
        moves=_MOVES,
        host=st.sampled_from("ab"),
        cuts=st.tuples(_CUTS, _CUTS, _CUTS, _CUTS_OF_A_REPORT),
    )
    def cut_in_each(
        self,
        config: Config,
        moves: dict[str, float],
        host: str,
        cuts: tuple[tuple[int, bool, bool], ...],
    ) -> None:
        """One after another, each start going on from what the cut before it left. Both configs
        change in the first, and the series dropped has its alert open."""
        in_start, in_batch, in_drop, in_report = cuts
        [scrapers] = [one for one in SCRAPERS if one != self.scrapers]
        self.cut_in_a_start(config, scrapers, in_start)
        self.cut_in_a_batch(moves, in_batch)
        self._fires_for(host)
        self.cut_in_a_drop(host, in_drop)
        self.cut_in_a_report([0], in_report)

    def _change(self, config: Config, scrapers: ScrapersConfig) -> None:
        """The shard stops, and its files get another config."""
        self._reach_of_a_change(config, scrapers)
        self.store.close()
        self.medium.close()
        self.clock.now += 1
        self.config, self.scrapers = config, scrapers

    def _reach_of_a_change(self, config: Config, scrapers: ScrapersConfig) -> None:
        before, after = dict(self.config), dict(config)
        if "weak" in {quarantined_check(q).name for q in self.store.quarantined}:
            if "weak" not in after:
                self._reach("a quarantined check removed")
            elif after["weak"] != before["weak"]:
                self._reach("a quarantined check redefined")
        if self._waiting() and after.get("slow") != before["slow"]:
            self._reach("a debounce running at a change")
        if scrapers != self.scrapers and after != before:
            self._reach("the scrapers' config and a check changed at once")

    def _waiting(self) -> bool:
        """Whether `slow` has seen a value over its threshold and has not fired."""
        slow = dict(self.config).get("slow")
        if slow is None:
            return False
        fires = {
            dict(group.pairs)["host"]
            for identity, group, _, state in restart_tools.snapshot_now(
                self.store
            ).open_alerts.decided
            if identity == _check("slow", slow).identity and state is Alert.State.FIRING
        }
        return any(
            sample.value > slow and dict(labels.pairs)["host"] not in fires
            for _, labels, sample in self.store.latest(CPU)
        )

    # --- what holds after each -----------------------------------------------------------

    @invariant()
    def a_power_cut_now_loses_nothing(self) -> None:
        # The model is copied, so the live store goes on. Real files from here on.
        after = copy.deepcopy(self.ops)
        after.root = self._root()
        root = after.crash()

        def files() -> dict[str, bytes]:
            found = (path for path in root.rglob("*") if path.is_file())
            return {str(path): path.read_bytes() for path in found}

        before = files()
        live, held = self._within_ttl(self.store)
        with DiskMedium(root, base_of, ops=Unsynced()) as medium:
            with self._opened(medium) as again:
                assert self._within_ttl(again) == (live, held)
                assert (again.owed, again.problems()) == (self.store.owed, self.store.problems())
                assert _out(again) == _out(self.store)
            assert files() == before  # the audit is one of them
            verify_log(medium)
            assert handed_on(medium) == in_store(self.store)
            kept = Kept.of(medium)
            written = [[fact.lsn for fact in facts] for _, _, facts in records(medium)]
            lives = view_of(medium).checks()
        # Nothing is forgotten in the step that writes it: a start does not roll.
        for lsns in written:
            if lsns[0] not in self.facts:
                size = len(lsns) if len(lsns) <= 2 else "more than 2"
                self._reach(f"a {'bundle' if self.bundled else 'start'}'s record of {size}")
        self.bundled = False
        self.facts |= {fact.lsn: fact.event for fact in kept.facts}
        assert lives == self._lives()
        assert kept.in_force == kept.in_force_by_audit == live.definitions

        # What is configured is all that runs, and all that is told of.
        configured = {_check(name, threshold).identity for name, threshold in self.config}
        assert {one.event.identity for one in live.definitions.values()} == configured
        firing = {i for i, _, _, s in live.open_alerts.decided if s is Alert.State.FIRING}
        owed = {name.identity for name in in_store(self.store) if name.group is not None}
        assert firing | owed | {identity for identity, _ in _out(self.store)} <= configured
        if any(one.lsn < kept.first.lsn for one in live.definitions.values()):
            self._reach("a definition no longer in the log")

    def _lives(self) -> dict[str, CheckSummary]:
        """By the facts of the log: a name lives from a definition of it, over the others, to
        its removal. And whether it is out, by the store."""
        out = {quarantined_check(q).name for q in self.store.quarantined}
        found: dict[str, tuple[list[str], str | None, list[tuple[int, int | None]]]] = {}
        for lsn, fact in sorted(self.facts.items()):
            identities, running, periods = found.get(fact.check, ([], None, []))
            if isinstance(fact, CheckRemoved):
                assert running == fact.identity
                periods = [*periods[:-1], (periods[-1][0], lsn)]
                found[fact.check] = identities, None, periods
                continue
            if running is None:
                periods = [*periods, (lsn, None)]
                if fact.identity in identities:
                    self._reach("a check back as it was")
            if fact.identity not in identities:
                identities = [*identities, fact.identity]
            found[fact.check] = identities, fact.identity, periods
        return {
            name: CheckSummary(
                name,
                "quarantined" if name in out else "live" if running else "removed",
                tuple(identities),
                running,
                tuple(periods),
            )
            for name, (identities, running, periods) in found.items()
        }

    def _within_ttl(self, store: TimeSeriesStore) -> tuple[Snapshot, list[Any]]:
        """The state and the samples in memory, without the samples past the TTL: a live store
        lets them go at its next roll, a start does not take them in."""
        oldest = self.clock.now - TTL
        state = restart_tools.snapshot_now(store)
        newest = {
            series: one for series, one in state.newest_samples.items() if one[0].timestamp > oldest
        }
        held = [row for row in store.held({}) if row[2].timestamp > oldest]
        return dataclasses.replace(state, newest_samples=newest), held

    @override
    def teardown(self) -> None:
        self.store.close()
        self.medium.close()
        self.directory.cleanup()


def _out(store: TimeSeriesStore) -> list[tuple[str, int]]:
    """The checks that are out, and where each stopped."""
    return [(quarantined_check(q).identity, q.lsn) for q in store.quarantined]


OnDisk.TestCase.settings = settings(
    max_examples=examples(25), stateful_step_count=20, deadline=None
)
test_a_shard_s_life_on_disk_survives_a_power_cut_at_any_moment = OnDisk.TestCase


@pytest.mark.parametrize("count", [40, pytest.param(60, marks=pytest.mark.timelapse)])
def test_the_machine_reaches_what_it_is_for(count: int) -> None:
    # The same examples at each run, so the reach is a fact about the rules above.
    OnDisk.reached.clear()
    fixed = settings(
        max_examples=count, stateful_step_count=20, deadline=None, derandomize=True, database=None
    )
    run_state_machine_as_test(OnDisk, settings=fixed)
    assert OnDisk.reached.keys() == REACHED
