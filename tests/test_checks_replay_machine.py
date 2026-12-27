"""What the checks decide while they are defined, redefined and removed, against a plain model
(docs/adr/0026, docs/adr/0086, docs/adr/0089).

A shard is started again and again with other definitions: three names, four versions of each.
In between samples move the alerts of two hosts, some of what is owed is delivered, a host is
dropped by an operator or goes silent past the TTL, the log rolls, is compacted and forgets,
and the process is cut at a write of a start or of a batch.

The model is the rules in words, and shares nothing with the store. It reads from the log what
was given: series, samples, drops, definitions, removals. A check's life is from its definition
to the fact that ends it, and in it the check has, for each host there is, the samples since
its life or the host began, whichever came later. It fires for a host whose newest samples are
above its threshold, as many as its debounce asks for. So a definition says nothing, but that
the version before it is closed, which takes the place of all that that one owed. A drop closes
the alert of its host. One of the names raises at one value: it is out from that sample on,
whoever starts it, and decides nothing more; its alerts stay as they are until its removal or
another definition closes them.

After each step what is owed, open, out, in force and followed are the model's, and a restart
that is told of no check at all is the live store: its files, its audit and its snapshot. And
there is no orphaned alert, one open of a version that is not in force: not in the audit, nor
at a receiver that is given all that is owed, and not in the audit that a cut leaves either.
"""

import contextlib
import hashlib
from collections import Counter
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field, replace
from typing import Any, ClassVar, override

from hypothesis import currently_in_test_context, event, settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant

from gregoreo.facts.domain import (
    CheckDefined,
    CheckRemoved,
    DomainEvent,
    Labels,
    Recorded,
    Sample,
    SampleAppended,
    SeriesDefined,
    SeriesDropped,
)
from gregoreo.facts.domain.audit import (
    AuditEntry,
    CheckDefinedEntry,
    CheckRemovedEntry,
    TransitionEntry,
)
from gregoreo.facts.domain.checks import Alert, Check, CheckClosing, Notification
from gregoreo.facts.domain.checks.definition import check_of
from gregoreo.facts.domain.checks.series_state import SeriesState
from gregoreo.facts.domain.delivery import NotificationName, ReportedDelivery
from gregoreo.facts.domain.snapshot import Snapshot
from gregoreo.facts.infrastructure.medium import MemoryMedium, SimulatedCrash
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from gregoreo.verify import verify_log
from tests import restart_tools
from tests.definitions_kept import Kept, records
from tests.drawn_types import initialize, rule
from tests.hypothesis_profiles import examples
from tests.medium_tools import files
from tests.shard_starts import made
from tests.stores import compact_inline, copied, locked_reader, with_log
from tests.test_retention import Clock

CPU = {"__name__": "cpu"}
# In the order of the names. By identity `a-b` would come before `a`: "-" is below "@".
NAMES = ["a", "a-b", "b"]
DEBOUNCE: dict[float, int | None] = {0.2: None, 0.4: 2, 0.6: None, 0.8: 3}
"""The versions of a check: a threshold, and how many samples above it an alert takes."""
THRESHOLDS = list(DEBOUNCE)
VALUES = [0.1, 0.3, 0.5, 0.7, 0.9]
POISON = 0.95
WEAK = "b"
"""The check that raises at `POISON`. To the others it is a value as any."""
TTL = 1_000
START = 1_000_000

type Config = dict[str, float]  # name -> threshold
_CONFIGS = st.dictionaries(st.sampled_from(NAMES), st.sampled_from(THRESHOLDS))
_MOVES = st.dictionaries(
    st.sampled_from("xy"), st.sampled_from([*VALUES, *VALUES, POISON]), min_size=1
)

REACHED = {
    "a check defined",
    "a check defined over a value above its threshold",
    "a check defined with no host there",
    *(
        f"a check {how}, {alerts}"
        for how in ("redefined", "removed")
        for alerts in ("an alert open", "a debounce running", "nothing open")
    ),
    "a version that was there before",
    "a start of two facts that close",
    "a start's record of 1",
    "a start's record of 2",
    "a start's record of more than 2",
    "a start cut before its record",
    "a start cut after its record",
    "a start that finds a value past the TTL",
    "a batch cut with its record whole",
    "a batch cut before it",
    "a roll",
    "a compaction",
    "a check in force whose definition is no longer in the log",
    "a closing in the place of what was owed",
    "a closing of a version that owed nothing, its alert open",
    *(
        f"a host dropped by {whom}, {alerts}"
        for whom in ("an operator", "the TTL")
        for alerts in ("an alert open", "a debounce running", "nothing open")
    ),
    "a dropped host back",
    *(
        f"a quarantined check {how}, {alerts}"
        for how in ("redefined", "removed")
        for alerts in ("an alert open", "nothing open")
    ),
    "a host of a quarantined check dropped, its alert open",
    "a check quarantined by a sample",
    "a version that was quarantined back, and well",
    "a full read",
    "a store that has a value a start lets go of",
}


def _definition(name: str, threshold: float) -> bytes:
    count = DEBOUNCE[threshold]
    debounce = "null" if count is None else f'{{"samples":{count}}}'
    return (
        f'{{"debounce":{debounce},"independent_by":["host"],"matcher":{{"__name__":"cpu"}},'
        f'"max_gap":null,"name":"{name}","resolve_debounce":null,"semantics":1,'
        f'"threshold":{threshold},"type":"threshold"}}'
    ).encode()


def _version(name: str, threshold: float) -> str:
    return hashlib.sha256(_definition(name, threshold)).hexdigest()[:16]


class _Weak(Check):
    @override
    def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
        if sample.value == POISON:
            raise ZeroDivisionError
        return super().evaluate(current, sample)


def _group(host: str) -> Labels:
    return Labels.of({"host": host})


def _order(name: NotificationName) -> tuple[Any, ...]:
    """The LSN, closings first, then the check as `name@version`, then the group."""
    group = () if name.group is None else name.group.pairs
    return (name.lsn, name.group is not None, f"{name.check}@{name.version}", group)


@dataclass
class _Life:
    """One version of a check, from its definition on."""

    threshold: float
    lsn: int
    # Of each host there is, the values since the definition, or since it began.
    values: dict[str, list[float]]
    out: int | None = None  # the LSN of the sample it raised at

    def running(self, host: str) -> int:
        """How many of its newest values are above the threshold, one after another."""
        count = 0
        for value in reversed(self.values[host]):
            if value <= self.threshold:
                break
            count += 1
        return count

    def fires(self, host: str) -> bool:
        return self.running(host) >= (DEBOUNCE[self.threshold] or 1)

    def alerts(self, hosts: Iterable[str] | None = None) -> str:
        """Of these hosts, or of all."""
        of = self.values if hosts is None else [host for host in hosts if host in self.values]
        if any(self.fires(host) for host in of):
            return "an alert open"
        return "a debounce running" if any(self.running(host) for host in of) else "nothing open"


@dataclass
class _Told:
    """What a receiver holds open, given notifications in whatever order: of a group the one
    with the greatest LSN counts, and a closing ends all that came before it."""

    open: dict[tuple[str, Labels], tuple[int, bool]] = field(default_factory=dict)
    closed: dict[str, int] = field(default_factory=dict)

    def take(self, one: Notification) -> None:
        identity = f"{one.check}@{one.version}"
        if isinstance(one, CheckClosing):
            self.closed[identity] = max(one.lsn, self.closed.get(identity, 0))
        else:
            now = (one.lsn, one.to_state is Alert.State.FIRING)
            at = identity, one.group
            self.open[at] = max(now, self.open.get(at, now))

    def alerts(self) -> set[tuple[str, Labels]]:
        return {
            (identity, group)
            for (identity, group), (lsn, firing) in self.open.items()
            if firing and lsn > self.closed.get(identity, -1)
        }


def _open_by_audit(audit: Iterable[AuditEntry]) -> set[tuple[str, Labels]]:
    """The alerts open by the audit alone."""
    found: set[tuple[str, Labels]] = set()
    for entry in audit:
        match entry:
            case TransitionEntry(to_state=state):
                alert = f"{entry.check}@{entry.version}", entry.group
                (found.add if state is Alert.State.FIRING else found.discard)(alert)
            case CheckRemovedEntry(check=check, version=version):
                found = {alert for alert in found if alert[0] != f"{check}@{version}"}
            case CheckDefinedEntry(defined=defined):
                assert not {a for a in found if a[0] == defined.identity}, "an alert before it"
            case _:
                pass
    return found


class ChecksComeAndGo(RuleBasedStateMachine):
    # For the walk below, which holds that it met every one.
    reached: ClassVar[Counter[str]] = Counter()

    def __init__(self) -> None:
        super().__init__()
        self.medium, self.clock = MemoryMedium(), Clock(START)
        self.store: TimeSeriesStore | None = None
        # The model: the lives in force by name, the hosts there are by the ID of the series
        # and the newest sample of each, what is owed, what was delivered, the last fact read.
        self.lives: dict[str, _Life] = {}
        self.hosts: dict[int, str] = {}
        self.newest: dict[str, tuple[float, int]] = {}
        self.owed: list[NotificationName] = []
        self.delivered: list[Notification] = []
        self.read_to = -1
        self.were: set[tuple[str, float]] = set()
        self.were_out: set[float] = set()
        self.dropped: set[str] = set()

    def _reach(self, what: str) -> None:
        ChecksComeAndGo.reached[what] += 1
        if currently_in_test_context():  # not in the walk below
            event(what)

    def _opened(
        self, medium: MemoryMedium, config: Config | None, *, full_read: bool = False
    ) -> TimeSeriesStore:
        """`config` None: the store is told of no check, and runs what the log says."""

        def _check_of(definition: bytes) -> Check:
            check = check_of(definition)
            return made(_Weak, definition) if check.name == WEAK else check

        # Handed over in another order than the names have.
        definitions = (
            None
            if config is None
            else {name: _definition(name, config[name]) for name in sorted(config, reverse=True)}
        )
        log = LogWriter(medium, 200, new_reader=locked_reader(full_read=full_read))
        try:
            store = TimeSeriesStore(
                log,
                clock=self.clock,
                retention=Retention(TTL),
                definitions=definitions,
                check_of=_check_of,
            )
        except BaseException:
            log.close()
            raise
        return with_log(store, log, medium)

    def _live(self) -> TimeSeriesStore:
        assert self.store is not None
        return self.store

    # --- the model -----------------------------------------------------------------------

    def _expected(self, config: Config) -> list[tuple[Any, tuple[int, ...]]]:
        """The facts a start with these definitions writes, each with the LSNs it cites."""
        now = self.clock.now
        gone = [
            (CheckRemoved(name, _version(name, life.threshold), now), (life.lsn,))
            for name, life in sorted(self.lives.items())
            if name not in config
        ]
        came = [
            (
                CheckDefined.of(_definition(name, threshold), now),
                (self.lives[name].lsn,) if name in self.lives else (),
            )
            for name, threshold in sorted(config.items())
            if name not in self.lives or self.lives[name].threshold != threshold
        ]
        return [*gone, *came]

    def _ends(self, name: str, lsn: int, how: str) -> None:
        life = self.lives.pop(name)
        alerts = life.alerts()
        version = _version(name, life.threshold)
        left = [n for n in self.owed if (n.check, n.version) != (name, version)]
        if len(left) < len(self.owed):
            self._reach("a closing in the place of what was owed")
        elif alerts == "an alert open":
            self._reach("a closing of a version that owed nothing, its alert open")
        self.owed = [*left, NotificationName(name, version, None, lsn)]
        self._reach(f"a check {how}, {alerts}")
        if life.out is not None:
            open_or_not = alerts if alerts == "an alert open" else "nothing open"
            self._reach(f"a quarantined check {how}, {open_or_not}")

    def _begins(self, name: str, threshold: float, lsn: int) -> None:
        # Of what is there it knows the hosts, and none of their values.
        self.lives[name] = _Life(threshold, lsn, {host: [] for host in self.hosts.values()})
        self._reach("a check defined")
        if not self.hosts:
            self._reach("a check defined with no host there")
        if any(value > threshold for value, _ in self.newest.values()):
            self._reach("a check defined over a value above its threshold")
        if (name, threshold) in self.were:
            self._reach("a version that was there before")
            if name == WEAK and threshold in self.were_out:
                self._reach("a version that was quarantined back, and well")
        self.were.add((name, threshold))

    def _changes(self, host: str, lsn: int, how: Any) -> None:
        """Every check that is well has `how` happen to its values of `host`, at `lsn`."""
        for name, life in self.lives.items():
            if life.out is not None:
                continue
            fired = life.fires(host)
            how(life)
            if fired != (host in life.values and life.fires(host)):
                version = _version(name, life.threshold)
                self.owed.append(NotificationName(name, version, _group(host), lsn))

    def _apply(self, entry: Recorded[DomainEvent]) -> None:
        match entry.event:
            case SeriesDefined(series_id, labels):
                host = dict(labels.pairs)["host"]
                self.hosts[series_id] = host
                for life in self.lives.values():
                    if life.out is None:
                        life.values[host] = []
                if host in self.dropped:
                    self._reach("a dropped host back")
            case SampleAppended(series_id, sample):
                host, value = self.hosts[series_id], sample.value
                self.newest[host] = value, sample.timestamp
                weak = self.lives.get(WEAK)
                if value == POISON and weak is not None and weak.out is None:
                    weak.out = entry.lsn
                    self.were_out.add(weak.threshold)
                    self._reach("a check quarantined by a sample")
                self._changes(host, entry.lsn, lambda life: life.values[host].append(value))
            case SeriesDropped(series_ids, reason):
                hosts = [self.hosts.pop(series_id) for series_id in series_ids]
                whom = {"ttl": "the TTL", "operator": "an operator"}[reason.value]
                for life in self.lives.values():
                    alerts = life.alerts(hosts)
                    if life.out is None:
                        self._reach(f"a host dropped by {whom}, {alerts}")
                    elif alerts == "an alert open":
                        self._reach("a host of a quarantined check dropped, its alert open")
                for host in hosts:
                    del self.newest[host]
                    self.dropped.add(host)
                    self._changes(host, entry.lsn, lambda life, host=host: life.values.pop(host))
            case CheckRemoved(check=name):
                self._ends(name, entry.lsn, "removed")
            case CheckDefined() as defined:
                if defined.check in self.lives:
                    self._ends(defined.check, entry.lsn, "redefined")
                [threshold] = [
                    t for t in THRESHOLDS if _definition(defined.check, t) == defined.definition
                ]
                self._begins(defined.check, threshold, entry.lsn)
            case _:
                pass  # nothing a check is given

    def _take_in(self) -> list[Recorded[DomainEvent]]:
        """Every fact written since the last time, given to the model."""
        new = [entry for entry in Kept.of(self.medium).events if entry.lsn > self.read_to]
        for entry in new:
            self._apply(entry)
            self.read_to = entry.lsn
        return new

    def _take_in_a_start(self, config: Config, *, cut: bool = False) -> None:
        """The facts of a start with these definitions, held to what it was to write: all of
        it, in one record, or nothing if it was cut."""
        expected, before = self._expected(config), self.read_to
        facts = [e for e in self._take_in() if isinstance(e.event, CheckDefined | CheckRemoved)]
        if cut and expected:
            self._reach(f"a start cut {'after' if facts else 'before'} its record")
        assert [(fact.event, fact.context) for fact in facts] == (
            expected if facts or not cut else []
        )
        lsns = [[fact.lsn for fact in told] for _, _, told in records(self.medium)]
        assert [each for each in lsns if each[0] > before] == (
            [[fact.lsn for fact in facts]] if facts else []
        )
        if facts:
            size = len(facts) if len(facts) <= 2 else "more than 2"
            self._reach(f"a start's record of {size}")
        if len({fact.lsn for fact in facts} & {name.lsn for name in self.owed}) > 1:
            self._reach("a start of two facts that close")

    def _no_orphan_in(self, kept: Kept) -> None:
        in_force = {entry.event.identity for entry in kept.in_force_by_audit.values()}
        assert {identity for identity, _ in _open_by_audit(kept.audit)} <= in_force

    def _open(self) -> set[tuple[str, Labels]]:
        return {
            (f"{name}@{_version(name, life.threshold)}", _group(host))
            for name, life in self.lives.items()
            for host in life.values
            if life.fires(host)
        }

    # --- the steps -----------------------------------------------------------------------

    def _start(self, config: Config | None) -> None:
        if any(at < self.clock.now - TTL for _, at in self.newest.values()):
            self._reach("a start that finds a value past the TTL")
        self.store = self._opened(self.medium, config)
        self._take_in_a_start(self._config() if config is None else config)

    def _config(self) -> Config:
        return {name: life.threshold for name, life in self.lives.items()}

    def _stop(self) -> None:
        self._live().close()
        self.medium = self.medium.crash()

    def _batch(self, moves: dict[str, float]) -> list[tuple[dict[str, str], int, float]]:
        self.clock.now += 1
        return [({**CPU, "host": host}, self.clock.now, value) for host, value in moves.items()]

    @initialize(config=_CONFIGS, moves=_MOVES)
    def first(self, config: Config, moves: dict[str, float]) -> None:
        self._start(config)
        self.append(moves)

    @rule(moves=_MOVES)
    def append(self, moves: dict[str, float]) -> None:
        heads = len(self.medium.names())
        batch = self._batch(moves)
        self._live().append_batch(batch)
        assert self._written(self._take_in()) == [(at, value) for _, at, value in batch]
        if len(self.medium.names()) > heads:
            self._reach("a roll")

    @staticmethod
    def _written(entries: list[Recorded[DomainEvent]]) -> list[tuple[int, float]]:
        samples = [e.event.sample for e in entries if isinstance(e.event, SampleAppended)]
        return [(sample.timestamp, sample.value) for sample in samples]

    @rule(host=st.sampled_from("xy"), values=st.lists(st.sampled_from(VALUES), min_size=4))
    def one_host_alone(self, host: str, values: list[float]) -> None:
        # Long enough that the log rolls twice, and the other host is older than the hot tail.
        for value in values[:6]:
            self.append({host: value})

    @rule(
        host=st.sampled_from("xy"),
        last=st.sampled_from([0.1, 0.9]),
        times=st.integers(1, 3),
        config=st.none() | _CONFIGS,
    )
    def one_host_goes_silent(
        self, host: str, last: float, times: int, config: Config | None
    ) -> None:
        """Past the TTL, with or without a start before the roll that drops it: such a start
        lets go of its value, which a later replay takes from a snapshot."""
        for _ in range(times):
            self.append({host: last})
        self.idle()
        if config is not None:
            self.restart(config)
        for _ in range(4):
            self.append({"y" if host == "x" else "x": 0.1})

    @rule()
    def idle(self) -> None:
        self.clock.now += TTL + 1

    @rule(host=st.sampled_from("xy"))
    def drop(self, host: str) -> None:
        self._live().drop_series({"host": host}, "gone")
        self._take_in()

    # The first write is the batch's record, and the others come after it.
    @rule(moves=_MOVES, write=st.just(1) | st.integers(1, 6), torn=st.booleans())
    def crash_in_a_batch(self, moves: dict[str, float], write: int, *, torn: bool) -> None:
        """The process is cut at a write of the batch, or of the roll after it."""
        batch = self._batch(moves)
        self.medium.fail_after(write, torn=torn)
        with contextlib.suppress(SimulatedCrash):
            self._live().append_batch(batch)
            self._live().roll_and_retain()
        self._stop()
        self._no_orphan_in(Kept.of(self.medium))
        written = self._written(self._take_in())
        assert written in ([], [(at, value) for _, at, value in batch])
        self._reach(f"a batch cut {'with its record whole' if written else 'before it'}")
        self._start(None)

    @rule(picks=st.just(range(50)) | st.lists(st.integers(0, 7), min_size=1, max_size=4))
    def deliver(self, picks: Sequence[int]) -> None:
        owed = list(self._live().owed)
        told = {pick % len(owed): owed[pick % len(owed)] for pick in picks} if owed else {}
        names = [NotificationName.of(one) for one in told.values()]
        reports = [ReportedDelivery(name, self.clock.now, ()) for name in names]
        assert self._live().report_delivered(reports) == []
        self._take_in()
        self.owed = [name for name in self.owed if name not in names]
        self.delivered += told.values()

    @rule(config=st.none() | _CONFIGS)
    def restart(self, config: Config | None) -> None:
        self._stop()
        self.clock.now += 1
        self._start(config)

    @rule(versions=st.permutations(THRESHOLDS), then=st.booleans())
    def told_and_changed(self, versions: list[float], *, then: bool) -> None:
        """An alert opens and everybody was told; then its version ends, by another or by none."""
        rest = {name: held for name, held in self._config().items() if name != "a"}
        self.restart({**rest, "a": versions[0]})
        for _ in range(3):
            self.append({"x": 0.9})
        self.deliver(range(50))
        self.restart({**rest, "a": versions[1]} if then else rest)

    @rule()
    def read_it_all(self) -> None:
        """A start that replays every retained segment: the first snapshot it takes a life from
        is the oldest there is."""
        self._reach("a full read")
        again = copied(self.medium)
        with self._opened(again, None, full_read=True) as restarted:
            self._agrees(restarted)
            assert self._within_the_ttl(restarted) == self._within_the_ttl(self._live())

    @rule(
        threshold=st.sampled_from(THRESHOLDS),
        other=st.sampled_from(THRESHOLDS),
        values=st.lists(st.sampled_from(VALUES), max_size=4),
    )
    def an_edit_undone(self, threshold: float, other: float, values: list[float]) -> None:
        """The weak check goes out, gets another version, and then the one that was out again,
        with or without what it raised at in the hot tail."""
        rest = {name: held for name, held in self._config().items() if name != WEAK}
        self.restart({**rest, WEAK: threshold})
        self.append({"x": POISON})
        self.restart({**rest, WEAK: other})
        for value in values:
            self.append({"x": value})
        self.restart({**rest, WEAK: threshold})

    @rule(versions=st.permutations(THRESHOLDS), drop=st.booleans())
    def out_and_changed(self, versions: list[float], *, drop: bool) -> None:
        """The weak check fires and then raises; the next start has another version. Then again,
        and the next has none; and again with none, and no alert was open."""
        rest = {name: held for name, held in self._config().items() if name != WEAK}
        first, other, second, third = versions
        for threshold, value, then in (
            (first, 0.9, {WEAK: other}),
            (second, 0.9, {}),
            (third, 0.1, {}),
        ):
            self.restart({**rest, WEAK: threshold})
            for _ in range(3):
                self.append({"x": value})
            self.append({"x": POISON})
            if drop:
                self.drop("x")
            self.restart({**rest, **then})

    # The first write is the start's record, and the others come after it.
    @rule(
        config=_CONFIGS,
        then=st.none() | _CONFIGS,
        write=st.just(1) | st.integers(1, 9),
        torn=st.booleans(),
        same=st.booleans(),
    )
    def crash_in_a_start(
        self, config: Config, then: Config | None, write: int, *, torn: bool, same: bool
    ) -> None:
        """A start is cut at a write, and the next has the same checks or others."""
        if config == self._config():  # it would write nothing, so there is nothing to cut
            config = {} if config else {WEAK: 0.4}
        self._stop()
        self.clock.now += 1
        self.medium.fail_after(write, torn=torn)
        with contextlib.suppress(SimulatedCrash):
            self._opened(self.medium, config).close()
        self.medium = self.medium.crash()
        self._no_orphan_in(Kept.of(self.medium))
        self._take_in_a_start(config, cut=True)
        self.clock.now += 1
        self._start(config if same else then)

    @rule(config=_CONFIGS, then=_CONFIGS, moves=_MOVES, torn=st.booleans())
    def crash_before_and_after_each_record(
        self, config: Config, then: Config, moves: dict[str, float], *, torn: bool
    ) -> None:
        """Of a start and of a batch: at the write of the record, and at the one after it."""
        for write in (1, 2):
            self.crash_in_a_start(config, then, write, torn=torn, same=True)
            self.crash_in_a_batch(moves, write, torn=torn)

    # Once a segment is closed, or there would seldom be one to compact.
    @rule()
    def compact(self) -> None:
        self._say_again()
        if compact_inline(self._live()) is not None:
            self._reach("a compaction")
        self._take_in()

    @rule()
    def forget(self) -> None:
        """Every closed segment but the newest goes past the TTL. The hosts go on: each says
        its value again, so no series is dropped."""
        if not self.lives:  # then none would be older than the log
            self.restart({WEAK: 0.4})
        for _ in range(2):  # as the newest one stays whatever its age
            self.clock.now += TTL
            self._say_again()
            self._live().roll_and_retain()
            self._take_in()

    def _say_again(self) -> None:
        """Enough batches of the values there are that the log rolls."""
        for _ in range(4):
            values = {host: value for host, (value, _) in self.newest.items()}
            self.append(values or {"x": 0.1})

    # --- what holds after each -----------------------------------------------------------

    @invariant()
    def the_store_is_the_model_and_a_restart_is_the_store(self) -> None:
        if self.store is None:
            return  # nothing started yet
        self.owed.sort(key=_order)
        live = restart_tools.snapshot_now(self.store)
        self._agrees(self.store)
        kept = Kept.of(self.medium)
        assert kept.in_force == kept.in_force_by_audit == live.definitions
        assert _open_by_audit(kept.audit) == self._open()
        if any(life.lsn < kept.first.lsn for life in self.lives.values()):
            self._reach("a check in force whose definition is no longer in the log")
        again = copied(self.medium)
        before = files(again)
        with self._opened(again, None) as restarted:
            self._agrees(restarted)
            assert self._within_the_ttl(restarted) == self._within_the_ttl(self.store)
        assert files(again) == before  # the audit is one of them

    def _within_the_ttl(self, store: TimeSeriesStore) -> Snapshot:
        """The store's snapshot, without the values that a start lets go of and a store that
        goes on has until it rolls. No check may lean on one: that is why none is given to a
        check that begins."""
        snapshot = restart_tools.snapshot_now(store)
        kept = {
            series_id: newest
            for series_id, newest in snapshot.newest_samples.items()
            if newest[0].timestamp >= self.clock.now - TTL
        }
        if len(kept) < len(snapshot.newest_samples):
            self._reach("a store that has a value a start lets go of")
        return replace(snapshot, newest_samples=kept)

    def _agrees(self, store: TimeSeriesStore) -> None:
        assert [NotificationName.of(one) for one in store.owed] == self.owed
        told = _Told()
        for one in (*self.delivered, *store.owed):
            told.take(one)
        # No orphaned alert at a receiver either: each it holds open is one of these.
        assert told.alerts() == self._open()

        identities = {
            name: f"{name}@{_version(name, i.threshold)}" for name, i in self.lives.items()
        }
        out = [(identities[n], life.out) for n, life in self.lives.items() if life.out is not None]
        quarantined = [(q.projection, q.lsn) for q in store.quarantined]
        assert [(c.identity, at) for c, at in quarantined if isinstance(c, Check)] == out
        assert len(quarantined) == len(out)
        assert [problem.subject for problem in store.problems()] == [one for one, _ in out]
        snapshot = restart_tools.snapshot_now(store)
        assert {
            (identity, group)
            for identity, group, _, state in snapshot.open_alerts.decided
            if state is Alert.State.FIRING
        } == self._open()
        # Nor is anything kept of a life that is over.
        since = {identities[name]: life.lsn for name, life in self.lives.items()}
        assert [
            (identity, lsn)
            for identity, _, lsn, _ in snapshot.open_alerts.decided
            if identity not in since or lsn < since[identity]
        ] == []
        # A section of each that is well, which begins with how many series it follows.
        assert {
            identity: int.from_bytes(section[:4], "little")
            for identity, section in snapshot.checks.items()
        } == {
            identities[name]: len(self.hosts)
            for name, life in self.lives.items()
            if life.out is None
        }
        assert list(snapshot.definitions) == sorted(self.lives)
        assert {
            name: (entry.event.identity, entry.lsn) for name, entry in snapshot.definitions.items()
        } == {name: (identities[name], life.lsn) for name, life in self.lives.items()}

    @override
    def teardown(self) -> None:
        if self.store is not None:
            self.store.close()
            verify_log(self.medium)


ChecksComeAndGo.TestCase.settings = settings(
    max_examples=examples(40), stateful_step_count=20, deadline=None
)
TestChecksComeAndGo = ChecksComeAndGo.TestCase


def test_a_walk_goes_through_every_moment_the_machine_is_for() -> None:
    """The machine's own steps in an order written by hand. A run of drawn ones misses a rare
    moment now and then, and a fixed seed does not help: Hypothesis draws from the constants of
    the code under test too, so any change there gives other examples."""
    ChecksComeAndGo.reached.clear()
    walk = ChecksComeAndGo()
    every = {"a": 0.6, "a-b": 0.8, "b": 0.6}

    def quiet() -> None:
        walk.append({"x": 0.1, "y": 0.1})

    steps: list[Callable[[], object]] = [
        # Defined with no host there; then over values above their thresholds.
        lambda: walk.first({"a": 0.6}, {"x": 0.9, "y": 0.9}),
        lambda: walk.restart({"a": 0.6, "a-b": 0.8, "b": 0.4}),
        # The versions end with an alert, a debounce or nothing open: another one, then none.
        lambda: walk.append({"x": 0.9}),
        lambda: walk.restart({"a": 0.2, "a-b": 0.4, "b": 0.6}),
        lambda: walk.restart({"a": 0.6, "a-b": 0.4, "b": 0.6}),
        lambda: walk.append({"x": 0.9}),
        lambda: walk.restart({}),
        lambda: walk.restart(every),
        lambda: walk.restart({}),
        lambda: walk.told_and_changed([0.2, 0.6, 0.4, 0.8], then=True),
        lambda: walk.told_and_changed([0.2, 0.6, 0.4, 0.8], then=False),
        # The weak check goes out and is changed or removed, its alert open or not.
        lambda: walk.out_and_changed([0.6, 0.8, 0.4, 0.2], drop=False),
        lambda: walk.out_and_changed([0.6, 0.8, 0.4, 0.2], drop=True),
        lambda: walk.append({"x": 0.1}),
        lambda: walk.an_edit_undone(0.4, 0.6, [0.9, 0.1]),
        lambda: walk.an_edit_undone(0.4, 0.6, []),
        # An operator's drops: an alert, a debounce, nothing open.
        lambda: walk.restart({"a": 0.6}),
        lambda: walk.append({"x": 0.9}),
        lambda: walk.drop("x"),
        lambda: walk.restart({"a": 0.8}),
        lambda: walk.append({"x": 0.9}),
        lambda: walk.drop("x"),
        lambda: walk.append({"x": 0.1}),
        lambda: walk.drop("x"),
        # The TTL's: the same three.
        quiet,
        lambda: walk.restart({"a": 0.6}),
        lambda: walk.one_host_goes_silent("x", 0.9, 1, None),
        lambda: walk.one_host_alone("y", [0.1] * 6),  # and the log has rolled
        lambda: walk.restart({"a": 0.8}),
        lambda: walk.one_host_goes_silent("x", 0.9, 1, {"a": 0.8}),
        lambda: walk.one_host_alone("y", [0.1] * 6),
        lambda: walk.one_host_goes_silent("x", 0.1, 1, None),
        lambda: walk.one_host_alone("y", [0.1] * 6),
        # Cuts, a compaction, and a definition that the log has forgotten.
        lambda: walk.crash_before_and_after_each_record(
            {"a": 0.2}, {"a": 0.6}, {"x": 0.9}, torn=False
        ),
        lambda: walk.crash_before_and_after_each_record(every, {}, {"x": 0.9}, torn=True),
        lambda: walk.one_host_alone("y", [0.1, 0.9, 0.1, 0.9, 0.1, 0.9]),
        walk.compact,
        walk.forget,
        walk.read_it_all,
    ]
    try:
        for step in steps:
            step()
            walk.the_store_is_the_model_and_a_restart_is_the_store()
    finally:
        walk.teardown()
    reached = ChecksComeAndGo.reached.keys()
    assert (REACHED - reached, reached - REACHED) == (set(), set())
