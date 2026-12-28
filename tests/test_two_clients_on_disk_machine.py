"""Two clients that report bundles to a store on a disk, over its whole life: samples, rolls,
compaction, retention, deliveries, kills and restarts between their steps.

What a bundle is worth is `Model` of tests/test_two_clients_machine.py, the same plain list of
the facts written; here the store is asked, and a client knows only what the audit says. It
reads that up to some entry, which may be an old one, and reports what it wants. Its answer
comes or is lost; a bundle ever sent may arrive again at any later step, also after a kill, or
the kill comes as it is taken in, at any system call.

What the checks decide is the rule in words. A check has no debounce and one alert for each
host, so it fires for a host whose newest sample since the check's definition is above its
threshold. That gives every alert opened and resolved, at the LSN of the sample that did it,
and so also that none is decided by a sample written before the definition of its check. Each
version that ends is closed at the LSN of the fact that ends it.

After each step: the store answers as the model says, and a start on the files it has now is
the same store and writes nothing.
"""

import copy
import tempfile
from collections import Counter
from collections.abc import Callable, Sequence
from contextlib import suppress
from dataclasses import dataclass, field
from functools import partial
from pathlib import Path
from typing import Any, ClassVar, override

from hypothesis import currently_in_test_context, event, settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, precondition

from gregoreo.facts.domain import CheckDefined, SampleAppended, SeriesDefined
from gregoreo.facts.domain.audit import (
    AuditEntry,
    CheckDefinedEntry,
    CheckRemovedEntry,
    TransitionEntry,
)
from gregoreo.facts.domain.bundle import Bundle, BundleRefusal
from gregoreo.facts.domain.delivery import NotificationName, ReportedDelivery
from gregoreo.facts.infrastructure.disk_medium import DiskMedium, FileOps
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest.application.config import Retention
from gregoreo.verify import verify_log
from tests.bundling import end_of, on_disk
from tests.disk_faults import CachingOps, Unsynced
from tests.drawn_types import initialize, rule
from tests.hypothesis_profiles import examples
from tests.owed_tools import in_audit, in_store
from tests.reported_kinds import DEFINED, LOG_ID, define, refused, remove
from tests.shard_starts import Shard
from tests.stores import compact_inline, events_from, log_of
from tests.test_two_clients_machine import Model, Written

NAMES = ("hot", "new", "up")
THRESHOLDS = (0.5, 1.5, 2.5)
VALUES = (0.0, 1.0, 2.0, 3.0)
HOSTS = ("a", "b")
TTL = 1_000
SEGMENT = 900
"""A segment has room for a bundle or two, or for some batches."""
FIRST = 29


def _definition(name: str, threshold: float) -> bytes:
    return (
        f'{{"debounce":null,"independent_by":["host"],"matcher":{{"__name__":"m"}},'
        f'"max_gap":null,"name":"{name}","resolve_debounce":null,"semantics":1,'
        f'"threshold":{threshold},"type":"threshold"}}'
    ).encode()


CONTENTS = {name: [_definition(name, each) for each in THRESHOLDS] for name in NAMES}
THRESHOLD_OF = {c: t for name in NAMES for c, t in zip(CONTENTS[name], THRESHOLDS, strict=True)}


def _name(report: Bundle.Report) -> str:
    if report.kind is not DEFINED:
        return report.content.decode()
    [name] = [name for name in NAMES if report.content in CONTENTS[name]]
    return name


type Row = tuple[dict[str, str], int, float]
type Told = tuple[str, str | None, int, bool]
"""A notification: the check's identity, the host (None: a closing), the LSN, whether it fires."""


@dataclass
class _Life:
    identity: str
    threshold: float
    lsn: int
    # The hosts that fire, by the newest sample since the definition.
    firing: set[str] = field(default_factory=set)


@dataclass
class _Client:
    """What it read of the audit: so many entries."""

    read: int = 0


@dataclass
class _Sent:
    client: int
    bundle: Bundle
    accepted: bool = False
    # Of an answer that never came nobody can say whether it was accepted.
    arrived: bool = False


REACHED = {
    "accepted: a first definition",
    "accepted: a redefinition",
    "accepted: a removal",
    "accepted: written in part",
    "accepted: nothing to write",
    "refused: 15",
    "refused: 19",
    "refused: read beyond the end of the log",
    "a client that lags behind the audit",
    "a bundle again, after its answer",
    "a bundle again, after another change",
    "a bundle again, after a kill",
    "a bundle again that never arrived",
    "a bundle over a value above the threshold",
    "a bundle that ends a version whose alert is open",
    "a bundle that ends a version whose alert was delivered",
    "a closing in the place of what was owed",
    "a bundle right after a sample, and a sample right after it",
    "a bundle into a full segment",
    "a bundle right after a roll",
    "a definition no longer in the log",
    "a definition no longer in the log replaced",
    "a version back that ended before",
    "a roll",
    "a compaction",
    "a segment gone",
    "delivered",
    "a kill in a bundle, all of it there",
    "a kill in a bundle, nothing of it there",
    "a kill in a batch",
    "a restart",
}


class TwoClientsOnDisk(RuleBasedStateMachine):
    # Over the examples of a run, for the tests of the reach below.
    reached: ClassVar[Counter[str]] = Counter()

    def __init__(self) -> None:
        super().__init__()
        self.directory = tempfile.TemporaryDirectory()
        self.boots = 0
        self.ops = CachingOps(self._root())
        self.now = 1_000_000
        self.shard = self._start(self.ops.root, self.ops)
        self.model, self.sent = Model(_name), list[_Sent]()
        self.clients = (_Client(), _Client())
        self.lives: dict[str, _Life] = {}
        self.owed: list[Told] = []
        self.told: list[Told] = []  # every notification there was
        self.were: set[bytes] = set()
        self.delivered: set[tuple[str, str | None]] = set()
        self.audited: list[AuditEntry] = []  # as it was at the last step
        self.hosts: dict[int, str] = {}  # by the id of the series
        self.killed_at: int | None = None
        self.newest: dict[str, float] = {}
        self.after = ""  # what the last step wrote

    def _reach(self, what: str) -> None:
        TwoClientsOnDisk.reached[what] += 1
        if currently_in_test_context():  # not in the walk below
            event(what)

    def _root(self) -> Path:
        self.boots += 1
        return Path(self.directory.name) / str(self.boots)

    def _start(self, data: Path, ops: FileOps) -> Shard:
        shard = Shard(data, segment_size=SEGMENT, retention=Retention(TTL))
        shard.now = self.now
        try:
            shard.start(None, ops=ops)
        except BaseException:
            shard.stop()
            raise
        return shard

    def segments(self) -> list[tuple[int, int]]:
        return [(one.start, one.end) for one in log_of(self.shard.store).segments()]

    # --- a client ---------------------------------------------------------------------------

    @staticmethod
    def _view(read: list[AuditEntry]) -> tuple[dict[str, int], int]:
        """What is in force by these entries of the audit, and up to where they go."""
        held: dict[str, int] = {}
        for entry in read:
            match entry:
                case CheckDefinedEntry(lsn=lsn, defined=defined):
                    held[defined.check] = lsn
                case CheckRemovedEntry(lsn=lsn, check=check) if held.get(check) != lsn:
                    del held[check]  # else it is the version that the definition at `lsn` ended
                case _:
                    pass
        # A definition and the closing at its LSN are one step of the log: all of it was read.
        return held, max((entry.lsn for entry in read), default=0)

    @rule(
        data=st.data(),
        client=st.integers(0, 1),
        lag=st.sampled_from([0, 0, 0, 1, 3, 9]),
        names=st.lists(st.sampled_from(NAMES), min_size=1, max_size=3, unique=True),
        arrives=st.booleans(),
    )
    def report(
        self, data: st.DataObject, client: int, lag: int, names: list[str], *, arrives: bool
    ) -> None:
        # A removal, None, as often as another version.
        wanted = {name: data.draw(st.sampled_from([*THRESHOLDS, None, None])) for name in names}
        self.reports(client, lag, wanted, arrives=arrives)

    def reports(
        self, client: int, lag: int, wanted: dict[str, float | None], *, arrives: bool = True
    ) -> _Sent:
        """By what it read of the audit, but for the last `lag` entries. It has nothing to remove
        where it read of nothing in force, and defines."""
        audit = list(self.shard.store.audit())
        who = self.clients[client]
        who.read = max(who.read, len(audit) - lag)
        # It may have stopped between the two entries of one LSN, and reads on to the next.
        while 0 < who.read < len(audit) and audit[who.read].lsn == audit[who.read - 1].lsn:
            who.read += 1
        if who.read < len(audit):
            self._reach("a client that lags behind the audit")
        held, read_up_to = self._view(audit[: who.read])
        reports = []
        for name, threshold in wanted.items():
            known = held.get(name, 0)
            if threshold is None and known:
                reports.append(remove(name, known))
            else:
                content = _definition(name, THRESHOLDS[0] if threshold is None else threshold)
                reports.append(define(content, known))
        sent = _Sent(client, Bundle(self.shard.store.log_id, read_up_to, tuple(reports)))
        self.sent.append(sent)
        if arrives:
            self._arrives(sent)
        return sent

    @rule(name=st.sampled_from(NAMES), versions=st.permutations(THRESHOLDS))
    def one_overtakes_the_other(self, name: str, versions: list[float]) -> None:
        """Both decide about one check from the same audit, and the one whose bundle comes second
        is told of the first. Then the first bundle comes again."""
        second = self.reports(1, 0, {name: versions[0]}, arrives=False)
        first = self.reports(0, 0, {name: versions[1]})
        self._arrives(second)
        self._arrives(first)
        self.reports(1, 0, {name: versions[2]})
        self._arrives(first)

    @rule(names=st.permutations(NAMES), threshold=st.sampled_from(THRESHOLDS))
    def something_ends_that_a_client_did_not_read_of(
        self, names: list[str], threshold: float
    ) -> None:
        gone, new, _ = names
        self.reports(0, 0, {gone: threshold})
        self.reports(0, 0, {new: None})
        self.reports(1, 0, {new: threshold}, arrives=False)
        late = self.sent[-1]
        self.reports(0, 0, {gone: None})
        self._arrives(late)
        self.reports(1, 0, {gone: threshold})  # the same bytes, or it was not there to remove

    @precondition(lambda self: self.sent)
    @rule(pick=st.integers(0, 50), which=st.sampled_from(["any", "accepted", "on its way"]))
    def again(self, pick: int, which: str) -> None:
        those = {
            "any": self.sent,
            "accepted": [one for one in self.sent if one.accepted],
            "on its way": [one for one in self.sent if not one.arrived],
        }[which]
        one = (those or self.sent)[pick % len(those or self.sent)]
        if not one.arrived:
            self._reach("a bundle again that never arrived")
        elif one.accepted:
            self._reach("a bundle again, after its answer")
            names = {_name(report) for report in one.bundle.reports}
            if self.model.news({*names}, max(one.bundle.read_up_to, self._written(one))):
                self._reach("a bundle again, after another change")
            if self.killed_at is not None and self._written(one) < self.killed_at:
                self._reach("a bundle again, after a kill")
        self._arrives(one)

    def _written(self, sent: _Sent) -> int:
        """The LSN of the newest fact of this bundle, 0 if it wrote none that is known."""
        contents = {
            (_name(r), r.content if r.kind is DEFINED else None) for r in sent.bundle.reports
        }
        return max(
            (
                fact.lsn
                for fact in self.model.facts
                if (fact.name, fact.content) in contents and fact.lsn > sent.bundle.read_up_to
            ),
            default=0,
        )

    @rule(name=st.sampled_from(NAMES))
    def report_what_was_read_in_a_longer_log(self, name: str) -> None:
        beyond = end_of(self.shard.store) + 1
        report = define(CONTENTS[name][0])
        self._arrives(_Sent(1, Bundle(self.shard.store.log_id, beyond, (report,))))

    def _judged(self, bundle: Bundle) -> tuple[list[tuple[int, int, int]], list[Any]]:
        """By the model: the refusals, or the LSN of each report, None to be written."""
        as_there = Bundle(LOG_ID, bundle.read_up_to, bundle.reports)
        return self.model.verdict(as_there, end_of(self.shard.store))

    def _expected(self, bundle: Bundle, answers: list[Any]) -> list[Written]:
        """The facts of a bundle that passes, each where it lies."""
        at, facts = end_of(self.shard.store) + FIRST, []
        in_force = self.model.in_force(at)
        for report, answer in zip(bundle.reports, answers, strict=True):
            if answer is not None:
                continue
            name = _name(report)
            cited = (in_force[name].lsn,) if name in in_force else ()
            content = report.content if report.kind is DEFINED else None
            facts.append(Written(at, name, content, cited))
            # A removal's name, and a version of 16 digits, each with its length.
            own = 2 + 2 + len(name) + 2 + 16 if content is None else 2 + 2 + len(content)
            at += own + 8 * len(cited)
        return facts

    def _arrives(self, sent: _Sent) -> Sequence[int | BundleRefusal]:
        """It is judged, and all that comes of it is as the model says. Returns the answer."""
        store, bundle = self.shard.store, sent.bundle
        refusals, answers = self._judged(bundle)
        facts = [] if refusals else self._expected(bundle, answers)
        beyond = bundle.read_up_to > end_of(store)
        segments, calls = self.segments(), len(self.ops.calls)
        answer = self.told_of(sent.client, bundle)
        # What writes nothing asks nothing of the disk.
        assert (len(self.ops.calls) == calls) == (not facts)
        sent.arrived = True
        if refusals:
            found = tuple(one for one in answer if isinstance(one, BundleRefusal))
            assert len(found) == len(answer)
            assert refused(found) == refusals
            for _, code, _ in refusals:
                self._reach(
                    "refused: read beyond the end of the log" if beyond else f"refused: {code}"
                )
            return answer
        lsns = iter(fact.lsn for fact in facts)
        assert answer == tuple(next(lsns) if one is None else one for one in answers)
        # The rule's end: a bundle accepted once writes nothing more.
        assert not (sent.accepted and facts)
        if not facts:
            self._reach("accepted: nothing to write")
        elif len(facts) < len(answers):
            self._reach("accepted: written in part")
        sent.accepted = True
        if facts:
            if segments[-1][1] - segments[-1][0] >= SEGMENT:
                self._reach("a bundle into a full segment")
            if self.after == "a roll":
                self._reach("a bundle right after a roll")
        assert self.segments()[:-1] == segments[:-1]  # it never rolls
        self._take_in(facts)
        self.after = f"{self.after}, a bundle" if self.after == "a sample" else "a bundle"
        return answer

    # How a client's reports come to the store, here by themselves.

    def told_of(self, client: int, bundle: Bundle) -> Sequence[int | BundleRefusal]:  # noqa: ARG002
        """What this client is answered."""
        return self.shard.store.report_bundle(bundle)

    def sampled(self, rows: Sequence[Row]) -> None:
        self.shard.store.append_batch(rows)

    def _take_in(self, facts: list[Written]) -> None:
        """The facts of a bundle that is in the log: what they say of the checks."""
        for fact in facts:
            ended = self.lives.pop(fact.name, None)
            if ended is not None:
                self._ends(ended, fact)
            if fact.content is not None:
                kind = "a redefinition" if ended else "a first definition"
                self._reach(f"accepted: {kind}")
                threshold = THRESHOLD_OF[fact.content]
                if any(value > threshold for value in self.newest.values()):
                    self._reach("a bundle over a value above the threshold")
                if fact.content in self.were:
                    self._reach("a version back that ended before")
                self.were.add(fact.content)
                identity = CheckDefined.of(fact.content, 0).identity
                self.lives[fact.name] = _Life(identity, threshold, fact.lsn)
            self.model.facts.append(fact)

    def _ends(self, ended: _Life, fact: Written) -> None:
        if fact.content is None:
            self._reach("accepted: a removal")
        if ended.firing:
            self._reach("a bundle that ends a version whose alert is open")
        if any((ended.identity, host) in self.delivered for host in ended.firing):
            self._reach("a bundle that ends a version whose alert was delivered")
        left = [one for one in self.owed if one[0] != ended.identity]
        if len(left) < len(self.owed):
            self._reach("a closing in the place of what was owed")
        if ended.lsn < self.segments()[0][0]:
            self._reach("a definition no longer in the log replaced")
        self.owed = left
        self._decide((ended.identity, None, fact.lsn, False))

    def _decide(self, one: Told) -> None:
        self.owed.append(one)
        self.told.append(one)

    # --- the shard's other steps ------------------------------------------------------------

    @initialize(values=st.dictionaries(st.sampled_from(HOSTS), st.sampled_from(VALUES)))
    def first(self, values: dict[str, float]) -> None:
        if values:
            self.sample(values)

    @rule(values=st.dictionaries(st.sampled_from(HOSTS), st.sampled_from(VALUES), min_size=1))
    def sample(self, values: dict[str, float]) -> None:
        if self.after == "a sample, a bundle":
            self._reach("a bundle right after a sample, and a sample right after it")
        rows, segments = self._rows(values), self.segments()
        self.sampled(rows)
        self._take_in_samples(segments[-1][1], len(rows))
        self.after = "a sample"
        now = self.segments()
        if now[-1][0] != segments[-1][0]:
            self._reach("a roll")
            self.after = "a roll"
        if now[0] != segments[0]:
            self._reach("a segment gone")

    def _rows(self, values: dict[str, float]) -> list[Row]:
        self.now += 1
        self.shard.now = self.now
        return [({"__name__": "m", "host": h}, self.now, v) for h, v in sorted(values.items())]

    def _take_in_samples(self, since: int, count: int | None) -> None:
        """What the log has from `since` on, read back; `count` samples, if that is known."""
        new = [e for e in events_from(log_of(self.shard.store), since)]
        for entry in new:
            if isinstance(entry.event, SeriesDefined):
                self.hosts[entry.event.series_id] = dict(entry.event.labels.pairs)["host"]
        samples = [entry for entry in new if isinstance(entry.event, SampleAppended)]
        assert count is None or len(samples) == count
        for entry in samples:
            assert isinstance(entry.event, SampleAppended)
            host, value = self.hosts[entry.event.series_id], entry.event.sample.value
            self.newest[host] = value
            for life in self.lives.values():
                fires = value > life.threshold
                if fires != (host in life.firing):
                    (life.firing.add if fires else life.firing.discard)(host)
                    self._decide((life.identity, host, entry.lsn, fires))

    @rule(
        name=st.sampled_from(NAMES),
        versions=st.permutations([*THRESHOLDS, None]),
        told=st.booleans(),
    )
    def between_two_samples(self, name: str, versions: list[float | None], *, told: bool) -> None:
        """A version fires, whether anybody is told of it or not; it ends, over a value above
        most thresholds; and a sample follows."""
        for wanted in versions:
            self.reports(0, 0, {name: wanted})
            self.sample({"a": 3.0})
            if told:
                self.deliver(some=False)
                self.sample({"a": 3.0})

    @rule(values=st.lists(st.sampled_from(VALUES), min_size=6, max_size=12))
    def many_samples(self, values: list[float]) -> None:
        """Enough that the log rolls, or twice; and a segment to compact goes."""
        for value in values:
            self.sample({"a": value, "b": value})
        self.compact()

    def compact(self) -> None:
        if compact_inline(self.shard.store) is not None:
            self._reach("a compaction")
            self.after = ""

    @rule()
    def forget(self) -> None:
        """What is closed goes past the TTL; both hosts go on with the value they had."""
        for _ in range(2):  # the newest closed segment stays whatever its age
            self.now += TTL
            for _ in range(9):
                self.sample({host: self.newest.get(host, 0.0) for host in HOSTS})

    @rule(some=st.booleans())
    def deliver(self, *, some: bool) -> None:
        owed = in_store(self.shard.store)
        names = owed[:1] if some else owed
        if not names:
            return
        self._reach("delivered")
        reports = [ReportedDelivery(name, self.now, ()) for name in names]
        assert self.shard.store.report_delivered(reports) == []
        gone = [self._name_of(name) for name in names]
        self.delivered |= {
            (identity, host)
            for identity, host, lsn, fires in self.owed
            if fires and (identity, host, lsn) in gone
        }
        self.owed = [one for one in self.owed if one[:3] not in gone]
        self.after = ""

    @staticmethod
    def _name_of(name: NotificationName) -> tuple[str, str | None, int]:
        host = None if name.group is None else dict(name.group.pairs)["host"]
        return f"{name.check}@{name.version}", host, name.lsn

    @rule()
    def restart(self) -> None:
        self._reach("a restart")
        self.shard.stop()
        self._boot(writeback=False)

    def _boot(self, *, writeback: bool) -> None:
        self.ops = CachingOps(self._root(), seed=self.ops.crash(writeback=writeback))
        self.shard = self._start(self.ops.root, self.ops)
        self.killed_at = end_of(self.shard.store)
        self.after = ""

    def _killed(self, call: int, act: Callable[[], object], *, torn: bool, writeback: bool) -> bool:
        """`act`, with the power cut at a call of it; whether it was."""
        self.ops.fail_after(call, torn=torn)
        with suppress(OSError):
            act()
            assert self.ops.failure_pending, "an answer, though the power was cut before it"
        cut = not self.ops.failure_pending
        with suppress(OSError, RuntimeError):
            self.shard.stop()
        self._boot(writeback=writeback)
        return cut

    @rule(
        client=st.integers(0, 1),
        wanted=st.dictionaries(
            st.sampled_from(NAMES), st.sampled_from([*THRESHOLDS, None]), min_size=1
        ),
        call=st.integers(1, 6),
        torn=st.booleans(),
        writeback=st.booleans(),
    )
    def kill_in_a_bundle(
        self,
        client: int,
        wanted: dict[str, float | None],
        call: int,
        *,
        torn: bool,
        writeback: bool,
    ) -> None:
        """The client does not hear whether its bundle passed."""
        sent = self.reports(client, 0, wanted, arrives=False)
        refusals, answers = self._judged(sent.bundle)
        facts = [] if refusals else self._expected(sent.bundle, answers)
        end = end_of(self.shard.store)
        cut = self._killed(
            call,
            lambda: self.told_of(client, sent.bundle),
            torn=torn,
            writeback=writeback,
        )
        there = end_of(self.shard.store) > end
        if facts and there:
            sent.arrived = sent.accepted = True
            self._take_in(facts)
        if facts and cut:
            self._reach(f"a kill in a bundle, {'all' if there else 'nothing'} of it there")

    @rule(
        values=st.dictionaries(st.sampled_from(HOSTS), st.sampled_from(VALUES), min_size=1),
        call=st.integers(1, 12),
        torn=st.booleans(),
        writeback=st.booleans(),
    )
    def kill_in_a_batch(
        self, values: dict[str, float], call: int, *, torn: bool, writeback: bool
    ) -> None:
        rows, end = self._rows(values), end_of(self.shard.store)
        if self._killed(call, lambda: self.sampled(rows), torn=torn, writeback=writeback):
            self._reach("a kill in a batch")
        self._take_in_samples(end, None)

    # --- what holds after each -----------------------------------------------------------------

    @invariant()
    def the_store_is_the_model(self) -> None:
        store = self.shard.store
        assert [(e.event.check, e.lsn, e.event.definition, e.context) for e in store.defined()] == [
            (name, fact.lsn, fact.content, fact.cited)
            for name, fact in sorted(self.model.in_force(1 << 60).items())
        ]
        assert (store.quarantined, store.problems()) == ((), ())
        # By the LSN, closings first, then by the identity and the host.
        self.owed.sort(key=lambda one: (one[2], one[1] is not None, one[0], one[1] or ""))
        assert [self._name_of(name) for name in in_store(store)] == [one[:3] for one in self.owed]
        if any(life.lsn < self.segments()[0][0] for life in self.lives.values()):
            self._reach("a definition no longer in the log")

    @invariant()
    def the_audit_only_grows_and_says_what_was_decided(self) -> None:
        audit = list(self.shard.store.audit())
        # So what a client read is still the beginning of it.
        assert audit[: len(self.audited)] == self.audited
        self.audited = audit
        told: list[Told] = []
        for entry in audit:
            match entry:
                case TransitionEntry():
                    host = dict(entry.group.pairs)["host"]
                    fires = entry.to_state.value == "firing"
                    told.append((f"{entry.check}@{entry.version}", host, entry.lsn, fires))
                case CheckRemovedEntry():
                    told.append((f"{entry.check}@{entry.version}", None, entry.lsn, False))
                case _:
                    pass
        assert sorted(told, key=str) == sorted(self.told, key=str)
        held, _ = self._view(audit)
        assert held == {name: life.lsn for name, life in self.lives.items()}

    @invariant()
    def a_kill_now_loses_nothing(self) -> None:
        store = self.shard.store
        # The model of the disk is copied, so the live store goes on. Real files from here on.
        after = copy.deepcopy(self.ops)
        after.root = self._root()
        data = after.crash()
        before = on_disk(data)
        again = self._start(data, Unsynced())
        try:
            assert again.store.owed == store.owed
            assert again.store.defined() == store.defined()
            assert list(again.store.audit()) == list(store.audit())
            assert again.snapshot() == self.shard.snapshot()
        finally:
            again.stop()
        assert on_disk(data) == before
        with DiskMedium(data, base_of, ops=Unsynced()) as medium:
            verify_log(medium)
            assert in_audit(medium) == in_store(store)

    @override
    def teardown(self) -> None:
        try:
            self.shard.stop()
        finally:
            self.directory.cleanup()


TwoClientsOnDisk.TestCase.settings = settings(
    max_examples=examples(12), stateful_step_count=25, deadline=None
)
test_two_clients_and_a_store_that_is_killed = TwoClientsOnDisk.TestCase


def test_a_walk_goes_through_every_moment_the_machine_is_for() -> None:
    assert walked(TwoClientsOnDisk()) == REACHED


def walked(walk: TwoClientsOnDisk, *more: Callable[[], object]) -> set[str]:
    """What the machine reaches by its own steps in an order written by hand, a drawn run may
    miss a rare one; and by `more` after them."""
    TwoClientsOnDisk.reached.clear()
    high, low = {"a": 3.0, "b": 0.0}, {"a": 0.0, "b": 0.0}

    def until(what: Callable[[], bool]) -> None:
        for _ in range(40):
            if what():
                return
            walk.sample(low)
        raise AssertionError("never")

    def cut(wanted: dict[str, float | None], call: int) -> None:
        walk.kill_in_a_bundle(0, wanted, call, torn=False, writeback=False)

    def rolled() -> None:
        segments = len(walk.segments())
        until(lambda: len(walk.segments()) > segments)

    steps: list[Callable[[], object]] = [
        lambda: walk.first(high),
        # Right after a sample, over the threshold, and a sample right after it.
        lambda: walk.reports(0, 0, {"hot": 0.5, "up": 1.5}),
        lambda: walk.sample(high),
        # Ends one whose alert is owed; then one whose alert was delivered.
        lambda: walk.reports(0, 0, {"hot": 1.5, "new": 2.5}),
        lambda: walk.sample(high),
        lambda: walk.deliver(some=False),
        lambda: walk.reports(1, 0, {"hot": None, "up": 1.5}),
        lambda: walk.reports(1, 0, {"hot": 0.5}),
        lambda: walk.one_overtakes_the_other("up", [2.5, 0.5, 1.5]),
        lambda: walk.something_ends_that_a_client_did_not_read_of(["up", "hot", "new"], 0.5),
        lambda: walk.reports(1, 3, {"new": 0.5}),
        lambda: walk.report_what_was_read_in_a_longer_log("up"),
        # Beside a roll. Bundles alone fill a segment and do not roll it.
        rolled,
        lambda: walk.reports(0, 0, {"hot": 2.5, "new": 1.5}),
        *(partial(walk.reports, 0, 0, {"hot": t, "new": t}) for t in (0.5, 1.5, 2.5, 0.5)),
        lambda: walk.many_samples([0.0, 3.0] * 5),
        walk.forget,
        lambda: walk.reports(0, 0, {"hot": 1.5}),
        # Cut at the first call of the bundle, and at the sync of the audit: the first is not
        # there and the second is. Then each comes again.
        lambda: cut({"up": 1.5}, 1),
        lambda: walk.again(0, "on its way"),
        lambda: cut({"up": 2.5}, 6),
        lambda: walk.again(len(walk.sent) - 1, "any"),
        lambda: walk.kill_in_a_batch(high, 2, torn=True, writeback=True),
        walk.restart,
        lambda: walk.again(0, "accepted"),
        *more,
    ]
    try:
        for step in steps:
            step()
            walk.the_store_is_the_model()
            walk.the_audit_only_grows_and_says_what_was_decided()
            walk.a_kill_now_loses_nothing()
    finally:
        walk.teardown()
    return set(TwoClientsOnDisk.reached)
