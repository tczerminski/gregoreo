"""The same samples through a `Stream` and through `append_batch` leave the same bytes.

The subject takes frames from clients that hold to the page
(gregoreo/facts/docs/port.md): a series goes with its labels until an acknowledgement
gave its id, then by its id or its labels, as drawn. The twin takes the same samples as
batches, one per frame, with their labels. After every step the two media hold the same
bytes, audit and snapshots included, so a stream adds nothing to what a batch does.

A sender of notifications is a client too: it reports what is owed, what was delivered
already and what never was, and the twin's commands take the same reports. Which of them are
refused is the model's to say.

A client changes the checks too: its bundles go to the twin's `report_bundle` as they are.
What becomes of one is said by the model of tests/test_two_clients_machine.py.

What a client is told is held to a model of the page: which ids are in use, which
alerts are open and what is owed are folded here from the facts of the log, one by one
as they are written (`Told`), not asked of the store.
"""

from collections.abc import Sequence
from dataclasses import dataclass, field, replace
from typing import Any, override

import pytest
from hypothesis import event, settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine

from gregoreo.facts.domain import (
    CheckDefined,
    CheckQuarantined,
    CheckRemoved,
    Delivered,
    DeliveryFailed,
    DeliveryRestored,
    ErrorValue,
    Labels,
    Receipt,
    SampleAppended,
    ScrapingLeaderChanged,
    SeriesDefined,
    SeriesDropped,
    SeriesId,
    port,
)
from gregoreo.facts.domain.bundle import Accepted, Bundle, Refused
from gregoreo.facts.domain.checks import (
    Check,
    Notification,
    SeriesPhase,
    SeriesPhaseChanged,
    canonical,
)
from gregoreo.facts.domain.checks.series_state import SeriesState
from gregoreo.facts.domain.delivery import NotificationName, ReportedDelivery, ReportedFailure
from gregoreo.facts.domain.owed import Owed
from gregoreo.facts.domain.port import (
    Acknowledged,
    BadFrame,
    Block,
    LabelledSamples,
    LabelledSeries,
    ProblemClosed,
    ProblemOpen,
    RefusalCode,
    Samples,
)
from gregoreo.facts.domain.problems import Problem
from gregoreo.facts.domain.scraping import ScrapersConfig
from gregoreo.facts.domain.series import Sample
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from gregoreo.ingest.application.stream import Stream
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests.bundling import end_of
from tests.delivering import Receiver, delivering
from tests.drawn_types import initialize, rule
from tests.hypothesis_profiles import examples
from tests.medium_tools import files
from tests.reported_kinds import DEFINED, LOG_ID, define, refused, remove
from tests.stores import events_from, log_of, open_store_over, with_log
from tests.test_two_clients_machine import Model, Written

POISON = 666.0
SCRAPERS = ScrapersConfig(failover_timeout_ms=6)
RETENTION = Retention(ttl_ms=40, future_margin_ms=4)

type Pairs = tuple[tuple[str, str], ...]
type Sent = tuple[Pairs, int, float]
type Drawn = tuple[str, str, int, float]  # host, sender, time from now, value


class Buggy(Check):
    """One alert per host, over 50; raises on POISON."""

    def __init__(self) -> None:
        super().__init__("buggy", {"__name__": "cpu"}, 50.0, independent_by=["host"])

    @override
    def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
        if sample.value == POISON:
            raise ZeroDivisionError("float division by zero")
        return super().evaluate(current, sample)


class Outbox(Receiver):
    """Takes every notification, or none while `down`."""

    def __init__(self) -> None:
        self.down = False

    @override
    def notify(self, notification: Notification) -> tuple[()]:
        if self.down:
            raise RuntimeError("receiver is down")
        return ()


# A host's series as each sender has it, with the label an exporter left empty and in an
# order of its own: no scraper, replica a or b of a cluster, and three the page refuses.
_REFUSED: dict[str, tuple[RefusalCode, Pairs]] = {
    "lone": (RefusalCode.MISSING_REPLICA_LABEL, (("gregoreo_cluster", "eu"),)),
    "long": (RefusalCode.LABEL_TOO_LONG, (("long", "x" * 256),)),
    "nameless": (RefusalCode.NO_METRIC_NAME, ()),
}


def _labels(host: str, sender: str) -> Pairs:
    pairs: Pairs = (("host", host), ("zone", ""))
    if sender in ("a", "b"):
        pairs = (("__replica__", sender), *pairs, ("gregoreo_cluster", "eu"))
    if sender in _REFUSED:
        pairs = (*pairs, *_REFUSED[sender][1])
    return pairs if sender == "nameless" else (*pairs, ("__name__", "cpu"))


_MISFITS = [
    "an id not given",
    "a replica not given",
    "no replica, a series of a cluster",
    "a replica, a series of no cluster",
]
_HOSTS = ["h0", "h1", "h2"]
_SAMPLES = st.lists(
    st.tuples(
        st.sampled_from(_HOSTS),
        st.sampled_from(["", "a", "a", "b", "b", "lone", "long", "nameless"]),
        st.sampled_from([0, 0, 0, 0, 1, 2, -1, -5, -45, 9]),
        st.sampled_from([10.0, 10.0, 10.0, 10.0, 99.0, 99.0, 99.0, 99.0, POISON]),
    ),
    min_size=1,
    max_size=8,
)
# Whose frame, its samples, whether by id, and how long after the last one: past the
# failover timeout, or past the retention time.
_FRAME = st.tuples(
    st.integers(0, 1),
    _SAMPLES,
    st.sampled_from([True, True, True, False]),
    st.sampled_from([0, 1, 1, 2, 7, 7, 25, 45]),
)


# Whose frame, whether of deliveries or of failures, and the notifications it names.
_REPORT = st.tuples(
    st.integers(0, 1),
    st.booleans(),
    st.lists(
        st.tuples(
            st.sampled_from(["owed", "owed", "owed", "delivered", "never decided"]),
            st.integers(0, 7),
            st.sampled_from([0, 0, 1, 2, 16]),  # receipts; 16 of the longest take two records
        ),
        max_size=5,
    ),
)
_NEVER = NotificationName("buggy", "no version", Labels.of({"host": "h0"}), 0)
_RECEIPT = Receipt("r" * 1_024, "c" * 1_024, "t" * 1_024, "f" * 1_024)
_LOST = ErrorValue("TimeoutError", "nobody answered")


def _check(name: str, threshold: float) -> Check:
    return Check(name, {"__name__": "cpu"}, threshold, independent_by=["host"])


# What a bundle may say of each check: the version the config has, others, one that is no
# definition, and None, its removal. Every sample over 10 fires at the lowest threshold.
_VERSIONS: dict[str, list[bytes | None]] = {
    name: [canonical(first), canonical(_check(name, 5.0)), None, None, b"{}"]
    for name, first in (
        ("buggy", Buggy()),
        ("sound", _check("sound", 50.0)),
        ("new", _check("new", 70.0)),
    )
}
_CHANGE = st.tuples(
    st.sampled_from(["buggy", "sound", "new"]),
    st.sampled_from([0, 0, 0, 1, 1, 1, 2, 3, 4]),
    st.sampled_from([True] * 7 + [False]),
)


def _name_of(report: Bundle.Report) -> str | None:
    if report.kind is not DEFINED:
        return report.content.decode()
    return next((name for name, known in _VERSIONS.items() if report.content in known[:2]), None)


class Told:
    """The page's "state of `ingest`", folded from the log's facts, one by one."""

    def __init__(self) -> None:
        self.problems: dict[int, ProblemOpen] = {}
        self._failing: int | None = None
        self._quarantined: set[str] = set()
        # Per check in force, its firing series and the group each belongs to.
        self._firing: dict[str, dict[int, str]] = {}
        # The name of each alert's opening or closing, in order; then those delivered.
        self._decided: list[NotificationName] = []
        self._delivered: set[NotificationName] = set()
        self._withdrawn: set[NotificationName] = set()  # closed before anybody was told
        self.live: dict[Labels, SeriesId] = {}  # series defined and not dropped
        # `live` as the last batch left it, before the retention its write may have run:
        # what an acknowledgement names.
        self.named: dict[Labels, SeriesId] = {}
        self.given: set[int] = set()

    def _move(self, identity: str, lsn: int, series_id: int, group: str, *, firing: bool) -> None:
        """A series of `group` starts or stops firing; the alert follows the first and last."""
        now = self._firing[identity]
        before = group in now.values()
        if firing:
            now[series_id] = group
        else:
            now.pop(series_id, None)
        if before != (group in now.values()):
            check, _, version = identity.rpartition("@")
            of = Labels.of({"host": group})
            self._decided.append(NotificationName(check, version, of, lsn))

    def _ends(self, name: str, lsn: int) -> None:
        """The version of a check in force ends: its closing takes the place of whatever it
        still had to say, and nothing it does is a problem any more."""
        [identity] = [one for one in self._firing if one.rpartition("@")[0] == name]
        del self._firing[identity]
        self._quarantined.discard(identity)
        for fact in [f for f, told in self.problems.items() if told.problem.subject == identity]:
            del self.problems[fact]
        self._withdrawn.update(one for one in self.waiting if one.identity == identity)
        self._decided.append(NotificationName(name, identity.rpartition("@")[2], None, lsn))

    def fact(self, lsn: int, fact: Any, cause: int | None) -> None:
        match fact:
            case CheckDefined():
                if any(one.rpartition("@")[0] == fact.check for one in self._firing):
                    self._ends(fact.check, lsn)
                self._firing[fact.identity] = {}
            case CheckRemoved():
                self._ends(fact.check, lsn)
            case SeriesDefined(series_id, labels):
                self.live[labels] = series_id
                self.given.add(series_id)
                self.named[labels] = series_id
            case SeriesDropped(series_ids):
                for labels in [x for x, i in self.live.items() if i in series_ids]:
                    series_id = self.live.pop(labels)
                    for identity in self._firing.keys() - self._quarantined:
                        group = dict(labels.pairs)["host"]
                        self._move(identity, lsn, series_id, group, firing=False)
            case SeriesPhaseChanged() if SeriesPhase.FIRING in (fact.from_phase, fact.to_phase):
                assert cause is not None
                [group] = [
                    dict(x.pairs)["host"] for x, i in self.live.items() if i == fact.series_id
                ]
                identity, firing = (
                    f"{fact.check}@{fact.version}",
                    fact.to_phase is SeriesPhase.FIRING,
                )
                if (fact.series_id in self._firing[identity]) != firing:
                    self._move(identity, cause, fact.series_id, group, firing=firing)
            case Delivered(deliveries):
                self._delivered.update(d.name for d in deliveries if d.last)
            case CheckQuarantined(identity, _, at_sample, error, at):
                self._quarantined.add(identity)
                held = len(set(self._firing[identity].values()))
                problem = Problem(lsn, "check_quarantined", identity, lsn, at, error, at_sample)
                self.problems[lsn] = ProblemOpen(problem, held)
            case DeliveryFailed(error=error, at=at):
                self._failing = lsn
                problem = Problem(lsn, "delivery_failed", "deliver", lsn, at, error, None)
                self.problems[lsn] = ProblemOpen(problem, 0)
            case DeliveryRestored():
                assert self._failing is not None
                del self.problems[self._failing]
            case _:
                pass  # no other fact changes what a client is told

    @property
    def waiting(self) -> list[NotificationName]:
        return [name for name in self._decided if name not in self._delivered | self._withdrawn]

    @property
    def owed(self) -> Owed.Summary:
        waiting = [name.lsn for name in self.waiting]
        return Owed.Summary(len(waiting), min(waiting, default=0))

    def named_as(self, how: str, which: int) -> NotificationName:
        """One owed, one delivered already, or one like a decided one and never decided. The
        last also when there is none of the first two."""
        of = {"owed": self.waiting, "delivered": sorted(self._delivered, key=lambda n: n.order)}
        if names := of.get(how):
            return names[which % len(names)]
        like = self._decided[which % len(self._decided)] if self._decided else _NEVER
        changes: list[dict[str, Any]] = [
            {"lsn": like.lsn + 1_000_000},
            {"version": "another"},
            {"check": "another"},
            {"group": None},
            {"group": Labels(())},
        ]
        return replace(like, **changes[which % len(changes)])


@dataclass
class Client:
    """One connection's client: what the acknowledgements gave it, and what it was told."""

    stream: Stream
    count: int = 0
    known: dict[Pairs, tuple[int, int]] = field(default_factory=dict)
    replicas: dict[str, int] = field(default_factory=dict)  # sender -> its number
    problems: dict[int, ProblemOpen] = field(default_factory=dict)
    owed: Owed.Summary | None = None

    def hear(self, answer: Sequence[Any]) -> Acknowledged:
        """Take the frames of one answer to any frame but a bundle."""
        ack = self.hear_of_a_bundle(answer)
        assert isinstance(ack, Acknowledged)
        return ack

    def hear_of_a_bundle(self, answer: Sequence[Any]) -> Any:
        """Take the frames of one answer; each must change what the client knew."""
        *news, ack = answer
        kinds = [ProblemOpen, ProblemClosed, Owed.Summary]
        ranks = [kinds.index(type(frame)) for frame in news]
        assert ranks == sorted(ranks), "a problem that opens, one that closes, what is owed"
        for frame in news:
            match frame:
                case ProblemOpen(problem):
                    assert self.problems.get(problem.id) != frame, "told twice"
                    self.problems[problem.id] = frame
                case ProblemClosed(fact):
                    del self.problems[fact]
                case _:
                    assert isinstance(frame, Owed.Summary)
                    assert self.owed != frame, "told twice"
                    self.owed = frame
        assert sum(isinstance(frame, Owed.Summary) for frame in news) <= 1
        return ack


class StreamIsABatch(RuleBasedStateMachine):
    """Two clients of the subject, one twin, the same clock, checks, receiver and config."""

    def __init__(self) -> None:
        super().__init__()
        self.now = 1_000
        self.outboxes = Outbox(), Outbox()
        self.media = MemoryMedium(), MemoryMedium()
        self.stores: list[TimeSeriesStore] = []

    @initialize(scrapers=st.sampled_from([SCRAPERS, SCRAPERS, None]))
    def start(self, scrapers: ScrapersConfig | None) -> None:
        self.scrapers = scrapers
        self.told, self.model = Told(), Model(_name_of)
        self.seen = -1  # the newest fact folded
        self._open()

    def _open(self) -> None:
        for medium, outbox in zip(self.media, self.outboxes, strict=True):
            log = LogWriter(medium, 512, new_log_id=lambda: bytes(16))
            store = delivering(
                open_store_over(
                    log,
                    [Buggy(), _check("sound", 50.0)],
                    lambda: self.now,
                    retention=RETENTION,
                    scrapers=self.scrapers,
                ),
                outbox,
                lambda: self.now,
            )
            self.stores.append(with_log(store, log, medium))
        self.clients = [Client(Stream(self.stores[0])) for _ in range(2)]
        self._fold()

    def _fold(self) -> list[Any]:
        """The facts the last step wrote, taken into `told`; the media are the same."""
        subject, twin = self.media
        assert files(subject) == files(twin)
        self.told.named = dict(self.told.live)
        new = list(events_from(log_of(self.stores[1]), self.seen + 1))
        for r in new:
            self.told.fact(r.lsn, r.event, r.cause)
            match r.event:
                case CheckDefined(check=name, definition=definition):
                    self.model.facts.append(Written(r.lsn, name, definition, r.context))
                case CheckRemoved(check=name):
                    self.model.facts.append(Written(r.lsn, name, None, r.context))
                case _:
                    pass
            self.seen = r.lsn
        return [r.event for r in new]

    def _stored(self, labels: Pairs) -> Labels | None:
        """The series the page says these labels name, None for none."""
        kept = {name: value for name, value in labels if value}
        if self.scrapers is not None:
            if ("gregoreo_cluster" in kept) != ("__replica__" in kept):
                return None
            kept.pop("__replica__", None)
        return Labels.of(kept)

    @rule(frames=st.lists(_FRAME, min_size=1, max_size=5))
    def send(self, frames: list[tuple[int, list[Drawn], bool, int]]) -> None:
        """Several frames a step: what a run must reach (a failover by id, an id whose
        series is gone) takes some of each kind, one after another."""
        for who, drawn, by_id, later in frames:
            self._send(who, drawn, later, by_id=by_id)

    @rule(who=st.integers(0, 1))
    def scrape(self, who: int) -> None:
        """A client's first frame as a gateway sends it: every series of every sender,
        with its labels. What goes by id later needs it."""
        everything = [(host, sender, 0, 10.0) for sender in ("", "a", "b") for host in _HOSTS]
        self._send(who, everything, 1, by_id=False)

    def _send(self, who: int, drawn: list[Drawn], later: int, *, by_id: bool) -> None:
        """One frame of a client, and the same samples as one batch of the twin."""
        self.now += later
        client = self.clients[who]
        sent: list[Sent] = [
            (_labels(host, sender), self.now + dt, value) for host, sender, dt, value in drawn
        ]
        # A frame is of one kind. By id go the samples of the series the client knows;
        # when it knows none of them, all go with their labels.
        known = [s for s in sent if s[0] in client.known] if by_id else []
        gone: set[int] = set()  # places
        if known:
            sent = known
            in_use = set(self.told.live.values())
            gone = {p for p, s in enumerate(sent, 1) if client.known[s[0]][0] not in in_use}
        refused = dict.fromkeys(gone, int(RefusalCode.SERIES_DROPPED))
        nameless = {p for p, s in enumerate(sent, 1) if "__name__" not in dict(s[0])}
        refused |= dict.fromkeys(nameless, int(RefusalCode.NO_METRIC_NAME))
        places = [p for p in range(1, len(sent) + 1) if p not in refused]
        batch = [
            ({n: v for n, v in sent[p - 1][0] if v}, sent[p - 1][1], sent[p - 1][2]) for p in places
        ]
        result = self.stores[1].append_batch(batch)
        refused |= {places[i]: _CODES[type(error).__name__] for i, error in result.rejected}

        frame = self._by_id(client, sent) if known else self._by_labels(sent)
        ack = client.hear(client.stream.take(frame))
        facts = self._fold()

        client.count += len(sent)
        assert ack.up_to == client.count
        assert [(r.place, r.code) for r in ack.refused] == sorted(refused.items())
        if known:
            assert ack.series == ()
            for place in gone:
                client.known.pop(sent[place - 1][0], None)
        else:
            self._learn(client, sent, ack)
        # The state is complete at the first acknowledgement and current at every one.
        assert client.problems == self.told.problems
        assert client.owed == self.told.owed
        self._count(facts, by_id=bool(known), refused=refused, written=len(sent) - len(refused))

    @staticmethod
    def _by_id(client: Client, sent: Sequence[Sent]) -> Samples:
        """Blocks as the gateway makes them: a sample joins the current one if it can."""
        blocks: list[tuple[int, int, list[float], list[int]]] = []
        for labels, time, value in sent:
            series_id, replica = client.known[labels]
            if not blocks or blocks[-1][:2] != (time, replica):
                blocks.append((time, replica, [], []))
            blocks[-1][2].append(value)
            blocks[-1][3].append(series_id)
        return Samples(tuple(Block(t, r, tuple(v), tuple(s)) for t, r, v, s in blocks))

    @staticmethod
    def _by_labels(sent: Sequence[Sent]) -> LabelledSamples:
        series: list[tuple[Pairs, list[tuple[int, float]]]] = []
        for labels, time, value in sent:
            if not series or series[-1][0] != labels:
                series.append((labels, []))
            series[-1][1].append((time, value))
        return LabelledSamples(tuple(LabelledSeries(x, tuple(s)) for x, s in series))

    def _learn(self, client: Client, sent: Sequence[Sent], ack: Acknowledged) -> None:
        """The ids are those of the log, each replica has a number of its own."""
        named = self._by_labels(sent).series
        assert len(ack.series) == len(named)
        for one, (series_id, replica) in zip(named, ack.series, strict=True):
            stored = self._stored(one.labels)
            assert series_id == (0 if stored is None else self.told.named.get(stored, 0))
            sender = dict(one.labels).get("__replica__")
            if series_id and self.scrapers is not None and sender is not None:
                assert replica == client.replicas.setdefault(sender, replica) != 0
            else:
                assert replica == 0
            if series_id:
                client.known[one.labels] = series_id, replica
                if series_id not in self.told.live.values():
                    event("an id of a series the frame's own write dropped")
            else:
                # The latest answer holds: these labels name no series now.
                client.known.pop(one.labels, None)
        assert len(set(client.replicas.values())) == len(client.replicas)

    @staticmethod
    def _count(facts: list[Any], *, by_id: bool, refused: dict[int, int], written: int) -> None:
        how = "by id" if by_id else "with labels"
        for reached, name in (
            (written, "samples accepted"),
            (any(isinstance(f, SampleAppended) for f in facts), "a sample written"),
            (
                any(isinstance(f, ScrapingLeaderChanged) and f.previous for f in facts),
                "a failover",
            ),
            (RefusalCode.SERIES_DROPPED in refused.values(), "code 14"),
            (any(isinstance(f, CheckQuarantined) for f in facts), "a quarantine in a frame"),
            (any(isinstance(f, SeriesDropped) for f in facts), "a drop by its own write"),
        ):
            if reached:
                event(f"{name}, {how}")

    @rule(reports=st.lists(_REPORT, min_size=1, max_size=3))
    def report(self, reports: list[tuple[int, bool, list[tuple[str, int, int]]]]) -> None:
        """Frames of a sender of notifications: what it says went out, or did not.

        When nothing is owed, something is first: every host fires and resolves with the
        receiver down. Left to the other rules, 1 run in 13 had a delivery taken and none a
        failure (of 300)."""
        if not self.told.waiting:
            for outbox in self.outboxes:
                outbox.down = True
            for value in (99.0, 10.0):
                self._send(reports[0][0], [(host, "", 0, value) for host in _HOSTS], 1, by_id=False)
        for who, went_out, drawn in reports:
            self.now += 1
            client, waiting = self.clients[who], self.told.waiting
            names = [self.told.named_as(how, which) for how, which, _ in drawn]
            refused = [
                place
                for place, name in enumerate(names, 1)
                # Delivered twice in one frame, it is owed for the first only.
                if name not in waiting or (went_out and name in names[: place - 1])
            ]
            frame: port.ReportedDelivered | port.ReportedDeliveryFailed
            if went_out:
                deliveries = [
                    ReportedDelivery(name, self.now + n, (_RECEIPT,) * receipts)
                    for n, (name, (_, _, receipts)) in enumerate(zip(names, drawn, strict=True))
                ]
                self.stores[1].report_delivered(deliveries)
                frame = port.ReportedDelivered(tuple(deliveries))
            else:
                failures = [
                    ReportedFailure(name, self.now + n, _LOST) for n, name in enumerate(names)
                ]
                self.stores[1].report_delivery_failed(failures)
                frame = port.ReportedDeliveryFailed(tuple(failures))
            ack = client.hear(client.stream.take(frame))
            facts = self._fold()
            client.count += len(names)
            assert (ack.up_to, ack.series) == (client.count, ())
            assert [(r.place, r.code) for r in ack.refused] == [
                (place, int(RefusalCode.NOT_OWED)) for place in refused
            ]
            assert client.problems == self.told.problems
            assert client.owed == self.told.owed
            for fact in facts:
                event(f"{type(fact).__name__}, reported")
            if 0 < len(refused) < len(names):
                event("reports taken and refused in one frame")

    @rule(
        who=st.integers(0, 1),
        drawn=st.lists(_CHANGE, max_size=3),
        read=st.sampled_from(["all"] * 8 + ["nothing", "past the end"]),
        of=st.sampled_from([bytes(16)] * 11 + [b"\1" * 16]),
    )
    def change_checks(
        self, *, who: int, drawn: list[tuple[str, int, bool]], read: str, of: bytes
    ) -> None:
        """A bundle, most often of a client that has read all there is."""
        self.now += 1
        client, end = self.clients[who], end_of(self.stores[0])
        held = self.model.in_force(end)
        reports = []
        for name, which, cites in drawn:
            # Or as if nobody had defined it: refused where somebody has.
            lsn = held[name].lsn if cites and name in held else 0
            wanted = _VERSIONS[name][which]
            reports.append(remove(name, lsn) if wanted is None else define(wanted, lsn))
        read_up_to = {"all": end, "nothing": 0, "past the end": end + 1}[read]
        bundle = Bundle(of, read_up_to, tuple(reports))
        # The model knows its log by an id of its own; it judges bundles of some reports.
        known_as = LOG_ID if of == bytes(16) else b"\2" * 16
        refusals, answers = (
            self.model.verdict(Bundle(known_as, read_up_to, bundle.reports), end)
            if reports
            else ([], [])
        )
        owed, problems = set(self.told.waiting), len(self.told.problems)
        by_twin = self.stores[1].report_bundle(bundle)
        answer = client.hear_of_a_bundle(client.stream.take(bundle))
        facts = self._fold()
        client.count += len(reports)
        assert answer.up_to == client.count
        if refusals:
            assert isinstance(answer, Refused)
            assert answer.refusals == by_twin
            assert refused(answer.refusals) == refusals
            assert facts == []
            for _, code, _ in refusals:
                event(f"a bundle refused with {code}")
        else:
            assert isinstance(answer, Accepted)
            assert answer.lsns == by_twin
            new = iter([one.lsn for one in self.model.facts if one.lsn > end])
            assert answer.lsns == tuple(next(new) if lsn is None else lsn for lsn in answers)
            assert next(new, None) is None
            event(f"a bundle accepted, {'some' if facts else 'nothing'} of it written")
            for fact in facts:
                event(f"{type(fact).__name__}, by a bundle")
            if owed - set(self.told.waiting):
                event("an alert that nobody was told of closed by a bundle")
            if len(self.told.problems) < problems:
                event("a problem closed by a bundle")
        assert client.problems == self.told.problems
        assert client.owed == self.told.owed

    @rule(who=st.integers(0, 1), labelled=st.booleans())
    def send_nothing(self, *, who: int, labelled: bool) -> None:
        client = self.clients[who]
        ack = client.hear(client.stream.take(LabelledSamples(()) if labelled else Samples(())))
        assert ack == Acknowledged(client.count, (), ())
        assert self._fold() == []
        assert client.problems == self.told.problems
        assert client.owed == self.told.owed

    @rule(who=st.integers(0, 1), kind=st.sampled_from(_MISFITS))
    def send_a_misfit(self, *, who: int, kind: str) -> None:
        """After good samples of the client's, one the page ends the stream for."""
        client = self.clients[who]
        good = [Block(self.now, r, (1.0,), (i,)) for i, r in client.known.values()]
        given = max(self.told.given, default=0)
        misfits = {
            "an id not given": (given + 1, 0),
            "a replica not given": (max(given, 1), len(client.replicas) + 1),
        }
        for series_id, replica in client.known.values():
            if series_id not in self.told.live.values():
                continue  # dropped: code 14, whatever the replica
            if replica:
                misfits["no replica, a series of a cluster"] = series_id, 0
            elif client.replicas:
                misfits["a replica, a series of no cluster"] = series_id, 1
        if kind not in misfits:
            return
        series_id, replica = misfits[kind]
        bad = Block(self.now, replica, (1.0,), (series_id,))
        with pytest.raises(BadFrame):
            client.stream.take(Samples((*good, bad)))
        assert self._fold() == []
        self.clients[who] = Client(Stream(self.stores[0]))
        event(f"a misfit: {kind}")

    @rule(host=st.sampled_from(_HOSTS))
    def drop(self, host: str) -> None:
        for store in self.stores:
            store.drop_series({"host": host}, "a test")
        self._fold()

    @rule()
    def the_receiver_goes_down_or_up(self) -> None:
        for outbox in self.outboxes:
            outbox.down = not outbox.down

    @rule()
    def restart(self) -> None:
        """The process dies: every stream ends, and every id a client held with it."""
        for store in self.stores:
            store.close()
        self.media = self.media[0].crash(), self.media[1].crash()
        self.stores = []
        self._open()

    @override
    def teardown(self) -> None:
        for store in self.stores:
            store.close()


_CODES = {
    "MissingReplicaLabel": 6,
    "LabelTooLong": 3,
    "OutOfOrderSample": 7,
    "SampleConflict": 8,
    "TooOld": 9,
    "TooFarInFuture": 10,
}

test_a_stream_is_a_batch = StreamIsABatch.TestCase
test_a_stream_is_a_batch.settings = settings(
    max_examples=examples(150), stateful_step_count=30, deadline=None
)
