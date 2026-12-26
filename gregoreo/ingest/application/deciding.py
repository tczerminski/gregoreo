"""The write path's decisions (docs/adr/0049): decided before a batch is
durable, written after each sample in its record, and compared again once
the sample is applied, live and on replay.

`Deciding` is the tentative side. Per batch it asks each applied check's
`CheckScratchpad` what a sample will make it decide, on an overlay that leaves
the check as it was, so the decisions can be encoded with their sample:
one record holds both, durable together or not at all, with no second sync
and no recovery state "a sample without its decisions". The check itself
changes only in `apply`, after the record is durable, and decides the same
again; `DecisionLedger` holds the two to each other.

The store keeps the wiring; what a decision is in the audit (`fact`,
`closings`, `audit_order`) is here, next to how it was decided.
"""

from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Protocol, TypeIs

from gregoreo.facts.domain import (
    CheckDefined,
    CheckQuarantined,
    CheckRemoved,
    Delivered,
    DeliveryFailed,
    DeliveryRestored,
    Labels,
    Observer,
    Projection,
    Recorded,
    SampleAppended,
    ScrapersConfigApplied,
    ScrapingLeaderChanged,
    SegmentCompacted,
    SeriesDefined,
    SeriesId,
)
from gregoreo.facts.domain.audit import Audited, DecidingSample
from gregoreo.facts.domain.checks import (
    AlertTransition,
    Cause,
    CheckClosing,
    DecidingProjection,
    Notification,
)
from gregoreo.facts.domain.checks.decisions import AlertChanged, Decision, SeriesPhaseChanged
from gregoreo.facts.domain.checks.scratchpad import CheckScratchpad
from gregoreo.facts.domain.events import DomainEvent, ErrorValue, SeriesDropped


class Deciding:
    """One batch's tentative decisions, across the checks whose identities are
    applied (only theirs are recorded, as only theirs are audited).

    A series the store knows goes to the checks of its route, as its sample
    will after the write; one defined earlier in this batch has no route
    yet, so it goes to the checks that observe it (all of them for a check
    with no `observes`). Asking the store's own question (`wants`, which
    routes its samples too) keeps the tentative route the applied one.

    Per sample the decisions come in the canonical order the log refuses
    any other in (decision_codec.CanonicalOrder): by identity, the string
    `check@version`, each check's own in the order it decided them. Sorted
    here, not in the store's projection order: the config's order must not
    change the bytes.

    A check whose `decide` raises is silent for the rest of the batch: its
    overlay may be half written, and undoing a unit of a check no longer
    trusted is code for nothing. Its decisions from the samples before stay:
    they came from a state still trusted, and a replay reproduces them. The
    store quarantines it at the raising sample, once that sample is durable
    (`raised`); a sample the log then refuses quarantines nothing, and lifts
    the silence (`undo`), since nothing of it happened. Options were undoing
    the check's whole batch (its earlier decisions are encoded with their
    samples already) or this.
    """

    def __init__(
        self,
        by_id: Mapping[int, DecidingProjection],
        applied: Collection[str],
        routes: Mapping[SeriesId, Sequence[Projection]],
    ) -> None:
        # The store's own collections, not a copy filtered here: filtering
        # all `checks` per batch is work for every check configured, and with
        # one sample per batch (the push model) that is per sample. A sample's
        # work must grow with the checks it is routed to only, so a check is
        # asked whether it is applied when a sample reaches it. `by_id` holds
        # the checks by id, in configured order (a route holds plain
        # projections too); its values are the checks, so they are passed
        # once and cannot disagree with the lookup.
        self._by_id, self._applied = by_id, applied
        self._routes = routes
        self._scratchpads: dict[int, CheckScratchpad] = {}  # by id(check), made at its first sample
        self._defined: dict[SeriesId, list[DecidingProjection]] = {}  # series defined in this batch
        self._silent: set[int] = set()
        self._raised: dict[SampleAppended, list[tuple[DecidingProjection, Exception]]] = {}
        # The last unit's definition, sample and the scratchpads that decided it: undo's.
        self._last: tuple[SeriesId | None, SampleAppended | None, list[CheckScratchpad]] | None = (
            None
        )

    def decide(self, events: list[DomainEvent], labels: Labels) -> list[Decision]:
        """The decisions of one unit (`[ScrapingLeaderChanged?, SeriesDefined?,
        SampleAppended]`, `labels` its series' as stored), in canonical order."""

        def _deciding(projection: Projection) -> DecidingProjection | None:
            # The check itself, found by id: typed by the lookup, O(1), so a
            # sample's work grows only with its route. Options were an
            # isinstance against the runtime-checkable Protocol (it inspects
            # every member, per routed projection per sample) or a TypeGuard
            # on the id alone (the type checker told, not shown).
            check = self._by_id.get(id(projection))
            return check if check is not None and check.identity in self._applied else None

        def _scratchpad(check: DecidingProjection) -> CheckScratchpad:
            if (scratchpad := self._scratchpads.get(id(check))) is None:
                scratchpad = self._scratchpads[id(check)] = check.scratchpad()
            return scratchpad

        defined, appended, undo, by_identity = None, None, [], []
        for event in events:
            match event:
                case SeriesDefined(series_id):
                    defined = series_id
                    self._defined[series_id] = [
                        c
                        for c in self._by_id.values()
                        if wants(c, labels) and c.identity in self._applied
                    ]
                case SampleAppended(series_id, sample):
                    appended = event
                    route = self._defined.get(series_id)
                    if route is None:
                        route = [
                            c for p in self._routes[series_id] if (c := _deciding(p)) is not None
                        ]
                    # In route order, as apply will meet them: the store
                    # quarantines the checks that raised in that order.
                    for check in route:
                        if id(check) in self._silent:
                            continue
                        try:
                            scratchpad = _scratchpad(check)
                            if defined is not None:
                                scratchpad.define(series_id, labels)
                            decisions = scratchpad.decide(series_id, sample)
                        except Exception as error:  # noqa: BLE001 (the store quarantines the check)
                            self._silent.add(id(check))
                            self._raised.setdefault(event, []).append((check, error))
                            continue
                        undo.append(scratchpad)
                        by_identity.append((check.identity, decisions))
                case _:
                    pass  # a scraping leader change: decided by the store, not a check
        self._last = (defined, appended, undo)
        return [d for _, decisions in sorted(by_identity, key=lambda p: p[0]) for d in decisions]

    def undo(self) -> None:
        """Take back the last unit, which the log refused: each scratchpad that decided
        it, its definition, and a raise in it (nothing durable, nothing to
        quarantine), with the silence that raise began."""
        if self._last is None:
            raise RuntimeError("undo follows a decide")
        defined, sample, scratchpads = self._last
        for scratchpad in scratchpads:
            scratchpad.undo()
        # A raise at a sample that never happened silences nothing: apply
        # never meets that sample, so it decides the batch's later samples
        # as if the raise never was, and their records must hold the
        # check's decisions too, or the write and every replay mismatch.
        # What the raising scratchpad left open (a definition written before
        # decide raised) is not taken back: its entry is the refused
        # series', and nothing reads it. The registry may reuse that series
        # ID in the batch, but a define the check doesn't observe writes
        # nothing over it, so what keeps it unread is the route: a series
        # defined in the batch goes only to the checks that observe it
        # (wants), and a check that does defines it afresh. The scratchpad,
        # stale entry included, dies with the batch. Options were reverting
        # it too (code no test can tell from this) or this.
        raised = [] if sample is None else self._raised.pop(sample, [])  # no sample: no raise
        for check, _ in raised:
            self._silent.discard(id(check))
        if defined is not None:
            del self._defined[defined]
        self._last = None

    def raised(self, sample: SampleAppended) -> list[tuple[DecidingProjection, Exception]]:
        """The checks whose `decide` raised at this sample, now durable, and why."""
        return self._raised.pop(sample, [])


def wants(projection: Projection, labels: Labels) -> bool:
    """Whether samples of a series with these labels go to the projection."""
    # getattr, not isinstance(projection, Observer): isinstance against a
    # runtime-checkable Protocol inspects every member on every call, and this
    # runs for each projection on each new series (9,000 at once in a spike).
    observes = getattr(projection, "observes", None)
    return observes is None or observes(labels)


def is_observer(projection: Projection) -> TypeIs[Observer]:
    """Whether the projection declares the series it wants (an Observer)."""
    # The check stays getattr, for the per-call cost `wants` explains; the
    # return type says what it checks: the Observer contract (`observes`),
    # so the type checker narrows a projection that passes to an Observer.
    return getattr(projection, "observes", None) is not None


def withheld(event: DomainEvent, projection: Projection) -> bool:
    """Whether a warm-up passes a fact by, as the live dispatch never told the projection
    of it: the facts of delivery and of the scrapers go to no Observer, and those about the
    store itself (a problem, a compacted segment), a check's recorded decisions, and its
    definition and removal go to neither an Observer nor a check.

    Both are asked: a DecidingProjection need not declare `observes`, and the live dispatch
    tells such a check none of the latter either."""
    match event:
        case Delivered() | ScrapingLeaderChanged() | ScrapersConfigApplied():
            return is_observer(projection)
        case (
            CheckQuarantined()
            | DeliveryFailed()
            | DeliveryRestored()
            | SegmentCompacted()
            | SeriesPhaseChanged()
            | AlertChanged()
            | CheckDefined()
            | CheckRemoved()
        ):
            return is_observer(projection) or isinstance(projection, DecidingProjection)
        case _:
            return False


@dataclass(frozen=True)
class Mismatch:
    """A recorded decision and the one `apply` decided again for `sample`, of
    `identity`, that differ: `recorded` None when it was not recorded,
    `recomputed` None when it was not decided again."""

    identity: str
    sample: Recorded[SampleAppended]
    recorded: Decision | None
    recomputed: Decision | None


class DecisionLedger:
    """Recorded decisions against those `apply` just decided, sample by sample.

    The store opens each sample with its LSN and what the identities that
    applied it decided (`applied`), then hands it each recorded decision
    that follows the sample in the log (`recorded`), until the first entry
    that is not one of them ends it (`ended`; `close` at the end of a batch
    or of the log). Compared in order, by `==`: the canonical order is part
    of what was recorded, so a set would let a reordered record through. An
    identity not among those that applied the sample is not compared:
    before the hot tail, held until its snapshot, warming up, quarantined
    or removed, its check decided nothing to hold the record to.

    It takes an entry's parts (the LSN, the event, the cause by keyword),
    not the entry. Why: the store's dispatch matches on `entry.event`, which
    the type checker narrows, but never the generic `Recorded` around it, so
    a method taking a `Recorded[SampleAppended]` needed a run-time check and
    a raise no input reaches (docs/adr/0068, amended 2026-12-21). The cost:
    a call site holds two integers, the entry's LSN and its cause, that the
    type checker cannot tell apart; `cause` is keyword-only so that the one
    passed is visible.
    """

    def __init__(self) -> None:
        # The open sample (its LSN and event) and what its identities still
        # expect, one value: None until the first `applied`, never one
        # without the other.
        self._open: tuple[int, SampleAppended, dict[str, list[Decision]]] | None = None

    def applied(
        self, lsn: int, sample: SampleAppended, decided: Mapping[str, list[Decision]]
    ) -> None:
        """Open `sample`, at `lsn`, decided as `decided` by identity.

        Precondition: the caller has ended the previous sample with `ended`
        (at this sample) or `close`. What that sample left unmatched is
        overwritten here, unchecked."""
        self._open = lsn, sample, {i: list(d) for i, d in decided.items()}

    def _open_sample(self) -> tuple[int, SampleAppended, dict[str, list[Decision]]]:
        """The open sample and what it expects; ValueError with none open: a
        recorded decision is always its sample's, which `applied` opened."""
        if self._open is None:
            raise ValueError("a decision of another sample than the open one")
        return self._open

    def recorded(self, decision: Decision) -> Mismatch | None:
        """A recorded decision of the open sample, against the next one its
        identity decided again; None when they are equal or it is not compared."""
        identity = f"{decision.check}@{decision.version}"
        lsn, sample, expected_by = self._open_sample()
        expected = expected_by.get(identity)
        if expected is None:
            return None
        recomputed = expected.pop(0) if expected else None
        if recomputed == decision:
            return None
        # The entry is built here only, for a mismatch: nothing is allocated
        # for a sample that matches. A sample has no cause (a reported fact,
        # docs/adr/0067), so this entry equals the one dispatched.
        return Mismatch(identity, Recorded(lsn, sample), decision, recomputed)

    def ended(self, entry: Recorded[DomainEvent]) -> list[Mismatch]:
        """What the open sample left unmatched, once `entry` is not one of its
        decisions (those alone have a cause); nothing while it is."""
        # The comparison ends at the first entry after the sample's decisions,
        # before that entry applies: a drop would take the sample's labels,
        # which a quarantine's cause names, and a later sample would move the
        # check past the state a quarantine at this sample must keep. Options
        # were ending it when the next sample opens, after its checks applied
        # it (both of those go wrong) or carrying the labels in the mismatch
        # (fixes the first only). Cost: a check of every entry.
        return [] if entry.cause is not None else self.close()

    def close(self) -> list[Mismatch]:
        """What the open sample decided and its record does not hold, by identity."""
        if self._open is None:
            return []
        lsn, sample, expected = self._open
        # The sample stays open with nothing expected: a decision of it that
        # still follows is compared with nothing, as one of an identity that
        # did not apply it.
        self._open = lsn, sample, {}
        return [
            Mismatch(identity, Recorded(lsn, sample), None, decision)
            for identity in sorted(expected)
            for decision in expected[identity]
        ]

    def fact(self, decision: Decision, labels: Labels, *, cause: int | None) -> Audited:
        """The audit's entry for a recorded decision of the open sample: at the
        sample's LSN (its SOURCE_LSN, the decision's `cause`), with the sample,
        as the audit names a decision's cause; `labels` the sample's series'."""
        lsn, appended, _ = self._open_sample()
        if cause != lsn:
            raise ValueError("a decision of another sample than the open one")
        sample = appended.sample
        return Audited(
            lsn,
            decision,
            sample=DecidingSample(labels, sample.value),
            timestamp=sample.timestamp,
        )


class Stopped(Protocol):
    """A projection out of dispatch from `lsn` on (the store's Quarantine)."""

    @property
    def projection(self) -> Projection: ...
    @property
    def lsn(self) -> int: ...
    @property
    def error(self) -> ErrorValue: ...


def inert(decision: Decision, quarantined: Iterable[Stopped], *, cause: int | None) -> bool:
    """Whether a recorded decision is inert (docs/adr/0049): its check was
    quarantined before the sample that caused it (`cause`, its LSN), or at that sample for any
    reason but a `DecisionMismatch`. An inert decision stays in the WAL and
    is nothing else: not compared, not audited, given to no projection."""
    # Decided before the write, a sample's decisions can't know that apply
    # will raise at that sample or an earlier one of the batch; once the record is
    # durable they can't be unwritten either. A quarantined check is frozen,
    # its open alerts with it, so its decisions past that point must not
    # reach the audit (which would say an alert resolved that the store
    # holds firing) nor a projection. Only a check whose tentative side and
    # apply disagree gets here, which the check contract forbids. Options
    # were also refusing such an entry in the decoders or flagging it for
    # readers (more code, for no reader that needs it) or this. Cost: dead
    # bytes in the WAL for a broken check. Live, the quarantine is in place
    # by the time its decisions are dispatched; on replay, _obey has run.
    #
    # But at the sample of the check's own DecisionMismatch: the decisions
    # recorded there are what ran live, and may have gone out; the WAL is
    # the truth, and the mismatch says only that replay no longer agrees
    # with it. After an apply raise, the check broke on that very sample, so
    # what it decided there is not trusted. Options were making them inert
    # as well (an audit missing what was delivered, and a restart that obeys
    # the fact after a crash before the write's audit would audit other
    # entries than the live write) or this. Cost: the audit shows decisions
    # a fixed check would not make; the quarantine beside them says why.
    identity = f"{decision.check}@{decision.version}"
    if cause is None:
        raise ValueError("a recorded decision without its sample")
    return any(
        getattr(q.projection, "identity", None) == identity
        and (q.lsn < cause or (q.lsn == cause and q.error.type != DecisionMismatch.__name__))
        for q in quarantined
    )


def compared(identity: str, lsn: int, applied: Collection[str], ended: Mapping[str, int]) -> bool:
    """Whether what a check decides at `lsn` is held to the record (docs/adr/0049):
    its identity applied, and its history continuous with the one that
    recorded it, which is past the last fact that ended it: its removal, or
    another definition of its name (`ended`, by identity)."""
    # Applied alone is not enough. Defined again after its end, a check warms
    # up over the hot tail and decides where the record holds nothing of it
    # (or what a check whose state was never this one recorded), so it is
    # held to the record only from that end on. Live, every check is
    # past it. Options were comparing every applied identity (a check
    # coming back would be refused at the next start) or this.
    return identity in applied and lsn > ended.get(identity, -1)


class DecisionMismatch(Exception):
    """A check that does not reproduce its recorded decisions: `recorded <decision
    or "nothing"> / recomputed <decision or "nothing">`, the first difference
    at its sample in canonical order (docs/adr/0049)."""

    def __init__(self, mismatch: Mismatch) -> None:
        recorded, recomputed = (
            "nothing" if d is None else str(d) for d in (mismatch.recorded, mismatch.recomputed)
        )
        super().__init__(f"recorded {recorded} / recomputed {recomputed}")


def mismatched(
    found: Iterable[Mismatch | None],
    checks: Iterable[DecidingProjection],
    quarantine: Callable[[DecidingProjection, Recorded[SampleAppended], Exception], None],
) -> None:
    """Quarantine the check of each mismatch at its sample (`quarantine`, the
    store's), once: a check already out, or out by an earlier one of `found`,
    is skipped, so its first difference is the one its fact names."""
    # A quarantine, not a stop: one check that doesn't reproduce its record
    # is that check's problem, and the others go on deciding, as for a
    # check whose apply raises (docs/adr/0007). Options were stopping the
    # store (one check's bug stops all the shard's alerts, at every start)
    # or logging it (silent: what the record exists to prevent).
    #
    # The identities only once a mismatch is found: this runs at every
    # dispatched entry and every batch's end, and almost always finds
    # nothing, so reading every check's identity first was work per sample
    # for every check configured.
    running: dict[str, DecidingProjection] | None = None
    for m in found:
        if m is None:
            continue
        if running is None:
            running = {c.identity: c for c in checks}
        if (check := running.pop(m.identity, None)) is not None:
            quarantine(check, m.sample, DecisionMismatch(m))


def closings(
    lsn: int,
    drop: SeriesDropped,
    checks: Iterable[DecidingProjection],
    applied: Collection[str],
    labels: Mapping[SeriesId, Labels],
) -> list[Audited]:
    """The phase closings a drop made the checks decide, drained from each, as the
    audit holds them: those of applied identities, with the dropped series'
    `labels` (the registry's, taken before it forgot them) and the drop, at
    its `lsn`.

    Derived at the drop's LSN, never recorded in the WAL: only a sample's
    decisions are, and a drop's closings follow from the drop the way a
    drop's alert closing always has (docs/adr/0049)."""
    return [
        Audited(lsn, change, (labels[change.series_id],), drop=drop)
        for check in checks
        for change in check.decided()
        if check.identity in applied
    ]


def audit_order(facts: Sequence[Audited], decisions: Sequence[Notification]) -> list[Audited]:
    """Facts and decisions as the audit holds them: by SOURCE_LSN, at one LSN the
    fact first, then its decisions: a removed check's closing, then per
    identity its series' phase entries (by series), then its alert's
    transitions (by group), as AuditScanner refuses any other order.

    A sample's AlertTransition is left out: the audit has that decision from
    the recorded AlertChanged (`DecisionLedger.fact`), what the log says was
    decided, not what this process decided again. A drop's closing goes with
    its drop, for the reason and the note, and a version's with the time of the definition
    that ended it. A removal's closing is left out too: the removal is that very entry."""

    def _audit_key(audited: Audited) -> tuple[object, ...]:
        # By identity as a string, `check@version`, as the scanner ranks and as
        # the WAL orders a sample's decisions (decision_codec.CanonicalOrder).
        match event := audited.event:
            case CheckClosing():
                return (audited.lsn, 1, 0, f"{event.check}@{event.version}")
            case SeriesPhaseChanged():
                sample = audited.sample
                series = sample.labels if sample is not None else audited.labels[0]
                return (audited.lsn, 1, 1, f"{event.check}@{event.version}", 0, series.pairs)
            case AlertTransition() | AlertChanged():
                return (audited.lsn, 1, 1, f"{event.check}@{event.version}", 1, event.group.pairs)
            case _:
                return (audited.lsn, 0)

    drops = {a.lsn: a.event for a in facts if isinstance(a.event, SeriesDropped)}
    defined = {a.lsn: a.event.at for a in facts if isinstance(a.event, CheckDefined)}
    removed = {a.lsn for a in facts if isinstance(a.event, CheckRemoved)}
    derived = [
        Audited(n.lsn, n, drop=drops.get(n.lsn), at=defined.get(n.lsn))
        for n in decisions
        if not (isinstance(n, AlertTransition) and n.cause is Cause.SAMPLE) and n.lsn not in removed
    ]
    return sorted([*facts, *derived], key=_audit_key)
