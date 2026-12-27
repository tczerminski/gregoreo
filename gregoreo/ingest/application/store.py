import logging
import time
from collections import deque
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass, replace
from types import MappingProxyType

from gregoreo.facts.domain import (
    CheckDefined,
    CheckQuarantined,
    CheckRemoved,
    CompactionFailed,
    Delivered,
    Delivery,
    DeliveryFailed,
    DeliveryRestored,
    DomainEvent,
    DropReason,
    ErrorValue,
    Labels,
    Projection,
    QuarantineCause,
    Recorded,
    RetentionForced,
    Sample,
    SampleAppended,
    ScrapersConfigApplied,
    ScrapingLeaderChanged,
    SegmentCompacted,
    SeriesDefined,
    SeriesDropped,
    SeriesId,
    TooLargeForTheLog,
)
from gregoreo.facts.domain.audit import DATA_EVENTS, Audited, AuditEntry, DecidingSample
from gregoreo.facts.domain.bundle import Bundle, BundleRefusal
from gregoreo.facts.domain.checks import (
    AlertChanged,
    AlertTransition,
    Check,
    CheckClosing,
    DecidingProjection,
    InvalidDefinition,
    MalformedState,
    Notification,
    SeriesPhaseChanged,
)
from gregoreo.facts.domain.checks.decisions import Decision
from gregoreo.facts.domain.checks.definition import check_of as check_of_definition
from gregoreo.facts.domain.delivery import NotificationName, ReportedDelivery, ReportedFailure
from gregoreo.facts.domain.events import holds
from gregoreo.facts.domain.open_alerts import OpenAlerts
from gregoreo.facts.domain.owed import NotOwed, Owed
from gregoreo.facts.domain.problems import Problem, Problems, StatusView
from gregoreo.facts.domain.scraping import ScrapersConfig, ScrapingLeaders, ScrapingScratchpad
from gregoreo.facts.domain.snapshot import Snapshot
from gregoreo.ingest.application.admission import Admitted, BatchResult, admit
from gregoreo.ingest.application.bundles import judge, lsns_of
from gregoreo.ingest.application.config import Retention
from gregoreo.ingest.application.deciding import (
    Deciding,
    DecisionLedger,
    Mismatch,
    audit_order,
    closings,
    inert,
    is_observer,
    mismatched,
    wants,
    withheld,
)
from gregoreo.ingest.application.lives import Lives
from gregoreo.ingest.application.ports import EventLog, Log, ReadableLog, Segment
from gregoreo.ingest.domain.defined_checks import DefinedChecks
from gregoreo.ingest.domain.entities import Entities
from gregoreo.ingest.domain.registry import RecordScratchpad, SeriesRegistry, UnknownSeries

logger = logging.getLogger(__name__)


def _wall_ms() -> int:
    return time.time_ns() // 1_000_000


@dataclass(frozen=True)
class Quarantine:
    """A projection taken out of dispatch because `apply` raised at `lsn`.

    `error` is a value, type name and message, never the exception: the
    quarantine is a fact a restart restores, and an exception object (its
    traceback, its frames) is neither stored nor compared. The log line
    keeps the traceback. `cause` is the sample being applied at `lsn`, None
    if it was not a sample: what a CheckQuarantined says, kept so recovery
    can write the fact of a quarantine replay made (see __init__).

    `identity` is the check's, None for a plain projection, which has none. `projection` is
    None for a definition whose bytes this release cannot run: there is no check, and `lsn`
    is the definition's. Options were a stand-in check that does nothing (every reader of a
    check would have to know it is none) or None (this).
    """

    projection: Projection | None
    lsn: int
    error: ErrorValue
    cause: QuarantineCause | None = None
    identity: str | None = None


class TimeSeriesStore:
    """The write path: the log is the single source of truth, everything else is derived.

    Projections (check state, for instance) are fed each event right after it
    is durable, so they react to data as it arrives instead of polling for it,
    and they never see anything a crash could take back.

    Checks' decisions are delivered at least once. A check decides alerts
    (docs/adr/0028): one per check, or one per group of `independent_by`
    values, each FIRING while a series of it is. Every decision is `owed`,
    in LSN order, until it is reported delivered (`report_delivered`) or a
    later closing of its check supersedes it. Each report is a `Delivered`
    event in the log: which notifications went out, each by its name, to
    whom, how and where. Projections see it like any other event. On restart
    the log rebuilds every decision, and those no `Delivered` names are owed
    again.

    Samples are routed: when a series is defined, the store asks each
    Observer whether it observes the series, and from then on hands that
    series' samples only to those that do (and to every projection that is
    not an Observer). A sample costs the checks that track its series, not
    every check in the store. Definitions reach every projection.

    The checks that run are those the log defines (docs/adr/0089), not objects
    it is given: each `CheckDefined` begins a check, built from the bytes of the
    definition, and the fact that replaces or removes the definition ends it
    (`Lives`). It judges the samples written after its definition and no
    other, so all it decides counts. A definition itself decides one thing: the
    CheckClosing (close all its alerts) of the identity it ends, as a removal
    does. Replay does the same at each of them in the log, so a crash before a
    closing went out owes it again.

    A projection whose `apply` raises is quarantined: taken out of dispatch
    and its state no longer trusted. Decisions it made from earlier records
    are still delivered; whatever the failing record produced is dropped.
    The store always starts: replay quarantines a check where its fact says
    (below), and a plain projection where it raises again. The registry is
    not a projection: an error there means the log itself is inconsistent,
    and stays fatal.

    Problems are facts in the log: a check quarantined while the store runs
    live gets a CheckQuarantined, and delivery's transitions from working
    to failing and back a DeliveryFailed and a DeliveryRestored. The open
    ones are `problems()`, a projection of those facts, live and on replay.
    Recovery obeys them: a check whose fact is in force is quarantined at
    its failed LSN, whether or not it raises there again; a quarantine
    replay made without a fact gets one written; delivery's problem is open
    after a restart if the last delivery fact opened it.
    """

    def __init__[Encoded](
        self,
        log: EventLog[Encoded] | ReadableLog,
        projections: Iterable[Projection] = (),
        clock: Callable[[], int] = _wall_ms,
        retention: Retention | None = None,
        scrapers: ScrapersConfig | None = None,
        *,
        definitions: Mapping[str, bytes] | None = None,
        check_of: Callable[[bytes], Check] = check_of_definition,
    ) -> None:
        """Rebuilds the registry, the checks and all projections from the log, records the
        definitions and the scrapers' config if they changed, then owes what nobody was told.

        `definitions`: the checks to be in force, each name with the canonical bytes of its
        definition. The start removes and defines by facts what differs from the log
        (docs/adr/0086), so `{}` removes every check, and None leaves in force what the log
        says. `projections` are plain ones: ValueError for a check among them. `check_of`
        builds the check of a definition; a test gives another to run a double.

        `clock` gives wall time in ms. It stamps when a check was defined or
        removed and when delivery's problem closed, and with `retention` it says
        what is too old to keep (docs/adr/0029); checks decide in data time
        only. `retention`: the shard's TTL and disk limit, None to keep
        everything. `scrapers`: the shard's
        scrapers' config (docs/adr/0034), None when it has none.

        Over a log that takes no writes (`ReadableLog`): `gregoreo verify`'s store.
        It recovers and replays as any start does (a snapshot section a check
        refuses is refused), quarantines what the facts say, then stops before any
        write (`definitions`, repairs, the facts of its checks, the audit's catch-up,
        retention's deletions).
        RuntimeError from every write method, and from what only a start
        that may write works out (`owed`: an empty one would say nothing is owed)."""

        # The phases: the fields; the closures after them (after: the type checker
        # infers a field from its first assignment); the replay (`for entry in entries`);
        # the checks end ("Nothing can refuse the log any more") and the repairs run;
        # then the writes a live store makes too ("The replay loop is over").
        self._log: ReadableLog = log
        # The log as it takes writes, None over one that can't; after `__init__` only
        # `_writable` gives it out, so a write that skips the refusal doesn't type-check.
        # Options were a flag (it could contradict the log), two overloads (the flag,
        # held by the types only), two store classes (two copies of the rules a start
        # checks, to drift apart) or this. Cost: isinstance sees names only (open_store_over).
        self._writer: Log | None = None
        if isinstance(log, EventLog):
            # The encoding is the log's own (bytes for a LogWriter), so it is bound
            # here, once; the store holds the port as `Log`, without it. Options were
            # a store generic in it (the port is invariant in it: no default fits every
            # log, and each of the 139 annotations naming TimeSeriesStore would need
            # it) or Any (an encoder swapped for another log's type-checks). Cost
            # accepted: it can't be named outside this closure.
            def _admit(
                samples: Iterable[tuple[Mapping[str, str], int, float]],
                registry: RecordScratchpad,
                scraping: ScrapingScratchpad,
                deciding: Deciding,
            ) -> tuple[Admitted, Callable[[], Iterator[tuple[int, list[int]]]]]:
                """The batch admitted with the log's encoder, and the write of it."""
                admitted = admit(
                    samples, registry, scraping, log.encode, deciding.decide, deciding.undo
                )
                return admitted, lambda: log.append_encoded(admitted.encoded)

            self._writer, self._admit = log, _admit
        self._clock = clock
        self._retention = retention
        self._registry = SeriesRegistry()
        # The plain projections, by id, in the order given: two may compare equal. The checks
        # are in `_lives`.
        self._projections = {id(p): p for p in projections}
        # A check comes by its definition alone, or no fact would say that it runs and a
        # restart would not have it.
        if any(isinstance(p, DecidingProjection) for p in self._projections.values()):
            raise ValueError("a check is given as a definition, not as a projection")
        # Those that are no Observer, which facts about deliveries, scrapers, checks and the
        # store itself go to (_dispatch).
        self._unobserving = [p for p in self._projections.values() if not is_observer(p)]
        # Checks that got an event since the last drain, by identity: only they
        # can have new transitions.
        #
        # Why: after routing, draining every check after every append was 72%
        # of push's cost with 1,000 checks (a sample reached 13 of them, the
        # drain all 1,000). Options were a "has transitions" flag on the
        # DecidingProjection protocol, which every check would have to keep
        # right, or the store tracking whom it dispatched to, which it
        # knows anyway. The second keeps the protocol as it is, for the
        # price of a dict lookup per dispatched event.
        self._touched: dict[str, Check] = {}
        # `InvalidDefinition` (a ValueError) here, before the log is opened: a definition no
        # reader accepts must refuse the start while nothing is written, not at its turn,
        # after others. By the domain's own rule and not by `check_of`, which a test may
        # replace: what the log may hold does not depend on the double that runs it. Cost:
        # one more parse of each definition at a start.
        for definition in (definitions or {}).values():
            check_of_definition(definition)
        self._definitions = DefinedChecks()
        self._entities = Entities({"check": self._definitions})
        # What is out, in the order it went: a check by identity, for each recorded decision
        # asks for its own (_inert), a plain projection by id. A check's goes when its life
        # ends: what is out is always of today.
        self._quarantined: dict[str | int, Quarantine] = {}
        # Replaying the log, or running live: only live may append (the
        # replay loop never does). An explicit mode, set where the replay
        # loop ends. Options were telling replay apart by its call path (a
        # parameter threaded through _dispatch into _quarantine, which every
        # caller of _dispatch would have to pass right) or this: one flag
        # that _quarantine reads, false exactly while the loop runs.
        self._live = False
        # The open problems (docs/adr/0038). Built in and always present, fed
        # by _dispatch as the registry is. Options were a projection the caller
        # passes in (then a store could run without one, and the reports of
        # deliveries, which read it, would have nothing to read), or one of
        # self._projections (it would be quarantined if it raised, and its
        # state be untrusted exactly when problems happen). Built in, it is
        # never quarantined: an error in it is fatal, like the registry's, and
        # its apply raises on nothing.
        self._problems = Problems()
        # The segment whose compaction is open (compaction_begin to its commit
        # or abort), None if none: the store's own note of the job, so a
        # call for a job retention cancelled answers False. Options were
        # asking the log which compaction it has open (one more method on
        # every EventLog, for a fact the store already knows: it began the
        # job and it makes every delete) or this; _delete_segment clears it.
        self._compacting: int | None = None
        # Facts the store wrote on its own in the middle of a write (a
        # quarantine during a batch, delivery's fact in a report), waiting for
        # that write's audit: they are audited with it, sorted by LSN with
        # everything else, never alone (docs/adr/0031: auditing one alone
        # would move the audit's last SOURCE_LSN past decisions of the same
        # write not yet in it, and a crash would then lose those for good).
        self._unaudited: list[Audited] = []
        # Of those, the ones not yet dispatched to the projections, in LSN
        # order: Problems has them, the others get them in order (_record).
        self._queued: deque[Recorded[DomainEvent]] = deque()
        self._salvaged: list[AlertTransition] = []  # from quarantined checks, not yet drained
        # docs/adr/0049. Recorded decisions held to apply's (_dispatch), and the
        # audit entries made of them and of drops' closings (_audit, catch-up).
        self._ledger = DecisionLedger()
        self._made: list[Audited] = []
        # Series -> the plain projections its samples go to, in projection order; the
        # checks that follow it are `Lives.followers`.
        #
        # docs/adr/0011. Why route at all: handing every sample to every check and letting
        # each discard what it doesn't track makes a sample cost one call per
        # check in the store; routed, it costs the checks that observe its
        # series (13 of 1,000 in the benchmark's `mixed`). Options:
        #   - match each sample against an index of check matchers: per-sample
        #     work, and a second index to keep;
        #   - decide once per series, when it is defined (this): a series'
        #     labels never change, and a series gets many samples but one
        #     definition, so the matching cost moves where it is rare.
        # Trade-offs: a new series costs O(projections) to route, memory is a
        # tuple per series, and a projection's selection can't change while
        # it is live (a new matcher means a new check).
        # Tuples, not lists: routes are read per sample and rebuilt only on
        # subscribe, which is rare. A quarantined projection stays in them, and _dispatch
        # passes it by. Options were taking it out of every route (a walk of each route
        # for each quarantine), a dict per route (as the checks have, which come and go)
        # or this. Cost: a lookup per projection routed, per sample.
        self._routes: dict[SeriesId, tuple[Projection, ...]] = {}

        # docs/adr/0026, 0028. What is open per identity and alert: how many alerts a
        # quarantine froze (status_view). Fed by the decisions, live and replayed,
        # by every Delivered, and by every closing.
        self._open = OpenAlerts()
        # What is still to go out (docs/adr/0082). Empty until the replay is over.
        self._owed = Owed[Notification]()

        def _prepass() -> deque[CheckQuarantined]:
            """Before replay: the quarantine facts, by failed LSN (see _obey).

            Those of the snapshot's problems, which may be older than every record, and those
            of the records. One may be in both, and a life may have two (the second is
            written only for a replay that quarantined the check before the first's L, see
            recover): the first obeyed takes the check out, and the other finds none."""
            facts = [
                *(entry for entry in recovered if holds(entry, CheckQuarantined)),
                *(
                    entry
                    for entry in (() if snapshot is None else snapshot.problems)
                    if holds(entry, CheckQuarantined)
                ),
            ]
            # By failed LSN, then by the fact's own LSN: checks that raised on one
            # L were quarantined live in the order they raised, and their facts
            # written in that order, so replay takes them out in it too and
            # `quarantined` lists them as the live store did.
            facts.sort(key=lambda fact: (fact.event.failed_lsn, fact.lsn))
            return deque(fact.event for fact in facts)

        def _awaited() -> dict[int, int]:
            """The definitions whose checks wait for a snapshot, by LSN, each with the LSN of
            that snapshot (docs/adr/0027, 0040 "The hot tail", 0089)."""
            # A check in force at the newest snapshot waits for that one, wherever it was
            # defined: its section has all the replay before would give. One that ended before
            # it has no section there. If it was defined below the hot tail, it runs from its
            # section in the first snapshot to its end, as its recorded decisions are held to
            # what it decides again (docs/adr/0049). With no section it was quarantined, and
            # decided nothing since: it does not run. One defined and ended in what is replayed
            # waits for nothing. Options were to run every check from the first snapshot (what
            # the newest one holds would be worked out again, at each start) or this.
            waits = {}
            if oldest is not None:
                for held in oldest.definitions.values():
                    if held.event.identity in oldest.checks:
                        waits[held.lsn] = oldest.lsn
            if snapshot is not None:
                waits |= {held.lsn: snapshot.lsn for held in snapshot.definitions.values()}
            return waits

        # Accumulates across calls: 0 in the replay phase below, before the first.
        crossed: int

        def _cross(lsn: int | None) -> None:
            """Replay is at `lsn` (None: past the last entry): seed or roll the registry
            at every start in `starts[crossed:]` at or before it, counting them in
            `crossed`."""
            nonlocal crossed
            while crossed < len(starts) and (lsn is None or lsn >= starts[crossed]):
                at = starts[crossed]
                if crossed:
                    self._rolled(at)
                else:
                    first = self._log.first_snapshot()
                    # The port's contract: a log with segments gives their first
                    # snapshot (LogReader raises rather than give none). One that
                    # breaks it is refused, as a damaged snapshot is.
                    if first is None:
                        raise MalformedState(f"segment {at}: no snapshot to replay from")
                    try:
                        self._registry.restore_newest(first.newest_samples, at)
                    except UnknownSeries as error:
                        # Damage in the snapshot, reported as `_restore` reports a
                        # newest time of an undefined series, for the same reasons.
                        raise MalformedState(
                            f"segment {first.lsn}'s newest samples: {error}"
                        ) from error
                    _resume(first)
                crossed += 1

        def _resume(snapshot: Snapshot) -> None:
            """Replay reached this snapshot: each check that waits for it takes its section and
            runs, unless it is out since before."""
            # First, as a check that is out has no section: it no longer waits for one.
            self._obey(snapshot.lsn)
            # The store writes a section for each check in force, or it is quarantined and the
            # snapshot's problems say so. Asked of the snapshot alone: the retained records may
            # say so too, but only until their segment is deleted. Options were to run such a
            # check from here with nothing seen (an alert it held open would close without a
            # word), not to run it (nobody would be told), or this.
            out = {
                entry.event.identity: entry.event.failed_lsn
                for entry in snapshot.problems
                if holds(entry, CheckQuarantined)
            }
            for held in snapshot.definitions.values():
                identity = held.event.identity
                # Out in this life: a quarantine from before the definition explains nothing.
                if identity not in snapshot.checks and out.get(identity, -1) < held.lsn:
                    raise MalformedState(
                        f"segment {snapshot.lsn}'s section of {identity}: none, "
                        "and no fact says the check is out"
                    )
            labels = self._registry.labels()
            for check in self._lives.waiting_for(snapshot.lsn):
                # MalformedState if the section isn't what this check writes; the
                # composition root (gregoreo/ingest/__init__.py) reports it as corruption,
                # naming the segment whose snapshot it is: a snapshot's LSN is its
                # segment's start. Options were the root naming it (it doesn't know
                # which snapshot the store restored) or here, where it is known.
                try:
                    check.restore(snapshot.checks[check.identity], labels)
                except MalformedState as error:
                    raise MalformedState(
                        f"segment {snapshot.lsn}'s section of {check.identity}: {error}"
                    ) from error
                self._lives.run(check)

        def _restore(snapshot: Snapshot) -> list[Notification]:
            """Replay reached the newest snapshot: take its state; returns what it owes."""
            _resume(snapshot)
            labels = self._registry.labels()
            try:
                self._registry.restore_last_timestamps(snapshot.last_timestamps)
            except UnknownSeries as error:
                # A series the log never defined is damage, reported as a bad check
                # section is. Options were the registry raising MalformedState (it
                # doesn't know the ids are a snapshot's), the composition root catching
                # UnknownSeries (a bug elsewhere would pass for corruption) or this.
                raise MalformedState(
                    f"segment {snapshot.lsn}'s last timestamps: {error}"
                ) from error
            # The other half (docs/adr/0078): a catalog that lost an older segment's drop
            # gives the series back with no newest time, and its next sample would end
            # the process, at every start. Not asked of `newest_samples`: a series whose
            # samples retention deleted is not there, and still lives. The cost: one set
            # difference over the live series per start.
            if unnamed := labels.keys() - snapshot.last_timestamps.keys():
                raise MalformedState(
                    f"segment {snapshot.lsn}'s last timestamps lack series {min(unnamed)}, "
                    "which the log defines and does not drop"
                )
            self._open.restore(snapshot.open_alerts)
            # The open problems: delivery's, so a restart while it fails writes no
            # second DeliveryFailed, and the quarantines.
            self._problems.restore(snapshot.problems)
            # What a check decided before it went out is as true as it was, and stays owed.
            # From there on nothing is: a replay of the whole log drops it, as a live
            # quarantine does. The snapshot holds some if another release ran the check and
            # this one cannot (docs/adr/0056): it is out since its definition. Options were
            # trusting the snapshot (a start would owe what a replay of the whole log, and
            # the audit, do not) or this. A closing of the identity is of a life before this
            # one, so it is always kept.
            return [
                n
                for n in snapshot.owed
                if (out := self._quarantined.get(NotificationName.of(n).identity)) is None
                or n.lsn < out.lsn
            ]

        def _write_missing(identities: Iterable[str]) -> None:
            """Write the CheckQuarantined of each of these checks that replay quarantined at
            an LSN no fact in force says. The next audit has them."""
            for identity in identities:
                out = self._quarantined.get(identity)
                if out is not None and self._problems.failed_lsn(identity) != out.lsn:
                    self._record(
                        CheckQuarantined(identity, out.lsn, out.cause, out.error, self._clock())
                    )

        def _delete_up_to() -> None:
            """Delete the oldest closed segments that end at or before `forced`: the start's
            repair of RetentionForced facts whose delete a crash cut short. No second
            fact: the one there already says it, and took the segment out of the
            manifest."""
            # One highest end is enough only because forced deletes are always
            # of the oldest closed segment: every range a RetentionForced named
            # lies before it, so whatever ends at or before it went (or was to
            # go). Forced deletes in any other order would need each range.
            for segment in self._writable().segments()[:-1]:
                if segment.end > forced:
                    break
                self._delete_segment(segment.start)

        # The names of what replay finds delivered, for the end of the start.
        delivered: list[NotificationName] = []
        decided: list[Notification] = []
        snapshot, recovered = self._log.recover()
        # The pre-pass (problems as facts, "Recovery"): every quarantine fact
        # in force, before replay, so replay takes each check out at its
        # failed LSN L itself, and it never applies L or anything after it.
        #
        # Options were (a) re-deriving a quarantine by hitting L again (what
        # ADR 0007 had: an environmental error, out of memory, that doesn't
        # repeat lets the check run past L, possibly through a drain, and
        # those decisions would then have to be undone), (b) obeying a fact
        # when replay meets it (it comes after L, so (a)'s undo again) or
        # (c) a pass ahead of replay (this). It reads the log twice: once
        # here, through `recover`'s own read, which checks every record; then
        # the replay, through `replay`. Correctness first, speed later
        # (docs/adr/0022): a start decodes what it replays twice, the hot
        # tail in a local start (docs/adr/0038's amendment: facts older than
        # the hot tail live on in the snapshot's `problems`).
        #
        # A refused log is left exactly as found (docs/adr/0024, 0030), also
        # when the store refuses it in the replay, after the first read has
        # passed. The log's repairs (torn tails cut, the catalog completed)
        # wait for finish_recovery, called once the replay is over. Options
        # were (a) every refusal in the first read (impossible: the store
        # refuses a snapshot section only by restoring it, which needs the
        # registry replayed up to the snapshot), (b) a separate scan that
        # changes nothing before the read that repairs (a copy of every
        # check the log's read makes, to keep in step) or (c) deferring the
        # repairs (this): the log's reads stop at a torn tail until it is cut,
        # and it takes no write before.
        self._facts = _prepass()
        # Eviction by position on replay (docs/adr/0042, "Memory is the hot
        # tail"): the registry is seeded at the first segment's start and rolled
        # at every later one, before the first entry at or past it, as live
        # rolled it there before that segment took events (roll_and_retain). So the
        # replay holds the hot tail and each series' newest, as live does.
        # And the replay starts at the first: in a local start the hot
        # tail's, so the store reads what `recover` read, and plain
        # projections warm up from there (docs/adr/0042,
        # "What a local start trusts, and `verify` checks"): a projection that
        # wants the whole retained log reads it through `read_series`.
        starts = self._log.replay_starts()
        entries = self._log.replay(starts[0]) if starts else iter(())
        # docs/adr/0034. Each scraping cluster's leader, from the oldest snapshot
        # on, replaying every leader change, scrapers' config and sample after it
        # (in _dispatch), never restored from the newest snapshot. Options
        # were the newest (what checks do: faster, but `last_seen` would
        # need the samples before it too, and nothing would check that the
        # log's changes lead to it) or the oldest (this): one
        # path for live and replay, and the log (LogReader) checks every
        # change against the leader it replaces and every later snapshot's
        # leaders against the replay. The cost: an `observe` per replayed
        # sample, a dict lookup when there is no scrapers' config.
        self._scraping_leaders = ScrapingLeaders(None)
        #
        # A log that has a snapshot and no segment (none the store leaves) starts at that one.
        oldest = self._log.first_snapshot() or snapshot
        self._lives = Lives(check_of, self._registry, waits := _awaited())
        if oldest is not None:
            self._scraping_leaders.restore(oldest.scraping_leaders, oldest.scrapers_config)
            # The definitions too, so that every removal and definition replayed is held
            # to the one in force there (DefinedChecks.apply).
            self._definitions.restore(oldest.definitions)
            self._entities.restore(oldest.newest_end)
            # Their checks wait from the first entry on, so that a quarantine finds them.
            for held in sorted(oldest.definitions.values(), key=lambda held: held.lsn):
                if held.lsn in waits:
                    self._begin(held)
        # docs/adr/0027. With a snapshot at LSN L, everything before L is
        # replayed only for what the snapshot doesn't hold: the registry,
        # plain projections, and the checks whose life ended before L. What was
        # decided before L (owed, open) is the snapshot's.
        awaiting = snapshot
        forced = -1  # the end of the last range a RetentionForced names
        # docs/adr/0031. The audit lags the log by at most the last write
        # (WAL first, then audit). Its facts from there on are taken as
        # replay meets them; their decisions come with every other one.
        audited_to = self._log.audited_to()
        facts: list[Audited] = []
        # A scraping leader change's fact waits here for its cause, the sample
        # right after it: its index in `facts`. The live path knows the
        # sample when it writes the change; replay meets the change first,
        # then the sample's SeriesDefined (if it defined its series), then
        # its SampleAppended. Options were putting the sample into the WAL
        # event (the record holds those bytes already: a format change only
        # for the audit), looking ahead in `entries` (an iterator, read
        # once) or completing the fact when replay reaches the sample
        # (this). The log refuses a change its record doesn't follow with a
        # sample (LogReader), so the next SampleAppended is that sample. If
        # one were missing anyway, the fact would stay without a sample and
        # the audit's encoder refuses it before writing anything.
        pending: int | None = None
        crossed = 0
        for entry in entries:
            _cross(entry.lsn)
            if awaiting is not None and entry.lsn >= awaiting.lsn:
                decided = _restore(awaiting)
                awaiting = None
            # Before dispatch, after a restore: a check whose fact names L
            # never applies L. One out since its very definition is not there yet: _dispatch
            # obeys that fact as the check begins.
            if not isinstance(entry.event, CheckDefined):
                self._obey(entry.lsn)
            # Before dispatch: a drop's labels are the registry's until then.
            # Anything not raw data, so an event type added later reaches
            # the audit (and fails there without an encoder) by default. But
            # a recorded decision (the one entry with a cause): it is audited
            # at its sample's LSN, by _dispatch (docs/adr/0049).
            if (
                audited_to is not None
                and entry.lsn > audited_to
                and type(entry.event) not in DATA_EVENTS
                and entry.cause is None
            ):
                if isinstance(entry.event, ScrapingLeaderChanged):
                    pending = len(facts)
                facts.append(self._fact(entry))
            match entry.event:
                case Delivered(deliveries):
                    # The final part alone, if a delivery was cut: see Delivery.last.
                    delivered += [one.name for one in deliveries if one.last]
                    self._dispatch(entry)
                case (CheckDefined() | CheckRemoved()) as event:
                    decided += self._change(Recorded(entry.lsn, event, context=entry.context))
                case RetentionForced(_, end):
                    forced = max(forced, end)
                    self._dispatch(entry)
                case _:
                    self._dispatch(entry)
            # After dispatch: a SeriesDefined just before it has registered
            # the labels, which are the stored ones (docs/adr/0035).
            if pending is not None and isinstance(entry.event, SampleAppended):
                sample = entry.event
                labels = self._registry.labels_of(sample.series_id)
                cause = DecidingSample(labels, sample.sample.value)
                facts[pending] = replace(facts[pending], sample=cause)
                pending = None
            # What the audit holds already (or there is none): not kept. By
            # the cause: a decision is audited at its sample's LSN, so one
            # past audited_to whose sample is at it is held already.
            if (
                audited_to is None
                or (entry.lsn if entry.cause is None else entry.cause) <= audited_to
            ):
                self._made = []
        # The starts no entry reached: a segment holding no event yet (the
        # newest, right after a roll) is still one live rolled into.
        _cross(None)
        self._mismatched(self._ledger.close())
        if awaiting is not None:
            decided = _restore(awaiting)
        if (writer := self._writer) is None:
            # Everything a start checks was checked: what follows writes.
            return
        # Which checks go and come, before the repairs: too many of them refuse the
        # start (TooManyChecks), and a refused start leaves the log as it found it.
        now = self._clock()
        changes = [] if definitions is None else self._definitions.changes(definitions, now)
        # Nothing can refuse the log any more: now its repairs, before the
        # first write (the audit's catch-up below).
        writer.finish_recovery()
        # The replay loop is over: from here on the store writes as a live
        # one does (the scrapers' config, its checks' facts, delivery's below).
        self._live = True
        # IDs are never reused (docs/adr/0030): the log may hold series it
        # didn't replay (dropped, with their drop's segment gone), whose IDs
        # the registry never met.
        self._registry.restore_next_id(writer.next_series_id())
        # Before the deletes below: the audit must hold what replay decided
        # before a segment may go (docs/adr/0031).
        decided += self._settled()
        # docs/adr/0031. Catching up: everything after the audit's last
        # SOURCE_LSN, derived again; the audit keeps what it lacks of it.
        # After, not from: writes are whole and no two share a SOURCE_LSN,
        # so what is at it is held already, and may not be derivable any
        # more (a drop's closing still owed, its drop's segment gone).
        # Idempotent by SOURCE_LSN, so a crash during the catch-up is caught
        # up the same way at the next start. `decided` holds
        # what the live path audits too, so both write the same. On a start
        # from a snapshot, decisions before it are only those still owed;
        # they are below the audit's last SOURCE_LSN (a roll comes after
        # its audit), so they are skipped like the rest.
        if audited_to is None:
            writer.audit([])
        else:
            # A definition the audit lacks gets its quarantine first (see "The missing fact"
            # below), unless this start ends it: a check that goes is no problem of today, and
            # what is out goes with it.
            goes = {event.check for event, _ in changes}
            _write_missing(
                f.event.identity
                for f in facts
                if isinstance(f.event, CheckDefined) and f.event.check not in goes
            )
            self._audit(facts, [n for n in decided if n.lsn > audited_to])
        # A RetentionForced is written before its segment is deleted, so a
        # crash in between leaves segments it names: deleted now, whatever
        # the retention configured today, since the record says they went.
        if forced >= 0:
            _delete_up_to()
        # Replay brought back the hot tail and each series' newest sample,
        # and the newest closed segment is kept whatever its age: evict by
        # time as the last pass did, or a restart would answer reads with
        # data past the TTL.
        if self._retention is not None:
            self._registry.evict_before(self._clock() - self._retention.ttl_ms)

        # docs/adr/0034. As for the checks below: written when the scrapers' config
        # differs from the one the log last applied, so replay decides with
        # the config in force then, whatever shard.json says today. A log
        # that never had one is read as none, so a store that never had one writes
        # nothing. Before the checks' facts, though either order would do: the
        # two are independent.
        if scrapers != self._scraping_leaders.config:
            applied = ScrapersConfigApplied(scrapers, self._clock())
            [entry] = writer.append(applied)
            self._dispatch(entry)
            self._audit([Audited(entry.lsn, applied)])

        # docs/adr/0087. As many to a record as fit, in their order: a cut leaves whole
        # records, and the next start writes the rest. Options were a record a fact (1,000
        # checks: 1,000 syncs of the log, not 4) or this. One audit a record, over 65,535
        # bytes several of the audit's own. Each fact decides as it is applied: after the last
        # would be the same, as a start has one about a name, and takes a loop more. Before
        # what is owed is worked out, so that is in LSN order.
        while changes:
            fitting = writer.fits(changes)  # None: all, as in a slice
            record = writer.append_bundle(changes[:fitting], now)
            del changes[:fitting]
            made = [decision for fact in record for decision in self._change(fact)]
            self._audit([self._fact(fact) for fact in record], made)
            decided += made

        # The missing fact (problems as facts, "Recovery"): a check replay
        # quarantined at an LSN no fact in force says. A crash came between
        # L and its fact F (a deterministic bug: replay hit it again), or its
        # definition's bytes are none this release can run (docs/adr/0056). Or it
        # raised earlier than its fact's L, at L'
        # (an error of the environment, hit sooner this time): the fact for
        # L' makes the next start obey L' too, rather than replay [L', L)
        # into the check or not depending on whether the error comes back.
        # Options were writing none (two starts of one log disagreeing on
        # the check's decisions in [L', L)) or this, the rule for a
        # quarantine without a fact applied to one whose fact says another
        # L. The problem stays the one already open: its id and `since` don't
        # move (see Problems). Without it a deterministic bug and a crash in
        # that window would be silent again.
        #
        # Of a check whose life ended in the replay nothing is written, be it a mismatch or a
        # raise: it is no problem of today, and its end took it from `_quarantined`.
        #
        # When: after the check's definition, as the log and the audit are read in order
        # and a problem names a check. A check that raises as this start defines it has its
        # fact with that record, in one write of the audit (_quarantine). If the audit had the
        # definition alone and the process ended, the check might be well at the next start,
        # and nobody would be told that it was out. So at the catch-up too, the quarantine
        # comes before the audit: no cut leaves a definition audited without it. The rest are
        # here: checks in force, whose definition an earlier start audited.
        #
        # An environmental error and a crash before F: a clean replay either
        # reproduces L's record (the check is healthy, nothing is written) or
        # not, and quarantines the check at L, a DecisionMismatch (docs/adr/0049).
        # Options were writing nothing for a quarantine replay made (a
        # problem nobody sees) or this; a plain projection gets none, as live.
        _write_missing([key for key in self._quarantined if isinstance(key, str)])
        if self._unaudited:
            self._audit([])

        # What is owed (docs/adr/0082): everything decided, less what the log says went out.
        # Subtracted here, after the last drain, not as replay meets each Delivered: checks
        # are drained in bulk, so a Delivered can come before the decision it names.
        #
        # A name that is not owed is passed over, here and nowhere else: this log is not
        # damaged. It may name a notification that a closing superseded since, or one of a check
        # that is quarantined since before it. Options were refusing
        # the log (a check could then never be removed) or this. The cost: a Delivered
        # that names what was never decided goes unnoticed.
        self._owe(decided)
        for name in delivered:
            with suppress(NotOwed):
                self._owed.delivered(name)
        # What failed may be owed no more without having been sent: a closing superseded it.
        # With nothing left to send, no delivery
        # would ever close the problem. Asked here and not at the end of every write: live,
        # what is owed leaves only by a report, or by a closing that is itself owed.
        if not self._owed and self._problems.delivery_failed():
            self._record(DeliveryRestored(self._clock()))
            self._audit([])
        # A start never rolls (docs/adr/0029, "live equals
        # restart"). Live, a roll's retention and a compaction's commit
        # write facts into the segment that roll just began, and may fill
        # it; live rolls it only at the next batch's roll_and_retain(). A start
        # that rolled here would roll it at once: its durable LSN, its
        # manifest, its hot tail (so what a resend is refused as) and a
        # deletion it forced would all differ from the live store's until
        # that next batch. Options were:
        #   (a) looping rolls in roll_and_retain() until the active segment is under
        #       its size: changes the live cadence, needs an argument that
        #       it ends (a snapshot alone may exceed a tiny segment size),
        #       and runs retention on a segment the last pass just began;
        #   (b) a live roll right after such facts: (a) bounded to one roll,
        #       a second trigger for retention, and it ends only if that
        #       roll's own facts don't fill the segment again;
        #   (c) leaving the window and documenting it: live and a restart
        #       disagree right after retention and compaction act, where a
        #       recovery bug would hide;
        #   (d) no roll at start (this): a restart is the live store at that
        #       moment, and the full segment rolls at the next batch, as live.
        # What it gives up: an idle shard's TTL pass waits for its next
        # batch after a restart, as it does live; reads are bounded by the
        # clock (evict_before above) either way.

    def append(self, labels: Mapping[str, str], timestamp: int, value: float) -> int | None:
        """
        Append a sample, defining the series first if it is new.
        Returns the LSN of the sample, or None for an exact duplicate of one
        already written (it wrote nothing); raises if the sample is rejected.

        A batch of one: one record and one sync per call. Use append_batch to
        pay one sync for many samples.
        """
        result = self.append_batch([(labels, timestamp, value)])
        if result.rejected:
            raise result.rejected[0][1]
        return result.lsns[0]

    def append_batch(self, samples: Iterable[tuple[Mapping[str, str], int, float]]) -> BatchResult:
        """Append many samples as one record and one sync (group commit), or
        a few records, each synced before the next, if they don't fit one.

        Every sample is validated first; a sample out of order (also against
        an earlier one of the same series in this batch), one with an empty
        label value, or one the log can't encode is rejected and reported,
        and the rest are written. A sample written before, same time and
        value, is accepted as a duplicate and written again nowhere: a
        retried batch is idempotent. Checks see the samples once they are
        durable, in batch order, and what they decide is owed when this returns.
        """

        def _bounds() -> tuple[int | None, int | None]:
            """The sample times a batch accepts now: (oldest, newest), None for no bound.

            Too old: retention would delete it at the next roll, and a check
            would decide on data the store is about to forget. Too far in the
            future: data time is what retention compares with the wall clock,
            so one sample stamped 2030 would make its segment, and every older
            one, look recent for years; and its series would then refuse every
            honest sample until 2030 (the out-of-order guard). A margin (10 min
            by default) leaves room for clocks that are a little off.
            """
            if self._retention is None:
                return None, None
            now = self._clock()
            return now - self._retention.ttl_ms, now + self._retention.future_margin_ms

        self._writable()
        # Decide (record), make durable (log), then change state (dispatch):
        # nothing in memory ever reflects an event a crash could take back,
        # and a rejected sample leaves no trace anywhere. Checks run here, in
        # the write path, instead of a separate evaluator polling the store:
        # that is the point of gregoreo (decisions as soon as data arrives,
        # from exactly that data); what that costs against a real stack is
        # the stack benchmark's (docs/adr/0014), internal (docs/adr/0046).
        #
        # docs/adr/0013. The batch is explicit, chosen by the caller (a
        # scrape, a remote-write request), rather than formed in the
        # background from concurrent appends within a time window: no threads,
        # the same input always makes the same records, and "returned" still
        # means "durable". The price: checks see a sample only once its whole
        # batch is durable, so push latency grows by the time to write the
        # rest of the batch. Bad samples are rejected one by one rather than
        # failing the batch, as Prometheus does, so one stale sample doesn't
        # lose a scrape. Per sample, what is written or refused, and why, is
        # admission's (ingest/application/admission.py).
        # docs/adr/0049. The running checks decide each sample on the side
        # first (Deciding), so its decisions are written in its unit.
        deciding = Deciding(self._lives.running, self._lives.followers)
        registry, scraping = (
            self._registry.scratchpad(*_bounds()),
            self._scraping_leaders.scratchpad(),
        )
        admitted, write = self._admit(samples, registry, scraping, deciding)
        lsns: list[int | None] = [None] * admitted.count
        if admitted.accepted:
            facts: list[Audited] = []
            for position, event_lsns in write():
                index, events, sample = admitted.accepted[position]
                # [ScrapingLeaderChanged?, SeriesDefined?, SampleAppended, decisions...]
                at = next(i for i, e in enumerate(events) if isinstance(e, SampleAppended))
                lsns[index] = event_lsns[at]  # the sample's own, not its last decision's
                for i, (event, lsn) in enumerate(zip(events, event_lsns, strict=True)):
                    if isinstance(event, ScrapingLeaderChanged):
                        facts.append(Audited(lsn, event, sample=sample))
                    # A check whose decide raised at the sample: out before it
                    # applies it, now that it is durable, as if apply had raised.
                    if i == at and isinstance(event, SampleAppended):  # it is, at `at`
                        for check, error in deciding.raised(event):
                            self._quarantine(check, Recorded(lsn, event), error)
                    self._dispatch(Recorded(lsn, event, event_lsns[at] if i > at else None))
            self._mismatched(self._ledger.close())
            self._audit(facts, self._decided())
            self.roll_and_retain()
        return BatchResult(
            tuple(lsns),
            tuple(admitted.rejected),
            tuple(admitted.duplicates),
            tuple(admitted.not_leader),
            admitted.series_ids,
        )

    def roll_and_retain(self) -> None:
        """Roll the log if its active segment is full, starting the next with a snapshot,
        then delete what is past the shard's TTL. The end of a batch and of a drop."""

        # The phases: the closures (the retention pass, a sibling for each
        # deletion it makes), then the roll and the pass.
        #
        # `now` is passed: it is _retain's, not this scope's.
        def _forget(segment: Segment, reason: str, now: int) -> None:
            """Delete the oldest closed segment for retention: its RetentionForced first,
            written, dispatched and audited, then the segment (_delete_segment).

            Every deletion is a durable fact before its file goes (docs/adr/0042,
            "Every deletion is a fact before its file goes"), a TTL's as a disk
            limit's: the log's manifest is then derived at every LSN from the
            newest snapshot and the facts after it, and a start can tell a
            segment retention deleted from one that went missing. The record
            first, then the delete (see RetentionForced): a crash in between
            leaves a fact naming a segment still there, which the next start
            deletes (_delete_up_to). Audited before the delete too
            (docs/adr/0031): the fact is in the active segment, so a start would
            catch the audit up from it either way, but until that start audit.log
            is all a reader of it alone (the audit dashboard) has, and at no
            crash point may it show less than the medium lost: every segment gone
            is a RetentionEntry already there. Options were the delete first (a
            crash between left the file gone and the audit silent until the next
            start) or this, at no cost: the audit write happens either way.

            `now` is the pass's (_retain), the one its cutoff came from: the
            fact's `at` then says when the decision was made, the same for every
            deletion of a pass. Reading the clock again per fact would stamp a
            deletion with a time its cutoff was not computed from.
            """
            recorded = log.append(RetentionForced(segment.start, segment.end, reason, now))
            for entry in recorded:
                self._dispatch(entry)
            self._audit([Audited(entry.lsn, entry.event) for entry in recorded])
            self._delete_segment(segment.start)

        # `retention` is passed, self._retention as the caller found it not None.
        def _retain(retention: Retention) -> None:
            """One retention pass, after a roll (docs/adr/0029).

            Retention compares data time (a segment's newest sample) with the
            wall clock. Checks decide in data time only (docs/adr/0005); this is
            an operational policy, not a decision, and it changes none: checks
            hold their state, the snapshot holds what is owed and
            open, and the catalog every series. Options were data time alone
            (the newest sample seen as "now": one sample from a skewed clock
            would delete a shard's history) or wall time alone (this, with
            ingestion bounds keeping data time near it).
            """
            now = self._clock()
            cutoff = now - retention.ttl_ms
            # Past the TTL, oldest first, stopping at the first one that isn't:
            # only the oldest can go, or the log would have a gap. Never the
            # newest closed one: it holds the history right before the active
            # segment's snapshot, so a reader always has the latest whole segment,
            # however short the TTL. With the active one it is the hot tail, which a
            # start replays and a plain projection warms up from (see subscribe).
            # A segment without samples (deliveries, definitions) holds no data a
            # TTL protects, so it goes with its neighbours.
            for segment in log.segments()[:-2]:
                newest = segment.newest_timestamp
                if newest is not None and newest >= cutoff:
                    break
                _forget(segment, "ttl", now)
            # The disk limit, off unless configured: over it, the oldest closed
            # segment goes even within its TTL, the active one never (so the
            # limit is a target, not a quota). Like Prometheus' retention.size,
            # it wins over the TTL; like every deletion, each is a fact in the
            # log (see _forget).
            limit = retention.max_disk_bytes
            while limit is not None and log.size() > limit:
                *closed, _ = log.segments()
                if not closed:
                    break
                _forget(closed[0], "max_disk_bytes", now)
            # docs/adr/0030. Series nobody has written to within the TTL are
            # dropped, in one record. The comparison is ADR 0029's: the series'
            # newest sample time against the wall clock minus the TTL, as for
            # a segment and for the registry's samples. Options for when were
            # a timer or a check on every append (a thread the store has none
            # of, or a scan of every series per batch) or here, at the roll, at
            # the cadence of the rest of retention: a series may outlive its
            # TTL by up to one segment's time, as a segment does.
            #
            # Why only here, never in recovery: this decision reads the wall
            # clock, which a replay must not (it would drop what the original
            # run didn't, and differ with every restart). Options were deciding
            # again at the end of a replay (a store restarted after a pause
            # would drop on start, and a snapshot restart and a full replay
            # could disagree) or this: the decision is a fact in the log, the
            # SeriesDropped record, and replay applies what it recorded, so the
            # roll at the first batch after a start does what the replay did not
            # (never the start itself: it never rolls, ADR 0042).
            #
            # After the segment deletes, before eviction: a series' newest time
            # is kept by the registry past its samples' eviction, so the order
            # matters only in that the drop is recorded while the series is
            # still known, and eviction then has one series fewer to look at.
            stale = [sid for sid, t in self._registry.last_timestamps().items() if t < cutoff]
            if stale:
                self._drop(stale, DropReason.TTL, "")
            # docs/adr/0030. Dropped series whose drop's segment went above
            # leave the catalog. After the deletes, since those are what let a
            # series leave, and after the drops, so one pass sees the most;
            # a drop just written is in the active segment and stays until
            # that one is deleted, a TTL or more later. The registry's counter
            # goes in the new generation's header: it is the one count of IDs
            # handed out that survives their series leaving.
            log.compact_catalog(self._registry.next_id)
            self._registry.evict_before(cutoff)

        log = self._writable()
        # docs/adr/0027. Every batch ends here and a start does not (ADR 0042), so a segment that
        # filled up rolls once, between batches, live and after a restart alike. A report of
        # deliveries does not roll: what it fills, the next batch rolls.
        if log.roll(self.snapshot):
            # Before retention, as on replay it is before the facts this segment will hold: those
            # of retention's deletions then trim a registry whose marks name the new hot tail.
            self._rolled(log.segments()[-1].start)
            # docs/adr/0029. Retention right after a roll: the new segment's snapshot is durable,
            # so nothing before it is needed to start, and a roll is the only moment a segment
            # can become deletable (only closed ones are). Options were a timer (a thread, which
            # the store has none of, and a pass while a batch is half applied) or this.
            if self._retention is not None:
                _retain(self._retention)

    def _rolled(self, start: int) -> None:
        """Segment `start` begins, live or on replay: memory is the hot tail, which moved
        (docs/adr/0042)."""
        self._registry.roll(start)

    def snapshot(self, lsn: int) -> Snapshot:
        """The state now, for a segment starting at `lsn` (see EventLog.roll).
        A read: it changes nothing."""
        self._writable()
        # Public, not a closure: the tests holding a restart to live read it too.
        # What is owed is in it, so a delivery that never comes doesn't keep old
        # segments alive (docs/adr/0027). The cost: some 109 bytes a notification
        # owed, in every snapshot (gregoreo/ingest/docs/gotchas.md). OpenAlerts goes
        # in as it is: OK markers included, since a marker is what keeps an older
        # Delivered replayed after the snapshot from reopening an alert;
        # entries a closing covers it no longer holds (see OpenAlerts).
        return Snapshot(
            lsn,
            # The running ones. What waits is not there live, and a quarantined check's state
            # is not to be trusted.
            {identity: check.snapshot() for identity, check in self._lives.running.items()},
            self.owed,
            self._open.snapshot(),
            self._registry.last_timestamps(),
            # Both, always: their defaults mean no scrapers' config and no leaders, so a
            # snapshot without them would say so silently (docs/adr/0034).
            scrapers_config=self._scraping_leaders.config,
            scraping_leaders=self._scraping_leaders.table(),
            problems=self._problems.state(),
            # A start that replays from here holds each series' newest from
            # these (SeriesRegistry.restore_newest), as live holds it.
            newest_samples=self._registry.newest_samples(),
            definitions=self._definitions.snapshot(),
            newest_end=self._entities.newest_end,
        )

    def report_delivered(self, reports: Sequence[ReportedDelivery]) -> list[tuple[int, Exception]]:
        """Take notifications as delivered: writes one `Delivered` that names them, then a
        DeliveryRestored if delivery's problem was open. Returns (place in `reports`, error)
        of each refused, of which nothing is written: NotOwed (one named twice is owed
        once), or TooLargeForTheLog for one no record can hold, which stays owed.

        With `report_delivery_failed`, the only way in for a delivery (docs/adr/0082).
        """
        log = self._writable()
        # docs/adr/0006. At least once, not exactly once: that would need the message and
        # our record of it to commit together, which a webhook or a pager can't do. So a
        # crash before this fact is durable means the notification is sent again, never
        # skipped, and a receiver tells a repeat by (check, version, group, lsn).
        accepted: dict[NotificationName, Delivery] = {}
        refused: list[tuple[int, Exception]] = []
        for place, report in enumerate(reports):
            notification = self._owed.get(report.name)
            # Owed first, then the size: what is not owed is done with, whatever its size.
            if notification is None or report.name in accepted:
                refused.append((place, NotOwed(f"not owed: {report.name}")))
                continue
            delivery = Delivery.of(notification, report.at, report.receipts)
            try:
                log.check_fits(Delivered((delivery,)))
            except TooLargeForTheLog as error:
                refused.append((place, error))
            else:
                accepted[report.name] = delivery
        if accepted:
            # One fact for all, not one each: a storm of 500 alerts costs one synced record
            # (or a few, if it doesn't fit one), not 500.
            recorded = log.append(Delivered(tuple(accepted.values())))
            for name in accepted:
                self._owed.delivered(name)
            for entry in recorded:
                self._dispatch(entry)
            # Any delivery closes the problem, not only that of the notification that
            # failed: that one may be superseded, and then nobody ever delivers it.
            if self._problems.delivery_failed():
                self._record(DeliveryRestored(self._clock()))
            self._audit([Audited(entry.lsn, entry.event) for entry in recorded])
        return refused

    def report_delivery_failed(
        self, reports: Sequence[ReportedFailure]
    ) -> list[tuple[int, Exception]]:
        """Take notifications as failed: they stay owed. Writes a DeliveryFailed for the
        first one owed that a record can hold, unless delivery's problem is open already.
        Returns (place in `reports`, error) of each refused: NotOwed, or TooLargeForTheLog
        for one that was to be written and that no record can hold."""
        # Only the transition is a fact, or a receiver down for an hour would fill the WAL
        # with the same one. Whether the problem is open is the Problems projection's to
        # say, the one source, which replay rebuilds from the facts.
        log = self._writable()
        refused: list[tuple[int, Exception]] = []
        for place, report in enumerate(reports):
            name = report.name
            if self._owed.get(name) is None:
                refused.append((place, NotOwed(f"not owed: {name}")))
            elif not self._problems.delivery_failed():
                fact = DeliveryFailed(
                    name.check, name.version, name.group, name.lsn, report.error, report.at
                )
                try:
                    log.check_fits(fact)
                except TooLargeForTheLog as error:
                    refused.append((place, error))
                else:
                    self._record(fact)  # the problem is open from here on
                    self._audit([])
        return refused

    def report_bundle(self, bundle: Bundle) -> tuple[int, ...] | tuple[BundleRefusal, ...]:
        """Take a client's decisions about checks, all or none (docs/adr/0088, 0089): the LSN of
        the fact that holds for each report, in the order sent, or every refusal.

        An exception can leave memory behind the log, as the record may be durable by then:
        nothing may go on with the store after one. `log_failure_exits` ends the process."""
        log, at = self._writable(), self._clock()
        judged = judge(bundle, self._entities, log, at)
        if isinstance(judged, tuple):
            return judged
        record: list[Recorded[Bundle.Fact]] = []
        if judged.written:
            record = log.append_bundle([(fact, cited) for _, fact, cited in judged.written], at)
            # Durable. From here on as a start does with what it writes: lives begin and end in
            # _change, the one way for a replay too. It does not roll: as a report of
            # deliveries, what it fills the next batch rolls.
            made = [decision for fact in record for decision in self._change(fact)]
            self._owe(made)
            self._audit([self._fact(fact) for fact in record], made)
        return lsns_of(judged, record)

    def defined(self) -> tuple[Recorded[CheckDefined], ...]:
        """Read-only: the definitions in force, by name."""
        return tuple(self._definitions.snapshot().values())

    def _delete_segment(self, start: int) -> None:
        """Delete the oldest closed segment; a compaction of it is cancelled with it."""
        # Retention wins over compaction (docs/adr/0040, "Retention cancels an
        # open job"): the log deletes the segment's `.col` being written along
        # with its `.seg` (LogWriter.delete_segment), and the store forgets the
        # job, so the caller's next compaction_* call for it answers False and
        # the caller drops it. Options were refusing to delete a segment under
        # compaction (a slow or hung builder would then hold back a disk limit,
        # which exists for when the disk is filling up) or this.
        #
        # Memory is not touched here: the deletion's RetentionForced, written
        # and dispatched before (_forget), already dropped every held sample
        # written below the segment's end (SeriesRegistry.apply), and a
        # replay dispatches the same fact, so live equals restart (ADR 0029,
        # amendment) without the delete's own read. Options were trimming by
        # each series' newest time in the deleted segment, which the delete
        # read and handed back (a read the start that skips old segments
        # can't make, and an answer tied to the delete rather than to the
        # durable fact), or this.
        self._writable().delete_segment(start)
        if start == self._compacting:
            self._compacting = None

    # --- Segment compaction --------------------------------------------------
    #
    # docs/adr/0040, "Who builds, who writes, who commits". A builder (the
    # Compactor's child process, compactor.py; tests build in-process) turns a
    # closed `.seg` into `.col` records; the Compactor, between two frames,
    # calls these to begin the job, write the records in slices, and commit.
    # Each is a step of its own, not one call: so no frame waits behind a
    # whole segment's writes (bounded slices), and so the medium tests and the
    # sweeps drive every step deterministically.
    #
    # A job is cancelled (False, and
    # the caller drops it) when its segment is gone (retention deleted it,
    # which deletes its partial `.col` too) or when another job is open.
    # Options for the cancelled answer were raising (the caller would tell
    # a cancellation from a bug by the exception's type, and a cancellation
    # is ordinary: retention may run between any two steps) or a bool (this).

    @property
    def log_id(self) -> bytes:
        """Which log this store writes: what its builder builds a `.col` with.

        Fixed once the log is recovered (the store's constructor does that)."""
        return self._writable().log_id

    def compaction_backlog(self) -> tuple[int, int]:
        """How many closed segments wait to be compacted, and their bytes: every one
        but the newest closed that is still a `.seg`. Read-only.

        What the Compactor names in a WARNING when it gives up a job: oldest
        first, a segment that fails holds back every one behind it
        (docs/adr/0040, head-of-line blocking), and this is the cost. Bytes as
        `end - start`, a `.seg`'s size, from what the log keeps in memory:
        nothing is read."""
        waiting = [s for s in self._writable().segments()[:-2] if not s.compacted]
        return len(waiting), sum(s.end - s.start for s in waiting)

    def compactable(self) -> int | None:
        """The start of the segment to compact next (the oldest closed one but the
        newest, not compacted yet); None if none, or while a job is open."""
        return self._writable().compactable()

    def compaction_begin(self, start: int) -> bool:
        """Open the job of segment `start`: its empty `.col` beside its `.seg`.
        False, writing nothing, unless `start` is the compactable segment."""
        log = self._writable()
        # Asked of the log, the one that knows which segment is next: a
        # builder's job names the segment compactable when it was handed
        # out, and a roll or a delete since may have changed that (only a
        # delete can: a roll adds a younger segment, never an older one).
        if start != log.compactable():
            return False
        log.begin_compaction(start)
        self._compacting = start
        return True

    def compaction_write(self, start: int, records: Sequence[tuple[int, bytes]]) -> bool:
        """Append a slice of the builder's (type, payload) records to the open `.col`,
        each synced. False, writing nothing, if `start`'s job is not open.

        A record after the `.col`'s end is the caller's bug (ValueError, as
        the log raises it, nothing of the slice written): the records are
        the builder's, in its order. Under `ingest` what a step of the
        compaction raises is a log failure: the process
        fail-stops (exit 70) and the restart deletes the partial `.col`.
        Damage in them that the log can't see here is caught by the seal, at
        the commit.
        """
        log = self._writable()
        if start != self._compacting:
            return False
        log.write_compaction(records)
        return True

    def compaction_commit(self, start: int, physical_hash: bytes) -> bool:
        """Commit `start`'s job: seal the `.col`, check its hash is the builder's,
        write SegmentCompacted (synced, dispatched and audited, as a
        RetentionForced is), then retire the `.seg`. True once the `.col`
        holds the segment.

        False if the job is not open; and False, the job aborted (the `.col`
        deleted, the `.seg` kept, nothing written to the WAL), if the `.col`
        does not seal or its hash is not `physical_hash`: what the builder
        sent is not what was written, so the segment stays as WAL and may be
        compacted again. A failed write of the fact raises: the log has
        failed, as for any other write (docs/adr/0039).
        """
        log = self._writable()
        if start != self._compacting:
            return False
        # Two hashes agree or nothing is committed: the one the builder
        # computed over the records it made, and the one the log computed over
        # what it wrote. Options were trusting the log's alone (a record lost
        # or reordered between the builder and the store would be committed as
        # the segment, and only a restart's expand would find it) or both
        # (this).
        try:
            sealed, size = log.seal_compaction()
        except CompactionFailed:
            sealed, size = None, 0
        if sealed is None or sealed != physical_hash:
            self.compaction_abort(start)
            return False
        end = next(s.end for s in log.segments() if s.start == start)
        # The fact before the delete (docs/adr/0040's order: the `.col`
        # complete and durable, then the fact, then the `.seg` goes), and
        # audited before the delete too, as a forced deletion is: a crash
        # between leaves both forms, settled by the durable fact at recovery.
        recorded = log.append(SegmentCompacted(start, end, sealed, size))
        for entry in recorded:
            self._dispatch(entry)
        self._audit([Audited(entry.lsn, entry.event) for entry in recorded])
        log.retire_segment(start)
        self._compacting = None
        return True

    def compaction_abort(self, start: int) -> None:
        """Cancel `start`'s job: its `.col` deleted, its `.seg` kept. A no-op if
        that job is not open (cancelled already, or never begun)."""
        log = self._writable()
        if start != self._compacting:
            return
        log.abort_compaction()
        self._compacting = None

    def drop_series(self, matcher: Mapping[str, str], note: str) -> list[tuple[SeriesId, Labels]]:
        """Drop every series whose labels include `matcher`; returns them, in ID order.

        docs/adr/0030. An operator's command: `note` says who and why, free
        text kept in the log. The series leave the registry, every check and
        every read at the drop's LSN; an alert whose last firing series is
        dropped is closed there, with cause SERIES_DROPPED. Their samples
        stay in their segments until retention deletes those, unread. The
        same labels written again later are a new series, with a new ID.

        An empty matcher is refused (ValueError) before anything is written:
        it would drop every series, which should never be one typo away.
        Options were treating it as "everything", like `latest` does (a
        read can be repeated, a drop can't be undone), or an explicit flag
        for "all" (nobody has needed it yet). Matching nothing writes
        nothing and returns []. Like a batch, it may roll the log at its end.
        Only tests call it until the ingest port over Unix domain sockets does.
        """
        self._writable()
        if not matcher:
            raise ValueError("refusing to drop with an empty matcher: it matches every series")
        selected = self._registry.select(matcher)
        if selected:
            self._drop([series_id for series_id, _ in selected], DropReason.OPERATOR, note)
            self.roll_and_retain()
        return selected

    def _drop(
        self, series_ids: Sequence[SeriesId], reason: DropReason, note: str
    ) -> list[Recorded[SeriesDropped]]:
        """Write a drop, dispatch it record by record, and queue what it decided.

        The one write path for dropping (docs/adr/0030), whoever drops: an
        operator (drop_series) or retention by TTL. The roll is the
        caller's: drop_series ends with one, retention runs after one.
        Options were each caller writing and dispatching on its own (two
        copies of the order record, dispatch, decide, which must agree on
        every path) or this.
        """
        event = SeriesDropped(tuple(sorted(series_ids)), reason, note, self._clock())
        # The log splits a drop too big for one record; each part is
        # dispatched once durable, as the records of a batch are.
        recorded = self._writable().append(event)  # ValueError before anything is written
        facts = []
        for entry in recorded:
            facts.append(self._fact(entry))  # before dispatch: the labels go with it
            self._dispatch(entry)
        self._audit(facts, self._decided())
        return recorded

    def _settled(self) -> list[AlertTransition]:
        """What the touched checks decided since the last drain, and what those that went
        left. All of it counts (docs/adr/0089)."""
        decided, self._salvaged = self._salvaged, []
        touched, self._touched = self._touched, {}
        decided += [t for check in touched.values() for t in check.drain()]
        for decision in decided:
            self._open.record(decision)
        return decided

    def _decided(self) -> list[AlertTransition]:
        """Owe what the checks decided since the last drain; returns it for the audit, which
        keeps it but for a sample's (audit_order: the audit has those as recorded)."""
        decided = self._settled()
        self._owe(decided)
        return decided

    def _owe(self, decided: Iterable[Notification]) -> None:
        """Owe `decided`, in the order they are to be sent in. Sorted by the whole of
        that order, not by LSN alone: checks are drained in another order live than
        on a replay, and those of one LSN would go out in another order too."""
        named = [(NotificationName.of(n), n) for n in decided]
        for name, notification in sorted(named, key=lambda one: one[0].order):
            self._owed.decided(name, notification)

    def _fact(self, entry: Recorded[DomainEvent]) -> Audited:
        """A fact for the audit, with what the event alone doesn't say: an operator's
        drop the labels of its series, taken before the registry forgets them."""
        if isinstance(entry.event, SeriesDropped) and entry.event.reason is DropReason.OPERATOR:
            known = self._registry.labels()
            return Audited(entry.lsn, entry.event, tuple(known[i] for i in entry.event.series_ids))
        return Audited(entry.lsn, entry.event, context=entry.context)

    def _record[E: (CheckQuarantined, DeliveryFailed, DeliveryRestored)](self, event: E) -> None:
        """Write a problem fact, apply it to Problems, queue it for the other
        projections (see _queued), and hold it for the audit of the write it
        happened in (see _unaudited). A failed append raises: the store fails
        stop, as on any other write of the log."""
        # Problems at once, the rest later. A fact is written in the middle
        # of a dispatch (a check raised on an entry at L, and projections
        # after it in L's route, and the rest of L's record, have yet to see
        # theirs) or of a report, and its LSN is past all of that. Options
        # were (a) dispatching it at once, as before: a plain projection then
        # saw it before entries of lower LSN, and replay hands it over after
        # them, so live and replay disagreed on the order; (b) queuing it
        # whole, Problems too: the reports of deliveries read Problems, and
        # one would then read a state its own write already changed; or (c)
        # this: Problems now, the projections in LSN order, through _dispatch,
        # before any entry of a higher LSN and at the end of the write (_flush).
        # Problems still sees the log in LSN order: only problem facts and what
        # ends a version feed it, and what is left of L's record (samples, definitions, a leader
        # change) is neither.
        for entry in self._writable().append(event):
            self._unaudited.append(self._fact(entry))
            self._problems.apply(entry)
            self._queued.append(entry)

    def _flush(self, before: int | None = None) -> None:
        """Dispatch the queued facts with an LSN below `before` (all with None), in
        LSN order; Problems has them already (_record)."""
        # It cannot recurse: a fact goes to plain projections only, never to
        # a check (_dispatch), so a projection raising on it is quarantined
        # without a fact of its own, and the queue only empties here.
        while self._queued and (before is None or self._queued[0].lsn < before):
            self._dispatch(self._queued.popleft())

    def _audit(self, facts: list[Audited], decisions: Sequence[Notification] = ()) -> None:
        """Audit a write: its facts and decisions, and the problem facts written
        during it, in the audit's order. The write ends here: first its queued
        facts go to the projections (_flush)."""
        # Every write the store makes ends in an audit, and every fact queued
        # is one not yet audited (both are filled in _record), so this is the
        # one place that sees every write end. Options were a flush at each
        # end of a write (the batch, a fact of the start, a report, subscribe,
        # a drop, a forced delete: one forgotten leaves a fact undispatched
        # until the next write) or this.
        self._flush()
        # And the entries its dispatches made (recorded decisions, a drop's
        # phase closings: see _dispatch), in the audit's order (audit_order).
        written, self._unaudited = [*self._unaudited, *self._made], []
        self._made = []
        self._writable().audit(audit_order([*facts, *written], decisions))

    def audit(self) -> Iterator[AuditEntry]:
        """Read-only: the audit log, in order (docs/adr/0031); nothing for a log that
        keeps none.

        Every domain fact but raw data: decisions with what decided them,
        defined and removed checks, drops, forced deletions and deliveries,
        readable without the log, which may have aged out.
        """
        return self._log.read_audit()

    def latest(self, matcher: Mapping[str, str]) -> list[tuple[SeriesId, Labels, Sample]]:
        """Read-only: the newest sample of every series whose labels include `matcher`.

        Not part of the write path; it exists so a polling evaluator can be
        compared against checks evaluated on write.

        Exactly what a store restarted now would answer (live equals
        restart, ADR 0029, amendment): no sample older than the clock minus
        the TTL, which a restart's eviction drops, however long ago the last
        roll was (a deletion fact's dispatch does the same for a segment
        deleted within the TTL, and a roll for one that left the hot tail:
        SeriesRegistry.apply and roll).
        """
        # The bound at read time, by the predicate a start's eviction uses
        # (SeriesRegistry.evict_before keeps a sample at the cutoff, and so
        # does `latest`'s `oldest`). Options were a tick that evicts while a
        # shard is idle (the store has no thread and no timer) or this:
        # eviction stays what it was, a way to free memory at a roll, and no
        # read depends on when it ran.
        oldest = None if self._retention is None else self._clock() - self._retention.ttl_ms
        return self._registry.latest(matcher, oldest)

    def held(self, matcher: Mapping[str, str]) -> list[tuple[SeriesId, Labels, Sample]]:
        """Read-only: every sample in memory of the series whose labels include `matcher`,
        a copy, series in ID order, each in time order.

        It exists to show that memory is the hot tail (docs/adr/0042): live holds
        exactly what a restart holds. `latest` and `read_series` can't: one gives
        the newest alone, the other reads the log, and both leave out what is past
        the TTL by the clock, which memory lets go at the next roll."""
        return self._registry.held_samples(matcher)

    def read_series(
        self, matcher: Mapping[str, str], start_ts: int, end_ts: int
    ) -> list[tuple[SeriesId, Labels, Sample]]:
        """Read-only: (series ID, labels, sample) for each sample of every live series
        whose labels include `matcher` (every series for an empty one), with
        `start_ts <= timestamp < end_ts`, the shape `latest` answers in,
        as the log holds them in either form (docs/adr/0040, "The read API").
        In the log's order: segments oldest first, within a segment by
        series id, a series' samples in time order. Empty when start_ts >= end_ts.

        Dropped series are left out: the matcher is resolved through the
        registry, which a drop removes them from, though their samples stay
        in the segments until retention deletes those (docs/adr/0030). A
        series dropped and written again is a new series, read from its new
        samples only.
        """
        # Live equals restart (ADR 0029, amendment), as `latest`: no sample
        # older than the clock minus the TTL, by the predicate a start's
        # eviction uses (a sample at the cutoff stays). Why the store and not
        # the log: the bound is retention's, and the store holds the clock
        # and the retention; the log is storage and answers what it holds.
        # Options were the log taking a cutoff argument (every caller of the
        # log would have to know to pass it), the log reading a clock (a
        # second place retention's rule lives), or no bound (an idle shard, whose
        # segments past the TTL wait for the next roll to be deleted, would
        # answer with them, and a restart, which evicts on start, without:
        # the store's answer would depend on when it last rolled).
        if self._retention is not None:
            start_ts = max(start_ts, self._clock() - self._retention.ttl_ms)
        labels = dict(self._registry.select(matcher))
        # A list, not the log's lazy iterator: a caller holding an iterator
        # across a batch could see a segment deleted under it by the roll's
        # retention.
        return [
            (SeriesId(series_id), labels[SeriesId(series_id)], Sample(timestamp, value))
            for series_id, timestamp, value in self._log.read_series(labels, start_ts, end_ts)
        ]

    @property
    def owed(self) -> tuple[Notification, ...]:
        """The notifications still to go out, in the order they are sent in."""
        self._writable()
        return tuple(notification for _, notification in self._owed)

    @property
    def quarantined(self) -> tuple[Quarantine, ...]:
        return tuple(self._quarantined.values())

    def problems(self) -> tuple[Problem, ...]:
        """Read-only: the open problems, oldest first, as the log's facts say them."""
        return self._problems.open()

    def status_view(self) -> StatusView:
        """Read-only: the open problems and what their impact is computed from, now.

        Nothing here is stored: a quarantine's quarantined alerts are read from OpenAlerts,
        delivery's backlog from what is owed, at the moment of the call.
        """
        self._writable()  # as `owed`, whose copy of it all no frame can afford
        problems = self._problems.open()
        quarantined = {
            p.subject: self._open.open_count(p.subject)
            for p in problems
            if p.kind == "check_quarantined"
        }
        return StatusView(problems, MappingProxyType(quarantined), self._owed.summary())

    def series_labels(self, series_id: int) -> Labels | None:
        """Read-only: the labels of the series with this id, None once it was dropped;
        KeyError for an id never given to a series.

        Told apart by the counter alone: ids are never reused (docs/adr/0030). Over a log
        only read the counter can be behind: KeyError too for a drop the log let go."""
        try:
            return self._registry.labels_of(SeriesId(series_id))
        except KeyError:
            if 0 < series_id < self._registry.next_id:
                return None
            raise

    @property
    def scrapers(self) -> ScrapersConfig | None:
        """The scrapers' config in force, None for none."""
        return self._scraping_leaders.config

    def subscribe(self, projection: Projection) -> None:
        """Attach a new plain projection: warm it up from history, then keep it live.
        ValueError for a check, which comes by its definition alone.

        A test tool: only tests call it.
        """
        self._writable()
        # Options were writing a CheckDefined here (a second way in, beside the definitions)
        # or refusing (this): a check no fact defines would be gone at the next start, and
        # what it told would stay open at the receivers.
        if isinstance(projection, DecidingProjection):
            raise ValueError("a check is defined, not subscribed")
        # What it holds stopped half way through an entry, so nothing it says later could be
        # trusted. And its old place stays in the routes (see _take_out; none if it raised in
        # the warm-up below): taken again it would get each later sample twice. By id:
        # another that compares equal is not the one that raised.
        if id(projection) in self._quarantined:
            raise ValueError(f"this {type(projection).__name__} is quarantined")
        # The series it wants: routed during warm-up too, as on replay. The same samples reach
        # the projection either way, so warm-up costs what replay would.
        wanted: set[SeriesId] = set()
        # From the hot tail, the last two segments (docs/adr/0042, "What a local start
        # trusts, and `verify` checks"; gregoreo/facts/docs/gotchas.md): what a local restart
        # at this moment replays into it (`replay`, the same call the store's recovery
        # makes), so live equals restart; and once older segments are remote
        # (cold storage, stage 2) a warm-up must not fetch them. A projection
        # that needs the whole retained log reads it through `read_series`.
        #
        # Definitions still come in: those of the series alive below the
        # hot tail from the catalog, the rest as replay meets them, so a
        # projection knows every series alive at the hot tail's start, and one
        # dropped in the hot tail until its drop, as on a restart.
        entries = self._log.replay(self._log.hot_tail_start())
        for entry in entries:
            match entry.event:
                case SampleAppended(series_id, _) if series_id not in wanted:
                    continue
                case _ if withheld(entry.event, projection):
                    continue  # as live
                case (SeriesPhaseChanged() | AlertChanged()) as decision if self._inert(
                    decision, entry.cause
                ):
                    continue  # as live: an inert decision goes to no projection
            try:
                projection.apply(entry)
                match entry.event:
                    case SeriesDefined(series_id, labels) if wants(projection, labels):
                        wanted.add(series_id)
                    case SeriesDropped(series_ids):
                        # Gone, so no route to join (docs/adr/0030).
                        wanted.difference_update(series_ids)
                    case _:
                        pass  # nothing else changes which series it wants
            except Exception as error:  # noqa: BLE001 (quarantines the projection)
                self._quarantine(projection, entry, error)
                entries.close()
                return
        self._projections[id(projection)] = projection
        if not is_observer(projection):
            self._unobserving.append(projection)
        for series_id in wanted:
            self._routes[series_id] = (*self._routes[series_id], projection)

    def _dispatch(self, entry: Recorded[DomainEvent]) -> None:
        # The phases: the closures, what comes before the entry, then the entry by its kind.
        def _touch(projection: Projection) -> None:
            if isinstance(projection, Check):
                self._touched[projection.identity] = projection

        def _apply_to(
            projections: Iterable[Projection], told: Iterable[Recorded[DomainEvent]] = (entry,)
        ) -> None:
            # One that raises is taken out during the loop. So the running checks and
            # `_projections`, which change in place, are given as copies. `_unobserving` needs
            # none: it is made anew.
            for projection in projections:
                try:
                    for one in told:
                        projection.apply(one)
                    _touch(projection)
                except Exception as error:  # noqa: BLE001 (quarantines the projection)
                    self._quarantine(projection, entry, error)

        def _change_lives(replaced: Recorded[CheckDefined] | None) -> None:
            """The definition in force until this entry, `replaced`, ends its check's life, and
            the entry, if it is a definition, begins one."""
            if replaced is not None:
                ended = replaced.event.identity
                self._quarantined.pop(ended, None)
                # What it decided before is still to be told: it is in `_touched` until _change
                # settles, right after this.
                self._lives.stop(ended)
            if not holds(entry, CheckDefined):
                return
            self._begin(entry)
            # On a replay, a fact may say that it was out since here: it raised as it was told
            # of its series. Now, as before `_begin` there was no check to take out, and after
            # the lines below it would have been told of them again.
            self._obey(entry.lsn)
            if (check := self._lives.running.get(entry.event.identity)) is not None:
                # docs/adr/0089. It is told of the live series it follows, each as if it were
                # defined here, and of no sample: it judges what comes after its definition.
                # Options were a pass of the hot tail (a full one took 17.7 s, while no sample
                # is taken in, and the rule would then depend on where segments rolled), the
                # newest sample of each series in the registry (a start evicts it by the wall
                # clock and a replay does not, so the two would decide differently), or none
                # (this). Cost: a debounce begins anew with each redefinition.
                series = [
                    Recorded(entry.lsn, SeriesDefined(series_id, labels))
                    for series_id, labels in self._lives.taken(check)
                ]
                _apply_to([check], series)

        # Facts written before this entry go first: projections see the log
        # in LSN order, live as on replay (see _record).
        self._flush(entry.lsn)
        # The last sample's comparison ends before this entry applies, if it is
        # not one of that sample's decisions (DecisionLedger.ended says why).
        self._mismatched(self._ledger.ended(entry))
        # A drop's series' labels, which its phase closings are audited with:
        # the registry forgets them as it applies the drop, just below.
        dropped = entry.event.series_ids if isinstance(entry.event, SeriesDropped) else ()
        gone = {series_id: self._registry.labels_of(series_id) for series_id in dropped}
        # fatal on error: see the class docstring
        self._registry.apply(entry.event, entry.lsn)
        match entry.event:
            case SampleAppended(series_id, sample):
                # docs/adr/0034. Its cluster's `last_seen`, if its series
                # carries the cluster label of the scrapers' config in force: what
                # makes replay rebuild what decide saw live.
                self._scraping_leaders.observe(
                    self._registry.labels_of(series_id), sample.timestamp
                )
                # docs/adr/0049. What each check decided, taken at every
                # sample so no outbox piles up, and held to the record (the
                # decisions after this sample). Each running check's history is the one that
                # recorded them, as it had every sample since its definition. A copy of the
                # followers: one that raises leaves them. Checks first, then plain projections.
                decided = {}
                for check in [*self._lives.followers.get(series_id, {}).values()]:
                    try:
                        check.apply(entry)
                        _touch(check)
                        decided[check.identity] = check.decided()
                    except Exception as error:  # noqa: BLE001 (quarantines the projection)
                        self._quarantine(check, entry, error)
                _apply_to(p for p in self._routes[series_id] if id(p) in self._projections)
                self._ledger.applied(entry.lsn, entry.event, decided)
            case SeriesPhaseChanged() | AlertChanged():
                # docs/adr/0049. A recorded decision not inert (deciding.inert):
                # held to what apply just decided again, audited at its sample,
                # and, as the problem facts below, to every plain projection that is
                # no Observer. Not to a check: it decides
                # its own, and one that read another's could decide by it.
                if not self._inert(entry.event, entry.cause):
                    self._mismatched([self._ledger.recorded(entry.event)])
                    labels = self._registry.labels_of(entry.event.series_id)
                    self._made.append(self._ledger.fact(entry.event, labels, cause=entry.cause))
                    _apply_to(self._unobserving)
            case SeriesDefined(series_id, labels):
                route = []
                for projection in (*self._lives.running.values(), *self._projections.values()):
                    try:
                        projection.apply(entry)
                        _touch(projection)
                        if not wants(projection, labels):
                            continue
                        if isinstance(projection, Check):
                            self._lives.follow(series_id, projection)
                        else:
                            route.append(projection)
                    except Exception as error:  # noqa: BLE001 (quarantines the projection)
                        self._quarantine(projection, entry, error)
                # A projection that raised was quarantined before it could join.
                self._routes[series_id] = tuple(route)
            case Delivered(deliveries):
                for d in deliveries:
                    # A leading part delivers nothing (Delivery.last). A
                    # check's closing names no group; the closing itself is
                    # recorded where the fact that ended the check is applied (_change).
                    if d.last and d.name.group is not None:
                        self._open.delivered(d)
                # To every projection that isn't an Observer. An Observer
                # declares which series it wants, and a delivery is about
                # alerts, not series (docs/adr/0028). Sending it to all would
                # undo routing: every check touched, so drained, after every
                # report (docs/adr/0011).
                _apply_to(self._unobserving)
            case SeriesDropped(series_ids):
                # The registry forgot them (it ran first), so no sample of
                # them can come; their routes go too, or churn would grow
                # the table without bound. Then to every projection, not
                # just the series' observers: a drop is rare (a command, a
                # TTL sweep), an audit projection may want it, and the
                # routes were the series' only list of observers, so going
                # by them would be the same set at best. Checks act on it
                # (Check.apply): a group's last firing series closes
                # its alert.
                for series_id in series_ids:
                    del self._routes[series_id]
                self._lives.forget(series_ids)
                _apply_to((*self._lives.running.values(), *self._projections.values()))
                # Each dropped series' lifecycle ends here (docs/adr/0049):
                # derived, as the drop's alert closings, never recorded.
                self._made += closings(entry.lsn, entry.event, self._lives.running.values(), gone)
            case ScrapingLeaderChanged() | ScrapersConfigApplied():
                # docs/adr/0034. Then, as a Delivered, to every projection
                # that isn't an Observer: checks are unaware of scrapers (they
                # see one series per target), and touching every check at every
                # leader change would drain them all for nothing.
                self._scraping_leaders.apply(entry.event)
                _apply_to(self._unobserving)
            case CheckQuarantined() | DeliveryFailed() | DeliveryRestored():
                # Live, every fact is written by _record, which applied it to
                # Problems already, at its append: once is all.
                if not self._live:
                    self._problems.apply(entry)
                # Problems as facts: about the store, not about series, so
                # as a Delivered, to every projection that isn't an Observer
                # (a view of the problems may want them). Never to checks:
                # options were every projection (each fact would touch, so
                # drain, every check for nothing, and a check that read one
                # could decide by the store's health, which replay of a log
                # from a healthy store would not reproduce) or this.
                _apply_to(self._unobserving)
            case SegmentCompacted():
                # A fact about the log's storage, not about series, alerts or
                # the store's health. Options were every projection (each roll's
                # compaction would touch, so drain, every check, and a check
                # that read it could decide by how far compaction had got, which a store that never
                # compacts would not reproduce: the equivalence with an
                # uncompacted store, docs/adr/0040), none at all (an audit
                # projection could not see it), or every projection that is
                # not a check (this, as the problem facts above): the same
                # set live and on replay, since both come here.
                _apply_to(self._unobserving)
            case (CheckDefined() | CheckRemoved()) as event:
                replaced = self._definitions.in_force(event.check)
                self._entities.apply(Recorded(entry.lsn, event, context=entry.context))
                self._problems.apply(entry)
                _change_lives(replaced)
                # docs/adr/0085. Never to a check, as the problem facts above:
                # it would ignore the fact and be touched, so drained, for
                # nothing. It decides by samples and series alone, and is told
                # the same live and on replay.
                _apply_to(self._unobserving)
            # No case for "none of these": the fifteen are every kind of
            # DomainEvent, the union every caller is typed against, and
            # every event comes from the log's decoders or the store's own
            # writes, which make nothing else. (The registry, which ran
            # first, ignores what it doesn't know: it guards nothing here.)
            case RetentionForced():  # pragma: no branch (the fifteen kinds are every event)
                # To every plain projection: rare, and a fact an audit projection may want.
                # Not to a check, as the problem facts above: it decides by no deletion.
                _apply_to([*self._projections.values()])

    def _change(self, entry: Recorded[CheckDefined | CheckRemoved]) -> list[Notification]:
        """Dispatch a definition or a removal, and return what is decided by then: what the
        checks decided before it, and the CheckClosing of the identity it ends, if any,
        which closes all its alerts. A definition decides nothing else (docs/adr/0089)."""
        ended = self._definitions.in_force(entry.event.check)
        self._dispatch(entry)
        changes: list[Notification] = [*self._settled()]
        # Closing: one per identity, always, whether anything is known to be
        # open or not. It depends on the definitions and removals in the log
        # alone, so the same log closes the same way
        # whatever checks are configured today. Per series was the first
        # take (docs/adr/0026 says why it was dropped): a removed check's
        # series are known only from Delivered, and a FIRING that went out
        # just before a crash may have none.
        if ended is not None:
            changes.append(CheckClosing(ended.event.check, ended.event.version, entry.lsn))
            self._open.close(ended.event.identity, entry.lsn)
        return changes

    def _begin(self, definition: Recorded[CheckDefined]) -> None:
        """Begin the life of a definition's check; it is out at once if this release cannot run
        the bytes, which another release wrote (docs/adr/0056)."""
        try:
            self._lives.begin(definition)
        except InvalidDefinition as error:
            self._quarantine(definition.event.identity, definition, error)

    def _obey(self, upto: int) -> None:
        """On replay: quarantine each check whose fact's failed LSN is at or before
        `upto`, before it applies anything there (see _prepass). None is left at the end of
        the replay: a fact comes after the LSN it names, in the log or in a snapshot, so it
        is obeyed there at the latest. Live there is no fact left."""
        while self._facts and self._facts[0].failed_lsn <= upto:
            fact = self._facts.popleft()
            # None: its life ended before what is replayed, or replay quarantined it already,
            # earlier than its fact says (it raised at L' before L this time). It
            # stays out from L'; recovery writes the fact for L' (see recover).
            if (check := self._lives.stop(fact.identity)) is not None:
                logger.error(
                    "check %s quarantined at LSN %d, as its fact says",
                    fact.identity,
                    fact.failed_lsn,
                )
                self._take_out(check, fact.failed_lsn, fact.error, fact.cause)

    def _quarantine(
        self, out: Projection | str, entry: Recorded[DomainEvent], error: Exception
    ) -> None:
        """Take out what raised on `entry`: a projection, or the check that could not be built,
        by its identity alone."""
        # The sample a check was applying: labels, time, value and its LSN; None if the entry
        # was not a sample (a series' definition, a drop, its own definition). None for a plain
        # projection, of which no fact is written: one that `subscribe` warms up may raise at
        # a sample of a series dropped since, whose labels the registry no longer has.
        cause = None
        if isinstance(out, Check) and isinstance(entry.event, SampleAppended):
            sample = entry.event.sample
            labels = self._registry.labels_of(entry.event.series_id)
            cause = QuarantineCause(labels, sample.timestamp, sample.value, entry.lsn)
        # docs/adr/0007. Why quarantine, and not the alternatives:
        #   - fail the append: the record is already durable, so the caller
        #     would see an error for data that was in fact stored, and one
        #     buggy check would stop ingestion for everyone;
        #   - fail the store (stop the shard): the same bug is hit again on
        #     replay, so the store could never start again;
        #   - skip the record and carry on: the check's state may be half
        #     updated, and its later decisions would come from a state nobody
        #     can explain.
        # Quarantine keeps the data flowing and the other checks honest, and
        # is deterministic for deterministic bugs: replay quarantines at the
        # same LSN. The cost: an environmental error (out of memory) may not
        # repeat on replay, so live and restarted states can differ, and a
        # quarantined check stays out until it is replaced.
        #
        # Live, a check's quarantine is written down (CheckQuarantined), so
        # it is visible (the audit, /status) and a restart can find it rather
        # than decide it again. Right away, as soon as the check is out of
        # dispatch: the invariant is "after the failed LSN L, the check sees
        # nothing", and records between L and the fact (the rest of L's
        # batch) are harmless, since the check is already out and drained.
        # Options were writing it at the end of the batch (a crash in
        # between leaves no fact for a quarantine the batch's other records
        # already reflect) or this. Never on replay: replay only obeys
        # facts. Only for a check: a plain projection has no identity, so
        # its problem could be named by nothing and closed by nothing.
        name = out if isinstance(out, str) else getattr(out, "name", type(out).__name__)
        logger.error("projection %s quarantined at LSN %d", name, entry.lsn, exc_info=error)
        failure = ErrorValue.of(error)
        identity = self._take_out(out, entry.lsn, failure, cause)
        if self._live and identity is not None:
            self._record(CheckQuarantined(identity, entry.lsn, cause, failure, self._clock()))

    def _take_out(
        self, out: Projection | str, lsn: int, failure: ErrorValue, cause: QuarantineCause | None
    ) -> str | None:
        """Take a projection out of dispatch from `lsn` on, keeping what it decided
        before; both ways in: it raised (_quarantine), or its fact says (_obey). Returns the
        identity, if it is a check."""
        if isinstance(out, str):  # a check that could not be built
            self._quarantined[out] = Quarantine(None, lsn, failure, cause, out)
            return out
        if not isinstance(out, Check):
            # None there for one that raised as `subscribe` warmed it up. Its routes keep it
            # (see _routes in __init__). A list made anew, not changed: _dispatch may be going
            # through this one.
            self._projections.pop(id(out), None)
            self._unobserving = [p for p in self._unobserving if p is not out]
            self._quarantined[id(out)] = Quarantine(out, lsn, failure, cause)
            return None
        self._lives.stop(out.identity)
        self._touched.pop(out.identity, None)
        # Decisions from records before the failing one came from a sound
        # state and keep their place in delivery; whatever the failing
        # record produced is dropped with the half-updated state.
        try:
            self._salvaged += [t for t in out.drain() if t.lsn < lsn]
        except Exception:
            logger.exception("could not drain quarantined check %s", out.name)
        self._quarantined[out.identity] = Quarantine(out, lsn, failure, cause, out.identity)
        return out.identity

    def _inert(self, decision: Decision, cause: int | None) -> bool:
        stopped = self._quarantined.get(f"{decision.check}@{decision.version}")
        return inert(decision, [] if stopped is None else [stopped], cause=cause)

    def _mismatched(self, found: Sequence[Mismatch | None]) -> None:
        # The checks of these mismatches alone, not every check for each. Not one that an
        # earlier mismatch of its sample took out.
        running = self._lives.running
        mismatched(
            found,
            (running[m.identity] for m in found if m is not None and m.identity in running),
            self._quarantine,
        )

    def _writable(self) -> Log:
        if self._writer is None:
            raise RuntimeError("a read-only store takes no writes")
        return self._writer

    def close(self) -> None:
        self._log.close()

    def __enter__(self) -> TimeSeriesStore:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()
