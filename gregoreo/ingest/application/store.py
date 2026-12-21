import logging
import time
from collections.abc import Callable, Collection, Generator, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, replace
from types import MappingProxyType
from typing import Protocol

from gregoreo.facts.domain import (
    CheckQuarantined,
    CompactionFailed,
    ConfigApplied,
    Delivered,
    Delivery,
    DeliveryFailing,
    DeliveryRestored,
    DomainEvent,
    DropReason,
    ErrorValue,
    HAConfigApplied,
    HALeaderChanged,
    Labels,
    Projection,
    QuarantineCause,
    Recorded,
    RetentionForced,
    Sample,
    SampleAppended,
    SegmentCompacted,
    SeriesDefined,
    SeriesDropped,
    SeriesId,
)
from gregoreo.facts.domain.audit import DATA_EVENTS, Audited, AuditEntry, DecidingSample
from gregoreo.facts.domain.checks import (
    AlertChanged,
    AlertTransition,
    Cause,
    Check,
    CheckRemoved,
    DecidingProjection,
    MalformedState,
    Notification,
    SeriesPhaseChanged,
)
from gregoreo.facts.domain.events import holds
from gregoreo.facts.domain.ha import HAConfig, HALeaders, ScrapingScratchpad
from gregoreo.facts.domain.open_alerts import OpenAlerts
from gregoreo.facts.domain.problems import Problem, Problems, StatusView
from gregoreo.facts.domain.snapshot import ManifestEntry, Snapshot
from gregoreo.ingest.application.admission import Admitted, BatchResult, admit
from gregoreo.ingest.application.config import Retention
from gregoreo.ingest.application.deciding import (
    Deciding,
    DecisionLedger,
    audit_order,
    closings,
    compared,
    inert,
    is_decision,
    is_observer,
    mismatched,
    wants,
)
from gregoreo.ingest.application.delivery import Notifier, Silent, delivery_order, identity_of
from gregoreo.ingest.domain.registry import RecordScratchpad, SeriesRegistry, UnknownSeries

logger = logging.getLogger(__name__)


def _wall_ms() -> int:
    return time.time_ns() // 1_000_000


class Segment(Protocol):
    """A part of a log with segments: LSNs [start, end), its newest sample time."""

    @property
    def start(self) -> int: ...
    @property
    def end(self) -> int: ...
    @property
    def newest_timestamp(self) -> int | None: ...
    @property
    def compacted(self) -> bool: ...


class Log(Protocol):
    """EventLog without its encoding: what the store holds of the log once
    `TimeSeriesStore.__init__` has bound the encoding (see there)."""

    def append[
        E: (
            Delivered,
            ConfigApplied,
            RetentionForced,
            SeriesDropped,
            HAConfigApplied,
            CheckQuarantined,
            DeliveryFailing,
            DeliveryRestored,
            SegmentCompacted,
        )
    ](self, event: E) -> list[Recorded[E]]: ...
    def roll(self, snapshot: Callable[[int], Snapshot]) -> bool:
        """Start a new segment if the log has them and the active one is full.

        The new segment, starting at LSN L, begins with `snapshot(L)`; only
        once that is durable does it take events (docs/adr/0027). Called
        between batches, after the batch's delivery round, never inside one
        (docs/adr/0025); True if it rolled."""
        ...

    def recover(self) -> tuple[Snapshot | None, Iterator[Recorded[DomainEvent]]]:
        """The newest snapshot (None if the log keeps none), and the events the
        store replays: those `replay(replay_starts()[0])` gives, checked.

        The events include those before the snapshot's LSN: the registry
        and the projections that aren't restored from it need them. A log
        with segments starts at its hot tail (local recovery): the newest
        closed segment and the active one, after the catalog's definitions
        of the series alive below it."""
        ...

    def finish_recovery(self) -> None:
        """Once every event `recover` gave was read, and the reader refused nothing:
        make the log's repairs (cut torn tails, complete what derived files
        lack) and take writes from then on.

        Deferred out of the read so a log the store refuses during its
        replay (a snapshot it can't restore) is left exactly as found, as one
        the log refuses itself is (docs/adr/0024)."""
        ...

    def first_snapshot(self) -> Snapshot | None:
        """Once `recover` was called: the snapshot the replayed events follow,
        None if the log keeps none (it then holds every event).

        What HA state is seeded from (docs/adr/0034): the leaders come from
        their changes and the samples after them, and only the first
        replayed snapshot is followed by every event that moved them since.
        In a local start that is the hot tail's, trusted as every snapshot
        field is (docs/adr/0042, "What a local start trusts, and `verify`
        checks")."""
        ...

    def replay_starts(self) -> list[int]:
        """Once `recover` was called: the starts of the segments the replay crosses,
        oldest first; empty for a log without segments. The store replays
        from the first (`replay`), seeds the registry there (`restore_newest`,
        from `first_snapshot()`) and rolls it at each later one, as live
        rolls it (SeriesRegistry.roll)."""
        ...

    # A generator, not just an Iterator: subscribe closes a read it leaves
    # early, before it appends (a quarantine's fact).
    def replay(self, start: int) -> Generator[Recorded[DomainEvent]]:
        """What a store starting at segment `start` replays: the definitions of the
        series alive below it, then every event from it on."""
        ...

    def read_series(
        self, series_ids: Collection[int], start_ts: int, end_ts: int
    ) -> Iterator[tuple[int, int, float]]:
        """(series_id, timestamp, value) of the retained samples of `series_ids` with
        `start_ts <= timestamp < end_ts`: segments oldest first, within one by
        series id, then log order. A plain read, no clock (the store bounds it)."""
        ...

    def next_series_id(self) -> int:
        """Once every recovered event is read: no new series may get an ID below
        this. A log that replays every definition it ever wrote may say 0;
        one that keeps a series it no longer replays (a drop that aged out,
        docs/adr/0030) counts that series' ID here."""
        ...

    def close(self) -> None: ...

    # The audit log (docs/adr/0031): every domain fact but raw data, kept
    # past retention. A log that keeps one has it reach every write the
    # store makes: the store calls `audit` after each, with what it made
    # auditable (possibly nothing), before the caller hears of it.
    def audit(self, entries: Sequence[Audited]) -> None:
        """Append the entries, skipping those the audit already holds (by
        SOURCE_LSN: recovery's catch-up hands over some it has)."""
        ...

    def audited_to(self) -> int | None:
        """Once recovered: the audit's last SOURCE_LSN, -1 if empty; None for a log
        that keeps no audit (one that deletes nothing has every fact in its
        records, so recovery then derives nothing for it)."""
        ...

    def read_audit(self) -> Iterator[AuditEntry]: ...

    # Retention (docs/adr/0029), asked only of a log that rolled, so of one
    # with segments: the retained ones, oldest first, the last active; the
    # oldest closed one deleted; the bytes the log takes on its medium.
    def segments(self) -> Sequence[Segment]: ...
    def manifest(self) -> tuple[ManifestEntry, ...]:
        """The closed segments retained now, oldest first, as the next roll's
        snapshot names them: a segment leaves it with its durable
        RetentionForced, before its file goes (local recovery)."""
        ...

    def delete_segment(self, start: int) -> None:
        """Delete the oldest closed segment. RuntimeError, deleting nothing, while it
        is still in `manifest()`: its RetentionForced must be durable first,
        and that fact's dispatch already trimmed the registry."""
        ...

    def size(self) -> int: ...
    def compact_catalog(self, next_series_id: int) -> bool:
        """Let the series whose drop's segment is gone leave the log's catalog,
        noting that no new series gets an ID below `next_series_id`; True if
        anything left (docs/adr/0030)."""
        ...

    # Segment compaction (docs/adr/0040), asked only of a log with segments,
    # from the writer thread: a closed segment rewritten as a `.col` beside its
    # `.seg` (begin, write in slices, seal), committed by the store's
    # SegmentCompacted fact, then its `.seg` retired.
    @property
    def log_id(self) -> bytes:
        """Which log this is: what a `.col` is built with (and checked against)."""
        ...

    def hot_tail_start(self) -> int:
        """The newest closed segment's start (the active one's if none is closed).

        Asked of every log, not only one with segments: a check warming up
        gets no sample below it (subscribe, and recovery once `recover` was
        called). A log without segments is all hot tail: 0."""
        ...

    def compactable(self) -> int | None:
        """The oldest closed segment but the newest not compacted yet; None if
        none, or while a compaction is open."""
        ...

    def begin_compaction(self, start: int) -> None:
        """Create the segment's empty `.col`; ValueError unless it is `compactable()`."""
        ...

    def write_compaction(self, records: Sequence[tuple[int, bytes]]) -> None:
        """Append (type, payload) records to the open `.col`, each synced."""
        ...

    def seal_compaction(self) -> tuple[bytes, int]:
        """The `.col`'s physical hash and size in bytes once it ends in COL_END over
        what was written; CompactionFailed otherwise."""
        ...

    def retire_segment(self, start: int) -> None:
        """Once the SegmentCompacted with the sealed hash is durable: delete the
        `.seg`; the segment is read through its `.col` from then on."""
        ...

    def abort_compaction(self) -> None:
        """Close and delete the open `.col`, if any; the `.seg` stays. ValueError,
        deleting nothing, once its SegmentCompacted is durable: committed, the
        `.col` holds the segment, and what remains is to retire the `.seg`."""
        ...


class EventLog[Encoded](Log, Protocol):
    """Durable, ordered storage of the store's events.

    Domain events are written in batches: `encode` turns one sample's events
    into whatever the log stores, or raises ValueError if they can't be
    stored; `append_encoded` writes a batch of those and yields, as each part
    becomes durable, the LSN of every event. `append` writes a fact the
    store records on its own and returns it as recorded: a delivery round
    as one Delivered, or several if the round doesn't fit one record (all
    but the last then carry no position, -1); a ConfigApplied as one, or
    ValueError before anything is written if it doesn't fit; a
    RetentionForced as one, or ValueError before anything is written unless
    it names exactly the oldest closed segment in `manifest()` (which it
    then leaves); a SeriesDropped as one, or several if its
    series don't fit one record, one Recorded per record, each a whole
    SeriesDropped of some of the series, in ID order (docs/adr/0030), and a
    note too big to leave room for a single series in any record is
    ValueError before anything is written; a HAConfigApplied as one; a
    CheckQuarantined, DeliveryFailing or DeliveryRestored as one, or
    ValueError before anything is written if it doesn't fit one record; a
    SegmentCompacted as one, or ValueError before anything is written if it
    names no closed segment of the manifest, or one compacted already, or
    not the sealed `.col`'s hash and size.
    """

    def encode(self, events: Sequence[DomainEvent]) -> Encoded: ...
    def append_encoded(self, batch: Sequence[Encoded]) -> Iterator[tuple[int, list[int]]]: ...


@dataclass(frozen=True)
class Quarantine:
    """A projection taken out of dispatch because `apply` raised at `lsn`.

    `error` is a value, type name and message, never the exception: the
    quarantine is a fact a restart restores, and an exception object (its
    traceback, its frames) is neither stored nor compared. The log line
    keeps the traceback. `cause` is the sample being applied at `lsn`, None
    if it was not a sample: what a CheckQuarantined says, kept so recovery
    can write the fact of a quarantine replay made (see __init__).
    """

    projection: Projection
    lsn: int
    error: ErrorValue
    cause: QuarantineCause | None = None


class TimeSeriesStore:
    """The write path: the log is the single source of truth, everything else is derived.

    Projections (check state, for instance) are fed each event right after it
    is durable, so they react to data as it arrives instead of polling for it,
    and they never see anything a crash could take back.

    Checks' decisions are delivered at least once. A check decides alerts
    (docs/adr/0028): one per check, or one per group of `independent_by`
    values, each FIRING while a series of it is. Every decision waits in
    `pending`, ordered by LSN, until the notifier accepts it. Each delivery
    round is a `Delivered` event in the log: which transitions went out, to
    whom, how and where, and up to which LSN everything did. Projections see
    it like any other event. On restart the log rebuilds every decision, and
    those past the delivered position are owed again. Warming up a new check
    discards its decisions: they are about the past.

    Samples are routed: when a series is defined, the store asks each
    Observer whether it observes the series, and from then on hands that
    series' samples only to those that do (and to every projection that is
    not an Observer). Routes are the observers of each series. A sample
    costs the checks that track its series, not every check in the store.
    Definitions reach every projection.

    The checks it is given are the config (docs/adr/0026). A check's
    identity is its name and content hash, so a changed check is a new one.
    Whenever the set of identities differs from the last one applied, the
    store writes a ConfigApplied; at its LSN each identity that went gets
    one CheckRemoved (close all its alerts), and identities that came
    announce which alerts are FIRING after their warm-up. So does an
    identity not configured that is known to have an alert open (a check
    added with subscribe whose FIRING went out), for which a ConfigApplied
    is written even if the set is the same. Replay does the same at
    every ConfigApplied in the log, so a crash before those went out owes
    them again.

    A projection whose `apply` raises is quarantined: taken out of dispatch
    and its state no longer trusted. Decisions it made from earlier records
    are still delivered; whatever the failing record produced is dropped.
    The store always starts: replay quarantines a check where its fact says
    (below), and a plain projection where it raises again. The registry is
    not a projection: an error there means the log itself is inconsistent,
    and stays fatal.

    Problems are facts in the log: a check quarantined while the store runs
    live gets a CheckQuarantined, and delivery's transitions from working
    to failing and back a DeliveryFailing and a DeliveryRestored. The open
    ones are `problems()`, a projection of those facts, live and on replay.
    Recovery obeys them: a check whose fact is in force is quarantined at
    its failed LSN, whether or not it raises there again; a quarantine
    replay made without a fact gets one written; delivery's problem is open
    after a restart if the last delivery fact opened it. A fact for an
    identity not configured is a no-op (problems as facts, "Recovery").
    """

    @dataclass(frozen=True)
    class Held:
        """Checks sitting out of replay until the snapshot is restored, and the
        configured order of the projections to put them back in (the checks
        are the projections' deciding subset)."""

        snapshot: Snapshot
        checks: list[Check]
        projections: list[Projection]

    def __init__[Encoded](
        self,
        log: EventLog[Encoded],
        projections: Iterable[Projection] = (),
        notifier: Notifier | None = None,
        clock: Callable[[], int] = _wall_ms,
        config_sha: str = "",
        retention: Retention | None = None,
        ha: HAConfig | None = None,
        *,
        read_only: bool = False,
    ) -> None:
        """Rebuilds the registry and all projections from the log, records the
        config and the HA config if they changed, then delivers whatever is owed.

        `clock` gives wall time in ms. It stamps when a notification went
        out and when a config was applied, and with `retention` it says
        what is too old to keep (docs/adr/0029); checks decide in data time
        only. `config_sha` is the commit the checks came from, "" when none
        is known (checks built in code). `retention`: the tenant's TTL and
        disk limit, None to keep everything. `ha`: the tenant's HA pairs
        policy (docs/adr/0034), None for HA off.

        `read_only`: `gregoreo verify`'s store. It recovers the log and replays
        it as any start does, the snapshot restores included (so a section a
        check refuses is refused), and quarantines what the facts say, then
        stops: before finish_recovery (the log's repairs), before anything
        is written (a ConfigApplied, the audit's catch-up, retention's
        deletions) or delivered. Every write method raises RuntimeError.
        Options were a second replay for verify (two copies of the rules a
        start checks, which could drift apart; verify exists to check what a
        start does) or stopping this one early (this)."""

        # The phases: the fields; the closures after them (after: the type checker
        # infers a field from its first assignment); the replay (`for entry in entries`);
        # the checks end ("Nothing can refuse the log any more") and the repairs run;
        # then the writes a live store makes too ("The replay loop is over").
        def _ignore(lsn: int) -> None:
            """on_durable's default: nobody is told."""

        # The log's encoding is the log's own (bytes for a TenantLog, an int
        # for bench's memory log): the store only hands what `encode` made
        # back to `append_encoded`. So it is bound here, once, in one closure
        # that admits a batch with the log's encoder and returns the write of
        # what it admitted; the store holds the rest of the port as `Log`,
        # with no encoding in its type. Options were a store generic in the
        # encoding (invariant in it, as the port is: no default fits every
        # log, and each of the 139 annotations naming TimeSeriesStore would
        # need its log's encoding) or Any (an encoder swapped for another
        # log's type-checks). Cost accepted: the encoding cannot be named
        # outside this closure, and the port is two protocols, Log and
        # EventLog.
        def _admit(
            samples: Iterable[tuple[Mapping[str, str], int, float]],
            registry: RecordScratchpad,
            ha: ScrapingScratchpad,
            deciding: Deciding,
        ) -> tuple[Admitted, Callable[[], Iterator[tuple[int, list[int]]]]]:
            """The batch admitted with the log's encoder, and the write of it."""
            admitted = admit(samples, registry, ha, log.encode, deciding.decide, deciding.undo)
            return admitted, lambda: log.append_encoded(admitted.encoded)

        self._log: Log = log
        self._admit = _admit
        self._read_only = read_only
        self._clock = clock
        self._retention = retention
        # Whether this process has logged a delivery failure at WARNING yet
        # (_deliver_round): an outage already open in the log still gets one.
        self._warned_delivery = False
        self._registry = SeriesRegistry()
        self._projections = list(projections)
        # The checks, by id, in configured order (a dict keeps insertion
        # order): the one place the store keeps them, `_checks` their list.
        # By id, to the check itself: what tells a check from a plain
        # projection on a route, typed by the lookup. Options were a
        # runtime-checkable Protocol's isinstance (it inspects every member,
        # per dispatched event) or a set of ids and a TypeGuard (the type
        # checker told, not shown); and a list kept beside it, the same set
        # twice, synchronised wherever a check comes or goes, which could
        # drift (a quarantined check left in one of the two).
        self._checks_by_id: dict[int, DecidingProjection] = {
            id(p): p for p in self._projections if isinstance(p, DecidingProjection)
        }
        # Checks that got an event since the last drain, in projection order:
        # only they can have new transitions. By id, since checks may compare
        # equal; a quarantined check leaves both.
        #
        # Why: after routing, draining every check after every append was 72%
        # of push's cost with 1,000 checks (a sample reached 13 of them, the
        # drain all 1,000). Options were a "has transitions" flag on the
        # DecidingProjection protocol, which every check would have to keep
        # right, or the store tracking whom it dispatched to, which it
        # knows anyway. The second keeps the protocol as it is, for the
        # price of a dict lookup per dispatched event.
        self._touched: dict[int, DecidingProjection] = {}
        names = [c.name for c in self._checks]
        if duplicates := sorted({n for n in names if names.count(n) > 1}):
            raise ValueError(f"duplicate check names: {', '.join(duplicates)}")
        self._notifier = notifier if notifier is not None else Silent()
        self._quarantined: list[Quarantine] = []
        # Replaying the log, or running live: only live may append (the
        # replay loop never does). An explicit mode, set where the replay
        # loop ends. Options were telling replay apart by its call path (a
        # parameter threaded through _dispatch into _quarantine, which every
        # caller of _dispatch would have to pass right) or this: one flag
        # that _quarantine reads, false exactly while the loop runs.
        self._live = False
        # While the replay loop runs: the LSN below which no sample reaches a
        # check (the hot tail's start, set before the loop); 0 otherwise.
        # Options for where the rule lives were a second read for checks
        # (`read(hot_tail_start())` fed to them alone: but definitions before
        # the hot tail would then never reach them, and a check would track
        # none of the series defined earlier, which is nearly all of them),
        # filtering in the replay loop (but samples reach checks through the
        # routes, in _dispatch) or here, one comparison in _dispatch.
        self._hot_tail = 0
        # The open problems (docs/adr/0038). Built in and always present, fed
        # by _dispatch as the registry is. Options were a projection the caller
        # passes in (then a store could run without one, and the delivery
        # machine below, which reads it, would have nothing to read), or one of
        # self._projections (it would be quarantined if it raised, and its
        # state be untrusted exactly when problems happen). Built in, it is
        # never quarantined: an error in it is fatal, like the registry's, and
        # its apply raises on nothing.
        self._problems = Problems()
        # The LSN of the newest durable record applied (StatusView.durable_lsn):
        # set in _dispatch, which sees every event once it is durable, live
        # and on replay, and in _restore. -1 until the log holds anything.
        # Options were asking the log (a method every EventLog would need,
        # and the end it knows counts records the store never applies, a
        # snapshot's) or this: what the store itself has seen, for free.
        self._durable_lsn = -1
        # Told _durable_lsn once a batch's records are synced, before its
        # delivery round, and at every roll, whose snapshot record is synced
        # (deliver, which batches, drops and starts end in): how /status's
        # durable_lsn runs ahead of a view a stuck notify() keeps from being
        # published (on_durable).
        self._durable: Callable[[int], None] = _ignore
        # The segment whose compaction is open (compaction_begin to its commit
        # or abort), None if none: the store's own note of the job, so a
        # call for a job retention cancelled answers False. Options were
        # asking the log which compaction it has open (one more method on
        # every EventLog, for a fact the store already knows: it began the
        # job and it makes every delete) or this; _delete_segment clears it.
        self._compacting: int | None = None
        # Facts the store wrote on its own in the middle of a write (a
        # quarantine during a batch, delivery's fact in a round), waiting for
        # that write's audit: they are audited with it, sorted by LSN with
        # everything else, never alone (docs/adr/0031: auditing one alone
        # would move the audit's last SOURCE_LSN past decisions of the same
        # write not yet in it, and a crash would then lose those for good).
        self._unaudited: list[Audited] = []
        # Of those, the ones not yet dispatched to the projections, in LSN
        # order: Problems has them, the others get them in order (_record).
        self._queued: list[Recorded[DomainEvent]] = []
        self._salvaged: list[AlertTransition] = []  # from quarantined checks, not yet drained
        # docs/adr/0049. Recorded decisions held to apply's (_dispatch), and the
        # audit entries made of them and of drops' closings (_audit, catch-up).
        self._ledger = DecisionLedger()
        self._made: list[Audited] = []
        # Series -> the projections its samples go to, in projection order.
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
        # it is live (a new matcher means a new check, warmed up from the log).
        # Tuples, not lists: routes are read per sample and rebuilt only on
        # subscribe or quarantine, both rare.
        self._routes: dict[SeriesId, tuple[Projection, ...]] = {}

        # docs/adr/0026, 0028. What is open per identity and alert, to close
        # what a config change removes and to know where an announcement
        # starts from. Fed by the decisions kept of applied identities, live
        # and replayed, by every Delivered, and by every closing.
        self._open = OpenAlerts()
        # The identities in force: those of the last ConfigApplied in the log
        # (none before the first). Taken before replay, the configured set:
        # a check quarantined on replay is still configured.
        self._applied: frozenset[str] = frozenset()
        self._config: ConfigApplied | None = None  # the last one, for snapshots
        # Notifications that went out but that the delivered position doesn't
        # cover yet (another one of the same LSN failed). Replay can't tell
        # them from the unsent ones and owes them again, so a snapshot holds
        # them too: a restart from a snapshot then owes exactly what a
        # restart replaying the whole log would (docs/adr/0027).
        self._resend: list[Notification] = []
        configured = tuple(sorted(c.identity for c in self._checks))
        # Today's config (the checks given), which a problem fact must name to
        # be obeyed or shown on replay: a fact for an identity outside it is a
        # no-op (see _prepass), its check is not here to quarantine.
        self._configured = frozenset(configured)

        def _prepass() -> tuple[list[CheckQuarantined], set[str], set[str], dict[str, int]]:
            """Before replay: the quarantine facts in force, of configured identities,
            by failed LSN; the identities not configured that one names; the
            identities the snapshot has a section for that a ConfigApplied after
            it leaves out (see _hold); and per configured identity the LSN of the
            last ConfigApplied that leaves it out (see deciding.compared).

            In force: in the snapshot's problems or the retained records, and not
            followed by a ConfigApplied that leaves its identity out. That one
            ended the quarantine (the check went), and the identity coming back
            later is a new check. Of an identity's facts in force the first is
            kept that failed earliest, as the Problems projection keeps it (a
            second is written only for a replay that quarantined the check
            before the first's L, see recover). So what replay obeys is what
            Problems holds in force at the end of it, for the same log.
            """
            in_force: dict[str, Recorded[CheckQuarantined]] = {}
            removed: set[str] = set()
            left_out: dict[str, int] = {}

            def meet(fact: Recorded[CheckQuarantined]) -> None:
                known = in_force.get(fact.event.identity)
                if known is None or fact.event.failed_lsn < known.event.failed_lsn:
                    in_force[fact.event.identity] = fact

            if snapshot is not None:
                for opening in snapshot.problems:
                    if holds(opening, CheckQuarantined):
                        meet(opening)
            for entry in recovered:
                if holds(entry, CheckQuarantined):
                    meet(entry)
                elif isinstance(entry.event, ConfigApplied):
                    # A snapshot's fact may come after a record before it.
                    kept = set(entry.event.identities)
                    left_out |= dict.fromkeys(self._configured - kept, entry.lsn)
                    if snapshot is not None and entry.lsn > snapshot.lsn:
                        removed |= snapshot.checks.keys() - kept
                    in_force = {
                        identity: fact
                        for identity, fact in in_force.items()
                        if identity in kept or fact.lsn > entry.lsn
                    }
            # By failed LSN, then by the fact's own LSN: checks that raised on one
            # L were quarantined live in the order they raised, and their facts
            # written in that order, so replay takes them out in it too and
            # `quarantined` lists them as the live store did. Options were the
            # order they were met in (a snapshot's problems are met first, then
            # the records before it again, where an older fact of a check, closed
            # by a ConfigApplied since, moves the check behind another: a restart
            # listed two checks of one L the other way round, which
            # LiveAndRecovered found) or this.
            facts = [
                fact.event
                for fact in sorted(in_force.values(), key=lambda f: (f.event.failed_lsn, f.lsn))
                if fact.event.identity in self._configured
            ]
            return facts, set(in_force) - self._configured, removed, left_out

        def _hold() -> TimeSeriesStore.Held | None:
            """Take the checks the snapshot has a section for out of dispatch until it is
            restored; None without a snapshot. `removed` (_prepass's): identities a
            ConfigApplied after the snapshot left out, whose sections are not
            restored."""
            if snapshot is None:
                return None
            # Only a Check has a codec (snapshot/restore). Options for
            # other deciding projections were a codec method on the
            # DecidingProjection protocol (every check, test doubles too, would
            # need one) or this: one without a codec gets no section and warms
            # up from the hot tail on every start (see subscribe), which is
            # correct, only slower, and forgets what it saw before the hot tail.
            #
            # Nor a check quarantined before the snapshot. The store never writes a
            # section for one (a quarantined check is out of _checks), so one
            # there is not ours to trust; and held, it would sit out of dispatch
            # when replay meets its L, so _obey could not take it out, and the
            # restore would put it back to run. Not held, it warms up until L and
            # is quarantined there like any other.
            #
            # Nor a check whose identity a ConfigApplied after the snapshot left
            # out (docs/adr/0040, "The hot tail"): a config removed it at one start
            # and brought it back at a later one, with no roll in between, so the
            # section is of the object that ran before it went. CheckRemoved closed
            # that identity; the one back is a new check and warms up from the hot
            # tail, as any first-time add does (checks work on fresh data,
            # docs/adr/0040, "The hot tail"). Options were keeping the section (its
            # memory would reach back past the hot tail, across a time the check
            # did not exist, and the same config history would decide differently
            # with a roll in between or not), ignoring it when the identity was
            # removed (this), or keying sections by incarnation (a counter per
            # identity in every snapshot, a format change for the same answer). A
            # check subscribed again with no ConfigApplied in between still gets
            # its earlier section: subscribe writes nothing to the log to tell the
            # two apart, it is a test tool, and at-least-once delivery covers the
            # decision it may repeat.
            before = {f.identity for f in self._facts if f.failed_lsn < snapshot.lsn}
            taken = [
                c
                for c in self._checks
                if isinstance(c, Check)
                and c.identity in snapshot.checks
                and c.identity not in before
                and c.identity not in removed
            ]
            ids = {id(c) for c in taken}
            kept = TimeSeriesStore.Held(snapshot, taken, list(self._projections))
            self._projections = [p for p in self._projections if id(p) not in ids]
            self._checks_by_id = {i: c for i, c in self._checks_by_id.items() if i not in ids}
            return kept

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
                    self._registry.roll(at)
                else:
                    first = self._log.first_snapshot()
                    # The port's contract: a log with segments gives their first
                    # snapshot (TenantLog raises rather than give none). One that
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
                crossed += 1

        # `held` is passed: the replay sets it to None once restored.
        def _restore(held: TimeSeriesStore.Held) -> tuple[int, list[Notification]]:
            """Replay reached the snapshot: take its state; returns (delivered, decided)."""
            snapshot = held.snapshot
            # Decisions of checks warming up are about a past the snapshot already
            # accounts for (owed in its pending, or delivered): drop them.
            for check in self._checks:
                check.drain()
            self._salvaged, self._touched = [], {}
            labels = self._registry.labels()
            for check in held.checks:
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
            # Back in configured order, as if they had never sat out; whatever was
            # quarantined meanwhile stays out. Routes are rebuilt the way
            # SeriesDefined builds them, so the restored checks get their series'
            # samples and every route keeps projection order.
            alive = {id(p) for p in (*self._projections, *held.checks)}
            self._projections = [p for p in held.projections if id(p) in alive]
            # The checks are the deciding ones of those projections, in that
            # order, picked as __init__ picks them: the hold keeps the
            # configured order once, not a second list of the checks beside it.
            self._checks_by_id = {
                id(p): p for p in self._projections if isinstance(p, DecidingProjection)
            }
            self._routes = {
                series_id: tuple(p for p in self._projections if wants(p, series_labels))
                for series_id, series_labels in labels.items()
            }
            try:
                self._registry.restore_last_timestamps(snapshot.last_timestamps)
            except UnknownSeries as error:
                # A snapshot naming a series the log never defined is damage in
                # the snapshot, like a check section that isn't its type's, so it
                # is reported the same way: MalformedState, which the composition
                # root turns into WALCorrupted. Options were the registry raising
                # MalformedState itself (but UnknownSeries is right for a caller
                # passing a bad id, and the registry doesn't know where the ids
                # came from), the composition root catching UnknownSeries too
                # (it would also catch a bug elsewhere and call it corruption),
                # or translating here, the one place that knows the ids came
                # from a snapshot (this).
                raise MalformedState(
                    f"segment {snapshot.lsn}'s last timestamps: {error}"
                ) from error
            self._open.restore(snapshot.open_alerts)
            # The snapshot is a durable record at its segment's start: with no event
            # after it (retention may have deleted all before), it is the newest.
            self._durable_lsn = max(self._durable_lsn, snapshot.lsn)
            # The open problems: delivery's, so a restart while it fails writes no
            # second DeliveryFailing, and the quarantines, of configured
            # identities only, as on replay (_dispatch).
            self._problems.restore(
                entry
                for entry in snapshot.problems
                if not isinstance(entry.event, CheckQuarantined)
                or entry.event.identity in self._configured
            )
            self._config = snapshot.config
            self._applied = frozenset(snapshot.config.identities if snapshot.config else ())
            # Only decisions of identities applied at L stay owed, as on replay,
            # which keeps nothing else (_settle): a check added at runtime with
            # subscribe owes nothing across a restart on either path. A check
            # configured no more is closed by the ConfigApplied of this start,
            # whose CheckRemoved then supersedes what it owed (see __init__).
            #
            # Nor the decisions of a check quarantined before the snapshot, from
            # its L on: replay quarantined it there (it raised warming up, or its
            # fact says so), and a full replay drops what it decided from L, as
            # a live quarantine does. A snapshot can still hold some: one
            # written while the check ran, before a restart quarantined it
            # earlier than live (an L' below the fact's L, see recover). Options
            # were trusting the snapshot (a restart from a snapshot owing what a
            # replay of the whole log doesn't) or this.
            stopped = {
                q.projection.identity: q.lsn
                for q in self._quarantined
                if isinstance(q.projection, DecidingProjection)
            }
            return snapshot.delivered, [
                n
                for n in snapshot.pending
                if isinstance(n, CheckRemoved)
                or (
                    identity_of(n) in self._applied
                    and n.lsn < stopped.get(identity_of(n), n.lsn + 1)
                )
            ]

        def _obey(upto: int | None) -> None:
            """On replay: quarantine each check whose fact's failed LSN is at or before
            `upto` (every one left, for None), before it applies anything there (see
            _prepass)."""
            while self._facts and (upto is None or self._facts[0].failed_lsn <= upto):
                fact = self._facts.pop(0)
                check = next((c for c in self._checks if c.identity == fact.identity), None)
                # None: replay quarantined it already, earlier than its fact says
                # (it raised at L' before L this time). It stays out from L';
                # recovery writes the fact for L' (see recover).
                if check is not None:
                    logger.error(
                        "check %s quarantined at LSN %d, as its fact says",
                        fact.identity,
                        fact.failed_lsn,
                    )
                    self._take_out(check, fact.failed_lsn, fact.error, fact.cause)

        def _settle() -> list[AlertTransition]:
            """On replay: drain the checks, keeping the decisions of applied identities only.

            A check whose identity isn't applied is warming up (new in this
            config, or present while a config without it was in force): its
            decisions are about a past nobody was to be told of, as with subscribe.
            """
            kept = [t for t in self._drain_checks() if identity_of(t) in self._applied]
            for decision in kept:
                self._open.record(decision)
            return kept

        def _orphans(applied: frozenset[str]) -> set[str]:
            """Identities outside `applied` with an alert known open: to be closed."""
            return self._open.open_identities() - applied

        def _apply_config(entry: Recorded[ConfigApplied]) -> list[Notification]:
            """Dispatch a ConfigApplied and return what it decides at its LSN.

            Decisions before it are drained first, under the identities applied
            until now. Then, at its LSN: every identity that went, and every one
            not in it with an alert known open, gets one CheckRemoved, closing
            all its alerts; every alert (group) of an identity that came is
            brought from what is known to have been decided for it (nothing,
            for a new check: OK) to FIRING if a series of it is firing, OK
            otherwise.

            A PENDING series opens no alert (docs/adr/0028): receivers hear of
            an alert when a series of it fires.
            """
            self._dispatch(entry)
            kept = _settle()
            self._config = entry.event
            previous, self._applied = self._applied, frozenset(entry.event.identities)
            at = entry.lsn
            changes: list[Notification] = []
            # Closing: one per identity, always, whether anything is known to be
            # open or not. It depends on the identity sets of consecutive
            # ConfigApplied events alone, so the same log closes the same way
            # whatever checks are configured today. Per series was the first
            # take (docs/adr/0026 says why it was dropped): a removed check's
            # series are known only from Delivered, and a FIRING that went out
            # just before a crash may have none.
            for identity in sorted((previous | _orphans(self._applied)) - self._applied):
                name, _, version = identity.rpartition("@")
                changes.append(CheckRemoved(name, version, at))
                self._open.close(identity, at)
            # Announcing: from the check's state where its warm-up ended. Only a
            # check that is here and not quarantined has a state to tell; an
            # identity listed in the log whose check is gone announces nothing
            # (its CheckRemoved, when it goes, closes whatever it had told).
            checks = {c.identity: c for c in self._checks}
            for identity in sorted(self._applied - previous):
                if (check := checks.get(identity)) is None:
                    continue
                # Every alert of the check, which has a series in each group it
                # still decides for (a dropped series leaves its group only after
                # closing the alert, Check.apply, so none known open is
                # left out).
                for alert in check.alerts():
                    # Known from Delivered and earlier closings, its own decisions
                    # being warm-up: nothing for a new check, what a subscribed
                    # one told.
                    known = self._open.state(identity, alert.group)
                    if known is not alert.state:
                        announced = AlertTransition(
                            check.name,
                            check.version,
                            alert.group,
                            known,
                            alert.state,
                            at,
                            # The series' newest sample time: when the config met
                            # the data, in data time like every other decision
                            # (docs/adr/0005). The registry's newest time, not its
                            # newest sample: after a restart from a snapshot (or
                            # retention) samples may be gone, the time isn't.
                            self._registry.last_timestamp(alert.series_id),
                            alert.series_id,
                            alert.labels,
                            None,  # no sample decided this, the config did
                            Cause.CONFIG,
                        )
                        changes.append(announced)
                        self._open.record(announced)
            return [*kept, *changes]

        def _delete_up_to() -> None:
            """Delete the oldest closed segments that end at or before `forced`: the start's
            repair of RetentionForced facts whose delete a crash cut short. No second
            fact: the one there already says it, and took the segment out of the
            manifest."""
            # One highest end is enough only because forced deletes are always
            # of the oldest closed segment: every range a RetentionForced named
            # lies before it, so whatever ends at or before it went (or was to
            # go). Forced deletes in any other order would need each range.
            for segment in self._log.segments()[:-1]:
                if segment.end > forced:
                    break
                self._delete_segment(segment.start)

        # No Delivered record yet means nothing has gone out: everything is owed.
        # There are no logs from before delivery existed, so no "first start
        # on an old log" case to tell apart.
        # The highest position, not the last: part of a round too big for one
        # record carries none (-1), and a position never moves back anyway.
        delivered = -1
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
        self._facts, orphaned, removed, self._left_out = _prepass()
        # Checks warm up from the hot tail (docs/adr/0040, "The hot tail": by
        # position, and a restart follows the same rule). A check warming up
        # here, one the snapshot has no section for, gets no sample older than
        # the newest closed segment; _dispatch holds them back while replay is
        # before this LSN. Asked now, after `recover`: the segments are known,
        # a newest one without a snapshot already set aside, and nothing this
        # start writes moves it before the replay is over.
        self._hot_tail = self._log.hot_tail_start()
        # Eviction by position on replay (docs/adr/0042, "Memory is the hot
        # tail"): the registry is seeded at the first segment's start and rolled
        # at every later one, before the first entry at or past it, as live
        # rolled it there before that segment took events (deliver). So the
        # replay holds the hot tail and each series' newest, as live does.
        # And the replay starts at the first: in a local start the hot
        # tail's, so the store reads what `recover` read, and plain
        # projections warm up from there, as checks always did (docs/adr/0042,
        # "What a local start trusts, and `verify` checks"): a projection that
        # wants the whole retained log reads it through `read_series`.
        starts = self._log.replay_starts()
        entries = self._log.replay(starts[0]) if starts else iter(())
        # docs/adr/0034. Each HA cluster's leader, from the oldest snapshot
        # on, replaying every leader change, HA config and sample after it
        # (in _dispatch), never restored from the newest snapshot. Options
        # were the newest (what checks do: faster, but `last_seen` would
        # need the samples before it too, and nothing would check that the
        # log's changes lead to it) or the oldest (this): one
        # path for live and replay, and the log (TenantLog) checks every
        # change against the leader it replaces and every later snapshot's
        # leaders against the replay. The cost: an `observe` per replayed
        # sample, a dict lookup when HA is off.
        self._ha = HALeaders(None)
        if (first := self._log.first_snapshot()) is not None:
            self._ha.restore(first.ha_leaders, first.ha_config)
        # docs/adr/0027. With a snapshot at LSN L, everything before L is
        # replayed only for what the snapshot doesn't hold: the registry,
        # projections that aren't checks, and checks it has no section for
        # (new identities, quarantined ones, deciding projections without a
        # codec), which warm up as on any start. A check it has a section for sits out
        # until L, is restored there and replays only what follows. What was
        # decided before L (owed, delivered, open, the config in force) is
        # the snapshot's, so warm-up decisions there are dropped and a
        # ConfigApplied there closes and announces nothing: the snapshot
        # already holds what it decided.
        held = _hold()
        forced = -1  # the end of the last range a RetentionForced names
        # docs/adr/0031. The audit lags the log by at most the last write
        # (WAL first, then audit). Its facts from there on are taken as
        # replay meets them; their decisions come with every other one.
        audited_to = self._log.audited_to()
        facts: list[Audited] = []
        # An HA leader change's fact waits here for its cause, the sample
        # right after it: its index in `facts`. The live path knows the
        # sample when it writes the change; replay meets the change first,
        # then the sample's SeriesDefined (if it defined its series), then
        # its SampleAppended. Options were putting the sample into the WAL
        # event (the record holds those bytes already: a format change only
        # for the audit), looking ahead in `entries` (an iterator, read
        # once) or completing the fact when replay reaches the sample
        # (this). The log refuses a change its record doesn't follow with a
        # sample (TenantLog), so the next SampleAppended is that sample. If
        # one were missing anyway, the fact would stay without a sample and
        # the audit's encoder refuses it before writing anything.
        pending: int | None = None
        crossed = 0
        for entry in entries:
            _cross(entry.lsn)
            if held is not None and entry.lsn >= held.snapshot.lsn:
                delivered, decided = _restore(held)
                held = None
            # Before dispatch, after a restore: a check whose fact names L
            # never applies L, held behind the snapshot or not. One whose L
            # is before the snapshot warmed up until L (the store writes no
            # section for a quarantined check), and _restore dropped what
            # that warm-up decided, its salvaged decisions too.
            _obey(entry.lsn)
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
                if isinstance(entry.event, HALeaderChanged):
                    pending = len(facts)
                facts.append(self._fact(entry))
            match entry.event:
                case Delivered(up_to, _):
                    delivered = max(delivered, up_to)
                    self._dispatch(entry)
                case ConfigApplied() as event if held is None:
                    decided += _apply_config(Recorded(entry.lsn, event))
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
        mismatched(self._ledger.close(), self._checks_by_id.values(), self._quarantine)
        if held is not None:
            delivered, decided = _restore(held)
        # The replay is over: every entry from here on is new, so past the
        # hot tail's start anyway. Back to 0 all the same, so the live path
        # plainly holds nothing back, whatever a roll later makes the hot
        # tail.
        self._hot_tail = 0
        # Facts no retained entry reached: a snapshot's quarantine whose L
        # and fact are older than every retained record, and nothing at or
        # after L left to replay. Retention always keeps the newest closed
        # segment, so the store's own logs never leave one; a log that does
        # still gets its checks taken out.
        _obey(None)
        if read_only:
            # Everything a start checks was checked: what follows repairs
            # and writes.
            return
        # Nothing can refuse the log any more: now its repairs, before the
        # first write (the audit's catch-up below).
        self._log.finish_recovery()
        # The replay loop is over: from here on the store writes as a live
        # one does (the HA config, the config, delivery's facts below).
        self._live = True
        # IDs are never reused (docs/adr/0030): the log may hold series it
        # didn't replay (dropped, with their drop's segment gone), whose IDs
        # the registry never met.
        self._registry.restore_next_id(self._log.next_series_id())
        # Every check, in check order, so replay drains like the live path.
        # Before the deletes below: the audit must hold what replay decided
        # before a segment may go (docs/adr/0031).
        self._touched = {id(c): c for c in self._checks}
        decided += _settle()
        # docs/adr/0031. Catching up: everything after the audit's last
        # SOURCE_LSN, derived again; the audit keeps what it lacks of it.
        # After, not from: writes are whole and no two share a SOURCE_LSN,
        # so what is at it is held already, and may not be derivable any
        # more (a drop's closing still owed, its drop's segment gone).
        # Idempotent by SOURCE_LSN, so a crash during the catch-up is caught
        # up the same way at the next start. `decided` holds the decisions
        # of identities applied when they were made (_settle, _restore),
        # what the live path audits too, so both write the same. On a start
        # from a snapshot, decisions before it are only those still owed;
        # they are below the audit's last SOURCE_LSN (a roll comes after
        # its audit), so they are skipped like the rest.
        if audited_to is None:
            self._log.audit([])
        else:
            facts, self._made = [*facts, *self._made], []
            self._log.audit(audit_order(facts, [n for n in decided if n.lsn > audited_to]))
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

        # The missing fact (problems as facts, "Recovery"): a check replay
        # quarantined at an LSN no fact in force says. A crash came between
        # L and its fact F (a deterministic bug: replay hit it again), or the
        # check is new in this config and raised warming up in the replay,
        # which never appends. Or it raised earlier than its fact's L, at L'
        # (an error of the environment, hit sooner this time): the fact for
        # L' makes the next start obey L' too, rather than replay [L', L)
        # into the check or not depending on whether the error comes back.
        # Options were writing none (two starts of one log disagreeing on
        # the check's decisions in [L', L)) or this, the rule for a
        # quarantine without a fact applied to one whose fact says another
        # L. The problem stays the one already open: its id and `since` don't
        # move (see Problems). Without it a deterministic bug and a crash in
        # that window would be silent again. Written here,
        # after replay and the audit's catch-up, before delivery and before
        # this start's ConfigApplied, as a live quarantine is written right
        # away: at the first moment the store may write. A crash before it
        # is durable leaves the same log, so the next start writes it then.
        #
        # An environmental error and a crash before F: a clean replay either
        # reproduces L's record (the check is healthy, nothing is written) or
        # not, and quarantines the check at L, a DecisionMismatch (docs/adr/0049).
        # Options were writing nothing for a quarantine replay made (a
        # problem nobody sees) or this; a plain projection gets none, as live.
        for quarantine in self._quarantined:
            check = quarantine.projection
            if (
                isinstance(check, DecidingProjection)
                and self._problems.failed_lsn(check.identity) != quarantine.lsn
            ):
                fact = CheckQuarantined(
                    check.identity,
                    quarantine.lsn,
                    quarantine.cause,
                    quarantine.error,
                    self._clock(),
                )
                self._record(fact)
        if self._unaudited:
            self._audit([])

        # docs/adr/0034. As for the checks below: written when the HA config
        # differs from the one the log last applied, so replay decides with
        # the config in force then, whatever tenant.json says today. A log
        # that never had one is HA off, so a store that never had HA writes
        # none. Before the ConfigApplied, though either order would do: the
        # two are independent, and neither decides anything at its LSN.
        if ha != self._ha.config:
            applied = HAConfigApplied(ha, self._clock())
            [entry] = self._log.append(applied)
            self._dispatch(entry)
            self._audit([Audited(entry.lsn, applied)])

        # Written whenever the set differs, so also on the first start with
        # checks and when the last check goes; two empty sets are equal, so a
        # store that never had checks writes none. Before delivering, so the
        # closings and announcements go out in the same LSN order as the rest.
        #
        # Options for when to write it: (a) only when the config's commit
        # changes, which misses checks built in code and gives transitions no
        # LSN when no commit is known; (b) on every start, a record per
        # restart that says nothing new; (c) when the identities change
        # (this): exactly when something is closed or announced.
        #
        # Also when an identity not configured has an alert known open: a
        # check added with subscribe is in no ConfigApplied, so nothing would
        # ever close what it told receivers. Options were (a) leaving it open
        # (an alert nobody will ever resolve), (b) closing it when subscribe
        # adds it to the running set (a ConfigApplied at runtime, which ADR
        # 0026 avoids) or (c) this: at the next start, a ConfigApplied with
        # the same set, whose closings `_apply_config` derives from what is
        # open at its LSN, so a replay of it closes the same.
        #
        # And when a quarantine fact in force names an identity not
        # configured (a check added with subscribe, quarantined, and a
        # config without it now): replay ignored the fact (_prepass), so no
        # quarantine is shown for a check that isn't there, but the log
        # would still say it is open, and the identity configured at a later
        # start would be quarantined by it. Options for closing it were (a)
        # nothing in the log (the closing then depends on today's config
        # alone, and the same identity coming back is not a new check), (b)
        # a closing fact of its own (a fourth fact for what a ConfigApplied
        # already says) or (c) this: the ConfigApplied of this start, the
        # same set, whose identities the fact's is not in, closes it in
        # Problems, for every replay after, as a config dropping a
        # configured check does (ADR 0026: written when it closes something).
        if frozenset(configured) != self._applied or _orphans(frozenset(configured)) or orphaned:
            event = ConfigApplied(config_sha, configured, self._clock())
            [entry] = self._log.append(event)
            changes = _apply_config(entry)
            # Its closings and announcements are of applied identities by
            # construction; whatever was decided before it is audited already.
            self._audit([Audited(entry.lsn, event)], [n for n in changes if n.lsn == entry.lsn])
            decided += changes

        self._delivered = delivered
        # A closing supersedes every earlier decision of its identity, owed
        # or not (docs/adr/0026: one closing for the whole check; receivers
        # tolerate a resolve without a trigger). Options were delivering
        # them first, then the closing (what the log alone can't always do:
        # a full replay makes no decisions for a check that isn't configured
        # today, a snapshot restart may still hold them) or this, the same
        # on every path. A re-added identity starts afresh, from its
        # announcement.
        closed: dict[str, int] = {}
        for n in decided:
            if isinstance(n, CheckRemoved):
                identity = f"{n.check}@{n.version}"
                closed[identity] = max(n.lsn, closed.get(identity, -1))
        self._pending = sorted(
            (
                n
                for n in decided
                if n.lsn > delivered
                and (isinstance(n, CheckRemoved) or n.lsn >= closed.get(identity_of(n), -1))
            ),
            key=delivery_order,
        )
        # A start delivers, but never rolls (docs/adr/0029, "live equals
        # restart"). Live, a roll's retention and a compaction's commit
        # write facts into the segment that roll just began, and may fill
        # it; live rolls it only at the next batch's deliver(). A start
        # that rolled here would roll it at once: its durable LSN, its
        # manifest, its hot tail (so what a resend is refused as) and a
        # deletion it forced would all differ from the live store's until
        # that next batch. Options were:
        #   (a) looping rolls in deliver() until the active segment is under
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
        # What it gives up: an idle tenant's TTL pass waits for its next
        # batch after a restart, as it does live; reads are bounded by the
        # clock (evict_before above) either way.
        self._deliver_round()

    @property
    def _checks(self) -> list[DecidingProjection]:
        """The checks in configured order, read from `_checks_by_id`, never kept apart.
        A copy per read: the per-sample paths read the dict's view instead."""
        return list(self._checks_by_id.values())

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
        durable, in batch order, and transitions are delivered once for the
        whole batch.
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
        # docs/adr/0049. The applied checks decide each sample on the side
        # first (Deciding), so its decisions are written in its unit.
        deciding = Deciding(self._checks_by_id, self._applied, self._routes)
        registry, ha = self._registry.scratchpad(*_bounds()), self._ha.scratchpad()
        admitted, write = self._admit(samples, registry, ha, deciding)
        lsns: list[int | None] = [None] * admitted.count
        if admitted.accepted:
            facts: list[Audited] = []
            for position, event_lsns in write():
                index, events, sample = admitted.accepted[position]
                # [HALeaderChanged?, SeriesDefined?, SampleAppended, decisions...]
                at = next(i for i, e in enumerate(events) if isinstance(e, SampleAppended))
                lsns[index] = event_lsns[at]  # the sample's own, not its last decision's
                for i, (event, lsn) in enumerate(zip(events, event_lsns, strict=True)):
                    if isinstance(event, HALeaderChanged):
                        facts.append(Audited(lsn, event, sample=sample))
                    # A check whose decide raised at the sample: out before it
                    # applies it, now that it is durable, as if apply had raised.
                    if i == at and isinstance(event, SampleAppended):  # it is, at `at`
                        for check, error in deciding.raised(event):
                            self._quarantine(check, Recorded(lsn, event), error)
                    self._dispatch(Recorded(lsn, event, event_lsns[at] if i > at else None))
            mismatched(self._ledger.close(), self._checks_by_id.values(), self._quarantine)
            # The batch's facts (a check raised) to the projections, after
            # every record of it: the LSN below then counts them too.
            self._flush()
            # Durable and applied: say so now, before the round, whose
            # notify() may take as long as the notifier likes.
            self._durable(self._durable_lsn)
            self._audit(facts, self._decided())
            self.deliver()
        return BatchResult(
            tuple(lsns),
            tuple(admitted.rejected),
            tuple(admitted.duplicates),
            tuple(admitted.not_leader),
        )

    def deliver(self) -> None:
        """Notify pending transitions in LSN order, stopping at the first failure.

        A failure is logged, not raised: the sample is already durable, and
        whatever wasn't delivered stays pending for the next try. A Delivered
        record is appended once per round, and only passes an LSN when every
        transition with that LSN went out; a crash before it is durable means
        re-delivery, which at-least-once allows. A round that starts or ends
        a failure writes a fact after it, DeliveryFailing or DeliveryRestored
        (see _delivery_fact); a failed append of either raises.

        Then the log may roll, starting a segment with a snapshot: here,
        after the round, so the snapshot holds what the round changed. After
        a roll, retention deletes what is past the tenant's TTL.
        """

        # The phases: the closures (the round's retention, a sibling for each
        # deletion it makes), then the round, the roll and the retention pass.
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
            recorded = self._log.append(RetentionForced(segment.start, segment.end, reason, now))
            for entry in recorded:
                self._dispatch(entry)
            self._audit([Audited(entry.lsn, entry.event) for entry in recorded])
            self._delete_segment(segment.start)

        # `retention` is passed, self._retention as the caller found it not None.
        def _retain(retention: Retention) -> bool:
            """One retention pass, after a roll (docs/adr/0029); True if it dropped series.

            Retention compares data time (a segment's newest sample) with the
            wall clock. Checks decide in data time only (docs/adr/0005); this is
            an operational policy, not a decision, and it changes none: checks
            hold their state, the snapshot holds what is owed, delivered and
            open, and the catalog every series. Options were data time alone
            (the newest sample seen as "now": one sample from a skewed clock
            would delete a tenant's history) or wall time alone (this, with
            ingestion bounds keeping data time near it).
            """
            now = self._clock()
            cutoff = now - retention.ttl_ms
            # Past the TTL, oldest first, stopping at the first one that isn't:
            # only the oldest can go, or the log would have a gap. Never the
            # newest closed one: it holds the history right before the active
            # segment's snapshot, so a check that starts (a new config, a
            # subscribe) always has a segment's worth of recent data to warm up
            # from, however short the TTL, and a reader the latest whole segment.
            # With the active one it is the hot tail, all a check warms up from
            # (see subscribe): so a TTL never shortens a warm-up below it.
            # A segment without samples (deliveries, configs) holds no data a
            # TTL protects, so it goes with its neighbours.
            for segment in self._log.segments()[:-2]:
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
            while limit is not None and self._log.size() > limit:
                *closed, _ = self._log.segments()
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
            # (never the start itself: it ends with a delivery round and never
            # rolls, ADR 0042).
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
            self._log.compact_catalog(self._registry.next_id)
            self._registry.evict_before(cutoff)
            return bool(stale)

        self._writable()
        self._deliver_round()
        # docs/adr/0027. Options for when to snapshot were before the round
        # (the round's Delivered then lands after the snapshot and is
        # replayed, which works but keeps owed notifications in a snapshot
        # that are delivered a moment later) or after (this): a store that
        # restarts from it owes the least. Every batch ends here and a start
        # does not (it delivers only, ADR 0042), so a segment that filled up
        # rolls once, between batches, live and after a restart alike.
        #
        # docs/adr/0029. Retention right after a roll: the new segment's
        # snapshot is durable, so nothing before it is needed to start, and
        # a roll is the only moment a segment can become deletable (only
        # closed ones are). Options were a timer (a thread, which the store
        # has none of, and a pass while a batch is half applied) or this.
        rolled = self._log.roll(self.snapshot)
        if rolled:
            # Live equals restart (ADR 0029, amendment): the new segment's
            # snapshot record is synced at its start, so it is the newest
            # durable thing, live as after a restart, which counts it
            # (_restore). Told to the writer too, at once: its
            # on_durable call in append_batch came before this round, and
            # /status would otherwise publish the snapshot only at the next
            # view (Writer._publish takes the view's max). Options were
            # leaving the live store behind a restart (what /status showed
            # differed by whether the process had restarted since the roll)
            # or this.
            start = self._log.segments()[-1].start
            self._durable_lsn = max(self._durable_lsn, start)
            self._durable(self._durable_lsn)
            # Eviction by position (docs/adr/0042, "Memory is the hot tail"):
            # memory is the hot tail, which this roll moved. Before
            # retention, as replay does it before the facts this segment
            # will hold: retention's deletion facts then trim a registry
            # whose marks already name the new hot tail, live and on replay.
            self._registry.roll(start)
        if rolled and self._retention is not None and _retain(self._retention):
            # A TTL drop's closings are queued; a tenant that stopped writing
            # would keep a dead alert FIRING until its next write, and that
            # is exactly when TTL drops happen. So one more round, here.
            # Options were leaving them to the next call (the wait above),
            # looping deliver() (which could roll again, and run retention
            # on a segment the drop's own records just started), or one
            # bare round (this): it appends a Delivered but never rolls, so
            # it cannot recurse; the next call rolls if that filled the segment.
            self._deliver_round()

    def snapshot(self, lsn: int) -> Snapshot:
        """The state now, for a segment starting at `lsn` (see EventLog.roll).
        A read, writer thread only: it changes nothing."""
        # Public, not deliver's closure: the tests holding a restart to live read it too.
        # Pending notifications are in it, so a notifier that is down never
        # keeps old segments alive (docs/adr/0027). OpenAlerts goes in as it
        # is: OK markers included, since a marker is what keeps an older
        # Delivered replayed after the snapshot from reopening an alert;
        # entries a closing covers it no longer holds (see OpenAlerts).
        return Snapshot(
            lsn,
            {c.identity: c.snapshot() for c in self._checks if isinstance(c, Check)},
            (*self._resend, *self._pending),
            self._delivered,
            self._open.snapshot(),
            self._registry.last_timestamps(),
            self._config,
            # Both, always: their defaults mean HA off and no leaders, so a
            # snapshot without them would say so silently (docs/adr/0034).
            ha_config=self._ha.config,
            ha_leaders=self._ha.table(),
            problems=self._problems.state(),
            # A start that replays from here holds each series' newest from
            # these (SeriesRegistry.restore_newest), as live holds it.
            newest_samples=self._registry.newest_samples(),
        )

    def _deliver_round(self) -> None:
        def _record_round() -> list[Audited]:
            """Take the `sent` first pending notifications as delivered and write the
            round's Delivered, if it says anything; returns it as audited."""
            done, self._pending = self._pending[:sent], self._pending[sent:]
            # One sample can make several checks change state, so several
            # transitions share an LSN. The position may only pass an LSN once all
            # of them went out, or a restart would lose the ones that didn't.
            owed_lsn = self._pending[0].lsn if self._pending else None
            safe = [t.lsn for t in done if owed_lsn is None or t.lsn < owed_lsn]
            moved = bool(safe) and safe[-1] > self._delivered
            if moved:
                self._delivered = safe[-1]
            self._resend = [t for t in (*self._resend, *done) if t.lsn > self._delivered]
            # Recorded even when the position can't move (a transition at the
            # same LSN failed): those notifications did go out, and the log is
            # where the facts live. A restart still notifies again from the
            # position, so they may be recorded twice; at least once allows it.
            if not (moved or deliveries):
                return []
            # Once per round, not per transition: a storm of 500 alerts costs
            # one synced record (or a few, if it doesn't fit one), not 500.
            recorded = self._log.append(Delivered(self._delivered, tuple(deliveries)))
            for entry in recorded:
                self._dispatch(entry)
            return [Audited(entry.lsn, entry.event) for entry in recorded]

        def _delivery_fact() -> DeliveryFailing | DeliveryRestored | None:
            """The fact the round ends in (`failed`), if it moves delivery's problem;
            None if not.

            A two-state machine: a round that ends in a failure while no delivery
            problem is open writes DeliveryFailing, one that ends without a
            failure while it is open writes DeliveryRestored, a round with
            nothing pending included. Only transitions are facts: every other
            failed round is a DEBUG log line (_deliver_round), or a notifier down
            for an hour would fill the WAL with the same fact. Options for when Restored is
            written were the first round that delivers anything (but pending can
            empty without a send: after a restart a later CheckRemoved may
            supersede what was owed, and the problem would never close) or this.
            Whether it is open is the Problems projection's, the one source,
            which replay rebuilds from the facts like the rest of the store.
            """
            failing = self._problems.delivery_failing()
            if failed is not None and not failing:
                transition, error = failed
                # A removed check's closing names no group (docs/adr/0026), as
                # Delivery.group says it: None, not the empty Labels, a real group.
                group = None if isinstance(transition, CheckRemoved) else transition.group
                return DeliveryFailing(
                    transition.check,
                    transition.version,
                    group,
                    transition.lsn,
                    ErrorValue.of(error),
                    self._clock(),
                )
            if failed is None and failing:
                return DeliveryRestored(self._clock())
            return None

        # docs/adr/0006. Why at least once and not exactly once: exactly once would need the
        # notifier's side effect and our record of it to commit together,
        # which a webhook or a pager can't do. So delivery may repeat, never
        # skip, and consumers deduplicate by (check, version, group, lsn).
        #
        # Why stop at the first failure instead of skipping ahead: delivery
        # is in LSN order, and a single position can only describe a prefix.
        # Skipping would need a set of delivered transitions in the log.
        sent = 0
        deliveries: list[Delivery] = []
        failed: tuple[Notification, Exception] | None = None
        for transition in self._pending:
            try:
                receipts = self._notifier.notify(transition)
            except Exception as error:  # noqa: BLE001 (ends the round, tried again)
                failed = (transition, error)
                break
            at = self._clock()
            deliveries += [Delivery.of(transition, receipt, at) for receipt in receipts]
            sent += 1
        owed = len(self._pending) - sent
        written = _record_round() if sent else []
        # Then the problem's transition, if the round made one: after the
        # round's Delivered, so a round that sent some and then failed reads
        # in the log as it happened.
        fact = _delivery_fact()
        if failed is not None:
            # One WARNING, with the traceback, when delivery starts failing
            # (the round that writes DeliveryFailing); DEBUG for every round
            # that fails after it, until DeliveryRestored. A notifier down
            # for an hour (or `ingest`'s Refusing, which is always down) would
            # otherwise log a traceback per batch. Options were a traceback
            # every round (what this was: stderr drowned, the one line that
            # says delivery broke lost among thousands), rate-limiting by
            # time (a clock and a window to tune), or the problem's own
            # transitions (this): the same edges /status reports, so the log
            # and the open problem agree on when it started. Plus the first
            # failed round of each process: after a restart the outage is
            # already open in the log (no new DeliveryFailing), and without
            # it the new process's logs would say nothing at all.
            first = not self._warned_delivery
            warn = first or isinstance(fact, DeliveryFailing)
            self._warned_delivery = True
            level = logging.WARNING if warn else logging.DEBUG
            logger.log(
                level,
                "notifier failed; %d transition(s) stay pending",
                owed,
                exc_info=failed[1],
            )
        match fact:  # one kind per call, as the log's `append` takes them
            case DeliveryFailing():
                self._record(fact)
            case DeliveryRestored():
                self._record(fact)
            case None:  # pragma: no branch (a fact of either kind, or none)
                pass
        if written or self._unaudited:
            self._audit(written)

    def _delete_segment(self, start: int) -> None:
        """Delete the oldest closed segment; a compaction of it is cancelled with it."""
        # Retention wins over compaction (docs/adr/0040, "Retention cancels an
        # open job"): the log deletes the segment's `.col` being written along
        # with its `.seg` (TenantLog.delete_segment), and the store forgets the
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
        self._log.delete_segment(start)
        if start == self._compacting:
            self._compacting = None

    # --- Segment compaction --------------------------------------------------
    #
    # docs/adr/0040, "Who builds, who writes, who commits". A builder outside
    # the writer thread (the Compactor's child process, compactor.py; tests
    # build in-process) turns a closed `.seg` into `.col` records; the writer
    # thread, between batches, calls these to begin the job, write the records
    # in slices, and commit. Each is a step of its own, not one call: so no
    # batch waits behind a whole segment's writes (bounded slices), and so the
    # medium tests and the sweeps drive every step deterministically.
    #
    # Writer thread only, like every write. A job is cancelled (False, and
    # the caller drops it) when its segment is gone (retention deleted it,
    # which deletes its partial `.col` too) or when another job is open.
    # Options for the cancelled answer were raising (the caller would tell
    # a cancellation from a bug by the exception's type, and a cancellation
    # is ordinary: retention may run between any two steps) or a bool (this).

    @property
    def log_id(self) -> bytes:
        """Which log this store writes: what its builder builds a `.col` with.

        Fixed once the log is recovered (the store's constructor does that),
        so any thread may read it: `ingest` hands it to the Compactor before
        the writer thread owns the store."""
        return self._log.log_id

    def compaction_backlog(self) -> tuple[int, int]:
        """How many closed segments wait to be compacted, and their bytes: every one
        but the newest closed that is still a `.seg`. Read-only.

        What the Compactor names in a WARNING when it gives up a job: oldest
        first, a segment that fails holds back every one behind it
        (docs/adr/0040, head-of-line blocking), and this is the cost. Bytes as
        `end - start`, a `.seg`'s size, from what the log keeps in memory:
        nothing is read."""
        waiting = [s for s in self._log.segments()[:-2] if not s.compacted]
        return len(waiting), sum(s.end - s.start for s in waiting)

    def compactable(self) -> int | None:
        """The start of the segment to compact next (the oldest closed one but the
        newest, not compacted yet); None if none, or while a job is open."""
        return self._log.compactable()

    def compaction_begin(self, start: int) -> bool:
        """Open the job of segment `start`: its empty `.col` beside its `.seg`.
        False, writing nothing, unless `start` is the compactable segment."""
        self._writable()
        # Asked of the log, the one that knows which segment is next: a
        # builder's job names the segment compactable when it was handed
        # out, and a roll or a delete since may have changed that (only a
        # delete can: a roll adds a younger segment, never an older one).
        if start != self._log.compactable():
            return False
        self._log.begin_compaction(start)
        self._compacting = start
        return True

    def compaction_write(self, start: int, records: Sequence[tuple[int, bytes]]) -> bool:
        """Append a slice of the builder's (type, payload) records to the open `.col`,
        each synced. False, writing nothing, if `start`'s job is not open.

        A record after the `.col`'s end is the caller's bug (ValueError, as
        the log raises it, nothing of the slice written): the records are
        the builder's, in its order. Under `ingest` the slice is a posted
        item, and what an item raises is a log failure: the writer
        fail-stops (exit 70) and the restart deletes the partial `.col`.
        Damage in them that the log can't see here is caught by the seal, at
        the commit.
        """
        self._writable()
        if start != self._compacting:
            return False
        self._log.write_compaction(records)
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
        self._writable()
        if start != self._compacting:
            return False
        # Two hashes agree or nothing is committed: the one the builder
        # computed over the records it made, and the one the log computed over
        # what it wrote. Options were trusting the log's alone (a record lost
        # or reordered between the builder and the writer would be committed as
        # the segment, and only a restart's expand would find it) or both
        # (this).
        try:
            sealed, size = self._log.seal_compaction()
        except CompactionFailed:
            sealed, size = None, 0
        if sealed is None or sealed != physical_hash:
            self.compaction_abort(start)
            return False
        end = next(s.end for s in self._log.segments() if s.start == start)
        # The fact before the delete (docs/adr/0040's order: the `.col`
        # complete and durable, then the fact, then the `.seg` goes), and
        # audited before the delete too, as a forced deletion is: a crash
        # between leaves both forms, settled by the durable fact at recovery.
        recorded = self._log.append(SegmentCompacted(start, end, sealed, size))
        for entry in recorded:
            self._dispatch(entry)
        self._audit([Audited(entry.lsn, entry.event) for entry in recorded])
        self._log.retire_segment(start)
        self._compacting = None
        return True

    def compaction_abort(self, start: int) -> None:
        """Cancel `start`'s job: its `.col` deleted, its `.seg` kept. A no-op if
        that job is not open (cancelled already, or never begun)."""
        self._writable()
        if start != self._compacting:
            return
        self._log.abort_compaction()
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
        nothing and returns []. Like a batch, it delivers before returning.
        Only tests call it until the ingest port over Unix domain sockets does.
        """
        self._writable()
        if not matcher:
            raise ValueError("refusing to drop with an empty matcher: it matches every series")
        selected = self._registry.select(matcher)
        if selected:
            self._drop([series_id for series_id, _ in selected], DropReason.OPERATOR, note)
            self.deliver()
        return selected

    def _drop(
        self, series_ids: Sequence[SeriesId], reason: DropReason, note: str
    ) -> list[Recorded[SeriesDropped]]:
        """Write a drop, dispatch it record by record, and queue what it decided.

        The one write path for dropping (docs/adr/0030), whoever drops: an
        operator (drop_series) or retention by TTL. Delivery is the
        caller's: drop_series delivers at once, retention runs inside a
        round already. Options were each caller writing and dispatching on
        its own (two copies of the order record, dispatch, decide, which
        must agree on every path) or this.
        """
        event = SeriesDropped(tuple(sorted(series_ids)), reason, note, self._clock())
        # The log splits a drop too big for one record; each part is
        # dispatched once durable, as the records of a batch are.
        recorded = self._log.append(event)  # ValueError before anything is written
        facts = []
        for entry in recorded:
            facts.append(self._fact(entry))  # before dispatch: the labels go with it
            self._dispatch(entry)
        self._audit(facts, self._decided())
        return recorded

    def _decided(self) -> list[AlertTransition]:
        """Queue what the touched checks decided since the last drain, in delivery
        order; returns those of applied identities, which the audit keeps
        but a sample's (audit_order: the audit has those as recorded)."""
        decided = sorted(self._drain_checks(), key=delivery_order)
        # As replay does (_settle): a decision of an identity that isn't
        # applied (a check added with subscribe) is known to receivers only
        # once delivered. Recording it here too would make a restart from a
        # snapshot skip an announcement a full replay makes (docs/adr/0027).
        #
        # The audit keeps those same decisions, and of the others only their
        # Delivered (docs/adr/0031): replay derives no decision of an
        # identity it doesn't apply, so an audit that kept them live could
        # not be caught up after a crash, and two restarts of one log would
        # leave different audits. Options were keeping them (an audit that
        # depends on whether the process crashed) or this.
        kept = [d for d in decided if identity_of(d) in self._applied]
        for decision in kept:
            self._open.record(decision)
        # Appending keeps pending in order: these LSNs are past every
        # pending one.
        self._pending.extend(decided)
        return kept

    def _fact(self, entry: Recorded[DomainEvent]) -> Audited:
        """A fact for the audit, with what the event alone doesn't say: an operator's
        drop the labels of its series, taken before the registry forgets them."""
        if isinstance(entry.event, SeriesDropped) and entry.event.reason is DropReason.OPERATOR:
            known = self._registry.labels()
            return Audited(entry.lsn, entry.event, tuple(known[i] for i in entry.event.series_ids))
        return Audited(entry.lsn, entry.event)

    def _record[E: (CheckQuarantined, DeliveryFailing, DeliveryRestored)](self, event: E) -> None:
        """Write a problem fact, apply it to Problems, queue it for the other
        projections (see _queued), and hold it for the audit of the write it
        happened in (see _unaudited). A failed append raises: the store fails
        stop, as on any other write of the log."""
        # Problems at once, the rest later. A fact is written in the middle
        # of a dispatch (a check raised on an entry at L, and projections
        # after it in L's route, and the rest of L's record, have yet to see
        # theirs) or of a round, and its LSN is past all of that. Options
        # were (a) dispatching it at once, as before: a plain projection then
        # saw it before entries of lower LSN, and replay hands it over after
        # them, so live and replay disagreed on the order; (b) queuing it
        # whole, Problems too: delivery's two-state machine reads Problems
        # (_delivery_fact), and a round would then read a state its own
        # write already changed; or (c) this: Problems now, the projections
        # in LSN order, through _dispatch, before any entry of a higher LSN
        # and at the end of the write (_flush). Problems still sees the log
        # in LSN order: only facts and configs feed it, and what is left of
        # L's record (samples, definitions, a leader change) is neither.
        for entry in self._log.append(event):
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
            self._dispatch(self._queued.pop(0))

    def _audit(self, facts: list[Audited], decisions: Sequence[Notification] = ()) -> None:
        """Audit a write: its facts and decisions, and the problem facts written
        during it, in the audit's order. The write ends here: first its queued
        facts go to the projections (_flush)."""
        # Every write the store makes ends in an audit, and every fact queued
        # is one not yet audited (both are filled in _record), so this is the
        # one place that sees every write end. Options were a flush at each
        # end of a write (the batch, the start's config, a round, subscribe,
        # a drop, a forced delete: one forgotten leaves a fact undispatched
        # until the next write) or this; append_batch flushes once more,
        # earlier, so the LSN it passes on_durable counts the fact.
        self._flush()
        # And the entries its dispatches made (recorded decisions, a drop's
        # phase closings: see _dispatch), in the audit's order (audit_order).
        written, self._unaudited = [*self._unaudited, *self._made], []
        self._made = []
        self._log.audit(audit_order([*facts, *written], decisions))

    def audit(self) -> Iterator[AuditEntry]:
        """Read-only: the audit log, in order (docs/adr/0031); nothing for a log that
        keeps none.

        Every domain fact but raw data: decisions with what decided them,
        configs, removed checks, drops, forced deletions and deliveries,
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
        # tenant is idle (the store has no thread; an idle delivery tick is
        # a later project of its own) or this: eviction stays what it was,
        # a way to free memory at a roll, and no read depends on when it ran.
        oldest = None if self._retention is None else self._clock() - self._retention.ttl_ms
        return self._registry.latest(matcher, oldest)

    def held(self, matcher: Mapping[str, str]) -> list[tuple[SeriesId, Labels, Sample]]:
        """Read-only: every sample in memory of the series whose labels include `matcher`,
        a copy, series in ID order, each in time order. Writer thread only.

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
        # second place retention's rule lives), or no bound (an idle tenant, whose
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
    def pending(self) -> tuple[Notification, ...]:
        """Notifications not yet accepted by the notifier, in LSN order."""
        return tuple(self._pending)

    @property
    def quarantined(self) -> tuple[Quarantine, ...]:
        return tuple(self._quarantined)

    def problems(self) -> tuple[Problem, ...]:
        """Read-only: the open problems, oldest first, as the log's facts say them."""
        return self._problems.open()

    def on_durable(self, callback: Callable[[int], None]) -> None:
        """Call `callback` with the newest durable LSN once each batch's records are
        synced and applied, before its delivery round, and again whenever a
        roll's snapshot record is synced (in deliver, which a batch and a
        drop_series end in); replaces any earlier one.

        Called on the thread that writes, inside append_batch or deliver: it
        must be quick and must not call back into the store. The writer passes one
        that stores the int (Writer.durable_lsn), so /status can say the log
        moved on while the round is stuck in notify()."""
        self._durable = callback

    def status_view(self) -> StatusView:
        """Read-only: the open problems and what their impact is computed from, now.

        Called by the writer, on its thread, after each batch (whose delivery
        round runs inside it) and once at start; see Writer.status. Nothing
        here is stored: a quarantine's quarantined alerts are read from OpenAlerts,
        delivery's backlog from what is pending, at the moment of the call.
        """
        problems = self._problems.open()
        quarantined = {
            p.subject: len(self._open.open_for(p.subject))
            for p in problems
            if p.kind == "check_quarantined"
        }
        return StatusView(
            self._durable_lsn,
            # The same: see StatusView for why both, and when they would differ.
            self._durable_lsn,
            problems,
            MappingProxyType(quarantined),
            len(self._pending),
            self._pending[0].lsn if self._pending else None,
        )

    def subscribe(self, projection: Projection) -> None:
        """Attach a new projection: warm it up from history, then keep it live.

        A test tool: production checks come only from the repo's JSON config,
        and the decisions of a check added here alone are not in the audit.
        Only tests call it; checks arriving as facts settle whether it stays.
        """

        def _check_names() -> set[str]:
            """Names of active and quarantined checks: a quarantined check's
            transitions may still be on their way, so its name stays taken."""
            quarantined = (q.projection for q in self._quarantined)
            return {
                c.name for c in (*self._checks, *quarantined) if isinstance(c, DecidingProjection)
            }

        self._writable()
        # A check added here is not a config change: no ConfigApplied, its
        # warm-up decisions discarded, its live ones delivered from now on.
        # Options were writing a ConfigApplied here too (then a runtime add
        # would announce, and the log would list a set nobody configured) or
        # this, today's semantics. The cost: on the next restart the check is
        # new unless a ConfigApplied listed it. Configured then, its state
        # comes back from a snapshot section if a roll wrote one since it was
        # subscribed (and no ConfigApplied since left it out, see _hold);
        # without one it warms up again, from the hot tail of that restart,
        # which may hold less than the subscribed check had seen. Either
        # way that start's ConfigApplied announces what is FIRING (or
        # resolves what receivers were told and is no longer so): at least
        # once, never an alert left open.
        if isinstance(projection, DecidingProjection) and projection.name in _check_names():
            raise ValueError(f"duplicate check name: {projection.name}")
        # Routed during warm-up too, as on replay: the same samples reach the
        # projection either way, so warm-up costs what replay would.
        # The labels of the series it wants, which a quarantine's cause names:
        # the registry may have forgotten a series warm-up still meets.
        wanted: dict[SeriesId, Labels] = {}
        failed: tuple[Recorded[DomainEvent], Exception] | None = None
        # Checks warm up from the hot tail (docs/adr/0040, "The hot tail": by
        # position, and a restart follows the same rule): a check gets the
        # samples of the last two segments, the active one and the newest
        # closed one, whatever form the older ones are in, as recovery feeds
        # a check without a snapshot section (see __init__). By position,
        # not by form: skipping only `.col` segments would make a check's
        # decisions depend on how far compaction had got. Decided:
        # checks work on fresh data, so a store of more than two segments
        # warms a check up from less than it retains, compacted or not.
        #
        # Every projection warms up from the hot tail, a plain one too
        # (docs/adr/0042, "What a local start trusts, and `verify` checks";
        # gregoreo/facts/docs/gotchas.md): what a local restart at this moment
        # replays into it (`replay`, the same call the store's recovery
        # makes), so live equals restart; and once older segments are remote
        # (cold storage, stage 2) a warm-up must not fetch them. A projection
        # that needs the whole retained log reads it through `read_series`.
        #
        # Definitions still come in: those of the series alive below the
        # hot tail from the catalog, the rest as replay meets them, so a
        # check tracks every series alive at the hot tail's start, and one
        # dropped in the hot tail is known until its drop, as on a restart.
        # Options were the whole log with older samples filtered out (what
        # this did for checks: the same samples, but a read of every
        # retained segment per subscribe, and plain projections then saw
        # more live than after a restart) or this.
        # Closed before a quarantine appends its fact: no read left suspended
        # on the log while it is written to.
        entries = self._log.replay(self._log.hot_tail_start())
        for entry in entries:
            match entry.event:
                case SampleAppended(series_id, _) if series_id not in wanted:
                    continue
                case Delivered() | HALeaderChanged() | HAConfigApplied() if is_observer(projection):
                    continue  # as live: these go to plain projections only
                case (
                    CheckQuarantined()
                    | DeliveryFailing()
                    | DeliveryRestored()
                    | SeriesPhaseChanged()
                    | AlertChanged()
                ) if is_observer(projection) or isinstance(projection, DecidingProjection):
                    continue  # as live: to plain projections only, never to a check
                case SeriesPhaseChanged() | AlertChanged() if is_decision(entry) and inert(
                    entry, self._quarantined
                ):
                    continue  # as live: an inert decision goes to no projection
            try:
                projection.apply(entry)
                match entry.event:
                    case SeriesDefined(series_id, labels) if wants(projection, labels):
                        wanted[series_id] = labels
                    case SeriesDropped(series_ids):
                        # Gone, so no route to join (docs/adr/0030).
                        for series_id in series_ids:
                            wanted.pop(series_id, None)
                    case _:
                        pass  # nothing else changes which series it wants
            except Exception as error:  # noqa: BLE001 (quarantines the projection)
                # Out of the loop first: the quarantine may append its fact,
                # and the log is then no longer being read.
                failed = (entry, error)
                break
        if failed is not None:
            entries.close()
            self._quarantine(projection, *failed, labels_of=wanted.__getitem__)
            if self._unaudited:  # a check's fact; a plain projection gets none
                self._audit([])
            return
        self._projections.append(projection)
        for series_id in wanted:
            self._routes[series_id] = (*self._routes[series_id], projection)
        if isinstance(projection, DecidingProjection):
            projection.drain()  # decisions about the past: discard
            projection.decided()  # as recorded too: none of them is
            self._checks_by_id[id(projection)] = projection

    def _dispatch(self, entry: Recorded[DomainEvent]) -> None:
        def _bystanders() -> list[Projection]:
            """The projections a fact about the store itself goes to (a problem fact, a
            SegmentCompacted): every one that is neither an Observer nor a check."""
            # One list for both cases in _dispatch, so they can't drift apart.
            # Checks are excluded by id as well, not only as Observers: every
            # check is one today, but "never to a check" should not rest on that.
            return [
                p
                for p in self._projections
                if not is_observer(p) and id(p) not in self._checks_by_id
            ]

        def _touch(projection: Projection) -> None:
            if (check := self._checks_by_id.get(id(projection))) is not None:
                self._touched[id(check)] = check

        def _apply_to(projections: list[Projection]) -> None:
            for projection in projections:
                try:
                    projection.apply(entry)
                    _touch(projection)
                except Exception as error:  # noqa: BLE001 (quarantines the projection)
                    self._quarantine(projection, entry, error)

        # Facts written before this entry go first: projections see the log
        # in LSN order, live as on replay (see _record).
        self._flush(entry.lsn)
        # The last sample's comparison ends before this entry applies, if it is
        # not one of that sample's decisions (DecisionLedger.ended says why).
        mismatched(self._ledger.ended(entry), self._checks_by_id.values(), self._quarantine)
        # A drop's series' labels, which its phase closings are audited with:
        # the registry forgets them as it applies the drop, just below.
        dropped = entry.event.series_ids if isinstance(entry.event, SeriesDropped) else ()
        gone = {series_id: self._registry.labels_of(series_id) for series_id in dropped}
        # fatal on error: see the class docstring
        self._registry.apply(entry.event, entry.lsn)
        # max, not the LSN as is: a monotone value a monitor can watch, whatever
        # order a caller dispatches in (every caller goes by LSN today).
        self._durable_lsn = max(self._durable_lsn, entry.lsn)
        match entry.event:
            case SampleAppended(series_id, sample):
                # docs/adr/0034. Its cluster's `last_seen`, if its series
                # carries the cluster label of the HA config in force: what
                # makes replay rebuild what decide saw live.
                self._ha.observe(self._registry.labels_of(series_id), sample.timestamp)
                # On replay, a sample before the hot tail reaches no check:
                # checks warm up from the hot tail (see __init__, and
                # subscribe for the same rule live). Only a check warming up
                # is in _checks_by_id before the hot tail: one the snapshot has
                # a section for sits out (_hold) until the snapshot's LSN,
                # the active segment's start, which is at or past the hot
                # tail's. A local start replays none (docs/adr/0042); in a
                # full read the registry, HA and plain projections get it.
                cold = entry.lsn < self._hot_tail
                # docs/adr/0049. What each check decided, taken at every
                # sample so no outbox piles up, and held to the record (the
                # decisions after this sample) where its history is continuous.
                decided = {}
                for projection in self._routes[series_id]:
                    if cold and id(projection) in self._checks_by_id:
                        continue
                    try:
                        projection.apply(entry)
                        _touch(projection)
                        if (check := self._checks_by_id.get(id(projection))) is not None:
                            made = check.decided()
                            identity = check.identity
                            if compared(identity, entry.lsn, self._applied, self._left_out):
                                decided[identity] = made
                    except Exception as error:  # noqa: BLE001 (quarantines the projection)
                        self._quarantine(projection, entry, error)
                if not holds(
                    entry, SampleAppended
                ):  # pragma: no cover (the case matched its event)
                    raise TypeError("not a sample")
                self._ledger.applied(entry, decided)
            case SeriesPhaseChanged() | AlertChanged():
                if not is_decision(entry):  # pragma: no cover (the case matched its event)
                    raise TypeError("not a decision")
                # docs/adr/0049. A recorded decision not inert (deciding.inert):
                # held to what apply just decided again, audited at its sample,
                # and, as the problem facts below, to every projection that is
                # neither an Observer nor a check. Not to a check: it decides
                # its own, and one that read another's could decide by it.
                if not inert(entry, self._quarantined):
                    found = [self._ledger.recorded(entry)]
                    mismatched(found, self._checks_by_id.values(), self._quarantine)
                    labels = self._registry.labels_of(entry.event.series_id)
                    self._made.append(self._ledger.fact(entry, labels))
                    _apply_to(_bystanders())
            case SeriesDefined(series_id, labels):
                route = []
                for projection in tuple(self._projections):
                    try:
                        projection.apply(entry)
                        _touch(projection)
                        if wants(projection, labels):
                            route.append(projection)
                    except Exception as error:  # noqa: BLE001 (quarantines the projection)
                        self._quarantine(projection, entry, error)
                # A projection that raised was quarantined before it could join.
                self._routes[series_id] = tuple(route)
            case Delivered(_, deliveries):
                for d in deliveries:
                    # A removed check's closing names no group; the closing
                    # itself is recorded where its ConfigApplied is applied.
                    if d.group is not None:
                        self._open.delivered(d)
                # To every projection that isn't an Observer. An Observer
                # declares which series it wants, and a delivery is about
                # alerts, not series (docs/adr/0028). Sending it to all would
                # undo routing: every check touched, so drained, after every
                # round (docs/adr/0011).
                _apply_to([p for p in self._projections if not is_observer(p)])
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
                _apply_to(list(self._projections))
                # Each dropped series' lifecycle ends here (docs/adr/0049):
                # derived, as the drop's alert closings, never recorded.
                if not holds(entry, SeriesDropped):  # pragma: no cover (the case matched its event)
                    raise TypeError("not a drop")
                self._made += closings(entry, self._checks_by_id.values(), self._applied, gone)
            case HALeaderChanged() | HAConfigApplied():
                # docs/adr/0034. Then, as a Delivered, to every projection
                # that isn't an Observer: checks are unaware of HA (they see
                # one series per pair), and touching every check at every
                # leader change would drain them all for nothing.
                self._ha.apply(entry.event)
                _apply_to([p for p in self._projections if not is_observer(p)])
            case CheckQuarantined() | DeliveryFailing() | DeliveryRestored():
                # Live, every fact is written by _record, which applied it to
                # Problems already, at its append: once is all. On replay, a
                # quarantine of an identity not configured is a no-op: its
                # check is not here, and /status must not show a quarantine
                # of a check that isn't (see _prepass). Live, a fact is
                # always of a check the store holds.
                if not self._live and (
                    not isinstance(entry.event, CheckQuarantined)
                    or entry.event.identity in self._configured
                ):
                    self._problems.apply(entry)
                # Problems as facts: about the store, not about series, so
                # as a Delivered, to every projection that isn't an Observer
                # (a view of the problems may want them). Never to checks:
                # options were every projection (each fact would touch, so
                # drain, every check for nothing, and a check that read one
                # could decide by the store's health, which replay of a log
                # from a healthy store would not reproduce) or this.
                _apply_to(_bystanders())
            case SegmentCompacted():
                # A fact about the log's storage, not about series, alerts or
                # the store's health. Options were every projection, as
                # RetentionForced (each roll's compaction would touch, so
                # drain, every check, and a check that read it could decide
                # by how far compaction had got, which a store that never
                # compacts would not reproduce: the equivalence with an
                # uncompacted store, docs/adr/0040), none at all (an audit
                # projection could not see it), or every projection that is
                # not a check (this, as the problem facts above): the same
                # set live and on replay, since both come here.
                _apply_to(_bystanders())
            # No case for "none of these": the fourteen are every kind of
            # DomainEvent, the union every caller is typed against, and
            # every event comes from the log's decoders or the store's own
            # writes, which make nothing else. (The registry, which ran
            # first, ignores what it doesn't know: it guards nothing here.)
            case (
                ConfigApplied() | RetentionForced()
            ):  # pragma: no branch (the fourteen kinds are every event)
                # To every projection: rare (once per config change, once
                # per forced deletion), and facts an audit projection may want.
                # A config closes the quarantine of an identity it drops.
                self._problems.apply(entry)
                _apply_to(list(self._projections))

    def _quarantine(
        self,
        projection: Projection,
        entry: Recorded[DomainEvent],
        error: Exception,
        labels_of: Callable[[SeriesId], Labels] | None = None,
    ) -> None:

        def _cause(labels_of: Callable[[SeriesId], Labels]) -> QuarantineCause | None:
            """The sample a check was applying when it raised: labels, time, value and its
            LSN; None if the entry was not a sample (a definition, a drop, a config)."""
            match entry.event:
                case SampleAppended(series_id, sample):
                    return QuarantineCause(
                        labels_of(series_id), sample.timestamp, sample.value, entry.lsn
                    )
                case _:
                    return None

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
        # facts. Only for a DecidingProjection: a plain projection has no identity, so
        # its problem could be named by nothing and closed by nothing.
        name = getattr(projection, "name", type(projection).__name__)
        logger.error("projection %s quarantined at LSN %d", name, entry.lsn, exc_info=error)
        cause = _cause(self._registry.labels_of if labels_of is None else labels_of)
        failure = ErrorValue.of(error)
        self._take_out(projection, entry.lsn, failure, cause)
        if self._live and isinstance(projection, DecidingProjection):
            self._record(
                CheckQuarantined(projection.identity, entry.lsn, cause, failure, self._clock())
            )

    def _take_out(
        self,
        projection: Projection,
        lsn: int,
        failure: ErrorValue,
        cause: QuarantineCause | None,
    ) -> None:
        """Take a projection out of dispatch from `lsn` on, keeping what it decided
        before; both ways in: it raised (_quarantine), or its fact says (_obey)."""
        name = getattr(projection, "name", type(projection).__name__)
        # By identity: two projections may well compare equal.
        self._projections = [p for p in self._projections if p is not projection]
        # O(series) per quarantine, accepted: it happens once per broken
        # check, and keeping a reverse index for it would cost on every route.
        for series_id, route in self._routes.items():
            if any(p is projection for p in route):
                self._routes[series_id] = tuple(p for p in route if p is not projection)
        if (check := self._checks_by_id.pop(id(projection), None)) is not None:
            self._touched.pop(id(check), None)
            # Decisions from records before the failing one came from a sound
            # state and keep their place in delivery; whatever the failing
            # record produced is dropped with the half-updated state.
            try:
                self._salvaged += [t for t in check.drain() if t.lsn < lsn]
            except Exception:
                logger.exception("could not drain quarantined check %s", name)
        self._quarantined.append(Quarantine(projection, lsn, failure, cause))

    def _writable(self) -> None:
        if self._read_only:
            raise RuntimeError("a read-only store takes no writes")

    def _drain_checks(self) -> list[AlertTransition]:
        salvaged, self._salvaged = self._salvaged, []
        touched, self._touched = self._touched, {}
        return salvaged + [t for check in touched.values() for t in check.drain()]

    def close(self) -> None:
        self._log.close()

    def __enter__(self) -> TimeSeriesStore:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()
