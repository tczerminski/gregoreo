"""The shard as its audit tells it: checks, alert episodes, deliveries, problems
and a timeline, folded from `audit.log` entries alone (docs/adr/0031).

`query` and `gregoreo explain` read the shard from here. The view is a pure
function of the audit entries applied so far, as recovery's state is of the
WAL: nothing here reads a clock, a file or the store, so a view followed live
and one folded at a restart from the same bytes are equal (the tests compare
every answer).

What it holds, and the rule for each:

- **Checks, by name.** A name is live while some identity of it
  (name@version) is in the newest ConfigApplied, dead when none is and one
  was (or when only a fact outside any config named it), quarantined while
  some identity of it has an open quarantine. A name removed and added again
  is one check, with a gap between its live `periods`. Why by name and not
  by identity: a new version is the same check with a new definition, and a
  page listing each version as its own check would list every edit as a dead
  check.
- **Alerts, as episodes.** An episode is one alert (check name, group) from
  the FIRING that opens it to the transition or removal that closes it.
  A version change inside it (the old identity's CheckRemovedEntry, then the
  new one announcing FIRING with Cause.CONFIG, at the config's LSN)
  continues it: the alert never stopped firing, only its definition changed.
- **Deliveries, matched exactly.** A Delivery names the decision it delivered
  by (check, version, group, lsn), so it joins the episode holding that
  decision; a removal's (group None) joins every episode that removal
  closed. Duplicates (delivery is at least once) are folded by (check,
  version, group, lsn, recipient, channel, target) into the first, one to
  nobody by the first four, whose
  `Position.also_at` keeps where each repeat is ("paged twice"). One that
  matches no decision (a subscribed check's, whose decisions the audit never
  holds) is on its check.
- **What is owed, through `Owed` itself** (`audited`): a notification is owed
  from its decision until a `Delivered` names it whole, or a closing or a
  quarantine of its check supersedes it, whether delivery fails or not. The oldest is
  the first one decided. Options were a rule of the view's own (a second answer to what
  `/status` counts, and the two did differ) or the machine `ingest` keeps what it owes in (this).
- **Problems, through `Problems` itself** (see `_problem_fact`).
- **Evidence in the episode.** Besides its transitions, an episode holds
  the facts that explain it: the scraping leader changes while it was open (often
  why it closed), a quarantine of its identity while it was open (it was
  quarantined there: the check is blind), the DeliveryFailed that names one of its
  decisions and the DeliveryRestored that ended it, and, for a removal or a version change,
  the config that made it.
- **The timeline**: the facts that belong to no check and no alert, and the
  shard-wide ones an episode also shows (scraping leader changes, delivery's
  problem facts).
- **Positions.** Every entry held, on the timeline, a check or an episode,
  carries its place in audit.log: (offset, index), the offset of its write
  and its place in that write (see `Position`).

Pending state is not here: no fact records it yet, and the view says
only what a fact says.

Cost: `apply` is O(1) amortized per entry, plus the episodes it touches (a
removal closes its identity's open ones, a quarantine joins them, a scraping
leader change joins every open one, a DeliveryRestored joins those whose
delivery failed) and a config's identities. The answers are built when asked, from
mutable records inside: rebuilding an immutable Episode at every fact would
make a long episode quadratic.
"""

from bisect import bisect_left
from collections.abc import Mapping
from dataclasses import dataclass, field, replace

from gregoreo.facts.domain.audit import (
    AuditEntry,
    CheckQuarantinedEntry,
    CheckRemovedEntry,
    ConfigEntry,
    DeliveredEntry,
    DeliveryFailedEntry,
    DeliveryRestoredEntry,
    PhaseEntry,
    ScrapingLeaderEntry,
    TransitionEntry,
)
from gregoreo.facts.domain.checks.base import Alert, Cause
from gregoreo.facts.domain.checks.check import Check
from gregoreo.facts.domain.delivery import Delivered, Delivery, NotificationName
from gregoreo.facts.domain.events import Recorded
from gregoreo.facts.domain.labels import Labels
from gregoreo.facts.domain.owed import Owed, audited, name_of
from gregoreo.facts.domain.problems import Problem, Problems
from gregoreo.query.domain.episodes import (
    ClosedBy,
    Episode,
    EpisodeRecord,
    Held,
    Position,
    group_key,
)

# Episode, Position and group_key are part of the view's answers: importable
# from here, where the view is.
__all__ = ["CheckSummary", "ClosedBy", "Episode", "Position", "ShardView", "group_key"]


@dataclass(frozen=True, slots=True)
class CheckSummary:
    """A check as the audit tells it.

    `identities`: every name@version a fact named, in the order first named.
    `live_identity`: the one the newest config runs, None if none.
    `periods`: (from, to) LSNs of the configs that made it live and dead,
    `to` None while it is live; a version change is not a gap.
    """

    name: str
    section: Check.State
    identities: tuple[str, ...]
    live_identity: str | None
    periods: tuple[tuple[int, int | None], ...]


type _Receiver = tuple[str, str, str]
"""Who was told, and how: (recipient, channel, target)."""


class ShardView:
    """The fold. `apply` every audit entry in file order, with the offset of the
    write it came in (its reader says the offset of each write); ask the rest.

    Assumes an audit the scanner accepted (AuditScanner: SOURCE_LSN never goes
    down, at one LSN the fact, then its closings, then its announcements):
    what is valid is the scanner's to decide, once. It refuses one thing
    itself, a removal with no config at its LSN, which the scanner refuses
    too: a precondition of `apply` for a caller that folds without a
    scanner, checked before anything changes. An LSN that goes down is refused
    by `Owed`, once the rest of the entry is folded: such a view is not to be used.
    """

    @dataclass(slots=True)
    class CheckRecord:
        """A check while it is folded."""

        # A dict as an ordered set: first named first.
        identities: dict[str, None] = field(default_factory=dict)
        live: str | None = None
        periods: list[tuple[int, int | None]] = field(default_factory=list)
        facts: list[Held[AuditEntry]] = field(default_factory=list)
        episodes: list[EpisodeRecord] = field(default_factory=list)

    @dataclass(frozen=True, slots=True)
    class Placed:
        """A timeline entry and where it is in the audit: (offset, index) is the write's
        offset and the entry's place in that write, which `lsn` alone can't give a
        reader of the file (entries of one write share an offset)."""

        lsn: int
        offset: int
        index: int
        entry: AuditEntry

    def __init__(self) -> None:
        self._lsn = -1
        self._offset = -1
        self._index = -1
        self._problems = Problems()
        self._checks: dict[str, ShardView.CheckRecord] = {}
        # name -> identity in the newest config: what the next config is
        # compared with, so a config costs its own size, not every check ever.
        self._live: dict[str, str] = {}
        # (check name, group) -> its open episode; at most one per alert.
        self._open: dict[tuple[str, Labels], EpisodeRecord] = {}
        # identity -> group -> open episode: what a removal closes.
        self._open_by_identity: dict[str, dict[Labels, EpisodeRecord]] = {}
        # (check name, group) -> its newest episode: what a version change continues.
        self._newest: dict[tuple[str, Labels], EpisodeRecord] = {}
        self._by_address: dict[tuple[str, str, int], EpisodeRecord] = {}
        # A decision's name -> its episode: what a delivery joins.
        self._decisions: dict[NotificationName, EpisodeRecord] = {}
        # A removal's name -> the episodes it closed or a version change
        # continued: what its delivery joins.
        self._removals: dict[NotificationName, list[EpisodeRecord]] = {}
        # Each notification told to each receiver (None: to nobody) -> where it is
        # held, so an at-least-once repeat is folded into it (`also_at`), not dropped.
        self._delivered: dict[
            tuple[NotificationName, _Receiver | None], list[Held[DeliveredEntry]]
        ] = {}
        # The newest config, as held: what a version change's episode shows.
        self._last_config: Held[AuditEntry] | None = None
        # The episodes whose delivery failed since the last DeliveryRestored.
        self._failing: list[EpisodeRecord] = []
        self._owed = Owed[NotificationName]()
        # Each notification delivered whole. Kept apart from the deliveries held: a
        # whole one that repeats a leading part to its receiver is folded into it.
        self._sent: set[NotificationName] = set()
        # The DeliveryFailed that opened the open delivery problem, None
        # while delivery works: the first of an outage, as Problems keeps it,
        # held so a reader (evidence's `blocked_by`) need not find it again.
        self._outage: DeliveryFailedEntry | None = None
        self._timeline: list[ShardView.Placed] = []

    @property
    def lsn(self) -> int:
        """The SOURCE_LSN of the last entry applied; -1 before the first."""
        return self._lsn

    @property
    def offset(self) -> int:
        """The audit offset of the last write applied; -1 before the first."""
        return self._offset

    @property
    def position(self) -> tuple[int, int]:
        """(offset, index) of the last entry applied: its write's offset in
        audit.log and its place in that write; (-1, -1) before the first.

        Unique per entry and growing with the file, which neither the LSN
        (a write holds the entries of several, and one LSN several entries)
        nor the offset (shared by a write's entries) is: what `query`'s live
        stream names its events by, so a reconnect resumes exactly."""
        return (self._offset, self._index)

    def apply(self, entry: AuditEntry, offset: int) -> None:
        """Fold one entry, read from the write at `offset` of audit.log."""

        def _name(identity: str) -> str:
            # The store's own split (CheckRemoved from an identity): a version is a
            # hash and holds no "@", a name may.
            return identity.rpartition("@")[0]

        def _held[E: AuditEntry](entry: E) -> Held[E]:
            return Held(entry, self._offset, self._index)

        def _place(entry: AuditEntry) -> None:
            self._timeline.append(ShardView.Placed(entry.lsn, self._offset, self._index, entry))

        def _check(name: str, identity: str) -> ShardView.CheckRecord:
            check = self._checks.get(name)
            if check is None:
                check = self._checks[name] = ShardView.CheckRecord()
            check.identities.setdefault(identity)
            return check

        def _decided(name: NotificationName) -> list[EpisodeRecord]:
            """The episodes the notification `name` tells of: its decision's, or for a
            removal's closing every one it closed."""
            if name.group is None:
                return self._removals.get(name, [])
            found = self._decisions.get(name)
            return [] if found is None else [found]

        # The phases: the closures the entry's kinds call, then the entry's
        # place (its LSN, offset and index), its problem, then its kind, and
        # last what is owed.

        def _problem_fact() -> Recorded | None:
            """The domain fact a problem entry wraps, as `Problems.apply` takes it; None for
            an entry that moves no problem.

            Why the fold feeds `Problems` instead of reimplementing it: when a
            problem opens and closes (a quarantine closed only by a config leaving
            its identity out, a second quarantine with an earlier failed LSN, since
            from the first and cause from the earliest) is one rule, the one
            `/status` shows. A second copy here would be a second answer that could
            disagree with it. Each entry wraps its fact whole at its SOURCE_LSN, so
            the Recorded is the one the store applied.
            """
            match entry:
                case CheckQuarantinedEntry() | DeliveryFailedEntry() | DeliveryRestoredEntry():
                    return Recorded(entry.lsn, entry.fact)
                case ConfigEntry():
                    return Recorded(entry.lsn, entry.config)
                case _:
                    return None

        def _advance() -> None:
            """The view's position at `entry`, and the problem it opens or closes."""
            # Entries of one write share its offset; their index tells them apart.
            self._index = self._index + 1 if offset == self._offset else 0
            self._lsn, self._offset = entry.lsn, offset
            if (problem := _problem_fact()) is not None:
                self._problems.apply(problem)

        # A removal is checked first and advances only once it passes, so its
        # refusal changes nothing; every other entry advances here.
        if not isinstance(entry, CheckRemovedEntry):
            _advance()
        match entry:
            case ConfigEntry():
                # Defined here, as `_transition` is: only a config entry pays for it.
                def _config() -> None:
                    # One identity per name in a config: names are unique within a store
                    # (TimeSeriesStore refuses a duplicate), so the last one wins without
                    # a choice to make.
                    held = self._last_config = _held(entry)
                    live = {_name(identity): identity for identity in entry.config.identities}
                    before, self._live = self._live, live
                    # Sorted: checks are made in the same order however the sets were built.
                    changed = sorted(
                        name
                        for name in before.keys() | live.keys()
                        if before.get(name) != live.get(name)
                    )
                    for name in changed:
                        identity = live.get(name)
                        if identity is None:
                            check = self._checks[name]
                            start, _ = check.periods[-1]
                            check.periods[-1] = (start, entry.lsn)
                        else:
                            check = _check(name, identity)
                            if name not in before:
                                check.periods.append((entry.lsn, None))
                        check.live = identity
                        check.facts.append(held)
                    if not changed:
                        # Written again with the same set to close an identity no config
                        # lists (docs/adr/0028): it changes no check, its CheckRemovedEntry
                        # does, so the config itself is the shard's.
                        _place(entry)

                _config()
            case TransitionEntry():
                # Defined here: only a transition entry pays for the closures.
                def _unhold(episode: EpisodeRecord) -> None:
                    """Take an open episode out of its identity's: it closes, or moves to
                    another."""
                    held = self._open_by_identity[f"{episode.check}@{episode.version}"]
                    del held[episode.group]

                def _transition() -> None:
                    name, group = entry.check, entry.group
                    check = _check(name, f"{name}@{entry.version}")
                    episode = self._open.get((name, group))
                    if entry.to_state is Alert.State.FIRING:
                        if episode is None:
                            episode = self._newest.get((name, group))
                            # A version change: the old identity's removal closed it at
                            # this LSN, and the new one announces FIRING. Only a config's
                            # announcement can share a removal's LSN (a sample's LSN holds
                            # lifecycle edges and transitions, never a removal), so the
                            # LSN says it.
                            if episode is None or episode.closing != (entry.lsn, "removed"):
                                episode = EpisodeRecord(
                                    name, entry.version, group, group_key(group), entry
                                )
                                check.episodes.append(episode)
                                self._newest[(name, group)] = episode
                                self._by_address[(name, episode.key, episode.opening_lsn)] = episode
                            # A version change's episode already holds the config that
                            # made it, before the removal (_removed).
                            episode.closing = None
                            self._open[(name, group)] = episode
                        else:
                            _unhold(episode)
                        episode.version = entry.version
                        self._open_by_identity.setdefault(f"{name}@{entry.version}", {})[group] = (
                            episode
                        )
                    elif episode is None or entry.cause is Cause.CONFIG:
                        # OK for an alert the audit holds no episode of: the check's. A
                        # config announces OK only for an identity new to it, whose known
                        # state comes from Delivered (a subscribed check's FIRING the audit
                        # never held); an alert the audit holds open is of an identity
                        # already applied, which announces nothing. So a CONFIG OK never
                        # meets an open episode, and if one did it would be kept here,
                        # beside it, rather than close it with a cause it doesn't name.
                        check.facts.append(_held(entry))
                        return
                    else:
                        _unhold(episode)
                        del self._open[(name, group)]
                        dropped = entry.cause is Cause.SERIES_DROPPED
                        episode.closing = (entry.lsn, "drop" if dropped else "sample")
                    episode.facts.append(_held(entry))
                    self._decisions[name_of(entry)] = episode

                _transition()
            case CheckRemovedEntry():
                # The config that made the removal explains it, in the episode before
                # the removal, where the audit has it: whether it closed the alert or
                # changed its version (a FIRING of the new one then continues it). The
                # newest config: a removal comes only from the config at its LSN.
                # Options were the config only on a version change (an alert closed
                # by a config would show a removal and not the change that made it)
                # or every closing (this).
                config = self._last_config
                # The scanner refuses such an audit first (AuditScanner._caused);
                # this is `apply`'s own precondition, for a fold without one.
                if config is None or config.entry.lsn != entry.lsn:
                    raise ValueError("a check removed by no config at its LSN")
                _advance()
                identity = f"{entry.check}@{entry.version}"
                # Typed as every case's hold, not as this case's first.
                held: Held[AuditEntry] = _held(entry)
                _check(entry.check, identity).facts.append(held)
                closed = list(self._open_by_identity.pop(identity, {}).values())
                for episode in closed:
                    del self._open[(episode.check, episode.group)]
                    episode.closing = (entry.lsn, "removed")
                    episode.facts.append(config)
                    episode.facts.append(held)
                self._removals[name_of(entry)] = closed
            case DeliveredEntry() if entry.delivered.deliveries:
                # Defined here: only a delivered entry pays for the closure.
                def _deliver(
                    name: NotificationName, delivery: Delivery
                ) -> list[Held[DeliveredEntry]]:
                    """Hold one delivery where it belongs; returns where it is held."""
                    # Each delivery kept on its own, in an entry with the LSN and the
                    # position of its `Delivered`. Options were the `Delivered`'s entry
                    # whole (an episode would list the deliveries of every alert it
                    # names) or a bare Delivery (the LSN of the record that
                    # says it went out, its evidence, would be lost).
                    # Its position is that entry's: a reader of the file finds the
                    # `Delivered` there and this delivery in it.
                    own = DeliveredEntry(entry.lsn, Delivered((delivery,)))
                    episodes = _decided(name)
                    held = [_held(own) for _ in episodes]
                    for episode, one in zip(episodes, held, strict=True):
                        episode.deliveries.append(one)
                    if not episodes:
                        # No decision of it in the audit (a subscribed check's), or a
                        # removal that closed nothing: the check's, labelled by being here.
                        check = _check(delivery.name.check, delivery.name.identity)
                        held = [_held(own)]
                        check.facts.append(held[0])
                    return held

                def _tell(
                    name: NotificationName, receiver: _Receiver | None, own: Delivery
                ) -> None:
                    """`own`, the part of a delivery that told `receiver`: held, or folded."""
                    kept = self._delivered.get((name, receiver))
                    if kept is None:
                        self._delivered[name, receiver] = _deliver(name, own)
                    else:
                        # The same notification told the same receiver again: folded
                        # into the first, with when it was repeated. Options were
                        # dropping it (a page that went out twice would read as once)
                        # or a row per copy (the same delivery listed twice).
                        for held in kept:
                            held.also_at.append((self._offset, self._index))

                # A receipt at a time: a delivery sent again may tell one receiver
                # it told before and one it did not, and only the first is a repeat.
                for delivery in entry.delivered.deliveries:
                    if delivery.last:
                        self._sent.add(delivery.name)
                    if not delivery.receipts:
                        _tell(delivery.name, None, delivery)
                    for receipt in delivery.receipts:
                        receiver = (receipt.recipient, receipt.channel, receipt.target)
                        _tell(delivery.name, receiver, replace(delivery, receipts=(receipt,)))
            case CheckQuarantinedEntry():
                identity = entry.fact.identity
                held = _held(entry)
                _check(_name(identity), identity).facts.append(held)
                # Its open alerts are quarantined here: the check no longer decides.
                for episode in self._open_by_identity.get(identity, {}).values():
                    episode.facts.append(held)
            case ScrapingLeaderEntry():
                held = _held(entry)
                for episode in self._open.values():
                    episode.facts.append(held)
                _place(entry)
            case DeliveryFailedEntry():
                failing = entry.fact
                held = _held(entry)
                name = NotificationName(failing.check, failing.version, failing.group, failing.lsn)
                for episode in _decided(name):
                    episode.facts.append(held)
                    self._failing.append(episode)
                # `ingest` writes one DeliveryFailed per outage; were a second
                # one written inside it, the first stays the outage's, as it
                # stays the problem's.
                if self._outage is None:
                    self._outage = entry
                _place(entry)
            case DeliveryRestoredEntry():
                held = _held(entry)
                for episode in self._failing:
                    episode.facts.append(held)
                self._failing = []
                self._outage = None
                _place(entry)
            case PhaseEntry():
                # Not folded yet: a series' lifecycle is read from these once
                # the view keeps it bounded per series (docs/adr/0049). Not
                # placed on the timeline either: phase entries can come at
                # sample rate, and a timeline row per edge is not the shard's
                # story. The entry still takes its index in its write above.
                pass
            case _:
                # Drops, retention, compaction, scrapers' config, and a Delivered of
                # no deliveries (no store writes one, but the format can hold it, and
                # no fact is hidden).
                _place(entry)
        audited(self._owed, entry, name_of)

    # Answers: values, built when asked.

    def checks(self) -> Mapping[str, CheckSummary]:
        """Every check a fact named, by name."""

        def _summary(name: str, check: ShardView.CheckRecord) -> CheckSummary:
            # Quarantined wins over live: a live check that is blind is the news.
            # Any identity of the name, not only the live one: a quarantine of
            # an identity no config lists (a subscribed check's) is open until the
            # next config, and the name must not read as healthy meanwhile.
            if any(self._problems.failed_lsn(i) is not None for i in check.identities):
                section: Check.State = "quarantined"
            elif check.live is not None:
                section = "live"
            else:
                section = "dead"
            return CheckSummary(
                name, section, tuple(check.identities), check.live, tuple(check.periods)
            )

        return {name: _summary(name, self._checks[name]) for name in sorted(self._checks)}

    def check_facts(self, check: str) -> tuple[AuditEntry, ...]:
        """The check's own facts, in audit order: the configs that changed it, its
        removals and quarantines, and the decisions and deliveries of it that
        belong to no episode."""
        found = self._checks.get(check)
        return () if found is None else tuple(held.entry for held in found.facts)

    def check_positions(self, check: str) -> tuple[Position, ...]:
        """Where each of `check_facts(check)` is in audit.log, in the same order."""
        found = self._checks.get(check)
        return () if found is None else tuple(held.position() for held in found.facts)

    def episodes(self, check: str) -> list[Episode]:
        """The check's episodes, oldest first."""
        found = self._checks.get(check)
        return [] if found is None else [episode.answer() for episode in found.episodes]

    def episode(self, check: str, group_key: str, opening_lsn: int) -> Episode | None:
        found = self._by_address.get((check, group_key, opening_lsn))
        return None if found is None else found.answer()

    def open_alerts(self) -> list[Episode]:
        """The episodes open now, oldest first (the first is often the cause)."""
        ordered = sorted(self._open.values(), key=lambda e: (e.opening_lsn, e.check, e.group.pairs))
        return [episode.answer() for episode in ordered]

    def problems(self) -> tuple[Problem, ...]:
        """The open problems, as `/status` has them (oldest first)."""
        return self._problems.open()

    def outage(self) -> DeliveryFailedEntry | None:
        """The DeliveryFailed that opened the open delivery problem; None while
        delivery works."""
        return self._outage

    def owed(self) -> int:
        """How many notifications are owed, whether delivery fails or not."""
        return len(self._owed)

    def oldest_owed(self) -> tuple[NotificationName, int | None] | None:
        """The first decided of what is owed (None: nothing is), with the LSN that opened its
        episode (None: a removed check's closing, or no episode in the audit). O(1)."""
        if (oldest := next(iter(self._owed), None)) is None:
            return None
        episode = self._decisions.get(oldest[0])
        return oldest[0], None if episode is None else episode.opening_lsn

    def owed_decisions(self, episode: Episode) -> list[int]:
        """The LSNs of `episode`'s decisions whose notification is owed, ascending.
        O(the episode's facts)."""
        names = episode.notifications
        return sorted({name.lsn for name in names if self._owed.get(name)})

    def unsent(self, episode: Episode) -> list[int]:
        """The LSNs of `episode`'s decisions that were not sent, ascending: those owed,
        and its latest while no `Delivered` told it whole. Empty: the episode is sent.

        Why the latest too: a quarantine takes an alert off what is owed, and nobody
        was told of it. Not every decision never delivered: one that a closing
        superseded needs no telling once the closing is told."""
        owed, latest = self.owed_decisions(episode), episode.notifications[-1]
        return owed if latest in self._sent else sorted({*owed, latest.lsn})

    def timeline(self, before: int | None, limit: int) -> list[AuditEntry]:
        """Up to `limit` timeline facts with a SOURCE_LSN below `before` (all with
        None), newest first."""
        return [placed.entry for placed in self._page(before, limit)]

    def timeline_positions(self, before: int | None, limit: int) -> list[tuple[int, int]]:
        """The same page as `timeline`, as (offset, index) in audit.log."""
        return [(placed.offset, placed.index) for placed in self._page(before, limit)]

    def _page(self, before: int | None, limit: int) -> list[ShardView.Placed]:
        # The cursor is a SOURCE_LSN, which every entry carries and a page can
        # hand on, not an offset, which the entries don't. It is exact: the
        # timeline holds facts only, and a sample's LSN carries a PhaseEntry
        # and a TransitionEntry per identity, neither placed on the timeline,
        # so no two timeline entries share one and a page never splits one.
        # Entries are in LSN order (the audit's), so the cut is a bisection.
        end = len(self._timeline)
        if before is not None:
            end = bisect_left(self._timeline, before, key=lambda placed: placed.lsn)
        return self._timeline[max(0, end - limit) : end][::-1] if limit > 0 else []
