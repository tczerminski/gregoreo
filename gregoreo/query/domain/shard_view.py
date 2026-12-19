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
  version, group, lsn, recipient, channel, target) into the first, whose
  `Position.also_at` keeps where each repeat is ("paged twice"). One that
  matches no decision (a subscribed check's, whose decisions the audit never
  holds) is on its check.
- **Problems, through `Problems` itself** (see `_problem_fact`).
- **Evidence in the episode.** Besides its transitions, an episode holds
  the facts that explain it: the HA leader changes while it was open (often
  why it closed), a quarantine of its identity while it was open (it was
  quarantined there: the check is blind), the DeliveryFailing that names one of its
  decisions and the DeliveryRestored that ended it, and, for a removal or a version change,
  the config that made it.
- **The timeline**: the facts that belong to no check and no alert, and the
  shard-wide ones an episode also shows (HA leader changes, the notifier's
  problem facts).
- **Positions.** Every entry held, on the timeline, a check or an episode,
  carries its place in audit.log: (offset, index), the offset of its write
  and its place in that write (see `Position`).

Pending state is not here: no fact records it yet, and the view says
only what a fact says.

Cost: `apply` is O(1) amortized per entry, plus the episodes it touches (a
removal closes its identity's open ones, a quarantine joins them, an HA
leader change joins every open one, a DeliveryRestored joins those whose
delivery failed) and a config's identities. The answers are built when asked, from
mutable records inside: rebuilding an immutable Episode at every fact would
make a long episode quadratic.
"""

from bisect import bisect_left
from collections.abc import Mapping
from dataclasses import dataclass, field

from gregoreo.facts.domain.audit import (
    AuditEntry,
    CheckQuarantinedEntry,
    CheckRemovedEntry,
    ConfigEntry,
    DeliveredEntry,
    DeliveryFailingEntry,
    DeliveryRestoredEntry,
    HALeaderEntry,
    PhaseEntry,
    TransitionEntry,
)
from gregoreo.facts.domain.checks.base import Alert, Cause
from gregoreo.facts.domain.checks.check import Check
from gregoreo.facts.domain.delivery import Delivered, Delivery
from gregoreo.facts.domain.events import Recorded
from gregoreo.facts.domain.labels import Labels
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


type _Notice = tuple[str, str, Labels | None, int]
"""A notification, as ingest sends it and a Delivery names it: (check,
version, group, LSN); a removal's closing has no group (None)."""


class ShardView:
    """The fold. `apply` every audit entry in file order, with the offset of the
    write it came in (its reader says the offset of each write); ask the rest.

    Assumes an audit the scanner accepted (AuditScanner: SOURCE_LSN never goes
    down, at one LSN the fact, then its closings, then its announcements):
    what is valid is the scanner's to decide, once. It refuses one thing
    itself, a removal with no config at its LSN, which the scanner refuses
    too: a precondition of `apply` for a caller that folds without a
    scanner, checked before anything changes.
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
        # A decision's (check, version, group, lsn) -> its episode: what a delivery joins.
        self._decisions: dict[tuple[str, str, Labels, int], EpisodeRecord] = {}
        # A removal's (check, version, lsn) -> the episodes it closed or a
        # version change continued: what its delivery (group None) joins.
        self._removals: dict[tuple[str, str, int], list[EpisodeRecord]] = {}
        # The identity of every delivery folded -> where it is held, so an
        # at-least-once repeat is folded into it (`also_at`), not dropped.
        self._delivered: dict[
            tuple[str, str, Labels | None, int, str, str, str], list[Held[DeliveredEntry]]
        ] = {}
        # The newest config, as held: what a version change's episode shows.
        self._last_config: Held[AuditEntry] | None = None
        # The episodes whose delivery failed since the last DeliveryRestored.
        self._failing: list[EpisodeRecord] = []
        # Each notification a decision made, in LSN order: (LSN, notification,
        # the episodes it tells of).
        self._decided_in_order: list[tuple[int, _Notice, list[EpisodeRecord]]] = []
        # While delivery fails (from the failing decision's LSN, `_outage`'s):
        # each notification at or after it with no delivery, with the episodes
        # it tells of. Kept as the fold goes, so the board's count costs O(1)
        # per entry. Options were counting at each answer (every episode's
        # decisions, per delta) or this: a map that changes with the entries
        # that move it, a tail of decisions read once when delivery starts
        # failing. Its keys are ingest's own notifications, not episodes: its
        # size is the number `/status` says is pending.
        self._owed: dict[_Notice, list[EpisodeRecord]] = {}
        # The DeliveryFailing that opened the open delivery problem, None
        # while delivery works: the first of an outage, as Problems keeps it,
        # held so a reader (evidence's `blocked_by`) need not find it again.
        self._outage: DeliveryFailingEntry | None = None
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

        def _owe(notice: _Notice, episodes: list[EpisodeRecord]) -> None:
            # Mirrors ingest's own rule (TimeSeriesStore.__init__, where it rebuilds `_pending`):
            # a removal's closing supersedes every earlier decision of its
            # identity, owed or not, so only the closing stays owed. Options were
            # owing every decision still (the banner then counts notices ingest
            # will never send: 4 where `/status` says 1) or this. O(owed), once
            # per removal: removals come only with a config, at a start.
            check, version, group, _ = notice
            if group is None:
                for superseded in [n for n in self._owed if n[:2] == (check, version)]:
                    del self._owed[superseded]
            self._owed[notice] = episodes

        def _decision(lsn: int, notice: _Notice, episodes: list[EpisodeRecord]) -> None:
            """A notification a decision made, telling of `episodes`: owed at once
            while delivery fails (no delivery can come before its decision)."""
            self._decided_in_order.append((lsn, notice, episodes))
            if self._outage is not None:
                _owe(notice, episodes)

        # The phases: the closures the entry's kinds call, then the entry's
        # place (its LSN, offset and index), its problem, then its kind.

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
                case CheckQuarantinedEntry() | DeliveryFailingEntry() | DeliveryRestoredEntry():
                    return Recorded(entry.lsn, entry.fact)
                case ConfigEntry():
                    return Recorded(entry.lsn, entry.config)
                case _:
                    return None

        # `from_lsn` is passed: `fact` is rebound in the match below.
        def _start_owing(from_lsn: int) -> None:
            """Delivery failed at the decision at `from_lsn`: every notification
            since, with no delivery, is owed (evidence.py's `blocked_by`, per
            episode). The deliveries so far are read once, here, per outage."""
            start = bisect_left(self._decided_in_order, from_lsn, key=lambda d: d[0])
            told = {identity[:4] for identity in self._delivered}
            for _, (check, version, group, lsn), episodes in self._decided_in_order[start:]:
                # A Delivery names (check, version, group, LSN), in that order.
                if (check, version, group, lsn) not in told:
                    _owe((check, version, group, lsn), episodes)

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
                            check = self._check(name, identity)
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
                    check = self._check(name, f"{name}@{entry.version}")
                    episode = self._open.get((name, group))
                    if entry.to_state is Alert.State.FIRING:
                        if episode is None:
                            episode = self._newest.get((name, group))
                            # A version change: the old identity's removal closed it at
                            # this LSN, and the new one announces FIRING. Only a config's
                            # announcement can share a removal's LSN (a sample's LSN holds
                            # lifecycle edges and transitions, never a removal), so the
                            # LSN says it.
                            if episode is None or not (
                                episode.closed_by == "removed" and episode.closing_lsn == entry.lsn
                            ):
                                episode = EpisodeRecord(
                                    name, entry.version, group, group_key(group), entry
                                )
                                check.episodes.append(episode)
                                self._newest[(name, group)] = episode
                                self._by_address[(name, episode.key, episode.opening_lsn)] = episode
                            # A version change's episode already holds the config that
                            # made it, before the removal (_removed).
                            episode.closing_lsn = episode.closed_by = None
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
                        episode.closing_lsn, episode.closed_by = (
                            entry.lsn,
                            "drop" if dropped else "sample",
                        )
                    episode.facts.append(_held(entry))
                    self._decisions[(name, entry.version, group, entry.lsn)] = episode
                    _decision(entry.lsn, (name, entry.version, group, entry.lsn), [episode])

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
                self._check(entry.check, identity).facts.append(held)
                closed = list(self._open_by_identity.pop(identity, {}).values())
                for episode in closed:
                    del self._open[(episode.check, episode.group)]
                    episode.closing_lsn, episode.closed_by = entry.lsn, "removed"
                    episode.facts.append(config)
                    episode.facts.append(held)
                self._removals[(entry.check, entry.version, entry.lsn)] = closed
                # One closing notice per identity, whatever it closed (none at all
                # when nothing was open), as ingest sends it.
                _decision(entry.lsn, (entry.check, entry.version, None, entry.lsn), closed)
            case DeliveredEntry() if entry.delivered.deliveries:
                # Defined here: only a delivered entry pays for the closure.
                def _deliver(delivery: Delivery) -> list[Held[DeliveredEntry]]:
                    """Hold one delivery where it belongs; returns where it is held."""
                    # Each delivery kept on its own, in an entry of its round: the round's
                    # LSN and position, with this one delivery. Options were the round's
                    # entry whole (an episode would list the deliveries of every alert
                    # that round sent) or a bare Delivery (the LSN of the record that
                    # says it went out, its evidence, would be lost).
                    # Its position is its round's entry: a reader of the file finds the
                    # round there and this delivery in it.
                    own = DeliveredEntry(entry.lsn, Delivered(entry.delivered.up_to, (delivery,)))
                    episodes = self._decided(
                        delivery.check, delivery.version, delivery.group, delivery.lsn
                    )
                    held = [_held(own) for _ in episodes]
                    for episode, one in zip(episodes, held, strict=True):
                        episode.deliveries.append(one)
                    self._owed.pop(
                        (delivery.check, delivery.version, delivery.group, delivery.lsn), None
                    )
                    if not episodes:
                        # No decision of it in the audit (a subscribed check's), or a
                        # removal that closed nothing: the check's, labelled by being here.
                        check = self._check(delivery.check, f"{delivery.check}@{delivery.version}")
                        held = [_held(own)]
                        check.facts.append(held[0])
                    return held

                for delivery in entry.delivered.deliveries:
                    told = (
                        delivery.check,
                        delivery.version,
                        delivery.group,
                        delivery.lsn,
                        delivery.recipient,
                        delivery.channel,
                        delivery.target,
                    )
                    kept = self._delivered.get(told)
                    if kept is None:
                        self._delivered[told] = _deliver(delivery)
                    else:
                        # The same notification told the same receiver again: folded
                        # into the first, with when it was repeated. Options were
                        # dropping it (a page that went out twice would read as once)
                        # or a row per copy (the same delivery listed twice).
                        for held in kept:
                            held.also_at.append((self._offset, self._index))
            case CheckQuarantinedEntry():
                identity = entry.fact.identity
                held = _held(entry)
                self._check(_name(identity), identity).facts.append(held)
                # Its open alerts are quarantined here: the check no longer decides.
                for episode in self._open_by_identity.get(identity, {}).values():
                    episode.facts.append(held)
            case HALeaderEntry():
                held = _held(entry)
                for episode in self._open.values():
                    episode.facts.append(held)
                _place(entry)
            case DeliveryFailingEntry():
                failing = entry.fact
                held = _held(entry)
                for episode in self._decided(
                    failing.check, failing.version, failing.group, failing.lsn
                ):
                    episode.facts.append(held)
                    self._failing.append(episode)
                # `ingest` writes one DeliveryFailing per outage; were a second
                # one written inside it, starting again adds nothing new (a
                # set, and every decision since the first is in it already),
                # and the first stays the outage's, as it stays the problem's.
                if self._outage is None:
                    self._outage = entry
                _start_owing(failing.lsn)
                _place(entry)
            case DeliveryRestoredEntry():
                held = _held(entry)
                for episode in self._failing:
                    episode.facts.append(held)
                self._failing = []
                self._owed, self._outage = {}, None
                _place(entry)
            case PhaseEntry():
                # Not folded yet: a series' lifecycle is read from these once
                # the view keeps it bounded per series (docs/adr/0049). Not
                # placed on the timeline either: phase entries can come at
                # sample rate, and a timeline row per edge is not the shard's
                # story. The entry still takes its index in its write above.
                pass
            case _:
                # Drops, retention, compaction, HA config, and a Delivered of
                # no deliveries (a round whose notifications nobody was to be
                # told of: a position, but a fact, and no fact is hidden).
                _place(entry)

    # Folding.

    def _check(self, name: str, identity: str) -> ShardView.CheckRecord:
        check = self._checks.get(name)
        if check is None:
            check = self._checks[name] = ShardView.CheckRecord()
        check.identities.setdefault(identity)
        return check

    def _decided(
        self, check: str, version: str, group: Labels | None, lsn: int
    ) -> list[EpisodeRecord]:
        """The episodes of the notification (check, version, group, lsn): its
        decision's, or for a removal's closing (group None) every one it closed."""
        if group is None:
            return self._removals.get((check, version, lsn), [])
        found = self._decisions.get((check, version, group, lsn))
        return [] if found is None else [found]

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

    def outage(self) -> DeliveryFailingEntry | None:
        """The DeliveryFailing that opened the open delivery problem; None while
        delivery works."""
        return self._outage

    def owed(self) -> int:
        """The notifications owed while delivery fails: those at or after the
        failing one's LSN with no delivery, a removal's closing superseding
        its identity's earlier ones (ingest's pending count); 0 while
        delivery works."""
        return len(self._owed)

    def owed_episodes(self, check: str) -> set[tuple[str, int]]:
        """`check`'s episodes a notification owed tells of, each by its group
        key and opening LSN (two groups' episodes can open at one LSN)."""
        return {
            (episode.key, episode.opening_lsn)
            for (name, *_), episodes in self._owed.items()
            if name == check
            for episode in episodes
        }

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
