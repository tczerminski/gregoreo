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
  version, group, lsn, recipient, channel, target), the first kept. One that
  matches no decision (a subscribed check's, whose decisions the audit never
  holds) is on its check.
- **Problems, through `Problems` itself** (see `_problem_fact`).
- **The timeline**: the facts that belong to no check and no alert. An HA
  leader change is on it and also in every episode open when it happened:
  it is often why the alert closed.

Pending state is not here: no fact records it yet, and the view says
only what a fact says.

Cost: `apply` is O(1) amortized per entry, plus the episodes it touches (a
removal closes its identity's open ones, an HA leader change joins every open
one) and a config's identities. The answers are built when asked, from
mutable records inside: rebuilding an immutable Episode at every fact would
make a long episode quadratic.
"""

from bisect import bisect_left
from collections.abc import Mapping
from dataclasses import dataclass, field
from hashlib import sha256
from typing import Literal

from gregoreo.domain.audit import (
    AuditEntry,
    CheckQuarantinedEntry,
    CheckRemovedEntry,
    ConfigEntry,
    DeliveredEntry,
    DeliveryFailingEntry,
    DeliveryRestoredEntry,
    HaLeaderEntry,
    TransitionEntry,
)
from gregoreo.domain.checks.base import Cause, CheckState
from gregoreo.domain.delivery import Delivered, Delivery
from gregoreo.domain.events import Recorded
from gregoreo.domain.labels import Labels
from gregoreo.domain.problems import Problem, Problems

type Section = Literal["live", "quarantined", "dead"]
# "config": a config's announcement of OK for an alert the audit holds open.
# The store writes one for an identity it knows FIRING through Delivered alone
# (a subscribed check), so the audit holds no episode for it and the case
# does not arise from the store today; the fold still names a closing by what
# closed it rather than claim a sample or a removal did.
type ClosedBy = Literal["sample", "drop", "removed", "config"]

_CLOSED_BY: dict[Cause, ClosedBy] = {
    Cause.SAMPLE: "sample",
    Cause.SERIES_DROPPED: "drop",
    Cause.CONFIG: "config",
}


def group_key(labels: Labels) -> str:
    """A stable, URL-safe name for an alert's group: the first 16 hex characters of
    the sha256 of the labels' canonical encoding.

    Why a hash and not the labels in the URL: a group's labels can hold any
    characters (`/`, `?`, `#`, `%`, spaces, non-ASCII), and quoting them gives
    URLs as long as the labels and different spellings of one group (an
    encoder's choice of what to escape). Options were the quoted labels (long,
    ambiguous), an index into the view (changes with what the view holds, so
    a bookmark breaks at a restart) or this: fixed length, always the same for
    the same labels. 16 hex characters are 64 bits: two groups of one check
    collide with probability about n²/2⁶⁵, nothing for the groups of a check.

    The encoding is each name and value as UTF-8 with its byte length before
    it, so no two label sets encode alike ("ab"="c" and "a"="bc" would,
    concatenated). `surrogatepass`: a lone surrogate is encoded rather than
    raising; it never comes from the wire, but a key must exist for any
    Labels a test or a decoder builds.
    """
    digest = sha256()
    for name, value in labels.pairs:
        for text in (name, value):
            data = text.encode("utf-8", "surrogatepass")
            digest.update(len(data).to_bytes(4, "big"))
            digest.update(data)
    return digest.hexdigest()[:16]


@dataclass(frozen=True, slots=True)
class CheckSummary:
    """A check as the audit tells it.

    `identities`: every name@version a fact named, in the order first named.
    `live_identity`: the one the newest config runs, None if none.
    `periods`: (from, to) LSNs of the configs that made it live and dead,
    `to` None while it is live; a version change is not a gap.
    """

    name: str
    section: Section
    identities: tuple[str, ...]
    live_identity: str | None
    periods: tuple[tuple[int, int | None], ...]


@dataclass(frozen=True, slots=True)
class Episode:
    """One alert, from the FIRING that opened it to what closed it, with its facts.

    Addressed by (check, group_key, opening_lsn): a group fires again as a new
    episode. `version` is the identity it is held under now: the one that
    opened it, or the one a version change continued it under (the change is
    a row in `facts`). `facts`: its transitions, the removal that closed or
    continued it, and the HA leader changes while it was open, in audit
    order. `deliveries`: each Delivery of its decisions, one per entry (see
    `ShardView._delivered`).
    """

    check: str
    version: str
    group: Labels
    group_key: str
    opening_lsn: int
    closing_lsn: int | None
    closed_by: ClosedBy | None
    facts: tuple[AuditEntry, ...]
    deliveries: tuple[DeliveredEntry, ...]


@dataclass(slots=True)
class _Episode:
    """An Episode while it is folded: lists that grow in O(1)."""

    check: str
    version: str
    group: Labels
    key: str
    opening_lsn: int
    closing_lsn: int | None = None
    closed_by: ClosedBy | None = None
    facts: list[AuditEntry] = field(default_factory=list)
    deliveries: list[DeliveredEntry] = field(default_factory=list)

    def answer(self) -> Episode:
        return Episode(
            self.check,
            self.version,
            self.group,
            self.key,
            self.opening_lsn,
            self.closing_lsn,
            self.closed_by,
            tuple(self.facts),
            tuple(self.deliveries),
        )


@dataclass(slots=True)
class _Check:
    """A check while it is folded."""

    # A dict as an ordered set: first named first.
    identities: dict[str, None] = field(default_factory=dict)
    live: str | None = None
    periods: list[tuple[int, int | None]] = field(default_factory=list)
    facts: list[AuditEntry] = field(default_factory=list)
    episodes: list[_Episode] = field(default_factory=list)


@dataclass(frozen=True, slots=True)
class _Placed:
    """A timeline entry and where it is in the audit: (offset, index) is the write's
    offset and the entry's place in that write, which `lsn` alone can't give a
    reader of the file (entries of one write share an offset)."""

    lsn: int
    offset: int
    index: int
    entry: AuditEntry


def _problem_fact(entry: AuditEntry) -> Recorded | None:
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
    return None


def _name(identity: str) -> str:
    # The store's own split (CheckRemoved from an identity): a version is a
    # hash and holds no "@", a name may.
    return identity.rpartition("@")[0]


class ShardView:
    """The fold. `apply` every audit entry in file order, with the offset of the
    write it came in (AuditFollower.last_offsets); ask the rest.

    Assumes an audit the scanner accepted (AuditScanner: SOURCE_LSN never goes
    down, at one LSN the fact, then its closings, then its announcements). It
    refuses nothing: what is valid is the scanner's to decide, once.
    """

    def __init__(self) -> None:
        self._lsn = -1
        self._offset = -1
        self._index = -1
        self._problems = Problems()
        self._checks: dict[str, _Check] = {}
        # name -> identity in the newest config: what the next config is
        # compared with, so a config costs its own size, not every check ever.
        self._live: dict[str, str] = {}
        # (check name, group) -> its open episode; at most one per alert.
        self._open: dict[tuple[str, Labels], _Episode] = {}
        # identity -> group -> open episode: what a removal closes.
        self._open_by_identity: dict[str, dict[Labels, _Episode]] = {}
        # (check name, group) -> its newest episode: what a version change continues.
        self._newest: dict[tuple[str, Labels], _Episode] = {}
        self._by_address: dict[tuple[str, str, int], _Episode] = {}
        # A decision's (check, version, group, lsn) -> its episode: what a delivery joins.
        self._decisions: dict[tuple[str, str, Labels, int], _Episode] = {}
        # A removal's (check, version, lsn) -> the episodes it closed or a
        # version change continued: what its delivery (group None) joins.
        self._removals: dict[tuple[str, str, int], list[_Episode]] = {}
        # The identity of every delivery folded, for at-least-once duplicates.
        self._delivered: set[tuple[str, str, Labels | None, int, str, str, str]] = set()
        self._timeline: list[_Placed] = []

    @property
    def lsn(self) -> int:
        """The SOURCE_LSN of the last entry applied; -1 before the first."""
        return self._lsn

    @property
    def offset(self) -> int:
        """The audit offset of the last write applied; -1 before the first."""
        return self._offset

    def apply(self, entry: AuditEntry, offset: int) -> None:
        """Fold one entry, read from the write at `offset` of audit.log."""
        # Entries of one write share its offset; their index tells them apart.
        self._index = self._index + 1 if offset == self._offset else 0
        self._lsn, self._offset = entry.lsn, offset
        if (fact := _problem_fact(entry)) is not None:
            self._problems.apply(fact)
        match entry:
            case ConfigEntry():
                self._config(entry)
            case TransitionEntry():
                self._transition(entry)
            case CheckRemovedEntry():
                self._removed(entry)
            case DeliveredEntry() if entry.delivered.deliveries:
                self._delivered_entry(entry)
            case CheckQuarantinedEntry():
                check = self._check(_name(entry.fact.identity), entry.fact.identity)
                check.facts.append(entry)
            case HaLeaderEntry():
                for episode in self._open.values():
                    episode.facts.append(entry)
                self._place(entry)
            case _:
                # Drops, retention, compaction, HA config, the notifier's
                # problem facts, and a Delivered of no deliveries (a round
                # whose notifications nobody was to be told of: a position,
                # but a fact, and no fact is hidden).
                self._place(entry)

    # Folding.

    def _check(self, name: str, identity: str) -> _Check:
        check = self._checks.get(name)
        if check is None:
            check = self._checks[name] = _Check()
        check.identities.setdefault(identity)
        return check

    def _place(self, entry: AuditEntry) -> None:
        self._timeline.append(_Placed(entry.lsn, self._offset, self._index, entry))

    def _config(self, entry: ConfigEntry) -> None:
        # One identity per name in a config: names are unique within a store
        # (TimeSeriesStore refuses a duplicate), so the last one wins without
        # a choice to make.
        live = {_name(identity): identity for identity in entry.config.identities}
        before, self._live = self._live, live
        # Sorted: checks are made in the same order however the sets were built.
        changed = sorted(
            name for name in before.keys() | live.keys() if before.get(name) != live.get(name)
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
            check.facts.append(entry)
        if not changed:
            # Written again with the same set to close an identity no config
            # lists (docs/adr/0028): it changes no check, its CheckRemovedEntry
            # does, so the config itself is the shard's.
            self._place(entry)

    def _transition(self, entry: TransitionEntry) -> None:
        name, group = entry.check, entry.group
        check = self._check(name, f"{name}@{entry.version}")
        episode = self._open.get((name, group))
        if entry.to_state is CheckState.FIRING:
            if episode is None:
                episode = self._newest.get((name, group))
                # A version change: the old identity's removal closed it at
                # this LSN, and the new one announces FIRING. Only a config's
                # announcement can share a removal's LSN (the audit holds at
                # most one fact per LSN), so the LSN says it.
                if episode is None or not (
                    episode.closed_by == "removed" and episode.closing_lsn == entry.lsn
                ):
                    episode = _Episode(name, entry.version, group, group_key(group), entry.lsn)
                    check.episodes.append(episode)
                    self._newest[(name, group)] = episode
                    self._by_address[(name, episode.key, episode.opening_lsn)] = episode
                episode.closing_lsn = episode.closed_by = None
                self._open[(name, group)] = episode
            else:
                self._unhold(episode)
            episode.version = entry.version
            self._open_by_identity.setdefault(f"{name}@{entry.version}", {})[group] = episode
        elif episode is None:
            # OK for an alert the audit holds no episode of: the check's.
            check.facts.append(entry)
            return
        else:
            self._unhold(episode)
            del self._open[(name, group)]
            episode.closing_lsn, episode.closed_by = entry.lsn, _CLOSED_BY[entry.cause]
        episode.facts.append(entry)
        self._decisions[(name, entry.version, group, entry.lsn)] = episode

    def _unhold(self, episode: _Episode) -> None:
        """Take an open episode out of its identity's: it closes, or moves to another."""
        held = self._open_by_identity[f"{episode.check}@{episode.version}"]
        del held[episode.group]

    def _removed(self, entry: CheckRemovedEntry) -> None:
        identity = f"{entry.check}@{entry.version}"
        self._check(entry.check, identity).facts.append(entry)
        closed = list(self._open_by_identity.pop(identity, {}).values())
        for episode in closed:
            del self._open[(episode.check, episode.group)]
            episode.closing_lsn, episode.closed_by = entry.lsn, "removed"
            episode.facts.append(entry)
        self._removals[(entry.check, entry.version, entry.lsn)] = closed

    def _delivered_entry(self, entry: DeliveredEntry) -> None:
        for delivery in entry.delivered.deliveries:
            identity = (
                delivery.check,
                delivery.version,
                delivery.group,
                delivery.lsn,
                delivery.recipient,
                delivery.channel,
                delivery.target,
            )
            if identity in self._delivered:
                continue
            self._delivered.add(identity)
            self._deliver(entry, delivery)

    def _deliver(self, entry: DeliveredEntry, delivery: Delivery) -> None:
        # Each delivery kept on its own, in an entry of its round: the round's
        # LSN and position, with this one delivery. Options were the round's
        # entry whole (an episode would list the deliveries of every alert
        # that round sent) or a bare Delivery (the LSN of the record that
        # says it went out, its evidence, would be lost).
        own = DeliveredEntry(entry.lsn, Delivered(entry.delivered.up_to, (delivery,)))
        if delivery.group is None:
            episodes = self._removals.get((delivery.check, delivery.version, delivery.lsn), [])
        else:
            key = (delivery.check, delivery.version, delivery.group, delivery.lsn)
            found = self._decisions.get(key)
            episodes = [] if found is None else [found]
        for episode in episodes:
            episode.deliveries.append(own)
        if not episodes:
            # No decision of it in the audit (a subscribed check's), or a
            # removal that closed nothing: the check's, labelled by being here.
            check = self._check(delivery.check, f"{delivery.check}@{delivery.version}")
            check.facts.append(own)

    # Answers: values, built when asked.

    def checks(self) -> Mapping[str, CheckSummary]:
        """Every check a fact named, by name."""
        return {name: self._summary(name, self._checks[name]) for name in sorted(self._checks)}

    def _summary(self, name: str, check: _Check) -> CheckSummary:
        # Quarantined wins over live: a live check that is blind is the news.
        # Any identity of the name, not only the live one: a quarantine of
        # an identity no config lists (a subscribed check's) is open until the
        # next config, and the name must not read as healthy meanwhile.
        if any(self._problems.failed_lsn(i) is not None for i in check.identities):
            section: Section = "quarantined"
        elif check.live is not None:
            section = "live"
        else:
            section = "dead"
        return CheckSummary(
            name, section, tuple(check.identities), check.live, tuple(check.periods)
        )

    def check_facts(self, check: str) -> tuple[AuditEntry, ...]:
        """The check's own facts, in audit order: the configs that changed it, its
        removals and quarantines, and the decisions and deliveries of it that
        belong to no episode."""
        found = self._checks.get(check)
        return () if found is None else tuple(found.facts)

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

    def timeline(self, before: int | None, limit: int) -> list[AuditEntry]:
        """Up to `limit` timeline facts with a SOURCE_LSN below `before` (all with
        None), newest first."""
        return [placed.entry for placed in self._page(before, limit)]

    def timeline_positions(self, before: int | None, limit: int) -> list[tuple[int, int]]:
        """The same page as `timeline`, as (offset, index) in audit.log."""
        return [(placed.offset, placed.index) for placed in self._page(before, limit)]

    def _page(self, before: int | None, limit: int) -> list[_Placed]:
        # The cursor is a SOURCE_LSN, which every entry carries and a page can
        # hand on, not an offset, which the entries don't. It is exact: the
        # timeline holds facts only, and the audit at most one fact per LSN,
        # so no two timeline entries share one and a page never splits one.
        # Entries are in LSN order (the audit's), so the cut is a bisection.
        end = len(self._timeline)
        if before is not None:
            end = bisect_left(self._timeline, before, key=lambda placed: placed.lsn)
        return self._timeline[max(0, end - limit) : end][::-1] if limit > 0 else []
