"""Which alerts are open: what was decided last per identity and group (docs/adr/0026, 0028)."""

from dataclasses import dataclass

from gregoreo.facts.domain.checks.base import Alert, AlertTransition
from gregoreo.facts.domain.delivery import Delivery
from gregoreo.facts.domain.labels import Labels


@dataclass(frozen=True, slots=True)
class _Decided:
    lsn: int
    state: Alert.State


@dataclass(frozen=True, slots=True)
class OpenAlertsState:
    """Everything OpenAlerts holds, as plain sorted values, for a snapshot.

    `decided`: (identity, group, lsn, state) per entry, OK markers included,
    sorted by (identity, group's pairs). `closed`: (identity, lsn) sorted.
    Whole state, not just the open alerts: the markers and closings are what
    keeps an old, late decision from reopening something (see OpenAlerts).
    """

    decided: tuple[tuple[str, Labels, int, Alert.State], ...]
    closed: tuple[tuple[str, int], ...]


class OpenAlerts:
    """The newest decided state per (identity, group); open is when it isn't OK.

    One entry per alert (docs/adr/0028): a group of `independent_by` values,
    the empty group for a check without it. Decided means a decision the
    store kept, delivered or still owed. Fed by the kept decisions of
    applied identities (live and replayed alike: a check added with
    subscribe is known to receivers only through what was delivered), by
    every Delivered, and by every check-level closing (`close`). The store
    asks it where a new identity starts from when it announces: for a check
    it never ran, nothing; for one subscribed at runtime, what that one told
    receivers; and which identities not configured are still open, to close.

    Newest by LSN, not by arrival: replay drains checks in bulk, so a
    delivery of an old decision can arrive after a newer decision of the
    same alert. OK entries are kept for the same reason, as markers an
    older decision can't overwrite; one entry per alert that ever decided.

    Except what a closing covers (docs/adr/0027): an entry at or below its
    identity's closing LSN reads as OK whatever it says, so `close` drops
    it and none is added. Options were keeping them (memory forever for
    every removed identity, and state that depends on history: a store
    restarted from a snapshot still holds the decisions of a check removed
    at that restart, one replaying the whole log never made them, so two
    stores that behave the same would snapshot different bytes) or this,
    which makes the state a function of what it answers.
    """

    def __init__(self) -> None:
        self._decided: dict[str, dict[Labels, _Decided]] = {}
        # identity -> LSN of its last check-level closing (CheckRemoved):
        # every decision up to it is closed, whichever arrives later.
        self._closed: dict[str, int] = {}

    def snapshot(self) -> OpenAlertsState:
        return OpenAlertsState(
            tuple(
                (identity, group, d.lsn, d.state)
                for identity, groups in sorted(self._decided.items())
                for group, d in sorted(groups.items(), key=lambda item: item[0].pairs)
            ),
            tuple(sorted(self._closed.items())),
        )

    def restore(self, state: OpenAlertsState) -> None:
        """Hold `state`; what was held before is dropped. Entries a closing covers
        are left out, as `close` leaves them out (see the class docstring)."""
        self._decided = {}
        self._closed = dict(state.closed)
        for identity, group, lsn, decided in state.decided:
            self._put(identity, group, _Decided(lsn, decided))

    def record(self, t: AlertTransition) -> None:
        self._put(f"{t.check}@{t.version}", t.group, _Decided(t.lsn, t.to_state))

    def delivered(self, d: Delivery) -> None:
        """What receivers were told about one alert (not a closing: see `close`)."""
        name = d.name
        if name.group is None:
            raise ValueError("a closing is recorded by close(), not delivered()")
        self._put(name.identity, name.group, _Decided(name.lsn, d.state))

    def close(self, identity: str, lsn: int) -> None:
        """The identity was closed at `lsn`: everything decided up to it is closed."""
        closed = self._closed[identity] = max(lsn, self._closed.get(identity, -1))
        groups = self._decided.get(identity, {})
        for group in [g for g, d in groups.items() if d.lsn <= closed]:
            del groups[group]
        if not groups:
            self._decided.pop(identity, None)

    def _put(self, identity: str, group: Labels, decided: _Decided) -> None:
        if decided.lsn <= self._closed.get(identity, -1):
            return  # closed already: it reads as OK, see the class docstring
        groups = self._decided.setdefault(identity, {})
        known = groups.get(group)
        # >=: the same LSN is the same decision (a decision and its delivery).
        if known is None or decided.lsn >= known.lsn:
            groups[group] = decided

    def state(self, identity: str, group: Labels) -> Alert.State:
        """The newest decided state; OK if nothing was ever decided."""
        known = self._decided.get(identity, {}).get(group)
        return Alert.State.OK if known is None else known.state

    def open_for(self, identity: str) -> list[tuple[Labels, Alert.State]]:
        """Alerts (groups) of `identity` whose newest decided state is not OK, by group."""
        return [
            (group, d.state)
            for group, d in sorted(
                self._decided.get(identity, {}).items(), key=lambda item: item[0].pairs
            )
            if d.state is not Alert.State.OK
        ]

    def open_count(self, identity: str) -> int:
        """How many alerts `open_for` lists. Unsorted: the store is asked at every
        frame of the ingest port, though a client is told only when the number changed."""
        # Walked each time, one step per alert the identity ever decided. Options were a
        # counter (kept in step by `_put`, `close` and `restore`) or this: only a
        # quarantined check is asked, which is rare.
        groups = self._decided.get(identity, {})
        return sum(d.state is not Alert.State.OK for d in groups.values())

    def open_identities(self) -> set[str]:
        """Identities with at least one alert open."""
        return {identity for identity in self._decided if self.open_for(identity)}
