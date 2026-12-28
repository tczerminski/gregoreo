"""Which alerts are open: what was decided last per identity and group (docs/adr/0026, 0028)."""

from collections.abc import Callable
from dataclasses import dataclass

from gregoreo.facts.domain.checks.base import Alert, AlertTransition
from gregoreo.facts.domain.checks.definition import CheckDefined
from gregoreo.facts.domain.delivery import Delivery
from gregoreo.facts.domain.events import Recorded
from gregoreo.facts.domain.labels import Labels


@dataclass(frozen=True, slots=True)
class _Decided:
    lsn: int
    state: Alert.State


@dataclass(frozen=True, slots=True)
class OpenAlertsState:
    """Everything OpenAlerts holds, as plain sorted values, for a snapshot.

    `decided`: (identity, group, lsn, state) per entry, OK markers included,
    sorted by (identity, group's pairs). Whole state, not just the open
    alerts: the markers are what keeps an old, late decision from reopening
    something (see OpenAlerts). Each is of a definition in force, and not
    from before it; the snapshot's codec refuses any other.
    """

    decided: tuple[tuple[str, Labels, int, Alert.State], ...]


class OpenAlerts:
    """The newest decided state per (identity, group); open is when it isn't OK.

    One entry per alert (docs/adr/0028): a group of `independent_by` values,
    the empty group for a check without it. Decided means a decision the
    store kept, delivered or still owed. Fed by the kept decisions (live and
    replayed alike) and by every Delivered.

    Newest by LSN, not by arrival: replay drains checks in bulk, so a
    delivery of an old decision can arrive after a newer decision of the
    same alert. OK entries are kept for the same reason, as markers an
    older decision can't overwrite; one entry per alert decided since its
    check's definition.

    An alert is open only under a definition in force (docs/adr/0027): what
    is decided or delivered counts if its identity is in force, by
    `in_force`, and its LSN is not below that definition's. Anything else is
    of a life that is over and changes nothing, and `close` drops what was
    held of one. So the state is a function of the definitions in force and
    of what was decided since each. Options were keeping the LSN of each
    identity's closing (some 30 bytes for every one that ever ended, in
    memory and in each snapshot, for good), the LSN of each definition here
    (a second copy, to be kept in step) or asking who holds it (this). The
    cost: a lookup per decision and delivery.
    """

    def __init__(self, in_force: Callable[[str], Recorded[CheckDefined] | None]) -> None:
        """`in_force`: the definition of the check of this name; None if it has none."""
        self._in_force = in_force
        self._decided: dict[str, dict[Labels, _Decided]] = {}

    def snapshot(self) -> OpenAlertsState:
        return OpenAlertsState(
            tuple(
                (identity, group, d.lsn, d.state)
                for identity, groups in sorted(self._decided.items())
                for group, d in sorted(groups.items(), key=lambda item: item[0].pairs)
            )
        )

    def restore(self, state: OpenAlertsState) -> None:
        """Hold `state`; what was held before is dropped."""
        self._decided = {}
        for identity, group, lsn, decided in state.decided:
            self._decided.setdefault(identity, {})[group] = _Decided(lsn, decided)

    def record(self, t: AlertTransition) -> None:
        self._put(t.check, t.version, t.group, _Decided(t.lsn, t.to_state))

    def delivered(self, d: Delivery) -> None:
        """What receivers were told about one alert. A check's closing names no group and
        changes nothing here: the fact that ended the check did (see `close`)."""
        name = d.name
        if name.group is not None:
            self._put(name.check, name.version, name.group, _Decided(name.lsn, d.state))

    def close(self, identity: str) -> None:
        """The identity's definition ended, and every alert of it with it."""
        self._decided.pop(identity, None)

    def _put(self, check: str, version: str, group: Labels, decided: _Decided) -> None:
        held = self._in_force(check)
        if held is None or held.event.version != version or decided.lsn < held.lsn:
            return  # of a life that is over, see the class docstring
        groups = self._decided.setdefault(held.event.identity, {})
        known = groups.get(group)
        # >=: the same LSN is the same decision (a decision and its delivery).
        if known is None or decided.lsn >= known.lsn:
            groups[group] = decided

    def open_count(self, identity: str) -> int:
        """How many alerts of `identity` have a newest decided state that is not OK. The
        store is asked at every frame of the ingest port, though a client is told only when
        the number changed."""
        # Walked each time, one step per alert decided since the definition. Options were a
        # counter (kept in step by `_put`, `close` and `restore`) or this: only a
        # quarantined check is asked, which is rare.
        groups = self._decided.get(identity, {})
        return sum(d.state is not Alert.State.OK for d in groups.values())
