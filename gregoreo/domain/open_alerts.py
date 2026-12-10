"""Which alerts are open: what was decided last per identity and series (docs/adr/0026)."""

from dataclasses import dataclass

from gregoreo.domain.checks.base import CheckState, Transition
from gregoreo.domain.delivery import Delivery
from gregoreo.domain.labels import Labels
from gregoreo.domain.series import SeriesId


@dataclass(frozen=True, slots=True)
class _Decided:
    lsn: int
    labels: Labels
    state: CheckState


@dataclass(frozen=True, slots=True)
class OpenAlertsState:
    """Everything OpenAlerts holds, as plain sorted values, for a snapshot.

    `decided`: (identity, series, lsn, labels, state) per entry, OK markers
    included, sorted by (identity, series). `closed`: (identity, lsn) sorted.
    Whole state, not just the open alerts: the markers and closings are what
    keeps an old, late decision from reopening something (see OpenAlerts).
    """

    decided: tuple[tuple[str, SeriesId, int, Labels, CheckState], ...]
    closed: tuple[tuple[str, int], ...]


class OpenAlerts:
    """The newest decided state per (identity, series); open is when it isn't OK.

    Decided means a transition the store kept, delivered or still pending.
    Fed by every transition the store keeps, by every Delivered, and by
    every check-level closing (`close`). The store asks it where a new
    identity starts from when it announces: for a check it never ran,
    nothing; for one subscribed at runtime, what that one told receivers.

    Newest by LSN, not by arrival: replay drains checks in bulk, so a
    delivery of an old transition can arrive after a newer transition of
    the same series. OK entries are kept for the same reason, as markers
    an older decision can't overwrite; one entry per (identity, series)
    that ever decided, the order of memory of the checks' own state.
    """

    def __init__(self) -> None:
        self._decided: dict[str, dict[SeriesId, _Decided]] = {}
        # identity -> LSN of its last check-level closing (CheckRemoved):
        # every decision up to it is closed, whichever arrives later.
        self._closed: dict[str, int] = {}

    def snapshot(self) -> OpenAlertsState:
        return OpenAlertsState(
            tuple(
                (identity, series_id, d.lsn, d.labels, d.state)
                for identity, series in sorted(self._decided.items())
                for series_id, d in sorted(series.items())
            ),
            tuple(sorted(self._closed.items())),
        )

    def restore(self, state: OpenAlertsState) -> None:
        """Hold exactly `state`; what was held before is dropped."""
        self._decided = {}
        for identity, series_id, lsn, labels, decided in state.decided:
            self._decided.setdefault(identity, {})[series_id] = _Decided(lsn, labels, decided)
        self._closed = dict(state.closed)

    def record(self, t: Transition) -> None:
        self._put(f"{t.check}@{t.version}", t.series_id, _Decided(t.lsn, t.labels, t.to_state))

    def delivered(self, d: Delivery, labels: Labels) -> None:
        """What receivers were told; `labels` of the series, which a Delivery doesn't carry."""
        self._put(f"{d.check}@{d.version}", d.series_id, _Decided(d.lsn, labels, d.state))

    def close(self, identity: str, lsn: int) -> None:
        """The identity was removed at `lsn`: everything decided up to it is closed."""
        self._closed[identity] = max(lsn, self._closed.get(identity, -1))

    def _put(self, identity: str, series_id: SeriesId, decided: _Decided) -> None:
        series = self._decided.setdefault(identity, {})
        known = series.get(series_id)
        # >=: the same LSN is the same decision (a transition and its delivery).
        if known is None or decided.lsn >= known.lsn:
            series[series_id] = decided

    def state(self, identity: str, series_id: SeriesId) -> CheckState:
        """The newest decided state; OK if nothing was ever decided."""
        known = self._decided.get(identity, {}).get(series_id)
        return CheckState.OK if known is None else self._state(identity, known)

    def _state(self, identity: str, decided: _Decided) -> CheckState:
        if decided.lsn <= self._closed.get(identity, -1):
            return CheckState.OK
        return decided.state

    def open_for(self, identity: str) -> list[tuple[SeriesId, Labels, CheckState]]:
        """Series of `identity` whose newest decided state is not OK, in series order."""
        return [
            (series_id, d.labels, self._state(identity, d))
            for series_id, d in sorted(self._decided.get(identity, {}).items())
            if self._state(identity, d) is not CheckState.OK
        ]
