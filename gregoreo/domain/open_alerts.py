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


class OpenAlerts:
    """The newest decided state per (identity, series); open is when it isn't OK.

    Decided means a transition the store kept, delivered or still pending:
    receivers will hear of a pending one, so it needs closing as much as a
    delivered one. Fed by every transition the store keeps and, on replay,
    by every Delivered: a removed check's own decisions can't be rebuilt
    (the check is gone), so what receivers were told is all that is known
    of it.

    Newest by LSN, not by arrival: replay drains checks in bulk, so a
    delivery of an old transition can arrive after a newer transition of
    the same series. OK entries are kept for the same reason, as markers
    an older decision can't overwrite; one entry per (identity, series)
    that ever decided, the order of memory of the checks' own state.
    """

    def __init__(self) -> None:
        self._decided: dict[str, dict[SeriesId, _Decided]] = {}

    def record(self, t: Transition) -> None:
        self._put(f"{t.check}@{t.version}", t.series_id, _Decided(t.lsn, t.labels, t.to_state))

    def delivered(self, d: Delivery, labels: Labels) -> None:
        """What receivers were told; `labels` of the series, which a Delivery doesn't carry."""
        self._put(f"{d.check}@{d.version}", d.series_id, _Decided(d.lsn, labels, d.state))

    def _put(self, identity: str, series_id: SeriesId, decided: _Decided) -> None:
        series = self._decided.setdefault(identity, {})
        known = series.get(series_id)
        # >=: the same LSN is the same decision (a transition and its delivery).
        if known is None or decided.lsn >= known.lsn:
            series[series_id] = decided

    def state(self, identity: str, series_id: SeriesId) -> CheckState:
        """The newest decided state; OK if nothing was ever decided."""
        known = self._decided.get(identity, {}).get(series_id)
        return CheckState.OK if known is None else known.state

    def open_for(self, identity: str) -> list[tuple[SeriesId, Labels, CheckState]]:
        """Series of `identity` whose newest decided state is not OK, in series order."""
        return [
            (series_id, d.labels, d.state)
            for series_id, d in sorted(self._decided.get(identity, {}).items())
            if d.state is not CheckState.OK
        ]
