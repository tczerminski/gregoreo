"""Tentative decisions: what a check will decide for a batch's samples,
known before the samples are durable, with the check left as it was.

A sample and the decisions it causes are written in one record, so the
decisions must be known before the write; the check itself may change
only in `apply`, after the record is durable (nothing in memory may
reflect an event a crash could take back). `RecordBatch` (registry.py) is
the precedent: it decides a batch's events on the side, sees its own
earlier samples, and can take back the last one the log refuses.

Options were a deep copy of the check per batch (simple, but it costs
every tracked series' state for a batch that touches a few, and the copy
is a second check that could drift from the first) or an overlay of only
what the batch touched (chosen): the states of the series it sampled, the
firing counts of their groups and the series it defined. Reads fall
through to the check; writes stay here; discarding the batch discards
them. Both paths decide through the check's one pure step
(`SeriesCheck._decide`), so a tentative decision is the applied one.
"""

from typing import TYPE_CHECKING, Any

from gregoreo.facts.domain.checks.decisions import Decision
from gregoreo.facts.domain.labels import Labels
from gregoreo.facts.domain.series import Sample, SeriesId

if TYPE_CHECKING:
    # Only for annotations: base.py builds a CheckBatch, so a runtime
    # import of base here would be a cycle.
    from gregoreo.facts.domain.checks.base import SeriesCheck
    from gregoreo.facts.domain.checks.check import SeriesState

# A key the overlay did not hold before a write, so undo deletes it.
_ABSENT = object()


class CheckBatch[S: SeriesState.Variant]:
    """A check's decisions for one batch, on an overlay of what it touched.

    A unit is one `decide`, with the `define` right before it when its
    series is new, as the store records them. `undo` takes back the last
    unit, for a sample the log then refuses; once, as RecordBatch.undo.
    """

    def __init__(self, check: SeriesCheck[S]) -> None:
        self._check = check
        self._states: dict[SeriesId, S] = {}
        self._firing: dict[Labels, int] = {}
        self._groups: dict[SeriesId, Labels] = {}  # series defined in this batch
        # The writes of the unit being built and of the last one decided:
        # (overlay, key, the value before, or _ABSENT), in order.
        # The overlays hold three kinds of values (states, counts, groups):
        # one undo log for all three, so their keys and values are Any here.
        self._open: list[tuple[dict[Any, Any], object, object]] = []
        self._last: list[tuple[dict[Any, Any], object, object]] | None = None

    def define(self, series_id: SeriesId, labels: Labels) -> None:
        """A series defined earlier in this batch; tracked if the check observes it."""
        if self._check.observes(labels):
            self._put(self._groups, series_id, self._check.group(labels))

    def decide(self, series_id: SeriesId, sample: Sample) -> list[Decision]:
        """What `apply` will decide for this sample, given the batch's earlier ones."""
        check = self._check
        group = self._groups.get(series_id, check._groups.get(series_id))
        if group is not None:
            if series_id in self._states:
                before = self._states[series_id]
            elif series_id in check._states:
                before = check._states[series_id]
            else:
                before = check.initial()  # defined in this batch
            firing = self._firing.get(group, check._firing.get(group, 0))
            after, firing, decisions = check._decide(series_id, group, before, firing, sample)
            self._put(self._states, series_id, after)
            self._put(self._firing, group, firing)
        else:
            decisions = []  # a series the check does not track
        self._last, self._open = self._open, []
        return decisions

    def undo(self) -> None:
        """Take back the last unit: its sample's state and firing count, and its definition."""
        if self._last is None:
            raise RuntimeError("nothing to undo")
        for overlay, key, value in reversed(self._last):
            if value is _ABSENT:
                del overlay[key]
            else:
                overlay[key] = value
        self._last = None

    def _put(self, overlay: dict[Any, Any], key: object, value: object) -> None:
        self._open.append((overlay, key, overlay.get(key, _ABSENT)))
        overlay[key] = value
