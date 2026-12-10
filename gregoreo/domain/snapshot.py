"""Everything the store needs to start from a point in the log instead of its beginning."""

from dataclasses import dataclass

from gregoreo.domain.checks.base import Notification
from gregoreo.domain.events import ConfigApplied
from gregoreo.domain.open_alerts import OpenAlertsState
from gregoreo.domain.series import SeriesId


@dataclass(frozen=True)
class Snapshot:
    """The derived state at `lsn`: replaying the log from there gives the rest.

    Plain values only, so it can be encoded without knowing what built it.
    Self-contained on purpose: pending notifications carry their labels
    (an AlertTransition does), because after retention the definitions they refer
    to may be gone from the log.

    `checks`: per identity (`name@version`), the bytes of SeriesCheck.snapshot.
    `pending`: decisions made but not yet delivered, in the order they were
    made. `delivered`: the highest LSN up to which every notification went out
    (-1 for none), as in Delivered.up_to. `last_timestamps`: the newest sample
    time per series, for the out-of-order guard. `config`: the last
    ConfigApplied, whose identities are the checks that were running.
    """

    lsn: int
    checks: dict[str, bytes]
    pending: tuple[Notification, ...]
    delivered: int
    open_alerts: OpenAlertsState
    last_timestamps: dict[SeriesId, int]
    config: ConfigApplied | None
