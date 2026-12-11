"""Everything the store needs to start from a point in the log instead of its beginning."""

from dataclasses import dataclass, field

from gregoreo.domain.checks.base import Notification
from gregoreo.domain.events import CheckQuarantined, ConfigApplied, DeliveryFailing, Recorded
from gregoreo.domain.ha import HaConfig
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
    `ha_config`: the HA policy in force (None: off), and `ha_leaders`: each
    HA cluster's (leader, last_seen), HaLeaders.table() (docs/adr/0034).
    Both survive retention only here: the changes and samples they came
    from age out with their segments.

    The HA fields have defaults, HA off and no leaders, which is also what a
    log that never had HA holds; the store fills them from its HaLeaders.

    `problems`: the open problems, each as the fact that opened it, recorded
    (Problems.state): a CheckQuarantined or a DeliveryFailing, below `lsn`.
    Past retention only the snapshot says a problem is open: a restart
    must not quarantine again what it no longer knows was quarantined, nor
    write a second DeliveryFailing (problems as facts, "Where the open
    problems live"). Its default, none, is what a store without problems holds.
    """

    lsn: int
    checks: dict[str, bytes]
    pending: tuple[Notification, ...]
    delivered: int
    open_alerts: OpenAlertsState
    last_timestamps: dict[SeriesId, int]
    config: ConfigApplied | None
    ha_config: HaConfig | None = None
    ha_leaders: dict[str, tuple[str, int]] = field(default_factory=dict)
    problems: tuple[Recorded[CheckQuarantined] | Recorded[DeliveryFailing], ...] = ()
