"""Everything the store needs to start from a point in the log instead of its beginning."""

from dataclasses import dataclass, field

from gregoreo.facts.domain.checks.base import Notification
from gregoreo.facts.domain.checks.definition import CheckDefined
from gregoreo.facts.domain.events import CheckQuarantined, DeliveryFailed, Recorded
from gregoreo.facts.domain.open_alerts import OpenAlertsState
from gregoreo.facts.domain.scraping import ScrapersConfig
from gregoreo.facts.domain.series import Sample, SeriesId


@dataclass(frozen=True)
class ManifestEntry:
    """A closed segment as the snapshot names it, so a start can check its
    file without reading it (docs/adr/0042, "The manifest: a snapshot
    section").

    `start`/`end`: its LSNs, END exclusive. `chain_hash`: the segment's own
    chain hash (docs/adr/0027), the same in either form. `compacted`: in
    which form it lives, a `.seg` (False) or the `.col` it became
    (docs/adr/0040). `physical_hash`: the `.col` file's physical hash, as
    SegmentCompacted records it; a `.seg` has none, its chain hash covers
    its bytes. `newest_timestamp`: its newest sample's time, which TTL
    retention deletes it by (None: no sample in it). `size`: the file's
    bytes on its medium, so a start sees a file cut or replaced without
    reading it.

    Validated here, not only in the codec: an entry that names no segment
    (an empty range, a hash of the wrong length, a form and a physical hash
    that disagree) must never reach the manifest a roll writes, whoever
    built it. What depends on the medium (a `.seg`'s size is END - START,
    segments.base_of) is the codec's check, because the domain does not
    know how a medium stores a segment.
    """

    start: int
    end: int
    chain_hash: bytes
    compacted: bool
    physical_hash: bytes | None
    newest_timestamp: int | None
    size: int

    def __post_init__(self) -> None:
        if not 0 <= self.start < self.end:
            raise ValueError(f"segment start {self.start} not in [0, end {self.end})")
        if len(self.chain_hash) != 32:
            raise ValueError(f"chain hash of {len(self.chain_hash)} bytes, not 32")
        if self.compacted != (self.physical_hash is not None) or (
            self.physical_hash is not None and len(self.physical_hash) != 32
        ):
            raise ValueError("a .col has a 32-byte physical hash and a .seg has none")
        if self.size <= 0:
            raise ValueError(f"segment size {self.size}, not positive")


@dataclass(frozen=True)
class Snapshot:
    """The derived state at `lsn`: replaying the log from there gives the rest.

    Plain values only, so it can be encoded without knowing what built it.
    Self-contained on purpose: the notifications owed carry their labels
    (an AlertTransition does), because after retention the definitions they refer
    to may be gone from the log.

    `checks`: per identity (`name@version`), the bytes of Check.snapshot.
    `owed`: the notifications decided before `lsn` and neither delivered nor
    superseded, whole, in the order they are sent in (NotificationName.order).
    What it lacks of that time is settled, so no other word on delivery is
    needed (docs/adr/0082). `last_timestamps`: the newest sample time per
    series, for the out-of-order guard.
    `scrapers_config`: the scrapers' config in force (None: there is none), and
    `scraping_leaders`: each scraping cluster's (leader, last_seen),
    ScrapingLeaders.table() (docs/adr/0034).
    Both survive retention only here: the changes and samples they came
    from age out with their segments.

    The two have defaults, no scrapers' config and no leaders, which is also what
    a log that never had a scrapers' config holds; the store fills them from its ScrapingLeaders.

    `problems`: the open problems, each as the fact that opened it, recorded
    (Problems.state): a CheckQuarantined or a DeliveryFailed, below `lsn`.
    Past retention only the snapshot says a problem is open: a restart
    must not quarantine again what it no longer knows was quarantined, nor
    write a second DeliveryFailed (problems as facts, "Where the open
    problems live"). Its default, none, is what a store without problems holds.

    `newest_samples`: per series, its newest sample still held and the LSN
    it was written at (docs/adr/0042, "Each series' newest
    sample in the snapshot"). Why: a start that replays only the hot tail must still answer
    `latest` for a series whose newest sample lies in an older segment, as
    live does, without reading that segment. Invariants (the codec refuses
    anything else): each series is in `last_timestamps`, its sample is at
    that series' time there (the registry's newest held sample always is),
    and its LSN is below `lsn`. A series whose samples all left with their
    segments has no entry here but keeps its time in `last_timestamps`, for
    the out-of-order guard. Values are kept as written, NaN payloads
    included, so compare them by their bits: NaN != NaN.

    `manifest`: the closed segments retained at `lsn`, oldest first, each
    as a ManifestEntry (range, chain hash, form, physical hash of a `.col`,
    newest sample time, size on its medium); docs/adr/0042, "The manifest:
    a snapshot section" and "Every deletion is a fact before its file goes".
    Why: a start checks every segment older than the hot
    tail for presence, form and size against it instead of reading it, and
    TTL retention picks what to delete by its newest sample times.
    Invariants: contiguous (one entry's `end` is the next's `start`, as
    retention only ever deletes the oldest), and the last ends at or below
    `lsn` (a roll's snapshot names the segment just closed, ending at `lsn`).

    Both default to empty, what a store with no held sample and no closed
    segment holds; the store fills them at each roll.

    `definitions`: the definitions in force, by check name, each recorded below `lsn`, with
    what it replaced (docs/adr/0085, docs/adr/0086, docs/adr/0087). Past retention only the
    snapshot says what a check in force was, and that it is. An identity with a section in
    `checks` must be here: nothing in the log contradicts the oldest snapshot retained, and
    alerts of a check that nothing defines would never be closed. A definition may have no
    section: its check is quarantined.

    `newest_end`: the LSN of the last fact that ended an entity, today a CheckRemoved; 0 if
    none ever did (docs/adr/0087). Here because an entity that ended is in no other section,
    and retention deletes the fact.
    """

    lsn: int
    checks: dict[str, bytes]
    owed: tuple[Notification, ...]
    open_alerts: OpenAlertsState
    last_timestamps: dict[SeriesId, int]
    scrapers_config: ScrapersConfig | None = None
    scraping_leaders: dict[str, tuple[str, int]] = field(default_factory=dict)
    problems: tuple[Recorded[CheckQuarantined] | Recorded[DeliveryFailed], ...] = ()
    newest_samples: dict[SeriesId, tuple[Sample, int]] = field(default_factory=dict)
    manifest: tuple[ManifestEntry, ...] = ()
    definitions: dict[str, Recorded[CheckDefined]] = field(default_factory=dict)
    newest_end: int = 0
