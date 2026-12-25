"""Audit entries as JSON-ready rows: the one place a fact becomes what the
evidence, check, shard and timeline answers show (gregoreo/query/application/evidence.py).

The rules every row keeps:

- `kind`, `lsn`, `at`, `clock`, `role` on an episode's facts, `position`,
  then the kind's own fields. Every kind the audit holds has a row except
  those named in `NOT_FACT_ROWS`, and a new kind is a new row type here (or
  a name in that set), nothing else.
- **Times say their clock.** `at` is ms since the epoch, and `clock` says
  which: `"data"`, a sample's timestamp (checks decide in data time), or
  `"wall"`, the writer's clock when a fact was recorded (a config, a
  delivery, a quarantine, a drop). A drop's closing is stamped with the
  drop's wall time. `at` and `clock` are null for a fact that carries no
  time (a removal, whose config does; a compaction; a `Delivered`,
  whose deliveries each have one). Options were one key per clock
  (`data_at`, `wall_at`, most rows with one of them null) or a bare `at` (a
  reader would put a drop's wall time on a chart's data axis); `clock`
  beside `at` keeps one key for the time.
- **Numbers are JSON numbers**; NaN and the infinities are the strings
  "NaN", "+Inf" and "-Inf": `/status`'s own `number` (status_json.py).
- **Labels are objects** of name to value, `__name__` included.
- **One shape per key**: a key is always there, null when it has nothing,
  so a client never tests for a key; and a key has one type wherever the
  rows have it. In a row, `cause` is always a word of the cause vocabulary
  (`cause_of`: what decided a decision); a quarantine fact's failing
  sample, an object, is `failure` (`failure_object`). Problem rows
  (evidence.py, `shard`) are `/status`'s, whose `cause` is that sample.
"""

from typing import Literal, NotRequired, TypedDict, final

from gregoreo.facts.domain.audit import (
    AuditEntry,
    CheckDefinedEntry,
    CheckQuarantinedEntry,
    CheckRemovedEntry,
    ConfigEntry,
    DecidingSample,
    DeliveredEntry,
    DeliveryFailedEntry,
    DeliveryRestoredEntry,
    DropCause,
    OperatorDropEntry,
    PhaseEntry,
    RetentionEntry,
    ScrapersConfigEntry,
    ScrapingLeaderEntry,
    SegmentCompactedEntry,
    TransitionEntry,
    TTLDropEntry,
)
from gregoreo.facts.domain.checks.base import Cause
from gregoreo.facts.domain.delivery import Delivery, Receipt
from gregoreo.facts.domain.events import QuarantineCause
from gregoreo.facts.domain.labels import Labels
from gregoreo.facts.domain.status_json import error_text, number
from gregoreo.query.domain.episodes import ClosedBy, Position

type LabelsObject = dict[str, str]
"""Labels as a row shows them: name to value, `__name__` included."""

type Number = float | str
"""A value as a row shows it: a JSON number, or "NaN", "+Inf", "-Inf" (`number`)."""

NOBODY = Receipt("", "", "")
"""The receipt a delivery to nobody is shown with. Options were no row (the
notification would read as never sent), a row without these keys (a key that
is sometimes there) or a row with them empty (this)."""

type Clock = Literal["data", "wall"]
"""Which clock a row's `at` is in (the module docstring)."""

# The rows' types. Every answer `query` gives is a versioned contract (docs
# /adr/0036), so its shape is a type: a TypedDict per part, total, with exactly
# the keys the answer has, so a read of a key the row lacks, or a value of the
# wrong type, is a type error, not a KeyError on a page. Options were
# `dict[str, object]` (every read unchecked, a cast at each) or dataclasses (an
# answer is JSON on the wire and in tests; a dict is what both compare). A
# key that is a Python keyword (`from`) uses the functional form, as a base.


class PositionObject(TypedDict):
    """Where an entry is in audit.log: its write's offset, its index in it."""

    offset: int
    index: int


class InputSample(TypedDict):
    """A sample that decided (`inputs`), or a scraping leader change's sample."""

    labels: LabelsObject
    value: Number
    timestamp: int


class DropObject(TypedDict):
    """The drop that closed an alert (`drop_object`)."""

    reason: str
    note: str
    series: LabelsObject


class FailureObject(TypedDict):
    """The sample a check failed on (`failure_object`)."""

    lsn: int
    labels: LabelsObject
    timestamp: int
    value: Number


class DeliveredReceipt(TypedDict):
    """What one receiver was told, inside a `delivered` row. A delivery to nobody is one
    row too, its recipient, channel, target and reference empty (`NOBODY`)."""

    decision_lsn: int
    identity: str
    group: LabelsObject | None
    state: str
    recipient: str
    channel: str
    target: str
    reference: str
    at: int


class ScrapersConfigObject(TypedDict):
    """The scrapers' config, in a `scrapers_config_applied` row."""

    cluster_label: str
    replica_label: str
    failover_timeout_ms: int


class FailedNotification(TypedDict):
    """The notification a `delivery_failed` row names."""

    identity: str
    group: LabelsObject | None
    lsn: int


class Difference(TypedDict):
    """A definition key whose value a config changed (evidence.py, `_change`)."""

    key: str
    before: object
    after: object
    absent: Literal["before", "after"] | None


Change = TypedDict(
    "Change",
    {"from": str, "to": str | None, "difference": list[Difference] | None, "note": str | None},
)
"""What a config in an episode changed for it (evidence.py, `_change`)."""


class FactHead(TypedDict):
    """The keys every row has; `role` on an episode's facts only (evidence.py)."""

    lsn: int
    at: int | None
    clock: Clock | None
    role: NotRequired[str]
    position: PositionObject


_FromTo = TypedDict("_FromTo", {"from": str, "to": str})


# Every row type is final: `"change" in row` then tells an episode's
# config row (evidence.py, EpisodeConfigRow, the same kind with its change)
# from all of these, as only final TypedDicts narrow by a key. By kind it
# can't: mypy narrows `row["kind"] == "config_applied"` to the first type
# of that kind alone.
@final
class TransitionRow(FactHead, _FromTo):
    kind: Literal["transition"]
    identity: str
    cause: str
    inputs: list[InputSample]
    drop: DropObject | None


@final
class CheckRemovedRow(FactHead):
    kind: Literal["check_removed"]
    identity: str
    cause: str


@final
class ConfigAppliedRow(FactHead):
    kind: Literal["config_applied"]
    sha: str
    identities: list[str]


@final
class OperatorDropRow(FactHead):
    kind: Literal["operator_drop"]
    note: str
    series: list[LabelsObject]


@final
class TTLDropRow(FactHead):
    kind: Literal["ttl_drop"]
    count: int
    lowest: int
    highest: int


@final
class RetentionForcedRow(FactHead):
    kind: Literal["retention_forced"]
    start: int
    end: int
    reason: str


@final
class SegmentCompactedRow(FactHead):
    kind: Literal["segment_compacted"]
    start: int
    end: int
    physical_hash: str
    size: int


@final
class DeliveredRow(FactHead):
    kind: Literal["delivered"]
    deliveries: list[DeliveredReceipt]


@final
class ScrapingLeaderChangedRow(FactHead):
    kind: Literal["scraping_leader_changed"]
    cluster: str
    previous: str | None
    leader: str
    sample: InputSample


@final
class ScrapersConfigAppliedRow(FactHead):
    kind: Literal["scrapers_config_applied"]
    config: ScrapersConfigObject | None


@final
class CheckQuarantinedRow(FactHead):
    kind: Literal["check_quarantined"]
    identity: str
    failed_lsn: int
    failure: FailureObject | None
    error: str


@final
class DeliveryFailedRow(FactHead):
    kind: Literal["delivery_failed"]
    notification: FailedNotification
    error: str


@final
class DeliveryRestoredRow(FactHead):
    kind: Literal["delivery_restored"]


type FactRow = (
    TransitionRow
    | CheckRemovedRow
    | ConfigAppliedRow
    | OperatorDropRow
    | TTLDropRow
    | RetentionForcedRow
    | SegmentCompactedRow
    | DeliveredRow
    | ScrapingLeaderChangedRow
    | ScrapersConfigAppliedRow
    | CheckQuarantinedRow
    | DeliveryFailedRow
    | DeliveryRestoredRow
)
"""An audit entry as a row: one type per kind, told apart by `kind`."""

NOT_FACT_ROWS: frozenset[type] = frozenset({PhaseEntry, CheckDefinedEntry})
"""The audit entry kinds that are no fact row: a series' lifecycle edges and
checks' definitions.

An edge is written for every change of a series' phase, so edges come at
sample rate and, as rows, would bury a check's own facts (its transitions,
quarantines, deliveries). The series-phase fold shows them as lanes, on the
read side, later. Options were a row per edge or a named exclusion; the
exclusion was chosen.

A definition is shown where its check is, not as a row (docs/adr/0085): the
config that puts the check in force is the row that says something changed.

A reader that walks entries skips these kinds."""

# What decided a decision, the one vocabulary of every `cause` the answers
# show: "sample" (a sample moved a series), "config" (a config announced
# where a new identity stands), "series_dropped" (the group's last firing
# series was dropped) or "removed" (the check, that identity, was removed).
# A transition's `Cause` and an episode's `ClosedBy` both map into it, here
# and only here (`cause_of`, `cause_of_closing`). Options were the fold's
# own words in each place (a transition's cause "series_dropped", the
# episode's `closed_by` "drop" for the same thing: two names a reader must
# learn are one) or one closed set (this), which a new cause joins on
# purpose, with its test.
_TRANSITION_CAUSES: dict[Cause, str] = {
    Cause.SAMPLE: "sample",
    Cause.CONFIG: "config",
    Cause.SERIES_DROPPED: "series_dropped",
}
_CLOSINGS: dict[ClosedBy, str] = {
    "sample": "sample",
    "drop": "series_dropped",
    "removed": "removed",
}


def cause_of(entry: TransitionEntry | CheckRemovedEntry) -> str:
    """The cause of a decision: a transition's, or "removed" for a removal."""
    if isinstance(entry, CheckRemovedEntry):
        return "removed"
    return _TRANSITION_CAUSES[entry.cause]


def cause_of_closing(closed_by: ClosedBy) -> str:
    """What closed an episode, in the same vocabulary as a transition's cause."""
    return _CLOSINGS[closed_by]


def identity(check: str, version: str) -> str:
    """name@version: which definition decided (Check.identity)."""
    return f"{check}@{version}"


def labels_object(labels: Labels) -> LabelsObject:
    return dict(labels.pairs)


def fact(entry: AuditEntry, position: Position, role: str | None = None) -> FactRow:
    """An audit entry as a row: `kind`, `lsn`, `at`, `clock`, then `role` when
    given (an episode's facts have a role, see evidence.py) and `position`
    (every answer reads its rows with their place in the file), then the
    kind's own fields. Every
    kind the audit holds has a row except those in `NOT_FACT_ROWS`; a new
    kind is a new row type here (and its test), or a name in that set.
    """

    def _head(at: int | None, clock: Clock | None) -> FactHead:
        """`lsn`, `at`, `clock`, then `role` when given, and `position`."""
        if role is None:
            return {
                "lsn": entry.lsn,
                "at": at,
                "clock": clock,
                "position": position_object(position),
            }
        return {
            "lsn": entry.lsn,
            "at": at,
            "clock": clock,
            "role": role,
            "position": position_object(position),
        }

    def _delivered_rows(delivery: Delivery) -> list[DeliveredReceipt]:
        """One Delivery inside a `delivered` fact (a check's or the timeline's)."""
        name = delivery.name
        return [
            {
                "decision_lsn": name.lsn,
                "identity": name.identity,
                "group": None if name.group is None else labels_object(name.group),
                "state": delivery.state.value,
                "recipient": receipt.recipient,
                "channel": receipt.channel,
                "target": receipt.target,
                "reference": receipt.reference,
                "at": delivery.at,
            }
            for receipt in delivery.receipts or (NOBODY,)
        ]

    match entry:
        case TransitionEntry():
            return {
                "kind": "transition",
                **_head(entry.timestamp, transition_clock(entry)),
                "identity": identity(entry.check, entry.version),
                "from": entry.from_state.value,
                "to": entry.to_state.value,
                "cause": cause_of(entry),
                "inputs": inputs(entry),
                "drop": drop_object(entry.drop),
            }
        case CheckRemovedEntry():
            return {
                "kind": "check_removed",
                **_head(None, None),
                "identity": identity(entry.check, entry.version),
                "cause": cause_of(entry),
            }
        case ConfigEntry(config=applied):
            return {
                "kind": "config_applied",
                **_head(applied.at, "wall"),
                "sha": applied.sha,
                "identities": list(applied.identities),
            }
        case OperatorDropEntry():
            return {
                "kind": "operator_drop",
                **_head(entry.at, "wall"),
                "note": entry.note,
                "series": [labels_object(labels) for labels in entry.labels],
            }
        case TTLDropEntry():
            return {
                "kind": "ttl_drop",
                **_head(entry.at, "wall"),
                "count": entry.count,
                "lowest": entry.lowest,
                "highest": entry.highest,
            }
        case RetentionEntry(forced=forced):
            return {
                "kind": "retention_forced",
                **_head(forced.at, "wall"),
                "start": forced.start,
                "end": forced.end,
                "reason": forced.reason,
            }
        case SegmentCompactedEntry(compacted=done):
            return {
                "kind": "segment_compacted",
                **_head(None, None),
                "start": done.start,
                "end": done.end,
                "physical_hash": done.physical_hash.hex(),
                "size": done.size,
            }
        case DeliveredEntry(delivered=delivered):
            return {
                "kind": "delivered",
                **_head(None, None),
                "deliveries": [
                    row for delivery in delivered.deliveries for row in _delivered_rows(delivery)
                ],
            }
        case ScrapingLeaderEntry(change=change):
            return {
                "kind": "scraping_leader_changed",
                **_head(change.at, "data"),
                "cluster": change.cluster,
                "previous": change.previous,
                "leader": change.leader,
                "sample": _sample(entry.sample, change.at),
            }
        case ScrapersConfigEntry(applied=applied):
            scrapers = applied.config
            return {
                "kind": "scrapers_config_applied",
                **_head(applied.at, "wall"),
                "config": None
                if scrapers is None
                else {
                    "cluster_label": scrapers.cluster_label,
                    "replica_label": scrapers.replica_label,
                    "failover_timeout_ms": scrapers.failover_timeout_ms,
                },
            }
        case CheckQuarantinedEntry(fact=quarantined):
            # `failure`, not `/status`'s `cause`: in a fact row `cause` is the
            # decision vocabulary (`cause_of`), and an object under the same key
            # would collide with it. Problem rows follow `/status` instead.
            return {
                "kind": "check_quarantined",
                **_head(quarantined.at, "wall"),
                "identity": quarantined.identity,
                "failed_lsn": quarantined.failed_lsn,
                "failure": failure_object(quarantined.cause),
                "error": error_text(quarantined.error),
            }
        case DeliveryFailedEntry(fact=failing):
            return {
                "kind": "delivery_failed",
                **_head(failing.at, "wall"),
                "notification": {
                    "identity": identity(failing.check, failing.version),
                    "group": None if failing.group is None else labels_object(failing.group),
                    "lsn": failing.lsn,
                },
                "error": error_text(failing.error),
            }
        case DeliveryRestoredEntry():
            # A DeliveryRestored says when, and nothing else.
            return {"kind": "delivery_restored", **_head(entry.fact.at, "wall")}
        # Refused, not shown: neither is a fact row (NOT_FACT_ROWS).
        case CheckDefinedEntry():
            raise ValueError("a check's definition is no fact row")
        case PhaseEntry():  # pragma: no branch (every entry kind is a case)
            raise ValueError("a phase entry is no fact row")


def transition_clock(entry: TransitionEntry) -> Clock:
    # A sample's decision and a config's announcement are stamped in data
    # time (the sample's, the series' newest); a drop's closing with the
    # drop's own wall time (Check.apply), since no sample decided it.
    return "wall" if entry.drop is not None else "data"


def inputs(entry: TransitionEntry) -> list[InputSample]:
    """The samples that decided, each {labels, value, timestamp}.

    A list though today it holds one sample for a sample's decision and none
    otherwise (a config's announcement, a drop's closing): an aggregate
    operator decides from several series, and a debounce window from several
    samples, and their evidence will list them here without a new key or a
    second shape. Options were one `deciding_sample` (null or one: a
    contract every such operator would break) or the list (this). It never
    holds a sample that did not decide: no context, no neighbours.
    """
    return [] if entry.sample is None else [_sample(entry.sample, entry.timestamp)]


def _sample(sample: DecidingSample, timestamp: int) -> InputSample:
    return {
        "labels": labels_object(sample.labels),
        "value": number(sample.value),
        "timestamp": timestamp,
    }


def failure_object(failing: QuarantineCause | None) -> FailureObject | None:
    """The sample a check failed on, as a quarantine's fact row says it (null when
    it failed on no sample): `failure`, never `cause`, which in a row is
    always a word of the cause vocabulary (`cause_of`)."""
    if failing is None:
        return None
    return {
        "lsn": failing.lsn,
        "labels": labels_object(failing.labels),
        "timestamp": failing.timestamp,
        "value": number(failing.value),
    }


def drop_object(drop: DropCause | None) -> DropObject | None:
    if drop is None:
        return None
    return {"reason": drop.reason.value, "note": drop.note, "series": labels_object(drop.series)}


def position_object(position: Position) -> PositionObject:
    return {"offset": position.offset, "index": position.index}
