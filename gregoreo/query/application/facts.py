"""Audit entries as JSON-ready rows: the one place a fact becomes what the
evidence, check, shard and timeline answers show (gregoreo/query/application/evidence.py).

The rules every row keeps:

- `kind`, `lsn`, `at`, `clock`, then `position` when the reader has one,
  then the kind's own fields. Every kind the audit holds has a row except
  those named in `NOT_FACT_ROWS`, and a new kind is a new row type here (or
  a name in that set), nothing else.
- **Times say their clock.** `at` is ms since the epoch, and `clock` says
  which: `"data"`, a sample's timestamp (checks decide in data time), or
  `"wall"`, the writer's clock when a fact was recorded (a config, a
  delivery, a quarantine, a drop). A drop's closing is stamped with the
  drop's wall time. `at` and `clock` are null for a fact that carries no
  time (a removal, whose config does; a compaction; a delivery round,
  whose deliveries each have one). Options were one key per clock
  (`data_at`, `wall_at`, most rows with one of them null) or a bare `at` (a
  reader would put a drop's wall time on a chart's data axis); `clock`
  beside `at` keeps one key for the time.
- **Numbers are JSON numbers**; NaN and the infinities are the strings
  "NaN", "+Inf" and "-Inf": `/status`'s own `number` (status_json.py).
- **Labels are objects** of name to value, `__name__` included.
- **One shape per key**: a key is always there, null when it has nothing,
  so a client never tests for a key; and a key has one type wherever the
  rows have it. In a row, `cause` is always a word of CAUSES (what decided
  a decision); a quarantine fact's failing sample, an object, is `failure`
  (`failure_object`). Problem rows (evidence.py, `shard`) are `/status`'s,
  whose `cause` is that sample.
"""

from gregoreo.facts.domain.audit import (
    AuditEntry,
    CheckQuarantinedEntry,
    CheckRemovedEntry,
    ConfigEntry,
    DecidingSample,
    DeliveredEntry,
    DeliveryFailingEntry,
    DeliveryRestoredEntry,
    DropCause,
    HAConfigEntry,
    HALeaderEntry,
    OperatorDropEntry,
    PhaseEntry,
    RetentionEntry,
    SegmentCompactedEntry,
    TransitionEntry,
    TTLDropEntry,
)
from gregoreo.facts.domain.checks.base import Cause
from gregoreo.facts.domain.delivery import Delivery
from gregoreo.facts.domain.events import QuarantineCause
from gregoreo.facts.domain.labels import Labels
from gregoreo.facts.domain.status_json import error_text, number
from gregoreo.query.domain.episodes import ClosedBy, Position

type JSON = dict[str, object]

CAUSES = ("sample", "config", "series_dropped", "removed")
"""What decided a decision, the one vocabulary of every `cause` the answers
show: a sample moved a series, a config announced where a new identity
stands, the group's last firing series was dropped, or the check (that
identity) was removed. A transition's `Cause` and an episode's `ClosedBy`
both map into it, here and only here (`cause_of`, `cause_of_closing`).

Options were the fold's own words in each place (a transition's cause
"series_dropped", the episode's `closed_by` "drop" for the same thing: two
names a reader must learn are one) or one closed set (this), which a new
cause joins on purpose, with its test."""

NOT_FACT_ROWS: frozenset[type] = frozenset({PhaseEntry})
"""The audit entry kinds that are no fact row: a series' lifecycle edges.

An edge is written for every change of a series' phase, so edges come at
sample rate and, as rows, would bury a check's own facts (its transitions,
quarantines, deliveries). The series-phase fold shows them as lanes, on the
read side, later. Options were a row per edge or a named exclusion; the
exclusion was chosen. A reader that walks entries skips these kinds."""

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


def labels_object(labels: Labels) -> dict[str, str]:
    return dict(labels.pairs)


def fact(entry: AuditEntry, position: Position | None = None, role: str | None = None) -> JSON:
    """An audit entry as a row: `kind`, `lsn`, `at`, `clock`, then `role` and
    `position` when given (an episode's facts have a role, see evidence.py;
    a reader of the file has positions), then the kind's own fields. Every
    kind the audit holds has a row except those in `NOT_FACT_ROWS`; a new
    kind is a new row type here (and its test), or a name in that set.
    """

    def _fields() -> tuple[int | None, str | None, JSON]:
        """(at, clock, the kind's own fields) of one entry."""
        match entry:
            case TransitionEntry():
                return (
                    entry.timestamp,
                    transition_clock(entry),
                    {
                        "identity": identity(entry.check, entry.version),
                        "from": entry.from_state.value,
                        "to": entry.to_state.value,
                        "cause": cause_of(entry),
                        "inputs": inputs(entry),
                        "drop": drop_object(entry.drop),
                    },
                )
            case CheckRemovedEntry():
                fields: JSON = {
                    "identity": identity(entry.check, entry.version),
                    "cause": cause_of(entry),
                }
                return None, None, fields
            case ConfigEntry(config=applied):
                return (
                    applied.at,
                    "wall",
                    {"sha": applied.sha, "identities": list(applied.identities)},
                )
            case OperatorDropEntry():
                series = [labels_object(labels) for labels in entry.labels]
                return entry.at, "wall", {"note": entry.note, "series": series}
            case TTLDropEntry():
                span: JSON = {
                    "count": entry.count,
                    "lowest": entry.lowest,
                    "highest": entry.highest,
                }
                return entry.at, "wall", span
            case RetentionEntry(forced=forced):
                return (
                    forced.at,
                    "wall",
                    {"start": forced.start, "end": forced.end, "reason": forced.reason},
                )
            case SegmentCompactedEntry(compacted=done):
                return (
                    None,
                    None,
                    {
                        "start": done.start,
                        "end": done.end,
                        "physical_hash": done.physical_hash.hex(),
                        "size": done.size,
                    },
                )
            case DeliveredEntry(delivered=round_):
                rows = [_delivered_row(delivery) for delivery in round_.deliveries]
                return None, None, {"up_to": round_.up_to, "deliveries": rows}
            case HALeaderEntry(change=change):
                return (
                    change.at,
                    "data",
                    {
                        "cluster": change.cluster,
                        "previous": change.previous,
                        "leader": change.leader,
                        "sample": _sample(entry.sample, change.at),
                    },
                )
            case HAConfigEntry(applied=applied):
                ha = applied.config
                policy = (
                    None
                    if ha is None
                    else {
                        "cluster_label": ha.cluster_label,
                        "replica_label": ha.replica_label,
                        "failover_timeout_ms": ha.failover_timeout_ms,
                    }
                )
                return applied.at, "wall", {"config": policy}
            case CheckQuarantinedEntry(fact=quarantined):
                # `failure`, not `/status`'s `cause`: in a fact row `cause` is the
                # decision vocabulary (CAUSES), and an object under the same key
                # would collide with it. Problem rows follow `/status` instead.
                return (
                    quarantined.at,
                    "wall",
                    {
                        "identity": quarantined.identity,
                        "failed_lsn": quarantined.failed_lsn,
                        "failure": failure_object(quarantined.cause),
                        "error": error_text(quarantined.error),
                    },
                )
            case DeliveryFailingEntry(fact=failing):
                group = None if failing.group is None else labels_object(failing.group)
                return (
                    failing.at,
                    "wall",
                    {
                        "notification": {
                            "identity": identity(failing.check, failing.version),
                            "group": group,
                            "lsn": failing.lsn,
                        },
                        "error": error_text(failing.error),
                    },
                )
            case DeliveryRestoredEntry():
                # A DeliveryRestored says when, and nothing else.
                return entry.fact.at, "wall", {}
            case PhaseEntry():
                # Refused, not shown: an edge is no fact row (NOT_FACT_ROWS).
                raise ValueError("a phase entry is no fact row")

    def _delivered_row(delivery: Delivery) -> JSON:
        """One Delivery inside a `delivered` fact (a check's or the timeline's)."""
        return {
            "decision_lsn": delivery.lsn,
            "identity": identity(delivery.check, delivery.version),
            "group": None if delivery.group is None else labels_object(delivery.group),
            "state": delivery.state.value,
            "recipient": delivery.recipient,
            "channel": delivery.channel,
            "target": delivery.target,
            "reference": delivery.reference,
            "at": delivery.at,
        }

    at, clock, fields = _fields()
    row: JSON = {"kind": _KINDS[type(entry)], "lsn": entry.lsn, "at": at, "clock": clock}
    if role is not None:
        row["role"] = role
    if position is not None:
        row["position"] = position_object(position)
    row.update(fields)
    return row


_KINDS: dict[type, str] = {
    TransitionEntry: "transition",
    CheckRemovedEntry: "check_removed",
    ConfigEntry: "config_applied",
    OperatorDropEntry: "operator_drop",
    TTLDropEntry: "ttl_drop",
    RetentionEntry: "retention_forced",
    SegmentCompactedEntry: "segment_compacted",
    DeliveredEntry: "delivered",
    HALeaderEntry: "ha_leader_changed",
    HAConfigEntry: "ha_config_applied",
    CheckQuarantinedEntry: "check_quarantined",
    DeliveryFailingEntry: "delivery_failing",
    DeliveryRestoredEntry: "delivery_restored",
}


def transition_clock(entry: TransitionEntry) -> str:
    # A sample's decision and a config's announcement are stamped in data
    # time (the sample's, the series' newest); a drop's closing with the
    # drop's own wall time (SeriesCheck.apply), since no sample decided it.
    return "wall" if entry.drop is not None else "data"


def inputs(entry: TransitionEntry) -> list[JSON]:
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


def _sample(sample: DecidingSample, timestamp: int) -> JSON:
    return {
        "labels": labels_object(sample.labels),
        "value": number(sample.value),
        "timestamp": timestamp,
    }


def failure_object(failing: QuarantineCause | None) -> JSON | None:
    """The sample a check failed on, as a quarantine's fact row says it (null when
    it failed on no sample): `failure`, never `cause`, which in a row is
    always a word of CAUSES."""
    if failing is None:
        return None
    return {
        "lsn": failing.lsn,
        "labels": labels_object(failing.labels),
        "timestamp": failing.timestamp,
        "value": number(failing.value),
    }


def drop_object(drop: DropCause | None) -> JSON | None:
    if drop is None:
        return None
    return {"reason": drop.reason.value, "note": drop.note, "series": labels_object(drop.series)}


def position_object(position: Position) -> JSON:
    return {"offset": position.offset, "index": position.index}
