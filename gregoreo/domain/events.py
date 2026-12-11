from dataclasses import dataclass
from enum import Enum
from typing import TYPE_CHECKING

from gregoreo.domain.labels import Labels
from gregoreo.domain.series import Sample, SeriesId

if TYPE_CHECKING:
    # Only for the alias: Delivered refers to check states, and checks
    # import this module. A `type` alias is evaluated lazily, so this is enough.
    from gregoreo.domain.delivery import Delivered

    # Only for HaConfigApplied's annotation, which Python 3.14 evaluates
    # lazily too: domain/ha.py imports the HA events from here.
    from gregoreo.domain.ha import HaConfig


@dataclass(frozen=True, slots=True)
class SeriesDefined:
    series_id: SeriesId
    labels: Labels


@dataclass(frozen=True, slots=True)
class SampleAppended:
    series_id: SeriesId
    sample: Sample


@dataclass(frozen=True, slots=True)
class ConfigApplied:
    """The checks the store runs from now on: these identities.

    docs/adr/0026. `identities` are `name@version` (Check.identity), sorted
    and unique, so the same set is always the same event. `sha` is the
    commit of the config repo it came from, "" when none is known (checks
    built in code). `at` is wall clock, ms, like Delivery.at: a fact about
    when, not something a replay decides again.

    Its LSN is where the change happened: identities that went have their
    open alerts closed there, identities that came announce there. Written
    when the set changes, and also with the same set when an identity not
    in it still has an alert open (a check added with subscribe, whose
    FIRING went out): that one is closed there too (docs/adr/0028).
    """

    sha: str
    identities: tuple[str, ...]
    at: int

    def __post_init__(self) -> None:
        # Sorted and unique, checked rather than normalized: a caller passing
        # anything else has a bug, and a decoder getting anything else is
        # reading bytes we didn't write.
        if list(self.identities) != sorted(set(self.identities)):
            raise ValueError("identities must be sorted and unique")


@dataclass(frozen=True, slots=True)
class RetentionForced:
    """The segment of LSNs [start, end) was deleted before its TTL had passed.

    docs/adr/0029. Written when a tenant's disk limit (`max_disk_bytes`)
    forces retention to delete the oldest segment; `reason` says which
    limit ("max_disk_bytes"). `at` is wall clock, ms, like ConfigApplied.at.

    Written before the segment is deleted, and a recovery that finds one
    naming segments still there deletes them: the record is then always
    true of the log. Options were the other order (a crash in between
    deletes data with no trace of why) or this (a crash in between leaves
    an intent the next start completes, as a WAL does with anything else).
    """

    start: int
    end: int
    reason: str
    at: int

    def __post_init__(self) -> None:
        # A range of a deleted segment: never empty, never below the log's start.
        if not 0 <= self.start < self.end:
            raise ValueError(f"not a range of LSNs: [{self.start}, {self.end})")


class DropReason(Enum):
    """Why series were dropped. Record codes are a table in infrastructure/event_log.py,
    as with check states: renaming a member must not change what a stored record means."""

    TTL = "ttl"
    OPERATOR = "operator"


@dataclass(frozen=True, slots=True)
class SeriesDropped:
    """These whole series were forgotten, at wall clock `at` (ms).

    Written when a series' TTL passes (`ttl`) or an operator drops it
    (`operator`, with a `note`: who and why, free text). `series_ids` are
    sorted and unique, so one drop of a set is always the same event, and
    never empty: a drop of nothing is not written. `at` is wall clock like
    ConfigApplied.at: a fact about when, not something a replay decides again.

    Its LSN is where the series stop existing for registry and checks: a
    FIRING alert whose last firing series is dropped is closed there. Why a
    record of its own and not a tombstone sample: a sample belongs to one
    series and the guard against out-of-order samples reads it, a drop of
    thousands of series would be thousands of entries, and it has a reason
    and a note a sample has no place for.

    A TTL drop has no note: the reason says everything, and a decoder can
    refuse the one thing the encoder never writes.
    """

    series_ids: tuple[SeriesId, ...]
    reason: DropReason
    note: str
    at: int

    def __post_init__(self) -> None:
        if not self.series_ids:
            raise ValueError("a drop names at least one series")
        # Checked rather than normalized, as ConfigApplied.identities is.
        if list(self.series_ids) != sorted(set(self.series_ids)):
            raise ValueError("series_ids must be sorted and unique")
        if self.reason is DropReason.TTL and self.note:
            raise ValueError("a TTL drop has no note")


@dataclass(frozen=True, slots=True)
class HaLeaderChanged:
    """From the sample at `at` on, `leader` is the replica of HA cluster `cluster`
    whose samples are accepted (docs/adr/0034).

    `previous` is the leader it replaces, None for a cluster's first.
    `at` is that sample's timestamp, not a wall clock: the policy decides
    from samples only, so replay decides the same.

    An event inside the EVENTS record of the sample it lets in, not a record
    of its own: the change and that sample are durable together or not at
    all. Options were a record of its own (a crash between the two leaves a
    leader whose first sample never was, or a sample from a replica that
    was never leader) or this.
    """

    cluster: str
    previous: str | None
    leader: str
    at: int

    def __post_init__(self) -> None:
        # Checked, as ConfigApplied's identities are: the policy never
        # writes one, so a decoder getting one reads bytes we didn't write.
        if self.previous == self.leader:
            raise ValueError("the previous leader is the new one: not a change")


@dataclass(frozen=True, slots=True)
class HaConfigApplied:
    """The HA policy the store runs from now on: label names and failover timeout,
    or None for HA off (docs/adr/0034).

    A fact in the log, like ConfigApplied (docs/adr/0026), because it decides
    what gets written: which label is stripped, whose samples are dropped.
    Replay must decide with the one in force then, not today's tenant.json.
    `at` is wall clock, ms, like ConfigApplied.at: when it was applied, not
    something a replay decides again.
    """

    config: HaConfig | None
    at: int


# Delivered joined the domain events with docs/adr/0017: who was told, how,
# where and when is part of an all-in-one alerting box, not bookkeeping.
# ConfigApplied with docs/adr/0026: which checks ran when is what an audit
# of a decision needs next to the data. RetentionForced with docs/adr/0029:
# data deleted before its time is a fact a user must be able to find.
# SeriesDropped with docs/adr/0030: forgetting a series is a fact the log
# must replay, not a side effect of a file somewhere. HaLeaderChanged and
# HaConfigApplied with docs/adr/0034: who leads a cluster, and by which
# rule, decides which samples exist.
type DomainEvent = (
    SeriesDefined
    | SampleAppended
    | Delivered
    | ConfigApplied
    | RetentionForced
    | SeriesDropped
    | HaLeaderChanged
    | HaConfigApplied
)


@dataclass(frozen=True, slots=True)
class Recorded[E = DomainEvent]:
    """An event as it sits in the log.

    The LSN is the event's position in the single source of truth: it lets a
    consumer say exactly which data a decision was based on.
    """

    lsn: int
    # Generic with a default, so a projection says just `Recorded`, and code
    # that knows the event's type (a Delivered just written) can say so.
    event: E
