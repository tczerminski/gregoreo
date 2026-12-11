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


# How many characters of an exception's message a fact keeps. Cut, not whole:
# a check can raise with a message of any size (a repr of a huge dict), and a
# fact must fit a record. Options were bytes (a cut could split a UTF-8
# character, so the decoder would have to cope with half of one) or
# characters (this). 512 characters is at most 2 KiB of UTF-8, far below a
# record, and enough for any message a person reads.
MAX_ERROR_MESSAGE = 512


@dataclass(frozen=True, slots=True)
class ErrorValue:
    """An error as a value in a fact: its type's name and its message.

    Never the exception object: a fact is written to the log and read back
    by another process, so it holds what can be stored and compared, not
    a traceback and its frames.
    """

    type: str
    message: str

    def __post_init__(self) -> None:
        # Checked, not cut again: `of` cuts, so a longer one is a caller's
        # bug or bytes the encoder never wrote (decoders refuse those).
        # Options were cutting here too (a decoder would then accept bytes
        # we never write, and silently change them) or this.
        if len(self.message) > MAX_ERROR_MESSAGE:
            raise ValueError(f"error message longer than {MAX_ERROR_MESSAGE} characters")

    @classmethod
    def of(cls, error: BaseException) -> ErrorValue:
        return cls(type(error).__name__, str(error)[:MAX_ERROR_MESSAGE])


@dataclass(frozen=True, slots=True)
class QuarantineCause:
    """The sample a check was applying when it raised: its series' labels, time and
    value, and its LSN, the failed one.

    In the fact, not looked up by LSN: retention may have deleted the record
    at that LSN, and the audit must build the same entry from the fact alone
    live and on catch-up (docs/adr/0031). `value` may be NaN, kept bit for bit.
    """

    labels: Labels
    timestamp: int
    value: float
    lsn: int


@dataclass(frozen=True, slots=True)
class CheckQuarantined:
    """Check `identity` (name@version) raised applying the event at `failed_lsn`,
    and is quarantined from there on.

    `cause` is the sample being applied, None when the event was not a
    sample (a definition, a drop, a config). `at` is wall clock, ms, like
    ConfigApplied.at: evidence of when, nothing decides by it. A record of
    its own, synced: the quarantine is a fact a restart must find, not
    decide again, because a check that raised live (an environmental cause)
    may not raise on replay.
    """

    identity: str
    failed_lsn: int
    cause: QuarantineCause | None
    error: ErrorValue
    at: int


@dataclass(frozen=True, slots=True)
class DeliveryFailing:
    """Delivery failed: the first failed round after a successful one, or after the
    start. Names the notification that failed: check, version, group and LSN.

    Only this transition is a fact, not every failed round: those go to the
    log line, or a notifier down for an hour would fill the WAL with the same
    fact. `at` is wall clock, ms, evidence only.
    """

    check: str
    version: str
    group: Labels
    lsn: int
    error: ErrorValue
    at: int


@dataclass(frozen=True, slots=True)
class DeliveryRestored:
    """The first round that delivered anything after a DeliveryFailing.

    Only `at`, wall clock, ms: what was delivered is the Delivered written
    with it, so a copy here could only disagree.
    """

    at: int


# Delivered joined the domain events with docs/adr/0017: who was told, how,
# where and when is part of an all-in-one alerting box, not bookkeeping.
# ConfigApplied with docs/adr/0026: which checks ran when is what an audit
# of a decision needs next to the data. RetentionForced with docs/adr/0029:
# data deleted before its time is a fact a user must be able to find.
# SeriesDropped with docs/adr/0030: forgetting a series is a fact the log
# must replay, not a side effect of a file somewhere. HaLeaderChanged and
# HaConfigApplied with docs/adr/0034: who leads a cluster, and by which
# rule, decides which samples exist. CheckQuarantined, DeliveryFailing and
# DeliveryRestored with problems as facts: a problem a restart must find,
# and a view (/status, the audit) must explain, is in the log.
type DomainEvent = (
    SeriesDefined
    | SampleAppended
    | Delivered
    | ConfigApplied
    | RetentionForced
    | SeriesDropped
    | HaLeaderChanged
    | HaConfigApplied
    | CheckQuarantined
    | DeliveryFailing
    | DeliveryRestored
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
