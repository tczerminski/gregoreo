from dataclasses import dataclass
from enum import Enum
from typing import TYPE_CHECKING, TypeIs

from gregoreo.facts.domain.labels import Labels
from gregoreo.facts.domain.series import Sample, SeriesId

if TYPE_CHECKING:
    # Only for the alias, as Delivered below: a check's decisions are domain
    # events recorded in their sample's WAL record (docs/adr/0049), and
    # checks/base.py imports this module, so a run-time import is a cycle.
    from gregoreo.facts.domain.checks.decisions import AlertChanged, SeriesPhaseChanged

    # Only for the alias: a definition is read by building its check, and checks
    # import this module.
    from gregoreo.facts.domain.checks.definition import CheckDefined, CheckRemoved

    # Only for the alias: Delivered refers to check states, and checks
    # import this module. A `type` alias is evaluated lazily, so this is enough.
    from gregoreo.facts.domain.delivery import Delivered

    # Only for ScrapersConfigApplied's annotation, which Python 3.14 evaluates
    # lazily too: facts/domain/scraping.py imports the scraping events from here.
    from gregoreo.facts.domain.scraping import ScrapersConfig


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
class SegmentCompacted:
    """The closed segment of LSNs [start, end) now lives as a `.col` file.

    Segment compaction (docs/adr/0040).
    `physical_hash` is the `.col`'s physical hash: sha256 over every record
    before its COL_END (offset, type and payload each, as written), the
    hash COL_END itself carries. So a later reader can tell the file this
    fact names from any other file at that path.

    The fact says only which range and which file, not how it was made: the
    `.col` is self-describing, and a fact that repeated its header would be a
    second copy that could disagree with it.

    `size`: the `.col` file's bytes on its medium (each record's header and
    payload), what the segment's manifest entry says from this fact on (docs/adr/0042,
    "The manifest: a snapshot section"): a start checks the file
    against it without reading it. In the fact, not only in the next
    snapshot: the manifest is derived at every LSN from the newest snapshot
    and the facts after it, so a fact that changes an entry must carry all
    of the change. Options were reading the size off the medium at recovery
    (then the manifest says what the file holds, not what was committed,
    and a `.col` cut or grown after its commit would pass) or this.
    """

    start: int
    end: int
    physical_hash: bytes
    size: int

    def __post_init__(self) -> None:
        # Like RetentionForced: the range of a closed segment, never empty. The
        # hash length is a sha256's (32), repeated here because the domain
        # can't import the infrastructure's HASH_SIZE; a test pins them equal.
        if not 0 <= self.start < self.end:
            raise ValueError(f"empty or negative LSN range [{self.start}, {self.end})")
        if len(self.physical_hash) != 32:
            raise ValueError("a physical hash is a sha256: 32 bytes")
        # A file holds at least its header record: never empty.
        if self.size <= 0:
            raise ValueError(f"a .col of {self.size} bytes")


class CompactionFailed(Exception):
    """The builder's own check failed: the `.col` does not expand to the segment,
    or the `.col` as written does not seal (no end, or an end of another hash).

    A bug in the builder or in the caller's slices (records lost, repeated
    or out of order between the builder and the writer), never damage on
    the medium (that is WALCorrupted, when the segment is read). The
    segment stays as it is, and the store cancels the job
    (TimeSeriesStore.compaction_commit).

    Here, in the domain, though only infrastructure raises it: the store
    catches it, and the application layer imports nothing from
    infrastructure (see `open_store_over` in gregoreo/ingest/__init__.py,
    the same reasoning about MalformedState). Options were catching every exception at the commit
    (it would swallow a failed disk, which must fail stop, docs/adr/0039),
    making it a ValueError (an `except ValueError` anywhere would then
    catch a builder's bug by accident), or this.
    """


@dataclass(frozen=True, slots=True)
class RetentionForced:
    """The closed segment of LSNs [start, end) was deleted by retention.

    docs/adr/0029. Every deletion of a segment by retention is one of
    these, written before its file goes (docs/adr/0042, "Every deletion is a
    fact before its file goes"), and names exactly one segment, the oldest closed one
    (the writer, `ingest`, refuses any other). `reason` says why: "ttl" when its
    newest sample passed the shard's TTL, "max_disk_bytes" when the disk
    limit forced it within the TTL. `at` is wall clock, ms, like
    ConfigApplied.at. The name is older than the TTL reason: it was written
    only for forced deletions until every deletion had to be a fact.

    Why one fact for both reasons and not a SegmentDeleted of its own for
    the TTL: both say the same thing, this range was deleted and why. A
    second fact would be a record type, a codec, an audit kind and a fuzz
    case for it, and recovery would have two rules for completing a
    deletion whose file remained; with one there is one rule (the store's
    _delete_up_to) and one audit kind. The cost: a fact per TTL deletion,
    some 40 bytes per segment deleted, and a name that says less than it means.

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
    """Why series were dropped. Record codes are a table in facts/infrastructure/event_log.py,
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
class ScrapingLeaderChanged:
    """From the sample at `at` on, `leader` is the replica of scraping cluster `cluster`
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
class ScrapersConfigApplied:
    """The scrapers' config the store runs from now on: label names and failover
    timeout, or None when there is none and every sample passes as it is (docs/adr/0034).

    A fact in the log, like ConfigApplied (docs/adr/0026), because it decides
    what gets written: which label is stripped, whose samples are dropped.
    Replay must decide with the one in force then, not today's shard.json.
    `at` is wall clock, ms, like ConfigApplied.at: when it was applied, not
    something a replay decides again.
    """

    config: ScrapersConfig | None
    at: int


# How many characters of an exception's message a fact keeps. Cut, not whole:
# a check can raise with a message of any size (a repr of a huge dict), and a
# fact must fit a record. Options were bytes (a cut could split a UTF-8
# character, so the decoder would have to cope with half of one) or
# characters (this). 512 characters is at most 2 KiB of UTF-8, far below a
# record, and enough for any message a person reads.
MAX_ERROR_MESSAGE = 512
# And of its type's name. Bounded too: a class name has no limit (type()
# takes 70,000 characters), and one past 64 KiB of UTF-8 could not be
# written. 128 covers any real name, dotted or generated, at 512 bytes at most.
MAX_ERROR_TYPE = 128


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
        if len(self.type) > MAX_ERROR_TYPE:
            raise ValueError(f"error type longer than {MAX_ERROR_TYPE} characters")
        if len(self.message) > MAX_ERROR_MESSAGE:
            raise ValueError(f"error message longer than {MAX_ERROR_MESSAGE} characters")
        # Checked here, not first in the encoder: a fact that can't be
        # encoded would fail where it is written, after the decision to
        # write it. `of` escapes, so only a caller building one by hand gets here.
        for text in (self.type, self.message):
            try:
                text.encode("utf-8")
            except UnicodeEncodeError:
                raise ValueError(f"error text not UTF-8 encodable: {text!r}") from None

    @classmethod
    def of(cls, error: BaseException) -> ErrorValue:
        """The error as a value; never raises, whatever the exception is.

        A quarantine must be written, not turn into a stopped store
        (docs/adr/0007), so nothing the exception or its type does may stop
        this, and what it gives must always encode.

        - A `__str__` that raises gives "<unprintable TYPE>". Options were
          repr(error) (it can raise too, a custom __repr__ as easily as
          __str__, and then a third fallback is needed) or this fixed text.
        - The type's name is guarded the same way: a metaclass can make
          `__name__` a property that raises or returns a non-str, 42 say
          (both "<unnamed>"), so the name is no safer than the message.
        - Each is read and escaped inside its guard, with str's own encode,
          not the value's: a str subclass can override encode, and
          `__name__` or `__str__` can return one. Options were coercing
          with str.__str__ first (a second copy, the same result) or
          calling str.encode unbound (this).
        - Text that isn't UTF-8 encodable (lone surrogates: a file name
          decoded with os.fsdecode) is escaped with backslashreplace.
          Options were "replace" (each becomes "?", losing what the byte
          was, which is what a person debugging wants) or backslashreplace
          (this: "\\udcff", readable and exact).
        - Both are cut, the name to MAX_ERROR_TYPE and the message to
          MAX_ERROR_MESSAGE characters, after escaping, because escaping
          lengthens (one surrogate is six characters escaped).
        """

        def _encodable(text: object) -> str:
            """`text` as a plain str that UTF-8 can encode; TypeError for anything not a str."""
            if not isinstance(text, str):
                raise TypeError(f"not a str: {type(text).__name__}")
            return str.encode(text, "utf-8", "backslashreplace").decode("utf-8")

        try:
            name = _encodable(type(error).__name__)[:MAX_ERROR_TYPE]
        except Exception:  # noqa: BLE001 (a fallback name)
            name = "<unnamed>"
        try:
            text = _encodable(str(error))
        except Exception:  # noqa: BLE001 (a fallback text)
            text = f"<unprintable {name}>"
        return cls(name, text[:MAX_ERROR_MESSAGE])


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

    def __post_init__(self) -> None:
        # The cause is the sample being applied at the failed LSN, so its LSN
        # is that one. Checked, as ConfigApplied's identities are: the store
        # never writes another, so a decoder getting one reads bytes we
        # didn't write. Both are kept rather than the cause's dropped: the
        # cause is a value of its own (the audit's entry), whole with its LSN.
        if self.cause is not None and self.cause.lsn != self.failed_lsn:
            raise ValueError(
                f"cause at LSN {self.cause.lsn}, not at the failed LSN {self.failed_lsn}"
            )


@dataclass(frozen=True, slots=True)
class DeliveryFailed:
    """Delivery failed: the first failure since delivery last worked, or since the
    start. Names the notification that failed: check, version, group and LSN.

    `group` is None for a removed check's closing (docs/adr/0026), as in
    NotificationName.group. Not the empty Labels: that is a real group, the one of
    a check without independent_by, so it can't also mean "no group".

    Only this transition is a fact, not every failure reported after it: a
    receiver down for an hour would fill the WAL with the same fact.
    `at` is wall clock, ms, evidence only.
    """

    check: str
    version: str
    group: Labels | None
    lsn: int
    error: ErrorValue
    at: int


@dataclass(frozen=True, slots=True)
class DeliveryRestored:
    """Delivery works again: written after the first Delivered while a delivery
    problem is open (after a DeliveryFailed), whichever notification it names.
    Also by a start that owes nothing with the problem open: what is owed can go
    without being sent (a later CheckClosing supersedes it), and the problem must
    still close.

    Only `at`, wall clock, ms: what was delivered, if anything, is in the
    Delivered written before it, so a copy here could only disagree.
    """

    at: int


# SegmentCompacted with segment compaction: which closed segments live as a
# `.col` is a fact of the log, not a file's presence alone.
# Delivered joined the domain events with docs/adr/0017: who was told, how,
# where and when is part of an all-in-one alerting box, not bookkeeping.
# ConfigApplied with docs/adr/0026: which checks ran when is what an audit
# of a decision needs next to the data. RetentionForced with docs/adr/0029:
# data deleted before its time is a fact a user must be able to find.
# SeriesDropped with docs/adr/0030: forgetting a series is a fact the log
# must replay, not a side effect of a file somewhere. ScrapingLeaderChanged and
# ScrapersConfigApplied with docs/adr/0034: who leads a cluster, and by which
# rule, decides which samples exist. CheckQuarantined, DeliveryFailed and
# DeliveryRestored with problems as facts: a problem a restart must find,
# and a view (/status, the audit) must explain, is in the log.
# SeriesPhaseChanged and AlertChanged with docs/adr/0049: what a check
# decided is in its sample's record, not only recomputed. CheckDefined with
# docs/adr/0085: a decision is explained by the rule that made it. CheckRemoved
# with docs/adr/0086: until when that rule was in force.
type DomainEvent = (
    SeriesDefined
    | SampleAppended
    | Delivered
    | ConfigApplied
    | RetentionForced
    | SegmentCompacted
    | SeriesDropped
    | ScrapingLeaderChanged
    | ScrapersConfigApplied
    | CheckQuarantined
    | DeliveryFailed
    | DeliveryRestored
    | SeriesPhaseChanged
    | AlertChanged
    | CheckDefined
    | CheckRemoved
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
    # For a decision: the LSN of the sample that decided it; None for
    # everything else. On the event it would make a decision unequal to the
    # same one decided again before its place is known (a replay compares
    # them with ==), so the place, and the cause's place, live here.
    cause: int | None = None
    # The earlier facts this one cites, by LSN, one for each context role of its
    # signature, in the signature's order (docs/adr/0067): a removal's definition. Empty
    # for a kind with no such role. Beside `cause`, the trigger, and not one tuple with
    # it: a trigger lies in the same record, a role of the context in an earlier one, or
    # earlier in it. A removal is a reported fact, so its context is checked on replay;
    # that of a derived fact is decided again there, with the trigger. Here and not on the
    # event for the reason `cause` is: in the record it is a distance back, which is an
    # LSN only once the record has its place.
    context: tuple[int, ...] = ()


def holds[E: DomainEvent](entry: Recorded, kind: type[E]) -> TypeIs[Recorded[E]]:
    """Whether `entry` records an event of `kind`; to the type checker, that
    `entry` is a `Recorded[kind]` from then on.

    Why a function: matching on `entry.event` narrows the event, never the
    `Recorded` around it, so code that keeps the entry whole (a problem's
    opening fact) could not say which kind it holds. Options were a cast
    (unchecked: a wrong kind passes), wrapping the event again in a new
    `Recorded` (a copy, the `cause` field to carry over by hand) or this,
    checked at run time like the match it replaces.
    """
    return isinstance(entry.event, kind)
