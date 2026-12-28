"""A batch's admission: what becomes of each sample before anything is written.

`admit` is the loop `TimeSeriesStore.append_batch` runs first: per sample,
the empty-label guard, the scraping leaders' decision, the registry's record (order,
duplicates), the checks' tentative decisions (docs/adr/0049) and the log's
encoder, with the undo each refusal needs. It writes nothing and applies
nothing; `Admitted` is what the store then makes durable.
"""

from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass

from gregoreo.facts.domain import (
    DomainEvent,
    Labels,
    LabelTooLong,
    OutOfOrderSample,
    Sample,
    SampleConflict,
    SeriesDefined,
    SeriesId,
    TimeOutOfRange,
    TooFarInFuture,
    TooLargeForTheLog,
    TooManyLabels,
    TooOld,
)
from gregoreo.facts.domain.audit import DecidingSample
from gregoreo.facts.domain.checks.decisions import Decision
from gregoreo.facts.domain.owed import NotOwed
from gregoreo.facts.domain.port import RefusalCode
from gregoreo.facts.domain.scraping import (
    MissingClusterLabel,
    MissingReplicaLabel,
    ScrapingScratchpad,
)
from gregoreo.ingest.domain.label_rules import DuplicateLabelName, NoMetricName, bound_labels
from gregoreo.ingest.domain.registry import RecordScratchpad

# The port's table of refusals (gregoreo/facts/docs/port.md, ACKNOWLEDGED), by the
# type of the error.
#
# Why a table and not a code on each error: the errors belong to the domain, which
# raises them for every path, replay included, and the codes are one
# protocol's. A code on each would spread the page's table over three modules; here it
# is read against the page row by row. The cost: a new refusal without a row is found
# when it is first raised, so `refusal_code` refuses it loudly.
_CODES: dict[type[Exception], RefusalCode] = {
    NoMetricName: RefusalCode.NO_METRIC_NAME,
    DuplicateLabelName: RefusalCode.DUPLICATE_LABEL_NAME,
    LabelTooLong: RefusalCode.LABEL_TOO_LONG,
    TooManyLabels: RefusalCode.TOO_MANY_LABELS,
    MissingClusterLabel: RefusalCode.MISSING_CLUSTER_LABEL,
    MissingReplicaLabel: RefusalCode.MISSING_REPLICA_LABEL,
    OutOfOrderSample: RefusalCode.OUT_OF_ORDER,
    SampleConflict: RefusalCode.SAMPLE_CONFLICT,
    TooOld: RefusalCode.TOO_OLD,
    TooFarInFuture: RefusalCode.TOO_FAR_IN_FUTURE,
    TimeOutOfRange: RefusalCode.TIME_OUT_OF_RANGE,
    TooLargeForTheLog: RefusalCode.TOO_LARGE,
    NotOwed: RefusalCode.NOT_OWED,
}


def refusal_code(error: Exception) -> RefusalCode:
    """The port's code for a refused report's error; TypeError for one that is no
    refusal of the table.

    No code stands for "something else": a client never sends a refused report
    again, so a bug told to it as a refusal would lose the report in silence.
    """
    code = _CODES.get(type(error))
    if code is None:
        raise TypeError(f"no refusal code for {error!r}")
    return code


@dataclass(frozen=True)
class Admitted[Encoded = object]:
    """A batch's samples sorted by what admission made of them, by index.

    `accepted` holds each written sample's events and the sample as stored,
    `encoded` the log's encoding of each, in the same order; `count` is how
    many samples the batch held; `series_ids` is BatchResult's. `Encoded` is
    the log's encoding, whatever its encoder returns; admission only keeps it,
    in order. A Sequence, read only, so an Admitted of one log's encoding is
    an Admitted of object too (the default, for a reader that never looks
    inside).
    """

    accepted: list[tuple[int, list[DomainEvent], DecidingSample]]
    encoded: Sequence[Encoded]
    rejected: list[tuple[int, Exception]]
    duplicates: list[int]
    not_leader: list[int]
    count: int
    series_ids: tuple[SeriesId | None, ...]


@dataclass(frozen=True)
class BatchResult:
    """What became of each sample of a batch, by its index in the batch.

    `lsns[i]` is the LSN of sample i, or None if it was rejected or a
    duplicate; `rejected` lists (i, error) for those refused, in batch order.
    A rejected sample left no trace: nothing of it was written or applied.

    `duplicates` lists, in batch order, the indices of samples accepted as
    already written: the same series, time and value (bit for bit) as a
    retained sample or an earlier one of this batch. They are accepted, so
    not in `rejected`, and wrote nothing, so their LSN is None.

    `not_leader` lists, in batch order, the indices of samples dropped as a
    scraper replica's that isn't its cluster's leader (docs/adr/0034). Answered
    as accepted, so the sender doesn't resend them; they wrote nothing, so
    their LSN is None.

    `series_ids[i]` is the series sample i's labels name once the batch is
    written, whatever became of the sample: a refused one, a duplicate and a
    non-leader's name theirs too. None when there is no such series, and for a
    sample with the cluster or the replica label alone, which names none. The
    series may be gone already: retention runs after the write, in the same
    call, and can drop it.
    """

    # Why None and not the original sample's LSN: the registry keeps samples,
    # not where the log put them, and finding it means an index per sample
    # or a read of the log. Nobody needs it yet: a remote-write retry only
    # needs to hear "accepted".
    #
    # Defaults, so a new outcome is one more field without touching every
    # caller.
    lsns: tuple[int | None, ...]
    rejected: tuple[tuple[int, Exception], ...]
    duplicates: tuple[int, ...] = ()
    not_leader: tuple[int, ...] = ()
    series_ids: tuple[SeriesId | None, ...] = ()


def admit[Encoded](
    samples: Iterable[tuple[Mapping[str, str], int, float]],
    registry: RecordScratchpad,
    scraping: ScrapingScratchpad,
    encode: Callable[[Sequence[DomainEvent]], Encoded],
    decide: Callable[[list[DomainEvent], Labels], list[Decision]] | None = None,
    undo: Callable[[], None] | None = None,
) -> Admitted[Encoded]:
    """Admit each sample of a batch, or refuse it, changing no state.

    `registry` and `scraping` are the registry's and the leaders' scratchpads, which
    the caller discards or applies; `encode` is the log's encoder;
    `decide` what the checks decide for a sample's events, written after
    them in its unit, and `undo` its taking back (Deciding), None for none.
    """
    # docs/adr/0034. The scraping leaders first, then the registry, per sample: the leader
    # decides which samples exist and strips the replica label, so the
    # registry sees one series, not one per replica. Only a sample the registry then
    # takes elects or moves anything: when it refuses one, or finds it a
    # duplicate (replay never sees a duplicate, so live must not count
    # one either: docs/adr/0034), the leaders' decision is undone and its change
    # discarded, as a definition is undone for a sample the log can't
    # encode. A change goes before its sample, in the same entry list, so
    # both are in one record: durable together or not at all.
    accepted: list[tuple[int, list[DomainEvent], DecidingSample]] = []
    encoded: list[Encoded] = []
    rejected: list[tuple[int, Exception]] = []
    duplicates: list[int] = []
    not_leader: list[int] = []
    # Per sample, the labels of the series it names; None for one refused before
    # that is known.
    named: list[Labels | None] = []
    count = 0
    for index, (labels, timestamp, value) in enumerate(samples):
        count += 1
        named.append(None)
        # docs/adr/0037. A label with an empty value is no label (the
        # decoders drop it, `normalize_labels`), so a sample still holding
        # one came by a path that skipped the rule, and stored as given it
        # would be a second series next to the one without the label.
        # Options were dropping the label here (the store would silently
        # change what it was given and hide the path's bug; nor could it
        # see a name sent twice, it gets a dict), trusting the decoders
        # (the next path to forget the rule drifts again, in silence) or
        # refusing it (this), as an out-of-order sample is refused. First
        # in the loop, before the leaders decide: a refused sample elects nothing,
        # so it needs no undo and touches no registry state.
        empty = next((name for name, value in labels.items() if not value), None)
        if empty is not None:
            rejected.append((index, ValueError(f"label {empty!r} has an empty value")))
            continue
        try:
            stripped, change = scraping.decide(labels, timestamp)
        except ValueError as error:  # the cluster or the replica label alone
            rejected.append((index, error))
            continue
        # Made once here for every use below. A non-leader's sample needs them too,
        # though it is dropped: its sender is told the series' id as well.
        series = Labels.of(scraping.series_labels(labels) if stripped is None else stripped)
        named[index] = series
        if stripped is None:
            # A non-leader's: dropped, answered as accepted. Undoing it
            # would change nothing, and nothing below can refuse it.
            not_leader.append(index)
            continue
        try:
            events = registry.record(series, Sample(timestamp, value))
        except (OutOfOrderSample, ValueError) as error:
            scraping.undo()
            rejected.append((index, error))
            continue
        if not events:
            # A duplicate (RecordScratchpad): accepted, but nothing to write
            # or show checks, which have seen it once already.
            scraping.undo()
            duplicates.append(index)
            continue
        if change is not None:
            events = [change, *events]
        # Decided last, once nothing but its size can refuse the sample:
        # its decisions are part of its unit, so a unit too big for a record
        # with them refuses the sample, and the decisions are undone with it.
        if decide is not None:
            events = [*events, *decide(events, series)]
        try:
            encoding = encode(events)
            # After the encoder, which says what else is wrong with the labels, and only as
            # they define a series: a sample of one that is there has passed.
            if any(isinstance(event, SeriesDefined) for event in events):
                bound_labels(series)
        except ValueError as error:
            registry.undo()  # its definition must not be used by later samples
            scraping.undo()  # nor its election or takeover
            if undo is not None:
                undo()  # nor its decisions
            rejected.append((index, error))
            continue
        encoded.append(encoding)
        # The sample as stored, which a change's audit entry carries as its
        # cause: the WAL event holds neither its labels nor its value.
        accepted.append((index, events, DecidingSample(series, value)))
    # The ids after the last sample, not as each one passes: a refused first sample
    # names the series a later one defines. Made for every batch, also when the
    # caller does not read them: options were a flag (two ways through admission, one of
    # them tested less) or this. The cost: one lookup by labels per sample, and the labels
    # of a non-leader's sample, sorted.
    series_ids = tuple(None if labels is None else registry.series_id(labels) for labels in named)
    return Admitted(accepted, encoded, rejected, duplicates, not_leader, count, series_ids)
