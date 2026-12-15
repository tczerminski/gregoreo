"""A batch's admission: what becomes of each sample before anything is written.

`admit` is the loop `TimeSeriesStore.append_batch` runs first: per sample,
the empty-label guard, the HA decision, the registry's record (order,
duplicates) and the log's encoder, with the undo each refusal needs. It
writes nothing and applies nothing; `Admitted` is what the store then
makes durable.
"""

from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from gregoreo.domain import DomainEvent, Labels, OutOfOrderSample, Sample
from gregoreo.domain.audit import DecidingSample
from gregoreo.domain.checks.decisions import Decision
from gregoreo.domain.ha import HaBatch
from gregoreo.domain.registry import RecordBatch


@dataclass(frozen=True)
class Admitted:
    """A batch's samples sorted by what admission made of them, by index.

    `accepted` holds each written sample's events and the sample as stored,
    `encoded` the log's encoding of each, in the same order; `count` is how
    many samples the batch held.
    """

    accepted: list[tuple[int, list[DomainEvent], DecidingSample]]
    encoded: list[Any]
    rejected: list[tuple[int, Exception]]
    duplicates: list[int]
    not_leader: list[int]
    count: int


def admit(
    samples: Iterable[tuple[Mapping[str, str], int, float]],
    batch: RecordBatch,
    ha: HaBatch,
    encode: Callable[[Sequence[DomainEvent]], Any],
    decide: Callable[[list[DomainEvent], Labels], list[Decision]] | None = None,
    undo: Callable[[], None] | None = None,
) -> Admitted:
    """Admit each sample of a batch, or refuse it, changing no state.

    `batch` and `ha` are the registry's and the leaders' batches, which
    the caller discards or applies; `encode` is the log's encoder.
    """
    # docs/adr/0034. HA first, then the registry, per sample: the leader
    # decides which samples exist and strips the replica label, so the
    # registry sees one series per pair. Only a sample the registry then
    # takes elects or moves anything: when it refuses one, or finds it a
    # duplicate (replay never sees a duplicate, so live must not count
    # one either: docs/adr/0034), the HA decision is undone and its change
    # discarded, as a definition is undone for a sample the log can't
    # encode. A change goes before its sample, in the same entry list, so
    # both are in one record: durable together or not at all.
    accepted: list[tuple[int, list[DomainEvent], DecidingSample]] = []
    encoded: list[Any] = []
    rejected: list[tuple[int, Exception]] = []
    duplicates: list[int] = []
    not_leader: list[int] = []
    count = 0
    for index, (labels, timestamp, value) in enumerate(samples):
        count += 1
        # docs/adr/0037. A label with an empty value is no label (the
        # decoders drop it, `normalize_labels`), so a sample still holding
        # one came by a path that skipped the rule, and stored as given it
        # would be a second series next to the one without the label.
        # Options were dropping the label here (the store would silently
        # change what it was given and hide the path's bug; nor could it
        # see a name sent twice, it gets a dict), trusting the decoders
        # (the next path to forget the rule drifts again, in silence) or
        # refusing it (this), as an out-of-order sample is refused. First
        # in the loop, before HA decides: a refused sample elects nothing,
        # so it needs no undo and touches no registry state.
        empty = next((name for name, value in labels.items() if not value), None)
        if empty is not None:
            rejected.append((index, ValueError(f"label {empty!r} has an empty value")))
            continue
        try:
            stripped, change = ha.decide(labels, timestamp)
        except ValueError as error:  # one of the two HA labels alone
            rejected.append((index, error))
            continue
        if stripped is None:
            # A non-leader's: dropped, answered as accepted. Undoing it
            # would change nothing, and nothing below can refuse it.
            not_leader.append(index)
            continue
        try:
            events = batch.record(Labels.of(stripped), Sample(timestamp, value))
        except (OutOfOrderSample, ValueError) as error:
            ha.undo()
            rejected.append((index, error))
            continue
        if not events:
            # A duplicate (RecordBatch): accepted, but nothing to write
            # or show checks, which have seen it once already.
            ha.undo()
            duplicates.append(index)
            continue
        if change is not None:
            events = [change, *events]
        try:
            encoded.append(encode(events))
        except ValueError as error:
            batch.undo()  # its definition must not be used by later samples
            ha.undo()  # nor its election or takeover
            rejected.append((index, error))
            continue
        # The sample as stored, which a change's audit entry carries as its
        # cause: the WAL event holds neither its labels nor its value.
        accepted.append((index, events, DecidingSample(Labels.of(stripped), value)))
    return Admitted(accepted, encoded, rejected, duplicates, not_leader, count)
