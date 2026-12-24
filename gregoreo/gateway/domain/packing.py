"""From the samples of one request to frames of the port into `ingest`.

What a frame may hold is gregoreo/facts/docs/port.md's: "SAMPLES", "LABELLED_SAMPLES",
"What a frame cannot carry". Why the frames are made this way: docs/adr/0080.
"""

from collections.abc import Callable, Hashable, Iterator, Mapping, Sequence
from dataclasses import dataclass

from gregoreo.facts.domain.port import (
    MAX_LENGTH,
    Block,
    LabelledSamples,
    LabelledSeries,
    Samples,
)

# A series' labels as the sender gave them: its order, repeated names and empty values.
type LabelPairs = tuple[tuple[str, str], ...]
# Labels, time in ms, value.
type ReportedSample = tuple[LabelPairs, int, float]

_MAX_STRING = 65_535  # bytes of a `str`: its LENGTH is a u16
_MIN_TIME, _MAX_TIME = -(2**63), 2**63 - 1  # TIME is an i64
_LABELLED_SAMPLE = 16  # bytes: TIME and VALUE


@dataclass(frozen=True, slots=True)
class Packed:
    """A request as frames, and what no frame can carry.

    `frames` gives each frame with the index in the request of each of its facts, by
    place. It is made as it is read, so one frame is in memory at a time. `refused` is
    (index, reason) pairs.
    """

    frames: Iterator[tuple[Samples | LabelledSamples, tuple[int, ...]]]
    refused: list[tuple[int, str]]


def pack(samples: Sequence[ReportedSample], known: Mapping[LabelPairs, tuple[int, int]]) -> Packed:
    """The frames of one request's samples, in the sender's order; `known` holds the (id,
    replica) of the series that have one. It is read here and not by the iterator, so it
    may change while the frames are sent.

    All samples go by id, or all go with labels: with labels as soon as one series has no
    id. Options were a frame of each kind (the fewest bytes, but the request loses its
    order: one series can be spelled two ways, only one of them known, and its earlier
    sample would come second and be refused as late), both kinds of frames in the sender's
    order (few bytes, but a request that alternates makes a frame per sample) or this.
    Cost: label bytes for known series in every request that brings an unknown one. A
    gateway made for speed may mix the kinds, as long as it keeps the order.
    """

    # The phases: what no frame can carry, then the cut into frames that both kinds
    # share, then each kind, then the choice between them.

    def head_size(labels: LabelPairs) -> int:
        """Bytes of a series in LABELLED_SAMPLES before its samples: two COUNTs, LABELS."""
        return 8 + sum(4 + len(name.encode()) + len(value.encode()) for name, value in labels)

    def misfit(labels: LabelPairs) -> str | None:
        """Why no frame can carry a sample of these labels; None if one can. Every other
        rule on labels is `ingest`'s."""
        longest = max((len(text.encode()) for pair in labels for text in pair), default=0)
        if longest > _MAX_STRING:
            return f"a label name or value of {longest} bytes, over {_MAX_STRING}"
        if head_size(labels) + _LABELLED_SAMPLE > MAX_LENGTH:
            return f"the labels leave no room for a sample in a frame of {MAX_LENGTH} bytes"
        return None

    misfits = {labels: misfit(labels) for labels in {labels for labels, _, _ in samples}}
    refused: list[tuple[int, str]] = []
    good: list[int] = []
    for index, (labels, time, _) in enumerate(samples):
        if (why := misfits[labels]) is not None:
            refused.append((index, why))
        elif not _MIN_TIME <= time <= _MAX_TIME:
            refused.append((index, f"the time {time} does not fit 64 bits"))
        else:
            good.append(index)

    def cut[Key: Hashable](
        key_of: Callable[[int], Key], size: Callable[[Key, int], int]
    ) -> Iterator[list[tuple[Key, list[int]]]]:
        """The good samples as frames, each a list of runs: consecutive samples of one key,
        by index. `size` is the bytes of a run of so many samples.

        A frame is filled until the next sample does not fit, and a run is cut there.
        Options were starting a run that does not fit in a frame of its own (labels
        never repeated, but frames left part empty) or this: a frame costs `ingest` a
        sync at least, repeated labels only their bytes.
        """
        runs: list[tuple[Key, list[int]]] = []
        full = 0  # bytes of the runs, the last one included
        for index in good:
            key = key_of(index)
            last = runs[-1][1] if runs and runs[-1][0] == key else []
            # Computed again for the longer run, not added to: an odd block has padding,
            # which its next sample takes up.
            before = full - size(key, len(last)) if last else full
            if before + size(key, len(last) + 1) > MAX_LENGTH:
                yield runs
                runs, before, last = [], 0, []
            if not last:
                runs.append((key, last))
            last.append(index)
            full = before + size(key, len(last))
        if runs:
            yield runs

    def by_id(ids: Mapping[int, tuple[int, int]]) -> Iterator[tuple[Samples, tuple[int, ...]]]:
        """Frames of blocks; `ids` is the (id, replica) of each good sample, by index."""
        for runs in cut(
            lambda index: (samples[index][1], ids[index][1]),
            lambda _, count: 16 + 12 * count + 4 * (count % 2),
        ):
            blocks = tuple(
                Block(
                    time, replica, tuple(samples[i][2] for i in run), tuple(ids[i][0] for i in run)
                )
                for (time, replica), run in runs
            )
            yield Samples(blocks), tuple(i for _, run in runs for i in run)

    def with_labels() -> Iterator[tuple[LabelledSamples, tuple[int, ...]]]:
        heads = {labels: head_size(labels) for labels in misfits}
        for runs in cut(
            lambda index: samples[index][0],
            lambda labels, count: heads[labels] + _LABELLED_SAMPLE * count,
        ):
            series = tuple(
                LabelledSeries(labels, tuple(samples[i][1:] for i in run)) for labels, run in runs
            )
            yield LabelledSamples(series), tuple(i for _, run in runs for i in run)

    if all(samples[index][0] in known for index in good):
        return Packed(by_id({index: known[samples[index][0]] for index in good}), refused)
    return Packed(with_labels(), refused)
