"""The rules a sender's labels pass (docs/adr/0037), and the bound on those of a series.

In the domain, not in the adapter that had them: they say which series a sender
means, whatever protocol the labels came by.
"""

from collections.abc import Iterable

from gregoreo.facts.domain.labels import Labels
from gregoreo.facts.domain.series import TooLargeForTheLog

# How many bytes the labels of a series may take, as `bound_labels` counts them. A check that
# raises is put out by one CheckQuarantined, never split, with the labels of the series it
# raised on. Beside them it has at most 2,879 bytes (the longest name, error type and error
# message), and a record holds 65,536. Options were:
#   - no bound: a check that raised on a wider series could not be put out, which ended the
#     process and every start after it, and nothing could free the shard;
#   - a fact with the labels left out or cut: whoever reads it is not told on what the check
#     raised, and a cut label names another series;
#   - a bound (this), with 4,096 bytes left for the rest, so that the fact may grow a little.
# Cost: a series with labels between this and a record is refused, though the log would hold it.
MAX_LABELS_BYTES = 61_440


class DuplicateLabelName(ValueError):
    """A label name given twice, even with an empty value: which one is meant is a guess."""


class NoMetricName(ValueError):
    """No `__name__` among the labels, or an empty one, which is none."""


def normalize_labels(pairs: Iterable[tuple[str, str]]) -> dict[str, str]:
    """Label pairs as a sender wrote them -> the series' labels (docs/adr/0037).

    The one rule for every ingest path, so that the same labels make the
    same series whichever way they came:
    - a label with an empty value is dropped: in Prometheus' data model an
      empty value is the same as no label, so m{a="1",b=""} is m{a="1"};
    - a label name sent twice is refused (`duplicate label name 'a'`): which
      value would be meant is a guess, and a guess would make a series the
      sender never had;
    - no `__name__` (absent, or empty and so dropped) is refused
      (`no __name__ label`).

    Why here, where `Stream` calls it for each label set a client sends, and not in
    each client's decoder (where it was: remote write had it, the text parser kept
    empty values and let the last of two values win), nor the store dropping empty values
    itself: the store gets a dict, so it can't see a name sent twice, and
    silently changing what it was given hides a caller that forgot the
    rule. The store refuses an empty value instead (its guard in
    `append_batch`), so such a caller fails loudly.
    """
    labels: dict[str, str] = {}
    seen: set[str] = set()
    for name, value in pairs:
        # Duplicates are checked over the labels as sent, empty ones too:
        # `a=""` next to `a="x"` is still a name sent twice.
        if name in seen:
            raise DuplicateLabelName(f"duplicate label name {name!r}")
        seen.add(name)
        if value:
            labels[name] = value
    if "__name__" not in labels:
        raise NoMetricName("no __name__ label")
    return labels


def bound_labels(labels: Labels) -> None:
    """`TooLargeForTheLog` for the labels of a series, as stored, over MAX_LABELS_BYTES.

    Counted as a fact that names them has them: four bytes, and each name and value behind a
    length of two."""
    size = 4 + sum(2 + len(text.encode()) for pair in labels.pairs for text in pair)
    if size > MAX_LABELS_BYTES:
        raise TooLargeForTheLog(f"the labels take {size} bytes, at most {MAX_LABELS_BYTES}")
