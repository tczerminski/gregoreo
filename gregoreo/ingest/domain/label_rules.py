"""The rules a sender's labels pass before the store sees them (docs/adr/0037).

In the domain, not in the adapter that had them: they say which series a sender
means, whatever protocol the labels came by.
"""

from collections.abc import Iterable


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
