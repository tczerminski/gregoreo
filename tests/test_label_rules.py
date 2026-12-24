"""The rules every sender's labels pass before the store sees them (docs/adr/0037):
`normalize_labels`, and the type of each refusal.

The property that holds the rule against its older self is beside the decoders
that call it (tests/test_http_ingest.py).
"""

import pytest

from gregoreo.ingest.domain.label_rules import (
    DuplicateLabelName,
    NoMetricName,
    normalize_labels,
)

NAME = ("__name__", "m")


@pytest.mark.parametrize(
    ("pairs", "labels"),
    [
        ([NAME, ("a", "1")], {"__name__": "m", "a": "1"}),
        ([("a", "1"), NAME], {"__name__": "m", "a": "1"}),
        ([NAME, ("a", "")], {"__name__": "m"}),
        ([NAME, ("", "1")], {"__name__": "m", "": "1"}),
        ([NAME, ("a", "1"), ("A", "1")], {"__name__": "m", "a": "1", "A": "1"}),
    ],
    ids=["as-sent", "any-order", "empty-value", "empty-name", "names-differ-in-case"],
)
def test_labels_that_name_a_series(pairs: list[tuple[str, str]], labels: dict[str, str]) -> None:
    assert normalize_labels(iter(pairs)) == labels  # one pass over them is enough


@pytest.mark.parametrize(
    "pairs",
    [
        [NAME, ("a", "1"), ("a", "2")],
        [NAME, ("a", "1"), ("a", "1")],
        [NAME, ("a", ""), ("a", "1")],
        [NAME, ("a", "1"), ("a", "")],
        [NAME, ("a", ""), ("a", "")],
        [("a", "1"), ("a", "2")],  # no metric name either: the name given twice is said first
    ],
    ids=["two-values", "one-value", "empty-first", "empty-second", "both-empty", "nameless-too"],
)
def test_a_name_given_twice_is_refused(pairs: list[tuple[str, str]]) -> None:
    with pytest.raises(DuplicateLabelName, match=r"^duplicate label name 'a'$"):
        normalize_labels(pairs)


@pytest.mark.parametrize(
    "pairs", [[], [("a", "1")], [("__name__", ""), ("a", "1")]], ids=["none", "absent", "empty"]
)
def test_labels_without_a_metric_name_are_refused(pairs: list[tuple[str, str]]) -> None:
    with pytest.raises(NoMetricName, match=r"^no __name__ label$"):
        normalize_labels(pairs)


@pytest.mark.parametrize("refusal", [DuplicateLabelName, NoMetricName])
def test_a_refusal_of_labels_is_a_value_error(refusal: type[Exception]) -> None:
    # The decoders catch ValueError and turn it into a line of the 400.
    assert issubclass(refusal, ValueError)
