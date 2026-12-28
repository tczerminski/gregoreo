"""`refusal_code`: the code of the port's table for each sample `ingest` refuses.

The table and the order of the rules are the port's page (gregoreo/facts/docs/port.md,
"How `ingest` judges a sample"): the first rule that applies gives the code. So the
faults below stand in the page's order, and a sample with two of them must get the
code of the one that stands first. Every pair that can meet in one sample is tried;
`CANNOT_MEET` says why each other one cannot.

Each refusal comes from a real store and a real sample, through `normalize_labels`
first, as every sender's labels do. After it the medium holds what it held before.

The codes of a bundle's refusals have a table of their own on the page. Here is only what it
says of a repeat.
"""

import re
from collections.abc import Callable, Iterable
from enum import Enum, auto
from itertools import combinations
from pathlib import Path

import pytest

from gregoreo.facts.domain import (
    Labels,
    LabelTooLong,
    Sample,
    SampleAppended,
    SeriesDefined,
    SeriesId,
    TimeOutOfRange,
    TooLargeForTheLog,
    TooManyLabels,
)
from gregoreo.facts.domain.checks import Check, SeriesPhase, SeriesPhaseChanged
from gregoreo.facts.domain.checks.phases import Window
from gregoreo.facts.domain.port import RefusalCode
from gregoreo.facts.domain.scraping import ScrapersConfig
from gregoreo.facts.infrastructure.event_log import encode_events
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.ingest.application.admission import BatchResult, refusal_code
from gregoreo.ingest.application.config import Retention
from gregoreo.ingest.domain.label_rules import normalize_labels
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests.medium_tools import files
from tests.stores import events_from, log_of, open_test_store

PAGE = Path(__file__).resolve().parent.parent / "gregoreo" / "facts" / "docs" / "port.md"

type Pairs = tuple[tuple[str, str], ...]

SCRAPERS = ScrapersConfig()  # gregoreo_cluster, __replica__, 30 s
RETENTION = Retention(ttl_ms=10_000, future_margin_ms=100)
NAME: Pairs = (("__name__", "cpu"),)
CLUSTER: Pairs = (("gregoreo_cluster", "eu"),)
REPLICA: Pairs = (("__replica__", "a"),)


class Fault(Enum):
    """What can be wrong with a sample, in the order the page judges it."""

    NAME_TWICE = auto()
    NO_METRIC_NAME = auto()
    REPLICA_ALONE = auto()
    CLUSTER_ALONE = auto()
    TOO_OLD = auto()
    TOO_FAR_AHEAD = auto()
    OTHER_VALUE_HELD = auto()
    OUT_OF_ORDER = auto()
    TOO_MANY_LABELS = auto()
    LABEL_TOO_LONG = auto()
    BELOW_0 = auto()
    TOO_LARGE = auto()


CODES = {
    Fault.NAME_TWICE: RefusalCode.DUPLICATE_LABEL_NAME,
    Fault.NO_METRIC_NAME: RefusalCode.NO_METRIC_NAME,
    Fault.REPLICA_ALONE: RefusalCode.MISSING_CLUSTER_LABEL,
    Fault.CLUSTER_ALONE: RefusalCode.MISSING_REPLICA_LABEL,
    Fault.TOO_OLD: RefusalCode.TOO_OLD,
    Fault.TOO_FAR_AHEAD: RefusalCode.TOO_FAR_IN_FUTURE,
    Fault.OTHER_VALUE_HELD: RefusalCode.SAMPLE_CONFLICT,
    Fault.OUT_OF_ORDER: RefusalCode.OUT_OF_ORDER,
    Fault.TOO_MANY_LABELS: RefusalCode.TOO_MANY_LABELS,
    Fault.LABEL_TOO_LONG: RefusalCode.LABEL_TOO_LONG,
    Fault.BELOW_0: RefusalCode.TIME_OUT_OF_RANGE,
    Fault.TOO_LARGE: RefusalCode.TOO_LARGE,
}

# The labels that make a fault, whatever other labels stand beside them.
LABELS: dict[Fault, Pairs] = {
    Fault.NAME_TWICE: (("a", "1"), ("a", "2")),
    Fault.REPLICA_ALONE: REPLICA,
    Fault.CLUSTER_ALONE: CLUSTER,
    Fault.TOO_MANY_LABELS: tuple((f"many{i}", "v") for i in range(256)),
    Fault.LABEL_TOO_LONG: (("long", "x" * 256),),
    # 130 labels of 2 x 255 bytes: more than a record's 65,536, each of them allowed.
    Fault.TOO_LARGE: tuple((f"{i:03}".ljust(255, "n"), "v" * 255) for i in range(130)),
}

HELD = {Fault.OTHER_VALUE_HELD, Fault.OUT_OF_ORDER}  # the series is known
SCRAPER_LABELS = {Fault.REPLICA_ALONE, Fault.CLUSTER_ALONE}

CANNOT_MEET: dict[frozenset[Fault], str] = {
    frozenset(SCRAPER_LABELS): "both labels are no fault",
    frozenset({Fault.TOO_OLD, Fault.TOO_FAR_AHEAD}): "one time is not both",
    frozenset(HELD): "a value is held for the time, or none is",
    frozenset({Fault.BELOW_0, Fault.TOO_FAR_AHEAD}): "the clock would stand before 1970",
    frozenset({Fault.BELOW_0, Fault.OTHER_VALUE_HELD}): "no sample below 0 is ever written",
    **{
        frozenset({held, labels}): "a known series' labels have passed the rules about labels"
        for held in HELD
        for labels in (
            Fault.NAME_TWICE,
            Fault.NO_METRIC_NAME,
            Fault.TOO_MANY_LABELS,
            Fault.LABEL_TOO_LONG,
        )
    },
}

ALONE = [(fault,) for fault in Fault]
PAIRS = [pair for pair in combinations(Fault, 2) if frozenset(pair) not in CANNOT_MEET]
# From the rule after the scrapers' on: what an electing replica's sample can meet.
AFTER_THE_LEADER = {f for f in Fault if f.value > Fault.CLUSTER_ALONE.value}


def _named(faults: Iterable[Fault]) -> str:
    return "+".join(fault.name.lower() for fault in faults)


def _big_checks(count: int = 111) -> list[Check]:
    """Checks that fire at the first sample above 0, with decisions too large for one
    record: two entries each, and each entry holds the check's name, of the most bytes."""
    return [Check(f"{i:03}".ljust(255, "n"), {}, threshold=0.0) for i in range(count)]


def _refused(result: BatchResult) -> RefusalCode:
    """The code of a batch of one, which must be refused."""
    [(index, error)] = result.rejected
    assert index == 0
    assert (result.lsns, result.duplicates, result.not_leader) == ((None,), (), ())
    return refusal_code(error)


def _judged(faults: tuple[Fault, ...], scraper: Pairs = ()) -> RefusalCode:
    """The code of a sample with these faults, sent with the labels `scraper` too."""

    def _times() -> tuple[int, int]:
        """The wall clock and the sample's time."""
        if Fault.TOO_OLD in faults:
            return (1_000, -9_001) if Fault.BELOW_0 in faults else (100_000, 89_999)
        if Fault.TOO_FAR_AHEAD in faults:
            return 1_000, 1_101
        return 1_000, -1 if Fault.BELOW_0 in faults else 500

    now, time = _times()
    known = not HELD.isdisjoint(faults)
    # A known series is never too large itself, so there the decisions are.
    big_decisions = known and Fault.TOO_LARGE in faults
    pairs = (
        *(() if Fault.NO_METRIC_NAME in faults else NAME),
        *(p for f in faults if not (f is Fault.TOO_LARGE and known) for p in LABELS.get(f, ())),
        *scraper,
    )
    medium = MemoryMedium()
    if known:
        # Written before there was a scrapers' config or a retention, so that the
        # series and its sample can be there whatever the rules say of them now.
        stored = {name: value for name, value in pairs if (name, value) not in scraper[1:]}
        with_history = open_test_store(medium)
        later = time if Fault.OTHER_VALUE_HELD in faults else time + 100
        with_history.append(stored, later, 0.0)
        with_history.close()
    store = open_test_store(
        medium,
        _big_checks() if big_decisions else [],
        clock=lambda: now,
        retention=RETENTION,
        scrapers=SCRAPERS,
    )
    try:
        before = files(medium)
        try:
            labels = normalize_labels(pairs)
        except ValueError as error:
            return refusal_code(error)
        code = _refused(store.append_batch([(labels, time, 1.0)]))
        assert files(medium) == before
        return code
    finally:
        store.close()


def test_the_pairs_are_all_there() -> None:
    # 12 faults make 66 pairs. One dropped by mistake would not be missed otherwise.
    assert len(CANNOT_MEET) == 13
    assert len(PAIRS) == 53


@pytest.mark.parametrize("faults", ALONE + PAIRS, ids=_named)
def test_the_first_rule_that_applies_gives_the_code(faults: tuple[Fault, ...]) -> None:
    assert _judged(faults) == CODES[faults[0]]


@pytest.mark.parametrize(
    "faults", [f for f in ALONE + PAIRS if AFTER_THE_LEADER.issuperset(f)], ids=_named
)
def test_an_electing_sample_is_judged_in_the_same_order(faults: tuple[Fault, ...]) -> None:
    # Its unit starts with the leader change, which holds its time and both scraper
    # labels, before the series' definition. The page's order is not the unit's.
    assert _judged(faults, CLUSTER + REPLICA) == CODES[faults[0]]


@pytest.mark.parametrize("fault", sorted(AFTER_THE_LEADER, key=lambda f: f.value), ids=str)
def test_a_non_leaders_sample_is_accepted_whatever_a_later_rule_says(fault: Fault) -> None:
    medium = MemoryMedium()
    time = {Fault.TOO_OLD: 89_999, Fault.TOO_FAR_AHEAD: 100_101, Fault.BELOW_0: -1}.get(
        fault, 99_500 if fault is Fault.OUT_OF_ORDER else 100_000
    )
    store = open_test_store(medium, clock=lambda: 100_000, retention=RETENTION, scrapers=SCRAPERS)
    try:
        store.append(dict(NAME + CLUSTER + REPLICA), 100_000, 0.0)
        before = files(medium)
        labels = dict(NAME + LABELS.get(fault, ()) + CLUSTER + (("__replica__", "b"),))
        result = store.append_batch([(labels, time, 1.0)])
        assert (result.rejected, result.not_leader) == ((), (0,))
        assert files(medium) == before
    finally:
        store.close()


# --- the leader change of an electing sample ----------------------------------------
# Its strings are not a series' labels alone: the cluster is, the replica is not.


@pytest.mark.parametrize(
    ("cluster", "replica", "others", "time", "code"),
    [
        ("c" * 256, "a", (), 500, RefusalCode.LABEL_TOO_LONG),
        ("c" * 65_536, "a", (), 500, RefusalCode.LABEL_TOO_LONG),
        # The replica label is taken off before the labels are judged, so its length
        # is only a matter of room.
        ("eu", "r" * 65_535, (), 500, RefusalCode.TOO_LARGE),
        ("eu", "r" * 65_536, (), 500, RefusalCode.TOO_LARGE),
        ("eu", "r" * 65_536, (), -1, RefusalCode.TIME_OUT_OF_RANGE),
        ("eu", "r" * 65_536, (("long", "x" * 256),), 500, RefusalCode.LABEL_TOO_LONG),
    ],
    ids=[
        "cluster-over-a-label",
        "cluster-over-a-string",
        "replica-over-a-record",
        "replica-over-a-string",
        "replica-over-a-string-below-0",
        "replica-over-a-string-and-a-long-label",
    ],
)
def test_a_leader_change_the_log_cannot_hold(
    cluster: str, replica: str, others: Pairs, time: int, code: RefusalCode
) -> None:
    medium = MemoryMedium()
    store = open_test_store(medium, scrapers=SCRAPERS)
    try:
        before = files(medium)
        labels = dict(NAME + others + (("gregoreo_cluster", cluster), ("__replica__", replica)))
        assert _refused(store.append_batch([(labels, time, 1.0)])) == code
        assert files(medium) == before
    finally:
        store.close()


def test_a_replica_label_longer_than_a_label_may_be_elects() -> None:
    store = open_test_store(MemoryMedium(), scrapers=SCRAPERS)
    try:
        labels = dict(NAME + CLUSTER + (("__replica__", "r" * 256),))
        assert store.append_batch([(labels, 500, 1.0)]).rejected == ()
        defined = [
            r.event for r in events_from(log_of(store)) if isinstance(r.event, SeriesDefined)
        ]
        assert defined == [SeriesDefined(SeriesId(1), Labels.of(dict(NAME + CLUSTER)))]
    finally:
        store.close()


# --- the limits themselves --------------------------------------------------------------


def _of_size(total: int) -> dict[str, str]:
    """Labels whose first sample's unit takes `total` bytes in the log.

    A sample's entry is 25 bytes, a definition's 10 and its labels', each 2 and
    its name's and value's (event_log.py's layouts)."""
    labels = dict(NAME) | {f"{i:03}".ljust(255, "n"): "v" * 255 for i in range(127)}
    labels |= {"y": "v" * 255}
    room = total - 25 - 10 - sum(2 + len(n) + len(v) for n, v in labels.items())
    return labels | {"z": "v" * (room - 2 - 1)}


@pytest.mark.parametrize(
    ("allowed", "refused", "code"),
    [
        (
            (dict(NAME) | {f"l{i}": "v" for i in range(254)}, 0),
            (dict(NAME) | {f"l{i}": "v" for i in range(255)}, 0),
            RefusalCode.TOO_MANY_LABELS,
        ),
        (
            (dict(NAME) | {"n" * 255: "v"}, 0),
            (dict(NAME) | {"n" * 256: "v"}, 0),
            RefusalCode.LABEL_TOO_LONG,
        ),
        (
            (dict(NAME) | {"a": "v" * 255}, 0),
            (dict(NAME) | {"a": "v" * 256}, 0),
            RefusalCode.LABEL_TOO_LONG,
        ),
        (  # bytes are counted, not characters
            (dict(NAME) | {"a": "\u017c" * 127}, 0),
            (dict(NAME) | {"a": "\u017c" * 128}, 0),
            RefusalCode.LABEL_TOO_LONG,
        ),
        ((dict(NAME), 0), (dict(NAME), -1), RefusalCode.TIME_OUT_OF_RANGE),
        ((dict(NAME), 2**64 - 1), (dict(NAME), 2**64), RefusalCode.TIME_OUT_OF_RANGE),
    ],
    ids=["labels", "name", "value", "value-in-bytes", "time-0", "time-u64"],
)
def test_the_last_sample_allowed_and_the_first_refused(
    allowed: tuple[dict[str, str], int], refused: tuple[dict[str, str], int], code: RefusalCode
) -> None:
    store = open_test_store(MemoryMedium())
    try:
        assert _refused(store.append_batch([(*refused, 1.0)])) == code
        assert store.append_batch([(*allowed, 1.0)]).rejected == ()
        labels, time = allowed
        assert [r.event for r in events_from(log_of(store))][-2:] == [
            SeriesDefined(SeriesId(1), Labels.of(labels)),
            SampleAppended(SeriesId(1), Sample(time, 1.0)),
        ]
    finally:
        store.close()


@pytest.mark.parametrize("checks", [111, 112], ids=["ends-past", "starts-past"])
def test_decisions_that_do_not_fit_beside_their_sample(checks: int) -> None:
    # Two ways to be too large. A decision's entry also says how many bytes back its
    # sample is, in 16 bits: with one check more an entry starts past what
    # they can say, with one less the last only ends past the record.
    medium = MemoryMedium()
    store = open_test_store(medium, _big_checks(checks))
    try:
        store.append(dict(NAME), 1, 0.0)
        before = files(medium)
        assert _refused(store.append_batch([(dict(NAME), 2, 1.0)])) == RefusalCode.TOO_LARGE
        assert files(medium) == before
        # It was the decisions: a sample that causes none is written.
        assert store.append_batch([(dict(NAME), 2, 0.0)]).rejected == ()
    finally:
        store.close()


@pytest.mark.parametrize(
    ("last_name_bytes", "message"),
    [
        (253, "WAL - one sample's events exceed a record"),
        (254, "BACK 65536 is outside 1..65535"),
    ],
    ids=["at-65535", "at-65536"],
)
def test_the_farthest_a_decision_can_be_from_its_sample(last_name_bytes: int, message: str) -> None:
    # A known series' unit: the sample's 25 bytes, then each check's two entries, 45 and
    # 37 bytes and its name twice (decision_codec.py's layouts). 111 checks before the last
    # have names of 28,055 bytes together, so the last entry is
    # 25 + 111 * 82 + 2 * 28,055 + 45 + `last_name_bytes` from the sample.
    names = [f"{i:03}".ljust(253 if i < 83 else 252, "n") for i in range(111)]
    assert sum(map(len, names)) == 28_055
    names.append("z" * last_name_bytes)
    store = open_test_store(MemoryMedium(), [Check(name, {}, threshold=0.0) for name in names])
    try:
        store.append(dict(NAME), 1, 0.0)
        [(_, error)] = store.append_batch([(dict(NAME), 2, 1.0)]).rejected
        assert (refusal_code(error), str(error)) == (RefusalCode.TOO_LARGE, message)
    finally:
        store.close()


def test_a_record_of_samples_is_full_at_65_536_bytes() -> None:
    # Through the log's encoder: the labels of a series that the port takes leave more room
    # (tests/test_label_bound.py).
    def _unit(total: int) -> list[SeriesDefined | SampleAppended]:
        labels = Labels.of(_of_size(total))
        return [SeriesDefined(SeriesId(1), labels), SampleAppended(SeriesId(1), Sample(0, 1.0))]

    assert len(encode_events(_unit(65_536)).data) == 65_536
    with pytest.raises(TooLargeForTheLog, match=r"^WAL - one sample's events exceed a record$"):
        encode_events(_unit(65_537))


# --- the types, where the bytes are made ------------------------------------------------


@pytest.mark.parametrize(
    ("encode", "event", "refusal", "message"),
    [
        (
            encode_events,
            SeriesDefined(SeriesId(1), Labels.of({str(i): "v" for i in range(256)})),
            TooManyLabels,
            r"^too many labels$",
        ),
        (
            encode_events,
            SeriesDefined(SeriesId(1), Labels.of({"a": "x" * 256})),
            LabelTooLong,
            r"^label too long: 'x{256}'$",
        ),
        (
            encode_events,
            SampleAppended(SeriesId(1), Sample(-1, 0.0)),
            TimeOutOfRange,
            r"^sample can't be encoded: ",
        ),
        (
            encode_events,
            SeriesDefined(SeriesId(1), Labels.of(dict(LABELS[Fault.TOO_LARGE]))),
            TooLargeForTheLog,
            r"^WAL - one sample's events exceed a record$",
        ),
        (  # fits a record of the WAL, not one of the catalog, whose entry is 7 bytes longer
            LogWriter.encode,
            SeriesDefined(SeriesId(1), Labels.of(_of_size(65_536 + 25))),
            TooLargeForTheLog,
            r"^series definition too large for the catalog$",
        ),
    ],
    ids=["labels", "label", "time", "record", "catalog"],
)
def test_what_the_log_cannot_hold_has_a_type(
    encode: Callable[[list[SeriesDefined | SampleAppended]], object],
    event: SeriesDefined | SampleAppended,
    refusal: type[Exception],
    message: str,
) -> None:
    with pytest.raises(refusal, match=message):
        encode([event])


def test_a_decision_whose_count_does_not_fit_its_field() -> None:
    # COUNT is a u32 (decision_codec.py's layout). Through the log's encoder, not
    # a store: a count past the field takes 2**32 real samples in one window.
    def _encode(count: int) -> bytes:
        fired = SeriesPhaseChanged(
            "hot", "0" * 16, SeriesId(1), SeriesPhase.PENDING, SeriesPhase.FIRING, Window(1, count)
        )
        return encode_events([SampleAppended(SeriesId(1), Sample(2, 1.0)), fired]).data

    # After the sample's 25 bytes: TYPE, BACK, SERIES_ID, FROM, TO and SINCE, 21 bytes.
    assert _encode(2**32 - 1)[25 + 21 :][:4] == b"\xff" * 4
    with pytest.raises(TooLargeForTheLog, match=r"^decision can't be encoded: ") as refused:
        _encode(2**32)
    assert refusal_code(refused.value) == RefusalCode.TOO_LARGE


def test_the_largest_definition_the_catalog_holds() -> None:
    # Its entry there is the definition behind an LSN of 8 bytes: 65,536 in all, 7 more
    # than in the WAL, whose entry has a type of 1 byte.
    def _definition(catalog_entry: int) -> SeriesDefined:
        # `_of_size` counts the sample's 25 bytes and the type too, and no LSN.
        return SeriesDefined(SeriesId(1), Labels.of(_of_size(catalog_entry - 8 + 1 + 25)))

    assert len(LogWriter.encode([_definition(65_536)]).data) == 65_529
    with pytest.raises(TooLargeForTheLog, match=r"^series definition too large for the catalog$"):
        LogWriter.encode([_definition(65_537)])


@pytest.mark.parametrize(
    "refusal", [LabelTooLong, TooManyLabels, TimeOutOfRange, TooLargeForTheLog]
)
def test_a_refusal_of_the_log_is_a_value_error(refusal: type[Exception]) -> None:
    # What admission catches from the encoder: anything else ends the process.
    assert issubclass(refusal, ValueError)


# --- the codes of a bundle's refusals -----------------------------------------------------


def _codes_of_a_bundle() -> dict[int, str]:
    """The page's table of REFUSED: CODE, and what the same report gets when it is sent again."""
    page = PAGE.read_text(encoding="utf-8")
    _, header, rows = page.partition("\n| Code | Refusal | Reported again unchanged |\n")
    assert header, "the page has no such table"
    table, _, _ = rows.partition("\n\n")
    found = re.findall(r"^\| (\d+) \| [^|]+ \| ([^|]+) \|$", table, re.MULTILINE)
    assert len(found) == len(table.splitlines()) - 1  # each row but the line under the head
    return {int(code): again for code, again in found}


def test_the_page_says_what_a_bundle_reported_again_gets() -> None:
    again = _codes_of_a_bundle()
    assert {RefusalCode(code).name for code in again} == {
        "TOO_LARGE",
        "ANOTHER_IN_FORCE",
        "INVALID_CONTENT",
        "ENTITY_TWICE",
        "NO_ROOM",
        "ENDED_SINCE_READ",
        "ANOTHER_LOG",
    }
    # The other two, 12 and 18, are about room, which can change. The page promises no more:
    # room made by a removal is an end, and then the same first definition gets 19.
    refused_again = {code for code, told in again.items() if told.startswith("refused again")}
    assert refused_again == {15, 16, 17, 19, 20}


# --- an error that is no refusal ----------------------------------------------------------


@pytest.mark.parametrize(
    "error", [ValueError("x"), RuntimeError("x"), KeyError("x"), Exception("x")], ids=repr
)
def test_an_error_the_table_does_not_name_has_no_code(error: Exception) -> None:
    with pytest.raises(TypeError):
        refusal_code(error)


def test_an_empty_value_that_reached_the_store_has_no_code() -> None:
    # The page drops such a label before it judges anything, so the store's guard
    # only ever catches a bug in a path that skipped the rule (docs/adr/0037).
    store = open_test_store(MemoryMedium())
    try:
        [(_, error)] = store.append_batch([(dict(NAME) | {"a": ""}, 1, 1.0)]).rejected
        with pytest.raises(TypeError):
            refusal_code(error)
    finally:
        store.close()
