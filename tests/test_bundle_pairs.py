"""How many pairs of a check and a series one bundle's definitions may bring: 1,000,000
(docs/adr/0089).

A pair costs `ingest` a step and memory as the check begins, on its one thread, and at every
start again. So a bundle that would bring more is refused with the rest of the room, 18, before a
byte of it is written. What a refusal leaves as it was, with something in each corner of the
store, is in tests/test_report_bundle.py; the frame is in tests/test_port_bundles.py, and what the
command prints in tests/test_checks_cli.py.

What one record holds is asked before the pairs (12, then 18): it is worked out from the sizes
alone, and matching a check with the series is not. So a bundle that is too large costs no
matching, however many checks a client puts in it.

The real bound is held by checks that this release cannot run, which pass and are never built.
Everything else has a small bound (`at_most_pairs`).
"""

import re
import sys
import tempfile
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import override

import pytest
from hypothesis import currently_in_test_context, event, settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine

from gregoreo.facts.domain.bundle import Bundle, BundleRefusal
from gregoreo.facts.domain.checks import Check, canonical
from gregoreo.facts.domain.checks.definition import InvalidDefinition, check_of
from gregoreo.facts.domain.port import RefusalCode
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest.application import TimeSeriesStore, bundles
from gregoreo.ingest.application.config import Retention
from gregoreo.ingest.domain import defined_checks
from gregoreo.verify import verify_log
from tests.bundling import (
    accepted,
    at_most_pairs,
    bundle_of,
    change,
    end_of,
    in_force,
    on_disk,
)
from tests.drawn_definitions import up_of_size
from tests.drawn_types import initialize, rule
from tests.hypothesis_profiles import examples
from tests.reported_kinds import define, refused, remove
from tests.shard_starts import Lives, Shard
from tests.stores import log_of, open_test_store
from tests.uncollected import steps_of

type Matcher = Mapping[str, str]

TEMP, UP = {"__name__": "temp"}, {"__name__": "up"}
NO_ROOM = RefusalCode.NO_ROOM


def _check(name: str, matcher: Matcher, threshold: float = 0.5) -> bytes:
    return canonical(Check(name, dict(matcher), threshold))


def _refusals(store: TimeSeriesStore, *reports: Bundle.Report) -> tuple[BundleRefusal, ...]:
    answer = store.report_bundle(bundle_of(store, *reports))
    refusals = tuple(one for one in answer if isinstance(one, BundleRefusal))
    assert len(refusals) == len(answer), f"accepted: {answer}"
    return refusals


def _refused(store: TimeSeriesStore, *reports: Bundle.Report) -> list[tuple[int, int, int]]:
    """Place, code and LSN of each refusal."""
    return refused(_refusals(store, *reports))


def _reports(store: TimeSeriesStore, wanted: Mapping[str, bytes | None]) -> list[Bundle.Report]:
    """In this order: the definition of each name, or for None its removal, also of what is not in
    force. Each cites what is."""
    held = in_force(store)
    return [
        remove(name, held.get(name, 1))
        if definition is None
        else define(definition, held.get(name, 0))
        for name, definition in wanted.items()
    ]


@pytest.fixture
def lives() -> Lives:
    return Lives()


@pytest.fixture
def shard(tmp_path: Path, lives: Lives) -> Iterator[Shard]:
    """Three series of `temp`, on the hosts a, b and c, and one of `up`, on a. `held` is in force and
    takes the three, `gone` the one."""
    data = tmp_path / "shard"
    data.mkdir()
    with Shard(data) as shard:
        shard.start(None, lives)
        for host in "abc":
            shard.sample(1_000, 0.1, {**TEMP, "host": host})
        shard.sample(1_000, 0.1, {**UP, "host": "a"})
        change(shard.store, {"held": _check("held", TEMP), "gone": _check("gone", UP)})
        lives.made.clear()
        yield shard


# --- the bound itself ---------------------------------------------------------------------------


def _runs_nowhere(definition: bytes) -> Check:
    """As for a definition of another release: it is taken, and its check is out at once. So
    the pairs are counted, and none is made: a million cost some 270 MB."""
    raise InvalidDefinition(f"{len(definition)} bytes that nobody runs")


def test_a_million_pairs_pass_and_one_more_does_not() -> None:
    """200 checks that each take 5,000 series, and one that takes another."""
    assert bundles.MAX_NEW_PAIRS == 1_000_000
    many = [define(_check(f"c{n:03}", UP)) for n in range(200)]
    one = define(_check("one", {"__name__": "other"}))
    none = define(_check("none", {"__name__": "nobody"}))
    with open_test_store(MemoryMedium(), [], check_of=_runs_nowhere) as store:
        store.append_batch([({**UP, "host": f"h{n}"}, 1_000, 0.1) for n in range(5_000)])
        store.append({"__name__": "other"}, 1_000, 0.1)
        assert _refused(store, *many, one) == [(201, NO_ROOM, 0)]
        assert _refused(store, one, *many) == [(201, NO_ROOM, 0)]
        assert store.defined() == ()
        [refusal] = _refusals(store, *many, one)
        # As the other limits of the room are written: digits alone.
        assert " 1000000 pairs " in refusal.text
        accepted(store, *many, none)
        assert len(store.defined()) == len(store.quarantined) == 201


# --- what counts --------------------------------------------------------------------------------


@dataclass(frozen=True)
class Case:
    """A bundle as what each name is to be (None: removed), the pairs it brings, and the place of
    the report that is one too many when one pair less may come."""

    wanted: Mapping[str, bytes | None]
    pairs: int
    place: int


HELD = _check("held", TEMP)
CASES = {
    "a new check": Case({"a": _check("a", TEMP)}, 3, 1),
    "two, the last too many": Case({"a": _check("a", TEMP), "b": _check("b", UP)}, 4, 2),
    "the other way round": Case({"b": _check("b", UP), "a": _check("a", TEMP)}, 4, 2),
    "one that takes nothing after them": Case(
        {"b": _check("b", UP), "a": _check("a", TEMP), "z": _check("z", {"host": "z"})}, 4, 2
    ),
    "another threshold": Case({"held": _check("held", TEMP, 0.7)}, 3, 1),
    "another matcher, of fewer series": Case({"held": _check("held", UP)}, 1, 1),
    "another matcher, of more": Case({"gone": _check("gone", TEMP)}, 3, 1),
    "after what is so already": Case({"held": HELD, "b": _check("b", UP)}, 1, 2),
    "a removal takes none off": Case({"held": None, "b": _check("b", UP)}, 1, 2),
    "nor does one that comes later": Case({"b": _check("b", UP), "held": None}, 1, 1),
    "after a removal of nothing": Case({"never": None, "b": _check("b", UP)}, 1, 2),
    "all kinds": Case(
        {
            "held": _check("held", TEMP, 0.7),
            "never": None,
            "gone": None,
            "a": _check("a", {"host": "a"}),
            "z": _check("z", {"host": "z"}),
        },
        5,
        4,
    ),
    "a matcher of two labels": Case({"a": _check("a", {**TEMP, "host": "a"})}, 1, 1),
    "every series": Case({"a": _check("a", {})}, 4, 1),
    "one alert for all its series": Case(
        {"a": canonical(Check("a", TEMP, 0.5, independent_by=()))}, 3, 1
    ),
}


@pytest.mark.parametrize("case", CASES.values(), ids=CASES.keys())
def test_what_a_bundle_writes_brings_pairs(
    shard: Shard, lives: Lives, monkeypatch: pytest.MonkeyPatch, case: Case
) -> None:
    """Refused where one less may come, taken where just so many may. And so many are made: what
    is counted is what the checks that begin are told of."""
    reports = _reports(shard.store, case.wanted)
    before, state = on_disk(shard.data), shard.snapshot()
    at_most_pairs(monkeypatch, case.pairs - 1)
    for _ in range(2):  # a refused bundle uses nothing up
        assert _refused(shard.store, *reports) == [(case.place, NO_ROOM, 0)]
    assert (on_disk(shard.data), shard.snapshot(), lives.made) == (before, state, [])
    at_most_pairs(monkeypatch, case.pairs)
    accepted(shard.store, *reports)
    assert sum(len(check.told) for check in lives.made) == case.pairs


NOTHING_NEW: dict[str, Mapping[str, bytes | None]] = {
    "so already": {"held": HELD},
    "a removal": {"held": None},
    "a removal of nothing": {"never": None},
    "a check that takes no series": {"z": _check("z", {"host": "z"})},
    "labels that no one series has": {"z": _check("z", {**UP, "host": "b"})},
    "a value under another label": {"z": _check("z", {"host": "temp"})},
    "all of them": {"held": HELD, "gone": None, "never": None, "z": _check("z", {"job": "a"})},
}


@pytest.mark.parametrize("wanted", NOTHING_NEW.values(), ids=NOTHING_NEW.keys())
def test_what_brings_no_pair_passes_where_none_may_come(
    shard: Shard, monkeypatch: pytest.MonkeyPatch, wanted: Mapping[str, bytes | None]
) -> None:
    at_most_pairs(monkeypatch, 0)
    accepted(shard.store, *_reports(shard.store, wanted))
    # And the bound is there.
    assert _refused(shard.store, define(_check("b", UP))) == [(1, NO_ROOM, 0)]


def test_the_pairs_are_counted_from_the_definition_whoever_builds_its_check(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The one who builds the checks (`check_of`) is asked once for each life. Asked for the
    count too, it would build a check that no fact is ever given to."""
    built: list[bytes] = []

    def _noted(definition: bytes) -> Check:
        built.append(definition)
        return check_of(definition)

    a, b = _check("a", TEMP), _check("b", UP)
    with open_test_store(MemoryMedium(), [], check_of=_noted) as store:
        store.append_batch([({**TEMP, "host": host}, 1_000, 0.1) for host in "abc"])
        at_most_pairs(monkeypatch, 2)
        assert _refused(store, define(b), define(a)) == [(2, NO_ROOM, 0)]
        assert built == []
        at_most_pairs(monkeypatch, 3)
        accepted(store, define(b), define(a))
        assert built == [b, a]


def test_the_text_says_the_bound_and_what_may_help(
    shard: Shard, monkeypatch: pytest.MonkeyPatch
) -> None:
    at_most_pairs(monkeypatch, 2)
    [refusal] = _refusals(shard.store, define(_check("a", TEMP)))
    assert re.findall(r"\d+", refusal.text) == ["2"]
    assert "pairs" in refusal.text
    # The second is what helps where one check takes too many by itself.
    assert "fewer checks to a bundle, or a narrower matcher, may pass" in refusal.text
    # A longer one is cut on the wire.
    at_most_pairs(monkeypatch, 0)
    [refusal] = _refusals(shard.store, define(_check("n" * 255, TEMP)))
    assert len(refusal.text.encode()) <= 256


# --- its place among the refusals ---------------------------------------------------------------


def test_any_other_fault_is_told_alone(shard: Shard, monkeypatch: pytest.MonkeyPatch) -> None:
    """Told of the pairs first, a client would divide a bundle that has to be mended."""
    at_most_pairs(monkeypatch, 0)
    store = shard.store
    many = define(_check("a", TEMP))
    held = in_force(store)
    ended_after = end_of(store)
    [end] = change(store, {"gone": None})

    def _answered(bundle: Bundle) -> list[tuple[int, int, int]]:
        answer = store.report_bundle(bundle)
        return refused(tuple(one for one in answer if isinstance(one, BundleRefusal)))

    before = on_disk(shard.data)
    another = define(_check("held", TEMP, 0.7))
    assert _refused(store, many, another) == [(2, RefusalCode.ANOTHER_IN_FORCE, held["held"])]
    assert _refused(store, many, define(b"{")) == [(2, RefusalCode.INVALID_CONTENT, 0)]
    assert _refused(store, many, many) == [(2, RefusalCode.ENTITY_TWICE, 0)]
    since = bundle_of(store, many, read_up_to=ended_after)
    assert _answered(since) == [(1, RefusalCode.ENDED_SINCE_READ, end)]
    of_another = bundle_of(store, many, log_id=bytes(16))
    assert _answered(of_another) == [(1, RefusalCode.ANOTHER_LOG, 0)]
    beyond = bundle_of(store, many, read_up_to=end_of(store) + 1)
    assert _answered(beyond) == [(1, RefusalCode.ANOTHER_LOG, 0)]
    assert _refused(store, many) == [(1, NO_ROOM, 0)]
    assert on_disk(shard.data) == before


@pytest.mark.parametrize("limit", ["MAX_CHECKS", "MAX_DEFINITIONS_BYTES"])
def test_the_room_for_definitions_is_asked_first_and_one_refusal_told(
    shard: Shard, monkeypatch: pytest.MonkeyPatch, limit: str
) -> None:
    """Though the first report brings too many pairs already."""
    a, b = _check("a", TEMP), _check("b", TEMP)
    now = {
        "MAX_CHECKS": (2, 1),
        "MAX_DEFINITIONS_BYTES": (
            sum(len(entry.event.definition) for entry in shard.store.defined()),
            len(a),
        ),
    }
    held, one = now[limit]
    at_most_pairs(monkeypatch, 0)
    with monkeypatch.context() as patched:
        patched.setattr(defined_checks, limit, held + one)
        [refusal] = _refusals(shard.store, define(a), define(b))
        assert (refusal.place, refusal.code) == (2, NO_ROOM)
        assert re.findall(r"\d+", refusal.text) == [str(held + one)]
    assert _refused(shard.store, define(a), define(b)) == [(1, NO_ROOM, 0)]


def test_what_a_record_holds_is_asked_before_the_pairs(
    shard: Shard, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Though the first report brings too many pairs already, long before the record is full. One
    refusal is told: a client divides the bundle, and may then hear of the pairs."""
    at_most_pairs(monkeypatch, 2)
    # A name of 4 bytes makes a definition of 149, which takes 153 of the 65,524 there are.
    reports = [define(_check(f"c{n:03}", TEMP)) for n in range(429)]
    assert _refused(shard.store, *reports) == [(429, RefusalCode.TOO_LARGE, 0)]
    assert _refused(shard.store, *reports[:428]) == [(1, NO_ROOM, 0)]


# --- one bundle after another, while series come and go -----------------------------------------


def test_a_refused_bundle_passes_in_parts(shard: Shard, monkeypatch: pytest.MonkeyPatch) -> None:
    """The bound is of a bundle, not of the shard. The answers are those of a shard that was never
    asked for the whole."""
    at_most_pairs(monkeypatch, 6)
    a, b, c = (define(_check(name, TEMP)) for name in "abc")
    assert _refused(shard.store, a, b, c) == [(3, NO_ROOM, 0)]
    first = end_of(shard.store) + 29
    size = len(_check("a", TEMP)) + 4
    assert accepted(shard.store, a, b) == (first, first + size)
    second = end_of(shard.store) + 29
    assert accepted(shard.store, c) == (second,)
    # The whole of it again: all is so already.
    before = on_disk(shard.data)
    assert accepted(shard.store, a, b, c) == (first, first + size, second)
    assert on_disk(shard.data) == before
    fired = shard.sample(2_000, 0.9, {**TEMP, "host": "a"})
    assert {one[2] for one in shard.owed()} == {fired}
    assert len(shard.owed()) == 4  # and `held`


def test_a_repeat_is_answered_its_lsns_though_more_series_have_come(
    shard: Shard, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Its client lost the answer. Refused now, it would divide what is in force."""
    at_most_pairs(monkeypatch, 4)
    bundle = bundle_of(shard.store, define(_check("a", TEMP)), define(_check("b", UP)))
    lsns = shard.store.report_bundle(bundle)
    assert all(isinstance(one, int) for one in lsns)
    for host in "def":
        shard.sample(2_000, 0.1, {**TEMP, "host": host})
    before = on_disk(shard.data)
    assert shard.store.report_bundle(bundle) == lsns
    at_most_pairs(monkeypatch, 0)
    assert shard.store.report_bundle(bundle) == lsns
    assert on_disk(shard.data) == before
    # A new one is judged with the series there are now.
    at_most_pairs(monkeypatch, 4)
    assert _refused(shard.store, define(_check("c", TEMP))) == [(1, NO_ROOM, 0)]


def test_a_dropped_series_brings_no_pair_until_it_is_back(
    shard: Shard, monkeypatch: pytest.MonkeyPatch
) -> None:
    at_most_pairs(monkeypatch, 2)
    a, b = define(_check("a", TEMP)), define(_check("b", TEMP))
    assert _refused(shard.store, a) == [(1, NO_ROOM, 0)]
    assert len(shard.store.drop_series({**TEMP, "host": "a"}, "gone")) == 1
    accepted(shard.store, a)
    shard.sample(2_000, 0.1, {**TEMP, "host": "a"})
    assert _refused(shard.store, b) == [(1, NO_ROOM, 0)]


def test_a_series_whose_samples_are_gone_still_brings_a_pair(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A start holds no sample older than the TTL. The series is there all the same, and a check
    that begins takes it."""
    lives = Lives()
    with Shard(tmp_path, retention=Retention(1_000)) as shard:
        shard.now = 10_000
        shard.start()
        shard.sample(10_000, 0.1)
        shard.now = 100_000
        shard.start(None, lives)
        assert shard.store.latest(TEMP) == []
        at_most_pairs(monkeypatch, 0)
        assert _refused(shard.store, define(_check("a", TEMP))) == [(1, NO_ROOM, 0)]
        at_most_pairs(monkeypatch, 1)
        accepted(shard.store, define(_check("a", TEMP)))
        assert [len(check.told) for check in lives.made] == [1]


# --- a log is read as it is ---------------------------------------------------------------------


@pytest.mark.parametrize("segment_size", [64 << 20, 1], ids=["replayed", "from a snapshot"])
@pytest.mark.parametrize("full_read", [False, True], ids=["the hot tail", "every segment"])
@pytest.mark.parametrize("lowered", [False, True], ids=["more series since", "a lower bound"])
def test_a_log_over_the_bound_starts_as_ever(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    segment_size: int,
    *,
    full_read: bool,
    lowered: bool,
) -> None:
    """The bound is of the way in alone. A start that asked it would lock out a shard whose series
    grew, or whose bundle an earlier release took."""
    with Shard(tmp_path, segment_size=segment_size) as shard:
        shard.start()
        shard.sample(1_000, 0.1)
        at_most_pairs(monkeypatch, 2)
        lsns = accepted(shard.store, *(define(_check(name, TEMP)) for name in "ab"))
        for host in "bcd":
            shard.sample(2_000, 0.1, {**TEMP, "host": host})
        if lowered:
            at_most_pairs(monkeypatch, 0)
        before, state = on_disk(tmp_path), shard.snapshot()
        lives = Lives()
        shard.start(None, lives, full_read=full_read)
        assert (on_disk(tmp_path), shard.snapshot()) == (before, state)
        assert in_force(shard.store) == dict(zip("ab", lsns, strict=True))
        assert (shard.store.quarantined, shard.store.problems()) == ((), ())
        assert len(lives.made) == 2
        fired = shard.sample(3_000, 0.9, {**TEMP, "host": "d"})
        assert [one[1:3] for one in shard.owed()] == [("firing", fired)] * 2
        # What it holds is no news, and the next bundle is judged alone.
        assert accepted(shard.store, *(define(_check(name, TEMP)) for name in "ab")) == lsns
        assert _refused(shard.store, define(_check("c", TEMP))) == [(1, NO_ROOM, 0)]
        shard.stop()
        with DiskMedium(tmp_path, base_of, read_only=True) as medium:
            verify_log(medium)


@pytest.mark.parametrize("rounds", [0, 1, 2, 3])
def test_a_start_builds_every_check_that_the_hot_tail_defined_removed_ones_too(
    tmp_path: Path, rounds: int
) -> None:
    """Two checks of three series, defined and removed again and again. The start replays each round
    as it was, though nothing is left of it: six pairs a round, beside those in force. So a shard
    where bundles near the bound came and went starts for as long as all of them took. Accepted:
    a round leaves the hot tail with its segment, and is then built no more."""
    names = ("a", "b")
    removals = dict.fromkeys(names)
    definitions = {name: _check(name, TEMP) for name in names}

    def _built(shard: Shard) -> tuple[int, int]:
        """By a start: the checks, and the series that they were told of."""
        lives = Lives()
        shard.start(None, lives)
        return len(lives.made), sum(len(check.told) for check in lives.made)

    with Shard(tmp_path, segment_size=4096) as shard:
        shard.start()
        for host in "abc":
            shard.sample(1_000, 0.1, {**TEMP, "host": host})
        for _ in range(rounds):
            change(shard.store, definitions)
            change(shard.store, removals)
        change(shard.store, definitions)
        assert len(log_of(shard.store).segments()) == 1
        assert _built(shard) == (2 * rounds + 2, 6 * rounds + 6)
        # Two rolls on, no segment of the hot tail has a round. Those in force go on from their
        # sections in the snapshot, and are told of no series.
        for at in range(1_001, 10_000):
            if len(log_of(shard.store).segments()) == 3:
                break
            shard.sample(at, 0.1, {**TEMP, "host": "a"})
        assert _built(shard) == (2, 0)


# --- what counting costs ------------------------------------------------------------------------

BOTH = {**UP, "job": "api"}
"""Two labels, so that the length of no one posting is the answer."""


def _steps(act: Callable[[], object]) -> int:
    """Each turn of a loop and each call of a Python function."""
    events = sys.monitoring.events
    return steps_of(act, events.JUMP, events.PY_START, events.PY_RESUME)


def _counting(
    patched: pytest.MonkeyPatch, *, checks: int, series: int, bound: int, others: int = 0
) -> tuple[int, int]:
    """The steps of a bundle of `checks` checks that each take the same `series` series, beside
    `others` that they do not take; and the place that is refused, 0 if it is accepted."""
    at_most_pairs(patched, bound)
    reports = [define(_check(f"c{n:03}", BOTH)) for n in range(checks)]
    with open_test_store(MemoryMedium(), []) as store:
        store.append_batch(
            [({**BOTH, "host": f"h{n}"}, 1_000, 0.1) for n in range(series)]
            + [
                ({"__name__": "other", "job": "api", "host": f"o{n}"}, 1_000, 0.1)
                for n in range(others)
            ]
        )
        bundle = bundle_of(store, *reports)
        answers: list[Sequence[int | BundleRefusal]] = []
        steps = _steps(lambda: answers.append(store.report_bundle(bundle)))
    [answer] = answers
    refusals = tuple(one for one in answer if isinstance(one, BundleRefusal))
    if not refusals:
        return steps, 0
    [(place, code, _)] = refused(refusals)
    assert code == NO_ROOM
    return steps, place


def test_counting_stops_once_the_bound_is_passed(monkeypatch: pytest.MonkeyPatch) -> None:
    """The first check is too many, and the 49 behind it are not asked for. Each would be a walk
    over 1,000 series more."""

    def _of_the_series(checks: int) -> int:
        """The steps that the series cost, and not the reports."""
        many, place = _counting(monkeypatch, checks=checks, series=1_000, bound=0)
        assert place == 1
        few, place = _counting(monkeypatch, checks=checks, series=1, bound=0)
        assert place == 1
        return many - few

    assert _of_the_series(50) <= _of_the_series(1) + 1_000


def test_counting_asks_after_no_series_that_no_check_takes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Not though they share a label with those that are taken."""
    count = partial(_counting, monkeypatch, checks=10, series=20, bound=199)
    alone, beside = count(), count(others=5_000)
    assert alone[1] == beside[1] == 10
    assert beside == alone


def test_counting_costs_no_more_than_building(monkeypatch: pytest.MonkeyPatch) -> None:
    """The refused bundle was judged and counted to its last pair. The accepted one was too, and
    then built: that is at least as much again."""
    count = partial(_counting, monkeypatch, checks=10, series=200)
    counted, place = count(bound=1_999)
    assert place == 10
    built, place = count(bound=2_000)
    assert place == 0
    assert 2 * counted <= built


def test_a_bundle_that_no_record_holds_is_matched_with_no_series(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each check asks for two labels that half of the series have each, and none has both. So it
    brings no pair, no bound of pairs ends the walk, and the walk goes over half of the series:
    4,096 such checks held `ingest` for 27.5 s, to be refused for the record after all."""
    at_most_pairs(monkeypatch, 0)
    reports = [define(_check(f"c{n:03}", {"a": "1", "b": "1"})) for n in range(500)]

    def _refusing(series: int) -> int:
        with open_test_store(MemoryMedium(), []) as store:
            store.append_batch(
                [
                    ({"a": "1", "b": "2", "host": f"h{n}"}, 1_000, 0.1)
                    if n % 2
                    else ({"a": "2", "b": "1", "host": f"h{n}"}, 1_000, 0.1)
                    for n in range(series)
                ]
            )
            bundle = bundle_of(store, *reports)
            answers: list[Sequence[int | BundleRefusal]] = []
            steps = _steps(lambda: answers.append(store.report_bundle(bundle)))
        [[refusal]] = answers
        assert isinstance(refusal, BundleRefusal)
        assert refusal.code == RefusalCode.TOO_LARGE
        return steps

    assert _refusing(200) == _refusing(2)


# --- drawn histories ----------------------------------------------------------------------------

NAMES = ("a", "b", "c", "d")
SERIES = tuple({"__name__": name, "host": host} for name in ("temp", "up") for host in "xyz")
MATCHERS: tuple[dict[str, str], ...] = (
    {},
    TEMP,
    UP,
    {"host": "x"},
    {**TEMP, "host": "y"},
    {"host": "none"},
)
REACHED = {
    "accepted: just as many as may come",
    "accepted: some of it so already",
    "accepted: a redefinition",
    "refused: the pairs",
    "refused: the pairs, not at the last report",
    "refused: the pairs, with a removal beside them",
    "refused: another in force, and too many pairs",
    "refused: the record",
    "refused: the record, and too many pairs",
    "refused: another in force, and too much for a record",
    "a bundle after a drop",
    "a bundle after a roll",
    "a bundle after a start",
}


# Four of the greatest definitions, which no record holds. They take no series.
FILLERS = tuple(up_of_size(16_382).replace(b'"name":"up"', b'"name":"big%d"' % n) for n in range(4))


@dataclass(frozen=True)
class Asked:
    """What a client wants of one check: to take these series above this, or None, to be removed.
    `stale`: it names another fact than the one in force."""

    name: str
    matcher: int | None
    threshold: float = 0.5
    stale: bool = False


@dataclass(frozen=True)
class _Held:
    lsn: int
    definition: bytes


class PairsMachine(RuleBasedStateMachine):
    """Series that come and go, starts, and bundles, against a model that matches a check with a
    series by its own reading of the two."""

    def __init__(self) -> None:
        super().__init__()
        self._directory = tempfile.TemporaryDirectory()
        self._patched = pytest.MonkeyPatch()
        self.reached: set[str] = set()
        self.shard = Shard(Path(self._directory.name), segment_size=700)
        self.lives = Lives()
        self.shard.start(None, self.lives)
        self.now = 0
        self.series: list[dict[str, str]] = []
        self.held: dict[str, _Held] = {}
        self.bound = 0
        self._since: set[str] = set()
        self._segments = 1

    def _reach(self, moment: str) -> None:
        self.reached.add(moment)
        if currently_in_test_context():
            event(moment)

    @initialize(bound=st.integers(0, 8))
    def bounded(self, bound: int) -> None:
        """All six series are there. Drawn from none, most histories had too few for any bound."""
        self.sampled([*range(len(SERIES))])
        self.bound = bound
        at_most_pairs(self._patched, bound)

    @rule(which=st.lists(st.sampled_from(range(len(SERIES))), min_size=1, unique=True))
    def sampled(self, which: list[int]) -> None:
        self.now += 1
        for labels in (SERIES[n] for n in which):
            self.shard.sample(self.now, 0.1, labels)
            if labels not in self.series:
                self.series.append(labels)

    @rule(matcher=st.sampled_from(range(1, len(MATCHERS))))
    def dropped(self, matcher: int) -> None:
        going = self._taken(MATCHERS[matcher])
        assert len(self.shard.store.drop_series(MATCHERS[matcher], "drawn")) == len(going)
        self.series = [labels for labels in self.series if labels not in going]
        if going:
            self._since.add("a bundle after a drop")

    @rule()
    def started(self) -> None:
        self.lives = Lives()
        before = on_disk(self.shard.data)
        self.shard.start(None, self.lives)
        assert on_disk(self.shard.data) == before
        self._since.add("a bundle after a start")

    def _taken(self, matcher: Matcher) -> list[dict[str, str]]:
        return [
            labels
            for labels in self.series
            if all(labels.get(name) == value for name, value in matcher.items())
        ]

    @rule(
        asked=st.lists(
            st.builds(
                Asked,
                st.sampled_from(NAMES),
                st.none() | st.sampled_from(range(len(MATCHERS))),
                st.sampled_from((0.5, 0.7)),
                st.sampled_from((False,) * 9 + (True,)),
            ),
            min_size=1,
            max_size=len(NAMES),
            unique_by=lambda one: one.name,
        ),
        filled=st.sampled_from(("", "", "", "", "before", "after")),
    )
    def bundled(self, asked: list[Asked], filled: str = "") -> None:
        """`filled`: with the four that no record holds, before the others or after them."""
        reports: list[Bundle.Report] = []
        known: dict[int, int] = {}  # by its place, the LSN of what is so already
        stale: list[tuple[int, int, int]] = []
        brought: dict[int, int] = {}  # by its place, the pairs of a definition to be written
        written: dict[int, bytes | None] = {}
        sizes: dict[int, int] = {}  # by its place, the bytes that a fact takes in the record
        first = 1
        if filled == "before":
            reports.extend(map(define, FILLERS))
            sizes.update({place: 16_384 + 4 for place in range(1, 5)})
            first = 5
        for place, one in enumerate(asked, first):
            held = self.held.get(one.name)
            lsn = 0 if held is None else held.lsn
            if one.matcher is None:
                definition = None
                reports.append(remove(one.name, lsn + 1 if one.stale or not lsn else lsn))
                so_already = held is None
            else:
                definition = _check(one.name, MATCHERS[one.matcher], one.threshold)
                reports.append(define(definition, lsn + 1 if one.stale else lsn))
                so_already = held is not None and held.definition == definition
            if so_already:
                known[place] = lsn
            elif one.stale:
                stale.append((place, RefusalCode.ANOTHER_IN_FORCE, lsn))
            else:
                written[place] = definition
                if definition is None:
                    sizes[place] = len(one.name) + 30
                else:
                    sizes[place] = len(definition) + (4 if held is None else 12)
                if one.matcher is not None:
                    brought[place] = len(self._taken(MATCHERS[one.matcher]))
        if filled == "after":
            sizes.update({len(reports) + n: 16_384 + 4 for n in range(1, 5)})
            reports.extend(map(define, FILLERS))
        taken, full = 0, 0
        for place, size in sizes.items():
            taken += size
            if taken > 65_524 and not full:
                full = place
        total, over = 0, 0
        for place, pairs in brought.items():
            total += pairs
            if total > self.bound and not over:
                over = place
        if stale:
            expected = stale
        elif full:
            expected = [(full, RefusalCode.TOO_LARGE, 0)]
        else:
            expected = [(over, NO_ROOM, 0)] if over else []

        before, built = on_disk(self.shard.data), len(self.lives.made)
        answer = self.shard.store.report_bundle(bundle_of(self.shard.store, *reports))
        refusals = tuple(one for one in answer if isinstance(one, BundleRefusal))
        # A sample or a drop may have rolled the log.
        segments = len(log_of(self.shard.store).segments())
        if segments > self._segments:
            self._reach("a bundle after a roll")
        self._segments = segments
        for moment in self._since:
            self._reach(moment)
        self._since.clear()
        if expected:
            assert len(refusals) == len(answer), f"accepted, and not {expected}"
            assert refused(refusals) == expected
            assert on_disk(self.shard.data) == before
            assert len(self.lives.made) == built
            if stale and full:
                self._reach("refused: another in force, and too much for a record")
            if stale and over:
                self._reach("refused: another in force, and too many pairs")
            elif stale:
                pass
            elif full:
                self._reach("refused: the record")
                if over:
                    self._reach("refused: the record, and too many pairs")
            elif over:
                self._reach("refused: the pairs")
                if over < len(asked):
                    self._reach("refused: the pairs, not at the last report")
                if None in written.values():
                    self._reach("refused: the pairs, with a removal beside them")
        else:
            assert not refusals, refusals
            lsns = {n: lsn for n, lsn in enumerate(answer, 1) if isinstance(lsn, int)}
            assert {place: lsns[place] for place in known} == known
            assert [len(check.told) for check in self.lives.made[built:]] == [*brought.values()]
            if total and total == self.bound:
                self._reach("accepted: just as many as may come")
            if known and brought:
                self._reach("accepted: some of it so already")
            for place, definition in written.items():
                name = asked[place - 1].name
                if definition is None:
                    del self.held[name]
                    continue
                if name in self.held:
                    self._reach("accepted: a redefinition")
                self.held[name] = _Held(lsns[place], definition)
        assert in_force(self.shard.store) == {
            name: held.lsn for name, held in sorted(self.held.items())
        }

    @override
    def teardown(self) -> None:
        self._patched.undo()
        self.shard.stop()
        self._directory.cleanup()


PairsMachine.TestCase.settings = settings(
    max_examples=examples(100), stateful_step_count=20, deadline=None
)
test_bundles_over_drawn_histories = PairsMachine.TestCase


def test_a_walk_goes_through_every_moment() -> None:
    walk = PairsMachine()
    try:
        walk.bounded(3)
        walk.bundled([Asked("a", 1)])
        walk.bundled([Asked("a", 1), Asked("b", 2)])
        walk.bundled([Asked("a", 1, 0.7)])
        walk.bundled([Asked("c", 0), Asked("d", 5)])
        walk.bundled([Asked("b", None), Asked("c", 0)])
        walk.bundled([Asked("a", 1, 0.5, stale=True), Asked("c", 0)])
        walk.bundled([Asked("a", 1, 0.5, stale=True), Asked("c", 0)], "after")
        walk.bundled([Asked("c", 0)], "before")
        walk.dropped(4)
        walk.bundled([Asked("c", 0)])
        walk.started()
        walk.bundled([Asked("d", 0)])
        assert walk.reached == REACHED
    finally:
        walk.teardown()
