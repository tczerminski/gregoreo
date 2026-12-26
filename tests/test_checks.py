import dataclasses
import math
from collections.abc import Callable
from typing import Any

import pytest

from gregoreo.facts.domain import (
    DropReason,
    Labels,
    Recorded,
    Sample,
    SampleAppended,
    SeriesDefined,
    SeriesDropped,
    SeriesId,
)
from gregoreo.facts.domain.checks import (
    Alert,
    AlertTransition,
    Cause,
    Check,
    Duration,
    Samples,
    SeriesPhase,
    SeriesState,
)
from gregoreo.facts.domain.checks.phases import Window

OK, FIRING = Alert.State.OK, Alert.State.FIRING
PENDING = SeriesPhase.PENDING  # a series' phase: an alert is never pending
type Watched = Alert.State | SeriesPhase
"""A series as these tests watch it (`outward`)."""
CPU = {"__name__": "cpu"}


class Log:
    """Builds log entries with increasing LSNs, as the WAL would."""

    def __init__(self) -> None:
        self._lsn = 0

    def entry(self, event: SeriesDefined | SampleAppended | SeriesDropped) -> Recorded:
        entry = Recorded(self._lsn, event)
        self._lsn += 100
        return entry

    def define(self, series_id: int, **labels: str) -> Recorded:
        return self.entry(SeriesDefined(SeriesId(series_id), Labels.of(labels)))

    def sample(self, series_id: int, timestamp: int, value: float) -> Recorded:
        return self.entry(SampleAppended(SeriesId(series_id), Sample(timestamp, value)))


@dataclasses.dataclass(frozen=True)
class Move:
    """One series changing state: what evaluation decides, per series (gregoreo/facts/docs/checks.md).

    Series-level moves are internal to a check (its alerts are what it
    drains, tests/test_alerts.py), so these tests watch the series' states.
    """

    series_id: SeriesId
    from_state: Watched
    to_state: Watched
    lsn: int


def state_of(
    phase: SeriesPhase, since: int | None, count: int, last_seen: int
) -> SeriesState.Variant:
    """The variant of `phase`, from the edge table's columns: OK and FIRING
    have no window (since None, count 0), PENDING and RESOLVING one."""
    if phase is SeriesPhase.OK:
        return SeriesState.OK(last_seen)
    if phase is SeriesPhase.FIRING:
        return SeriesState.Firing(last_seen)
    assert since is not None
    if phase is SeriesPhase.PENDING:
        return SeriesState.Pending(Window(since, count), last_seen)
    return SeriesState.Resolving(Window(since, count), last_seen)


def outward(state: SeriesState.Variant) -> Watched:
    """A series as these tests watch it: PENDING while it waits out its
    debounce, else whether it fires (a RESOLVING series still does)."""
    if state.phase is SeriesPhase.PENDING:
        return PENDING
    return FIRING if state.firing else OK


def _state(check: Check, series: int) -> SeriesState.Variant:
    """The check's state of a series it holds."""
    state = check.state(SeriesId(series))
    assert state is not None, series
    return state


def feed(check: Check, *entries: Recorded) -> list[Move]:
    out: list[Move] = []
    for entry in entries:
        series_id: SeriesId | None = getattr(entry.event, "series_id", None)
        if series_id is None:
            check.apply(entry)
            continue
        before = check.state(series_id)
        check.apply(entry)
        after = check.state(series_id)
        if before is not None:
            assert after is not None
            if outward(after) != outward(before):
                out.append(Move(series_id, outward(before), outward(after), entry.lsn))
    check.drain()
    return out


def moves(transitions: list[Move]) -> list[tuple[Watched, Watched]]:
    return [(t.from_state, t.to_state) for t in transitions]


# --- Check -------------------------------------------------------


def test_threshold_debounce_is_measured_in_data_time() -> None:
    log = Log()
    check = Check("cpu_high", CPU, threshold=0.9, debounce=Duration(30))
    assert feed(check, log.define(1, __name__="cpu", host="a")) == []

    breach = log.sample(1, timestamp=100, value=0.95)
    assert feed(check, breach) == [Move(SeriesId(1), OK, PENDING, breach.lsn)]
    assert feed(check, log.sample(1, 110, 0.97)) == []  # held 10 < 30
    fired = log.sample(1, 130, 0.99)  # held 30 >= 30
    [transition] = feed(check, fired)
    assert (transition.from_state, transition.to_state, transition.lsn) == (
        PENDING,
        FIRING,
        fired.lsn,
    )
    assert feed(check, log.sample(1, 140, 0.99)) == []  # stays firing, no repeat

    resolved = log.sample(1, 150, 0.5)
    [transition] = feed(check, resolved)
    assert (transition.from_state, transition.to_state, transition.lsn) == (
        FIRING,
        OK,
        resolved.lsn,
    )


def test_threshold_counts_data_time_not_samples() -> None:
    log = Log()
    check = Check("cpu_high", CPU, threshold=0.9, debounce=Duration(30))
    feed(check, log.define(1, __name__="cpu"))
    assert moves(feed(check, log.sample(1, 100, 1.0))) == [(OK, PENDING)]
    # One sample later, but a long time later in data time.
    assert moves(feed(check, log.sample(1, 1_000, 1.0))) == [(PENDING, FIRING)]


def test_threshold_pending_resolves_and_debounce_starts_over() -> None:
    log = Log()
    check = Check("cpu_high", CPU, threshold=0.9, debounce=Duration(30))
    feed(check, log.define(1, __name__="cpu"))
    assert moves(feed(check, log.sample(1, 100, 1.0))) == [(OK, PENDING)]
    assert moves(feed(check, log.sample(1, 110, 0.1))) == [(PENDING, OK)]
    assert moves(feed(check, log.sample(1, 120, 1.0))) == [(OK, PENDING)]
    assert feed(check, log.sample(1, 140, 1.0)) == []  # 20 since the new breach
    assert moves(feed(check, log.sample(1, 150, 1.0))) == [(PENDING, FIRING)]


def test_threshold_without_duration_fires_immediately() -> None:
    log = Log()
    check = Check("cpu_high", CPU, threshold=0.9)
    feed(check, log.define(1, __name__="cpu"))
    assert moves(feed(check, log.sample(1, 100, 1.0))) == [(OK, FIRING)]
    assert moves(feed(check, log.sample(1, 110, 0.9))) == [(FIRING, OK)]  # equal is not above


def test_threshold_resolve_debounce_ignores_short_dips_and_resolves_after_long_ones() -> None:
    log = Log()
    check = Check("cpu_high", CPU, threshold=0.9, resolve_debounce=Duration(30))
    feed(check, log.define(1, __name__="cpu"))
    assert moves(feed(check, log.sample(1, 0, 1.0))) == [(OK, FIRING)]

    assert feed(check, log.sample(1, 10, 0.1)) == []  # below for 0
    assert feed(check, log.sample(1, 30, 0.1)) == []  # below for 20 < 30
    assert feed(check, log.sample(1, 35, 1.0)) == []  # back above: the dip is forgotten
    assert feed(check, log.sample(1, 40, 0.1)) == []  # below again, clock starts at 40
    assert feed(check, log.sample(1, 60, 0.1)) == []  # below for 20 < 30
    resolved = log.sample(1, 70, 0.1)  # below for 30 >= 30
    [transition] = feed(check, resolved)
    assert (transition.from_state, transition.to_state, transition.lsn) == (
        FIRING,
        OK,
        resolved.lsn,
    )


def test_threshold_resolve_debounce_does_not_delay_leaving_pending() -> None:
    log = Log()
    check = Check(
        "cpu_high", CPU, threshold=0.9, debounce=Duration(30), resolve_debounce=Duration(30)
    )
    feed(check, log.define(1, __name__="cpu"))
    assert moves(feed(check, log.sample(1, 0, 1.0))) == [(OK, PENDING)]
    assert moves(feed(check, log.sample(1, 10, 0.1))) == [(PENDING, OK)]


def test_threshold_gap_restarts_the_firing_debounce() -> None:
    log = Log()
    check = Check("cpu_high", CPU, threshold=0.9, debounce=Duration(30), max_gap=60)
    feed(check, log.define(1, __name__="cpu"))
    assert moves(feed(check, log.sample(1, 0, 1.0))) == [(OK, PENDING)]
    # 100 > max_gap of silence: what happened in between is unknown, so the
    # clock restarts here instead of counting the silence as "above".
    assert feed(check, log.sample(1, 100, 1.0)) == []  # PENDING, since = 100
    assert feed(check, log.sample(1, 120, 1.0)) == []  # held 20 < 30
    assert moves(feed(check, log.sample(1, 130, 1.0))) == [(PENDING, FIRING)]


def test_threshold_gap_restarts_the_resolve_debounce() -> None:
    log = Log()
    check = Check("cpu_high", CPU, threshold=0.9, resolve_debounce=Duration(30), max_gap=60)
    feed(check, log.define(1, __name__="cpu"))
    assert moves(feed(check, log.sample(1, 0, 1.0))) == [(OK, FIRING)]
    assert feed(check, log.sample(1, 10, 0.1)) == []  # dip starts at 10
    assert feed(check, log.sample(1, 100, 0.1)) == []  # gap: dip restarts at 100
    assert feed(check, log.sample(1, 120, 0.1)) == []  # below for 20 < 30
    assert moves(feed(check, log.sample(1, 130, 0.1))) == [(FIRING, OK)]


def test_threshold_gap_never_changes_state_by_itself() -> None:
    log = Log()
    check = Check("cpu_high", CPU, threshold=0.9, max_gap=60)
    assert moves(feed(check, log.define(1, __name__="cpu"), log.sample(1, 0, 1.0))) == [
        (OK, FIRING)
    ]
    assert feed(check, log.sample(1, 1_000, 1.0)) == []  # FIRING stays FIRING
    assert _state(check, 1).firing


def test_threshold_gap_is_per_series() -> None:
    log = Log()
    check = Check("cpu_high", CPU, threshold=0.9, debounce=Duration(30), max_gap=60)
    feed(check, log.define(1, __name__="cpu", host="a"), log.define(2, __name__="cpu", host="b"))
    feed(check, log.sample(1, 0, 1.0))
    for ts in range(10, 100, 10):  # host b keeps reporting; host a goes quiet
        feed(check, log.sample(2, ts, 0.1))
    assert feed(check, log.sample(1, 100, 1.0)) == []  # gap for host a: still PENDING
    state = check.state(SeriesId(1))
    assert isinstance(state, SeriesState.Pending)
    assert state.window.since == 100


# Every edge of the series phase machine, as (phase, since, count) -> sample -> (phase, since, count).
# Defaults: debounce 30 ms, resolve_debounce 20 ms, max_gap 60; the previous sample was at 100.
# `count` is the number of samples in the running window, this one included.
P = SeriesPhase
S3, S2 = {"debounce": Samples(3)}, {"resolve_debounce": Samples(2)}
LONG = {"debounce": Duration(10**9)}  # a window that never holds long enough
MAX = 2**32 - 1  # the most samples a window counts (COUNT is a u32)
# A table: keep the columns lined up.
# fmt: off
EDGES = [
    # from      since cnt  ts   value  to           since cnt  check overrides     why
    (P.OK,        None, 0, 110, 1.0, P.PENDING,    110,  1, {},                  "breach starts the clock"),
    (P.OK,        None, 0, 110, 1.0, P.FIRING,     None, 0, {"debounce": None}, "no debounce: fire at once"),
    (P.OK,        None, 0, 110, 0.1, P.OK,         None, 0, {},                  "still fine"),
    (P.PENDING,   90,   1, 110, 1.0, P.PENDING,    90,   2, {},                  "held 20 < 30"),
    (P.PENDING,   80,   1, 110, 1.0, P.FIRING,     None, 0, {},                  "held 30 >= 30"),
    (P.PENDING,   0,    5, 200, 1.0, P.PENDING,    200,  1, {},                  "gap restarts the clock"),
    (P.PENDING,   90,   1, 110, 0.1, P.OK,         None, 0, {},                  "breach ends"),
    (P.FIRING,    None, 0, 110, 1.0, P.FIRING,     None, 0, {},                  "still firing"),
    (P.FIRING,    None, 0, 110, 0.1, P.RESOLVING,  110,  1, {},                  "dip starts the clock"),
    (P.FIRING,    None, 0, 110, 0.1, P.OK,         None, 0, {"resolve_debounce": None}, "no debounce: resolve at once"),
    (P.RESOLVING, 100,  1, 110, 1.0, P.FIRING,     None, 0, {},                  "dip forgotten"),
    (P.RESOLVING, 100,  1, 110, 0.1, P.RESOLVING,  100,  2, {},                  "below 10 < 20"),
    (P.RESOLVING, 90,   1, 110, 0.1, P.OK,         None, 0, {},                  "below 20 >= 20"),
    (P.RESOLVING, 0,    5, 200, 0.1, P.RESOLVING,  200,  1, {},                  "gap restarts the clock"),
    # The same machine, counting samples instead of time.
    (P.OK,        None, 0, 110, 1.0, P.PENDING,    110,  1, S3,                  "breach is sample 1 of 3"),
    (P.PENDING,   0,    1, 110, 1.0, P.PENDING,    0,    2, S3,                  "sample 2 < 3, however long held"),
    (P.PENDING,   90,   2, 110, 1.0, P.FIRING,     None, 0, S3,                  "sample 3 >= 3"),
    (P.PENDING,   0,    2, 200, 1.0, P.PENDING,    200,  1, S3,                  "gap restarts the count"),
    (P.PENDING,   90,   2, 110, 0.1, P.OK,         None, 0, S3,                  "below breaks the count"),
    (P.FIRING,    None, 0, 110, 0.1, P.RESOLVING,  110,  1, S2,                  "dip is sample 1 of 2"),
    (P.RESOLVING, 100,  1, 110, 0.1, P.OK,         None, 0, S2,                  "sample 2 >= 2"),
    (P.RESOLVING, 0,    1, 200, 0.1, P.RESOLVING,  200,  1, S2,                  "gap restarts the dip count"),
    (P.RESOLVING, 100,  1, 110, 1.0, P.FIRING,     None, 0, S2,                  "above forgets the dip count"),
    # Boundaries.
    (P.PENDING,   0,    1, 160, 1.0, P.PENDING,    0,    2, S3,                  "a silence of exactly max_gap is no gap"),
    (P.PENDING,   0,  MAX, 110, 1.0, P.PENDING,    0,  MAX, LONG,                "count saturates under a duration"),
]
# fmt: on


@pytest.mark.parametrize(
    (
        "from_phase",
        "since",
        "count",
        "ts",
        "value",
        "to_phase",
        "to_since",
        "to_count",
        "overrides",
    ),
    [edge[:9] for edge in EDGES],
    ids=[f"{e[0].name}->{e[5].name}: {e[9]}" for e in EDGES],
)
def test_series_phase_machine_edge(
    from_phase: SeriesPhase,
    since: int | None,
    count: int,
    ts: int,
    value: float,
    to_phase: SeriesPhase,
    to_since: int | None,
    to_count: int,
    overrides: dict[str, Any],
) -> None:
    params: dict[str, Any] = {
        "threshold": 0.9,
        "debounce": Duration(30),
        "resolve_debounce": Duration(20),
        "max_gap": 60,
    } | overrides
    check = Check("cpu_high", CPU, **params)
    before = state_of(from_phase, since, count, last_seen=100)
    after = check.evaluate(before, Sample(ts, value))
    assert after == state_of(to_phase, to_since, to_count, ts)
    # Every state evaluate makes is one the snapshot codec keeps exactly.
    assert SeriesState.decode(SeriesState.encode(after)) == after


def test_threshold_resolving_is_still_firing_from_outside() -> None:
    window = Window(0, 1)
    assert SeriesState.Resolving(window, 0).firing
    states: list[SeriesState.Variant] = [
        SeriesState.OK(),
        SeriesState.Pending(window, 0),
        SeriesState.Firing(0),
        SeriesState.Resolving(window, 0),
    ]
    assert {outward(s) for s in states} == {OK, PENDING, FIRING}


# --- What every check gets from Check.apply ----------------------------------


def test_matcher_picks_up_series_defined_after_the_check_and_ignores_others() -> None:
    log = Log()
    check = Check("cpu_high", CPU, threshold=0.9)
    entries = [
        log.define(1, __name__="cpu", host="a"),
        log.define(2, __name__="mem", host="a"),
        log.sample(1, 1, 1.0),
        log.sample(2, 1, 1.0),
        log.define(3, __name__="cpu", host="b"),  # appears later, no reload
        log.sample(3, 2, 1.0),
    ]
    transitions = feed(check, *entries)
    assert [t.series_id for t in transitions] == [1, 3]
    assert check.state(SeriesId(2)) is None


def test_two_checks_on_the_same_data_are_independent() -> None:
    log = Log()
    high = Check("cpu_high", CPU, threshold=0.9)
    very_high = Check("cpu_very_high", CPU, threshold=0.99)
    flapping = Check("cpu_flapping", CPU, threshold=0.9, debounce=Samples(2))
    entries = [log.define(1, __name__="cpu"), log.sample(1, 1, 0.95), log.sample(1, 2, 0.95)]
    for entry in entries:
        for check in (high, very_high, flapping):
            check.apply(entry)

    assert [t.check for t in high.drain()] == ["cpu_high"]
    assert very_high.drain() == []
    assert [t.check for t in flapping.drain()] == ["cpu_flapping"]
    assert high.drain() == []  # draining empties only that check's outbox


def test_unknown_event_types_are_ignored() -> None:
    @dataclasses.dataclass(frozen=True)
    class SeriesDeleted:
        series_id: SeriesId

    log = Log()
    check = Check("cpu_high", CPU, threshold=0.9)
    feed(check, log.define(1, __name__="cpu"), log.sample(1, 1, 1.0))
    before = check.states()

    unknown: Any = SeriesDeleted(SeriesId(1))  # no kind of the log's: typed as none
    assert feed(check, Recorded(10_000, unknown)) == []
    assert check.states() == before


def test_check_state_is_plain_data() -> None:
    log = Log()
    check = Check("cpu_high", CPU, threshold=0.9, debounce=Duration(30))
    feed(check, log.define(1, __name__="cpu"), log.sample(1, 100, 1.0))
    state = _state(check, 1)
    # A PENDING series holds its window and when it was last seen, nothing
    # more: its phase is the variant's, not a field.
    assert isinstance(state, SeriesState.Pending)
    assert dataclasses.asdict(state) == {
        "window": {
            "since": 100,
            "count": 1,
        },
        "last_seen": 100,
    }


# --- NaN means no data ---------------------------------------------------------

NAN = math.nan


def test_nan_while_firing_does_not_start_resolving() -> None:
    log = Log()
    check = Check("cpu_high", CPU, threshold=0.9)  # no resolve_debounce
    feed(check, log.define(1, __name__="cpu"), log.sample(1, 0, 1.0))
    before = check.state(SeriesId(1))
    assert feed(check, log.sample(1, 10, NAN)) == []
    assert check.state(SeriesId(1)) == before  # phase, clocks and last_seen untouched


def test_nan_while_pending_neither_advances_nor_resets_the_clock() -> None:
    log = Log()
    check = Check("cpu_high", CPU, threshold=0.9, debounce=Duration(30))
    feed(check, log.define(1, __name__="cpu"), log.sample(1, 0, 1.0))
    before = check.state(SeriesId(1))
    assert feed(check, log.sample(1, 40, NAN)) == []  # 40 >= 30, yet no decision
    assert check.state(SeriesId(1)) == before
    assert moves(feed(check, log.sample(1, 45, 1.0))) == [(PENDING, FIRING)]  # clock kept from 0


def test_long_nan_stretch_counts_as_silence_for_the_gap_rule() -> None:
    log = Log()
    check = Check("cpu_high", CPU, threshold=0.9, debounce=Duration(30), max_gap=60)
    feed(check, log.define(1, __name__="cpu"), log.sample(1, 0, 1.0))
    for ts in (50, 100, 150):  # each NaN is < max_gap after the previous one
        feed(check, log.sample(1, ts, NAN))
    assert feed(check, log.sample(1, 160, 1.0)) == []  # 160 since the last real sample: gap
    assert check.state(SeriesId(1)) == SeriesState.Pending(Window(160, 1), 160)


# --- Configuration --------------------------------------------------------


@pytest.mark.parametrize(
    ("longest", "over", "size"),
    [
        ("n" * 255, "n" * 256, 256),
        ("n" * 255, "n" * 1_000, 1_000),
        # In bytes, not in characters: the last one lies across the bound.
        ("é" * 127 + "n", "é" * 128, 256),
        ("n" * 252 + "€", "n" * 253 + "€", 256),
        ("n" * 251 + "😀", "n" * 254 + "😀", 258),
    ],
)
def test_a_name_over_255_bytes_is_refused(longest: str, over: str, size: int) -> None:
    # The port has no room for more (CHECK), so its alerts could never be reported as sent.
    assert Check(longest, CPU, threshold=0.9).name == longest
    with pytest.raises(ValueError, match=f"^a check's name has .* 255 .* this one has {size}$"):
        Check(over, CPU, threshold=0.9)


def test_a_name_is_judged_before_the_check_s_other_rules() -> None:
    with pytest.raises(ValueError, match=r"^a check's name has at most 255 bytes .* has 256$"):
        Check("n" * 256, CPU, threshold=math.nan, max_gap=0, independent_by="host")


@pytest.mark.parametrize("name", ["\ud800", "a\udfff", "\udc00" * 300])
def test_a_name_that_is_not_unicode_text_is_refused(name: str) -> None:
    # Half of a surrogate pair has no UTF-8, so no record and no frame could name the check.
    with pytest.raises(ValueError, match="surrogate"):
        Check(name, CPU, threshold=0.9)


@pytest.mark.parametrize(
    ("make", "reason"),
    [
        (
            lambda: Check("c", CPU, threshold=0.9, debounce=Duration(-1)),
            "a duration must be at least 1 ms",
        ),
        (
            lambda: Check("c", CPU, threshold=0.9, resolve_debounce=Duration(-1)),
            "a duration must be at least 1 ms",
        ),
        (lambda: Check("c", CPU, threshold=0.9, max_gap=0), "max_gap must be positive"),
        (lambda: Check("c", CPU, threshold=math.nan), "a finite number, not nan"),
        (lambda: Check("c", CPU, threshold=math.inf), "a finite number, not inf"),
        (lambda: Check("c", CPU, threshold=-math.inf), "a finite number, not -inf"),
    ],
    ids=[
        "negative debounce",
        "negative resolve_debounce",
        "zero max_gap",
        # Built in code, not only from config (which refuses them too): a NaN
        # threshold never fires, an infinite one never or always does.
        "threshold NaN",
        "threshold inf",
        "threshold -inf",
    ],
)
def test_a_check_that_could_never_behave_is_refused_when_configured(
    make: Callable[[], Check], reason: str
) -> None:
    with pytest.raises(ValueError, match=reason):
        make()


def test_a_finite_threshold_of_any_number_type_is_accepted() -> None:
    assert Check("c", CPU, threshold=1).threshold == 1
    assert Check("c", CPU, threshold=-0.5).threshold == -0.5


# --- Dropping series (docs/adr/0030) ------------------------------------------


def _drop(lsn: int, at: int, *ids: int) -> Recorded:
    return Recorded(
        lsn, SeriesDropped(tuple(SeriesId(i) for i in ids), DropReason.OPERATOR, "", at)
    )


def _firing(check: Check, log: Log, ids_and_labels: list[tuple[int, dict[str, str]]]) -> None:
    """Define each series and feed it a sample above the threshold (no debounce)."""
    for series_id, labels in ids_and_labels:
        check.apply(log.define(series_id, **labels))
        check.apply(log.sample(series_id, 1, 1.0))
    check.drain()


def test_dropping_the_last_firing_series_closes_its_alert_with_the_drop_as_cause() -> None:
    log = Log()
    check = Check("cpu_high", CPU, threshold=0.9)
    _firing(check, log, [(1, {"__name__": "cpu", "h": "a"})])
    check.apply(log.define(2, __name__="cpu", h="b"))
    check.apply(log.sample(2, 1, 0.1))
    check.drain()
    check.apply(_drop(500, 1234, 1))
    assert check.drain() == [
        AlertTransition(
            "cpu_high",
            check.version,
            Labels(()),
            FIRING,
            OK,
            500,
            1234,
            SeriesId(1),
            Labels.of({"__name__": "cpu", "h": "a"}),
            None,
            Cause.SERIES_DROPPED,
        )
    ]
    assert check.states().keys() == {SeriesId(2)}  # b stays, a left every table
    assert [a.state for a in check.alerts()] == [OK]


def test_dropping_one_of_two_firing_series_sends_nothing() -> None:
    log = Log()
    check = Check("cpu_high", CPU, threshold=0.9)
    _firing(check, log, [(1, {"__name__": "cpu", "h": "a"}), (2, {"__name__": "cpu", "h": "b"})])
    check.apply(_drop(500, 1, 1))
    assert check.drain() == []
    assert [a.state for a in check.alerts()] == [FIRING]
    check.apply(_drop(600, 2, 2))  # the second one is the last out
    assert [(t.series_id, t.lsn) for t in check.drain()] == [(2, 600)]
    assert check.alerts() == []  # no series left, no alert


def test_dropping_both_firing_series_of_a_group_in_one_record_closes_it_once() -> None:
    log = Log()
    check = Check("cpu_high", CPU, threshold=0.9)
    _firing(check, log, [(1, {"__name__": "cpu", "h": "a"}), (2, {"__name__": "cpu", "h": "b"})])
    check.apply(_drop(500, 1, 1, 2))
    assert [t.series_id for t in check.drain()] == [2]  # the last one out names it


def test_dropping_a_pending_series_sends_nothing() -> None:
    log = Log()
    check = Check("cpu_high", CPU, threshold=0.9, debounce=Duration(1000))
    check.apply(log.define(1, __name__="cpu"))
    check.apply(log.sample(1, 1, 1.0))
    assert _state(check, 1).phase is not SeriesPhase.OK
    check.apply(_drop(500, 1, 1))
    assert check.drain() == []
    assert check.states() == {}


def test_one_drop_of_two_groups_closes_each_once_in_id_order() -> None:
    log = Log()
    check = Check("cpu_high", CPU, threshold=0.9, independent_by=["c"])
    _firing(
        check,
        log,
        [
            (1, {"__name__": "cpu", "c": "y"}),
            (2, {"__name__": "cpu", "c": "x"}),
            (3, {"__name__": "cpu", "c": "x"}),
        ],
    )
    check.apply(_drop(500, 7, 1, 2, 3))
    assert [(t.series_id, t.group, t.timestamp) for t in check.drain()] == [
        (1, Labels.of({"c": "y"}), 7),
        (3, Labels.of({"c": "x"}), 7),
    ]
    assert check.alerts() == []


def test_a_check_ignores_a_drop_of_series_it_does_not_track() -> None:
    log = Log()
    check = Check("cpu_high", CPU, threshold=0.9)
    _firing(check, log, [(1, {"__name__": "cpu"})])
    before = check.states()
    check.apply(_drop(500, 1, 7, 8))
    assert check.drain() == []
    assert check.states() == before


def test_transition_cause_and_value_agree() -> None:
    def make(value: float | None, cause: Cause, to: Alert.State = OK) -> AlertTransition:
        frm = FIRING if to is OK else OK
        return AlertTransition(
            "c", "v", Labels(()), frm, to, 1, 1, SeriesId(1), Labels(()), value, cause
        )

    make(1.0, Cause.SAMPLE)
    make(None, Cause.CHECK_DEFINED)
    make(None, Cause.SERIES_DROPPED)
    with pytest.raises(ValueError, match="a value is there exactly when a sample decided"):
        make(None, Cause.SAMPLE)
    with pytest.raises(ValueError, match="a value is there exactly when a sample decided"):
        make(1.0, Cause.CHECK_DEFINED)
    with pytest.raises(ValueError, match="a value is there exactly when a sample decided"):
        make(1.0, Cause.SERIES_DROPPED)
    with pytest.raises(ValueError, match="a dropped series closes an alert, it can't open one"):
        make(None, Cause.SERIES_DROPPED, to=FIRING)


# --- The debounce value ----------------------------------------------------


@pytest.mark.parametrize(
    ("make", "reason"),
    [
        (lambda: Samples(0), "a sample count must be at least 1"),
        (lambda: Samples(-1), "a sample count must be at least 1"),
        (lambda: Duration(0), "a duration must be at least 1 ms"),
        (lambda: Duration(-5), "a duration must be at least 1 ms"),
    ],
)
def test_debounce_values_refuse_non_positive(
    make: Callable[[], Samples | Duration], reason: str
) -> None:
    with pytest.raises(ValueError, match=reason):
        make()


def test_a_sample_count_a_window_could_never_reach_is_refused() -> None:
    # A window's count saturates at the largest u32: a larger n never fires.
    assert Samples(2**32 - 1).n == 2**32 - 1
    with pytest.raises(ValueError, match="at most"):
        Samples(2**32)


def test_a_duration_debounce_waits_in_data_time_to_fire_and_to_resolve() -> None:
    # 30 ms above to fire, 20 ms below to resolve, measured between sample timestamps.
    check = Check(
        "cpu_high", CPU, threshold=0.9, debounce=Duration(30), resolve_debounce=Duration(20)
    )
    log = Log()
    moves_seen = feed(
        check,
        log.define(1, __name__="cpu"),
        log.sample(1, 0, 1.0),
        log.sample(1, 20, 1.0),  # held 20 < 30: still pending
        log.sample(1, 30, 1.0),  # held 30: fires
        log.sample(1, 40, 0.1),  # dip starts the clock
        log.sample(1, 50, 0.1),  # below 10 < 20: still firing
        log.sample(1, 60, 0.1),  # below 20: resolves
    )
    assert moves(moves_seen) == [(OK, PENDING), (PENDING, FIRING), (FIRING, OK)]


def test_definition_names_the_debounce_form() -> None:
    assert Check("c", {}, 1.0, debounce=Duration(30_000)).definition()["debounce"] == {"ms": 30_000}
    assert Check("c", {}, 1.0, resolve_debounce=Samples(3)).definition()["resolve_debounce"] == {
        "samples": 3
    }
    plain = Check("c", {}, 1.0).definition()
    assert plain["debounce"] is None
    assert plain["resolve_debounce"] is None


# --- Counting samples --------------------------------------------------------

ABOVE, BELOW = 1.0, 0.1


def _one_series(check: Check) -> Log:
    log = Log()
    feed(check, log.define(1, __name__="cpu"))
    return log


def _phases(check: Check, log: Log, *samples: tuple[int, float]) -> list[Watched]:
    """The public state of series 1 after each (timestamp, value)."""
    out: list[Watched] = []
    for ts, value in samples:
        feed(check, log.sample(1, ts, value))
        out.append(outward(_state(check, 1)))
    return out


def test_samples_debounce_fires_on_the_nth_consecutive_sample() -> None:
    check = Check("cpu_high", CPU, threshold=0.9, debounce=Samples(3))
    log = _one_series(check)
    assert _phases(check, log, (1, ABOVE), (2, ABOVE), (3, ABOVE)) == [PENDING, PENDING, FIRING]


def test_samples_debounce_breaks_on_a_sample_below() -> None:
    check = Check("cpu_high", CPU, threshold=0.9, debounce=Samples(3))
    log = _one_series(check)
    values = [ABOVE, ABOVE, BELOW, ABOVE, ABOVE, ABOVE]
    assert _phases(check, log, *enumerate(values, 1)) == [
        PENDING,
        PENDING,
        OK,  # the window is broken: counting starts over at the next sample above
        PENDING,
        PENDING,
        FIRING,
    ]


def test_samples_one_fires_on_the_first_sample() -> None:
    # Samples(1) is "the breach itself is enough": the same as no debounce.
    counted = Check("cpu_high", CPU, threshold=0.9, debounce=Samples(1))
    plain = Check("cpu_high", CPU, threshold=0.9)
    script = [(1, ABOVE), (2, BELOW), (3, ABOVE)]
    assert _phases(counted, _one_series(counted), *script) == [FIRING, OK, FIRING]
    assert _phases(plain, _one_series(plain), *script) == [FIRING, OK, FIRING]


def test_samples_resolve_debounce_counts_samples_below() -> None:
    check = Check("cpu_high", CPU, threshold=0.9, resolve_debounce=Samples(2))
    log = _one_series(check)
    assert _phases(check, log, (1, ABOVE)) == [FIRING]
    assert _state(check, 1).phase is SeriesPhase.FIRING
    assert _phases(check, log, (2, BELOW)) == [FIRING]
    assert _state(check, 1).phase is SeriesPhase.RESOLVING
    # A sample above forgets the dip, and the next dip counts from 1 again.
    assert _phases(check, log, (3, ABOVE), (4, BELOW), (5, BELOW)) == [FIRING, FIRING, OK]


def test_count_is_per_series() -> None:
    # Two series, interleaved, each above once per round: each fires on its
    # own 3rd sample. A count shared by the check would fire on the 3rd
    # sample overall (series 1's second).
    log = Log()
    check = Check("cpu_high", CPU, threshold=0.9, debounce=Samples(3))
    feed(check, log.define(1, __name__="cpu", host="a"), log.define(2, __name__="cpu", host="b"))
    seen = []
    for ts in (1, 2, 3):
        for series in (1, 2):
            feed(check, log.sample(series, ts, ABOVE))
            state = check.state(SeriesId(series))
            assert state is not None
            seen.append((ts, series, outward(state)))
    assert seen == [
        (1, 1, PENDING),
        (1, 2, PENDING),
        (2, 1, PENDING),
        (2, 2, PENDING),
        (3, 1, FIRING),
        (3, 2, FIRING),
    ]


def test_gap_restarts_the_count() -> None:
    check = Check("cpu_high", CPU, threshold=0.9, debounce=Samples(3), max_gap=10)
    log = _one_series(check)
    assert _phases(check, log, (0, ABOVE), (5, ABOVE)) == [PENDING, PENDING]
    # 25 of silence > max_gap: the two samples before it can't vouch for
    # what happened in between, so this sample is the window's first.
    assert _phases(check, log, (30, ABOVE)) == [PENDING]
    assert check.state(SeriesId(1)) == SeriesState.Pending(Window(30, 1), 30)
    assert _phases(check, log, (35, ABOVE), (40, ABOVE)) == [PENDING, FIRING]


def test_nan_neither_counts_nor_breaks_a_count_window() -> None:
    # NaN is filtered in Check.apply, before evaluate: fed through
    # apply here, so the test holds wherever that filter lives.
    check = Check("cpu_high", CPU, threshold=0.9, debounce=Samples(3))
    log = _one_series(check)
    assert _phases(check, log, (1, ABOVE), (2, math.nan), (3, ABOVE), (4, ABOVE)) == [
        PENDING,
        PENDING,  # NaN: not the 2nd sample, and not a break either
        PENDING,
        FIRING,  # the 3rd non-NaN sample
    ]


def test_duration_debounce_counts_samples_too() -> None:
    # The count is kept whatever the measure (one state shape per phase), so
    # a Duration window carries how many samples it held.
    check = Check("cpu_high", CPU, threshold=0.9, debounce=Duration(30))
    log = _one_series(check)
    _phases(check, log, (0, ABOVE), (10, ABOVE), (20, ABOVE))
    assert check.state(SeriesId(1)) == SeriesState.Pending(Window(0, 3), 20)


# --- The alert's transition and the recorded alert change ---------------------


def test_transition_is_built_from_the_alert_change() -> None:
    # Two groups, series firing and resolving in turn, waits both ways, then a
    # drop. Every transition a sample causes has the AlertChanged of the same
    # sample beside it, naming the same check, version, group, series and
    # states; a drop's closing has none (it is derived, not recorded).
    check = Check(
        "cpu_high",
        CPU,
        threshold=0.9,
        debounce=Samples(2),
        resolve_debounce=Samples(2),
        independent_by=("dc",),
    )
    log = Log()
    entries = [
        log.define(1, __name__="cpu", host="a", dc="x"),
        log.define(2, __name__="cpu", host="b", dc="x"),
        log.define(3, __name__="cpu", host="c", dc="y"),
    ]
    values = [1.0, 1.0, 0.1, 1.0, 0.1, 0.1, 1.0, 1.0, 0.1, 0.1]
    for ts in range(len(values)):
        for series_id, shift in ((1, 0), (2, 1), (3, 3)):
            entries.append(log.sample(series_id, ts * 10, values[(ts + shift) % len(values)]))
    entries.append(
        log.entry(SeriesDropped((SeriesId(1), SeriesId(2), SeriesId(3)), DropReason.TTL, "", 9_000))
    )

    from gregoreo.facts.domain.checks import AlertChanged

    seen = {Cause.SAMPLE: 0, Cause.SERIES_DROPPED: 0}
    for entry in entries:
        check.apply(entry)
        sent = check.drain()
        changes = [d for d in check.decided() if isinstance(d, AlertChanged)]
        for t in sent:
            seen[t.cause] += 1
        assert [
            (t.check, t.version, t.group, t.series_id, t.from_state, t.to_state)
            for t in sent
            if t.cause is Cause.SAMPLE
        ] == [(a.check, a.version, a.group, a.series_id, a.from_state, a.to_state) for a in changes]
    # Not vacuous: both groups fired and resolved by samples, and the drop closed one.
    assert seen[Cause.SAMPLE] >= 4
    assert seen[Cause.SERIES_DROPPED] >= 1
