import dataclasses
import math

import pytest

from gregoreo.domain import (
    DropReason,
    Labels,
    Recorded,
    Sample,
    SampleAppended,
    SeriesDefined,
    SeriesDropped,
    SeriesId,
)
from gregoreo.domain.checks import (
    AlertTransition,
    Cause,
    CheckState,
    Duration,
    NOfMCheck,
    Samples,
    SeriesCheck,
    ThresholdCheck,
    ThresholdPhase,
    ThresholdState,
)

OK, PENDING, FIRING = CheckState.OK, CheckState.PENDING, CheckState.FIRING
CPU = {"__name__": "cpu"}


class Log:
    """Builds log entries with increasing LSNs, as the WAL would."""

    def __init__(self) -> None:
        self._lsn = 0

    def _entry(self, event) -> Recorded:
        entry = Recorded(self._lsn, event)
        self._lsn += 100
        return entry

    def define(self, series_id: int, **labels: str) -> Recorded:
        return self._entry(SeriesDefined(SeriesId(series_id), Labels.of(labels)))

    def sample(self, series_id: int, timestamp: int, value: float) -> Recorded:
        return self._entry(SampleAppended(SeriesId(series_id), Sample(timestamp, value)))


@dataclasses.dataclass(frozen=True)
class Move:
    """One series changing state: what evaluation decides, per series (docs/checks.md).

    Series-level moves are internal to a check (its alerts are what it
    drains, tests/test_alerts.py), so these tests watch the series' states.
    """

    series_id: SeriesId
    from_state: CheckState
    to_state: CheckState
    lsn: int


def feed(check, *entries: Recorded) -> list[Move]:
    out = []
    for entry in entries:
        series_id = getattr(entry.event, "series_id", None)
        before = check.state(series_id)
        check.apply(entry)
        after = check.state(series_id)
        if before is not None and after.state is not before.state:
            out.append(Move(series_id, before.state, after.state, entry.lsn))
    check.drain()
    return out


def moves(transitions: list[Move]) -> list[tuple[CheckState, CheckState]]:
    return [(t.from_state, t.to_state) for t in transitions]


# --- ThresholdCheck -------------------------------------------------------


def test_threshold_debounce_is_measured_in_data_time():
    log = Log()
    check = ThresholdCheck("cpu_high", CPU, threshold=0.9, debounce=Duration(30))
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


def test_threshold_counts_data_time_not_samples():
    log = Log()
    check = ThresholdCheck("cpu_high", CPU, threshold=0.9, debounce=Duration(30))
    feed(check, log.define(1, __name__="cpu"))
    assert moves(feed(check, log.sample(1, 100, 1.0))) == [(OK, PENDING)]
    # One sample later, but a long time later in data time.
    assert moves(feed(check, log.sample(1, 1_000, 1.0))) == [(PENDING, FIRING)]


def test_threshold_pending_resolves_and_debounce_starts_over():
    log = Log()
    check = ThresholdCheck("cpu_high", CPU, threshold=0.9, debounce=Duration(30))
    feed(check, log.define(1, __name__="cpu"))
    assert moves(feed(check, log.sample(1, 100, 1.0))) == [(OK, PENDING)]
    assert moves(feed(check, log.sample(1, 110, 0.1))) == [(PENDING, OK)]
    assert moves(feed(check, log.sample(1, 120, 1.0))) == [(OK, PENDING)]
    assert feed(check, log.sample(1, 140, 1.0)) == []  # 20 since the new breach
    assert moves(feed(check, log.sample(1, 150, 1.0))) == [(PENDING, FIRING)]


def test_threshold_without_duration_fires_immediately():
    log = Log()
    check = ThresholdCheck("cpu_high", CPU, threshold=0.9)
    feed(check, log.define(1, __name__="cpu"))
    assert moves(feed(check, log.sample(1, 100, 1.0))) == [(OK, FIRING)]
    assert moves(feed(check, log.sample(1, 110, 0.9))) == [(FIRING, OK)]  # equal is not above


def test_threshold_resolve_debounce_ignores_short_dips_and_resolves_after_long_ones():
    log = Log()
    check = ThresholdCheck("cpu_high", CPU, threshold=0.9, resolve_debounce=Duration(30))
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


def test_threshold_resolve_debounce_does_not_delay_leaving_pending():
    log = Log()
    check = ThresholdCheck(
        "cpu_high", CPU, threshold=0.9, debounce=Duration(30), resolve_debounce=Duration(30)
    )
    feed(check, log.define(1, __name__="cpu"))
    assert moves(feed(check, log.sample(1, 0, 1.0))) == [(OK, PENDING)]
    assert moves(feed(check, log.sample(1, 10, 0.1))) == [(PENDING, OK)]


def test_threshold_gap_restarts_the_firing_debounce():
    log = Log()
    check = ThresholdCheck("cpu_high", CPU, threshold=0.9, debounce=Duration(30), max_gap=60)
    feed(check, log.define(1, __name__="cpu"))
    assert moves(feed(check, log.sample(1, 0, 1.0))) == [(OK, PENDING)]
    # 100 > max_gap of silence: what happened in between is unknown, so the
    # clock restarts here instead of counting the silence as "above".
    assert feed(check, log.sample(1, 100, 1.0)) == []  # PENDING, since = 100
    assert feed(check, log.sample(1, 120, 1.0)) == []  # held 20 < 30
    assert moves(feed(check, log.sample(1, 130, 1.0))) == [(PENDING, FIRING)]


def test_threshold_gap_restarts_the_resolve_debounce():
    log = Log()
    check = ThresholdCheck(
        "cpu_high", CPU, threshold=0.9, resolve_debounce=Duration(30), max_gap=60
    )
    feed(check, log.define(1, __name__="cpu"))
    assert moves(feed(check, log.sample(1, 0, 1.0))) == [(OK, FIRING)]
    assert feed(check, log.sample(1, 10, 0.1)) == []  # dip starts at 10
    assert feed(check, log.sample(1, 100, 0.1)) == []  # gap: dip restarts at 100
    assert feed(check, log.sample(1, 120, 0.1)) == []  # below for 20 < 30
    assert moves(feed(check, log.sample(1, 130, 0.1))) == [(FIRING, OK)]


def test_threshold_gap_never_changes_state_by_itself():
    log = Log()
    check = ThresholdCheck("cpu_high", CPU, threshold=0.9, max_gap=60)
    assert moves(feed(check, log.define(1, __name__="cpu"), log.sample(1, 0, 1.0))) == [
        (OK, FIRING)
    ]
    assert feed(check, log.sample(1, 1_000, 1.0)) == []  # FIRING stays FIRING
    assert check.state(SeriesId(1)).state is FIRING


def test_threshold_gap_is_per_series():
    log = Log()
    check = ThresholdCheck("cpu_high", CPU, threshold=0.9, debounce=Duration(30), max_gap=60)
    feed(check, log.define(1, __name__="cpu", host="a"), log.define(2, __name__="cpu", host="b"))
    feed(check, log.sample(1, 0, 1.0))
    for ts in range(10, 100, 10):  # host b keeps reporting; host a goes quiet
        feed(check, log.sample(2, ts, 0.1))
    assert feed(check, log.sample(1, 100, 1.0)) == []  # gap for host a: still PENDING
    assert check.state(SeriesId(1)).since == 100


# Every edge of the threshold automaton, as (phase, since) -> sample -> (phase, since).
# Defaults: debounce 30, resolve_debounce 20, max_gap 60; the previous sample was at 100.
P = ThresholdPhase
# A table: keep the columns lined up.
# fmt: off
EDGES = [
    # from      since  ts   value  to           since  check overrides      why
    (P.OK,        None, 110, 1.0, P.PENDING,    110,   {},                  "breach starts the clock"),
    (P.OK,        None, 110, 1.0, P.FIRING,     None,  {"debounce": None}, "no debounce: fire at once"),
    (P.OK,        None, 110, 0.1, P.OK,         None,  {},                  "still fine"),
    (P.PENDING,   90,   110, 1.0, P.PENDING,    90,    {},                  "held 20 < 30"),
    (P.PENDING,   80,   110, 1.0, P.FIRING,     None,  {},                  "held 30 >= 30"),
    (P.PENDING,   0,    200, 1.0, P.PENDING,    200,   {},                  "gap restarts the clock"),
    (P.PENDING,   90,   110, 0.1, P.OK,         None,  {},                  "breach ends"),
    (P.FIRING,    None, 110, 1.0, P.FIRING,     None,  {},                  "still firing"),
    (P.FIRING,    None, 110, 0.1, P.RESOLVING,  110,   {},                  "dip starts the clock"),
    (P.FIRING,    None, 110, 0.1, P.OK,         None,  {"resolve_debounce": None}, "no debounce: resolve at once"),
    (P.RESOLVING, 100,  110, 1.0, P.FIRING,     None,  {},                  "dip forgotten"),
    (P.RESOLVING, 100,  110, 0.1, P.RESOLVING,  100,   {},                  "below 10 < 20"),
    (P.RESOLVING, 90,   110, 0.1, P.OK,         None,  {},                  "below 20 >= 20"),
    (P.RESOLVING, 0,    200, 0.1, P.RESOLVING,  200,   {},                  "gap restarts the clock"),
]
# fmt: on


@pytest.mark.parametrize(
    "from_phase, since, ts, value, to_phase, to_since, overrides",
    [edge[:7] for edge in EDGES],
    ids=[f"{e[0].name}->{e[4].name}: {e[7]}" for e in EDGES],
)
def test_threshold_automaton_edge(from_phase, since, ts, value, to_phase, to_since, overrides):
    params = {
        "threshold": 0.9,
        "debounce": Duration(30),
        "resolve_debounce": Duration(20),
        "max_gap": 60,
    } | overrides
    check = ThresholdCheck("cpu_high", CPU, **params)
    after = check.evaluate(ThresholdState(from_phase, since, last_seen=100), Sample(ts, value))
    assert (after.phase, after.since, after.last_seen) == (to_phase, to_since, ts)


def test_threshold_resolving_is_still_firing_from_outside():
    assert ThresholdState(ThresholdPhase.RESOLVING).state is FIRING
    assert {ThresholdState(p).state for p in ThresholdPhase} == {OK, PENDING, FIRING}


# --- NOfMCheck --------------------------------------------------------------


def test_n_of_m_fires_and_resolves_at_the_right_samples():
    log = Log()
    check = NOfMCheck("cpu_flapping", CPU, threshold=0.9, n=2, m=3)
    feed(check, log.define(1, __name__="cpu"))

    above, below = 1.0, 0.1
    expected = [
        (above, []),  # [T]      1 of 3
        (below, []),  # [T F]    1 of 3
        (above, [(OK, FIRING)]),  # [T F T]  2 of 3
        (above, []),  # [F T T]  2 of 3
        (below, []),  # [T T F]  2 of 3
        (below, [(FIRING, OK)]),  # [T F F]  1 of 3
    ]
    for ts, (value, transitions) in enumerate(expected):
        assert moves(feed(check, log.sample(1, ts, value))) == transitions, f"sample {ts}"
    assert check.state(SeriesId(1)).recent == (True, False, False)


# --- What every check gets from SeriesCheck ---------------------------------


def test_matcher_picks_up_series_defined_after_the_check_and_ignores_others():
    log = Log()
    check = ThresholdCheck("cpu_high", CPU, threshold=0.9)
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


def test_two_checks_on_the_same_data_are_independent():
    log = Log()
    high = ThresholdCheck("cpu_high", CPU, threshold=0.9)
    very_high = ThresholdCheck("cpu_very_high", CPU, threshold=0.99)
    flapping = NOfMCheck("cpu_flapping", CPU, threshold=0.9, n=2, m=3)
    entries = [log.define(1, __name__="cpu"), log.sample(1, 1, 0.95), log.sample(1, 2, 0.95)]
    for entry in entries:
        for check in (high, very_high, flapping):
            check.apply(entry)

    assert [t.check for t in high.drain()] == ["cpu_high"]
    assert very_high.drain() == []
    assert [t.check for t in flapping.drain()] == ["cpu_flapping"]
    assert high.drain() == []  # draining empties only that check's outbox


def test_unknown_event_types_are_ignored():
    @dataclasses.dataclass(frozen=True)
    class SeriesDeleted:
        series_id: SeriesId

    log = Log()
    check = ThresholdCheck("cpu_high", CPU, threshold=0.9)
    feed(check, log.define(1, __name__="cpu"), log.sample(1, 1, 1.0))
    before = check.states()

    assert feed(check, Recorded(10_000, SeriesDeleted(SeriesId(1)))) == []
    assert check.states() == before


def test_check_state_is_plain_data():
    log = Log()
    check = ThresholdCheck("cpu_high", CPU, threshold=0.9, debounce=Duration(30))
    feed(check, log.define(1, __name__="cpu"), log.sample(1, 100, 1.0))
    assert dataclasses.asdict(check.state(SeriesId(1))) == {
        "phase": ThresholdPhase.PENDING,
        "since": 100,
        "last_seen": 100,
    }


def test_new_check_type_needs_only_its_own_rule():
    @dataclasses.dataclass(frozen=True, slots=True)
    class FlagState:
        state: CheckState = OK

    class FlagCheck(SeriesCheck[FlagState]):
        """Fires while the value is exactly 1."""

        def definition(self) -> dict[str, object]:
            return {"type": "flag", "name": self.name}

        def initial(self) -> FlagState:
            return FlagState()

        @staticmethod
        def encode_state(state: FlagState) -> bytes:
            return bytes([state.state is FIRING])

        @staticmethod
        def decode_state(data: bytes) -> FlagState:
            return FlagState(FIRING if data == b"\x01" else OK)

        def evaluate(self, current: FlagState, sample: Sample) -> FlagState:
            return FlagState(FIRING if sample.value == 1.0 else OK)

    log = Log()
    check = FlagCheck("flag", CPU)
    feed(check, log.define(1, __name__="cpu"))
    assert moves(feed(check, log.sample(1, 1, 1.0), log.sample(1, 2, 0.0))) == [
        (OK, FIRING),
        (FIRING, OK),
    ]


# --- NaN means no data ---------------------------------------------------------

NAN = math.nan


def test_nan_while_firing_does_not_start_resolving():
    log = Log()
    check = ThresholdCheck("cpu_high", CPU, threshold=0.9)  # no resolve_debounce
    feed(check, log.define(1, __name__="cpu"), log.sample(1, 0, 1.0))
    before = check.state(SeriesId(1))
    assert feed(check, log.sample(1, 10, NAN)) == []
    assert check.state(SeriesId(1)) == before  # phase, clocks and last_seen untouched


def test_nan_while_pending_neither_advances_nor_resets_the_clock():
    log = Log()
    check = ThresholdCheck("cpu_high", CPU, threshold=0.9, debounce=Duration(30))
    feed(check, log.define(1, __name__="cpu"), log.sample(1, 0, 1.0))
    before = check.state(SeriesId(1))
    assert feed(check, log.sample(1, 40, NAN)) == []  # 40 >= 30, yet no decision
    assert check.state(SeriesId(1)) == before
    assert moves(feed(check, log.sample(1, 45, 1.0))) == [(PENDING, FIRING)]  # clock kept from 0


def test_long_nan_stretch_counts_as_silence_for_the_gap_rule():
    log = Log()
    check = ThresholdCheck("cpu_high", CPU, threshold=0.9, debounce=Duration(30), max_gap=60)
    feed(check, log.define(1, __name__="cpu"), log.sample(1, 0, 1.0))
    for ts in (50, 100, 150):  # each NaN is < max_gap after the previous one
        feed(check, log.sample(1, ts, NAN))
    assert feed(check, log.sample(1, 160, 1.0)) == []  # 160 since the last real sample: gap
    assert check.state(SeriesId(1)) == ThresholdState(ThresholdPhase.PENDING, 160, 160)


def test_n_of_m_window_does_not_move_on_nan():
    log = Log()
    check = NOfMCheck("cpu_flapping", CPU, threshold=0.9, n=2, m=3)
    feed(check, log.define(1, __name__="cpu"), log.sample(1, 0, 1.0))
    assert feed(check, log.sample(1, 1, NAN), log.sample(1, 2, NAN)) == []
    assert check.state(SeriesId(1)).recent == (True,)
    assert moves(feed(check, log.sample(1, 3, 1.0))) == [(OK, FIRING)]


# --- Configuration --------------------------------------------------------


@pytest.mark.parametrize(
    "make",
    [
        lambda: ThresholdCheck("c", CPU, threshold=0.9, debounce=Duration(-1)),
        lambda: ThresholdCheck("c", CPU, threshold=0.9, resolve_debounce=Duration(-1)),
        lambda: ThresholdCheck("c", CPU, threshold=0.9, max_gap=0),
        lambda: NOfMCheck("c", CPU, threshold=0.9, n=0, m=3),
        lambda: NOfMCheck("c", CPU, threshold=0.9, n=4, m=3),
        lambda: ThresholdCheck("c", CPU, threshold=math.nan),
        lambda: ThresholdCheck("c", CPU, threshold=math.inf),
        lambda: ThresholdCheck("c", CPU, threshold=-math.inf),
        lambda: NOfMCheck("c", CPU, threshold=math.nan, n=1, m=1),
        lambda: NOfMCheck("c", CPU, threshold=math.inf, n=1, m=1),
    ],
    ids=[
        "negative for",
        "negative resolve_for",
        "zero max_gap",
        "n of 0",
        "n above m",
        # Built in code, not only from config (which refuses them too): a NaN
        # threshold never fires, an infinite one never or always does.
        "threshold NaN",
        "threshold inf",
        "threshold -inf",
        "n-of-m NaN",
        "n-of-m inf",
    ],
)
def test_a_check_that_could_never_behave_is_refused_when_configured(make):
    with pytest.raises(ValueError):
        make()


def test_a_finite_threshold_of_any_number_type_is_accepted():
    assert ThresholdCheck("c", CPU, threshold=1).threshold == 1
    assert NOfMCheck("c", CPU, threshold=-0.5, n=1, m=1).threshold == -0.5


# --- Dropping series (docs/adr/0030) ------------------------------------------


def _drop(lsn: int, at: int, *ids: int) -> Recorded:
    return Recorded(
        lsn, SeriesDropped(tuple(SeriesId(i) for i in ids), DropReason.OPERATOR, "", at)
    )


def _firing(check, log: Log, ids_and_labels) -> None:
    """Define each series and feed it a sample above the threshold (no debounce)."""
    for series_id, labels in ids_and_labels:
        check.apply(log.define(series_id, **labels))
        check.apply(log.sample(series_id, 1, 1.0))
    check.drain()


def test_dropping_the_last_firing_series_closes_its_alert_with_the_drop_as_cause():
    log = Log()
    check = ThresholdCheck("cpu_high", CPU, threshold=0.9)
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


def test_dropping_one_of_two_firing_series_sends_nothing():
    log = Log()
    check = ThresholdCheck("cpu_high", CPU, threshold=0.9)
    _firing(check, log, [(1, {"__name__": "cpu", "h": "a"}), (2, {"__name__": "cpu", "h": "b"})])
    check.apply(_drop(500, 1, 1))
    assert check.drain() == []
    assert [a.state for a in check.alerts()] == [FIRING]
    check.apply(_drop(600, 2, 2))  # the second one is the last out
    assert [(t.series_id, t.lsn) for t in check.drain()] == [(2, 600)]
    assert check.alerts() == []  # no series left, no alert


def test_dropping_both_firing_series_of_a_group_in_one_record_closes_it_once():
    log = Log()
    check = ThresholdCheck("cpu_high", CPU, threshold=0.9)
    _firing(check, log, [(1, {"__name__": "cpu", "h": "a"}), (2, {"__name__": "cpu", "h": "b"})])
    check.apply(_drop(500, 1, 1, 2))
    assert [t.series_id for t in check.drain()] == [2]  # the last one out names it


def test_dropping_a_pending_series_sends_nothing():
    log = Log()
    check = ThresholdCheck("cpu_high", CPU, threshold=0.9, debounce=Duration(1000))
    check.apply(log.define(1, __name__="cpu"))
    check.apply(log.sample(1, 1, 1.0))
    assert check.state(SeriesId(1)).phase is not ThresholdPhase.OK
    check.apply(_drop(500, 1, 1))
    assert check.drain() == []
    assert check.states() == {}


def test_one_drop_of_two_groups_closes_each_once_in_id_order():
    log = Log()
    check = ThresholdCheck("cpu_high", CPU, threshold=0.9, independent_by=["c"])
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


def test_a_check_ignores_a_drop_of_series_it_does_not_track():
    log = Log()
    check = ThresholdCheck("cpu_high", CPU, threshold=0.9)
    _firing(check, log, [(1, {"__name__": "cpu"})])
    before = check.states()
    check.apply(_drop(500, 1, 7, 8))
    assert check.drain() == [] and check.states() == before


def test_transition_cause_and_value_agree():
    def make(value, cause, to=OK):
        frm = FIRING if to is OK else OK
        return AlertTransition(
            "c", "v", Labels(()), frm, to, 1, 1, SeriesId(1), Labels(()), value, cause
        )

    make(1.0, Cause.SAMPLE)
    make(None, Cause.CONFIG)
    make(None, Cause.SERIES_DROPPED)
    with pytest.raises(ValueError):
        make(None, Cause.SAMPLE)
    with pytest.raises(ValueError):
        make(1.0, Cause.CONFIG)
    with pytest.raises(ValueError):
        make(1.0, Cause.SERIES_DROPPED)
    with pytest.raises(ValueError):
        make(None, Cause.SERIES_DROPPED, to=FIRING)


# --- The debounce value ----------------------------------------------------


@pytest.mark.parametrize(
    "make", [lambda: Samples(0), lambda: Samples(-1), lambda: Duration(0), lambda: Duration(-5)]
)
def test_debounce_values_refuse_non_positive(make):
    with pytest.raises(ValueError):
        make()


def test_threshold_duration_debounce_matches_old_for_duration():
    # The old `for_duration=30, resolve_for=20` scenario, spelled with Duration.
    check = ThresholdCheck(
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


def test_definition_names_the_debounce_form():
    assert ThresholdCheck("c", {}, 1.0, debounce=Duration(30_000)).definition()["debounce"] == {
        "ms": 30_000
    }
    assert ThresholdCheck("c", {}, 1.0, resolve_debounce=Samples(3)).definition()[
        "resolve_debounce"
    ] == {"samples": 3}
    plain = ThresholdCheck("c", {}, 1.0).definition()
    assert plain["debounce"] is None and plain["resolve_debounce"] is None


def test_a_sample_count_debounce_is_refused_when_a_sample_is_evaluated():
    # Describing and comparing such a check works; only counting is missing.
    check = ThresholdCheck("c", CPU, threshold=0.9, debounce=Samples(2))
    with pytest.raises(NotImplementedError):
        check.evaluate(ThresholdState(), Sample(1, 1.0))
