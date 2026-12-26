"""Decisions as domain events: every edge of a series' lifecycle is a
`SeriesPhaseChanged`, and every change of an alert a sample makes is an
`AlertChanged`, both drained from a check with `decided()`.

Every expected event is built by hand here, with its window worked out from
the samples: never taken from the check's own output.

The window an event carries, by edge:

- PENDING_ENTERED, RESOLVING_ENTERED, WINDOW_RESTARTED: the window opened,
  at the sample's time with a count of 1;
- PENDING_CANCELLED, RESOLVING_CANCELLED: the window abandoned, as it stood
  before the sample (the cancelling sample is not in it);
- FIRED, RESOLVED: the window that held, the sample included; the sample's
  time and 1 when there was no wait;
- DROPPED: the window open at the drop; none out of FIRING.
"""

from collections.abc import Iterable, Mapping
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
    Cause,
    Check,
    Samples,
    SeriesPhase,
    decisions,
    phases,
)
from gregoreo.facts.domain.checks.decisions import AlertChanged, SeriesPhaseChanged

P = SeriesPhase
OK, FIRING = Alert.State.OK, Alert.State.FIRING
CPU = {"__name__": "cpu"}
NAN = float("nan")


class Log:
    """Builds log entries with increasing LSNs, as the WAL would."""

    def __init__(self) -> None:
        self._lsn = 0

    def entry(self, event: SeriesDropped | SeriesDefined | SampleAppended) -> Recorded:
        self._lsn += 100
        return Recorded(self._lsn, event)

    def define(self, series_id: int, **labels: str) -> Recorded:
        return self.entry(SeriesDefined(SeriesId(series_id), Labels.of({**CPU, **labels})))

    def sample(self, series_id: int, timestamp: int, value: float) -> Recorded:
        return self.entry(SampleAppended(SeriesId(series_id), Sample(timestamp, value)))


def _check(**params: Any) -> Check:
    return Check("cpu_high", CPU, threshold=0.9, **params)


def _phase(
    check: Check,
    series_id: int,
    before: SeriesPhase,
    after: SeriesPhase,
    window: tuple[int, int] | None,
    cause: Cause = Cause.SAMPLE,
) -> SeriesPhaseChanged:
    w = None if window is None else phases.Window(*window)
    return decisions.SeriesPhaseChanged(
        check.name, check.version, SeriesId(series_id), before, after, w, cause
    )


def _alert(
    check: Check,
    series_id: int,
    group: Mapping[str, str],
    before: Alert.State,
    after: Alert.State,
) -> AlertChanged:
    return decisions.AlertChanged(
        check.name, check.version, Labels.of(group), SeriesId(series_id), before, after
    )


def _run(
    check: Check, samples: Iterable[tuple[int, float]]
) -> list[SeriesPhaseChanged | AlertChanged]:
    """Feeds one series' samples; returns what the last one decided."""
    log = Log()
    check.apply(log.define(1, host="a"))
    assert check.decided() == []  # a definition decides nothing
    decided = []
    for timestamp, value in samples:
        check.apply(log.sample(1, timestamp, value))
        check.drain()
        decided = check.decided()
    return decided


# fmt: off
# (edge, check parameters, samples of series 1, the last sample's phase change: before, after, window, alert change or None)
WINDOWS = [
    ("PENDING_ENTERED", {"debounce": Samples(3)},
     [(100, 1.0)],
     (P.OK, P.PENDING, (100, 1)), None),
    ("PENDING_CANCELLED", {"debounce": Samples(3)},
     [(100, 1.0), (110, 1.0), (120, 0.1)],
     (P.PENDING, P.OK, (100, 2)), None),
    ("FIRED out of PENDING", {"debounce": Samples(3)},
     [(100, 1.0), (110, 1.0), (120, 1.0)],
     (P.PENDING, P.FIRING, (100, 3)), (OK, FIRING)),
    ("FIRED out of OK", {},
     [(90, 0.1), (100, 1.0)],
     (P.OK, P.FIRING, (100, 1)), (OK, FIRING)),
    ("RESOLVING_ENTERED", {"resolve_debounce": Samples(2)},
     [(100, 1.0), (110, 0.1)],
     (P.FIRING, P.RESOLVING, (110, 1)), None),
    ("RESOLVING_CANCELLED", {"resolve_debounce": Samples(3)},
     [(100, 1.0), (110, 0.1), (120, 0.1), (130, 1.0)],
     (P.RESOLVING, P.FIRING, (110, 2)), None),
    ("RESOLVED out of RESOLVING", {"resolve_debounce": Samples(2)},
     [(100, 1.0), (110, 0.1), (120, 0.1)],
     (P.RESOLVING, P.OK, (110, 2)), (FIRING, OK)),
    ("RESOLVED out of FIRING", {},
     [(100, 1.0), (110, 0.1)],
     (P.FIRING, P.OK, (110, 1)), (FIRING, OK)),
    ("WINDOW_RESTARTED in PENDING", {"debounce": Samples(3), "max_gap": 50},
     [(100, 1.0), (110, 1.0), (200, 1.0)],
     (P.PENDING, P.PENDING, (200, 1)), None),
    ("WINDOW_RESTARTED in RESOLVING", {"resolve_debounce": Samples(3), "max_gap": 50},
     [(100, 1.0), (110, 0.1), (300, 0.1)],
     (P.RESOLVING, P.RESOLVING, (300, 1)), None),
]
# fmt: on


@pytest.mark.parametrize(
    ("params", "samples", "change", "alert"), [w[1:] for w in WINDOWS], ids=[w[0] for w in WINDOWS]
)
def test_window_by_edge(
    params: dict[str, Any],
    samples: list[tuple[int, float]],
    change: tuple[SeriesPhase, SeriesPhase, tuple[int, int]],
    alert: tuple[Alert.State, Alert.State] | None,
) -> None:
    check = _check(**params)
    expected: list[SeriesPhaseChanged | AlertChanged] = [_phase(check, 1, *change)]
    if alert is not None:
        expected.append(_alert(check, 1, {}, *alert))
    assert _run(check, samples) == expected


def test_each_event_names_its_edge() -> None:
    E = phases.PhaseEdge
    check = _check()
    names = {
        (P.OK, P.PENDING, (1, 1)): E.PENDING_ENTERED,
        (P.PENDING, P.OK, (1, 2)): E.PENDING_CANCELLED,
        (P.PENDING, P.FIRING, (1, 3)): E.FIRED,
        (P.OK, P.FIRING, (1, 1)): E.FIRED,
        (P.FIRING, P.RESOLVING, (1, 1)): E.RESOLVING_ENTERED,
        (P.RESOLVING, P.FIRING, (1, 2)): E.RESOLVING_CANCELLED,
        (P.RESOLVING, P.OK, (1, 2)): E.RESOLVED,
        (P.FIRING, P.OK, (1, 1)): E.RESOLVED,
        (P.PENDING, P.PENDING, (1, 1)): E.WINDOW_RESTARTED,
        (P.RESOLVING, P.RESOLVING, (1, 1)): E.WINDOW_RESTARTED,
    }
    for (before, after, window), edge in names.items():
        assert _phase(check, 1, before, after, window).edge is edge
    dropped = _phase(check, 1, P.FIRING, P.OK, None, Cause.SERIES_DROPPED)
    assert dropped.edge is E.DROPPED


def test_an_alert_change_follows_its_phase_change() -> None:
    # Two series of one group (dc=x): the first in and the last out move the alert.
    check = Check("cpu_high", CPU, threshold=0.9, independent_by=("dc",))
    log = Log()
    check.apply(log.define(1, host="a", dc="x"))
    check.apply(log.define(2, host="b", dc="x"))
    group = {"dc": "x"}

    check.apply(log.sample(1, 100, 1.0))
    assert check.decided() == [
        _phase(check, 1, P.OK, P.FIRING, (100, 1)),
        _alert(check, 1, group, OK, FIRING),
    ]
    check.apply(log.sample(2, 100, 1.0))
    assert check.decided() == [_phase(check, 2, P.OK, P.FIRING, (100, 1))]
    check.apply(log.sample(1, 110, 0.1))
    assert check.decided() == [_phase(check, 1, P.FIRING, P.OK, (110, 1))]
    check.apply(log.sample(2, 110, 0.1))
    assert check.decided() == [
        _phase(check, 2, P.FIRING, P.OK, (110, 1)),
        _alert(check, 2, group, FIRING, OK),
    ]


def test_decided_drains_its_outbox() -> None:
    check = _check()
    check.apply(Log().define(1, host="a"))
    check.apply(Recorded(500, SampleAppended(SeriesId(1), Sample(100, 1.0))))
    assert len(check.decided()) == 2
    assert check.decided() == []
    # And drain() is a separate outbox: it still has the alert's transition.
    assert [t.to_state for t in check.drain()] == [FIRING]


def test_nothing_decided_without_an_edge() -> None:
    check = _check(debounce=Samples(3))
    log = Log()
    check.apply(log.define(1, host="a"))
    check.apply(log.sample(1, 90, 0.1))  # OK stays OK
    assert check.decided() == []
    check.apply(log.sample(1, 100, 1.0))
    assert len(check.decided()) == 1  # PENDING_ENTERED
    check.apply(log.sample(1, 110, 1.0))  # the count goes up
    assert check.decided() == []
    check.apply(log.sample(1, 115, NAN))  # no sample at all
    assert check.decided() == []
    check.apply(log.sample(1, 120, 1.0))
    assert len(check.decided()) == 2  # FIRED, and the alert
    check.apply(log.sample(1, 130, 1.0))  # FIRING stays FIRING
    assert check.decided() == []


def test_a_drop_closes_each_series_not_ok() -> None:
    check = _check(debounce=Samples(3), resolve_debounce=Samples(2))
    log = Log()
    for series_id, host in enumerate("abcd", start=1):
        check.apply(log.define(series_id, host=host))
    # 1 PENDING with a window of two; 2 FIRING; 3 RESOLVING with a window of one; 4 OK.
    for entry in [
        log.sample(1, 100, 1.0),
        log.sample(1, 110, 1.0),
        log.sample(2, 100, 1.0),
        log.sample(2, 110, 1.0),
        log.sample(2, 120, 1.0),
        log.sample(3, 100, 1.0),
        log.sample(3, 110, 1.0),
        log.sample(3, 120, 1.0),
        log.sample(3, 130, 0.1),
        log.sample(4, 100, 0.1),
    ]:
        check.apply(entry)
    check.decided()
    check.drain()

    ids = tuple(SeriesId(i) for i in (1, 2, 3, 4))
    check.apply(log.entry(SeriesDropped(ids, DropReason.TTL, "", 5_000)))
    dropped = Cause.SERIES_DROPPED
    # In ID order; no AlertChanged: a drop's alert closing stays derived.
    assert check.decided() == [
        _phase(check, 1, P.PENDING, P.OK, (100, 2), dropped),
        _phase(check, 2, P.FIRING, P.OK, None, dropped),
        _phase(check, 3, P.RESOLVING, P.OK, (130, 1), dropped),
    ]


def test_a_drop_of_series_all_ok_decides_nothing() -> None:
    check = _check()
    log = Log()
    check.apply(log.define(1, host="a"))
    check.apply(log.sample(1, 100, 0.1))
    check.apply(log.entry(SeriesDropped((SeriesId(1),), DropReason.TTL, "", 5_000)))
    assert check.decided() == []


# --- What the events refuse ------------------------------------------------


@pytest.mark.parametrize(
    ("before", "after", "cause"),
    [
        (P.OK, P.RESOLVING, Cause.SAMPLE),
        (P.PENDING, P.RESOLVING, Cause.SAMPLE),
        (P.FIRING, P.PENDING, Cause.SAMPLE),
        (P.RESOLVING, P.PENDING, Cause.SAMPLE),
        (P.OK, P.OK, Cause.SAMPLE),
        (P.FIRING, P.FIRING, Cause.SAMPLE),
        (P.OK, P.PENDING, Cause.SERIES_DROPPED),
        (P.PENDING, P.OK, Cause.CHECK_DEFINED),
    ],
)
def test_events_refuse_what_the_table_refuses(
    before: SeriesPhase, after: SeriesPhase, cause: Cause
) -> None:
    with pytest.raises(phases.IllegalTransition):
        _phase(_check(), 1, before, after, (1, 1), cause)


@pytest.mark.parametrize(
    ("before", "after", "window", "cause", "reason"),
    [
        # An opened window holds exactly its first sample.
        (
            P.OK,
            P.PENDING,
            (1, 2),
            Cause.SAMPLE,
            "PENDING_ENTERED opens a window with its first sample only",
        ),
        (
            P.FIRING,
            P.RESOLVING,
            (1, 2),
            Cause.SAMPLE,
            "RESOLVING_ENTERED opens a window with its first sample only",
        ),
        (
            P.PENDING,
            P.PENDING,
            (1, 3),
            Cause.SAMPLE,
            "WINDOW_RESTARTED opens a window with its first sample only",
        ),
        (
            P.RESOLVING,
            P.RESOLVING,
            (1, 2),
            Cause.SAMPLE,
            "WINDOW_RESTARTED opens a window with its first sample only",
        ),
        # Every sample edge has a window.
        (P.OK, P.PENDING, None, Cause.SAMPLE, "PENDING_ENTERED out of OK has the wrong window"),
        (
            P.PENDING,
            P.OK,
            None,
            Cause.SAMPLE,
            "PENDING_CANCELLED out of PENDING has the wrong window",
        ),
        (P.PENDING, P.FIRING, None, Cause.SAMPLE, "FIRED out of PENDING has the wrong window"),
        (P.OK, P.FIRING, None, Cause.SAMPLE, "FIRED out of OK has the wrong window"),
        (
            P.FIRING,
            P.RESOLVING,
            None,
            Cause.SAMPLE,
            "RESOLVING_ENTERED out of FIRING has the wrong window",
        ),
        (
            P.RESOLVING,
            P.FIRING,
            None,
            Cause.SAMPLE,
            "RESOLVING_CANCELLED out of RESOLVING has the wrong window",
        ),
        (P.RESOLVING, P.OK, None, Cause.SAMPLE, "RESOLVED out of RESOLVING has the wrong window"),
        (P.FIRING, P.OK, None, Cause.SAMPLE, "RESOLVED out of FIRING has the wrong window"),
        (
            P.PENDING,
            P.PENDING,
            None,
            Cause.SAMPLE,
            "WINDOW_RESTARTED out of PENDING has the wrong window",
        ),
        # A drop out of a waiting phase closes its window; out of FIRING there is none.
        (
            P.PENDING,
            P.OK,
            None,
            Cause.SERIES_DROPPED,
            "DROPPED out of PENDING has the wrong window",
        ),
        (
            P.RESOLVING,
            P.OK,
            None,
            Cause.SERIES_DROPPED,
            "DROPPED out of RESOLVING has the wrong window",
        ),
        (
            P.FIRING,
            P.OK,
            (1, 1),
            Cause.SERIES_DROPPED,
            "DROPPED out of FIRING has the wrong window",
        ),
    ],
)
def test_events_refuse_a_window_the_edge_cannot_have(
    before: SeriesPhase,
    after: SeriesPhase,
    window: tuple[int, int] | None,
    cause: Cause,
    reason: str,
) -> None:
    with pytest.raises(ValueError, match=reason):
        _phase(_check(), 1, before, after, window, cause)


def test_events_accept_the_windows_of_the_table() -> None:
    check = _check()
    # Cancelled, fired and resolved windows hold any count; a drop keeps the open one.
    _phase(check, 1, P.PENDING, P.OK, (1, 4))
    _phase(check, 1, P.PENDING, P.FIRING, (1, 5))
    _phase(check, 1, P.RESOLVING, P.FIRING, (1, 2))
    _phase(check, 1, P.RESOLVING, P.OK, (1, 7))
    _phase(check, 1, P.PENDING, P.OK, (1, 3), Cause.SERIES_DROPPED)
    _phase(check, 1, P.RESOLVING, P.OK, (1, 1), Cause.SERIES_DROPPED)
    _phase(check, 1, P.FIRING, P.OK, None, Cause.SERIES_DROPPED)


@pytest.mark.parametrize(
    ("before", "after"),
    [
        (OK, OK),
        (FIRING, FIRING),
        (OK, P.PENDING),
        (P.PENDING, FIRING),
        (P.PENDING, OK),
    ],
)
def test_an_alert_changes_only_between_ok_and_firing(
    before: Alert.State | SeriesPhase, after: Alert.State | SeriesPhase
) -> None:
    with pytest.raises(ValueError, match="an alert goes from OK to FIRING or back"):
        # A series phase where an alert state belongs: the refusal under test.
        _alert(_check(), 1, {}, before, after)  # type: ignore[arg-type]


def test_decisions_are_frozen_values() -> None:
    check = _check()
    change = _phase(check, 1, P.OK, P.PENDING, (1, 1))
    alert = _alert(check, 1, {}, OK, FIRING)
    assert change == _phase(check, 1, P.OK, P.PENDING, (1, 1))
    assert alert == _alert(check, 1, {}, OK, FIRING)
    # Assignments the type checker refuses too: the runtime refusal is under test.
    with pytest.raises(AttributeError):
        change.to_phase = P.FIRING  # type: ignore[misc]
    with pytest.raises(AttributeError):
        alert.to_state = OK  # type: ignore[misc]


def test_a_recorded_decision_names_its_causing_sample() -> None:
    change = _phase(_check(), 1, P.OK, P.PENDING, (1, 1))
    assert Recorded(500, change).cause is None
    assert Recorded(540, change, 500).cause == 500
    assert Recorded(540, change, cause=500) == Recorded(540, change, 500)
    # The cause is part of the fact's identity: another sample, or none, is another fact.
    assert Recorded(540, change, 500) != Recorded(540, change, 400)
    assert Recorded(540, change, 500) != Recorded(540, change)
    assert decisions.Decision is not None
