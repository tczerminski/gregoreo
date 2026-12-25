"""A check is one alert; `independent_by` splits it (gregoreo/facts/docs/checks.md, docs/adr/0028).

Every marble diagram of gregoreo/facts/docs/checks.md is a test here, with exactly its
samples and exactly its notifications. The check in every diagram:
`cpu > 90`, debounce 10 s (fires on the 2nd sample in a row above),
resolve_debounce none; a scrape every 10 s; timestamps and durations in ms.
"""

import contextlib
import json
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import Any, override

import pytest

from gregoreo.facts.domain import (
    ConfigApplied,
    Delivered,
    DomainEvent,
    Labels,
    Receipt,
    Recorded,
    Sample,
    SampleAppended,
    SeriesDefined,
    SeriesId,
)
from gregoreo.facts.domain.checks import (
    Alert,
    AlertTransition,
    Cause,
    Check,
    CheckRemoved,
    Duration,
)
from gregoreo.facts.domain.checks.base import Notification
from gregoreo.facts.domain.delivery import NotificationName
from gregoreo.facts.infrastructure.medium import MemoryMedium, SimulatedCrash
from gregoreo.ingest import open_memory_store
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import load_config
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests import medium_tools
from tests.delivering import delivering
from tests.faults import for_each_failure
from tests.stores import FullReplay, holds, log_of, open_test_store, with_log

OK, FIRING = Alert.State.OK, Alert.State.FIRING
API = {"job": "api"}
ABOVE, BELOW = 95.0, 50.0


def cpu_high(**changes: Any) -> Check:
    options: dict[str, Any] = {"threshold": 90, "debounce": Duration(10_000), **changes}
    return Check("cpu_high", API, **options)


class Recorder:
    """Every notification it is given, in order; sends each to one receiver."""

    def __init__(self) -> None:
        self.sent: list[Any] = []
        self.down = False

    def notify(self, notification: Notification) -> list[Receipt]:
        if self.down:
            raise RuntimeError("receiver is down")
        self.sent.append(notification)
        return [Receipt("ops", "", "")]


def scrape(rows: dict[str, str]) -> list[list[Any]]:
    """Marble rows ({"host=a,cluster=x": "· ▲ ▲ ..."}) as one batch per scrape, rows in order."""
    series = [
        ({"__name__": "cpu", **API, **dict(p.split("=") for p in name.split(","))}, marbles.split())
        for name, marbles in rows.items()
    ]
    columns = len(series[0][1])
    return [
        [(labels, t * 10_000, ABOVE if marbles[t] == "▲" else BELOW) for labels, marbles in series]
        for t in range(columns)
    ]


def heard(notifications: Iterable[AlertTransition]) -> list[tuple[Any, ...]]:
    """(group, state, t in s, causing host) per alert notification."""
    return [
        (dict(n.group.pairs), n.to_state, n.timestamp // 1000, dict(n.labels.pairs)["host"])
        for n in notifications
    ]


def run(rows: dict[str, str], check: Check | None = None) -> list[Any]:
    receiver = Recorder()
    with delivering(open_memory_store(MemoryMedium(), [check or cpu_high()]), receiver) as store:
        for batch in scrape(rows):
            store.append_batch(batch)
    return receiver.sent


# --- the diagrams ----------------------------------------------------------------


def test_one_alert_per_check_fires_once_and_resolves_once() -> None:
    sent = run(
        {
            "host=a": "·  ▲  ▲  ▲  ·  ·  ·  ·",
            "host=b": "·  ·  ▲  ▲  ▲  ▲  ·  ·",
        }
    )
    # Nothing at t=30 (b joins) nor at t=40 (a leaves, b still firing).
    assert heard(sent) == [({}, FIRING, 20, "a"), ({}, OK, 60, "b")]
    fired, resolved = sent
    assert (fired.from_state, resolved.from_state) == (OK, FIRING)
    assert (fired.value, resolved.value) == (ABOVE, BELOW)  # the causing samples


def test_order_within_a_scrape_is_the_order_samples_are_written() -> None:
    # a written before b: at t=40 the last firing series leaves before the
    # next one fires, so the alert resolves and fires again at one timestamp.
    sent = run(
        {
            "host=a": "·  ▲  ▲  ▲  ·  ·  ·  ·",
            "host=b": "·  ·  ·  ▲  ▲  ▲  ·  ·",
        }
    )
    assert heard(sent) == [
        ({}, FIRING, 20, "a"),
        ({}, OK, 40, "a"),
        ({}, FIRING, 40, "b"),
        ({}, OK, 60, "b"),
    ]
    # b written first: the count goes 1, 2, 1 at t=40, and nothing is sent there.
    sent = run(
        {
            "host=b": "·  ·  ·  ▲  ▲  ▲  ·  ·",
            "host=a": "·  ▲  ▲  ▲  ·  ·  ·  ·",
        }
    )
    assert heard(sent) == [({}, FIRING, 20, "a"), ({}, OK, 60, "b")]


def test_resolve_debounce_hands_the_alert_over_between_series() -> None:
    rows = {
        "host=a": "·  ▲  ▲  ▲  ·  ·  ·  ·",
        "host=b": "·  ·  ·  ·  ▲  ▲  ▲  ▲",
    }
    # resolve_debounce 20 s: a still counts as firing until t=60, b fires at t=50,
    # so the alert stays open across the handover and nothing more is sent.
    assert heard(run(rows, cpu_high(resolve_debounce=Duration(20_000)))) == [({}, FIRING, 20, "a")]
    # no resolve_debounce: a returns to ok at t=40, before b fires.
    assert heard(run(rows)) == [
        ({}, FIRING, 20, "a"),
        ({}, OK, 40, "a"),
        ({}, FIRING, 50, "b"),
    ]


def test_independent_by_gives_one_alert_per_label_value() -> None:
    sent = run(
        {
            "cluster=x,host=a": "·  ▲  ▲  ▲  ▲  ·  ·  ·",
            "cluster=x,host=b": "·  ·  ▲  ▲  ▲  ▲  ·  ·",
            "cluster=y,host=c": "·  ·  ·  ·  ▲  ▲  ▲  ·",
        },
        cpu_high(independent_by=["cluster"]),
    )
    x, y = {"cluster": "x"}, {"cluster": "y"}
    assert heard(sent) == [
        (x, FIRING, 20, "a"),
        (y, FIRING, 50, "c"),
        (x, OK, 60, "b"),
        (y, OK, 70, "c"),
    ]


def test_series_without_an_independent_by_label_is_in_the_empty_group() -> None:
    # As in Prometheus, a missing label and an empty one are the same. An
    # empty one never reaches the store (ADR 0037: the decoders drop it, the
    # store refuses it), so both hosts here lack the label as stored.
    sent = run(
        {
            "host=a": "·  ▲  ▲  ▲  ·",
            "host=b": "·  ·  ▲  ▲  ▲",
            "cluster=x,host=c": "·  ·  ·  ▲  ▲",
        },
        cpu_high(independent_by=["cluster"]),
    )
    empty, x = {"cluster": ""}, {"cluster": "x"}
    assert heard(sent) == [(empty, FIRING, 20, "a"), (x, FIRING, 40, "c")]


def test_evaluation_stays_per_series() -> None:
    # debounce 20 s: some host is above from t=10 to t=40, no host for 20 s.
    sent = run(
        {
            "host=a": "·  ▲  ▲  ·  ·  ·  ·  ·",
            "host=b": "·  ·  ·  ▲  ▲  ·  ·  ·",
        },
        cpu_high(debounce=Duration(20_000)),
    )
    assert sent == []


def test_a_dropped_series_closes_the_alert_it_held_open() -> None:
    # a fires at t=20; an operator drops it at t=40, between the scrapes of
    # t=30 and t=40. It was the alert's only firing series (b stays ok), so
    # the drop closes the alert, and the closing says the drop caused it.
    sent = run_dropping(
        {
            "host=a": "·  ▲  ▲  ▲  ✕",
            "host=b": "·  ·  ·  ·  ·  ·  ·  ·",
        }
    )
    assert heard(sent) == [({}, FIRING, 20, "a"), ({}, OK, 40, "a")]
    fired, closed = sent
    assert (fired.cause, closed.cause) == (Cause.SAMPLE, Cause.SERIES_DROPPED)
    assert closed.value is None  # no sample decided it


def run_dropping(rows: dict[str, str]) -> list[Any]:
    """`run`, where ✕ drops the row's series through the store before that
    column's scrape, at that column's wall time; the row ends there."""
    receiver, now = Recorder(), [0]
    series = [
        ({"__name__": "cpu", **API, **dict(p.split("=") for p in name.split(","))}, marbles.split())
        for name, marbles in rows.items()
    ]
    columns = max(len(marbles) for _, marbles in series)
    clock = lambda: now[0]  # noqa: E731
    with delivering(
        open_memory_store(MemoryMedium(), [cpu_high()], clock), receiver, clock
    ) as store:
        for t in range(columns):
            now[0] = t * 10_000
            live = [(labels, marbles[t]) for labels, marbles in series if t < len(marbles)]
            for labels, mark in live:
                if mark == "✕":
                    store.drop_series(labels, "decommissioned")
            store.append_batch(
                [
                    (labels, now[0], ABOVE if mark == "▲" else BELOW)
                    for labels, mark in live
                    if mark != "✕"
                ]
            )
    return receiver.sent


def test_pending_series_do_not_open_the_alert() -> None:
    check = cpu_high()
    sent = run({"host=a": "·  ▲  ·  ▲  ·", "host=b": "▲  ·  ▲  ·  ·"}, check)
    assert sent == []
    assert [a.state for a in check.alerts()] == [OK]


# --- identity ----------------------------------------------------------------------


def test_independent_by_is_sorted_unique_and_part_of_the_definition() -> None:
    assert (
        cpu_high(independent_by=["b", "a"]).version == cpu_high(independent_by=("a", "b")).version
    )
    assert cpu_high(independent_by=["a"]).version != cpu_high().version
    assert cpu_high(independent_by=["b", "a"]).definition()["independent_by"] == ["a", "b"]
    with pytest.raises(ValueError, match="twice"):
        cpu_high(independent_by=["a", "a"])
    with pytest.raises(ValueError, match="list"):
        cpu_high(independent_by="cluster")  # a str is a sequence of letters
    for bad in ([""], [1], ["a", None]):
        with pytest.raises(ValueError, match="non-empty label names"):
            cpu_high(independent_by=bad)
    assert cpu_high(independent_by=iter(["b", "a"])).independent_by == ("a", "b")  # read once


def test_empty_independent_by_keeps_the_old_version() -> None:
    # An empty independent_by adds no key to the definition (docs/adr/0028),
    # so the version is the one the same check has without it: adding the
    # option changed no identity. The hash pins the definition's format; it
    # was re-pinned when the debounce got a type naming its measure
    # (docs/adr/0043), and again when the definition got its evaluation
    # semantics number: each changed every threshold check's definition.
    assert "independent_by" not in cpu_high().definition()
    assert cpu_high().version == "f28eb6c4bca665e9"
    assert cpu_high(independent_by=[]).version == "f28eb6c4bca665e9"


def test_changing_independent_by_is_a_new_identity() -> None:
    m = MemoryMedium()
    rows = {
        "cluster=x,host=a": "▲  ▲",
        "cluster=y,host=c": "▲  ▲",
    }
    old = cpu_high()
    with delivering(open_memory_store(m, [old]), Recorder()) as store:
        for batch in scrape(rows):
            store.append_batch(batch)
    receiver = Recorder()
    new = cpu_high(independent_by=["cluster"])
    with delivering(open_memory_store(m.crash(), [new]), receiver) as store:
        pass
    removed, *announced = receiver.sent
    assert removed == CheckRemoved("cpu_high", old.version, removed.lsn)
    # One closing for the old alert, then one FIRING per group of the new
    # identity, at the ConfigApplied's LSN. No sample decided them: no value.
    assert [(dict(n.group.pairs), n.from_state, n.to_state) for n in announced] == [
        ({"cluster": "x"}, OK, FIRING),
        ({"cluster": "y"}, OK, FIRING),
    ]
    assert {n.lsn for n in announced} == {removed.lsn}
    assert [(n.version, n.value, n.timestamp) for n in announced] == [
        (new.version, None, 10_000)
    ] * 2
    assert [dict(n.labels.pairs)["host"] for n in announced] == ["a", "c"]


# --- delivery ----------------------------------------------------------------------


def _key(n: AlertTransition | NotificationName) -> tuple[Any, ...]:
    return (n.check, n.version, n.group, n.lsn)


def test_duplicate_after_crash_has_the_same_key() -> None:
    # The receiver was called, but the process died before Delivered was durable.
    m = MemoryMedium()

    class CrashAfterSending(Recorder):
        @override
        def notify(self, notification: Notification) -> list[Receipt]:
            receipts = super().notify(notification)
            m.fail_after(1)  # the next write, the report's Delivered, never lands
            return receipts

    first = CrashAfterSending()
    with contextlib.suppress(SimulatedCrash):
        store = open_test_store(m, [cpu_high(independent_by=["host"])], first)
        for batch in scrape({"host=a": "▲  ▲"}):
            store.append_batch(batch)
    again = Recorder()
    with open_test_store(m.crash(), [cpu_high(independent_by=["host"])], again) as store:
        [delivered] = [
            d
            for r in log_of(store).replay(0)
            if isinstance(r.event, Delivered)
            for d in r.event.deliveries
        ]
    assert [_key(n) for n in again.sent] == [_key(n) for n in first.sent]
    assert _key(delivered.name) == _key(again.sent[0])
    assert delivered.name.group == Labels.of({"host": "a"})


def test_a_removed_check_closing_is_delivered_with_no_group() -> None:
    m = MemoryMedium()
    with open_test_store(m, [cpu_high()], Recorder()) as store:
        for batch in scrape({"host=a": "▲  ▲"}):
            store.append_batch(batch)
    with open_test_store(m.crash(), [], Recorder()) as store:
        deliveries = [
            d
            for r in log_of(store).replay(0)
            if isinstance(r.event, Delivered)
            for d in r.event.deliveries
        ]
    assert [(d.name.group, d.state) for d in deliveries] == [(Labels(()), FIRING), (None, OK)]


def test_a_subscribed_check_left_open_is_closed_when_not_configured() -> None:
    # A check added at runtime (no ConfigApplied lists it) whose FIRING went
    # out: at the next start without it, it is closed like a removed one, at
    # the LSN of a ConfigApplied written for that, though the set is the same.
    m = MemoryMedium()
    hot = Check("hot", API, threshold=90)
    with open_test_store(m, [cpu_high()], Recorder()) as store:
        store.append({"__name__": "cpu", **API, "host": "a"}, 1, BELOW)
        store.subscribe(hot)
        store.append({"__name__": "cpu", **API, "host": "a"}, 2, ABOVE)
    receiver = Recorder()
    m = m.crash()
    with open_test_store(m, [cpu_high()], receiver) as store:
        config = [r for r in log_of(store).replay(0) if holds(r, ConfigApplied)]
    assert len(config) == 2
    assert config[0].event.identities == config[1].event.identities
    assert receiver.sent == [CheckRemoved("hot", hot.version, config[1].lsn)]
    # Closed: the next start owes and writes nothing more.
    receiver = Recorder()
    with open_test_store(m.crash(), [cpu_high()], receiver) as store:
        assert len([r for r in log_of(store).replay(0) if holds(r, ConfigApplied)]) == 2
    assert receiver.sent == []


# --- restore -----------------------------------------------------------------------


def test_restored_check_decides_like_the_original_at_alert_level() -> None:
    original = cpu_high(independent_by=["cluster"])
    entries: list[Recorded[DomainEvent]] = []
    labels: dict[SeriesId, Labels] = {}
    lsn = 0
    hosts = {1: ("x", "a"), 2: ("x", "b"), 3: ("y", "c")}
    for sid, (cluster, host) in hosts.items():
        labels[SeriesId(sid)] = Labels.of({**API, "cluster": cluster, "host": host})
        entries.append(
            Recorded(lsn := lsn + 1, SeriesDefined(SeriesId(sid), labels[SeriesId(sid)]))
        )
    entries.extend(
        Recorded(lsn := lsn + 1, SampleAppended(SeriesId(sid), Sample(t, ABOVE)))
        for t in (0, 10_000)
        for sid in (1, 2)
    )
    for entry in entries:
        original.apply(entry)
    original.drain()
    restored = cpu_high(independent_by=["cluster"])
    restored.restore(original.snapshot(), labels)
    assert restored.alerts() == original.alerts()
    later = [
        Recorded(lsn + 1, SampleAppended(SeriesId(1), Sample(20_000, BELOW))),  # x stays firing
        Recorded(lsn + 2, SampleAppended(SeriesId(3), Sample(20_000, ABOVE))),
        Recorded(lsn + 3, SampleAppended(SeriesId(3), Sample(30_000, ABOVE))),  # y fires
        Recorded(lsn + 4, SampleAppended(SeriesId(2), Sample(30_000, BELOW))),  # x resolves
    ]
    decided = []
    for check in (original, restored):
        for entry in later:
            check.apply(entry)
        decided.append(check.drain())
    assert decided[0] == decided[1]
    assert [(dict(n.group.pairs), n.to_state, n.series_id) for n in decided[0]] == [
        ({"cluster": "y"}, FIRING, 3),
        ({"cluster": "x"}, OK, 2),
    ]
    assert all(isinstance(n, AlertTransition) for n in decided[0])


# --- config ------------------------------------------------------------------------


def _check_file(tmp_path: Path, **extra: object) -> Path:
    path = tmp_path / "checks" / "cpu.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps({"type": "threshold", "name": "cpu", "matcher": API, "threshold": 90, **extra})
    )
    return path


@pytest.mark.parametrize(
    ("value", "match"),
    [
        ("cluster", "wrong type"),
        ([1], "wrong type"),
        ([["a"]], "wrong type"),
        (["a", "a"], "twice"),
    ],
    ids=["not a list", "not strings", "nested", "duplicates"],
)
def test_config_rejects_bad_independent_by(
    tmp_path: Path, value: Sequence[object], match: str
) -> None:
    path = _check_file(tmp_path, independent_by=value)
    with pytest.raises(ValueError, match=match) as error:
        load_config(tmp_path)
    assert str(path) in str(error.value)


def test_config_reads_independent_by(tmp_path: Path) -> None:
    _check_file(tmp_path, independent_by=["host", "cluster"])
    [check] = load_config(tmp_path).checks
    assert check.version == Check("cpu", API, 90, independent_by=["cluster", "host"]).version


# --- a failure at every write --------------------------------------------------------


def test_an_alert_firing_and_resolving_across_crashes_is_delivered_or_owed() -> None:
    # Two hosts hand the alert over and it resolves; the receiver is down for
    # a while (a turn stops, the rest is owed). After a failure at any write,
    # both recovery paths agree, every decision of a durable sample is
    # delivered or owed, and nothing decided is invented.
    rows = {"host=a": "·  ▲  ▲  ▲  ·  ·  ·", "host=b": "·  ·  ▲  ▲  ▲  ▲  ·"}
    batches = scrape(rows)

    def scenario(m: MemoryMedium) -> None:
        receiver = Recorder()
        with open_test_store(m, [cpu_high()], receiver, segment_size=256) as store:
            for t, batch in enumerate(batches):
                receiver.down = t in (2, 3)
                store.append_batch(batch)
            receiver.down = False
            store.roll_and_retain()

    reference = MemoryMedium()
    scenario(reference)
    with open_test_store(reference.crash(), [cpu_high()], segment_size=256) as store:
        decided = {
            (*_key(d.name), d.state)
            for r in log_of(store).replay(0)
            if isinstance(r.event, Delivered)
            for d in r.event.deliveries
        }
    assert {s for *_, s in decided} == {OK, FIRING}

    def check(m: MemoryMedium) -> None:
        down = Recorder()
        down.down = True
        # From the newest snapshot, and replaying the whole log: the same owed.
        a, b = medium_tools.fork(m)
        log = LogWriter(a, 256)
        with (
            with_log(delivering(TimeSeriesStore(log, [cpu_high()]), down), log) as store,
            delivering(TimeSeriesStore(FullReplay(b, 256), [cpu_high()]), down) as replayed,
        ):
            assert store.owed == replayed.owed
            delivered = {
                (*_key(d.name), d.state)
                for r in log_of(store).replay(0)
                if isinstance(r.event, Delivered)
                for d in r.event.deliveries
            }
            owed = {(*_key(n), n.to_state) for n in store.owed if isinstance(n, AlertTransition)}
            durable = {r.lsn for r in log_of(store).replay(0)}
        assert owed <= decided
        assert delivered <= decided
        assert {k for k in decided if k[3] in durable} <= owed | delivered

    assert for_each_failure(scenario, check) > 10
