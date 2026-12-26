"""What the container tests ask of a log, asked of one that no container wrote.

Their shared assertions run nowhere but beside real senders, in CI: a kind of fact that they do
not know fails there first. Here a `Gregoreo` as theirs (its gateway a process, `ingest` on
real files) runs with the configs they use, and this test is the sender. So `-m process` meets
each kind of fact that their logs hold. What it can't show is what a real sender does.
"""

import contextlib
import dataclasses
import time
from collections.abc import Callable, Iterator, Mapping
from pathlib import Path
from typing import Any

import pytest

from gregoreo.facts.domain import CheckDefined
from gregoreo.facts.domain.checks import Alert
from gregoreo.facts.domain.events import ConfigApplied, Recorded
from tests.containers.conftest import (
    Gregoreo,
    WALContents,
    assert_acked_are_in_the_wal,
    assert_audit_agrees_with_the_wal,
    assert_each_check_is_defined_before_its_config,
    assert_events,
    eventually,
)
from tests.containers.targets import GAUGE
from tests.ingest_process import Gateway, series, write

pytestmark = pytest.mark.process

HOT = {"type": "threshold", "name": "hot", "matcher": {"__name__": GAUGE}, "threshold": 1}
SCRAPERS = {"failover_timeout": "3s"}


@pytest.fixture
def serving(tmp_path: Path) -> Iterator[Callable[..., Gregoreo]]:
    with Gateway() as gateway, contextlib.ExitStack() as stack:

        def make(**options: Any) -> Gregoreo:
            server = stack.enter_context(Gregoreo(tmp_path, "127.0.0.1", gateway, **options))
            server.start()
            return server

        yield make


def _sent(gregoreo: Gregoreo, at: int, value: float, labels: Mapping[str, str] = {}) -> None:
    batch = [
        series({"__name__": name, "job": "t", **labels}, at, said)
        for name, said in (("up_test", 1.0), (GAUGE, value))
    ]
    assert write(f"http://127.0.0.1:{gregoreo.port}", batch) == 204


def test_a_start_again_with_the_same_check_defines_it_once(
    serving: Callable[..., Gregoreo],
) -> None:
    gregoreo = serving()
    now = int(time.time() * 1000) - 120_000
    for i in range(60):
        if i == 30:
            gregoreo.stop()
            gregoreo.start()
        _sent(gregoreo, now + i * 1_000, 0.0)
    contents = gregoreo.read_back()
    assert contents.segments > 1
    assert assert_acked_are_in_the_wal(gregoreo, contents) == 120
    assert_events(contents, {"CheckDefined": 1, "ConfigApplied": 1})
    assert_audit_agrees_with_the_wal(contents)


def test_a_log_with_no_sample_has_its_checks(serving: Callable[..., Gregoreo]) -> None:
    contents = serving(scrapers=SCRAPERS).read_back()
    assert_events(contents, {"CheckDefined": 1, "ConfigApplied": 1, "ScrapersConfigApplied": 1})
    assert_audit_agrees_with_the_wal(contents)


def test_a_failover_with_an_alert_open_has_each_fact_and_its_audit(
    serving: Callable[..., Gregoreo],
) -> None:
    gregoreo = serving(checks=(HOT,), scrapers=SCRAPERS)
    now = int(time.time() * 1000) - 120_000
    replicas = [{"gregoreo_cluster": "it", "__replica__": name} for name in ("p0", "p1")]
    for i in range(40):
        _sent(gregoreo, now + i * 1_000, 5.0 if i >= 10 else 0.0, replicas[0])
    for i in range(50, 60):
        _sent(gregoreo, now + i * 1_000, 0.0, replicas[1])
    eventually(
        lambda: (
            [n.to_state for n in gregoreo.receiver.sent] == [Alert.State.FIRING, Alert.State.OK]
        ),
        what="both delivered",
    )
    contents = gregoreo.read_back()
    assert contents.segments > 1
    assert_events(
        contents,
        {
            "CheckDefined": 2,
            "ConfigApplied": 1,
            "ScrapersConfigApplied": 1,
            "ScrapingLeaderChanged": 2,
            "SeriesPhaseChanged": 2,
            "AlertChanged": 2,
            "Delivered": 2,
        },
    )
    assert_audit_agrees_with_the_wal(contents)


# --- what they refuse -----------------------------------------------------------------


def _of(events: list[Recorded], kind: type) -> list[Recorded]:
    return [entry for entry in events if isinstance(entry.event, kind)]


def _without_one(events: list[Recorded]) -> list[Recorded]:
    lost = _of(events, CheckDefined)[0]
    return [entry for entry in events if entry is not lost]


def _twice(events: list[Recorded]) -> list[Recorded]:
    again = _of(events, CheckDefined)[0]
    return [again, *events]


def _after_the_config(events: list[Recorded]) -> list[Recorded]:
    [config] = _of(events, ConfigApplied)
    last = _of(events, CheckDefined)[-1]
    return [Recorded(config.lsn + 1, entry.event) if entry is last else entry for entry in events]


def _of_another_threshold(events: list[Recorded]) -> list[Recorded]:
    """Both the definition and the config's identity, as if the file had said 3."""
    old = next(e.event for e in events if isinstance(e.event, CheckDefined))
    new = CheckDefined.of(old.definition.replace(b'"threshold":1.0', b'"threshold":3.0'), old.at)
    assert new.identity != old.identity
    out = []
    for entry in events:
        event = entry.event
        if event is old:
            event = new
        elif isinstance(event, ConfigApplied):
            identities = {new.identity, *event.identities} - {old.identity}
            event = dataclasses.replace(event, identities=tuple(sorted(identities)))
        out.append(Recorded(entry.lsn, event))
    return out


@pytest.fixture
def told(serving: Callable[..., Gregoreo]) -> WALContents:
    return serving(checks=(HOT,)).read_back()


@pytest.mark.parametrize("wrong", [_without_one, _twice, _after_the_config, _of_another_threshold])
def test_a_log_that_defines_its_checks_wrongly_is_refused(
    told: WALContents, wrong: Callable[[list[Recorded]], list[Recorded]]
) -> None:
    assert_each_check_is_defined_before_its_config(told)
    with pytest.raises(AssertionError):
        assert_each_check_is_defined_before_its_config(
            dataclasses.replace(told, events=wrong(told.events))
        )
