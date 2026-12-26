"""A real Prometheus writing to gregoreo (docs/adr/0024, Real senders; ADR 0033).

Every test ends on `read_back`: what a fresh store recovers from the log,
never the running store's memory. Prometheus' own TSDB is the oracle for
what gregoreo's WAL must hold (`prometheus_raw_samples`), and the target's
counter, one more per scrape, is the oracle that needs no sender API.
"""

from collections.abc import Callable

import pytest

from gregoreo.facts.domain.checks import Alert
from gregoreo.facts.domain.delivery import Delivered
from tests.containers.conftest import (
    JOB,
    Exporter,
    Gregoreo,
    Sender,
    assert_acked_are_in_the_wal,
    assert_counter_has_no_gap_and_no_repeat,
    assert_events,
    assert_wal_equals_prometheus,
    eventually,
    key,
    prometheus_config,
    prometheus_raw_samples,
)
from tests.containers.targets import COUNTER, GAUGE, MetricsTarget

pytestmark = pytest.mark.containers

FAILED = "prometheus_remote_storage_samples_failed_total"
RETRIED = "prometheus_remote_storage_samples_retried_total"
SELECTOR = f'{{job="{JOB}"}}'


def _acked_counter(gregoreo: Gregoreo) -> int:
    """The highest counter value gregoreo acknowledged (204), 0 for none."""
    return int(max(gregoreo.acked_values(COUNTER), default=0))


def test_prometheus_remote_write_lands_with_its_labels(
    gregoreo_server: Callable[..., Gregoreo],
    metrics_target: MetricsTarget,
    prometheus: Callable[[str], Sender],
) -> None:
    gregoreo = gregoreo_server()
    sender = prometheus(prometheus_config(metrics_target, gregoreo, external_labels={"site": "it"}))
    want = {
        "__name__": "up_test",
        "job": JOB,
        "instance": f"{gregoreo.host_alias}:{metrics_target.port}",
        "site": "it",
    }
    eventually(lambda: any(labels == want for labels, _, _ in gregoreo.acked("up_test")))
    assert sender.metric(FAILED) == 0

    contents = gregoreo.read_back()
    assert assert_acked_are_in_the_wal(gregoreo, contents) > 0
    assert contents.samples[key(want)], "no up_test in the WAL"
    assert {v for _, v in contents.samples[key(want)]} == {1.0}
    assert_events(contents, {"CheckDefined": 1, "ConfigApplied": 1})


def test_wal_equals_what_prometheus_scraped(
    gregoreo_server: Callable[..., Gregoreo],
    metrics_target: MetricsTarget,
    prometheus: Callable[[str], Sender],
) -> None:
    gregoreo = gregoreo_server()
    sender = prometheus(prometheus_config(metrics_target, gregoreo, external_labels={"site": "it"}))
    eventually(lambda: _acked_counter(gregoreo) >= 10, what="10 scrapes acknowledged")

    contents = gregoreo.read_back()
    oracle = prometheus_raw_samples(sender, SELECTOR, "10m", {"site": "it"})
    assert assert_wal_equals_prometheus(contents, oracle) >= 7
    assert_acked_are_in_the_wal(gregoreo, contents)
    assert_counter_has_no_gap_and_no_repeat(contents, COUNTER)
    assert_events(contents, {"CheckDefined": 1, "ConfigApplied": 1})
    assert sender.metric(FAILED) == 0


def test_wal_counter_has_no_gap_and_no_repeat(
    gregoreo_server: Callable[..., Gregoreo],
    metrics_target: MetricsTarget,
    prometheus: Callable[[str], Sender],
) -> None:
    gregoreo = gregoreo_server()
    prometheus(prometheus_config(metrics_target, gregoreo))
    eventually(lambda: _acked_counter(gregoreo) >= 8, what="8 scrapes acknowledged")

    contents = gregoreo.read_back()
    values = assert_counter_has_no_gap_and_no_repeat(contents, COUNTER)
    assert len(values) >= 7
    assert_acked_are_in_the_wal(gregoreo, contents)


def test_restart_mid_stream_loses_and_duplicates_nothing(
    gregoreo_server: Callable[..., Gregoreo],
    metrics_target: MetricsTarget,
    prometheus: Callable[[str], Sender],
) -> None:
    gregoreo = gregoreo_server()
    sender = prometheus(prometheus_config(metrics_target, gregoreo))
    eventually(lambda: _acked_counter(gregoreo) >= 5, what="5 scrapes acknowledged")

    gregoreo.stop()  # while Prometheus scrapes and writes
    down_at = metrics_target.scrapes
    eventually(lambda: metrics_target.scrapes >= down_at + 3, what="3 scrapes while down")
    gregoreo.start()  # the same directory, the same socket: the gateway stayed, and said 503
    up_at = metrics_target.scrapes
    eventually(lambda: _acked_counter(gregoreo) >= up_at + 3, what="3 scrapes after the restart")

    contents = gregoreo.read_back()
    oracle = prometheus_raw_samples(sender, SELECTOR, "10m")
    assert assert_wal_equals_prometheus(contents, oracle) >= up_at + 2
    values = assert_counter_has_no_gap_and_no_repeat(contents, COUNTER)
    assert set(range(down_at, up_at + 1)) <= set(values), "the scrapes while down are missing"
    assert_acked_are_in_the_wal(gregoreo, contents)
    assert_events(
        contents, {"CheckDefined": 1, "ConfigApplied": 1}
    )  # a restart on the same config writes neither
    assert sender.metric(FAILED) == 0
    assert sender.metric(RETRIED) > 0


def test_prometheus_retries_are_idempotent(
    gregoreo_server: Callable[..., Gregoreo],
    metrics_target: MetricsTarget,
    prometheus: Callable[[str], Sender],
) -> None:
    gregoreo = gregoreo_server()
    sender = prometheus(prometheus_config(metrics_target, gregoreo))
    eventually(lambda: _acked_counter(gregoreo) >= 3, what="3 scrapes acknowledged")

    gregoreo.unavailable_for(4.0)
    held_at = metrics_target.scrapes
    eventually(lambda: any(r.status == 503 for r in gregoreo.requests), what="a 503")
    eventually(lambda: _acked_counter(gregoreo) >= held_at + 6, what="caught up after the 503s")

    contents = gregoreo.read_back()
    oracle = prometheus_raw_samples(sender, SELECTOR, "10m")
    assert assert_wal_equals_prometheus(contents, oracle) >= held_at + 4
    values = assert_counter_has_no_gap_and_no_repeat(contents, COUNTER)
    assert set(range(held_at, held_at + 6)) <= set(values)
    assert_acked_are_in_the_wal(gregoreo, contents)
    # Held off before the store: nothing written twice, so nothing to resend.
    assert not any(r.duplicates for r in gregoreo.requests)
    assert_events(contents, {"CheckDefined": 1, "ConfigApplied": 1})
    assert sender.metric(FAILED) == 0
    assert sender.metric(RETRIED) > 0


def test_prometheus_resends_of_written_batches_are_duplicates(
    gregoreo_server: Callable[..., Gregoreo],
    metrics_target: MetricsTarget,
    prometheus: Callable[[str], Sender],
) -> None:
    # The answer to a written batch is lost (written, then 503, as after a
    # timeout or a dropped connection), so Prometheus resends samples that
    # gregoreo already has. They are accepted as duplicates (204), written
    # once, and Prometheus counts nothing failed (ADR 0033, idempotent retries).
    gregoreo = gregoreo_server()
    sender = prometheus(prometheus_config(metrics_target, gregoreo))
    eventually(lambda: _acked_counter(gregoreo) >= 3, what="3 scrapes acknowledged")

    gregoreo.drop_answers_for(3.0)
    held_at = metrics_target.scrapes
    eventually(
        lambda: any(r.written and r.status == 503 for r in gregoreo.requests),
        what="a written batch answered 503",
    )
    eventually(
        lambda: any(r.status == 204 and r.duplicates for r in gregoreo.requests),
        what="a resend answered 204 as duplicates",
    )
    eventually(lambda: _acked_counter(gregoreo) >= held_at + 6, what="caught up after the resends")

    contents = gregoreo.read_back()
    oracle = prometheus_raw_samples(sender, SELECTOR, "10m")
    assert assert_wal_equals_prometheus(contents, oracle) >= held_at + 4
    values = assert_counter_has_no_gap_and_no_repeat(contents, COUNTER)  # no repeat
    assert set(range(held_at, held_at + 6)) <= set(values)
    assert_acked_are_in_the_wal(gregoreo, contents)
    assert_events(
        contents, {"CheckDefined": 1, "ConfigApplied": 1}
    )  # a resend defines no series again
    assert sender.metric(FAILED) == 0
    assert sender.metric(RETRIED) > 0


def test_a_check_fires_from_prometheus_samples(
    gregoreo_server: Callable[..., Gregoreo],
    metrics_target: MetricsTarget,
    prometheus: Callable[[str], Sender],
) -> None:
    hot = {"type": "threshold", "name": "hot", "matcher": {"__name__": GAUGE}, "threshold": 1}
    gregoreo = gregoreo_server(checks=(hot,))
    prometheus(prometheus_config(metrics_target, gregoreo))
    eventually(lambda: gregoreo.acked_values(GAUGE) == {0.0}, what="the gauge at 0")

    def states() -> list[Alert.State]:
        return [n.to_state for n in gregoreo.receiver.sent if n.check == "hot"]

    metrics_target.gauge = 5.0
    eventually(lambda: states() == [Alert.State.FIRING], what="FIRING delivered")
    metrics_target.gauge = 0.0
    eventually(lambda: states() == [Alert.State.FIRING, Alert.State.OK], what="OK delivered")

    contents = gregoreo.read_back()
    assert_acked_are_in_the_wal(gregoreo, contents)
    # `hot` has no debounce and sees one series: the 0.0s stay OK and record
    # nothing, the first 5.0 takes OK -> FIRING and the first 0.0 after it
    # FIRING -> OK, two edges, each moving the one alert: two alert changes.
    assert_events(
        contents,
        {
            "CheckDefined": 2,
            "ConfigApplied": 1,
            "SeriesPhaseChanged": 2,
            "AlertChanged": 2,
            "Delivered": 2,
        },
    )
    [firing, resolved] = [d for e in contents.of(Delivered) for d in e.deliveries]
    assert (firing.name.check, firing.state) == ("hot", Alert.State.FIRING)
    assert (resolved.name.check, resolved.state) == ("hot", Alert.State.OK)
    # Each decided by a sample in the WAL, of the gauge, at the value that crossed.
    assert contents.sample_at[firing.name.lsn][2] == 5.0
    assert contents.sample_at[resolved.name.lsn][2] == 0.0


def test_prometheus_v2_message_gets_415(
    gregoreo_server: Callable[..., Gregoreo],
    metrics_target: MetricsTarget | Exporter,
    prometheus: Callable[[str], Sender],
) -> None:
    # What Prometheus 3.17 does with the 415 (ADR 0033, "What the real senders
    # do"): no fallback to 1.0. Every batch goes as 2.0, is refused, dropped
    # and counted failed; nothing is retried, nothing is written.
    gregoreo = gregoreo_server()
    config = prometheus_config(
        metrics_target, gregoreo, protobuf_message="io.prometheus.write.v2.Request"
    )
    sender = prometheus(config)
    eventually(lambda: len(gregoreo.requests) >= 3, what="three batches sent")
    failed = eventually(lambda: sender.metric(FAILED), what="failed samples")
    eventually(lambda: sender.metric(FAILED) > failed, what="failed samples growing")

    assert {(r.content_encoding, r.status) for r in gregoreo.requests} == {("snappy", 415)}
    assert sender.metric(RETRIED) == 0
    contents = gregoreo.read_back()
    assert contents.samples == {}
    assert_events(contents, {"CheckDefined": 1, "ConfigApplied": 1})
