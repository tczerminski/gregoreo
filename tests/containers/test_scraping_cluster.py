"""A scraping cluster of two real Prometheus servers writing to gregoreo (ADR 0034;
ADR 0024, Real senders).

Both replicas scrape the same target and send the same series, told apart
only by `__replica__` in their `external_labels`; both carry
`gregoreo_cluster: it`. gregoreo keeps one stream per cluster: its leader's.

The log is the one `ingest` runs, segments on a disk medium, which keeps
an audit and the leaders in each segment's snapshot. Each test also checks
that the traffic rolled a segment and that the audit agrees with the WAL
(ADR 0031). The first replica is started alone and waited for, so the
election is known: `p0` leads until it stops.
"""

import itertools
from collections.abc import Callable
from typing import Any

import pytest

from gregoreo.facts.domain import ScrapingLeaderChanged
from gregoreo.facts.domain.checks import Alert
from gregoreo.facts.domain.delivery import Delivered
from tests.containers.conftest import (
    JOB,
    Gregoreo,
    Sender,
    WALContents,
    assert_acked_are_in_the_wal,
    assert_audit_agrees_with_the_wal,
    assert_events,
    assert_wal_equals_prometheus,
    eventually,
    key,
    prometheus_config,
    prometheus_raw_samples,
)
from tests.containers.targets import GAUGE, MetricsTarget

pytestmark = pytest.mark.containers

FAILED = "prometheus_remote_storage_samples_failed_total"
CLUSTER = {"gregoreo_cluster": "it"}
# 3 s, not the default 30 s, so a failover happens within the test.
SCRAPERS = {"failover_timeout": "3s"}
# The restart scenario's own timeout. With 3 s, an outage plus p0's send lag
# (a slow runner, Prometheus' backoff, a replay at start) past 3 s of sample
# time lets p1's backlog take over for real, which is the failover working, not a
# restart bug. 30 s leaves the restart well inside it, so the assertion
# reads only what the restart did: a lost leader would be a second election.
RESTART_CONFIG = {"failover_timeout": "30s"}
TIMEOUT_MS = 3000
SCRAPE_MS = 1000


def _acked_from(gregoreo: Gregoreo, replica: str) -> list[int]:
    """Timestamps of up_test samples from `replica` that gregoreo answered 204."""
    return [t for labels, t, _ in gregoreo.acked("up_test") if labels.get("__replica__") == replica]


def _replica(
    prometheus: Callable[[str], Sender], target: MetricsTarget, gregoreo: Gregoreo, name: str
) -> Sender:
    labels = {**CLUSTER, "__replica__": name}
    sender = prometheus(prometheus_config(target, gregoreo, external_labels=labels))
    eventually(lambda: len(_acked_from(gregoreo, name)) >= 2, what=f"{name} acknowledged")
    return sender


def _up_test(gregoreo: Gregoreo, target: MetricsTarget) -> tuple[Any, ...]:
    instance = f"{gregoreo.host_alias}:{target.port}"
    return key({"__name__": "up_test", "job": JOB, "instance": instance, **CLUSTER})


def _changes(contents: WALContents) -> list[tuple[str | None, str]]:
    return [(c.previous, c.leader) for c in contents.of(ScrapingLeaderChanged)]


def _checks_of_the_log(gregoreo: Gregoreo, contents: WALContents) -> None:
    """What every scraping cluster test asserts about the log itself.

    Every sample gregoreo acknowledged from the leader of its time is in the
    WAL (another replica's are answered 204 and dropped, by design); a segment
    rolled, and the audit agrees with the WAL."""
    changes = contents.of(ScrapingLeaderChanged)

    def from_the_leader(labels: dict[str, str], timestamp: int) -> bool:
        leaders = [c.leader for c in changes if c.at <= timestamp]
        return bool(leaders) and labels.get("__replica__") == leaders[-1]

    assert assert_acked_are_in_the_wal(gregoreo, contents, from_the_leader) > 0
    assert contents.segments > 1, "the traffic rolled no segment"
    assert_audit_agrees_with_the_wal(contents)


def test_scraping_cluster_of_prometheus_gives_one_stream(
    gregoreo_server: Callable[..., Gregoreo],
    metrics_target: MetricsTarget,
    prometheus: Callable[[str], Sender],
) -> None:
    gregoreo = gregoreo_server(scrapers=RESTART_CONFIG)
    leader = _replica(prometheus, metrics_target, gregoreo, "p0")
    other = _replica(prometheus, metrics_target, gregoreo, "p1")
    eventually(lambda: len(_acked_from(gregoreo, "p1")) >= 4, what="both replicas writing")

    # A restart in the middle: the leader comes back from the log (from
    # the snapshots, then replay), so p0 still leads and
    # the restart, far shorter than the failover timeout (RESTART_CONFIG), makes
    # no failover. A lost leader would show as a second election.
    gregoreo.stop()
    gregoreo.start()
    before = (len(_acked_from(gregoreo, "p0")), len(_acked_from(gregoreo, "p1")))
    eventually(
        lambda: (
            len(_acked_from(gregoreo, "p0")) >= before[0] + 4
            and len(_acked_from(gregoreo, "p1")) >= before[1] + 4
        ),
        what="both replicas writing after the restart",
    )

    # The other replica's samples are dropped, and answered 204: it counts no failure.
    assert leader.metric(FAILED) == 0
    assert other.metric(FAILED) == 0
    contents = gregoreo.read_back()
    for series in contents.samples:
        assert dict(series)["gregoreo_cluster"] == "it"
        assert "__replica__" not in dict(series)
    assert_events(
        contents,
        {
            "CheckDefined": 1,
            "ConfigApplied": 1,
            "ScrapersConfigApplied": 1,
            "ScrapingLeaderChanged": 1,
        },
    )
    assert _changes(contents) == [(None, "p0")]
    # One stream, and it is the leader's: gregoreo's WAL equals p0's own TSDB,
    # across the restart.
    oracle = prometheus_raw_samples(leader, f'{{job="{JOB}"}}', "10m", CLUSTER)
    assert assert_wal_equals_prometheus(contents, oracle) >= 8
    _checks_of_the_log(gregoreo, contents)


def test_failover_when_the_leader_container_stops(
    gregoreo_server: Callable[..., Gregoreo],
    metrics_target: MetricsTarget,
    prometheus: Callable[[str], Sender],
) -> None:
    gregoreo = gregoreo_server(scrapers=SCRAPERS)
    leader = _replica(prometheus, metrics_target, gregoreo, "p0")
    _replica(prometheus, metrics_target, gregoreo, "p1")

    leader.stop()
    last = max(_acked_from(gregoreo, "p0"))
    # p1 takes over with its first sample past `last + timeout`; this waits
    # for two scrapes past that, so the takeover must have happened.
    eventually(
        lambda: max(_acked_from(gregoreo, "p1")) > last + TIMEOUT_MS + 2 * SCRAPE_MS,
        what="p1 writing past the failover timeout",
    )

    contents = gregoreo.read_back()
    assert _changes(contents) == [(None, "p0"), ("p0", "p1")]
    times = [t for t, _ in contents.samples[_up_test(gregoreo, metrics_target)]]
    assert all(a < b for a, b in itertools.pairwise(times))
    gap = max(b - a for a, b in itertools.pairwise(times))
    # The other replica's first sample past the timeout takes over, and its
    # samples are a scrape apart: no gap longer than the timeout plus one.
    assert gap <= TIMEOUT_MS + SCRAPE_MS, gap
    assert max(times) > last + TIMEOUT_MS, "the series does not go on after the takeover"
    assert_events(
        contents,
        {
            "CheckDefined": 1,
            "ConfigApplied": 1,
            "ScrapersConfigApplied": 1,
            "ScrapingLeaderChanged": 2,
        },
    )
    _checks_of_the_log(gregoreo, contents)


def test_wal_holds_exactly_the_expected_events_and_the_audit_agrees(
    gregoreo_server: Callable[..., Gregoreo],
    metrics_target: MetricsTarget,
    prometheus: Callable[[str], Sender],
) -> None:
    # The whole story once: an election, a check firing on the leader's
    # samples, a failover, and the check resolving on the new leader's. The
    # WAL holds exactly these facts, and the audit holds each at its LSN.
    hot = {"type": "threshold", "name": "hot", "matcher": {"__name__": GAUGE}, "threshold": 1}
    gregoreo = gregoreo_server(checks=(hot,), scrapers=SCRAPERS)
    leader = _replica(prometheus, metrics_target, gregoreo, "p0")
    _replica(prometheus, metrics_target, gregoreo, "p1")

    def states() -> list[Alert.State]:
        return [n.to_state for n in gregoreo.receiver.sent if n.check == "hot"]

    metrics_target.gauge = 5.0
    eventually(lambda: states() == [Alert.State.FIRING], what="FIRING delivered")
    leader.stop()
    last = max(_acked_from(gregoreo, "p0"))
    eventually(
        lambda: max(_acked_from(gregoreo, "p1")) > last + TIMEOUT_MS + 2 * SCRAPE_MS,
        what="p1 writing past the failover timeout",
    )
    metrics_target.gauge = 0.0
    eventually(lambda: states() == [Alert.State.FIRING, Alert.State.OK], what="OK delivered")

    contents = gregoreo.read_back()
    # One series of the gauge (the cluster's samples are one stream), and `hot`
    # has no debounce: p0's 5.0 takes OK -> FIRING and p1's 0.0 FIRING -> OK,
    # two edges, each moving the one alert, two alert changes. The samples
    # at or below 1 stay OK and record nothing.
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
    assert _changes(contents) == [(None, "p0"), ("p0", "p1")]
    [firing, resolved] = [d for e in contents.of(Delivered) for d in e.deliveries]
    assert (firing.state, resolved.state) == (Alert.State.FIRING, Alert.State.OK)
    # The resolve was decided by p1's sample, after p1 took over.
    [_, takeover] = [r for r in contents.events if isinstance(r.event, ScrapingLeaderChanged)]
    assert resolved.name.lsn > takeover.lsn
    _checks_of_the_log(gregoreo, contents)


def test_misconfigured_replica_without_cluster_is_rejected_loudly(
    gregoreo_server: Callable[..., Gregoreo],
    metrics_target: MetricsTarget,
    prometheus: Callable[[str], Sender],
) -> None:
    # Only `__replica__`, no cluster label: refused (400, ADR 0034), so
    # Prometheus counts every sample failed and gregoreo stores none of them.
    gregoreo = gregoreo_server(scrapers=SCRAPERS)
    config = prometheus_config(metrics_target, gregoreo, external_labels={"__replica__": "p0"})
    sender = prometheus(config)
    first = eventually(lambda: sender.metric(FAILED), what="failed samples")
    eventually(lambda: sender.metric(FAILED) > first, what="failed samples growing")
    assert {r.status for r in gregoreo.requests} == {400}

    contents = gregoreo.read_back()
    assert contents.samples == {}
    assert_events(contents, {"CheckDefined": 1, "ConfigApplied": 1, "ScrapersConfigApplied": 1})
    assert not gregoreo.acked_all()
    assert_audit_agrees_with_the_wal(contents)  # nothing to roll: no sample was written
