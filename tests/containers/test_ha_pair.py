"""An HA pair of real Prometheus servers writing to gregoreo (ADR 0034; ADR 0024, Real senders).

Both replicas scrape the same target and send the same series, told apart
only by `__replica__` in their `external_labels`; both carry
`gregoreo_cluster: it`. gregoreo keeps one stream per cluster: its leader's.

These run on the segmented log (`log="segments"`), which keeps an audit and
the leaders in each segment's snapshot, so each also checks that the audit
agrees with the WAL (ADR 0031). Segments are small, so the traffic rolls
them. The first replica is started alone and waited for, so the election is
known: `p0` leads until it stops.
"""

import pytest

from gregoreo.domain import HaLeaderChanged
from gregoreo.domain.checks import CheckState
from gregoreo.domain.delivery import Delivered
from tests.containers.conftest import (
    JOB,
    Gregoreo,
    Sender,
    assert_audit_agrees_with_the_wal,
    assert_events,
    assert_wal_equals_prometheus,
    eventually,
    key,
    prometheus_config,
    prometheus_raw_samples,
)
from tests.containers.targets import GAUGE

pytestmark = pytest.mark.containers

FAILED = "prometheus_remote_storage_samples_failed_total"
CLUSTER = {"gregoreo_cluster": "it"}
# 3 s, not the default 30 s, so a failover happens within the test.
HA = {"failover_timeout": "3s"}
TIMEOUT_MS = 3000
SCRAPE_MS = 1000


def _acked_from(gregoreo: Gregoreo, replica: str) -> list[int]:
    """Timestamps of up_test samples from `replica` that gregoreo answered 204."""
    return [t for labels, t, _ in gregoreo.acked("up_test") if labels.get("__replica__") == replica]


def _replica(prometheus, target, gregoreo: Gregoreo, name: str) -> Sender:
    labels = {**CLUSTER, "__replica__": name}
    sender = prometheus(prometheus_config(target, gregoreo, external_labels=labels))
    eventually(lambda: len(_acked_from(gregoreo, name)) >= 2, what=f"{name} acknowledged")
    return sender


def _up_test(gregoreo: Gregoreo, target) -> tuple:
    instance = f"{gregoreo.host_alias}:{target.port}"
    return key({"__name__": "up_test", "job": JOB, "instance": instance, **CLUSTER})


def _changes(contents) -> list[tuple[str | None, str]]:
    return [(c.previous, c.leader) for c in contents.of(HaLeaderChanged)]


def test_ha_pair_of_prometheus_gives_one_stream(gregoreo_server, metrics_target, prometheus):
    gregoreo = gregoreo_server(ha=HA, log="segments")
    leader = _replica(prometheus, metrics_target, gregoreo, "p0")
    follower = _replica(prometheus, metrics_target, gregoreo, "p1")
    eventually(lambda: len(_acked_from(gregoreo, "p1")) >= 6, what="the pair writing")

    # The follower's samples are dropped, and answered 204: it counts no failure.
    assert leader.metric(FAILED) == 0
    assert follower.metric(FAILED) == 0
    contents = gregoreo.read_back()
    for series in contents.samples:
        assert dict(series)["gregoreo_cluster"] == "it"
        assert "__replica__" not in dict(series)
    assert_events(contents, {"ConfigApplied": 1, "HaConfigApplied": 1, "HaLeaderChanged": 1})
    assert _changes(contents) == [(None, "p0")]
    assert contents.segments > 1, "the traffic rolled no segment"
    # One stream, and it is the leader's: gregoreo's WAL equals p0's own TSDB.
    oracle = prometheus_raw_samples(leader, f'{{job="{JOB}"}}', "10m", CLUSTER)
    assert assert_wal_equals_prometheus(contents, oracle) >= 5
    assert_audit_agrees_with_the_wal(contents)


def test_ha_failover_when_the_leader_container_stops(gregoreo_server, metrics_target, prometheus):
    gregoreo = gregoreo_server(ha=HA, log="segments")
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
    assert contents.segments > 1, "the traffic rolled no segment"
    times = [t for t, _ in contents.samples[_up_test(gregoreo, metrics_target)]]
    assert all(a < b for a, b in zip(times, times[1:], strict=False))
    gap = max(b - a for a, b in zip(times, times[1:], strict=False))
    # The follower's first sample past the timeout takes over, and its
    # samples are a scrape apart: no gap longer than the timeout plus one.
    assert gap <= TIMEOUT_MS + SCRAPE_MS, gap
    assert_events(contents, {"ConfigApplied": 1, "HaConfigApplied": 1, "HaLeaderChanged": 2})
    assert_audit_agrees_with_the_wal(contents)


def test_wal_holds_exactly_the_expected_events_and_the_audit_agrees(
    gregoreo_server, metrics_target, prometheus
):
    # The whole story once: an election, a check firing on the leader's
    # samples, a failover, and the check resolving on the new leader's. The
    # WAL holds exactly these facts, and the audit holds each at its LSN.
    hot = {"type": "threshold", "name": "hot", "matcher": {"__name__": GAUGE}, "threshold": 1}
    gregoreo = gregoreo_server(checks=(hot,), ha=HA, log="segments")
    leader = _replica(prometheus, metrics_target, gregoreo, "p0")
    _replica(prometheus, metrics_target, gregoreo, "p1")

    def states():
        return [n.to_state for n in gregoreo.notifier.sent if n.check == "hot"]

    metrics_target.gauge = 5.0
    eventually(lambda: states() == [CheckState.FIRING], what="FIRING delivered")
    leader.stop()
    last = max(_acked_from(gregoreo, "p0"))
    eventually(
        lambda: max(_acked_from(gregoreo, "p1")) > last + TIMEOUT_MS + 2 * SCRAPE_MS,
        what="p1 writing past the failover timeout",
    )
    metrics_target.gauge = 0.0
    eventually(lambda: states() == [CheckState.FIRING, CheckState.OK], what="OK delivered")

    contents = gregoreo.read_back()
    assert_events(
        contents,
        {"ConfigApplied": 1, "HaConfigApplied": 1, "HaLeaderChanged": 2, "Delivered": 2},
    )
    assert _changes(contents) == [(None, "p0"), ("p0", "p1")]
    [firing, resolved] = [d for e in contents.of(Delivered) for d in e.deliveries]
    assert (firing.state, resolved.state) == (CheckState.FIRING, CheckState.OK)
    # The resolve was decided by p1's sample, after p1 took over.
    [_, takeover] = [r for r in contents.events if isinstance(r.event, HaLeaderChanged)]
    assert resolved.lsn > takeover.lsn
    assert_audit_agrees_with_the_wal(contents)


def test_ha_misconfigured_replica_without_cluster_is_rejected_loudly(
    gregoreo_server, metrics_target, prometheus
):
    # Only `__replica__`, no cluster label: refused (400, ADR 0034), so
    # Prometheus counts every sample failed and gregoreo stores none of them.
    gregoreo = gregoreo_server(ha=HA, log="segments")
    config = prometheus_config(metrics_target, gregoreo, external_labels={"__replica__": "p0"})
    sender = prometheus(config)
    first = eventually(lambda: sender.metric(FAILED), what="failed samples")
    eventually(lambda: sender.metric(FAILED) > first, what="failed samples growing")
    assert {r.status for r in gregoreo.requests} == {400}

    contents = gregoreo.read_back()
    assert contents.samples == {}
    assert_events(contents, {"ConfigApplied": 1, "HaConfigApplied": 1})
    assert_audit_agrees_with_the_wal(contents)
