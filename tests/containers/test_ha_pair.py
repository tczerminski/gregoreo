"""An HA pair of real Prometheus servers writing to gregoreo (ADR 0034; ADR 0024, Real senders).

Both replicas scrape the same target and send the same series, told apart
only by `__replica__` in their `external_labels`; both carry
`gregoreo_cluster: it`. gregoreo keeps one stream per cluster: its leader's.

Each runs on both logs (`LOGS`): the one-file WAL on disk, and the
segmented log, which keeps an audit and the leaders in each segment's
snapshot. On the segmented log each test also checks that the traffic
rolled a segment and that the audit agrees with the WAL (ADR 0031); the
one-file log keeps no audit, and the segmented log has no disk medium yet
(ADR 0023), so those two checks run in memory only. The first replica is
started alone and waited for, so the election is known: `p0` leads until it
stops.
"""

import pytest

from gregoreo.domain import HaLeaderChanged
from gregoreo.domain.checks import CheckState
from gregoreo.domain.delivery import Delivered
from tests.containers.conftest import (
    JOB,
    Gregoreo,
    Sender,
    WalContents,
    assert_acked_are_in_the_wal,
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
# The restart scenario's own timeout. With 3 s, an outage plus p0's send lag
# (a slow runner, Prometheus' backoff, a replay at start) past 3 s of sample
# time lets p1's backlog take over for real, which is HA working, not a
# restart bug. 30 s leaves the restart well inside it, so the assertion
# reads only what the restart did: a lost leader would be a second election.
HA_RESTART = {"failover_timeout": "30s"}
TIMEOUT_MS = 3000
SCRAPE_MS = 1000
LOGS = pytest.mark.parametrize("log", ["disk", "segments"])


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


def _checks_of_the_log(gregoreo: Gregoreo, contents: WalContents) -> None:
    """What every HA test asserts about the log itself.

    Every sample gregoreo acknowledged from the leader of its time is in the
    WAL (a follower's are answered 204 and dropped, by design). On the
    segmented log also: a segment rolled, and the audit agrees with the WAL."""
    changes = contents.of(HaLeaderChanged)

    def from_the_leader(labels, timestamp) -> bool:
        leaders = [c.leader for c in changes if c.at <= timestamp]
        return bool(leaders) and labels.get("__replica__") == leaders[-1]

    assert assert_acked_are_in_the_wal(gregoreo, contents, from_the_leader) > 0
    if gregoreo.medium is not None:
        assert contents.segments > 1, "the traffic rolled no segment"
        assert_audit_agrees_with_the_wal(contents)


@LOGS
def test_ha_pair_of_prometheus_gives_one_stream(gregoreo_server, metrics_target, prometheus, log):
    gregoreo = gregoreo_server(ha=HA_RESTART, log=log)
    leader = _replica(prometheus, metrics_target, gregoreo, "p0")
    follower = _replica(prometheus, metrics_target, gregoreo, "p1")
    eventually(lambda: len(_acked_from(gregoreo, "p1")) >= 4, what="the pair writing")

    # A restart in the middle: the leader comes back from the log (the
    # segmented log: from the snapshots, then replay), so p0 still leads and
    # the restart, far shorter than the failover timeout (HA_RESTART), makes
    # no failover. A lost leader would show as a second election.
    gregoreo.stop()
    gregoreo.start()
    before = (len(_acked_from(gregoreo, "p0")), len(_acked_from(gregoreo, "p1")))
    eventually(
        lambda: (
            len(_acked_from(gregoreo, "p0")) >= before[0] + 4
            and len(_acked_from(gregoreo, "p1")) >= before[1] + 4
        ),
        what="the pair writing after the restart",
    )

    # The follower's samples are dropped, and answered 204: it counts no failure.
    assert leader.metric(FAILED) == 0
    assert follower.metric(FAILED) == 0
    contents = gregoreo.read_back()
    for series in contents.samples:
        assert dict(series)["gregoreo_cluster"] == "it"
        assert "__replica__" not in dict(series)
    assert_events(contents, {"ConfigApplied": 1, "HaConfigApplied": 1, "HaLeaderChanged": 1})
    assert _changes(contents) == [(None, "p0")]
    # One stream, and it is the leader's: gregoreo's WAL equals p0's own TSDB,
    # across the restart.
    oracle = prometheus_raw_samples(leader, f'{{job="{JOB}"}}', "10m", CLUSTER)
    assert assert_wal_equals_prometheus(contents, oracle) >= 8
    _checks_of_the_log(gregoreo, contents)


@LOGS
def test_ha_failover_when_the_leader_container_stops(
    gregoreo_server, metrics_target, prometheus, log
):
    gregoreo = gregoreo_server(ha=HA, log=log)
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
    assert all(a < b for a, b in zip(times, times[1:], strict=False))
    gap = max(b - a for a, b in zip(times, times[1:], strict=False))
    # The follower's first sample past the timeout takes over, and its
    # samples are a scrape apart: no gap longer than the timeout plus one.
    assert gap <= TIMEOUT_MS + SCRAPE_MS, gap
    assert max(times) > last + TIMEOUT_MS, "the series does not go on after the takeover"
    assert_events(contents, {"ConfigApplied": 1, "HaConfigApplied": 1, "HaLeaderChanged": 2})
    _checks_of_the_log(gregoreo, contents)


@LOGS
def test_wal_holds_exactly_the_expected_events_and_the_audit_agrees(
    gregoreo_server, metrics_target, prometheus, log
):
    # The whole story once: an election, a check firing on the leader's
    # samples, a failover, and the check resolving on the new leader's. The
    # WAL holds exactly these facts, and the audit holds each at its LSN.
    hot = {"type": "threshold", "name": "hot", "matcher": {"__name__": GAUGE}, "threshold": 1}
    gregoreo = gregoreo_server(checks=(hot,), ha=HA, log=log)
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
    _checks_of_the_log(gregoreo, contents)


@LOGS
def test_ha_misconfigured_replica_without_cluster_is_rejected_loudly(
    gregoreo_server, metrics_target, prometheus, log
):
    # Only `__replica__`, no cluster label: refused (400, ADR 0034), so
    # Prometheus counts every sample failed and gregoreo stores none of them.
    gregoreo = gregoreo_server(ha=HA, log=log)
    config = prometheus_config(metrics_target, gregoreo, external_labels={"__replica__": "p0"})
    sender = prometheus(config)
    first = eventually(lambda: sender.metric(FAILED), what="failed samples")
    eventually(lambda: sender.metric(FAILED) > first, what="failed samples growing")
    assert {r.status for r in gregoreo.requests} == {400}

    contents = gregoreo.read_back()
    assert contents.samples == {}
    assert_events(contents, {"ConfigApplied": 1, "HaConfigApplied": 1})
    assert not gregoreo.acked_all()
    if gregoreo.medium is not None:  # nothing to roll: no sample was written
        assert_audit_agrees_with_the_wal(contents)
