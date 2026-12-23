"""Scraping clusters: one leader per cluster, decided from sample timestamps (docs/adr/0034).

One test per rule of the policy, then properties over arbitrary streams.
The store's part (decide before the registry, undo on a refusal, replay)
is in tests/test_scraping_store.py; here the policy runs on its own, the way the
store drives it: a scratchpad decides, then each accepted change is applied and
each accepted sample observed, as live and replay both do.
"""

import time
from typing import NoReturn

import pytest
from hypothesis import given
from hypothesis import strategies as st

from gregoreo.facts.domain import Labels, ScrapersConfigApplied, ScrapingLeaderChanged
from gregoreo.facts.domain.scraping import (
    MissingClusterLabel,
    MissingReplicaLabel,
    ScrapersConfig,
    ScrapingLeaders,
)

TIMEOUT = 30_000
CONFIG = ScrapersConfig(failover_timeout_ms=TIMEOUT)


def _sample(replica: str | None, cluster: str | None = "prod", **extra: str) -> dict[str, str]:
    labels = {"__name__": "cpu", "instance": "web-1", **extra}
    if cluster is not None:
        labels["gregoreo_cluster"] = cluster
    if replica is not None:
        labels["__replica__"] = replica
    return labels


def _accept(
    leaders: ScrapingLeaders, labels: dict[str, str], t: int
) -> tuple[dict[str, str] | None, ScrapingLeaderChanged | None]:
    """Decide one sample in a batch of its own; apply what is accepted, as the store does."""
    stripped, change = leaders.scratchpad().decide(labels, t)
    if change is not None:
        leaders.apply(change)
    if stripped is not None:
        leaders.observe(Labels.of(stripped), t)
    return stripped, change


# --- the rules, one test each ------------------------------------------------------


def test_elects_first_replica() -> None:
    leaders = ScrapingLeaders(CONFIG)
    stripped, change = _accept(leaders, _sample("a"), 1_000)
    assert change == ScrapingLeaderChanged("prod", None, "a", 1_000)
    assert stripped is not None
    assert leaders.table() == {"prod": ("a", 1_000)}


def test_accepts_leader_and_moves_last_seen() -> None:
    leaders = ScrapingLeaders(CONFIG)
    _accept(leaders, _sample("a"), 1_000)
    stripped, change = _accept(leaders, _sample("a"), 16_000)
    assert (stripped is not None, change) == (True, None)
    assert leaders.table() == {"prod": ("a", 16_000)}
    # An older sample of the leader (another series) is accepted, and
    # last_seen never goes back: it is the newest the leader sent.
    stripped, change = _accept(leaders, _sample("a", instance="web-2"), 5_000)
    assert (stripped is not None, change) == (True, None)
    assert leaders.table() == {"prod": ("a", 16_000)}


def test_drops_non_leader_within_timeout() -> None:
    leaders = ScrapingLeaders(CONFIG)
    _accept(leaders, _sample("a"), 1_000)
    assert _accept(leaders, _sample("b"), 3_000) == (None, None)
    assert leaders.table() == {"prod": ("a", 1_000)}  # a drop moves nothing


def test_takes_over_strictly_after_timeout() -> None:
    leaders = ScrapingLeaders(CONFIG)
    _accept(leaders, _sample("a"), 1_000)
    stripped, change = _accept(leaders, _sample("b"), 1_000 + TIMEOUT + 1)
    assert change == ScrapingLeaderChanged("prod", "a", "b", 1_000 + TIMEOUT + 1)
    assert stripped is not None
    assert leaders.table() == {"prod": ("b", 1_000 + TIMEOUT + 1)}
    # The old leader is now a non-leader like any other.
    assert _accept(leaders, _sample("a"), 1_000 + TIMEOUT + 2) == (None, None)


def test_does_not_take_over_at_exactly_timeout() -> None:
    leaders = ScrapingLeaders(CONFIG)
    _accept(leaders, _sample("a"), 1_000)
    assert _accept(leaders, _sample("b"), 1_000 + TIMEOUT) == (None, None)
    assert leaders.table() == {"prod": ("a", 1_000)}


def test_passes_samples_without_either_label() -> None:
    leaders = ScrapingLeaders(CONFIG)
    labels = _sample(None, cluster=None)
    assert _accept(leaders, labels, 1_000) == (labels, None)
    assert leaders.table() == {}


def test_rejects_replica_without_cluster() -> None:
    leaders = ScrapingLeaders(CONFIG)
    with pytest.raises(MissingClusterLabel, match=r"^replica label without a cluster label$"):
        leaders.scratchpad().decide(_sample("a", cluster=None), 1_000)
    assert leaders.table() == {}


def test_rejects_cluster_without_replica() -> None:
    leaders = ScrapingLeaders(CONFIG)
    with pytest.raises(MissingReplicaLabel, match=r"^cluster label without a replica label$"):
        leaders.scratchpad().decide(_sample(None), 1_000)
    assert leaders.table() == {}


def test_both_refusals_are_value_errors() -> None:
    # The store reports a ValueError per sample as a 400 reason, as it does
    # an out-of-order sample: one except clause, not one per scraper label error.
    assert issubclass(MissingClusterLabel, ValueError)
    assert issubclass(MissingReplicaLabel, ValueError)


def test_strips_only_the_replica_label() -> None:
    leaders = ScrapingLeaders(CONFIG)
    stripped, _ = _accept(leaders, _sample("a"), 1_000)
    assert stripped == {"__name__": "cpu", "instance": "web-1", "gregoreo_cluster": "prod"}


def test_undo_restores_leader_and_last_seen() -> None:
    leaders = ScrapingLeaders(CONFIG)
    _accept(leaders, _sample("a"), 1_000)
    scratchpad = leaders.scratchpad()

    # The leader's sample, taken back: the next decision sees the old last_seen.
    scratchpad.decide(_sample("a"), 20_000)
    scratchpad.undo()
    assert scratchpad.decide(_sample("b"), 1_000 + TIMEOUT + 1)[1] == ScrapingLeaderChanged(
        "prod", "a", "b", 1_000 + TIMEOUT + 1
    )
    # A takeover, taken back: "a" leads again within this batch.
    scratchpad.undo()
    assert scratchpad.decide(_sample("a"), 2_000) == (_strip(_sample("a")), None)

    # An election in a new cluster, taken back: the next replica is elected.
    scratchpad.decide(_sample("x", cluster="dev"), 5_000)
    scratchpad.undo()
    assert scratchpad.decide(_sample("y", cluster="dev"), 6_000)[1] == ScrapingLeaderChanged(
        "dev", None, "y", 6_000
    )
    # Undo never touches what is applied: the scratchpad is all on the side.
    assert leaders.table() == {"prod": ("a", 1_000)}


def test_undo_takes_back_only_the_last_decision() -> None:
    leaders = ScrapingLeaders(CONFIG)
    _accept(leaders, _sample("a"), 1_000)
    scratchpad = leaders.scratchpad()
    scratchpad.decide(_sample("a"), 9_000)
    scratchpad.decide(_sample("a", instance="web-2"), 20_000)
    scratchpad.undo()
    # last_seen is the scratchpad's 9_000 again, not 20_000 nor the applied 1_000.
    assert scratchpad.decide(_sample("b"), 9_000 + TIMEOUT) == (None, None)
    assert scratchpad.decide(_sample("b"), 9_000 + TIMEOUT + 1)[1] == ScrapingLeaderChanged(
        "prod", "a", "b", 9_000 + TIMEOUT + 1
    )


def test_undo_of_a_pass_or_a_drop_changes_nothing() -> None:
    leaders = ScrapingLeaders(CONFIG)
    _accept(leaders, _sample("a"), 1_000)
    scratchpad = leaders.scratchpad()
    scratchpad.decide(_sample("a"), 9_000)
    scratchpad.decide(_sample(None, cluster=None), 9_500)  # passes: nothing to take back
    scratchpad.undo()
    scratchpad.decide(_sample("b"), 10_000)  # dropped: nothing to take back
    scratchpad.undo()
    # The leader's 9_000 still counts in this batch: 9_000 + TIMEOUT is not passed.
    assert scratchpad.decide(_sample("b"), 9_000 + TIMEOUT) == (None, None)


def test_undo_twice_or_before_any_decision_is_a_bug() -> None:
    scratchpad = ScrapingLeaders(CONFIG).scratchpad()
    with pytest.raises(RuntimeError, match="nothing to undo"):
        scratchpad.undo()
    scratchpad.decide(_sample("a"), 1_000)
    scratchpad.undo()
    with pytest.raises(RuntimeError, match="nothing to undo"):
        scratchpad.undo()


def test_a_refused_decision_leaves_nothing_to_undo() -> None:
    scratchpad = ScrapingLeaders(CONFIG).scratchpad()
    scratchpad.decide(_sample("a"), 1_000)
    with pytest.raises(MissingReplicaLabel):
        scratchpad.decide(_sample(None), 2_000)
    with pytest.raises(RuntimeError, match="nothing to undo"):
        scratchpad.undo()


def test_a_scratchpad_sees_its_own_earlier_decisions() -> None:
    scratchpad = ScrapingLeaders(CONFIG).scratchpad()
    assert scratchpad.decide(_sample("a"), 1_000)[1] == ScrapingLeaderChanged(
        "prod", None, "a", 1_000
    )
    assert scratchpad.decide(_sample("b"), 2_000) == (None, None)
    assert scratchpad.decide(_sample("a"), 20_000)[1] is None
    assert scratchpad.decide(_sample("b"), 20_000 + TIMEOUT) == (None, None)


def test_a_scratchpad_reads_the_leaders_as_they_are_now() -> None:
    # Not as they were when the scratchpad was made: a copy would cost every cluster.
    leaders = ScrapingLeaders(CONFIG)
    scratchpad = leaders.scratchpad()
    _accept(leaders, _sample("a"), 1_000)
    assert scratchpad.decide(_sample("b"), 2_000) == (None, None)
    _accept(leaders, _sample("a"), 20_000)
    assert scratchpad.decide(_sample("b"), 2_000 + TIMEOUT) == (None, None)


def test_two_clusters_are_independent() -> None:
    leaders = ScrapingLeaders(CONFIG)
    _accept(leaders, _sample("a", cluster="eu"), 1_000)
    _accept(leaders, _sample("a", cluster="us"), 1_000)
    _accept(leaders, _sample("a", cluster="eu"), 100_000)  # eu's leader stays alive
    # us's leader went silent: b takes over there, and eu is untouched.
    _, change = _accept(leaders, _sample("b", cluster="us"), 100_000)
    assert change == ScrapingLeaderChanged("us", "a", "b", 100_000)
    assert _accept(leaders, _sample("b", cluster="eu"), 100_001) == (None, None)
    assert leaders.table() == {"eu": ("a", 100_000), "us": ("b", 100_000)}


def test_config_none_passes_everything() -> None:
    leaders = ScrapingLeaders(None)
    for labels in (_sample("a"), _sample("a", cluster=None), _sample(None), _sample(None, None)):
        assert leaders.scratchpad().decide(labels, 1_000) == (labels, None)
        leaders.observe(Labels.of(labels), 1_000)
    assert leaders.table() == {}


def test_other_label_names_are_used_when_configured() -> None:
    leaders = ScrapingLeaders(ScrapersConfig("cluster", "replica", 1))
    labels = {"__name__": "cpu", "cluster": "c", "replica": "r", "__replica__": "kept"}
    stripped, change = _accept(leaders, labels, 5)
    assert stripped == {"__name__": "cpu", "cluster": "c", "__replica__": "kept"}
    assert change == ScrapingLeaderChanged("c", None, "r", 5)
    assert _accept(leaders, {**labels, "replica": "s"}, 7)[1] == ScrapingLeaderChanged(
        "c", "r", "s", 7
    )


# --- applying, observing, restoring (what replay and snapshots use) -----------------------


def test_observe_moves_last_seen_only_for_a_cluster_with_a_leader() -> None:
    leaders = ScrapingLeaders(CONFIG)
    leaders.apply(ScrapingLeaderChanged("prod", None, "a", 1_000))
    leaders.observe(Labels.of(_strip(_sample("a"))), 5_000)
    leaders.observe(Labels.of(_strip(_sample("a"))), 4_000)  # older: last_seen stays
    leaders.observe(Labels.of({"__name__": "cpu"}), 9_000)  # no cluster label
    # A cluster with no leader: no accepted sample ever had it under the scrapers'
    # config, so there is no last_seen to move (a series kept from before it).
    leaders.observe(Labels.of(_strip(_sample("x", cluster="old"))), 9_000)
    assert leaders.table() == {"prod": ("a", 5_000)}


def test_a_leader_change_sets_last_seen_to_its_time() -> None:
    leaders = ScrapingLeaders(CONFIG)
    leaders.apply(ScrapingLeaderChanged("prod", None, "a", 1_000))
    leaders.observe(Labels.of(_strip(_sample("a"))), 9_000)
    leaders.apply(ScrapingLeaderChanged("prod", "a", "b", 50_000))
    assert leaders.table() == {"prod": ("b", 50_000)}


def _config(leaders: ScrapingLeaders) -> ScrapersConfig | None:
    """The leaders' config, read afresh after a fact changed it."""
    return leaders.config


def test_a_config_applied_changes_the_policy_and_keeps_the_leaders() -> None:
    leaders = ScrapingLeaders(None)
    leaders.apply(ScrapersConfigApplied(CONFIG, 0))
    assert leaders.config == CONFIG
    _accept(leaders, _sample("a"), 1_000)
    leaders.apply(ScrapersConfigApplied(None, 0))
    assert _config(leaders) is None
    assert leaders.table() == {"prod": ("a", 1_000)}
    assert leaders.scratchpad().decide(_sample("b"), 2_000) == (_sample("b"), None)


def test_restore_replaces_table_and_config() -> None:
    leaders = ScrapingLeaders(None)
    _accept(leaders, _sample("a"), 1_000)
    table = {"prod": ("b", 7_000)}
    leaders.restore(table, CONFIG)
    table["prod"] = ("x", 0)  # the caller's dict is not kept
    assert (leaders.table(), leaders.config) == ({"prod": ("b", 7_000)}, CONFIG)
    assert _accept(leaders, _sample("a"), 7_000 + TIMEOUT) == (None, None)


def test_table_is_a_copy() -> None:
    leaders = ScrapingLeaders(CONFIG)
    _accept(leaders, _sample("a"), 1_000)
    leaders.table()["prod"] = ("z", 0)
    assert leaders.table() == {"prod": ("a", 1_000)}


# --- the configuration and the event refuse what the policy can't mean -------------------


def test_scrapers_config_defaults_follow_adr_0035() -> None:
    assert ScrapersConfig() == ScrapersConfig("gregoreo_cluster", "__replica__", 30_000)


@pytest.mark.parametrize(
    ("kwargs", "match"),
    [
        ({"cluster_label": ""}, "^the cluster label and the replica label must not be empty$"),
        ({"replica_label": ""}, "^the cluster label and the replica label must not be empty$"),
        ({"cluster_label": "x", "replica_label": "x"}, "must differ"),
        (
            {"cluster_label": "__name__"},
            "^neither the cluster label nor the replica label can be '__name__'$",
        ),
        (
            {"replica_label": "__name__"},
            "^neither the cluster label nor the replica label can be '__name__'$",
        ),
        ({"failover_timeout_ms": 0}, "failover_timeout"),
        ({"failover_timeout_ms": 2**64}, "failover_timeout"),
    ],
)
def test_scrapers_config_refuses_what_has_no_meaning(
    kwargs: dict[str, int] | dict[str, str], match: str
) -> None:
    with pytest.raises(ValueError, match=match):
        ScrapersConfig(**kwargs)


def test_a_leader_change_changes_the_leader() -> None:
    with pytest.raises(ValueError, match="previous leader is the new one"):
        ScrapingLeaderChanged("prod", "a", "a", 1)


# --- properties ------------------------------------------------------------------

_CLUSTERS = st.sampled_from(["eu", "us"])
_REPLICAS = st.sampled_from(["a", "b", "c"])
# Small timeouts against timestamps in a small range, so takeovers, drops
# and exact-timeout ties all happen often.
_TIMEOUTS = st.integers(1, 20)
_STREAM = st.lists(st.tuples(_CLUSTERS, _REPLICAS, st.integers(0, 200)), max_size=60)


def _strip(labels: dict[str, str]) -> dict[str, str]:
    return {k: v for k, v in labels.items() if k != "__replica__"}


def _run(
    timeout: int, stream: list[tuple[str, str, int]], batch_size: int
) -> tuple[list[tuple[dict[str, str] | None, ScrapingLeaderChanged | None]], ScrapingLeaders]:
    """Decide the stream in batches of `batch_size`, applying each batch afterwards
    as the store does. Returns the decisions and the leaders."""
    leaders = ScrapingLeaders(ScrapersConfig(failover_timeout_ms=timeout))
    decisions: list[tuple[dict[str, str] | None, ScrapingLeaderChanged | None]] = []
    for start in range(0, len(stream), batch_size):
        scratchpad = leaders.scratchpad()
        decided = [
            (scratchpad.decide(_sample(r, cluster=c), t), t)
            for c, r, t in stream[start : start + batch_size]
        ]
        for (stripped, change), t in decided:
            if change is not None:
                leaders.apply(change)
            if stripped is not None:
                leaders.observe(Labels.of(stripped), t)
        decisions += [d for d, _ in decided]
    return decisions, leaders


@given(_TIMEOUTS, _STREAM)
def test_one_leader_per_cluster_and_only_its_samples_are_accepted(
    timeout: int, stream: list[tuple[str, str, int]]
) -> None:
    decisions, _ = _run(timeout, stream, 1)
    leader: dict[str, str] = {}
    for (cluster, replica, _), (stripped, change) in zip(stream, decisions, strict=True):
        if change is not None:
            # Each change replaces the one leader there was, with another.
            assert (change.cluster, change.previous) == (cluster, leader.get(cluster))
            assert change.leader == replica
            leader[cluster] = replica
        # Accepted means it came from the leader, at that moment.
        assert (stripped is not None) is (leader.get(cluster) == replica)


@given(_TIMEOUTS, _STREAM)
def test_a_takeover_happens_only_strictly_after_the_timeout(
    timeout: int, stream: list[tuple[str, str, int]]
) -> None:
    leaders = ScrapingLeaders(ScrapersConfig(failover_timeout_ms=timeout))
    for cluster, replica, t in stream:
        before = leaders.table().get(cluster)
        stripped, change = _accept(leaders, _sample(replica, cluster=cluster), t)
        if before is None:
            assert change == ScrapingLeaderChanged(cluster, None, replica, t)
            continue
        leader, last_seen = before
        if replica == leader:
            assert (stripped is not None, change) == (True, None)
        elif t > last_seen + timeout:
            assert change == ScrapingLeaderChanged(cluster, leader, replica, t)
        else:
            assert (stripped, change) == (None, None)


@given(_TIMEOUTS, _STREAM, st.integers(1, 8))
def test_decisions_depend_on_sample_timestamps_only(
    timeout: int, stream: list[tuple[str, str, int]], batch_size: int
) -> None:
    # The same input in the same order gives the same decisions: twice, in
    # batches of any size (a merged batch decides as its samples one by one),
    # and with every clock the process has made unreadable.
    with pytest.MonkeyPatch.context() as patch:
        for name in ("time", "time_ns", "monotonic", "monotonic_ns", "perf_counter"):
            patch.setattr(time, name, _no_clock)
        first, leaders = _run(timeout, stream, 1)
        again, again_leaders = _run(timeout, stream, 1)
        merged, merged_leaders = _run(timeout, stream, batch_size)
    assert first == again == merged
    assert leaders.table() == again_leaders.table() == merged_leaders.table()


def _no_clock(*_args: object) -> NoReturn:
    raise AssertionError("the scrapers' config read a clock")


@given(_TIMEOUTS, _STREAM)
def test_replaying_the_accepted_stream_gives_the_same_leaders(
    timeout: int, stream: list[tuple[str, str, int]]
) -> None:
    # Replay sees only what was written: the changes, and the accepted
    # samples without their replica label. It must arrive at the same table.
    decisions, live = _run(timeout, stream, 1)
    replayed = ScrapingLeaders(ScrapersConfig(failover_timeout_ms=timeout))
    for (_, _, t), (stripped, change) in zip(stream, decisions, strict=True):
        if change is not None:
            replayed.apply(change)
        if stripped is not None:
            replayed.observe(Labels.of(stripped), t)
    assert replayed.table() == live.table()


@given(
    timeout=_TIMEOUTS,
    stream=_STREAM,
    cluster=_CLUSTERS,
    replica=_REPLICAS,
    t=st.integers(0, 200),
    keep_cluster=st.booleans(),
)
def test_a_lone_label_is_always_rejected(
    timeout: int,
    stream: list[tuple[str, str, int]],
    cluster: str,
    replica: str,
    t: int,
    *,
    keep_cluster: bool,
) -> None:
    _, leaders = _run(timeout, stream, 1)
    before = leaders.table()
    labels = _sample(None, cluster=cluster) if keep_cluster else _sample(replica, cluster=None)
    error = MissingReplicaLabel if keep_cluster else MissingClusterLabel
    scratchpad = leaders.scratchpad()
    with pytest.raises(error):
        scratchpad.decide(labels, t)
    assert leaders.table() == before


_MANY_CLUSTERS = st.sampled_from(["eu", "us", "ap"])
_MIXED = st.lists(st.tuples(_MANY_CLUSTERS, _REPLICAS, st.integers(0, 200)), max_size=60)


@given(_TIMEOUTS, _MIXED, st.integers(1, 8))
def test_each_cluster_decides_as_if_it_were_alone(
    timeout: int, stream: list[tuple[str, str, int]], batch_size: int
) -> None:
    # Mixed in one stream, merged into batches of any size, each cluster's
    # decisions are exactly those of its own substream decided alone.
    mixed, _ = _run(timeout, stream, batch_size)
    for cluster in {c for c, _, _ in stream}:
        indexes = [i for i, (c, _, _) in enumerate(stream) if c == cluster]
        alone, _ = _run(timeout, [stream[i] for i in indexes], 1)
        assert [mixed[i] for i in indexes] == alone


@given(
    _TIMEOUTS,
    st.lists(st.tuples(_CLUSTERS, _REPLICAS, st.integers(0, 200), st.booleans()), max_size=60),
    st.integers(1, 8),
)
def test_decide_then_undo_is_never_deciding(
    timeout: int, stream: list[tuple[str, str, int, bool]], batch_size: int
) -> None:
    # The path of a sample the registry refuses, or finds a duplicate (it
    # writes nothing, so replay never sees it): decide, then undo, and drop
    # the change it returned. That must equal never having decided it, for
    # every later decision and for the leaders after the batch is applied.
    def run(
        *,
        undo: bool,
    ) -> tuple[
        list[tuple[dict[str, str] | None, ScrapingLeaderChanged | None]], dict[str, tuple[str, int]]
    ]:
        # The same batches either way: a refused sample is decided and
        # undone, or skipped as if it had never been there.
        leaders = ScrapingLeaders(ScrapersConfig(failover_timeout_ms=timeout))
        decisions: list[tuple[dict[str, str] | None, ScrapingLeaderChanged | None]] = []
        for start in range(0, len(stream), batch_size):
            scratchpad = leaders.scratchpad()
            kept: list[tuple[tuple[dict[str, str] | None, ScrapingLeaderChanged | None], int]] = []
            for c, r, t, refused in stream[start : start + batch_size]:
                if refused:
                    if undo:
                        scratchpad.decide(_sample(r, cluster=c), t)
                        scratchpad.undo()
                    continue
                kept.append((scratchpad.decide(_sample(r, cluster=c), t), t))
            for (stripped, change), t in kept:
                if change is not None:
                    leaders.apply(change)
                if stripped is not None:
                    leaders.observe(Labels.of(stripped), t)
            decisions += [d for d, _ in kept]
        return decisions, leaders.table()

    with_undo, never = run(undo=True), run(undo=False)
    assert with_undo == never
