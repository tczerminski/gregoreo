"""Scraping clusters: one leader per cluster, decided from sample timestamps (docs/adr/0034).

Terms (docs/glossary.md), "cluster", "replica" and "leader" for short:
- scraping cluster: a group of interchangeable scrapers, the value of the cluster
  label, the same on every member; kept on the series;
- scraper replica: one member, the value of the replica label, different on every
  member; removed before the series is identified;
- scraping leader: the one replica of a cluster whose samples are accepted now.
  State, not a label, and every change of it is a ScrapingLeaderChanged.

Pure domain: no I/O and no clock. Time is the sample's timestamp (ADR
0034, as ADR 0005 for checks), so every decision is a function of the log
and replay decides exactly what live did. Options were the wall clock (a
restart, a slow disk or a replayed log would elect differently than live
did, and recovery could not check a change against its log) or this. The
cost: clock skew between replicas moves a failover by the skew.

Driven like the registry: `ScrapingLeaders.scratchpad()` decides a batch's samples
without changing anything (`ScrapingScratchpad.decide`, `undo` when the registry then
refuses the sample), and only after the batch is durable does the store
`apply` the changes and `observe` the accepted samples, live and on replay
alike.
"""

from collections.abc import Mapping
from dataclasses import dataclass

from gregoreo.facts.domain.events import ScrapersConfigApplied, ScrapingLeaderChanged
from gregoreo.facts.domain.labels import Labels


@dataclass(frozen=True, slots=True)
class ScrapersConfig:
    """The scrapers' config: which labels name the cluster and the replica, and how long
    a leader may be silent before another replica takes over.

    Defaults follow ADR 0035's rule for labels gregoreo defines: the cluster
    label stays in the data, so it is ours and prefixed (`gregoreo_cluster`;
    not `cluster`, which Kubernetes discovery puts on targets and which
    would win over the sender's external label, nor `__cluster__`, which
    Prometheus reserves and tools drop); the replica label is never stored,
    so it is `__x__` (`__replica__`, also Mimir's HA tracker's name, so a
    sender writing to both needs one setting). 30 s is Mimir's default
    failover timeout: two missed scrapes at the usual 15 s.
    """

    cluster_label: str = "gregoreo_cluster"
    replica_label: str = "__replica__"
    failover_timeout_ms: int = 30_000

    def __post_init__(self) -> None:
        # Checked here, not in the config loader alone: a decoder reading a
        # config the loader would refuse is reading bytes we didn't write.
        if not self.cluster_label or not self.replica_label:
            raise ValueError("the cluster label and the replica label must not be empty")
        if self.cluster_label == self.replica_label:
            # One label can't be both kept (cluster) and removed (replica).
            raise ValueError("the cluster label and the replica label must differ")
        if "__name__" in (self.cluster_label, self.replica_label):
            # Removing it would leave series without a metric name, and
            # keying clusters by it would make every metric a cluster.
            raise ValueError("neither the cluster label nor the replica label can be '__name__'")
        # Positive: 0 would hand over at every sample of another replica.
        # Below 2**64: stored as a u64, like the timestamps it is added to.
        if not 0 < self.failover_timeout_ms < 2**64:
            raise ValueError("failover_timeout must be a positive number of ms below 2**64")


class MissingClusterLabel(ValueError):
    """A replica label without a cluster label: passed, it would keep two series,
    one per replica, the very thing a leader per cluster prevents."""

    def __init__(self) -> None:
        super().__init__("replica label without a cluster label")


class MissingReplicaLabel(ValueError):
    """A cluster label without a replica label: option (a) of ADR 0034, rejected
    so that every accepted sample carrying the cluster label came from the
    leader, and replay rebuilds `last_seen` from exactly those samples."""

    def __init__(self) -> None:
        super().__init__("cluster label without a replica label")


class ScrapingLeaders:
    """Each cluster's leader and `last_seen`, the newest timestamp it was accepted at.

    Changes only through `apply` and `observe`, with what the log holds:
    live after a batch is durable, and on replay, the same calls in the same
    order. `last_seen` is in no record: it is rebuilt from the accepted
    samples that carry the cluster label, which is why that label is kept.
    """

    def __init__(self, config: ScrapersConfig | None) -> None:
        self._config = config
        self._table: dict[str, tuple[str, int]] = {}

    @property
    def config(self) -> ScrapersConfig | None:
        return self._config

    def scratchpad(self) -> ScrapingScratchpad:
        """Decide the samples of one batch before any of them is applied."""
        return ScrapingScratchpad(self, self._table)

    def apply(self, event: ScrapingLeaderChanged | ScrapersConfigApplied) -> None:
        """Take a durable fact: a leader change, or another scrapers' config.

        A change sets `last_seen` to its own time: the new leader's sample at
        `at` is the newest the cluster has seen from it.

        Another config keeps the leaders. Options were clearing them (every
        restart with a new timeout would re-elect every cluster, a change
        event per cluster for nothing, and a leader could change to a
        replica that was not even sending) or keeping them (this): a leader
        no longer sending is replaced by the timeout rule anyway, by the
        first sample of another replica strictly after `last_seen +
        failover_timeout`, and a scrapers' config taken away and put back
        starts from leaders whose `last_seen` stopped moving in between.

        Two costs, accepted:
        - the replica label renamed, its values changing with it, and the
          store restarted quickly: no replica is the leader any more, so the
          cluster's samples are dropped until `t > last_seen + timeout`, a
          gap longer than `failover_timeout` by up to one scrape interval
          (the first sample to take over is the first strictly after it);
        - a row for a cluster value no longer sent is never pruned (also
          those kept while there is no scrapers' config), so it stays in every snapshot. A row
          is two short strings and a number per cluster ever seen.
        """
        match event:
            case ScrapingLeaderChanged(cluster, _, leader, at):
                self._table[cluster] = (leader, at)
            case ScrapersConfigApplied(config):  # pragma: no branch (the two events are every case)
                self._config = config

    def observe(self, labels: Labels, timestamp: int) -> None:
        """An accepted sample of a series with these (stored) labels: its cluster's
        `last_seen` moves to `timestamp` if that is newer.

        Every accepted sample carrying the cluster label came from that
        cluster's leader (a sample with only that label is rejected, ADR 0034
        option (a)), so the stored series need not say which replica sent it.
        A cluster with no leader is left alone: no sample of it was accepted
        under a scrapers' config, as for a series kept from before there was one.
        """
        if self._config is None:
            return
        cluster = dict(labels.pairs).get(self._config.cluster_label)
        if cluster is None or cluster not in self._table:
            return
        leader, last_seen = self._table[cluster]
        self._table[cluster] = (leader, max(last_seen, timestamp))

    def table(self) -> dict[str, tuple[str, int]]:
        """Cluster to (leader, last_seen): what a snapshot keeps. A copy."""
        return dict(self._table)

    def restore(self, table: Mapping[str, tuple[str, int]], config: ScrapersConfig | None) -> None:
        """Take back a snapshot's leaders and scrapers' config, replacing what was held."""
        self._table = dict(table)
        self._config = config


class ScrapingScratchpad:
    """Decides a batch's samples without changing the leaders.

    A batch is written as a whole before anything is applied, so a decision
    must already see the earlier decisions of its batch: a leader elected by
    its first sample, a `last_seen` moved by its second. They are kept here,
    on the side, as RecordScratchpad keeps definitions (ingest/domain/registry.py).

    A scratchpad is not held across `ScrapingLeaders.restore`: it overlays tentative
    decisions on the table it was made over, which a restore rebinds. The
    store restores only at start, before any batch.
    """

    def __init__(self, leaders: ScrapingLeaders, table: Mapping[str, tuple[str, int]]) -> None:
        self._leaders = leaders
        # The leaders' own table, read-only here: `ScrapingLeaders.table()` copies it,
        # which would cost every cluster per batch.
        self._leaders_table = table
        self._table: dict[str, tuple[str, int]] = {}  # clusters this batch moved
        # What `undo` puts back: (cluster, its entry before, or None for
        # none), or () for a decision that changed nothing, or None for no
        # decision.
        self._undo: tuple[str, tuple[str, int] | None] | tuple[()] | None = None

    def decide(
        self, labels: Mapping[str, str], timestamp: int
    ) -> tuple[dict[str, str] | None, ScrapingLeaderChanged | None]:
        """(labels to store, the leader change it makes) for a sample to accept,
        (None, None) for a non-leader's sample to drop.

        MissingClusterLabel or MissingReplicaLabel for a sample with only one
        of the two labels. With no scrapers' config, or neither label, the sample passes
        as it is.
        """
        self._undo = None
        config = self._leaders.config
        if config is None:
            self._undo = ()
            return self.series_labels(labels), None
        cluster = labels.get(config.cluster_label)
        replica = labels.get(config.replica_label)
        if cluster is None and replica is None:
            self._undo = ()
            return self.series_labels(labels), None
        if cluster is None:
            raise MissingClusterLabel()
        if replica is None:
            raise MissingReplicaLabel()

        # The cluster's (leader, last_seen) as this batch sees it. Inline, not
        # a closure: this runs once per sample.
        current = self._table.get(cluster)
        if current is None:
            current = self._leaders_table.get(cluster)
        if current is None:
            change: ScrapingLeaderChanged | None = ScrapingLeaderChanged(
                cluster, None, replica, timestamp
            )
            entry = (replica, timestamp)
        else:
            leader, last_seen = current
            if replica == leader:
                change, entry = None, (leader, max(last_seen, timestamp))
            elif timestamp > last_seen + config.failover_timeout_ms:
                # Strictly after: at exactly the timeout the leader is late,
                # not yet gone (Mimir's rule too).
                change = ScrapingLeaderChanged(cluster, leader, replica, timestamp)
                entry = (replica, timestamp)
            else:
                # A non-leader's sample: dropped, no event, and the caller
                # answers it as accepted, so the sender doesn't retry it.
                self._undo = ()
                return None, None

        self._undo = (cluster, self._table.get(cluster))
        self._table[cluster] = entry
        return self.series_labels(labels), change

    def series_labels(self, labels: Mapping[str, str]) -> dict[str, str]:
        """The labels of the series a sample names: as sent, less the replica label.

        The one place that label is removed. Also for a non-leader's sample, which
        `decide` drops: it names its leader's series all the same.
        """
        config = self._leaders.config
        if config is None:
            return dict(labels)
        # Only the replica label goes: the cluster label stays, it is part of
        # the series' identity and what replay rebuilds `last_seen` from.
        return {k: v for k, v in labels.items() if k != config.replica_label}

    def undo(self) -> None:
        """Take back the last `decide`: the registry refused its sample, and a
        refused sample elects no leader and moves no `last_seen` (ADR 0034).

        The caller must also discard the ScrapingLeaderChanged that the undone
        `decide` returned: it is not written, not applied, and decided
        nothing. Undoing a sample that passed or was dropped changes nothing.

        RuntimeError with no decision to take back, as RecordScratchpad.undo.
        """
        match self._undo:
            case (cluster, previous):
                if previous is None:
                    del self._table[cluster]
                else:
                    self._table[cluster] = previous
            case None:
                raise RuntimeError("nothing to undo")
            case ():  # pragma: no branch (None, a pair and the empty pair are every undo)
                pass  # the decision changed nothing
        self._undo = None
