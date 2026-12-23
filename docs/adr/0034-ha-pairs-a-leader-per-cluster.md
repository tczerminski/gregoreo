# 34. HA pairs: a leader per cluster, recorded in the log; label names

- Status: Accepted; amended 2026-12-12 by [0042](0042-local-recovery.md)
  (the seed is the hot tail's snapshot; the check of every snapshot moves
  to `verify`); amended 2026-12-13 for [0043](0043-one-check-type.md) (the
  debounce example now counts samples, as a count debounce does); amended
  2026-12-20 (the gap is longer than `failover_timeout`); amended 2026-12-23
  by [0073](0073-scraping-clusters-not-ha-pairs.md) (the words: a scraping
  cluster, not an HA pair; the key is `scrapers`)
- Date: 2026-12-11
- Refines: [0026](0026-config-from-the-repo-identity-and-config-applied.md)
  (a second configuration recorded in the log),
  [0027](0027-snapshot-at-the-start-of-each-segment.md) (the snapshot carries
  the leaders), [0031](0031-audit-log.md) (a leader change is audited)

## Context

The scrapers that write to gregoreo run in HA pairs: two Prometheus or vmagent
instances with the same configuration scrape the same targets, and both send
every sample. A TSDB on its own can live with that and deduplicate at query
time. gregoreo cannot, because its checks decide in the write path.

Take replicas scraping 3 s apart every 15 s. Their samples interleave as A@0,
B@3, A@15, B@18, and every one is strictly later than the last, so all are
accepted. A check with `debounce: 3` would then fire after about 18 s instead
of 45 s, on values from two different sources.
(2026-12-13: counted as ADR [0043](0043-one-check-type.md) counts, with the
sample that opens the wait as the first, that is 15 s (A@0, B@3, A@15)
instead of 30 s; the point stands.)

## Terms

- **Cluster:** a group of interchangeable scrapers. It names *the source of a
  stream*, not a machine.
  - It is the value of the cluster label, **the same on every member**.
  - gregoreo **keeps** it on the series, so it is part of the series'
    identity.
- **Replica:** one member of a cluster, i.e. one scraper process.
  - It is the value of the replica label, **different on every member**.
  - gregoreo **removes** it before the series is identified, so both
    replicas' copies of a target are one series.
- **Leader:** the one replica of a cluster whose samples are accepted now.
  - It is not a label. It is state, decided from the data, and recorded in
    the log.

None of these is a Kubernetes cluster, a replica or shard of gregoreo itself
(ADR 0020), or VictoriaMetrics' `-replicationFactor`.

## Options

1. **A leader per cluster, as in Mimir's HA tracker (chosen).**
   - Accept only the leader's samples and remove the replica label. Hand
     over to another replica when the leader is silent for longer than
     `failover_timeout`.
   - Checks see one coherent stream, and debounce counts real scrapes.
   - The cost is a gap in data of up to `failover_timeout` when the leader
     dies (longer: amended 2026-12-20, below).
2. **A time window per series**, as in VictoriaMetrics'
   `-dedup.minScrapeInterval`.
   - No gap.
   - A series still jumps between replicas, so checks still see two
     sources.
   - The window has to match every job's scrape interval.
3. **Nothing at ingest.** Every check would have to know about replicas.

How a cluster label without a replica label is treated, while HA is on:

- **(a) Rejected (chosen).** Every accepted sample that carries the cluster
  label then came through the HA filter. That is what replay needs:
  `last_seen` is in no event (only in the snapshot's leader table), and
  replay moves it by the accepted samples whose series carry the cluster
  label, so they must be exactly the samples the live path counted. It is
  also why the cluster label stays on the series and only the replica
  label is removed.
- **(b) Let through, with HA series marked in the log.** This is a flag in
  the series definition: a change to the catalog format, more decoders and
  more refusals.
- **(c) Let through and counted as a sign of life.** A sender outside the pair
  would keep a dead leader from ever being replaced.

## Decision

**A leader per cluster.**

- A cluster with no leader elects the first replica that sends.
- A non-leader replica R takes over when its sample's timestamp t satisfies
  `t > last_seen + failover_timeout`. `last_seen` is the newest timestamp the
  leader sent for that cluster.
- Time comes from sample timestamps, not the wall clock (as in ADR 0005).
  This makes every decision a function of the log.
- Samples from non-leaders are dropped and answered as accepted, so a sender
  doesn't retry them.
- Only samples the registry accepts count. A rejected sample elects no
  leader and moves nothing.

**The log holds every fact that decides what gets written.**

- `HaLeaderChanged(cluster, previous, leader, at)` is an event in the same
  WAL record as the samples it lets in, so they are durable together or not
  at all.
- The HA configuration (label names, `failover_timeout`, on or off) is a
  fact in the log, as `ConfigApplied` is (ADR 0026). Replay uses the
  configuration that was in force then, not the one in today's `tenant.json`.
- The leader table and the HA configuration go into the snapshot at each
  segment start, so they survive retention.
- Recovery checks every leader change against the leader it replaces.
- A leader change is an audit entry. It answers "why did this alert resolve
  at 03:12": replica `a` went silent and `b` took over 30 s later. The entry
  carries the sample that caused the change (decided 2026-12-11): its
  series' labels as stored (`gregoreo_cluster` kept, the replica label
  removed, ADR 0035) and its value, bit for bit, NaN included. That
  sample is the proof behind "why did this alert come from `b`'s data": a
  sample of `b` past `a`'s `last_seen + failover_timeout`. A change is a
  decision, and ADR 0031 gives every decision its cause.
  - **No WAL change.** The change is already written in the record of
    the sample that caused it, just before it. The live store hands the
    sample to the audit; recovery's catch-up takes it from that record,
    the next `SampleAppended` (after its `SeriesDefined`, if the sample
    defined its series), with the labels from the registry. Copying the
    labels and value into `HaLeaderChanged` was rejected: it would
    duplicate bytes the same record holds and change the WAL format only
    for the audit.
  - Recovery refuses a log whose record doesn't follow a change with its
    sample (`TenantLog`, which sees records whole): the catch-up would
    have no cause, or take the next record's sample as one.
  - Audit kind 7 (`HA_LEADER_CHANGED`) changed in place: the change's WAL
    payload, then the labels and the value. An older body without them is
    refused as damage, never misread; nothing was deployed with it.

**Samples with only one of the two labels are rejected (400)** while HA is on:

- a replica label without a cluster label, because it would keep two series;
- a cluster label without a replica label, choice (a) above.

**Label names.**

| Label | Default | Kept or removed | Why this name |
|---|---|---|---|
| cluster | `gregoreo_cluster` | **kept**: part of the series' identity, seen in selectors, `by (...)` and dashboards | It is a label *of the data* that users see and query, so it gets a normal name in gregoreo's own namespace. It must not be `cluster`: Kubernetes service discovery often gives targets a `cluster` label, and in Prometheus a target's label wins over an external label, so HA would silently pick up the wrong value. It must not be `__cluster__`, because Prometheus' data model reserves names starting with `__` for internal use. Tools from the Prometheus ecosystem may hide or drop such a label, and relabeling removes `__` labels from targets. That would put the Grafana compatibility goal at the mercy of each tool. |
| replica | `__replica__` | **removed** before the series is identified, so it never reaches stored data or queries | It is a label *of the protocol*: it lives only between the sender and gregoreo, which is exactly what `__` means. It is the same name as in Mimir's HA tracker, so a Prometheus that writes to both during a migration needs one setting. |

Both names can be changed in `tenant.json` (`ha.cluster_label`,
`ha.replica_label`).

Both defaults follow the project-wide label rule, decided with this ADR
([ADR 0035](0035-label-names-gregoreo-prefix-and-dunder.md)): a label of
ours that stays in the data is prefixed `gregoreo_`, and a label that is
never stored is `__x__`.

## Decided while building the domain part

- **A new HA configuration keeps the leader table.** Options were clearing it
  (every restart with another timeout would re-elect every cluster: a change
  event per cluster for nothing) or keeping it (chosen). A leader that no
  longer sends is replaced by the timeout rule anyway, within
  `failover_timeout` of the next sample (longer: amended 2026-12-20,
  below). HA turned off and on again starts from leaders whose `last_seen`
  stopped while it was off. Two costs, accepted:
  - If the replica label is renamed and its values change with it, a quick
    restart finds no current leader among the senders: every sample is
    dropped until `t > last_seen + failover_timeout`, a gap of up to
    `failover_timeout` (longer: amended 2026-12-20, below).
  - Rows for cluster values that are no longer sent are never pruned,
    including those kept while HA is off, so they stay in every snapshot.
    No pruning is planned: a row is two short strings and a number.
- **What an HA configuration may be** (`HaConfig`, checked by the loader and
  by every decoder): both names non-empty, different from each other, and
  neither `__name__`; `failover_timeout` positive and below 2^64 ms.
- **`"ha"` in `tenant.json` is an object or absent.** `null` is refused, so
  "off" has one spelling; `{}` means on, with every default.
- **The snapshot format is version 2**, with the HA section last. A version-1
  snapshot is refused by its number (no legacy formats).

## Decided while building the store part

- **The store seeds the leaders from the oldest retained snapshot and
  replays every event after it**, never restoring them from the newest
  snapshot as it does checks. Options were the newest (faster, but
  `last_seen` would still need the samples before it, and nothing would
  check that the log's changes lead to it) or the oldest (chosen): one path, `apply` and `observe`, live and on replay. The cost is
  an `observe` per replayed sample. The `EventLog` port gained
  `first_snapshot()`, valid once `recover()` was called; a log without
  snapshots (the single-file WAL, removed by ADR 0039; the benchmark's) gives None and replays
  from HA off.
- **The recovery checks live in `TenantLog`**, as the series checks
  (`_Lineage`) do: it knows the events come from a medium and reports
  `WalCorrupted` before the store acts on any. It replays the leaders a
  second time for that, from the same oldest snapshot. A change to the
  leader the cluster already has is reported as that, before the more
  general "previous is not the leader". Every later segment's snapshot is
  now decoded at every start, to compare its HA section with the replay;
  before, only the newest one was. Not to find damaged bytes: the hash
  chain and the record CRCs find those already. It finds a writer bug: a
  well-formed snapshot whose leaders disagree with its own log. Once
  retention deletes the segments before it, that snapshot is the first,
  the seed of the leaders, and nothing is left to contradict it, so it is
  caught while its log still exists.
- **Non-leader samples are a field of their own in the batch result**
  (`BatchResult.not_leader`): accepted in the answer (204), with no LSN,
  neither rejected nor duplicates.
- **A duplicate undoes its HA decision, like a refused sample.** Replay
  never sees a duplicate, so an election or a `last_seen` moved by one
  would exist live and not after a restart.
- **HA facts go to the projections that are not Observers**, as a
  `Delivered` does: checks are unaware of HA, and handing every check
  every leader change would drain them all for nothing.
- **At open, the `HaConfigApplied` is written before the `ConfigApplied`.**
  They are independent, and neither decides anything at its LSN, so either
  order would do; it is one fixed order.
- **The text endpoint gets the HA filter too**: it goes through the same
  writer and `append_batch`, so it was free.

## Consequences

- Checks never learn about HA. They see one series per target, as if there
  were one scraper.
- When a leader dies, its cluster has a gap of up to `failover_timeout`
  (longer: amended 2026-12-20, below). This is the price of a single
  coherent stream. The audit shows the gap and its cause.
- Senders must set both labels as `external_labels`, with the same cluster
  value and a different replica value on each member. A misconfiguration is a
  loud 400, not a silent merge.
- Clock skew between replicas shifts the moment of a failover by the size of
  the skew, because time comes from the samples.
- New recovery checks, each with a refusal test that leaves the medium
  unchanged:
  - a leader change whose `previous` is not the leader at that point;
  - a snapshot whose leader table or HA configuration disagrees with the
    replayed log.

## Amendment (2026-12-12): local recovery

ADR [0042](0042-local-recovery.md). A start now reads only the hot tail
(the newest closed segment H and the active one), so two decisions above
change:

- **The seed is H's snapshot**, not the oldest retained one's.
  `first_snapshot()` is the first *replayed* segment's snapshot: H's in a
  local start, the oldest retained one's in a full read. The store seeds
  the leaders from it and replays every change and sample after it, as
  before. The seed is **trusted**, as every other snapshot field is (ADR
  0042, "What a local start trusts"): nothing a local start reads can
  contradict it, because the changes that led to it are in segments it
  doesn't read. The option rejected was reading every older snapshot's HA
  section at start to hold the seed to them: the TTL-sized read local
  recovery removes.
- **The check of every snapshot against the replay moves to `gregoreo
  verify`.** A local start decodes A's and H's snapshots and holds the
  hot tail's leader changes to the seed, as before; the snapshots older
  than H are not read. The full read (`TenantLog(full_read=True)`, which
  `verify` runs read-only) still decodes every retained snapshot and
  compares its HA section, and now its manifest, with the replay. So the
  writer bug this check finds (a well-formed snapshot whose leaders
  disagree with its own log) is found by `verify` while its log still
  exists, not by the next start.

The recovery checks under "Consequences" keep their refusal tests, now run
on the full read; the local start's own refusals have theirs
(`tests/test_local_recovery.py`).

## Amendment (2026-12-13): a count debounce, as ADR 0043 counts it

ADR [0043](0043-one-check-type.md) made a check's debounce either a count
of samples or a duration, with the sample that opens the wait counted as
the first. The Context's example assumed the count started after the
first sample: counted as now, `debounce: 3` over one replica every 15 s
fires 30 s after the first sample, and over both replicas interleaved
(A@0, B@3, A@15) after 15 s. A count is a duration that depends on how
many samples arrive, which is why a leader per cluster matters to checks:
with one stream per cluster, a count counts real scrapes (docs/gotchas.md).

## Amended 2026-12-20: the gap is longer than `failover_timeout`

Option 1, "Decided while building the store part" and "Consequences" put
the gap a dead leader leaves at "up to `failover_timeout`". It is longer.
Another replica takes over with its first sample strictly after
`last_seen + failover_timeout` (`t > last_seen + timeout`; at exactly the
timeout the leader is late, not gone), and that sample comes on the
replica's own scrape schedule. So the gap between the last sample kept
and the next is longer than `failover_timeout`, by up to one scrape
interval of the replica that takes over. With the default timeout of
30 s and a scrape every 15 s, a leader whose last sample is at 0 s is
replaced by a replica scraping at 7 s, 22 s, 37 s at 37 s: a gap of 37 s.
The same holds after a renamed replica label, where no sender is the
leader. Nothing in the decision changes; only the size of its cost.

## Amended 2026-12-23: the words

ADR [0073](0073-scraping-clusters-not-ha-pairs.md). The text above stays as
it was written; its words are now:

| Here | Now |
|---|---|
| HA pair, HA cluster, "cluster" | scraping cluster |
| replica | scraper replica |
| leader | scraping leader |
| HA configuration, `HaConfig`, `HaConfigApplied` | scrapers' config, `ScrapersConfig`, `ScrapersConfigApplied` |
| `HaLeaderChanged` | `ScrapingLeaderChanged` |
| HA on, HA off | a scrapers' config, no scrapers' config |
| `"ha"` in `tenant.json`, `ha.cluster_label`, `ha.replica_label` | `"scrapers"`, `scrapers.cluster_label`, `scrapers.replica_label` |

The decision, the labels `gregoreo_cluster` and `__replica__`, and every
stored byte are the same.
