# 20. Scale out by sharding, Kubernetes-native, with an operator and CRDs

- Status: Accepted (direction; not implemented yet); amended 2026-12-17:
  many small shards as StatefulSets, aggregating shards for global checks,
  explain across shards, and the cluster view
- Date: 2026-12-10

## Context

gregoreo doesn't scale yet: one process, one file and, in Python, one
core. (The one file is gone, ADR 0039: a tenant is a data directory of
segments, catalog and audit, still one process.) VictoriaMetrics and vmalert scale well. They have a cluster version
that splits ingestion, storage and queries, and several vmalerts can share
the rules. An all-in-one box has to scale too, or it stays a toy.

The original design already pointed at sharding:
- every series gets a mandatory entity key label;
- a series' placement never changes;
- the check planner splits checks into local and global parts.

## Decision

- **Scale out by sharding series.** Each shard is a full gregoreo: its own
  WAL file, its own checks for its series, its own delivery. The one-file
  rule (ADR 0009, ADR 0018) then holds per shard.
- **Kubernetes-native.** gregoreo is deployed and run on Kubernetes, by an
  operator, probably written in Go, where the operator ecosystem is.
- **Configuration as CRDs.** Shards, checks, routing, on-call schedules and
  escalation policies are custom resources. Kubernetes then provides much of
  what would otherwise need writing:
  - schema validation and admission webhooks;
  - GitOps (checks as config, versioned and reviewed);
  - RBAC for who may change a check or a schedule;
  - rollout, restarts, and a volume per shard.

## Options

- **Scale up only** (bigger machine, more cores after a rewrite). Simple,
  but it has a ceiling, and the box would remain one failure domain.
- **Our own cluster membership and config store** (Raft, gossip). Everything
  Kubernetes already does, written again.
- **Kubernetes operator and CRDs (chosen).** It ties gregoreo to Kubernetes,
  which is where it would run anyway. Running outside Kubernetes would need
  a separate, simpler mode.

## Consequences

- **What the operator does not solve:** checks over more than one shard
  (global aggregates) still need the check planner's local/global split, and
  something to combine the partial results.
- **Routing writes to the right shard** is a separate component, or a duty
  of the ingestion endpoint. To be decided.
- **Adding shards** with immutable series placement means new series go to
  new shards. Old ones stay where they are until retention moves them out
  (ADR 0019).
- **Operator language vs gregoreo's language.** The operator in Go doesn't
  depend on what gregoreo itself is eventually rewritten in (Python is for
  prototyping).

## Amendment (2026-12-17): many small shards, aggregating shards, explain and the cluster view across shards

Nothing here is built. gregoreo runs as one shard today, and none of
the pieces below (the StatefulSet, the `gregoreo` output adapter, the
aggregating shard, the pointers between shards, the cluster view)
exists yet. The decisions fix the direction, so that what is built
before them (the `deliver` process, the ingest port, the watermark)
does not close it off. Also not built, and not yet defined anywhere:

- **A reference to another shard's check.** A global check over
  reported facts names a check on another shard: its shard id, plus the
  check's name and version. The check language (ADR 0057) defines
  references to checks of the same shard only. Such a reference gets an
  amendment of ADR 0057 when it is built.
- **A reported fact as a submission.** A fact reported from another
  shard, with its provenance, is a new kind of submission to the one
  inbound port of `ingest` (ADR 0044, "Decision 7"). It is recorded
  there, beside samples, definitions and ticks, when it is built.

The original text above stays as written. Its "own WAL file" and
"one-file rule" read, since ADR 0039, as one data directory per tenant
per shard, holding that shard's WAL segments (with the catalog and the
audit beside them).

### Many small shards on light, cheap machines, as StatefulSets

Decided:

- **A shard is a pod of a Kubernetes StatefulSet, and its ordinal is the
  shard id.** A StatefulSet gives each pod a stable name, a stable
  network identity and its own volume, which follows the ordinal across
  restarts and rescheduling. That is what a shard needs: one WAL that is
  always the same shard's.
- **One pod is one shard.** The `ingest`, `query`, `compact` and
  `deliver` containers of a shard share one ReadWriteOnce PVC, its data
  directory. The processes of a shard talk over Unix domain sockets
  (local IPC, planned) and read the same files (ADR 0032), so they must
  run on one node, beside one volume; a pod is Kubernetes' unit of
  co-location. Hence pod = shard, and never one process per pod.
- **The PVC sits on ext4**, set through the StorageClass's `fsType`,
  since ext4 is the recommended filesystem for the data directory (ADR
  0058).
- **The pod reports ready only after WAL recovery.** Until replay has
  finished, the shard cannot answer as a restart would (ADR 0042), so no
  traffic is routed to it.
- **Small, on purpose.** Many small shards on light, cheap machines,
  rather than a few large ones:
  - a restart replays a short hot tail;
  - a lost node, a bug or a full disk takes down a small part of the
    series (a small blast radius);
  - moving a shard to another node moves a small volume and starts
    quickly, so rescheduling is cheap.

  The costs, accepted:
  - **more checks span shards.** The smaller a shard, the more often a
    check's series live on more than one, so more of them need the
    aggregating shards below;
  - **a fixed overhead per shard.** Each shard runs its own processes,
    and each process has a fixed footprint whatever its load;
  - **every `fdatasync` waits on the network** when the PVC is network
    block storage, which is the usual default of a cloud StorageClass.
    Group commit (ADR 0013) pays it once per batch, not per sample, but
    it is paid on every batch.

  Local NVMe would sync faster, but its volume is tied to the node: a
  lost node loses the shard's hot tail with it, unless the hot tail is
  replicated, which gregoreo does not do. Which of the two a deployment
  uses is left open.
- **A shard's size is set by measurement.** How many series and samples
  a shard takes comes from a measurement of one shard's throughput
  ceiling on the chosen machine and storage, not from guesswork. That
  measurement has not been made.

### Aggregating shards: the global half of the local/global split

The Context above names the check planner's split of checks into local
and global parts. Decided: the global part runs on **aggregating
shards**, which are full gregoreo shards whose input is facts from
other shards.

- **A leaf shard reports to an aggregating shard through its `deliver`.**
  A `gregoreo` output adapter, behind the delivery port that `deliver`
  owns (ADR 0059), sends chosen events to an aggregating shard's
  `ingest`. To the leaf it is one more receiver; to the aggregating
  shard it is one more inbound adapter of its ingest port (ADR 0044,
  "Decision 7"), and the reported event one more kind of submission.
- **The process rule holds within a shard.** "Processes never talk to
  each other directly" (ADR 0032) governs the processes of one shard,
  which share files and local IPC. Across shards the only channel is
  this one: a leaf's delivery into an aggregating shard's ingest port.
  From the aggregating shard's side it is an event reported to `ingest`
  like any other, which `ingest` accepts as a fact or refuses.
- **The aggregating shard writes each event to its own WAL with its
  provenance**: the source shard id and the source LSN. The fact is the
  aggregating shard's, ordered by its own log, and it says where it came
  from.
- **Duplicates are dropped by that key.** Delivery is at least once (ADR
  0006), so a leaf may send an event twice; `(source shard id, source
  LSN)` names it exactly once, and a second copy is refused as a
  duplicate, the way a resent sample is.
- **The aggregating shard runs global checks over these facts**, for
  example `all_firing` and `any_firing` from the check language (ADR
  0057): "the API is down in every region" as one check over the regions'
  alerts.
- **Shards form a DAG.** An aggregating shard may report to another one
  above it. The config refuses a cycle, for the reason a check graph is
  refused one (ADR 0044, "Decision 2"): a fact that comes back to where
  it started has no order.
- **Order.** Within one source, events arrive in its LSN order, which
  is the source's own order of facts. Across sources there is no common
  order, so the watermark orders them (ADR 0044, "Decision 4"): its
  sources are the leaf shards, and the aggregating shard's time moves on
  as far as every source has reached. A source that goes idle would hold
  that time back for ever, so an idle source is a fact in the
  aggregating shard's log. With it, "shard N is silent" is an ordinary
  check over a fact, not a special mechanism.
- **A dependency on the watermark's own ADR.** That planned ADR defines
  the watermark across sources: the minimum over the sources' times, and
  when a source counts as idle. This amendment only uses both. As for
  every wall-clock judgement, the clock decides only which fact is
  written (ADR 0044, "Decision 5").
- **Two variants, in this order:**
  1. **Alert events first.** A leaf reports its alert changes, and the
     aggregating shard checks over them. They come with the
     notification adapters (ADR 0059), since the `gregoreo` adapter is
     one of them.
  2. **Partial aggregates as samples, after the watermark.** A leaf
     computes its part of an aggregate (a sum, a count) and reports it as
     a sample; the aggregating shard combines the parts. This needs the
     watermark first, because the parts of one aggregate come from
     sources whose times differ.
- **The cost: two hops of latency for a global alert.** A sample decides
  on the leaf, the leaf's `deliver` sends, the aggregating shard decides
  and its own `deliver` sends. The explorer page must show both hops, so
  that a reader does not take a global alert's delay for a fault.

Prior art: Prometheus federation, where a global Prometheus scrapes
the `ALERTS` series of others; Thanos Ruler, which evaluates rules over
the global view; and the combiners of MapReduce and Flink, which
pre-aggregate on the producer's side. The difference: every hop is a
fact in a WAL, with its provenance, so the whole chain replays and
explains like a decision on one shard.

Options rejected:

- **A global query that reads every shard at evaluation time** (Thanos
  Ruler's way). It reintroduces polling, ADR 0001's first option, and
  its answer depends on which shards answered in time, which no log
  records.
- **A shared global store** that every shard writes to. A second
  writer of one log, against the single-writer rule (ADR 0032).

### Explain across shards

Decided:

- **`explain` stays per shard and self-contained** (ADR 0045). A shard
  explains its own facts from its own files and never reads another
  shard's.
- **A fact from another shard carries a pointer**: the source shard id,
  the source LSN, and a permalink to that fact on the source shard's
  explorer. The pointer is part of the provenance written with the fact.
- **The MCP server follows the pointers hop by hop.** From a global
  alert it reads the aggregating shard's evidence, follows each pointer
  to the leaf's, and so on down. It stops at a hop limit, in addition to
  the DAG: the DAG guarantees an end, and the limit bounds the work of
  one question.
- **A shard id resolves to an address through the StatefulSet's headless
  Service**, which gives every pod a stable DNS name built from its
  ordinal. There is no central index of shards, and nothing to keep in
  step with it.

### The cluster view

Decided: **the cluster view is the aggregating shard's own explorer**,
a read model of its WAL, like every explorer page (ADR 0045):

- a shards section lists each leaf as a source: its last LSN and time,
  and whether it is reporting or silent, each shown as the fact it is;
- it shows the global alerts;
- it links to each leaf's explorer.

The option rejected: **a separate application that polls every shard's
`/status` live.** It shows what the shards happened to answer at the
moment it asked, which is in no log: it cannot be replayed, and it
cannot explain why a shard showed as silent yesterday. The aggregating
shard's view can, because "shard N went silent" is a fact in its WAL.

### Consequences

- The Consequences above, "something to combine the partial results",
  is the aggregating shard.
- The one-file rule reads as one data directory per tenant per shard
  (ADR 0039), as said above, and an aggregating shard is a shard like
  any other.
- Schedules and escalation policies as CRDs: a CRD, like a config
  repository, is only the source of a definition, and applying it is a
  config fact in the WAL; runtime actions (an override, an
  acknowledgement) are facts submitted through the ingest port. ADR
  0059 records this.
- Routing writes to the right shard stays to be decided.
- A new kind of submission at the ingest port (a reported event with
  its provenance), a new output adapter (`gregoreo`), a provenance on
  facts, and an idle-source fact are all planned and need their own
  formats, versioned as every format is (ADR 0036).
- A global alert is never faster than two hops. Whether that is
  acceptable is a property of each global check, and the page says it.
