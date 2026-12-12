# 20. Scale out by sharding, Kubernetes-native, with an operator and CRDs

- Status: Accepted (direction; not implemented yet)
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
