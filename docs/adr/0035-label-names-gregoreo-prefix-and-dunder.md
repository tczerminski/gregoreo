# 35. Label names: `gregoreo_` for ours that stay in the data, `__x__` for ones never stored

- Status: Accepted; amended 2026-12-20: where a `cluster` label comes from
- Date: 2026-12-11
- First applied in: [0034](0034-ha-pairs-a-leader-per-cluster.md)
  (`gregoreo_cluster` and `__replica__`)

## Context

gregoreo is starting to define its own labels. The first two are HA's
cluster label and replica label (ADR 0034). Others will follow: downsampled
blocks, system alerts, perhaps labels on alerts sent to receivers.

Each such name can collide with the labels users already have:
- Kubernetes service discovery gives targets a `cluster` label (corrected:
  amended 2026-12-20, below).
- In Prometheus, a target's label wins over an external label.

Each name can also break the Prometheus compatibility gregoreo is aiming
for:
- Prometheus' data model reserves names starting with `__` for internal use.
- Relabeling removes `__` labels from targets.
- Ecosystem tools may hide or drop such labels.

A rule for these names, decided once, keeps both kinds of mistake out.

## Options

- **No rule; pick each name when it comes.** Every new label repeats this
  discussion. A short name like `cluster` or `tier` will sooner or later be
  one a user already has.
- **`__x__` for everything of ours.** No user label collides with it. But
  labels that stay in the data would then break Prometheus' model and depend
  on how each tool treats `__` labels. Dashboards, `by (...)` and selectors
  over such labels would be fragile.
- **`gregoreo_` for everything of ours.** This is safe in stored data. But a
  label that exists only on the way in (in the protocol) would then look like
  stored data. It also gives up the shared `__replica__` convention with
  Mimir.
- **Split by fate (chosen).** The label's prefix tells you what happens to it.

## Decision

Labels that **gregoreo defines** follow this rule:

| The label | Name | Examples |
|---|---|---|
| **stays in the data**: stored in a series, visible in queries, dashboards or alerts | the prefix **`gregoreo_`** | `gregoreo_cluster` |
| **is never stored**: removed before the series is identified, or only a part of the protocol between a sender and gregoreo | **`__x__`** | `__replica__` |

The rule does not apply to:
- labels that come from Prometheus itself, such as `__name__`;
- the users' own labels.

gregoreo does not rename those.

A configurable label name (as in `tenant.json`'s `ha`) follows the rule in its
**default**. An operator may change it, for example to match an existing
setup.

## Consequences

- When you see a label, you know what happens to it:
  - `gregoreo_…` is ours and kept;
  - `__…__` never reaches the data;
  - anything else belongs to the user or to Prometheus.
- A new label defined by gregoreo is checked against this ADR in review. A
  name that breaks the rule needs its own ADR that says why.
- The `gregoreo_` namespace is ours. It isn't enforced yet: a sender could
  send its own `gregoreo_…` label. Whether ingest should reject that is open,
  and will be decided when a second `gregoreo_` label appears.

## Amended 2026-12-20: where a `cluster` label comes from

The Context says Kubernetes service discovery gives targets a `cluster`
label. It does not: Prometheus' Kubernetes service discovery gives
`__meta_kubernetes_*` labels only, and those are dropped after relabeling
unless a rule copies them to a label. A `cluster` label is common all the
same, set by an operator's relabeling rule or as an external label, the
usual way to tell clusters apart when several write to one store. The
collision the rule guards against is the same: a short name like
`cluster` is one a user may already have. The decision stands.
