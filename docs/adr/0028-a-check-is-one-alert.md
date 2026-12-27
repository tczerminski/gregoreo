# 28. A check is one alert; `independent_by` splits it

- Status: Accepted; amended 2026-12-13 by [0043](0043-one-check-type.md)
  (one check type; debounce a count or a duration, per series);
  amended 2026-12-26 by [0026](0026-config-from-the-repo-identity-and-config-applied.md):
  a check that was only subscribed is not closed at the next start, as no fact defines it;
  amended 2026-12-27 by
  [0089](0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md):
  no alert opens at a definition; amended 2026-12-28: an alert is open only under a definition in force
- Date: 2026-12-10
- Refines: [0026](0026-config-from-the-repo-identity-and-config-applied.md)
  (announcements and closings per alert; runtime-subscribed checks are
  closed too), [0017](0017-delivered-is-a-domain-event.md) (what a
  `Delivery` names and who sees `Delivered`),
  [0027](0027-snapshot-at-the-start-of-each-segment.md) (pending order
  and encoding in the snapshot)

## Context

Until now a check notified per series: every series of `cpu_high` crossing
the threshold was its own notification, PENDING moves included. A network
outage that hits a thousand hosts sent two thousand notifications for one
problem. Users think of a check as one alert ("CPU is high in the API
fleet"), sometimes one per cluster or per host. Decided: a check is one
alert, and `independent_by` splits it. docs/checks.md
explains it with marble diagrams; each one is a test in
tests/test_alerts.py.

## Decision

- **Two levels.** Evaluation stays per series: state, `for_duration` /
  `resolve_for` clocks and warm-up belong to one series' history (diagram
  3: a state shared by the series would add samples of different series
  into a duration no series held). (2026-12-13: the keys are now
  `debounce` / `resolve_debounce`, a count or a duration, and a count is
  per series for the same reason; ADR [0043](0043-one-check-type.md).)
  The alert is per check: FIRING when its first series enters FIRING, OK
  when its last firing series leaves.
  Series joining or leaving a firing alert send nothing. A PENDING series
  opens nothing.
- **`independent_by`**: a list of label names; one alert per combination
  of their values (the *group*; a missing label is `""`, as in
  Prometheus). Stored sorted; a name listed twice is refused. It is part
  of the definition, so of the version, but only when non-empty: every
  existing check keeps its identity.
- **Decided in the check, in LSN order.** `SeriesCheck.drain()` returns
  `AlertTransition(check, version, group, from_state, to_state, lsn,
  timestamp, series_id, labels, value)`; states OK and FIRING only;
  series-level moves stay inside the check. The alert's state is derived
  from the series' states (a count of FIRING series per group), so a
  snapshot holds no extra section: `restore()` counts again.
- **Notification key** `(check, version, group, lsn)`: lsn is the sample
  that changed the alert; `series_id`, `labels`, `value` are that sample,
  as context. `CheckClosing` keeps `(check, version, lsn)`. Pending order
  is (lsn, closings first, identity, group).
- **Announcements** of a new identity: one per group whose state differs
  from what receivers were told (FIRING if any series of the group fires
  at the end of warm-up), at the ConfigApplied's LSN. No sample decided
  it: `value` is `None` (it was a NaN sentinel, which never compared equal
  to itself). `series_id`/`labels` name a series of the group in that
  state (the lowest-numbered one), `timestamp` its newest sample time.
- **Delivery and OpenAlerts per alert.** A `Delivery` names the group
  (`None` for a `CheckClosing`) instead of a series; the `DELIVERED`
  record writes KIND|LSN|STATE|AT and, for an alert, the group's labels
  (u32 count, u16 strings, one labels format shared with the snapshot).
  OpenAlerts is keyed (identity, group), and since 2026-12-28 holds alerts of
  the definitions in force alone (ADR 0027). The snapshot's open alerts and
  pending decisions follow; a pending decision's missing value is a flag
  and a zero, one encoding, and a NaN value is refused.
- **`Delivered` goes to projections that are not Observers.** A delivery
  is about alerts, not series, so the Observer routing by series no longer
  applies; checks ignore `Delivered` anyway.
- **Runtime-subscribed checks are closed** (fold-in to ADR 0026): an
  identity with an alert known open (from `Delivered`) that is not in the
  new applied set gets a `CheckClosing` at the next start, at a
  ConfigApplied written for it even if the set is unchanged. The window
  it leaves: a runtime check's FIRING sent just before a crash, with no
  durable `Delivered`, is known nowhere (a subscribed check's decisions
  are not recorded in OpenAlerts until delivered, ADR 0027), so it is
  not closed. Closing it would need an outbox record before notify,
  which ADR 0026 rejected; configured checks don't have this window
  (their closing is per identity, from the ConfigApplied sets alone).
- **Order within a scrape is write order.** If the last firing series
  leaves in the same scrape in which another fires, and its sample is
  written first, the alert sends OK then FIRING at one timestamp
  (docs/checks.md, "Order within a scrape").

## Options considered

- **Alertmanager-style grouping at send time**: keep per-series decisions
  as the logged facts and group them before the notifier. Rejected: the
  alert, what receivers act on, would be a derived view with no LSN of its
  own, grouped again (possibly differently) by whoever sends with other
  timing; here the labels decide what an alert *is*, in the write path,
  so the log holds alert decisions that replay exactly and deduplicate by
  key.
- **One shared state per check**: rejected by diagram 3; it fires on
  durations no series held.
- **Storing each alert's state in the snapshot**: a second copy that must
  agree with the series' states. Derived instead.
- **An alert-level hold-off** (delay a resolve in case another series
  fires at the same timestamp): would make the hand-over in one scrape
  order-independent, but delays every resolve, needs state that waits for
  data that may never come, and a snapshot section. Not built.
- **Keeping the causing series in `Delivery`** to keep routing `Delivered`
  to that series' Observers: the delivery is about the alert; the cause is
  in the replayed decision. Rejected.

## Consequences

- One problem on many series is two notifications (FIRING, OK) per alert,
  not two per series. Users who want separate alerts list labels in
  `independent_by` or define separate checks.
- Receivers deduplicate by `(check, version, group, lsn)`, and must still
  handle a duplicate, a `CheckClosing` for an identity they hold nothing
  for, and an OK for an alert whose FIRING they never saw: notifications
  are idempotent statements of state.
- Changing `independent_by` is a new identity: the old alert is closed
  and the new groups announced, at one LSN.
- The benchmarks give their checks `independent_by: ["series"]`: latency
  and misses are read per series, and vmalert keeps one alert per label
  set, so both sides of the comparison keep the same alerts.
- Observers no longer receive `Delivered`; a projection that wants
  delivery rounds is a plain projection.
- PENDING moves are not notified any more; they were per-series noise
  receivers never acted on.

## Amendment (2026-12-13): one check type, and a count is per series too

`threshold` is the only check type, and its debounce (`debounce`,
`resolve_debounce`) is a count of samples or a duration (ADR
[0043](0043-one-check-type.md)). A count is per series for the reason
diagram 3 gives for a duration: three samples of one series above the
threshold, not three samples of the alert's series together. The alert
level is unchanged.

## Amended 2026-12-27: no alert opens at a definition

A new version of a check announces nothing (ADR [0089](0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md)). Changing `independent_by` closes the old
alert at the definition, and each new group opens at a sample of its own. There is no check that was
only subscribed any more: `subscribe` refuses one.
