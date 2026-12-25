# 17. Delivered is a domain event: what, to whom, how, where, when

- Status: Accepted; amended 2026-12-25 by
  [0082](0082-delivered-names-its-notifications.md): no position, one delivery per
  notification with 0..n receipts, record type 28;
  amended 2026-12-25 by [0032](0032-serve-and-query-are-separate-processes.md): receipts come with a report;
  amended 2026-12-25 by [0083](0083-deliver-goes-on-from-what-is-owed.md): the sink makes the receipts
- Date: 2026-12-10
- Supersedes: ADR 0009's "DELIVERED is an application record" and its
  position-only payload

## Context

ADR 0009 made `DELIVERED(up_to)` an application record: a cursor that says
how far delivery got. Projections never saw it. That fit a database with
checks.

gregoreo is meant to be the whole alerting box: the TSDB, the rules, and
routing, on-call schedules and escalations. Then who was told, how, where
and when is part of the domain:

- an escalation asks "Alice got it over Slack at 3:02 and hasn't answered";
- an audit asks "was on-call paged?";
- an alert's history is made of these facts.

The log can't rebuild them, either. Who is on call is wall-clock state, and
schedules change, so a replay tomorrow can't say who was paged today. So it
has to be recorded when it happens.

## Decision

- `Delivered(up_to, deliveries)` is a domain event (`gregoreo.domain`). Each
  `Delivery` holds:
  - what: check, series, the transition's LSN and the state it reached;
  - to whom: recipient;
  - how: channel;
  - where: target;
  - when: wall clock, in ms;
  - the receiving system's reference, kept for a later acknowledgement.
- `Notifier.notify(transition)` returns a `Receipt` per notification it
  sent. There can be several (one per recipient), or none, which means sent
  to nobody and still counts as delivered. For now the notifier decides
  whom to send to. When routing and schedules come into gregoreo, they
  become projections that decide, and the notifier only carries out.
- There is still one record per delivery round, and one sync. A round too
  big for a record (64 KiB, about a thousand short deliveries) is split. Each part is
  synced before the next, and only the last carries the position; the
  others carry -1. On restart the highest position wins. A crash between
  parts leaves the position where it was, so the round goes out again.
- A round is recorded whenever something went out, even when the position
  can't move because another transition at the same LSN failed. The
  notifications did go out, and the log is where the facts live.
- Projections receive `Delivered` live, on replay and during warm-up. It is
  routed like samples: it goes to projections that track one of its series,
  and to every projection that isn't an Observer. Sending it to all of them
  would touch, and so drain, every check after every round, which is the
  cost routing removed (ADR 0011).
- New record type 4. Type 2, the position alone, is no longer read. There
  are no logs to migrate (ADR 0009).
- Check states are written as explicit codes, so renaming or reordering
  `CheckState` doesn't change old records.

## Options

- **Keep the cursor and add facts in a second record type.** Two records for
  one round would mean two syncs, or a cursor that can get ahead of its
  facts.
- **Derive the position from the facts** (the highest LSN contiguously
  delivered). That would save 8 bytes, but recovery would need a set of
  delivered transitions, and a round sent to nobody would leave no trace.
  Rejected.
- **A record per notification.** A storm of 500 alerts would cost 500
  syncs. Rejected, as in ADR 0009.

## Consequences

- At least once still holds (ADR 0006). The same notification may be
  recorded twice; deduplicate by `(check, series_id, lsn, recipient,
  channel, target)`.
- `Delivery.at` is the first wall-clock time in a domain event. That is fine
  because it records a fact, not a decision a replay makes again; checks
  still decide in data time (ADR 0005).
- Delivery data grows with notifications, not with samples. A delivery is
  about 50–100 bytes.
- Every notifier must return receipts. `Silent` returns none.
- Not done yet: failed attempts, which escalation will need ("the pager
  didn't answer, send an SMS"). They will be another event, added when
  escalation comes.

## Amended 2026-12-25: a delivery per notification, by name

`Delivered(deliveries)` has no `up_to` (ADR
[0082](0082-delivered-names-its-notifications.md)). A `Delivery` is one notification, by its
name, with the time and 0..n receipts. It was one receipt of one notification, and a
notification sent to nobody had none. A record of several is no longer a round that counts only
when its last part is there: each record's deliveries stand on their own. Only one delivery too
big for a record is cut, by its receipts, and then its final part is what delivers it.

The rejected "derive the position from the facts" fell to two costs, and both are gone. What
recovery holds is what is owed, not what was delivered, and a delivery to nobody is a fact.

`DELIVERED` is record type 28. Type 4 is no longer read, as type 2 before it.

## Amended 2026-12-25: receipts come with a report

`Notifier.notify` is gone with `ingest`'s delivery round (ADR
[0032](0032-serve-and-query-are-separate-processes.md)). A sender passes its receipts with the
delivery it reports (`report_delivered`), and none still means that it went to nobody.

## Amended 2026-12-25: the sink makes the receipts

`deliver`'s `NotificationSink.notify` returns the receipts of the notification it sent, and
`deliver` reports them with its name and the time it went out (ADR
[0083](0083-deliver-goes-on-from-what-is-owed.md)). The journal's one receipt has `journal` as
recipient and channel, and the file's name as target. A sink cuts the fields to
their limit itself: a receipt is evidence, and not worth a notification told again.
