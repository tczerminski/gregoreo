# 82. `Delivered` names its notifications, and what is owed is one machine

- Status: Accepted;
  amended 2026-12-25 by [0032](0032-serve-and-query-are-separate-processes.md): `ingest` has no round;
  amended 2026-12-25 by [0083](0083-deliver-goes-on-from-what-is-owed.md): `deliver` reports, and
  resumes from nothing but what is owed
- Date: 2026-12-25
- Amends: [0006](0006-at-least-once-delivery.md) (no position),
  [0017](0017-delivered-is-a-domain-event.md) (the fact's shape and its record),
  [0027](0027-snapshot-at-the-start-of-each-segment.md) and
  [0042](0042-local-recovery.md) (what a snapshot and a start know of delivery),
  [0031](0031-audit-log.md) (the audit's format number),
  [0038](0038-problems-are-facts.md) (when the delivery problem closes),
  [0045](0045-query-process-and-explain.md) (what `query` counts as owed),
  [0065](0065-one-directory-per-process.md) (what `deliver` hands on),
  [0067](0067-facts-form-a-causal-dag.md) (the causes of the delivery facts)

## Context

`Delivered` carried a position: the LSN up to which everything went out. A position can only
say "all up to here", and three things followed from it.

- **One failure held back the word on every later success.** With notifications owed at LSN
  10 and 20 and the one of 10 failing, that of 20 could not be recorded as delivered. The
  process that is to deliver, `deliver`, sends to several receivers and will report them one
  by one, so this is its normal case.
- **Two notifications of one LSN could not be told apart.** One sample can fire two checks. If
  the first went out and the second failed, the position stayed below both, and a restart sent
  the first again. The snapshot carried a second list (`_resend`) only so that a restart from
  it made the same mistake as a replay of the whole log.
- **A delivery to nobody left no fact.** It was known only from the position having passed it.

A notification needs no number to be told from every other. Its check, the check's version, the
group and the LSN of the fact that decided it do that: a sample moves a group's alert at most
once per check, a drop closes a group at most once, and a config either closes an identity or
announces it.

And three processes had three rules for what is still to go out. `ingest` superseded an
identity's earlier alerts at a closing, but only at a start. `query` owed something only while
a delivery problem was open. `deliver` handed on every decision in the audit. So for one shard
they could give three answers.

## Options

1. **Keep the position, and add the names of what went out past it.** The smallest change of
   the format. But there are then two ways to say "delivered", every reader has to combine
   them, and the position still needs a rule for a closing that supersedes what it waits for.
2. **A fact for each notification.** The simplest record. A storm of 500 alerts would cost 500
   synced records where one is enough (ADR 0013).
3. **One fact that names each notification, with 0..n receipts, and no position (chosen).**

And for what is owed, given the names:

1. **Derive it on demand**, from the decisions and the deliveries. The deliveries would have to
   be remembered for as long as the log is.
2. **A set of what is owed: decided adds, delivered and superseded remove (chosen).** Its size
   is what is still to go out, and nothing more.

## Decision

**`Delivered(deliveries)`.** Each `Delivery` has a `NotificationName` (check, version, group or
None for a removed check's closing, LSN), the state it told of, the time, and its receipts. One
to nobody has no receipt and is a fact like any other.

**What is owed is the machine `Owed`** (`facts/domain/owed.py`). A notification is owed from its
decision until a `Delivered` names it or a later closing of its check supersedes it. A closing
now supersedes earlier closings of its identity too: each says "close all", so one is enough.
A quarantine supersedes the alerts owed of its identity from the LSN it failed at.

**Every process uses that machine.** `ingest` feeds it with the facts of the WAL, `query` and
`deliver` with the entries of the audit, through one function, `audited`. Options were a rule
in each process, held equal by tests (three copies of one domain rule, and they had already
differed), `query` and `deliver` asking `ingest` (a reader would then need the write process to
be up), or one machine in the shared language (chosen). Of a sound log, what `ingest`
owes is what the audit says is owed, but for a check given through `subscribe` and one that breaks its contract by
deciding otherwise on replay without raising (`docs/gotchas.md`).

**`query` says "not sent" of an alert when a decision of it is owed, or when its latest one has
no whole `Delivered`,** with a delivery problem open or without. The problem only says why
(`blocked_by`). Owed alone is not enough: a quarantine supersedes an alert nobody was told of.

**`deliver` hands on what is owed after its journal's position.** It folds a whole poll first,
so what a later entry of the poll superseded or delivered does not go out. What its journal
holds it takes as delivered for itself, as it reports no `Delivered` yet, and it does not fold
those entries again after a restart. So it owes less than the audit does, unlike `query`. Keeping all of it
owed, as the audit does, would hold every notification there ever was and walk over them at
each poll.

**Two commands of the store are the only way in for a delivery:** `report_delivered` and
`report_delivery_failed`. Each returns the reports it refuses, by place and with the error, and
writes nothing of those: what is not owed, and what no record can hold (below). A caller cannot
tell "delivered already" from "never owed", as `Owed` forgets both. In either case there is
nothing left to do. The state in the fact is the one `ingest` decided, never the caller's word.
`ingest`'s own round is a loop that calls the notifier and then these two, so the rules are
written once.

**The delivery problem closes with any accepted delivery,** not only with that of the
notification that failed: that one may be superseded, and nobody would ever deliver it. It also
closes at a start that owes nothing.

**A replay subtracts at its end.** Checks are drained in bulk during a replay, so a `Delivered`
can come before the decision it names. The start collects the names, sorts what was decided into
the order of sending, and subtracts. A name that is not owed is passed over there, and only
there: it may name a check that is not configured any more, and refusing the log for it would
mean that a check can never be removed.

**A delivery that does not fit a record is cut by its receipts.** A record holds whole
deliveries, and the next one starts a new record. One delivery over a record (64 KiB) becomes
parts that repeat its name, and only the final part has `last`. A leading part is evidence of
who was told and delivers nothing. The options were to refuse such a delivery (it went out,
could never be recorded, and would be sent at every start) or to drop receipts (the log would
not say who was told). A receipt's field is at most 1,024 bytes, so a delivery with 16 receipts
takes two parts at most, unless its name is itself tens of KiB.

**What no record can hold is refused alone, with code 12 of the port.** A name with a group of
about 60 KiB can leave no room for one large receipt, and then no cut helps. Samples alone can
lead there: with a debounce, the sample that fires is not the one that defines the series, so its
record has room for a group that leaves none for a large receipt. An alert that a config announces
is in no sample's record, and its name alone can fill one: then a delivery with no receipts is
refused too. The port's page allows such a delivery, so the options were:

- *Raise, as the store does when its log fails.* One legal frame would end `ingest`, and a
  client that repeats what is not acknowledged would end it again at each start.
- *Code 13, not owed.* The client is done with it, as it should be. But it is owed, and the code
  would say that it was delivered or never decided.
- *Take it without its receipts.* The log would not say who was told.
- *Code 12, too large for the log (chosen).* The other facts of the frame are taken and the
  notification stays owed, which is the truth: nothing in the log says that it went out. Cost:
  it is sent once more at each start of whoever sends it, and `/status` counts it as owed, until
  its check is removed or changed.

Whether it is owed is judged first, so a repeated delivery gets 13 whatever its size. A failure
gets code 12 too, but only while no delivery problem is open: with one open nothing would be
written of it. The next owed failure of the frame then opens the problem. Cost: if there is none,
the outage is seen only in what is owed.

The store asks the log for each fact (`check_fits`), which encodes it once more than the write
does. The bound is the log's layout, so a copy of it in the domain could differ from it.

**A check's name has at most 255 bytes of UTF-8,** as CHECK has on the port. A longer one could
not be reported at all: each frame with it would end the stream. It is refused where the check
is defined, so the author hears of it and not whoever delivers. The number is in one place,
`MAX_NAME_BYTES`, and the port's codec reads it there. Cost: a config with a longer name is
refused at the start. A log written before the bound can still owe a notification of such a
check, its closing for one, and that can never be reported. Nothing is deployed, so there is no
code for it: such a data directory is made anew.

**Formats.** `DELIVERED` is record type 28, and type 4 is retired: an older record is refused as
an unknown type, not read as another layout. The snapshot's version is 7: after its LSN there is
no position, and `owed` is in the order of sending, each once, decided before the snapshot. The
audit's format number is 2. No reader of the older versions is kept (ADR 0042). The bytes are in
`gregoreo/facts/docs/formats.md`.

## Consequences

- A notification behind a failed one is acknowledged by itself, and one that shares its LSN with
  a failed one is not sent again after a restart.
- Delivery stays at least once. A crash between sending and the synced record sends again. If the
  `Delivered` took several records, only what the synced ones lack goes out again.
- A round that sends something and then fails writes, in an outage, a `DeliveryRestored` and then
  a `DeliveryFailed`. Before, it wrote neither. Something did work between the two failures, and
  the log says so.
- `ingest`'s round still stops at the first failure. That is no longer forced by the log, only
  cheap: a notifier that is down fails for everything, and each try holds up a batch.
- A snapshot costs 107 bytes per notification owed, labels included, measured with the
  labels of `tests/test_owed_timelapse.py`.
- `store.pending` is `store.owed`. "Pending" is only a series' phase now.
- An older data directory is refused by its audit's format number.

## Amended 2026-12-25: `ingest` has no round

`ingest` sends nothing (ADR [0032](0032-serve-and-query-are-separate-processes.md)). Its round,
which called the notifier and then the two reports, is gone, and only a client of the ingest port
reports. The rules of the reports are unchanged, and so is where a delivery problem closes:
after an accepted delivery, and at a start that owes nothing.

"Asked at a start only" was weighed against asking at the end of every write. Live, what is owed
leaves only by an accepted delivery, which closes the problem itself, or by a closing, itself
owed. A live quarantine drops only decisions that were not owed yet. So nothing owed under an
open problem is found only by a start: after a crash between a `Delivered` and its
`DeliveryRestored`, or when the start itself supersedes the last alert owed. A question at each
write would be a second place that writes the fact, for a case that does not occur.

A sender chooses by itself whether to stop at the first failure. A notification owed costs 109
bytes in a snapshot with the labels of `tests/test_nobody_reports.py`.

## Amended 2026-12-25: `deliver` reports

`deliver` folds the whole audit, not only what comes after its journal's last position, and
reports what it sent (ADR [0083](0083-deliver-goes-on-from-what-is-owed.md)). So it owes at its start
what `query` does. While it runs it also takes out what `ingest` acknowledged, before the audit
shows it, and what `ingest` refused.
