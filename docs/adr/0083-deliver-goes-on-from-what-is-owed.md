# 83. `deliver` goes on from what is owed, and reports through the port

- Status: Accepted
- Date: 2026-12-25
- Amends: [0006](0006-at-least-once-delivery.md) (what can be told twice, and when),
  [0017](0017-delivered-is-a-domain-event.md) (who makes the receipts),
  [0018](0018-one-source-of-truth-file-derived-files-allowed.md) and
  [0065](0065-one-directory-per-process.md) (the journal is output only, no start resumes
  from it), [0032](0032-serve-and-query-are-separate-processes.md) and
  [0082](0082-delivered-names-its-notifications.md) (`deliver` reports),
  [0081](0081-compose-runs-a-container-per-process.md) (its container)
- Builds on: [0079](0079-the-ingest-port-is-a-stream-of-facts.md) (the port),
  [0038](0038-problems-are-facts.md) (the delivery problem, and what is overdue),
  [0072](0072-ingest-has-one-thread.md) (one sync per frame)

## Context

`deliver` wrote each notification into its journal and told nobody. In `ingest` every alert
stayed owed for ever, every snapshot carried it, and `/status` was 503 from a minute after the
first alert on. After a restart `deliver` went on after its journal's last line. That has three
faults:

- a sink that cannot be read back, such as a chat or a pager, has no last line;
- a journal kept while the data directory was replaced skipped every notification up to its
  old position, without a word;
- what went out was known to a file beside the log, which only `deliver` could read.

The port takes reports of deliveries by name (ADR 0079, ADR 0082), so the log can say it.

## Decision

Decided: `deliver` hands a portion of what is owed to its sink, reports it to `ingest`, and hands
on nothing more until `ingest` has acknowledged it. A start folds the whole audit into `Owed` and
goes on from the oldest one owed. There is no cursor and no other state on disk.

One poll, every 200 ms, on one thread:

1. Read the audit and fold it into `Owed`. If it could not be read to its end, only step 2.
2. If a portion is in flight, report it once more, and nothing else.
3. Else take the oldest owed, at most 100 and what fits one frame, hand each to the sink, and
   report them in one DELIVERED frame.

The lifecycle is in [lifecycle.md](../../gregoreo/deliver/docs/lifecycle.md).

### Where a start goes on

- **After the sink's last position (as it was).** It has the three faults above.
- **A cursor file.** A second truth beside the log, which can disagree with it (ADR 0018).
- **What the audit says is owed, but no older than some age.** A start after a long time would
  not send old alerts. Rejected: nobody was told of them, and `deliver` would mark them as told
  or leave them owed for ever.
- **The same, with older notifications of one alert collapsed into the newest.** Rejected for the
  same reason: a `Delivered` would say of a notification that it went out when it did not.
- **What the audit says is owed (this).**

Cost: a start reads the whole audit, as `query` does. The time is linear in its size: 1.2 s for
50,000 deliveries (14 MiB) and 4.7 s for 200,000 (57 MiB) in one internal run. The memory is not: the
audit is read in pieces of 100 writes, each folded before the next, so what is held is what is owed
and one piece. For both of those audits that was 26 MiB; a piece
of larger writes takes more. Read at once, they took 127 and 518 MiB.
Each piece reads two records again, the header and the last one before it. Nothing is told before the last piece, and an audit that
cannot be read to its end tells nothing. A shard that ran for long without `deliver`
tells its whole backlog at the first start. What would change it: a fact that says "delivered to
nobody", written on an operator's word.

### An audit that cannot be read to its end

A read can fail in the middle of the audit. What was read before is good, but it holds old alerts
while the `Delivered`s that name them may stand in the rest.

- **Tell what is there.** One failed read at a start tells old alerts again, up to 100 a poll, though
  nothing is owed.
- **End at the first error.** A restart, and the whole audit read again, for an error that the next
  read may not meet.
- **Wait (this).** While the audit source has a doubt nothing new is told, what is in flight is
  still reported, and a start is not over. The next poll reads on from where this one stopped.

Damage is a doubt at its first look, so what stands before it goes out one poll later. Cost: while an
error lasts all alerts wait, and `deliver` does not say so. `/status` is 503 once something has been owed for
60 seconds; while nothing is owed, nothing waits.

### Send first, report after

- **Ask `ingest` before sending.** With `ingest` away nothing would go out twice. Rejected: when
  `ingest` dies, the last alerts it decided are in the audit and nobody has heard them. They are
  worth the most, and would be withheld.
- **Send, then report (this).**

Cost: a `deliver` that dies between the two sends the portion again. With `ingest` away, each
restart of `deliver` tells the same portion again.

### At most 100 notifications, and one frame

- **One at a time.** A crash repeats one at most, but each costs `ingest` a sync and `deliver` a
  poll, so five a second.
- **All that is owed.** One frame may not hold it, and a crash in a storm tells the storm again.
- **At most 100 and one frame (this).** One sync in `ingest` for a portion. The journal still
  syncs each line. Cost: up to 100 are told twice after a crash.

How many receipts a sink returns is known only after the send. So a portion takes one more only
if there is room for it with the most receipts it can have, 65,664 bytes.

**A name can be larger than that room, or than a frame.** A group has every label that the check
groups by, and an alert that a new config finds firing is in the audit alone, so no record bounds
it: 780 labels of 254 bytes leave no room for the most receipts, 30,000 short ones fill a frame.

- **Tell nothing until it fits.** It never does, and all that is owed after it waits for ever, without
  a word.
- **Pass over it.** Nobody would hear of that alert.
- **The first of a portion goes out whatever its size (this).** It is reported if its report, with
  the receipts it really has, fits a frame. If not, no frame is sent, and it is done with for this run, as
  one that `ingest` refuses with 12 is.

### What `ingest` refuses is done with, for this run

`ingest` refuses a delivery of what is not owed (13) and one that no record can hold (12). A
refusal is permanent: the same report gets the same answer.

- **Tell it again.** For ever, every 200 ms.
- **End `deliver`.** One alert with a very large group would silence all the others.
- **Forget it until the next start (this),** also for a code that this version does not know.

Cost: a notification refused with 12 stays owed in `ingest`, so each start tells it once more, and
`/status` is 503 once it is the oldest. It is never lost.

### A sink that fails

- **Go on with the next one.** The order at the receiver would have a hole, and a journal whose
  sync failed is not to be written to.
- **Try again in place.** The use case would need a policy for it: how often, how long.
- **Report and end (this).** More than 16 receipts, or one over its limit, are a failed send too:
  no report could hold them. What went out before is reported first. Then the failure is reported, which
  opens the delivery problem that `/status` shows. Then `deliver` exits with 70, whether `ingest`
  acknowledged or not. The order matters: any accepted delivery closes the problem, so the
  failure is the last word.

If the first frame is not acknowledged, the failure is not tried, nor if it fits no frame. Each frame has 10 s, so a sink
that failed ends the process after 20 s at most. Cost: with `ingest` away the failure is no
problem on `/status`; what is owed for 60 seconds is a 503 all the same (ADR 0038).

What would change it: several receivers, of which one may fail while the others go on.

### A frame that `ingest` blames

`ingest` ends the stream with code 2, 3 or 4 when the frame itself is wrong. That is a bug on one
side, and the same frame would get the same answer.

- **Drop the frame.** The portion would stay owed with nobody saying why.
- **Take it as done.** The same, and `deliver` would go on as if nothing had happened.
- **End with 70 and the text of `ingest` (this).** Cost: a supervisor that starts `deliver` again tells the
  portion again each time, until the bug is fixed.

Any other end, and no answer in time, leaves the portion in flight, and the next poll reports the same
frame on a new stream. `ingest` refuses with 13 what it has already written, so no delivery is
written twice.

### One delivery problem for the shard

A delivery problem has the subject `deliver`, not the name of a sink or of a notification. Two
`deliver`s over one data directory are neither supported nor refused: both would send
everything. Cost: with several sinks one day, the problem does not say which one
failed; its error text does.

### One client socket, two exchanges

`deliver` and the gateway both connect to the port. They share the socket
(`PortConnection`, in `facts`), and each has its own port in its application and its own
exchange. The gateway's is about the ids of series, `deliver`'s about the names of
notifications.

- **One client class for both.** It would carry the ids for a process that has none, and a change
  for one would be a change for the other.
- **An exchange each (this).** Cost: about 25 lines that are alike.

## Consequences

- An alert that went out is no longer owed. Snapshots stop growing with it, `query` says "sent",
  and `/status` stays 200.
- The journal is output only. Deleting it repeats nothing, and it is not a list of all
  that was told unless it was kept. Whatever file is there is appended to, one that `deliver` did not write
  too: the check for it guarded the resume.
- `AuditPosition` stays in each line of the journal, as evidence of where it came from.
- Damage in the audit is raised once all before it is told and acknowledged. With `ingest` away,
  `deliver` waits with it.
- A stop reports a portion in flight once more. With an `ingest` that is silent, a stop asked
  during a try takes almost 20 s: the rest of that try, and the last one.
- `deliver` needs `--socket`. It starts without an `ingest`, as the gateway does, and does not say
  why it waits: a wrong path and a socket it may not write to look like an `ingest` that is away,
  and it does not say either that the audit cannot be read.
  `/status` says that something is owed for too long.
- What `ingest` says is owed (OWED) is not used: the audit says it by name.
