# Gotchas: deliver

Behaviour of `deliver` that is correct, deliberate, and still likely to
surprise you. Each entry says what you might expect, what happens instead,
why, and where the decision is recorded. A gotcha that spans packages stays
in the root [gotchas](../../../docs/gotchas.md).

## The journal

### A torn last line's notification is journaled again

- **You might expect:** a `deliver` killed mid-write to go on after the
  line it was writing.
- **What happens:** the torn line stays in the file, sealed with `\n` at
  the next open, and its notification gets a whole line after it. So a reader sees a fragment, or
  a whole line twice if only the `\n` was missing.
- **Why:** a line is reported only once it is synced, so this one is still owed. Rewriting it
  would break the append-only rule, and appending without the
  seal would glue the next line onto it.
- **Where:** `Journal.__init__` in
  `gregoreo/deliver/adapters/journal/journal.py`, [journal.md](journal.md).

### A deleted journal is not written again

- **You might expect:** `deliver` to rebuild a journal that was deleted, as the audit still
  has every alert.
- **What happens:** the new file starts with what is owed now. What was acknowledged before is in the
  audit, with its receipts, and in no journal.
- **Why:** a start goes on from what is owed and never asks the journal. Telling everything again
  because a file is gone would, with a pager as the sink, page people for old alerts.
- **What to do:** keep a copy of the journal if its lines matter. `query` shows what was sent.
- **Where:** `Deliverer` in `gregoreo/deliver/application/deliverer.py`, ADR
  [0083](../../../docs/adr/0083-deliver-goes-on-from-what-is-owed.md).

### Any file is taken as the journal

- **You might expect:** `--journal` with the path of another file, a config say, to be refused.
- **What happens:** `deliver` appends its lines to it, after ending its last line.
- **Why:** nothing is read back from the file, so nothing in it can mislead `deliver`. A check
  would only guard against a wrong argument, at the cost of a rule for what a journal is.
- **Where:** `Journal` in `gregoreo/deliver/adapters/journal/journal.py`.

### A `deliver` that was down journals less than one that ran

- **You might expect:** the same journal whether `deliver` followed the audit
  all along or started an hour later.
- **What happens:** an alert fires at LSN 10 and its check is removed at LSN
  40. A `deliver` that polled in between journals both. One that reads both in
  one poll journals only the closing. The same goes for an alert that a
  quarantine superseded and for a notification that a `Delivered` names.
- **Why:** a poll is folded whole into `Owed` before anything of it is handed
  on, and only what is still owed goes out. The closing closes every alert of
  the check at the receiver, so an alert told just before it says nothing.
  What was handed on is not taken back.
- **Where:** `Deliverer.poll` in `gregoreo/deliver/application/deliverer.py`,
  ADR [0082](../../../docs/adr/0082-delivered-names-its-notifications.md).

## The audit

### An audit that cannot be read holds alerts back without a word

- **You might expect:** `deliver` to tell what it could read, or to end with an error.
- **What happens:** a read fails in the middle of `audit.log` (EIO). `deliver` tells nothing new,
  still reports what is in flight, and reads on 200 ms later. If the error lasts it waits, with nothing
  on stderr, and `/status` is 503 once an alert has been owed for 60 seconds. Damage is a doubt at
  first sight too, so what stands before it goes out one poll later.
- **Why:** the first part of the audit has alerts whose `Delivered` stands in the part that was
  not read. Telling those would page people for old alerts. An error of the disk says nothing about the
  bytes, and the next read may succeed.
- **What to do:** look at the disk, and at who may read `audit.log`.
- **Where:** `Deliverer.poll` in `gregoreo/deliver/application/deliverer.py`, ADR
  [0083](../../../docs/adr/0083-deliver-goes-on-from-what-is-owed.md).

## Reports to `ingest`

### A portion is told again at each start while `ingest` is away

- **You might expect:** a restart to repeat nothing, as what went out is in the journal.
- **What happens:** with `ingest` away, each start of `deliver` sends the oldest portion, 100 notifications at
  most, and cannot report it. Three restarts are the same alerts three times more.
- **Why:** only `ingest` can record that they went out. The other way, to ask before sending,
  would withhold the last alerts that `ingest` decided before it died.
- **What to do:** start `ingest`. Deduplicate on `(check, version, group, lsn)`.
- **Where:** `Deliverer.poll` in `gregoreo/deliver/application/deliverer.py`, ADR
  [0083](../../../docs/adr/0083-deliver-goes-on-from-what-is-owed.md).

### A refused notification is told again at each start

- **You might expect:** a notification that went out to be told once.
- **What happens:** if its name is so large that no record holds the delivery (a group of about
  60 KiB), `ingest` refuses the report with code 12 and still owes it. If it fits no frame (some
  260 KB), it is not even reported. `deliver` lets it go, and
  the next start tells it once more. `/status` is 503 once it has been the oldest owed for
  60 seconds, and stays so.
- **Why:** nothing in the log says that it went out. Telling it again in the same run would go on
  for ever, and ending `deliver` would silence all other alerts for this one.
- **What to do:** group the check by fewer labels
  ([ingest's gotcha](../../ingest/docs/gotchas.md#a-delivery-that-is-owed-can-be-refused-and-stays-owed)).
- **Where:** `Deliverer.poll`, ADR
  [0083](../../../docs/adr/0083-deliver-goes-on-from-what-is-owed.md).

### Damage in the audit is not reported while `ingest` is away

- **You might expect:** `deliver` to exit with 65 as soon as it reads damage.
- **What happens:** it first tells what is owed from before the damage, and waits until
  `ingest` has acknowledged that. With `ingest` away it goes on running.
- **Why:** ending at once would tell the same portion again at each start of the supervisor, for a
  damage that no restart repairs.
- **Where:** `Deliverer.poll` in `gregoreo/deliver/application/deliverer.py`.

### A failure of the sink can be missing from `/status`

- **You might expect:** each failed send to be a `delivery_failed` problem.
- **What happens:** if `ingest` does not acknowledge what went out before it, or the failure itself,
  `deliver` ends without a problem on record. `/status` is 503 after 60 seconds all the same, as the
  oldest notification does not go out.
- **Why:** the process is about to end, and waits for `ingest` 20 s at most.
- **Where:** `Deliverer.poll` in `gregoreo/deliver/application/deliverer.py`.
