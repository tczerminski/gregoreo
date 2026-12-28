# 86. A check's removal is a fact that cites the definition it ends

- Status: Accepted; amended 2026-12-26: `ingest` writes the fact and decides by it, and
  `ConfigApplied` is gone; amended 2026-12-27 by
  [0087](0087-a-bundle-of-reported-facts-is-one-record.md): the record is a bundle's, a definition
  cites the one it replaces, and a start writes as many facts to a record as fit; amended 2026-12-27
  by [0088](0088-the-port-takes-bundles-and-no-fact-is-accepted-twice.md): `Entities.judge` decides
  which fact a report is, and all definitions together have a limit of bytes;
  amended 2026-12-27 by
  [0089](0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md):
  a definition announces nothing; amended 2026-12-28 by it too: a start writes neither fact
- Date: 2026-12-26
- Amends: [0031](0031-audit-log.md) (a removed check's entry has a time, format 4),
  [0040](0040-compacted-segments.md) (a check subscribed again gets no older section back),
  [0026](0026-config-from-the-repo-identity-and-config-applied.md),
  [0045](0045-query-process-and-explain.md) and
  [0085](0085-a-checks-definition-is-a-fact.md) (what the pages tell a check by),
  [0038](0038-problems-are-facts.md) (what closes a quarantine, and when a start writes one),
  [0049](0049-decisions-are-facts-in-the-wal.md), [0056](0056-evaluation-semantics-number.md),
  [0064](0064-a-check-has-no-type-and-a-removed-check-is-removed.md) and
  [0067](0067-facts-form-a-causal-dag.md) (these two facts where they named `ConfigApplied` or a list)
- Builds on: [0026](0026-config-from-the-repo-identity-and-config-applied.md) (a check's
  identity), [0067](0067-facts-form-a-causal-dag.md) (a fact names its causes),
  [0079](0079-the-ingest-port-is-a-stream-of-facts.md) (a reported fact may be sent twice),
  [0085](0085-a-checks-definition-is-a-fact.md) (a definition is a fact)

## Context

A check's definition is a fact (ADR 0085), and its end was not. A check ended when a
`ConfigApplied` left it out: the reader compared two lists and inferred it. That holds while the
whole set of checks comes from one config, read at a start. Planned: checks arrive one at a time
through the ingest port. Then there is no list to be missing from, and "this check was removed"
has to be said.

## Decision

Decided: a check's name has a lifecycle of two states, held by one aggregate, `DefinedChecks`. A
removal is a fact of its own, `CheckRemoved`, and its cause is the definition it ends.

Checks still come from the config, and the store writes the two facts for what a start changes (ADR
[0026](0026-config-from-the-repo-identity-and-config-applied.md)). It asks the aggregate for them
(`changes`), and gives it every definition and removal it writes or replays. So a removal that
cites another LSN than the one in force refuses the start, wherever in the replayed log it is.

The audit's scanner takes the two facts and what each did. After a definition it accepts at the same LSN a closing of the same name with another
version, and the alerts announced under the defined identity. A removal that stands alone is the
fact itself, and nothing else may be at its LSN. A scanner that refused it would let a log pass the
start that writes the entry, and fail every later start and `verify`.

### A name's life is a state machine

| From | Fact | To |
|---|---|---|
| `UNDEFINED` | `CheckDefined` | `DEFINED` |
| `DEFINED` | `CheckDefined`, of other bytes | `DEFINED` |
| `DEFINED` | `CheckRemoved` | `UNDEFINED` |

The options for whose lifecycle it is:

- **The identity's (`name@version`).** A redefinition is then two moves of two machines, one ended
  and one begun, and nothing says that a name has one definition at a time.
- **The name's (chosen).** A redefinition is one fact and one transition, so there is no moment
  between two versions at which the check does not exist.

There is no state "removed": a removed name and one never seen take the same facts. There is none
for a quarantined check either. The quarantine is a problem's lifecycle (ADR 0038), and a
quarantined check can be redefined or removed like any other.

> Amended 2026-12-27 by [0088](0088-the-port-takes-bundles-and-no-fact-is-accepted-twice.md):
> `define` and `remove` are gone. `Entities.judge` decides for a bundle, and asks `DefinedChecks` for
> the event (`event`). A client names a check to remove by its name and the LSN of the definition in
> force, which does what the version did below: a removal sent twice ends nothing defined in between.
> The first and the third rule stand.

`define` and `remove` decide which fact a request is, and `apply` alone changes the state, live and
at a replay. Three rules of theirs are decisions:

- **Bytes already in force are no news.** `define` asks first only what it asks of a stored
  definition (canonical JSON within the limits, a name, a semantics number: that gives the name),
  and answers None before `check_of`. A
  client that lost its acknowledgement sends the same bytes again, and they may be of semantics
  the release no longer implements: refusing them would refuse what is running. (Amended
  2026-12-28 by ADR [0088](0088-the-port-takes-bundles-and-no-fact-is-accepted-twice.md): those are
  refused. Such a check does not run.)
- **A removal names the version too.** By name alone, a removal sent twice would end what
  somebody defined between the two.
- **`apply` trusts nothing.** It refuses a removal of a name not defined, of a version not in
  force, or that cites any LSN but that of the definition in force, and a definition of what is
  in force already. A refusal changes nothing. It does not compare LSNs for their order: the log
  hands facts over in that order.

### The removal cites the definition

> Amended 2026-12-27 by [0087](0087-a-bundle-of-reported-facts-is-one-record.md): type 30 is
> retired. A removal is written in a `BUNDLE` record (31), DEFINED counts back from the fact, to
> before its record, and AT is the record's. A definition that replaces another cites it by the same
> rules.

`CheckRemoved(check, version, at)`. `at` is `ingest`'s wall clock, evidence only. Its one signature,
declared once beside the fact (`CHECK_REMOVED_SIGNATURE`), where the codec, the log's reader and the
transition table read it:

| Signature | Code | Roles | Trigger |
|---|---|---|---|
| `reported` | 0 | `defined`: the `CheckDefined` it ends | none |

- **No role, as the identity is in the fact.** One identity can be defined, removed and defined
  again. The identity then names two definitions, and which one a removal ended would be found by
  searching back.
- **The role `defined` (chosen).** The removal could not have happened without that very fact,
  which is what ADR 0067 asks of a role. Cost: 8 bytes, and a reference to check.

In the record the role is a distance back in bytes, a `u64` and never 0, so a removal that cites
itself or a later fact has no encoding. In memory it is an LSN, in `Recorded.context`. That is
apart from `Recorded.cause`, the trigger, which lies in the fact's own record. A removal is a
reported fact and has no trigger. Its context is somebody's claim, so a replay checks it and cannot
work it out; a derived fact's whole cause, context included, is decided again there (ADR 0067).

| Record | Payload |
|---|---|
| `CHECK_REMOVED` (30) | SIGNATURE `u8`, DEFINED `u64`, AT `i64`, CHECK `str`, VERSION `str` |

The name and version are written out, though the cited definition has them. Without them a
removal whose definition is beyond retention would not say what it removed. The two can therefore
disagree, and the log's reader compares them.

### What is checked against the log, and when

| When | What is checked | If not |
|---|---|---|
| the record is written | one LSN is cited, from 0 up to the removal's own | `ValueError`, nothing written |
| the record is decoded | the signature is known; the distance is not 0 and does not reach past LSN 0 | `WALCorrupted` |
| the log is read | at the cited LSN a `CheckDefined` of the same name and version begins | `WALCorrupted`, naming the identity and the LSN |
| the fact is applied | the cited LSN is that of the definition in force | `IllegalFact` of `DefinedChecks`; a start and `verify` say `WALCorrupted` |

The log's reader does not ask whether the definition was in force. That needs the aggregate, which
is `ingest`'s; a second copy of its rule in the reader could drift from it.

A read finds only what it reads. For a definition below the first segment read, the options were:

- **Refuse the removal.** A check that outlives the segment of its definition could then never be
  removed: the log would read as damaged once retention had run.
- **Look the LSN up in the first snapshot read.** It holds the definitions in force there, and
  one that a later removal ends has to be among them. But that asks what was in force, which is
  `DefinedChecks`' rule: restored from the same snapshot, `apply` refuses such a removal.
- **Accept it, and say so where the whole log is read (chosen).** `verify` reads every retained
  segment, so for it "below the first segment" means beyond retention. It prints a line per such
  removal and exits 0, as nothing is damaged. A start reads the hot tail and says nothing. No
  wrong LSN gets by: the store applies each removal, and refuses one that does not cite the
  definition in force.

### At most 100,000 checks, asked only on the way in

> Amended 2026-12-27 by [0088](0088-the-port-takes-bundles-and-no-fact-is-accepted-twice.md): beside
> the count, all definitions in force together may have 33,554,432 bytes, so a client cannot bring
> the snapshot to the 1.6 GB below. Both limits are asked by `room`, of the state that a bundle would
> leave, and by neither `apply` nor `restore`.

Every definition in force is in the snapshot that each segment begins with, so their number has to
be bounded. At 250 bytes each:

| Limit | Definitions in each snapshot | Beside a 64 MiB segment |
|---|---|---|
| 10,000 | 2.5 MB | 4% |
| 100,000 (chosen) | 25 MB | 37% |

- **10,000.** Cheap, but one check for each of a shard's services or devices can be more.
- **No limit.** A client in a loop fills every segment with definitions.
- **100,000 (chosen).** Cost: with definitions of the greatest size, 16,384 bytes, the snapshot
  would be 1.6 GB. Measured to be too slow to write, the number comes down.

`define` asks for the limit, of a new name only; a redefinition adds none. `apply` and `restore`
never ask. Otherwise a release with a lower limit could not read a log written under the higher
one. A shard over the limit keeps its checks, and each can be redefined or removed.

A definition that is both invalid and over the limit is refused as invalid. That is the fault its
sender can mend, and it stays when there is room again.

### What a start with many checks costs

> Amended 2026-12-27 by [0087](0087-a-bundle-of-reported-facts-is-one-record.md): in the log a first
> definition and a removal each take 5 bytes more than below, a definition that replaces another 13,
> if alone in the record. A start fills records of 64 KiB, so the writes and fsyncs below, one of each
> file for a fact, are now one of the log for a record, and one or two of the audit: for 1,000
> definitions of 166 bytes, 3 and 5 in place of 1,000 and 1,000. A first start with 100,000 checks of
> 250 bytes makes 1,169 fsyncs for them, not 200,000.

Counted on a disk medium, with definitions of 166 bytes, for 1, 100 and 1,000 checks. The counts
stay in proportion. Fsyncs are those of files; a start syncs its directories 3 times more, or 6
where it makes the files. No check raises in these:

| A start | Writes | Fsyncs | Log, bytes per check | Audit, bytes per check |
|---|---|---|---|---|
| with the checks in force | 0 | 3 | 0 | 0 |
| on an empty directory, that makes the files and defines n checks | 2n + 6 | 2n + 10 | 194 | 208 |
| on a log that has none, that defines n checks | 2n | 2n + 3 | 194 | 208 |
| that gives n checks another version | 2n | 2n + 3 | 194 | 259 |
| that removes n checks | 2n | 2n + 3 | 64 | 69 |

A check that raises as it comes costs one write and one fsync more, its `CheckQuarantined`: the
audit gets it in one write with the definition.

Each fact is a record and an audit entry, each written and synced by itself. So a first start with
100,000 checks makes 200,000 fsyncs, and `ingest` serves nobody until they are done. That stays so
until definitions that arrive together share one. Accepted: a first start pays it, and one that
changes many checks; every other start writes nothing.

The steps of the program stay in proportion to the checks too. At 100,000 checks a walk over all
of them for each fact would be 10,000,000,000 steps, so none is made: not at a definition, a
removal or a quarantine, live or at a replay. For that the store keeps the few projections that are
no Observer in a list of their own, finds a check by its identity, and leaves a quarantined check in
the routes of its series, where each sample passes it by. `Problems` keeps the open quarantines by
the check's name.

### A quarantine comes right after the definition it is about

> Amended 2026-12-27 by [0087](0087-a-bundle-of-reported-facts-is-one-record.md): right after the
> record that has the definition, with the other quarantines of that record, in the order of its
> facts, and before the next record. The write of the audit is for the whole record. The reasons
> below are the same, for a record in place of a definition.

A check that is new in the config can raise on a sample of the hot tail as it warms up. The start
then has two facts to write, its `CheckDefined` and its `CheckQuarantined`. What a definition
announces is in no fact: each start works it out anew. The audit takes nothing at an LSN that it
has passed. So if the audit holds the definition without the quarantine, the power is cut, and the
check does not raise at the next start, `ingest` owes an alert at the definition's LSN that
`deliver` and `query` never hear of.

- **The quarantine first,** as when one config record listed the checks. The log and the audit are
  read in order, so a problem would name a check that nothing has defined yet.
- **All the quarantines after all the definitions.** A cut in any write between leaves that alert,
  and with n checks there are up to 2(n - 1) of them.
- **Each right after its definition, and one write of the audit for the two.** A cut before the
  quarantine leaves the definition in the log and not in the audit. The next start audits it to
  catch up. If the check raises there too, a second cut, after that audit and before the
  quarantine, leaves the alert after all.
- **The same, and at the catch-up the quarantine before the audit (chosen).** The audit never holds a
  definition without the quarantine that the same start found for it. If the cut left no quarantine,
  the next start decides by what it meets: the check raises and is quarantined, or it is well and
  its alerts are announced. Cost: a check that raised once and is well after the cut leaves no
  trace of it. And a quarantine too large for a record stops every start until its check leaves the
  config, as its definition is written by then.

A check whose definition was in force before, and that raises in the replay, is quarantined after
the start's definitions. Its definition was audited by an earlier start, with what it announced.

One way to such an alert is left, and no check raises in it. A start audits the definition that a
cut kept from the audit, but does not have it in its config, so it audits it with no alert, and is
cut too; a later start has it again (`docs/gotchas.md`, "What `ingest` owes is not always what its
audit says, in three cases"). Decided: not repaired here. It needs two cuts at certain writes and a
config that comes back, and it goes when a start builds its checks from the definitions in the log.
The option was to write the start's own facts before the catch-up. Cost accepted: until then that
one alert is told to nobody, and `/status` is 503 once it has been owed for 60 seconds.

### An announcement's cause is the definition

A definition announces the alerts that fire where the check's warm-up ended, and an ok where the
receivers were last told firing. No sample decided them, so their cause is `Cause.CHECK_DEFINED`,
stored as `check_defined` with code 1. It was `config`, which names where a check comes from and
not the fact that decided. The pages say `defined check`.

### The audit's entry has a time

Kind 1, the removed check, begins with AT: `AT i64, CHECK str, VERSION str`. Two facts give it,
each with its own `at`:

- a `CheckRemoved`;
- a `CheckDefined` that gives a name another version, for the version it ends.

The time is always the fact's, never the clock of whoever writes the entry. An entry that a crash
kept back is derived again at the next start, and has to come out the same.

- **A new kind for `CheckRemoved`.** Every reader of the audit would have two entries for one thing:
  a check was removed, and its alerts are closed.
- **One kind (chosen).** The cited LSN is not in the entry, as the closing by a definition has none. The
  definitions are entries themselves, so the one a removal ended is the last one of its name
  before it.

The entry came with audit format 4. An audit of another format is refused by its number (ADR 0031).

### What the pages show

The pages, the JSON answers and `explain` tell a check by these two facts.

| Row | Holds |
|---|---|
| `check_defined` | the `identity` defined; `change`, null or `{from, to, difference, note}`; `again` |
| `check_removed` | the `identity` removed |

Both have the head of every row (`lsn`, `at`, `clock`, `position`, and in an alert's evidence
`role`), with the time of the fact by the wall clock. A changed threshold reads:

```json
{
  "from": "hot@fd981b52d3db3b2d",
  "to": "hot@a7bd412dd97dd2a3",
  "difference": [
    {
      "key": "threshold",
      "before": 0.9,
      "after": 0.8,
      "absent": null
    }
  ],
  "note": null
}
```

- **`change` is what the definition did to the version that ran.** It is null for a check's first
  definition and for one after a removal, where no version ran. `again` is true for a definition
  that the check had before it was removed. A removed check that gets a version it never had reads
  as a first definition does, null and false: the removal above it in the list says the rest.
  Compared with the version before the
  gap, a check that stood removed for a month would read as edited.
- **One edit is one row.** The audit has a removed-check entry for the version that a definition
  replaced as well, because its alerts are closed there. Options: a row for it (the check reads as
  removed and defined at one moment, which never happened), or its telling left to the definition
  (chosen). Which of the two an entry is follows from what else stands at its LSN.
- **What closed an alert is worded by the fact that did it:** `sample`, `defined check`,
  `dropped series`, `removed check`. The first word of `defined check` is the name of the role that
  a removal cites.
- **What closed an alert in wall time stands, on the page, at the last sample of the alert's group
  before it in the log**, or at the data-time fact before it when that is later. A quarantine on no
  sample does too. (Amended 2026-12-27: only a sample from the alert's opening on counts, by the log's
  order. An older one of a series whose clock is ahead kept the alert on, on the page, past its last
  sample. It takes one more read of a segment, up to the opening. The answer kept is still one time: one for each
  series of the group took 0.9 MB for each fact at 10,000 series. So a segment is read again when two
  facts ask what was before the same opening.) An alert that fires steadily has no fact for as long as it does: by the facts alone
  it ended where it opened. Options: the fact's own time (another clock), an LSN kept with every
  sample in memory (half as much again for the hot tail), or a read of one segment by the log's order
  when the page is asked for, its answer kept (chosen). Cost: the picture changes when retention
  deletes the sample, and the first page of such an alert waits for that read. With the closing in
  the middle of a 64 MiB segment of 100 series, a `.seg` gave 13,271 records and 33.4 MB (8 MiB:
  1,666 records, 4.18 MB). A `.col` is read and expanded whole, wherever the closing is: 9 records
  and 39.6 kB of the file (the values were constant, so real ones take more), but every sample of
  the segment is decoded, which takes the reference several times as long as the half `.seg`.
  Accepted: it is paid once per closing while the answer is kept, for few alerts. A cheaper reader
  would walk only the frame of the `.col`, count the series' samples before the closing, and decode
  the one block that holds the last of them. That is a second reader of the format, worth it if
  such pages are opened often.
- **The view keeps lives by name** (`CheckLives`), so a check removed and defined again is one
  check with two lives.

## Consequences

- "Until when was this rule in force" is answered by a fact with a time and a cause.
- An older data directory is refused by its audit's number, untouched. No reader of the older
  formats is kept (ADR 0042).
- `gregoreo verify` may print lines after its first one without `--config` too. A script that reads
  the first line is not affected.
- A removal reaches the projections a definition reaches: neither an observer nor a check.
- Reading a log keeps the name and version of each `CheckDefined` it met, in memory, until it
  ends.

## Amended 2026-12-27: a definition announces nothing

"An announcement's cause is the definition" is of the past: no store announces an alert any more (ADR
[0089](0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md)). The cause is gone from the formats, and its code, 1, is given to no other. A quarantine still comes right after the
record with the definition it is about, now for one reason: the audit must not show a check defined and
be silent that it was out.

The alert that was owed for ever after two cuts and a config that came back cannot arise. A definition
decides the same whichever start reads it.
