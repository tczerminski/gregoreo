# 89. Checks come only through the port, and judge from their definition on

- Status: Accepted; amended 2026-12-28 by [0090](0090-checks-are-defined-with-a-command.md): the command
  that reports checks exists; amended 2026-12-28: a bundle brings at most 1,000,000 pairs of a check
  and a series
- Date: 2026-12-27
- Amends: [0026](0026-config-from-the-repo-identity-and-config-applied.md) (no config has a check,
  and one that comes announces nothing), [0027](0027-snapshot-at-the-start-of-each-segment.md) (no LSN of a closing in
  the snapshot), [0028](0028-a-check-is-one-alert.md) (no alert opens at a definition, and one is
  open only under a definition in force),
  [0031](0031-audit-log.md) (audit format 7),
  [0040](0040-compacted-segments.md) ("The hot tail": checks do not warm up),
  [0042](0042-local-recovery.md) (a start's checks come from the log, and `verify` takes no config),
  [0045](0045-query-process-and-explain.md) (an alert is shown with one definition, by the LSN of
  its fact), [0049](0049-decisions-are-facts-in-the-wal.md) (which decisions a replay compares),
  [0056](0056-evaluation-semantics-number.md) (what a bump does to an open alert),
  [0061](0061-one-word-per-state-one-colour-per-word.md) (versions have no hues),
  [0067](0067-facts-form-a-causal-dag.md) (no announcement, so no cause of one),
  [0069](0069-dead-code-is-a-gate.md) (what `subscribe` is kept for),
  [0081](0081-compose-runs-a-container-per-process.md) (what a missing `./config` leaves out),
  [0085](0085-a-checks-definition-is-a-fact.md) (a start defines nothing),
  [0086](0086-a-checks-removal-is-a-fact-that-cites-its-definition.md) ("An announcement's cause is
  the definition", and a start removes nothing),
  [0087](0087-a-bundle-of-reported-facts-is-one-record.md) (a start writes no bundle), [0088](0088-the-port-takes-bundles-and-no-fact-is-accepted-twice.md) (alerts of
  two definitions with one version are told apart)
- Builds on: [0085](0085-a-checks-definition-is-a-fact.md) (a definition is a fact, whole),
  [0087](0087-a-bundle-of-reported-facts-is-one-record.md),
  [0088](0088-the-port-takes-bundles-and-no-fact-is-accepted-twice.md) (a client reports definitions
  as a bundle)

## Context

A definition of a check is a fact in the log. Yet a start took its checks from the config, and only
compared them with the log. Two things did not fit.

**What a definition decided depended on who read it.** A check that came was given the samples of the
hot tail (its *warm-up*), what it decided there was dropped, and its definition announced the alerts that
fired at the end. That was worked out from the check object the config gave. A start with another
config had no such object. Take `cpu{host=a}` at 1.0, and `b` with a threshold of 0.5:

1. A start defines `b` at 0.5 and is cut before the audit has it.
2. A start whose config has `b` at 0.7 catches the audit up. It has no `b` at 0.5, so it writes the
   definition and no alert, and is cut too.
3. A start with 0.5 again owes the alert at that definition's LSN, which the audit has passed.
   `ingest` owed it for ever, and nobody was told.

**A warm-up is too long for a running shard.** Checks are to come through the ingest port, while samples
do. `ingest` has one thread (ADR [0072](0072-ingest-has-one-thread.md)), and its clients wait 10
seconds for an acknowledgement. One pass over a full hot tail, two segments of 64 MiB with 5.4 million
samples, took 17.7 s, and 18.4 s in an earlier run; 6.4 s for a check that matches nothing.

What a warm-up gave was no promise either. The hot tail is two segments by size: minutes on a busy
shard, days on a quiet one. Whether a check with a debounce of ten minutes fired at once depended on
how much its neighbours wrote.

## Decision

**A check judges from its definition on.** It begins where its `CheckDefined` stands in the log. It
follows each live series that its matcher takes, each in the phase `ok` with nothing seen. It is given no
sample from before its definition, neither the hot tail's nor the newest one the registry holds. Its first
decision is made by the first sample written after the definition, and is an ordinary decision of that
sample: in its record, with the cause `sample`.

**A definition decides one thing:** the closing of the version it replaces, if there is one. Nothing is
announced, so a definition is no cause of an alert: a decision's cause is `sample` or
`series_dropped`, and nothing else.

### What a user sees

| Case | Before | Now |
|---|---|---|
| a new check, no debounce, a series over the threshold | fires at the definition | fires at the next sample of the series, one scrape later |
| a new check with a debounce of ten minutes, a series over the threshold for an hour | at once if the hot tail held ten minutes, else later | after ten minutes of data |
| the threshold changed under an open alert, no debounce | closed, and a new alert at the definition | closed at the definition, and a new alert at the next sample |
| the same with a debounce | closed, and a new alert at once if the hot tail held enough | closed, then a gap as long as the debounce, then a new alert: a second page |

The last row is the price. An edit of a check with a long debounce, while its alert is open, tells the
receiver "closed" and is silent until the debounce has passed again.

### An alert has one definition, and is shown with it

An alert opens at a sample, judged by the definition in force there, and a definition of another
version closes it. So one definition decided all of it. `query` keeps each definition by the LSN of
its `CheckDefined`, and an episode the LSN of the one it opened under. Its page, its answer
(`definition`, one object) and `explain` show that one.

| Option | For | Against |
|---|---|---|
| definitions by identity, as they were | no LSN to keep | a version is 64 bits of a hash. When a check that ended is defined again by other bytes of the same version, its earlier alerts stand under the later rule |
| a map of every definition that a decision names | an alert may go on under another version | none does any more, so the map has one entry |
| one, by its LSN (chosen) | an alert is never shown under a rule that did not decide it | two lives with the same bytes are held twice |

What drew several versions inside one alert is gone from the pages: the lane of versions in the time
strip, a threshold line for each version, the names of the changes. A redefinition is seen as what
it is: the end of one alert, closed by `defined check`, and perhaps another alert after it.

An alert whose definition the audit does not hold is shown with none, and the page says so. A definition counts as *defined again* only when its bytes are the same.

The diagrams of an alert's page fold its samples again, and they take none that was written before
the definition. Its check has seen none of them: folded, they would begin a wait that nobody waited.
They take none from after the definition's end either, nor from while the check was out (ADR
[0045](0045-query-process-and-explain.md)).
What was before is told by the order of the log, at the cost of one segment read for each definition and
series shown. The option was the wall time of the definition against the samples' own: a sender's
clock may be hours off.

### An alert is open only under a definition in force

`OpenAlerts` in `ingest` holds the state each alert was last decided to be in. It counts what is
decided or delivered only if a definition of that identity is in force and the LSN is not below that
definition's. When a definition ends, all that was held of it goes.

Before, it kept the LSN of the closing of every identity that ever ended, in memory and in each
snapshot, to know a decision that came late. While checks changed at a start alone that was little.
Through the port a client ends an identity with every change of a threshold: 60 rounds of
redefining 200 checks left 11,800 of them, some 30 bytes each.

| Option | For | Against |
|---|---|---|
| the LSN of each closing, as it was | needs nothing else | grows for good; two shards that behave the same have different snapshots |
| the same, forgotten after a time or a number | bounded | a number to choose, and past it a late delivery opens an alert that nothing closes |
| the LSN of the definition in force (chosen) | already held, and in the snapshot; the state is as large as the checks in force need | a lookup for each decision and delivery |

A snapshot with an alert of an identity not in force, from before its definition, or from the
snapshot's own LSN on, is refused by the writer and by the reader.

### The formats lose the cause

Audit format 7 and snapshot version 11 have no `check_defined` as a cause of an alert. It had the code 1. That
code is refused as any unknown one and is never given to another cause, so no reader can take an old
announcement for something else. The option was to keep a cause that nothing makes: every reader
would have to say what it means, and no test with a real log could reach it. A log of an older format
is refused by its number (ADR 0042). Version 11 also has no closings beside the alerts.

### The options

| Option | For | Against |
|---|---|---|
| the warm-up as it was | an edited check fires again at once | 17.7 s in which `ingest` serves nobody; depends on where segments rolled |
| the warm-up in slices, between the frames of the port | the same, and nobody waits | a third long-running state in `ingest`; begun anew at each roll, so on a shard that fills a segment sooner than the pass ends the check never comes |
| the newest sample of each series, which the registry holds, as a first step | no read of the log; a check with no debounce fires at the definition | not the same live and at a replay (below); opens an alert on a sample of any age; counts a duration from a sample older than the check; keeps the announcement, a decision that is in the audit alone |
| from the definition on (chosen) | no read; the same on every path; each alert has its sample | the four cases above |

**Why the registry's newest sample is not the same on every path.** A start evicts by the wall clock: a
series whose newest sample is older than the TTL then holds none. A check defined after that start would
find nothing. A later replay of the same definition seeds the registry from the snapshot, where the
sample still is, and would find it. The *set* of live series at an LSN is the same on every path, as
definitions and drops of series are facts, and that set is all a check takes.

Cost of a beginning: finding the series that the matcher takes, which walks those of its rarest label, one
step for each pair of the new check and a series it takes, and no byte read from the log.

### The life of a check

A `CheckDefined` begins a *life*, and the fact that ends the definition (`CheckRemoved`, or the
`CheckDefined` of another version) ends it. One life has one `Check` object, built from the bytes of the
definition (`check_of`). The same bytes defined again after a removal are a second life, which knows
nothing of the first. `Lives` in `gregoreo/ingest/application/lives.py` holds them.

A replay gives a life what it had live:

- One that begins in what is replayed is built where its definition stands.
- One in force at the newest snapshot waits for that snapshot and takes its section there. All before
  would only give the section again.
- One that began before the hot tail and ended before the newest snapshot takes its section in the first
  snapshot, and runs to its end. So the decisions recorded there are compared with what it decides
  again, which had not been possible: the config no longer had the check.

A check in force at a snapshot with no section there, and with no quarantine among the snapshot's
problems that says why, is damage. The
log is refused (`WALCorrupted`), naming the check and the snapshot. Options were to run it from the snapshot on
with nothing seen (an alert it held open would close without a word), not to run it (a check that
silently does nothing) or this.

A mismatch in a life that has ended writes no fact. It is no problem of today, and there is
nothing left to take out.

### No config has a check, and a start changes none

What runs is what the log says. A definition or a removal enters the log through the ingest port alone,
in a bundle, and a start writes neither. `ingest`'s config holds the shard's settings.

| Option | For | Against |
|---|---|---|
| the config beside the port, as while this was built | a check in git runs after a restart, with no client | two writers: a start removed what a client had defined, and brought back what it had removed |
| the config for a fresh shard alone | a first start with checks | the same files say something once and nothing later |
| the port alone (chosen) | one way in, judged one way; a restart changes nothing | a shard has no check until a client defines one, and a config repo needs a client to bring it there |

A config directory with anything by the name `checks` is refused (exit 2), before `shard.json` is read
and before the data directory is touched. Passed over, it would hold checks that somebody takes to run.
An empty directory is refused too: one rule, with nothing read to apply it. The refusal names the
command to use.

What only a start's own changes needed is gone with them: the facts worked out from a config, the refusal
of a start for too many checks, several records for what one record cannot hold, and the `source` of a
definition in the answers, which could only say `config`. Nothing says who reported a definition.

The definitions in force may hold bytes that this release cannot run, written by another one. Such a
check is quarantined at its definition (`InvalidDefinition`), once, and seen at `/status`. The others run.

`gregoreo verify` needs no config to restore the sections: the definitions are in the log. It took
`--config` for nothing else, so the option is gone, and with it the case of a report on sections that nobody
restored.

### A bundle at run time

`TimeSeriesStore.report_bundle` takes a client's bundle on a running store. In this order, on the one
thread:

1. **It is judged** (ADR 0088), against the log's end. The clock is read once, for the time of all its
   facts. Then comes what only the log knows: whether one record holds the facts to be written (12, at
   the place of the first report with no room). Last the pairs of a check and a series that it would bring
   are counted (18, "At most 1,000,000 pairs a bundle" below). A refused bundle ends here. Nothing was
   changed, in memory or on the medium, and no check was built.
2. **One record, one sync** (ADR 0087). A crash before the end of it leaves nothing of the bundle.
3. **Each fact is applied**, in the client's order: the life it ends is over, with a closing at its own
   LSN, and the life it defines begins. A check that raises as it begins adds its `CheckQuarantined`,
   a record of the log with a sync of its own.
4. **One audit** of the facts, the closings and those quarantines, in several records if it is over
   65,535 bytes, each synced.
5. **The answer**: for each report the LSN of the fact that holds. A removal of what is not in force
   has no fact and answers 0.

A bundle in which nothing is new does only the first and the last, with no read and no write.

A client's stream hands the bundle over in its place among the frames, and the answer goes out after
the fourth step, with the news of the state before it. An error on the way is not caught: the record
may be durable by then and memory behind it. The process ends with no answer (ADR
[0072](0072-ingest-has-one-thread.md)), and the same bundle reported again is not written twice: each
definition gets the LSN it was written at, and each removal 0, if nobody changed them since.

**One way for a life to begin.** A replay and a bundle apply a fact by the same code (`_change`), so
what a bundle does live is what every later start does again. What differs is around it: a start owes
everything at its end, a bundle owes its closings at once.

| What was open | The options | Decided |
|---|---|---|
| when a check is built | before the record, so that one that cannot be built refuses the bundle; after the sync | after. What a check does as it begins depends on the release and on the machine, and a replay has to meet it anyway. The definition itself was judged by `check_of` before |
| a check that raises as it begins | refuse the bundle, which is durable by then; take the fact back with another one; accept it, with the check out | accept. It is a problem like any quarantine, at `/status` and in the audit, and the other checks of the bundle run |
| a bundle that fills the segment | roll at its end, as a batch does; leave that to the next batch | leave it, as a report of deliveries does. Cost: the segment is longer by every bundle until the next batch. A shard that gets no samples meanwhile neither rolls nor runs retention, and a start replays all of it |
| a bundle too large for a record | several records; refuse | refuse. "As a whole" is what its client was promised |

**What it costs** is one step for each pair of a new check and a live series that it takes, and the finding of
those series through the registry's index of label pairs. A matcher
walks the series that have its rarest label, and asks for each whether it has the others, also when it takes
none of them. The other series cost nothing, and the log is not read. The seconds are internal
(ADR [0046](0046-measure-what-transfers.md)); the rows are in
[checks-cost.md](../bench/checks-cost.md):

| A bundle of | on a shard with | Pairs | Seconds |
|---|---:|---:|---:|
| one check that takes every series | 100,000 series | 100,000 | 0.44 |
| 257 checks that take one series each | 100,000 series | 257 | 0.03 |
| 100 checks that take every series each | 10,000 series | 1,000,000 | 3.7 |
| 257 checks that take every series each, before the bound below | 10,000 series | 2,570,000 | 7.9 |
| 362 checks of six labels that take none | 10,000 series | 0 | 1.9 |
| the same | 100,000 series | 0 | 21.7 |
| 440 checks | 10,000 series | 1,000,000 | 4.8 |
| the same | 100,000 series | 1,000,000 | 17.2 |

A pair costs after that too: 35 bytes in every later snapshot, also when no sample of the series was
seen, and some 270 bytes of memory (internal, as the seconds are). After the 1,000,000 pairs each segment
begins with a snapshot of 35.4 MB.

**A start pays for it again.** It replays the hot tail, and with it each bundle there: every check that was
defined is built and told of its series, though it was removed since. After one, two and three rounds of
defining and removing 100 checks over 10,000 series a start took 6.1, 11.6 and 17.9 s (internal numbers).
A round costs nothing more once its segment has left the hot tail. The option was to look ahead and
build only what lasts. But the decisions of a life that ended are compared too, and that takes the check.

### At most 1,000,000 pairs a bundle

Decided 2026-12-28. A bundle whose definitions would bring more pairs of a check and a live series
is refused with 18 before anything is written, at the place of the first report with which the sum passes the
bound (`MAX_NEW_PAIRS` in `gregoreo/ingest/application/bundles.py`).

Until then nothing bounded the last row above. Other runs of it took up to 14.1 s, and a client waits ten.
Its memory grew by 663 MiB. On a host without that much to spare `ingest` is killed after the bundle is
durable, and again at every start, as the replay comes before anything could remove the checks.

| Option | For | Against |
|---|---|---|
| none, as it was | whether a bundle passes does not depend on the series there happen to be | one bundle can end a shard for good |
| a bound of all the pairs a shard has | bounds the memory itself | a sample of a new series would have to be refused for the checks there are |
| the client divides the bundle | nothing is refused | the client does not know the series, and "as a whole" is what it was promised |
| a bound of the pairs that one bundle brings (chosen) | asked before the write, of the author, who can mend it | the costs below |

**It bounds the pairs, and not the whole cost.** The memory goes with the pairs. The time also goes
with the finding of the series, which no bound counts. A million pairs took 3.4 to 4.5 s and 259 MiB with 100
checks over 10,000 series, 7.3 s with one check of 1,000,000 series, and 17.2 s with 440 checks over 100,000 (internal
numbers).

- **What counts** is what is to be built: each definition to be written, with the live series that its matcher takes
  as the bundle is judged. What is so already brings none, so a repeat after a lost answer is
  accepted however many series came since. A removal brings none and takes none off, and neither does the
  definition that is replaced: the bound is of the work and not of what is left.
- **It is counted by the matching that builds** (`Lives.taken`, through the registry's index), and stops at the
  first definition past the bound. `Entities` knows no series, so it is asked beside it.
- **A replay does not ask.** A log whose series grew since, or that was written before the bound, starts as ever.

What the bound costs:

- **A check that takes more than 1,000,000 series cannot be defined on that shard at all.** Dividing the
  bundle does not help it, only a narrower matcher.
- **The same bundle may pass today and be refused tomorrow**, as series come.
- **The index is walked twice**, once to count and once to build. A bundle is rare, so nothing is kept from
  the first walk for the second.
- **Whoever is over both bounds is told twice**: first to divide the bundle for its bytes (12), then for its
  pairs. The option was to count the pairs first. But a matcher of labels that many series have, and none
  all together, brings no pair and still walks the series of its rarest label, so no bound of pairs ends
  that. 4,096 such checks over 100,000 series held the loop for 27.5 s, to be refused with 12
  after all. What a record holds is worked out from the sizes alone.

**What stays** is the walk where one record holds the bundle. 362 checks of six labels, each common and never
all together, bring 0 pairs, are accepted, and take 1.9 s over 10,000 series and 21.7 s over 100,000 (internal
numbers). So on a large shard a bundle within every bound can hold `ingest` for longer than the ten seconds of
a client, which then does not know the outcome. Accepted: the time grows with the series and the
definitions, one record bounds the definitions, and the bound of pairs is there for the memory and the building.

**Still not bounded:** several bundles one after another, and series that come after the definitions.
Samples are taken in between such bundles, but the memory adds up.

### `subscribe` is for plain projections

A check given to a running store was defined by no fact, so nothing could end it, and the audit never held what
it decided. `subscribe`, and the constructor's `projections`, now refuse whatever decides. A plain
projection still warms up from the hot tail: it decides nothing, so nobody is told anything twice.

### `EVALUATION_SEMANTICS` stays 1

The number guards a log written under one rule and replayed under another (ADR 0056). There is no such
log, as nothing is deployed (ADR 0042). The machine of a series decides as before; what changed is which samples
a check is given. Once logs are deployed, a change of this rule is a new number.

## Consequences

- What `ingest` owes and what the audit says is owed can differ in one case only, a check that
  breaks its contract at a drop of series ([gotchas](../gotchas.md)).
- Every alert that opens names the sample that opened it, in the log and in the audit.
- A release that raises `EVALUATION_SEMANTICS` can run no check of the log. Its first start quarantines
  every one of them, and what is open stays open. A client that defines a check anew closes its alerts,
  and each opens again at its series' next sample, or after its debounce.
- A fresh shard runs no check, and `ingest` does not say so. The status page does ("no checks yet").
- A check that raises at a start is always put out: the labels of a series are bounded at the port, so
  that its quarantine fits a record (ADR
  [0088](0088-the-port-takes-bundles-and-no-fact-is-accepted-twice.md)).
- **Too many checks opening at one sample refuse it, for as long as the series stays above.** A sample and
  what it decides are one record of at most 65,535 bytes (ADR 0049). A phase change takes 45 + n bytes and
  an alert change 33 + n + 4, for a check's name of n bytes. With names of 7 bytes, 682 checks that
  open at one sample of one series fit, and 683 do not. The sample is refused
  (`TooLargeForTheLog`) and what it decided is undone. So the next one above decides the same and is refused too, until
  one comes below. This is older than this decision, for a series that crosses from below. Now it can
  also follow a definition, or a release with a new number, where the series stands above already. What to do about it is open
  ([gotchas](../../gregoreo/ingest/docs/gotchas.md#many-checks-that-open-at-one-sample-can-refuse-every-sample-of-its-series)).
- One check that takes more than 1,000,000 series cannot be defined.
- Bundles one after another, and series that come after the definitions, are not bounded: neither the memory
  they add up to, nor the time a start takes to apply again the bundles in the hot tail.
- A bundle within every bound may hold `ingest` for longer than its client waits.
- A series with no new sample opens nothing for a new check, however far over the threshold it stands.
- An alert's page and answer show one definition, also when two of one version were in force one after
  the other. An alert that a definition closed does not say on its strip which version came next. Its
  timeline does, in the definition's row.
