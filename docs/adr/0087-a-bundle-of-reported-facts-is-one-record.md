# 87. A bundle of reported facts is one record

- Status: Accepted; amended 2026-12-28 by
  [0089](0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md): a start writes
  no bundle, a client alone reports them
- Date: 2026-12-27
- Amends: [0085](0085-a-checks-definition-is-a-fact.md) (the record of a definition, a second
  signature, and a sync for each fact of a start),
  [0086](0086-a-checks-removal-is-a-fact-that-cites-its-definition.md) (the record of a removal, what a definition cites, and how a start writes),
  [0026](0026-config-from-the-repo-identity-and-config-applied.md) (what a start's changes cost),
  [0038](0038-problems-are-facts.md) (where a start writes a missing quarantine),
  [0031](0031-audit-log.md) (format 6),
  [0027](0027-snapshot-at-the-start-of-each-segment.md) (the snapshot, version 10), [0067](0067-facts-form-a-causal-dag.md) (a fact with two
  signatures)
- Builds on: [0003](0003-sync-every-record-and-torn-tail-recovery.md) (a torn tail is cut),
  [0013](0013-group-commit-one-record-per-batch.md) (a batch is one record)

## Context

A check's definition and its removal had a record each, types 29 and 30. Two things did not fit:

- **Decisions that belong together had nothing that holds them together.** Planned: a client
  sends several reports at once through the ingest port, such as the 40 checks of one service, and
  they are accepted or refused as a whole. Written as 40 records, a power cut after the 17th leaves
  17 of them in force. "As a whole" would then be untrue exactly when it matters.
- **A definition that took the place of another did not say so.** A removal cites the definition
  it ends, by its LSN. A redefinition ends one too, and cited nothing. So a log whose redefinition
  was decided against another definition than the one in force could not be told from a sound one.

## Decision

Decided: facts reported together, a **bundle**, are one record of the log, `BUNDLE` (31), and a
definition that replaces another cites it.

### One record

| Option | For | Against |
|---|---|---|
| a record for each fact, and one that closes the bundle | no limit on a bundle's size | every reader of the log (a start, `query`, `compact`, `verify`) has to know what an unfinished bundle is and leave it out; and with one sync for several records a crash can leave a sound record behind a torn one, which a start calls corruption |
| one record (chosen) | one CRC: a torn record is cut as any torn tail, and no reader ever sees half a bundle; one write and one sync | at most 65,536 bytes |

What fits: n first definitions of d bytes take 12 + n × (d + 4) bytes. So 257 definitions of
250 bytes, or 3 of the greatest, 16,384 bytes. A bundle over that is refused by the number of
the first fact that has no room (`TooLargeForTheLog`), and nothing is written. It is never
divided in silence, as that would give up "as a whole".

The payload:

| Field | Type | |
|---|---|---|
| AT | `i64` | `ingest`'s wall clock, one for the bundle, evidence only |
| COUNT | `u32` | how many facts, at least 1 |
| facts | COUNT times | KIND `u8`, SIGNATURE `u8`, one distance `u64` for each role, then the content |

| KIND | Fact | Content |
|---|---|---|
| 1 | `CheckDefined` | LENGTH `u16`, the canonical definition |
| 2 | `CheckRemoved` | CHECK `str`, VERSION `str` |

- **One type for all such facts, not one for each kind.** A bundle may mix them. The kinds are
  rows of one table (`BUNDLE_FACTS`), so the next ones, on-call schedules and policies, bring a row
  and no record.
- **The types 29 and 30 are retired.** They are refused as unknown, and no other record gets the
  numbers. No reader of them is kept, as nothing is deployed (ADR
  [0042](0042-local-recovery.md)).

### A record has one fact about an entity at most

About a check, by its name: the kind of entity is that of `BUNDLE_FACTS`. The options were:

- **Any facts that the entity's lifecycle allows in their order.** A removal of `up` and a first
  definition of it, in one record, are then sound. Together they are a redefinition that says it
  replaced nothing, and they move the newest end, which a redefinition does not. And a bundle is
  judged as a whole: two facts about one entity need an order among them, and the second may have to
  cite an LSN that is not given yet.
- **One (chosen).** The writer refuses a second with `ValueError` and writes nothing, and a record that
  has one is damage (`WALCorrupted`), to a start and to `verify`. Both name the check. Cost: whoever
  wants both writes two bundles, and a crash between them leaves the first.

It can be loosened later and every log written still reads. The other could not be tightened once a
log holds such a record. A start is not touched: it has one fact about a name.

### A fact's LSN is that of its first byte

As for an entry of an `EVENTS` record. In a record at LSN 1000 the first fact is at 1029: 17 bytes
of header, 12 of AT and COUNT.

- **The record's LSN for every fact.** Two facts would share an identity, and a removal could not
  say which definition it ends.
- **The record's LSN and an index.** A second number that everything citing a fact has to carry.
- **The first byte (chosen).** Unique and ascending, with nothing added. Cost: a reader that looks
  up a cited LSN needs the record that it lies in.

The distance to a cited fact counts back from the citing fact, not from its record. It reaches back
before the record, and never past LSN 0.

So no fact cites another of its own bundle, as ADR 0067 asks of every reported fact (Decision 7,
the entry alone). A client learns a fact's LSN only from the answer to its bundle, so it cannot
cite one of the same bundle: such a citation is damage or a mistake. The other option was to
accept an earlier fact of the record. The rule can be loosened later and every log written still
reads; one that accepts could not be tightened.

### A definition cites the one it replaces

| Fact | The name is | Signature | Code | Roles |
|---|---|---|---|---|
| `CheckDefined` | `UNDEFINED` | `reported` | 0 | none |
| `CheckDefined` | `DEFINED` | `replacing` | 1 | `replaced`: the `CheckDefined` in force |
| `CheckRemoved` | `DEFINED` | `reported` | 0 | `defined`: the `CheckDefined` it ends |

The options were one signature whose role may be missing, or two signatures. Decided: two. ADR
0067 fixes the roles by the signature, so a role left out by mistake is a refusal, not another
meaning.

| When | What is checked of a cited LSN | If not |
|---|---|---|
| the record is written, and decoded | it is before the record and not below 0, one for each role of a known signature | `ValueError`, nothing written; `WALCorrupted` |
| the log is read | a `CheckDefined` of that name begins there; for a removal, of that version too | `WALCorrupted`, naming the identity and the LSN |
| the log is read, the LSN is below the first segment read | nothing: accepted, and `verify` prints a line | |
| the fact is applied | it is the definition in force; a first definition cites none | `IllegalFact`; a start and `verify` say `WALCorrupted` |

Example: `hot` is defined at 500 with threshold 60 and at 900 with 65. A definition with 70 that
cites 500 is refused by the start, though a definition of `hot` does begin there: whoever decided
it had not seen 65.

### What a definition replaced is kept with it

The definition in force, a snapshot's and the audit's entry are the whole fact: its LSN, what it
says and what it cites. So they are the same live, after a restart and from the audit, and the
question what a rule replaced has an answer once retention deleted the record.

- **Leave it in the log alone.** Every definition keeps the bytes it had. Beyond retention nobody
  can say what was replaced, and a definition replayed differs from one restored.
- **Store the record's fact as it is.** One layout, but its distance counts back from a place in a
  record that whoever reads the audit does not have.
- **A stored form that cites by LSN (chosen).** Its own LSN stands beside it in both places. Cost: a
  definition has two layouts, in one module, and one that replaced another takes 8 bytes more in
  the audit and in every snapshot.

| Field of the stored form | Type | |
|---|---|---|
| SIGNATURE | `u8` | 0 `reported`, 1 `replacing` |
| AT | `i64` | |
| the LSN cited | `u64` | with SIGNATURE 1 alone; below the definition's own |
| LENGTH, DEFINITION | `u16`, bytes | |

A fact is ended once. So a snapshot is refused, by its writer and its reader, if a definition in it
replaced one that is in force there too, or that another one replaced, or the newest end; and the
audit if a version ends beside a definition that replaced nothing. The oldest snapshot retained and the
audit have no log before them to contradict them, so they are held to what they say themselves.

Two things are not looked for:

- **In the audit, a `replacing` definition with no version ended beside it.** The entries of one LSN are
  of one write, so it could be asked at the end of each. But a start writes such an audit itself. If
  the last writes of the audit were lost, the next start derives them again from the log. A definition
  from before the newest snapshot is audited then, but its closing only if the snapshot still owes it:
  one already delivered is in no place left to read. Refused, that audit would stop every later start.
- **In a snapshot, a newest end that lies inside its segment's header.** No fact lies there, and
  every later one is past it, so it refuses nothing it should accept.

A removal has no stored form. A snapshot holds what is in force, and the audit's entry of a removal is shared
with the version that another one ends (ADR 0086).

### The newest end

Decided: the shard knows the LSN of the last fact that ended an entity, 0 before the first. One
aggregate, `Entities`, moves it: each fact of a bundle passes it on its way to the lifecycle of its
entity, live and at a replay. A redefinition ends no entity and leaves it.

What it is for: planned, a client that reports a bundle says up to which LSN it read the log. What
is in force carries its LSN, so a definition that came later is seen. An entity that ended is
nowhere, so without this number a client that read before the removal of `hot` could define it again
and never learn that somebody had just removed it.

| Option | For | Against |
|---|---|---|
| each ended entity with its LSN | says exactly which one ended | grows for as long as the shard lives, in every snapshot |
| the newest LSN alone (chosen) | 8 bytes | a client that read before an end of something else has to read again, though nothing of its own changed |
| read it from the log when asked | nothing kept | retention deletes the record, and a start does not read older segments |

It came into the snapshot before anything asked for it; since then `Entities.judge` does, for each
bundle that a client reports (ADR [0088](0088-the-port-takes-bundles-and-no-fact-is-accepted-twice.md)).
The snapshot's version changed here anyway, and an end that is not kept cannot be found later. A snapshot
that says another newest end than the log is refused as corrupted, as one with other definitions
is. So is a removal at or below the newest end: the log hands its facts over in order.

### A start writes what its config changes as bundles

What a start changes was a record, and an audit, for each fact. The first start of 1,000 checks made
2,000 syncs, and nobody is served until they are done.

| Option | For | Against |
|---|---|---|
| a record for each fact (before) | one size of everything | a sync for each, and one more in the audit |
| one bundle, refused if it does not fit | the whole change or none of it | a shard could not begin with more than 257 checks of 250 bytes |
| as many records as hold them, a smaller fact taken ahead of a greater one with no room | now and then a record less | where a fact stands would depend on the sizes of the others |
| as many as hold them, filled in order (chosen) | the order of the log is that of the facts | a cut between two records leaves a part of the change |

Decided: the removals by name, then the definitions by name. Each record takes as many as fit, up to
the last of its 65,536 bytes, and the first that does not fit begins the next. A bundle is never
divided, but a start's changes are no bundle that somebody reported as a whole. Each beginning of
them is a state that the facts describe, and the next start writes the rest.

The log says how many fit (`fits`), as the bound is its layout's. It stops at the first that has no
room: sizing all that is left for each record would cost the square of the checks. No number of facts
bounds a record beside its bytes: the smallest fact takes 31, so there are at most 2,113.

For each record, before the next:

1. one write and one sync of the log;
2. its facts are applied in their order, each deciding at its own LSN as it is applied, as at a
   replay. The other way, to decide after the last, gives the same, as a start has one fact about a
   name;
3. the `CheckQuarantined` of each check of it that raised as it came, in the order of the facts, each
   a record;
4. one audit of the facts, what they decided and the quarantines. A write of over 65,535 bytes of
   entries is several records of the audit, each synced.

So the audit never holds a definition without its quarantine, as before (ADR 0086). The options for
the quarantines were after all records, where a cut before them leaves alerts that nobody is told
of, or here. Cost: a cut before the quarantines leaves the definitions of a whole record out of the
audit, not of one; the next start writes both, the quarantines first.

A check in force before, that raises in the replay, is quarantined after the last record, with a
write of the audit of its own.

Counted on a disk medium, with definitions of 250 bytes. Each write has its sync:

| A start that | Checks | Writes of the log | Writes of the audit | Before, of each |
|---|---:|---:|---:|---:|
| defines them | 1,000 | 4 | 7 | 1,000 |
| gives them another version | 1,000 | 4 | 8 | 1,000 |
| removes them | 1,000 | 1 | 1 | 1,000 |
| defines them | 100,000 | 390 | 779 | 100,000 |
| gives them another version | 100,000 | 400 | 800 | 100,000 |
| removes them | 100,000 | 55 | 110 | 100,000 |

## Consequences

- A definition alone in its record takes 5 bytes more than before (12 and 4 in place of 11), and
  8 more when it replaces another. A removal takes 5 more. In a bundle each fact after the first
  saves the 17 bytes of a header, the 12 of AT and COUNT, and a sync.
- The first start of 1,000 checks makes 11 syncs for them, not 2,000, and that of 100,000 makes
  1,169, not 200,000. A start with the checks in force still writes nothing.
- A cut start leaves whole records. A removal and a redefinition of one start that share a record
  are both in force or neither.
- The audit is of format 6 and the snapshot of version 10. A data directory with older ones is
  refused by its number, by a start and by `verify`, and left as it was. The numbers are needed for
  the records too: one of type 29 or 30 in an older segment is met by no start, as that reads the
  hot tail alone, so without them a start would go on and write.
- Every snapshot is 8 bytes longer, for the newest end.
- `append` takes no context any more: only a fact in a bundle cites others.
- Two facts about one entity, such as a definition and a removal of one check, take two bundles, in
  either order.
