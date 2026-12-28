# 88. The port takes bundles, and no fact is accepted twice

- Status: Accepted
- Date: 2026-12-27
- Amends: [0079](0079-the-ingest-port-is-a-stream-of-facts.md) (two more acknowledgements, a frame
  that is atomic, and what may be reported again),
  [0086](0086-a-checks-removal-is-a-fact-that-cites-its-definition.md) (what decides which fact a
  report becomes, and a second limit)
- Builds on: [0087](0087-a-bundle-of-reported-facts-is-one-record.md) (a bundle is one record, a
  definition cites the one it replaces, the newest end), [0067](0067-facts-form-a-causal-dag.md) (a
  fact names its causes), [0086](0086-a-checks-removal-is-a-fact-that-cites-its-definition.md) (a
  check's name has a lifecycle)

## Context

A fact is only what is in the WAL already. What a client sends is a **report**: `ingest` writes a fact
for it, or refuses it, or answers that it is so already.

Checks are to come through the ingest port, and after them the facts of on-call: schedules,
overrides, policies. The port was made for samples and deliveries. Two of its properties do not suit
a definition:

- **Each report is judged alone.** Forty checks of one service, one of them misspelled, would leave 39
  in force and a client that has to find out which.
- **What was not acknowledged is sent again.** For a sample that is safe, as the same series, time
  and value is a duplicate. For a definition it is not. A client defines `hot` with 65, and the answer
  is lost. Somebody sets 70. The client repeats its 65 and undoes that change, and nobody is told.

## Decision

The rule of the port: **observations come in a stream and each is judged alone; decisions come in a
bundle and pass together.** The author of a decision can mend a refused bundle, and its reports may
make sense only together. An observation has already happened, and its sender cannot mend it. Were a
request of 2,000 samples refused whole for one out of order, 1,999 would be lost, or the sender's
queue would stand still.

The bytes, and every rule in the order it is asked, are in
[port.md](../../gregoreo/facts/docs/port.md): BUNDLE, ACCEPTED, REFUSED, "How `ingest` judges a
bundle", "What a client does after a refused bundle, or none". This record says why.

### No fact is accepted twice

The rule in full: no report becomes a fact twice. A report names what it replaces: REPLACES, the LSN
of the fact in force that it replaces or ends, 0 for none. If another is in force, the report is
refused (15). That settles the example above: 65 was to replace the one at 500, and 70 stands at
1200.

It does not settle a first definition, which replaces nothing. `new` is defined at 900, the answer is
lost, and somebody removes it at 1200. The repeat again replaces nothing, which is true again, and
brings the removed check back.

| Option | For | Against |
|---|---|---|
| nothing | no more fields | a repeat brings a removed check back |
| remember every removal | says exactly which one ended | a table that grows for ever, 4 to 26 MB in each snapshot, or a rule for forgetting that becomes a part of the log's format; and again for each kind of on-call |
| ids of requests, remembered | the usual answer | state that says nothing about the domain, and has to be forgotten some day; a repeat after that is taken for new |
| the hash of the content alone | no field at all | 65, then 70, then 65 again is a real change, and looks like a repeat |
| READ_UP_TO alone, against the last fact about the entity | one field for the bundle | a report does not say what it replaces, and ADR 0067 wants that fact cited |
| REPLACES, and READ_UP_TO against the newest end (chosen) | eight bytes of state, no hole, the same for every kind | see below |

Decided: a bundle also says how far its client had read the log, READ_UP_TO, and a first definition
is refused (19) when anything ended after that. The state for it, the newest end, is in the snapshot
already (ADR 0087).

What it costs:

- **A first definition is refused for a removal that has nothing to do with it.** The client reads
  again. Definitions and removals are rare beside samples, so this is a second read now and then.
- **A removal sent again is answered with 0**, not with the LSN of the first one. That one is in the
  audit.

A repeat that asks for what is so already is accepted and not written: the same bytes in force, or a
removal of what is not there. So a client whose answer was lost gets a good one in the usual case.

**A client sends the identical bundle again**, never one made from a new reading. With a new
reading the repeat carries the LSNs of whatever others did meanwhile, and passes. After a refusal it
reads again, and goes on by itself only if nobody decided anything about the checks of the bundle.
Otherwise a person decides. The other way is "the last one wins", with more steps.

**A REPLACES beyond the end of the log fits nothing**, also where the same content is in force.
Accepted there once, the same bundle could meet a later fact at just that LSN and undo it.

### The rule stands once, for every kind of fact

- **In the lifecycle of each kind of entity.** A check's name would decide about its repeats, and a
  schedule about its own. Each new kind writes the rule again, and one that gets it wrong undoes
  somebody's change in silence.
- **Once, in `Entities.judge` (chosen).** It knows a kind of fact by its row in `BUNDLE_FACTS`, and
  asks the lifecycle of the entity for what only that knows: which entity a content is about, what is
  in force, whether it says the same, which event a report becomes, and whether there is room. Cost: a
  protocol of six methods between the two, `apply` included.

`judge` answers what is to be written, with what each fact will cite, or every refusal. It changes
nothing, so a write that fails afterwards leaves nothing to take back. Whether they fit one record is
not its question: that is the log's layout.

### A report that is not valid is refused before the rules, and is about no entity

A definition that no check can be built from, a removal that names no fact, and a definition of the
version in force with other bytes are refused (16) before any rule is asked. No REPLACES would make
them pass, so another fault told first would only cost the client a round. And what such a report
would do is not known, so a sound report beside it is not called the second about its entity (17).

- **The rules first, for what has a name.** Whether a sound neighbour got 17 then depended on how
  the other report was wrong, and one fault had two codes.
- **All of 16 first (chosen).** One place for it, `Lifecycle.entity`, and one sentence on the page.

A definition of semantics that this release does not implement is refused so too, also where it is in
force since an earlier release. It was accepted without a write before, as no news. But such a check is
quarantined (ADR [0056](0056-evaluation-semantics-number.md)), and "it is so already" would tell its
client that it runs.

Other bytes with the version in force: a version is 64 bits of a hash, so two definitions share one by accident once
in 2^64, and on purpose after less than a minute on a laptop. Written, the second would make a log
that never opens again, as a replay takes it for damage.

- **Compare the bytes in a replay too.** One fact would then end and begin the same identity.
  Closings go by identity, so nothing would tell the alerts of the one rule from those of the other.
- **A longer version.** A change of every format that holds one.
- **Refuse it before the write (chosen)**, on the port and at a start. Not covered: a definition that
  was in force and has ended is not held, so another one of its identity is taken.

That last case costs nothing in what is shown. The two rules are in force one after the other, with
the fact that ended the first between them, and the log and the audit hold the bytes of both. `query`
keeps a definition by the LSN of its fact, so each alert is shown under the rule that opened it (ADR
[0089](0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md)).

A removal of the empty name is judged like any other. No definition has that name, so what it asks for
is so already. A rule of its own would refuse what harms nobody.

### A bundle names its log

LSNs are places in one log. A data directory that is made again has a newest end of 0, and the same
checks defined in the same order get the same LSNs. An old bundle would then fit by accident.

| Option | For | Against |
|---|---|---|
| nothing, but refuse a READ_UP_TO beyond the end of the log | no field | it stops helping as soon as the new log is longer than the old READ_UP_TO, and a removed check comes back in silence |
| the id in the opening of the stream | sent once | changes the opening for the gateway and `deliver`, which have no use for it |
| `ingest` tells its id at the opening | the client keeps nothing | the client would echo it, and that says nothing of the log it had read |
| the id in each bundle, LOG_ID (chosen) | it comes from where READ_UP_TO does, the audit | 16 bytes a bundle |

Another log's id refuses the bundle before anything else is judged (20), but for a bundle of no
reports, which asks for nothing and is accepted. A READ_UP_TO beyond the end of the log is refused with
20 as well: it is all that shows a data directory put back from a copy, which keeps its id. In both
cases the log lacks what the client read, and the client does the same: nothing it has read holds, and
it does not report again by itself. The option was 19, with the newest end for the client to compare
with its READ_UP_TO. Then one code had two cures, and a client that did not compare read again and
again. The text says which of the two it was.

### Judged against the log before the bundle, limits against the log after it

- **At most one report about an entity** (17). Two would need an order between them, and the second an
  LSN that is not given yet.
- **What a report replaces is judged against the state before the bundle**, so the order of the
  reports does not matter for it.
- **The limits are judged against the state the bundle would leave**: 100,000 checks, and 33,554,432
  bytes of all definitions in force. The count alone would let a snapshot reach 1.6 GB. So at the
  limit one check can be exchanged for another in one bundle, in either order.
- **A limit refuses only a bundle that leaves more than there was.** A log written under a higher
  limit is still read (ADR 0086 asks no limit at a replay), and there a definition must still be
  allowed to become shorter.
- **What makes room is counted first**, a removal or a shorter definition, wherever it stands in the
  bundle. Then the others are counted in their order, and the first past the limit is named. Counted
  strictly in order, a definition before the removal that makes its room would be refused, and the
  order of the reports would decide. What makes room is so never the one at fault.
- **The pairs of a check and a series that the bundle brings are limited too**, to 1,000,000 (18), since
  2026-12-28. That limit is of the bundle and not of the state it leaves: a removal makes no room
  for it (ADR
  [0089](0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md), "At most
  1,000,000 pairs a bundle"). It is asked last of all, after the record (12).
- **The room is asked last**, when nothing else is wrong: the limits of the state (18), one record (12), then
  the pairs (18). Otherwise a client would divide a bundle that has to be mended.

A refused bundle names every report at fault that the judging came to, not the first alone, so that
one round mends them all.

### The labels of a series leave room for a quarantine

A check that raises is put out by one `CheckQuarantined`, with the labels of the series it raised on.
Labels that just fitted a record left no room for the rest, so the fact could not be written, and the
process ended there and at each start after it. Nobody could free the shard, as a client removes a check
only from an `ingest` that runs.

- **The fact without the labels, or with a part of them.** Whoever reads it is not told on what the
  check raised, or reads the name of another series.
- **A bound where the series comes in (chosen).** At most 61,440 bytes, counted as the fact has them. The
  other parts of the greatest one take 2,879, and 4,096 are left. The sample that would define a wider
  series is refused with 12, and no other of its frame. Cost: labels between the two limits are refused,
  though a record would hold them.

### Two answers of their own

- **A field in ACKNOWLEDGED.** No new kind. But "accepted, with one refused" can then be written down
  for a bundle, and every reader has to know that it cannot be; and the answer to samples would carry
  a list of LSNs that is always empty.
- **ACCEPTED and REFUSED (chosen).** Each can say only what can be. ACKNOWLEDGED keeps its bytes.
  Cost: a client that waits for the end of a frame waits for one of three kinds.

Both are acknowledgements: one for each frame, in order, after the news of the state, and UP_TO counts
every report, refused ones included. So a stream may mix bundles with other frames.

A client gets the LSN of the fact of each report, as it needs it for the next REPLACES. It never
takes READ_UP_TO from there: its own LSN does not say that it has seen what others ended before it.

### Bounds, and what ends the stream

A bundle has at most 4,096 reports, so that the largest REFUSED, 91,148 bytes, fits a frame. A
definition has at most 16,384 bytes and a name 255, as in the log. More is a bug of the client and
ends the stream (4), as does any body that does not follow the page.

An unknown FACT_KIND, the kind of fact a report is to become, ends the stream with code 2, like an
unknown kind of frame: the client is newer than `ingest`. Refusing that report alone was the option.
But its content cannot be read past by a reader that does not know its layout, so nothing after it
could be judged.

The version of the protocol stays 1, as new kinds do not change it (ADR 0079).

## Consequences

- A client that defines checks has to read the audit first. It cannot define "whatever is there now",
  which is the point.
- **A bundle is atomic**, the one frame that is. After a crash it is in the log whole or not at all,
  as it is one record.
- "Refused" speaks of the report in hand. A bundle that was written, and one of whose checks somebody
  changed since, is refused when it is repeated, unless it was changed back. What became of it is in
  the audit.
- A bundle has to fit a record: 257 first definitions of 250 bytes. A client never divides a larger
  one in silence.
- A refusal with 18 is not cured by a removal alone. The removal moves the newest end, so the same
  first definition then gets 19, and is reported anew after a new reading. If it is for the pairs, a
  removal does not help: fewer checks to a bundle may, or a narrower matcher.
- A client changes an entity only if its report names the fact in force, or it had read past the newest
  end. It need not have read of that fact: a client that lost an answer is told the LSN of the same
  content that another put into force since, and may go on from there.
- The kinds of fact are rows of one table (`BUNDLE_FACTS`). On-call brings rows and lifecycles, and
  the five rules stay. Two things of on-call are more than that:
  - a rule across entities, such as that a policy names a schedule that exists, is judged on the
    state that the bundle would leave, and needs a step of its own in `judge`;
  - an override that runs out ends with no report. That end has to move the newest end too, or a
    repeat brings the override back.
- **Open: an entry that the audit lost.** If the audit lost a removal, a client that reads again
  sees nothing new, sends a fresh READ_UP_TO and brings the check back. Nothing notices lost entries
  today (ADR [0078](0078-a-log-that-lost-data-is-refused.md)). That has to be closed before on-call
  relies on this rule.
- **Open: a data directory put back from a copy** has the id of the log it was copied from. An old
  bundle is refused only until that log has grown past its READ_UP_TO. Whoever puts a copy back has
  every client read again first. **So has a copy that is run as a second shard beside the first:** two live
  logs then share one id for ever, and a bundle meant for one may fit the other. Options were that a
  bundle also names the last audit record its client read, or this. `ingest` would have to read its
  audit back, for an operator's error. A second shard starts in a new directory.

## How it is held

The vectors of the three frames in `tests/vectors/port/` are written from the page.
`tests/test_port_bundle_frames.py` holds each bound at its limit and one past it, and
`tests/port_reference.py` reads and writes every kind of frame a second time, from the page alone:
the codec has to agree with it on every vector, cut at every byte and with every bit flipped.

The rule is held for every kind of fact by one suite (`tests/test_reported_kinds.py`) over a table
with a row for each kind (`tests/reported_kinds.py`). Bundles of several reports and the limits are in
`tests/test_judging_a_bundle.py` and `tests/test_defined_checks.py`. In
`tests/test_two_clients_machine.py` two clients lose answers and repeat, over random histories,
against a model that shares no code with the rule.
