# 85. A check's definition is a fact in the WAL

- Status: Accepted; amended 2026-12-26 by
  [0086](0086-a-checks-removal-is-a-fact-that-cites-its-definition.md): a definition has a row on the pages;
  amended 2026-12-26: a definition is in force from its own LSN, with no list beside it;
  amended 2026-12-27 by [0087](0087-a-bundle-of-reported-facts-is-one-record.md): the record is a
  bundle's, a definition that replaces another cites it, and a start writes many to a record;
  amended 2026-12-28 by
  [0089](0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md): a start writes
  none, and no config has a check
- Date: 2026-12-25
- Amends: [0026](0026-config-from-the-repo-identity-and-config-applied.md) (it had rejected
  definitions in the log), [0027](0027-snapshot-at-the-start-of-each-segment.md) (the
  snapshot holds the definitions in force), [0031](0031-audit-log.md) (the audit's format
  number), [0045](0045-query-process-and-explain.md) (`query` and `explain` take no config),
  [0056](0056-evaluation-semantics-number.md) (a second reason to raise the number)
- Builds on: [0043](0043-one-check-type.md) (one kind of check),
  [0056](0056-evaluation-semantics-number.md) (the semantics number in a definition),
  [0057](0057-the-check-language-standard.md) (canonical bytes and the canonical validator),
  [0067](0067-facts-form-a-causal-dag.md) (a fact kind declares its cause signatures)

## Context

The log said which checks ran, never what they were. `ConfigApplied` lists identities, such as
`cpu_high@f28eb6c4bca665e9`: a name and a hash. Whoever asked why an alert fired got the
threshold only if a config was given to `query` that still hashed to that very identity. After
an edit, or for a check that is gone, the answer was "definition not recorded". A log that
promises to explain each alert could not say which rule had decided it.

ADR 0026 had rejected definitions in the log, for four reasons. They no longer hold:

- *The log would hold configuration.* It holds decisions (ADR 0049), and a decision without its
  rule is half an explanation. What was in force at an LSN is a fact about the shard.
- *Each type of check would need a stable codec.* There is one kind of check, and its
  definition already has stable bytes: those that are hashed into its identity.
- *`ConfigApplied` would grow into a config.* The definition gets a fact of its own.
- *The repo has the definitions, at the commit `sha` names.* The config loader knows no commit,
  so `sha` is empty, and a reader of the log need not have the repo.

## Decision

Decided: `ingest` writes a fact, `CheckDefined`, with the whole definition of each check it
runs. `query` and `explain` read definitions from the audit.

Checks still come from the config, read at a start. Which one was in force when is said by the
facts of the checks alone: a definition is in force from its LSN until another of its name, or
its removal (ADR [0086](0086-a-checks-removal-is-a-fact-that-cites-its-definition.md)). Planned:
checks arrive through the ingest port.

### The definition is its canonical bytes

- **The check's fields as a binary layout.** The smallest record. But it is a second canonical
  form beside the one that is hashed, the two have to be kept equal, and each operator added to
  the check language needs another layout.
- **The bytes of the source file.** The log would hold spellings (`0.9` and `0.90`, `"30s"` and
  `"30000ms"`), and an identity could not be checked from the record alone.
- **The canonical bytes, the ones that are hashed (chosen).** JSON with its keys sorted, no
  spaces, all ASCII. The first 16 hexadecimal digits of their SHA-256 are the version, so any
  SHA-256 tool can check an identity against a record. Cost: a JSON parser where the log is
  replayed, for each definition and never per sample, and the names of the keys in each record.

The smallest check, `up@e1b2d5cd41b197ca`, is 145 bytes. Printed for a reader, it is:

```json
{
  "debounce": null,
  "matcher": {
    "__name__": "up"
  },
  "max_gap": null,
  "name": "up",
  "resolve_debounce": null,
  "semantics": 1,
  "threshold": 0.5,
  "type": "threshold"
}
```

`canonical(check)` is the only serializer, and `Check.version` hashes what it returns. No
identity changes with this decision.

### One validator, one spelling

`check_of(definition)` gives the check that the bytes define, or raises `InvalidDefinition` and
nothing else. It is pure, and every way in for a definition uses it. It refuses in a fixed order,
so of two faults it always names the same one:

1. **The bytes:** over 16,384 of them, nested deeper than 32, or with a byte order mark. The
   nesting is counted before any parser runs, by the rule of the check language standard.
   Otherwise a parser's recursion limit would decide, and in Python that is a `RecursionError`.
2. **The text:** not UTF-8, not JSON, a key twice, `NaN` or `Infinity`, a number no float can
   hold, half of a surrogate pair. Python's parser accepts most of these.
3. **The keys and their types:** an unknown key, a missing one, a wrong type (`true` is no
   integer), another `type`, another `semantics` than the release implements.
4. **The limits** (below), and whatever `Check` itself refuses.
5. **The spelling:** the check is written again, and the result must be the bytes that came.
   This refuses `90` for `90.0`, a space, keys out of order, an unsorted `independent_by`.

Options for a second spelling were to accept it and store it as it came (one check would then
have several byte forms, and the hash of a record would not be the identity), to accept it and
rewrite it (what is stored is then not what was given), or to refuse it (chosen). Cost: whoever
writes a definition by hand has to write it exactly.

| Limit | Value |
|---|---|
| a check's name | 1 to 255 bytes of UTF-8 |
| `independent_by` | 1 to 8 names, each 1 to 255 bytes of UTF-8, ascending, none twice |
| a debounce's count | 1 to 4,294,967,295 |
| a duration (`debounce`, `resolve_debounce`, `max_gap`) | 1 to 9,223,372,036,854,775,807 ms |
| the canonical bytes | at most 16,384 |
| their nesting | at most 32 |

A matcher has no limit of its own beyond the size: any object of strings is accepted. The check
language standard refuses more, namely no members or over 30, an empty label name or value, and a
label that is never stored, such as `__replica__` (that one in `independent_by` too). Such a
check watches every series, or none, but it has one spelling and one meaning, and refusing it
would refuse check files that load. Those rules are planned with the standard's compiler, for the
way in alone: `check_of` does not get them under semantics 1 (below, "A stored definition outlives
its semantics").

A threshold of negative zero is refused. It decides as `0.0` does and hashes apart, so one check
would have two identities.

A check built in code may be a little more than a definition may (an empty name, `-0.0`). So the
config loader returns the check of its own canonical bytes: a file that loads is a definition
the log may hold. The other option was to repeat the stricter rules in the loader, which would
name the file's key better and could drift from the validator. And the store refuses, before it
writes anything, to start with a check whose bytes `check_of` refuses.

### A stored definition outlives its semantics

A stored definition is the one a `CheckDefined` holds, of whatever semantics. It carries the
number of the semantics it was written under (ADR 0056), and `check_of` accepts only the number
the release implements. That is right for the way in: `ingest` cannot run a check whose semantics
it does not have. It is wrong for what is stored already. The definitions in the WAL, the
snapshots and the audit were sound when they were written.

- **Read stored definitions with `check_of` alone.** One rule for everything. But after a release
  that raises `EVALUATION_SEMANTICS`, every stored definition would read as corruption: `ingest`
  would refuse its log, and `query` its audit, which is never deleted. Rejected.
- **Keep the validator of every number there ever was.** Each stored definition would be held to
  its own rules, and each release would carry the code of all those before it. Rejected.
- **Ask less of a definition of another number (chosen).** For the number implemented, the
  decoders accept exactly what `check_of` accepts. For any other whole number from 1 they ask for
  canonical JSON within the limits of size and nesting: an object with that `semantics` and a
  `name` of 1 to 255 bytes. The version is the hash of the bytes in both cases.

So the way in (the config; planned: the port) asks for the implemented semantics, and a stored
definition of another number is still read, with its identity, and shown. It is never run.

Both cases have one parser and one check of the spelling. So under another number a boolean and
`-0.0` are read exactly as they stand, though semantics 1 has neither, and a number that no float
can hold is refused, as it is under 1.

Cost: of such a definition only the envelope is checked, not that its other keys mean anything.
A reader that shows it must not count on them. The number may also be one of a later release,
whose definitions an older one then reads instead of refusing.

**`check_of` of one number never gets stricter.** For the number implemented it is also what reads
the log. A definition with the matcher `{}` is accepted under 1. If a release refused it and kept
the number, a log that holds it would read as corrupted, and `ingest` would not start. The
options for a stricter rule were:

- *every stricter rule raises `EVALUATION_SEMANTICS`:* one validator, and the stored definitions
  come under the rule for other numbers. But each check gets a new identity, so its alerts are
  closed and opened again, on every shard. That is too high a price for, say, a rule on label
  names, which changes nothing that is decided.
- *it is asked at the way in alone, or it raises the number (chosen).* At the way in (the config;
  planned: the port) a new definition is refused, and a stored one is still read. The number is
  raised where what is decided changes (ADR 0056), or where `check_of` itself has to refuse what
  it accepted. Cost: a rule of the way in stands apart from the others, and `check_of` alone no
  longer says what a new definition may be.

### The fact and its record

> Amended 2026-12-27 by [0087](0087-a-bundle-of-reported-facts-is-one-record.md): type 29 is
> retired. A definition is written in a `BUNDLE` record (31). The payload below is its form in
> the audit and in a snapshot, where one that replaced another has SIGNATURE 1 and, after AT, the
> LSN of that one.

`CheckDefined(check, version, definition, at)`. `at` is `ingest`'s wall clock when it wrote the
fact. It is evidence only: nothing is decided from it.

The options for the record were:

- *an entry of an `EVENTS` record*: a second kind of unit in the batch of samples;
- *one record for the whole set*: it is capped at 64 KiB, and split over records it needs a
  "complete" marker, so that a torn half never reads as the whole;
- *a record for each definition (chosen)*, as a quarantine has. Cost: 17 bytes of header each.

| Record | Payload |
|---|---|
| `CHECK_DEFINED` (29) | SIGNATURE `u8`, AT `i64`, DEFINITION (LENGTH `u16`, then the bytes) |

The check's name and version are not in the record. The decoder derives them from the
definition, so there is no second copy that could disagree. The payload of the check above is
156 bytes, its record 173.

### What caused it

> Amended 2026-12-27 by [0087](0087-a-bundle-of-reported-facts-is-one-record.md): a definition that
> replaces another has a second signature, `replacing`, and cites the one it replaces.

A fact kind declares the signatures its cause may have (ADR 0067). `CheckDefined` has one:

| Signature | Code | Roles | Trigger |
|---|---|---|---|
| `reported` | 0 | none | none |

It is a root: no earlier fact makes somebody define a check. Another code is refused.

### When `ingest` writes it

At a start, after the replay, `ingest` writes a `CheckDefined` for each configured check whose
definition is not in force, in ascending order of name, after the removals of the checks that the
config no longer has (ADR [0026](0026-config-from-the-repo-identity-and-config-applied.md)). So a
start with an unchanged config writes nothing, and a check that went and came back is defined again.

> Amended 2026-12-27 by [0087](0087-a-bundle-of-reported-facts-is-one-record.md): a definition is no
> longer a record of its own. As many as fit share one, with one audit, and a crash leaves whole
> records.

It asks `check_of` of every configured definition before it opens the log, and counts the checks
before its first write, so a config that cannot be recorded refuses the start while nothing is
written. Each definition is a record of its
own, synced and audited before the next, as every fact outside a batch. Cost: the first start of
2,000 checks makes 4,000 such writes, each with its sync, one in the log and one in the audit for
each check. A later one makes only those of the checks that changed.

A crash between two of them leaves the first ones in force, and they run: the next start writes the
rest, or takes back what its config does not have.

A projection that decides and is no `Check` (a test's double) gets no definition.

### What outlives retention

Retention deletes the segment a definition was written in, so the snapshot at the start of each
segment has a section with the definitions in force: the LSN of each fact and its payload, in
the order of the names, each name once. No two have one LSN, as each fact has its own, in a
record shared with others too. An identity
must be there if the snapshot also has a
section with the check's state, as nothing in the log contradicts the oldest snapshot retained.
These rules are held by the writer and by the reader. The snapshot's version is 9.

A restart takes the definitions from the first snapshot it reads and moves them by every fact
after it. The newest snapshot would be nearer, but those facts are replayed anyway, and each
removal among them is held to the definition in force there.

Every reading of the log makes the same fold, and holds the definitions of each
later snapshot it reads to it, as it does the scraping leaders and the manifest. Damaged bytes are
found without that, by the CRCs and the chain of hashes. A snapshot written by an `ingest` with a
fault is not: its bytes are right, and what they say is wrong. The options were:

- **Trust it:** once retention deletes the segments before such a snapshot, it is what each start
  begins with, and nothing is left to contradict it. The checks it leaves out would then have no
  definition, without a word.
- **Compare each one while the log behind it is there (chosen).** A start compares the newest,
  `verify` all but the oldest retained. Cost: the oldest one, and the one a start begins with,
  are taken at their word.

Compaction needs nothing: a `.col` keeps every record that is no sample as it was.

### Where `query` reads it

The fact is audited whole, as entry kind 14. The audit is
never deleted, so the definition of each check there ever was can be answered, removed ones
included. `query` and `explain` take no `--config`.

- **Keep `--config` beside the audit.** Two sources for one answer, and the one that can drift
  adds nothing to the one that cannot.
- **Read the snapshot.** It holds what is in force, not what was.
- **The audit alone (chosen).** Cost: `query` holds every definition ever made in memory. At
  243 bytes each, 10,000 of them, parsed, take 10.7 MB. Of the largest size, 2,000 with 1,300 labels
  each take 171 MB. They are parsed while the answers wait: 29 µs for a small one, up to 1.7 ms
  for one of 16 KB.

The entry has a row on the pages (ADR 0086), and the definition itself is shown where the check is. An
identity with no definition in the audit reads "definition not recorded".

A definition of another semantics number is shown as it is stored, its keys sorted, with a note
that names the number. Its keys may look like this release's and mean something else, so nothing
is derived from them: no rule on the check's page, no threshold beside a value, no line on a
chart, no series picked by its matcher, no diagram.

- **Say "not recorded".** False: it is in the log, and its text is evidence.
- **Interpret the keys that look familiar.** An alert would be explained by a rule that may not
  have decided it.
- **Show it and interpret nothing (chosen).** Cost: once a release raises the number, the pages of
  older alerts have their facts and samples, and no rule.

What changed between two definitions of a check is told by the spelling of their values,
as their identities differ by it: `true` is not `1`, `90` is not `90.0`, and `-0.0` is not `0.0`.
Compared as Python compares, such a change would be explained by no difference at all.

An alert may run under several versions, and its page draws each by its own definition. A band and
a threshold line start at the data time of the transition at the change, the last sample there was.
A marble diagram is drawn by the version that made its decision, and an alert that a definition opened
has none of its opening (ADR 0045).

## Consequences

- "Which rule decided this alert" is answered from the log alone, on any host that has the data.
- Three kinds of check file that used to load are refused, by the file's name: a check with an
  empty name, with `-0.0` as its threshold, or with more than 8 names in `independent_by`. So
  are the rarer ones past the other limits. Nothing is deployed.
- The first start with a check writes one record more, so every later LSN moves by its size.
- A shard holds at most 100,000 checks (ADR
  [0086](0086-a-checks-removal-is-a-fact-that-cites-its-definition.md)), whatever their names are. The
  list that capped them at one record of 64 KiB, 1,680 checks with names of 20 bytes, is gone.
- A snapshot grows by the definitions in force. For 2,000 checks at 250 bytes each that is about
  0.5 MB at the start of each segment, and at the largest size a definition may have, about 33 MB.
- A replay parses each definition it meets twice, to name the fact and to check the name, and
  builds its check to compare the bytes.
- An older data directory is refused by its audit's format number, untouched. No reader of the
  older formats is kept (ADR 0042).
- When the definition takes the form of an expression tree (ADR 0057, planned), the record's
  layout stays: it holds opaque bytes. If `check_of` then refuses the form without a tree, that
  release raises `EVALUATION_SEMANTICS`. It costs no identity more: the bytes of every definition
  change, and so does every version.
- A release that raises `EVALUATION_SEMANTICS` still reads the logs and audits of the one before
  it. Its first start quarantines each check, until a client defines it again, under its new identity
  (ADR [0056](0056-evaluation-semantics-number.md)).
