# 31. The audit log: every domain fact but raw data, kept past retention

- Status: Accepted; one more audited fact, `SegmentCompacted` (kind 12),
  by [0040](0040-compacted-segments.md); amended 2026-12-13 (planned):
  the audit becomes hash-linked chunks, and every event, decisions
  included, goes into the WAL, the audit built from it by its own process;
  amended 2026-12-16: the audit has a format number; amended 2026-12-18
  by [0067](0067-facts-form-a-causal-dag.md): an entry holds its fact's
  cause as references plus a readable copy, one hop, of each cited fact
  the audit does not hold (samples, wall-clock ticks);
  amended 2026-12-25 by [0038](0038-problems-are-facts.md):
  `DeliveryFailing` is now `DeliveryFailed`;
  amended 2026-12-25 by [0082](0082-delivered-names-its-notifications.md): format 2;
  amended 2026-12-25 by [0085](0085-a-checks-definition-is-a-fact.md): format 3, with each
  check's definition;
  amended 2026-12-26 by [0086](0086-a-checks-removal-is-a-fact-that-cites-its-definition.md):
  format 4, with the time a check was removed;
  amended 2026-12-26: format 5, without the applied config;
  amended 2026-12-27 by [0087](0087-a-bundle-of-reported-facts-is-one-record.md): format 6, with what
  a definition replaced;
  amended 2026-12-27 by
  [0089](0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md): format 7,
  without the cause `check_defined`
- Date: 2026-12-11
- Refines: [0018](0018-one-source-of-truth-file-derived-files-allowed.md)
  (a second stateful file, derived from the WAL and never deleted),
  [0019](0019-retention-wal-truth-within-retention-history-to-plugins.md)
  (the history of decisions no longer needs an archive plugin),
  [0029](0029-retention-ttl-per-tenant.md) (the disk limit leaves the
  audit out)

## Context

Retention deletes segments (ADR 0029), and with them every record of what
gregoreo did: the `SeriesDropped` that closed an alert, the
`ConfigApplied` that removed a check, the `Delivered` that says who was
paged, and the samples that decided each FIRING and OK. ADR 0019 left that
history to archive plugins. For an all-in-one alerting box that is the
wrong default: "was on-call paged, and why did the alert close?" must have
an answer after the TTL, without a plugin. It was designed with dropping
series (ADR 0030), whose record ages out with its segment like every
other fact in the WAL.

## Decision

The decisions:

- **A separate file, `audit.log`, on the log's medium**, compact and
  append-only. The only stateful file this project adds.
- **Every domain event except raw data.** In: decisions (`AlertTransition`)
  with what decided them, `CheckClosing`, `ConfigApplied`, `SeriesDropped`,
  `RetentionForced`, `Delivered`. Out: `SampleAppended` and
  `SeriesDefined`. **Events added later are in by default**: `DATA_EVENTS`
  (domain/audit.py) lists what is out, and the store hands the audit
  everything else. `AUDITED` (infrastructure/audit_log.py) maps each type
  to its encoder; a test checks that every member of the `DomainEvent`
  union, plus the two decisions, is in exactly one of them, and a type
  with no encoder fails the write (TypeError) rather than being skipped.
- **Entries read on their own**: labels, never bare series IDs, which mean
  nothing once the catalog is compacted (ADR 0030). A decision by a sample
  carries the series' labels and the value; a drop's closing the drop's
  reason and note and the dropped series' labels; a config's announcement
  neither. An operator's drop carries the labels of every series it
  dropped. A TTL drop is compact: a count and the lowest and highest ID
  (thousands of series nobody named); its closings still name each series
  that was firing, so they read on their own once the catalog has
  forgotten the range.
- **A leader change is a decision with its cause** (ADR 0034, decided
  2026-12-11). It chooses whose data the checks see from then
  on, so its entry carries the sample that caused it, as a transition
  does: the series' labels as stored (the replica label removed, ADR
  0035) and the value, bit for bit, NaN included (a staleness marker can
  elect; it decides no transition). Its time is the change's `at`, its
  replica the new leader. The WAL is unchanged: the change is written in
  the record of that sample, just before it, so the live path hands the
  sample over and recovery's catch-up takes it from the same record (the
  next `SampleAppended`, after its `SeriesDefined` if it defined the
  series). The log refuses a change its record doesn't follow with its
  sample, so both paths write the same entry. Options were the sample in
  the WAL event (bytes the record already holds, and a format change only
  for the audit) or this.
- **gregoreo never deletes it.** Cold storage may move it later.

How it is built:

- **Format.** The existing record format (CRC per record, torn tail cut
  on recovery). `AUDIT_HEADER` (type 15) holds the log id, as segment and
  catalog headers do (since 2026-12-16 after a format number, see the
  last amendment). Then `AUDIT` records (type 16), one *write* per
  store write that made something auditable (a batch, a delivery round, a
  drop, a retention pass, recovery's catch-up): its entries, each
  `SOURCE_LSN u64 | KIND u8 | LENGTH u32 | body`, as one stream, in a
  record `FLAG u8 | stream` with `FLAG 0`. `SOURCE_LSN` is the LSN of the
  WAL record, or of the decision, the entry came from. Kinds:
  `TRANSITION 0`, `CHECK_REMOVED 1`, `CONFIG_APPLIED 2`,
  `SERIES_DROPPED_OPERATOR 3`, `SERIES_DROPPED_TTL 4`,
  `RETENTION_FORCED 5`, `DELIVERED 6`, `HA_LEADER_CHANGED 7`,
  `HA_CONFIG_APPLIED 8`, `CHECK_QUARANTINED 9`, `DELIVERY_FAILING 10`,
  `DELIVERY_RESTORED 11`. A config, a forced deletion, a delivery round, an
  HA config and the three problem facts are stored as the WAL's own
  payloads: one format, not two.
  Kind 7's body is the WAL's change payload, then the causing sample's
  LABELS and VALUE (a NaN is allowed, kept bit for bit).
- **One write, one record, one sync: group commit (ADR 0013).** A batch
  that decides 500 alerts is one WAL record and one sync, so it is one
  audit record and one sync too. The sync count is the architecture, not
  a detail of the Python prototype. Options were a record per entry (a
  sync per decision: an alert storm costs what group commit saved),
  several records under one sync (a write primitive the medium doesn't
  have, and records that could reach the disk out of order, ADR 0003) or
  this.
- **A write too big for a record spans several**: the stream is cut into
  records of exactly the record's room, all but the last with `FLAG 1`.
  Options were entries split into smaller whole entries, as a drop is (a
  decision can't be split, and a drop's closing carries a note that may
  nearly fill a record by itself), or refusing such notes (a limit the
  drop record doesn't have, met only after the WAL holds the drop);
  cutting bytes is one rule for every size.
- **A write cut short is a torn tail.** A crash between a write's records
  leaves records that are each valid but a write without its last one.
  Recovery cuts it from its first record, after every refusal check has
  passed (a refused start leaves the medium as found), then derives it
  again. Options were completing it from the log (the rest may not be
  derivable: a check that made its decisions may be gone from the config,
  and the next write would then read as the unfinished one's end) or
  this: the audit holds whole writes only. `RecordFile.cut_tail(at)` cuts
  from a record on, for this.
- **A projection written after the WAL, never a second source of truth.**
  The store writes each WAL record (or batch), then the audit entries it
  made auditable, synced, then tells the caller. The audit may lag the WAL
  by the last write after a crash, and never leads it: recovery refuses an
  entry whose SOURCE_LSN is past the log's end.
- **Catching up is idempotent by SOURCE_LSN.** Recovery derives facts and
  decisions again from the retained log, after the audit's last
  SOURCE_LSN, and hands them to the same append the live path uses, which
  skips the entries at or below that LSN, before encoding them. That is
  exact because writes are whole (an unfinished one is cut) and no two
  share a SOURCE_LSN: each holds the entries of the WAL records one store
  write made, and their decisions. After, not from, and skipped before
  being encoded: what is held may not be derivable any more. A drop's
  closing still owed comes back from the snapshot after retention has
  deleted the drop's segment, without the drop its entry needs; taking
  it in made every start fail (found in review, now a test, a crash sweep
  case and a state-machine case).
  Decisions derive the same way from the same log, the property the
  full-replay vs snapshot state machine already checks; both now also
  produce byte-identical audit files.
- **Only decisions of applied identities.** A check added with
  `subscribe` is in no `ConfigApplied`, so replay derives none of its
  decisions and a restart owes none (ADR 0026); its notifications reach
  the audit as deliveries only. Keeping its decisions live would make the
  audit depend on whether the process crashed.
- **Order at one SOURCE_LSN is checked.** The fact first, then only the
  decisions it caused in delivery order: several decisions of one sample,
  a drop's closings, a config's closings and announcements. A repeated
  entry, two facts at one LSN, or a decision without its cause is
  corruption.
- **Never behind across a roll.** A roll comes after the batch's audit is
  durable, so a deleted segment's facts are in the audit already.
  `TenantLog.delete_segment` still checks it and raises (not an assert)
  if the audit hasn't reached the segment's end. What it compares is the
  WAL position the audit has accounted for, moved by every `audit` call
  (empty ones too), not the last SOURCE_LSN: a segment of samples that
  decided nothing has no entry, and its end would stay above the last
  SOURCE_LSN forever.
- **Where it lives: behind the `EventLog` port, inside `TenantLog`.** It
  shares the medium, the log id and the recovery that must refuse before
  repairing anything, and its one guard is that log's delete. The other
  option, an audit port of its own wired by the composition root, would
  make every root and test pair two objects, and the delete would need the
  other's position. (Superseded by [0039](0039-the-disk-medium.md):
  `WalEventLog` is gone and every real store keeps an audit.) `WalEventLog` (one file, never cut) and the benchmark's
  memory log keep none: the first has every fact in its own records for as
  long as the file lives, the second keeps nothing at all.
- **Not counted against `max_disk_bytes`.** The limit bounds what
  retention can act on; counting a file it can never delete would make it
  delete segments ever faster as the audit grows.
- **Recovery refusals**, each with a test that the medium is left as
  found: segments without an audit log; an audit log without a catalog,
  or without its header beside segments; a header of another log; a
  record of another type; SOURCE_LSN going back, or an entry out of order
  at one LSN; a decision without the fact that caused it; an audit leading
  the WAL; an unknown kind; a damaged body; an entry longer than its
  write; a bad record flag; an empty record; a write cut where the
  encoder never cuts.

## Options considered

1. **Audit fields in the catalog**: keep the drop's reason and note, the
   config, and so on, next to the definitions. Rejected: the catalog
   exists to decode retained segments and shrinks by design (ADR 0030); an
   audit there would keep it growing, and decisions and deliveries have no
   place in it.
2. **An external archive plugin only** (ADR 0019's answer). Rejected as
   the default: the history of what an alerting box did is part of the
   box, not an add-on, and a plugin that misses a record loses it for good.
3. **A separate audit log (this).** Costs a second file and a synced
   append per write that made something auditable.
4. **The facts only in the audit, not in the WAL** (asked 2026-12-11,
   once the audit held every fact: the readers seem to split cleanly,
   dashboards reading samples and MCP the audit, so why keep the facts
   twice?). Rejected:
   - **The WAL's reader is recovery, and it needs the facts.** Samples
     alone don't give the delivered position (`Delivered`), the checks in
     force (`ConfigApplied`), the HA leader, the dropped series, a
     quarantine (`CheckQuarantined`, read by recovery's pre-pass, ADR
     0038) or whether delivery is failing. Some of them come from the
     outside world and can't be derived again: that a webhook failed at
     14:02 is known only because it was written down.
   - **The audit would become a second source of truth.** It is derived
     today: after a crash recovery catches it up from the WAL, so there is
     never a question of which file is right. With facts only in it, a
     state change would need two synced appends in two files, and a crash
     between them would leave a disagreement with nothing to repair it
     from. The single LSN order would split too, and three rules rest on
     it: a leader change in its sample's record (one CRC, one sync, ADR
     0034), a quarantine at exactly L (ADR 0038), and `audited_to` never
     passing an unaudited decision.
   - **What is duplicated is small.** Facts are transitions: a handful
     against millions of samples. The rest doesn't overlap: samples and
     definitions are only in the WAL, decisions with their deciding
     sample only in the audit (the WAL derives them on replay). And the
     duplicated facts share one format: kinds 2, 5, 6, 8 and 9 to 11 are
     the WAL's own payloads.
   - **The copy is what the audit is for:** it outlives retention, which
     deletes the WAL's segments. Databases do the same: a short-lived log
     as the truth, longer-lived views derived from it.

   Worth revisiting only if facts became a real share of the WAL's size;
   then the question would be how to share one LSN order across two
   files, not which file to drop.

## Consequences

- `TimeSeriesStore.audit()` reads every entry in order, for tests now and
  a CLI later. (Amended 2026-12-20: no CLI reads it; `gregoreo explain`
  reads the audit through `query`'s read side. It stays the store's public
  read of its own audit, through which tests observe it.)
- A write that decided something costs one more synced record, however
  many decisions it made (a few, only when they don't fit one record); a
  batch that decided nothing writes nothing to the audit.
- Recovery reads and checks the whole audit at every start, which grows
  without bound. Cold storage, the next project, is where it should be cut
  into files that recovery no longer reads.
- A crash between the WAL and the audit, followed by a start with a config
  that no longer has a check, loses that check's decisions of the last
  write from the audit; its `CheckClosing` is there, as delivery has it.

## Amendment (2026-12-13): the audit log is chunks linked by hashes (planned)

Decided: the audit log becomes a sequence of chunks, each one's header
carrying the hash of the chunk before it, as WAL segments do (`PREV_HASH`,
the SHA-256 of the previous segment's records, ADR 0027). Nothing here is
built yet. Today `audit.log` is one file whose records carry CRCs and no
hashes.

Why chunks: three things need a closed, immutable piece of the audit.

- **Cold storage** can take only a file that no longer changes. A file
  that grows forever can never be shipped whole.
- **Start** reads and checks the whole audit today, and that grows without
  bound (Consequences above). With chunks, the process that writes the
  audit reads at its start only the open one and the closed ones' headers.
- **Past the TTL** the audit is already the only copy of past decisions,
  and tiered retention (ADR 0019's amendment of 2026-12-13) would make that
  so for every decision older than its replay window. Each piece then has
  to be verifiable on its own.

Why hashes: a CRC catches a torn write or a bad sector. It does not catch a
chunk that was dropped, reordered, or taken from another copy of the log.
A chain catches all of those, as it does for segments. Two forks of a log
share the log id and line up by SOURCE_LSN, but not by hash.

Open, for the design:

- **Where a chunk closes.** One option closes it with each WAL segment
  roll, so audit chunk N covers WAL segment N. Each pair then ships
  together, and the chunk can name the segment's chain hash, which ties
  the audit to the exact WAL it was derived from. The cost is many small
  objects, because the audit is a small fraction of the WAL. The other
  option closes a chunk by size or time on its own schedule.
- **Anchoring.** A chain proves the chunks belong together. It cannot
  prove nobody rewrote the whole chain, because whoever can write every
  chunk can recompute every hash. Tamper evidence needs the newest hash
  kept somewhere the writer of the audit cannot change: in the WAL as a
  fact recorded through `ingest`, in cold storage under object lock, or
  published outside.

Decided with the above: **encryption is not the integrity mechanism.**
Encryption gives confidentiality. Authenticated encryption, such as
AES-GCM, also detects changed bytes, but only against someone without the
key. The process that writes the audit must hold the key to write, so
whoever takes over that process or its disk can encrypt a forged chunk
correctly. That is the same limit a
hash chain has, and it is solved only by the anchor above. Signing chunks
(Ed25519, HMAC) has the same limit unless the key lives outside the
writing process. Options were:

- **Encrypt the audit in the core.** Rejected. The core is standard
  library only, and Python's has `hashlib` and `hmac` but no AES or
  Ed25519. Keys would bring rotation, backup and loss (a lost key is a lost
  audit) to every deployment. Every reader would need the key too: `verify`,
  the dashboard, an agent over MCP.
- **Hash chain in the core; tamper evidence and confidentiality in the
  storage adapter** (chosen). The chain catches a dropped, reordered or
  foreign chunk. An adapter anchors the newest hash where the writer cannot
  change it, for example S3 with object lock in compliance mode, under
  which a closed chunk cannot be changed even by the account's owner. It
  also gives confidentiality when needed, through server-side encryption
  (SSE-KMS) or an encrypted disk. The audit's format stays the same either
  way. Like every output adapter, it brings its dependencies only when it
  is enabled in config, isolated under its own directory, so the core stays
  dependency-free.

## Amendment (2026-12-13): every event goes into the WAL; the audit is built by its own process (planned)

Decided: the WAL holds every event plus the samples. That includes the
decisions, `AlertTransition` with a reference to its deciding sample, which
today are derived again on replay and written only to the audit. The audit
log holds the events and no raw samples. A separate `audit` process builds
it by reading closed WAL segments and copying the events into its
hash-linked chunks (the amendment above). Nothing here is built yet
(part of it is now: note of 2026-12-20, below).

**Entries still read on their own** (the Decision above). When the audit
process copies a decision, it resolves the reference to its sample: the
value and the timestamp from the same WAL record, which holds the sample
(the decision is written in its batch's record), and the series' labels
from its definition. It reads segments in log order, so it has read every
definition before a sample that uses it, or finds an older one in the
series catalog. The audit entry then carries labels, value and time, never
a bare series id or an LSN that retention will make dangle. This is done
before the segment may be deleted, which the cost "Retention waits for the
audit process" below already requires.

Why: replay rebuilds every decision exactly only with the same code. If a
later version fixes a check, replaying an old WAL gives decisions that
differ from what was sent at the time. A decision recorded as an event is
what happened, whatever code reads it later. On replay, `ingest` still
recomputes the checks from the samples and compares each result with the
recorded event. A mismatch is a determinism bug, or a change of behaviour
between versions, and it shows up instead of passing silently. What
`ingest` does on a mismatch (refuse to start, quarantine the check as a
fact, or log it and carry on) is open, for the design.

Note (2026-12-20): [ADR 0049](0049-decisions-are-facts-in-the-wal.md)
built part of this on 2026-12-15. A sample's decisions are WAL events in
its record (`SeriesPhaseChanged`, `AlertChanged`), and replay compares
them with what it recomputes. A mismatch quarantines the check through
`CheckQuarantined` (`DecisionMismatch`), which settles the question above.
The debounce window is carried by `SeriesPhaseChanged`, a WAL event,
which settles the first half of the last cost below (the debounce-window
samples become WAL events). The second half did not hold: the audit did
get a new kind and a format number (see the next amendment). Not built:
the `audit` process and its chunks; `ingest` still writes `audit.log`
itself, and a config's announcements, a dropped series' closings and
`CheckClosing` are not decisions of a sample: they are written to the
audit, and `CheckClosing` is held by the snapshot too.

Options were:

- **The audit written by `ingest`, as today.** One more sync for every
  write that decided something. `ingest` also carries the audit's file,
  format and recovery, against ADR 0032's direction that `ingest` knows only
  segments and facts.
- **An `audit` process that recomputes the decisions from the WAL's
  samples.** It needs no WAL change. It doubles the checks' CPU and memory,
  and it records what its own code would decide, not what was sent.
- **Decisions as WAL events, and an `audit` process that copies the
  events** (chosen). A decision is written in the same record as its batch,
  so it costs no extra sync. The audit process is a cheap pass: it copies
  the events and, per decision, looks up one sample and one series'
  labels. It is one more consumer of closed segments beside `compact` and
  `downsample`.

Costs:

- **The WAL grows by the decisions.** They are rare: a handful of
  transitions against millions of samples. The deciding sample is a
  reference (its LSN and its place in the record), since the sample itself
  is already in the WAL; the audit process resolves it, as above.
- **Retention waits for the audit process.** Today it waits for
  `audited_to` inside one process. With a separate process, its progress
  has to come back to `ingest` as a fact, as `SegmentCompacted` does, before
  a segment is deleted.
- **The audit lags the WAL** by what the audit process has not consumed
  yet. Readers such as MCP or the dashboard read the newest decisions from
  the WAL's tail, or accept the lag.
- **The debounce-window samples** (ADR 0019's amendment of 2026-12-13)
  become WAL events too, not a new `audit.log` format.

## Amendment (2026-12-16): a format number

The audit had no format number of its own: its header was the log id
alone. When the recorded decisions came (ADR
[0049](0049-decisions-are-facts-in-the-wal.md)), an alert transition
caused by a sample began to need that sample's phase entries before it.
Every transition of an older audit breaks that rule, so a start, which
scans `audit.log` before it reaches a snapshot's number, refused an older
data directory as damaged; `query`, which reads the audit alone, had
nothing else to refuse by.

Decided: `AUDIT_HEADER` is `FORMAT_VERSION u8 | LOG_ID`, as a `.col`
begins with its own version. `AUDIT_FORMAT_VERSION` (infrastructure/
audit_codec.py) is 1, the first numbered format: the one with kind 13 and
the rule above. An unknown number is refused as `unknown audit format
version N`, and a header of the log id alone as one without an audit
format version. A start, `verify` and the audit's follower refuse by it
and leave the medium as found. No reader of an older format is kept while
nothing is deployed (ADR 0042).

Options were the number, or reading the snapshot's number before the
audit is scanned (smaller, but a reader of the audit alone would still
report damage). The number also serves the hash-linked chunks above,
which change the format again. Cost: one byte per audit, and every
position in it (an evidence row's `offset`) one byte further on.

## Amendment (2026-12-25): format 2

The body of a `Delivered` names its notifications and has no position (ADR
[0082](0082-delivered-names-its-notifications.md)), so `AUDIT_FORMAT_VERSION` is 2. An audit of
format 1 is refused by its number, by a start, by `verify` and by a follower. The body is the
WAL's payload, as before, so there is still one codec for both.

## Amended 2026-12-26: format 5, without the applied config

`ConfigApplied` is gone (ADR
[0026](0026-config-from-the-repo-identity-and-config-applied.md)), and its entry with it.
`AUDIT_FORMAT_VERSION` is 5. Kind 2 is refused as unknown and is never given to another entry.

Two orders of entries at one LSN are left for the facts of a check, and the scanner refuses any
other: a `CheckRemovedEntry` alone, which is a removal; or a `CheckDefinedEntry`, then at most one
`CheckRemovedEntry` of the version that it ended, then the alerts that it announced. The cause
stored in an announcement is `check_defined`, with the code that `config` had, 1. The format's number
tells the two apart.

An audit of format 4 is refused by its number, by a start, by `verify` and by a follower.

## Amended 2026-12-27: format 6, with what a definition replaced

The entry of a definition (kind 14) says which definition it replaced, by its LSN (ADR
[0087](0087-a-bundle-of-reported-facts-is-one-record.md)). A definition is an entry of its own, so
the reference is enough, with no copy of what it cites. An audit of format 5 is refused by its
number: it has lost what its definitions replaced, and nobody may read that as "replaced nothing".

## Amended 2026-12-27: format 7, without the cause of an announcement

A definition announces no alert (ADR
[0089](0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md)), so the cause
`check_defined` is gone from the entry of an alert's transition. Its code, 1, is refused as unknown and is
never given to another cause. At the LSN of a definition stand its `CheckDefinedEntry` and at most one
`CheckRemovedEntry`, of the version that it ended; an alert's transition there is refused. An audit of
format 6 is refused by its number.
