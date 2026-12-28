# 42. Local recovery: a start reads the hot tail, memory is the hot tail, `gregoreo verify` reads the rest

- Status: Accepted; "Memory is the hot tail" overtaken by
  [0032](0032-serve-and-query-are-separate-processes.md)'s amendment of
  2026-12-13 and the memory budget decided that day: the memory
  budget rules the held hot tail out at GiB segments, so the samples stay
  on disk; the duplicate check's form (a bounded window per series or a
  digest of each request) is open, to be decided in the writer's project;
  amended 2026-12-23 by [0075](0075-a-log-reader-and-a-log-writer.md) (where
  the code is now); amended 2026-12-25 by
  [0082](0082-delivered-names-its-notifications.md) (how a start finds what is owed);
  amended 2026-12-25 by [0032](0032-serve-and-query-are-separate-processes.md): a start does not deliver;
  amended 2026-12-27 by
  [0089](0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md):
  a start's checks come from the log, and `verify` takes no config
- Date: 2026-12-12
- Scope: stage 1 of cold storage, with no backend and no network; stage
  2 (backends as output adapters) is a project of its own
- Refines: [0027](0027-snapshot-at-the-start-of-each-segment.md) (the
  recovery steps; the oldest replayed `PREV_HASH` is anchored by the
  manifest), [0029](0029-retention-ttl-per-tenant.md) (live equals restart
  now covers resends at the hot tail's boundary and a start that never
  rolls; every deletion is a fact),
  [0034](0034-ha-pairs-a-leader-per-cluster.md) (the HA seed is the hot
  tail's snapshot; the check of every older snapshot moves to `verify`),
  [0038](0038-problems-are-facts.md) (the pre-pass reads the hot tail),
  [0040](0040-compacted-segments.md) (a start expands no `.col`;
  `SegmentCompacted` carries the size; what a range read checks)

## Context

Cold storage will move closed `.col` segments to remote backends and keep
locally only the hot tail: the active segment and the newest closed one.
Decided: **a restart reads only local state**. Fetching the
whole TTL window at every start would cost transfer fees and minutes to
hours of start time. Cold segments are fetched when data is read, and are
checked then.

Two things stood in the way, before any backend exists:

1. **Recovery read every retained segment**: for the hash chain, for the
   quarantine pre-pass (ADR 0038), for each snapshot's HA section (ADR
   0034), to expand every `.col` (ADR 0040), and to refill the registry.
   Start time grew with the TTL: 6 s at 40 closed 1 MiB segments
   ("Measurements").
2. **The registry kept every sample within the TTL in memory**
   (`Series.samples`; ADR 0027's "the registry needs the samples"), so
   memory grew with the TTL too. The stack benchmark said so: "gregoreo
   keeps every sample in memory" (ADR 0014).

The condition for "a start trusts local state" was exhaustive,
SQLite-style testing (ADR 0024): crash sweeps on both media, fuzzed
decoders, refusal tests, an equivalence machine against a full-read
oracle, live equals restart, a differential for `verify`, time-lapses.

## Decision

### A start reads local state; a separate command reads everything (option (b))

Options were:

- **(a) Keep the full start**: every retained segment read at every start.
  Simple and fully checked, but start time and memory grow with the TTL,
  and once segments are cold every start downloads the whole window.
- **(b) A local start, and a full check as its own command (chosen).** A
  start reads the catalog, the hot tail and the manifest in the active
  segment's snapshot, and checks every older segment against that manifest
  by name, form and size without reading it. `gregoreo verify` reads
  everything, read-only, beside `ingest`: the counterpart of
  `thanos tools bucket verify`.
- **(c) Trust each `.col`'s header** (its chain hash, without expanding
  it): ADR 0040's "later optimization". It saves the `.col` decoding but
  still opens and reads every segment's head, still replays every `.seg`
  into memory, and checks nothing the header doesn't say.

(b) makes start time and memory constant in the TTL and leaves the full
check to a command an operator runs when they choose (after a disk
incident, before a backup, on a timer). What a start no longer checks is
listed below ("What a local start trusts"), each item `verify`'s.

### The local start, step by step

`TenantLog.recover()` and the store's replay, in a local start (the
default, `TenantLog(..., full_read=False)`):

1. **The catalog** (`series.<lsn>.catalog`): read and checked as before. It
   holds every definition and drop, so the series defined below the hot
   tail come from it, not from the segments that defined them.
2. **The hot tail is read whole**: H (the newest closed segment) and A (the
   active one), every record under its CRC, the chain between them, every
   fact. H's own `PREV_HASH` is checked against the chain hash that H's
   snapshot's manifest lists last (`_predecessor`): the segment before H is
   not read, but its hash is anchored. A full read makes the same check of
   its oldest segment, which ADR 0027 had left unchecked.
3. **The manifest**: A's snapshot's, advanced by the hot tail's facts. Every
   older segment's file is checked against it after the replay
   (`_check_files`): the name (so the form, `.seg` or `.col`) and the size.
   A segment missing, extra, of another size or of the other form is
   corruption (exit 65), and the medium is left as found.
4. **The pre-pass** (ADR 0038) runs over the hot tail. Facts older than it
   live on in the snapshot's `problems`, as they already did past
   retention.
5. **The replay** starts at H (`replay(replay_starts()[0])`): the catalog's
   definitions and drops below H, then H's and A's events. The registry is
   seeded from H's snapshot (`restore_newest`, below) and rolled at A's
   start. Checks restore from A's snapshot as before (ADR 0027); a check
   without a section warms up from H, as it already did (ADR 0040).
6. **Repairs wait for `finish_recovery`** (ADR 0038), as before. A segment
   the start never read and a fact in the active segment deletes (a crash
   between the fact and the unlink) is deleted unread (below).
7. **The start delivers but never rolls** (below).

Segments older than H are opened but not read. The first reader of one
(`read_series`, `replay` below the hot tail) recovers it strictly then
(`TenantLog._file`): cold segments are verified when read.

### Two modes, one recovery: `full_read`

`TenantLog(medium, ..., full_read=True)` is the old recovery: every
retained segment read, with eviction by position and the manifest checked
along the whole chain. It is the tests' oracle (`open_full_read_store`,
`tests/stores.py`) and `verify`'s read. Options were one mode (local only:
nothing to hold it to, and the full check would be a second copy of the
code; full only: the cost this ADR removes), a subclass for the full read
(two recoveries to keep in step, where they differ only in where the
replay starts), or a flag (chosen): one `_replay`, over the segments
`_replayed` names.

The full read is an oracle for the log and for the store's answers, not
for how a plain projection warms up: a full-read restart replays the whole
log into one, while `subscribe` warms one from the hot tail in either mode.

### The manifest: a snapshot section

Every snapshot holds the closed segments retained at its LSN, oldest first,
as `ManifestEntry(start, end, chain_hash, compacted, physical_hash,
newest_timestamp, size)` (`Snapshot.manifest`). `TenantLog` keeps the same
list in memory (`TenantLog.manifest()`), and a roll writes it, plus the
segment it closes, into the new segment's snapshot.

It is a section of the snapshot, inside the WAL, not a file of its own:
the project's rule is one source of truth plus derived files (ADR 0018),
and a manifest file beside the segments would be a second stateful file
to keep in step with them through every crash.

- **The layout** (MANIFEST, the snapshot's last section): `COUNT u32`, then
  per entry `START u64 | END u64 | CHAIN_HASH 32 | FORM u8 | PHYSICAL_HASH 32
  | HAS_NEWEST u8 | NEWEST u64 | SIZE u64`, 98 bytes. FORM 0 is a `.seg`, 1
  a `.col`; a `.seg` has 32 zero bytes of physical hash; no newest time is
  `HAS_NEWEST 0, NEWEST 0`. One encoding per entry, so decoding is exact.
- **Invariants, refused as `WalCorrupted`:** contiguous (each `END` is the
  next `START`: retention deletes only the oldest, so a gap is damage,
  never a deletion), the last `END` at or below the snapshot's LSN (a
  roll's snapshot names the segment just closed, ending exactly there), a
  `.seg`'s `SIZE == END - START`, a physical hash exactly on a `.col`.
  `decode_manifest` alone has no LSN; `decode` checks the last end. The
  encoder refuses (`ValueError`) whatever the decoder refuses, so what
  encodes decodes back to itself.
- **Derived, and checked against each snapshot.** The manifest at any LSN
  is the snapshot's, advanced by the facts after it (`_advance`): a
  `SegmentCompacted` turns an entry into its `.col`, a `RetentionForced`
  removes the oldest. A fact that can't follow the manifest
  (`_manifest_refusal`: a deletion of anything but the oldest entry, a
  compaction of a segment not listed, already compacted, of another end or
  size) is refused by `append` and is corruption on replay. A later
  snapshot whose manifest differs from the one replayed is corruption, even
  with every CRC right.
- **Options for where it lives:** a manifest record of its own in the
  segment head (a second frame for recovery to find and check beside the
  snapshot, for state that is derived at the snapshot's LSN like every
  other section), or a section of the snapshot (chosen): inside its CRC and
  its canonical cut. And `SIZE` for a `.seg` too, though it is
  `END - START` by construction: leaving it out saves 8 bytes per entry but
  makes the entry's shape depend on its form; keeping it gives the decoder
  one more redundancy to check.
- **Cost:** 4 bytes plus 98 per closed segment in every snapshot. At
  64 MiB segments filling one an hour (the hot tail "covers hours",
  below), a month's TTL retains 24 × 30 = 720 closed segments, so each
  snapshot carries 4 + 720 × 98 = 70,564 bytes, about 70 KiB: once per
  64 MiB segment, about 0.1% of the log. A faster tenant rolls more often
  and retains more entries per month in proportion.

### Every deletion is a fact before its file goes

The manifest must be derivable from a snapshot plus the facts after it, so
every deletion of a segment by retention is now a durable
`RetentionForced(start, end, reason, at)` before the file goes, with
`reason` `"ttl"` (new) or `"max_disk_bytes"`. Each names exactly one
segment, the oldest in the manifest. The store does it in one place,
`TimeSeriesStore._forget`: append and dispatch the fact, audit it, then
delete. `TenantLog.delete_segment` refuses (`RuntimeError`) a segment still
in the manifest: no fact says it went.

- **Options:** a new `SegmentDeleted` fact for TTL deletions (a second
  record type, codec, audit kind and fuzz case, and recovery would need two
  rules for completing a deletion whose file remained) or reusing
  `RetentionForced` (chosen): one recovery rule (the store's
  `_delete_up_to`) and one audit kind. The cost is some 40 bytes per
  deleted segment, one more audit entry per segment, and a name that says
  less than it now means. A rename is out of scope.
- **Crash leftovers.** A segment on the medium but not in the manifest is
  accepted only when a fact in the active segment deletes it (a crash
  between the fact and the unlink); `finish_recovery` and the store's
  `_delete_up_to` complete the deletion. A fact in an older segment with
  its file still there is corruption. The other leftovers keep ADR 0040's
  rules: a `.col` with no fact, a `.seg` beside its committed `.col`, a
  newest segment without a whole snapshot.
- **`SegmentCompacted.size`**: the sealed `.col`'s bytes, so the manifest
  knows a `.col`'s size without opening it. The `SEGMENT_COMPACTED` payload
  is `START | END | SIZE` plus the 32-byte hash. Options were reading the
  size off the medium at the roll (a file the manifest is meant to check,
  trusted as its own reference) or carrying it in the fact (chosen), which
  `append` checks against the sealed `.col`.
- **The audit** gains one `RetentionForced` entry per TTL deletion, after
  the facts the deleted segment held.

### Memory is the hot tail: eviction by position

The plan to keep the hot tail's samples in memory is overtaken 2026-12-13
(see the status); the eviction described here is what runs today, until the
writer's project replaces the held hot tail with the duplicate check's
decided form (open: a bounded window per series or a digest of each
request). The held samples have one user, the
duplicate check of a resent batch; `read_series` reads the log on disk.

At each roll the registry drops, per series, the samples older than the new
hot tail's start, keeping the series' newest sample (`SeriesRegistry.roll`,
`Series.roll`). A restart that replays from H holds exactly that, so live
and restart hold the same samples and decide every resend alike. Eviction
by time (`evict_before`, the TTL) stays; whichever drops more wins.

- **Marks: four ints per series** (`Series.tail`, `active`, `lsn`,
  `old_lsn`). `samples[:tail]` is the one sample kept from before H (0 or
  1), `samples[tail:active]` lie in H, `samples[active:]` in A; `lsn` is
  where the newest was written and `old_lsn` where the kept one was. The
  registry keeps H and A (`SeriesRegistry._hot`, `_active`).
- **Options:** an LSN per sample (8 bytes per sample, the memory this
  exists to bound), reading the segment that leaves the hot tail (I/O on
  the writer thread at every roll, and a remote read once old segments are
  cold), eviction by time (a sample's time says nothing about its segment,
  so a restart would hold other samples than live), or marks set at each
  roll (chosen): O(series) per roll, from memory.
- **Why four integers, not two marks alone.** A deletion fact trims
  every held sample written below its `end` (`SeriesRegistry.apply` of a
  `RetentionForced`, `Series.forget`). Whether the one sample kept from
  before H goes with a deleted segment is decided by its own LSN,
  `old_lsn`, which no mark says. With it the trim is exact, live and on
  replay alike.
- **The roll comes before retention** in `deliver`: the registry rolls,
  then `_retain` writes the deletion facts. So in the store's own flow no
  deletion lands between a series' new sample and the next roll; a
  deletion there (only a direct `_forget`) is still exact, and tested.
- **The delete reads nothing for memory.** The fact's dispatch already
  trimmed the registry, so `delete_segment` returns nothing and `skim`
  gives no newest times (`Skimmed.newest` is gone). What a delete still
  reads, it reads for the catalog check alone (below), and a `.seg` is
  streamed for it: none of its samples is held (a segment of 30,000
  samples deleted at a peak of 27 KB traced, where holding them took
  7.1 MB; `test_delete_of_a_seg_holds_none_of_its_samples`).
- **The bound**, asserted every simulated hour by the time-lapse:
  `held() <= samples at or after hot_tail_start() + live series`. The "+1
  per series" is each series' newest, kept from before H; an old newest
  lingers beside a new sample until the next roll.

### Each series' newest sample in the snapshot (codec version 4)

A start that replays only the hot tail must still answer `latest` for a
series whose newest sample lies in an older segment, as live does. The
snapshot already held each series' newest time (for the out-of-order
guard); it now holds the newest sample too (`Snapshot.newest_samples`:
series to `(Sample, lsn)`).

- **Layout:** in LAST_TIMESTAMPS, each series' row is `SERIES_ID u64 |
  TIMESTAMP u64 | HAS_SAMPLE u8`, then `VALUE_BITS u64 | LSN u64` when
  `HAS_SAMPLE` is 1. One time serves both: the newest held sample is
  always at its series' newest time, and the encoder refuses one anywhere
  else. Options were a section of its own keyed by series again (8 bytes
  more per series, and a second sorted list to check against the first).
- **Cost: about 17 bytes per series** (`HAS_SAMPLE` u8 plus two u64):
  1 byte for every series, 16 more for one that holds a sample.
- **Values as written**: the IEEE bits, so NaN payloads (staleness
  markers), -0.0 and the infinities come back as live had them.
- **A series can have a time and no sample**: all its samples left with
  their segments. Valid; it keeps its time for the out-of-order guard.
- **The seed.** The replay seeds the registry from the first replayed
  segment's snapshot (`SeriesRegistry.restore_newest`, before any sample
  or roll, `RuntimeError` otherwise), then rolls it at every later start,
  before the first entry at or past it, and after the loop for a start no
  entry reached (a segment with no event yet, right after a roll). In a
  full read the seed is replaced by the samples replayed after it; it
  matters only for a start that skips retained segments. A newest sample
  of a series the log never defined is `UnknownSeries`, which the store
  turns into `MalformedState` and the composition root into
  `WalCorrupted` (exit 65).

### The replay crosses every start; `replay(start)` replaces `read()`

`TenantLog.replay_starts()` lists the starts the store's replay crosses:
`[H, A]` locally (`[A]` with no closed segment), every retained one in a
full read. `TenantLog.replay(start)` gives the catalog's definitions and
drops below `start`, then every event from `start` (a start inside a
segment is a `ValueError`). `TenantLog.read()` is gone: it had no
production caller left, and every test reads through `replay(0)` (tests
that read from a position use `tests.stores.events_from`).

**Plain projections warm up from the hot tail**, live and after a restart.
`subscribe` warms a projection from `replay(hot_tail_start())`, as a
restart does, because the rule "live equals restart" forbids a projection
that sees more live than after a restart. A projection that needs the
whole retained log reads it through `read_series`. Production subscribes
only checks, which already warmed up from the hot tail (ADR 0040). The
option rejected was warming a live `subscribe` from the whole retained
log, as before: a projection would then see more live than after a
restart, and a start would have to read the TTL-sized history this ADR
removes to keep the two equal.

### What a local start trusts, and `verify` checks

A local start checks, without reading them, that the older segments are
where the manifest says, in its form and at its size. It trusts:

- **a segment older than H replaced by another of the same size and
  form** (refused at start only inside the hot tail, which is read);
- **the catalog's entries for segments older than H** (stray entries, or
  entries that disagree with the segments; `verify` checks them). The
  catalog can lag the log only in the active segment, so the start's
  repair stays local;
- **the older snapshots' HA sections and manifests** against the replay
  (ADR 0034 checked every one at every start);
- **the HA seed**: H's snapshot's leader table, as it trusts every other
  snapshot field (option (b) above: the start trusts local state, the full
  check is a separate command). The option rejected was reading every
  older snapshot's HA section at start to hold the seed to them, which
  costs the TTL-sized read this ADR removes; `verify` does it instead;
- **the checks' definitions in force** (ADR 0085): H's snapshot's, moved
  by the facts after it, as the HA seed is; A's are compared with that. The
  older snapshots' are `verify`'s to compare. What holds the seed is the
  codec: a check the config lists and that has a section must have its
  definition;
- **an unread `.col`'s records**: its physical hash and the chain through
  it. An unread `.col` is trusted to be the one its fact, or the manifest
  entry standing for that fact, names; a `.col` no fact names is refused,
  as one read would be.

The first reader of an unread segment (`TenantLog._file`) recovers it
strictly and checks its frames, CRCs and header (this log, this start).
Options were frames and CRCs only (a `.col` of another log was served
without a word), the whole check a replay makes (the physical hash and the
chain: a full read of the segment and its neighbours on the reader's
thread, which is `verify`'s), or the header (chosen). Damage there raises
`WalCorrupted` to that reader: a query, or `replay` below the hot tail.
Not at start.

### Retention deletes an unread segment unread

A segment the start never read is deleted by its fact without being read:
`delete_segment` skips its catalog check (uncataloged definitions or drops
the deletion would lose, ADR 0030), which now runs only for segments this
process read. Options were a strict read at the delete (a damaged older
segment then stopped the store at its TTL deletion, exit 70, and every
later start at 65, after that start's repairs: a refusal after a repair
breaks "a refused log is left as found") or deleting it unread (chosen):
damage inside an old segment is `verify`'s to find, which is the design.
The catalog guard holds by construction (WAL, then catalog, reconciled at
every start), and the delete's check was a second net for it.

A damaged unread `.seg` blocks compaction instead: the child's build fails
on every retry, with a WARNING per retry delay, and the segments behind it
wait (head-of-line, ADR 0040) until retention reaches it. It is not
refused at start. So does one replaced by another of the same size (an
earlier history's, say), whose frames all read: the builder is its first
reader, and the `.col` it makes carries that segment's chain hash, which
the seal (`seal_compaction`) holds to the one the manifest lists, so the
job is aborted and the `.seg` stays, for `verify` to name. Options were
checking at the fact's append (a caller's bug there, a `ValueError`, where
this is the data's) or leaving it to `verify` (a commit then made the
replacement the segment's only copy and deleted the `.seg`) or this, with
both hashes at hand.

### A start never rolls

A start ends with a delivery round (`_deliver_round`), not `deliver()`.
Live, a roll's retention and a compaction's commit write facts into the
segment that roll just began, and may fill it; live rolls it at the next
batch. A start that rolled would roll it at once, and until that next
batch the live store and a restart would differ in their durable LSN, their
manifest, their hot tail (so what a resend is refused as) and a deletion
the disk limit forced. Options were:

- (a) looping rolls in `deliver()` until the active segment is under its
  size: changes the live cadence, needs an argument that it ends, and runs
  retention on a segment the last pass just began;
- (b) a live roll right after such facts: (a) bounded to one roll, a second
  trigger for retention, and it ends only if that roll's facts don't fill
  the segment again;
- (c) leaving the window and documenting it: live and restart disagree
  right after retention and compaction act, where a recovery bug would
  hide;
- (d) no roll at start (chosen): a restart is the live store at that
  moment, and the full segment rolls at the next batch, as live.

What it gives up: an idle tenant's TTL pass waits for its next batch after
a restart, as it does live; reads are bounded by the clock either way. A
crash between a batch and its roll restarts with that batch unrolled, the
state the live store was in just before that roll.

### `gregoreo verify`

`python -m gregoreo verify --data DIR [--config DIR]` reads the whole
retained log as a full-read start does and changes nothing:
`verify_log(medium, config)` runs a read-only `TimeSeriesStore` over a
read-only `TenantLog(full_read=True)` over a read-only `DiskMedium`, and
returns a `VerifyReport(segments, start, end, sections_restored)`.

- **It is the oracle's code.** Options were verifying a copy of the data
  directory (a copy of 30 days of data, the cost this ADR removes from the
  start), a verifier of its own (a second copy of every check recovery
  makes, to keep in step) or the full read under read-only guards
  (chosen). So it checks everything a full-read start checks: every
  segment's records and chain hash, each `.col`'s physical hash, the
  catalog against the segments, the lineage, every snapshot's HA section
  and manifest against the replay, the audit not leading the log, and,
  with `--config`, each check's section of the newest snapshot as its
  check type decodes it (an older snapshot's sections are held to the
  codec's framing and the chain hash: no start restores them). It
  accepts exactly what a full-read start accepts (a differential
  test holds it to that).
- **Without `--config`, the check sections are checked at the codec level
  only, and the output says so.** No check, so a section is held only to
  the snapshot codec's framing, as opaque bytes. The success line on
  stdout then ends `; check sections checked at the codec level only (no
  --config)`, and the report's `sections_restored` is False. Options were
  requiring `--config` (`verify` could not run without the tenant's repo,
  on a host that has only the data), skipping silently (an operator reads
  "verified" as "everything was checked") or saying so (chosen). On the
  same line and on stdout: the note qualifies a success, it reports no
  failure, and the output stays one line a script can read. On the
  report too, as a bool, so a caller of `verify_log` learns it from what
  it gets back. `--data` is required: it is what is verified, and a
  default directory would verify the wrong one without a word.
- **Read-only, three layers.** `DiskMedium(read_only=True)` takes no
  `flock`, syncs no directory, creates no `wal/`, opens read-only and
  refuses `delete`. `WriteAheadLog(read_only=True)` opens `O_RDONLY`,
  never creates, never syncs on recover and refuses every append, cut and
  truncate. `TenantLog(read_only=True)` raises `LogNotCreated` wherever
  recovery would create or delete a file before a log exists (no segment;
  segment 0 without a whole snapshot; a partial first catalog
  generation); every other repair waits for `finish_recovery`, which a
  read-only store never calls. The store refuses every write
  (`RuntimeError`). So `verify` writes nothing on any medium, the model's
  included, and runs beside `ingest`.
- **"No log" is exit 2.** A medium that holds none of the log's files
  (no catalog, no audit log, no segment), or a log caught mid-creation,
  holds nothing acknowledged, so nothing can be damaged. Options were 65
  (corruption: a supervisor would page for a state the next start
  repairs), 70 (a disk failure: a retry loop for a state that isn't one)
  or 2, as for any `--data` that holds no log (chosen). Only then: a
  directory that still holds the catalog or the audit log but lost its
  segments (an emptied or unmounted `wal/`) is read by read-only recovery,
  as a start reads it, and a catalog of definitions with no segment to
  hold them is corruption (65), the words `ingest` uses too. An earlier
  shortcut, "no segment, so no log", said 2 for it, where `ingest` said 65:
  a wrapper tolerating 2 for a tenant not created yet would have passed
  over the worst loss there is.
- **Beside `ingest`: a segment that goes after the pass opened it.** The
  log moves under the read: retention deletes the oldest segment, a
  compaction retires a `.seg`, a restart of `ingest` deletes an aborted
  `.col` or a stale catalog generation. A pass opens every file before it
  reads any, and checks the files against its manifest only after the last
  record; on a real disk a file it opened stays readable after `ingest`
  unlinks it. So a segment deleted or retired in between was read whole,
  and its fact is often past what the pass read (written to the active
  segment after the pass read it, or to a segment the pass never listed).
  Such a file is not refused by the pass (`TenantLog.gone`); the pass
  stands if a local read of the log made now (the directory as it is)
  says a durable fact made it go: the segment lies below every segment the
  log retains now, active included (retention deletes the oldest), or the
  manifest lists it compacted where the pass read its `.seg`. Below, not
  merely unlisted: the active segment is in no manifest, and one removed
  by hand leaves a log that ends before it, so "unlisted" would pass that
  loss as retention. If that local read meets a file listed and then gone
  (a deletion in progress, `_MOVING`), it has no answer yet, and the pass
  is read again under the retry rule below. Otherwise `WalCorrupted` at
  once, naming the file (`read, then gone, and no fact says it went`): an
  operator's `rm`, of the active segment too (checked for presence by a
  read-only full read alone: a start holds the lock). Not read again: the pass checked every record of it,
  and a full read of a month's log takes longer than the hour between two
  of `ingest`'s deletions, so a rule that read again never finished. A
  compaction committed during the pass, its `SegmentCompacted` read by the
  pass, has a `.col` the listing didn't hold: it is read then, late, as one
  beside its `.seg` is (`_read_beside`: whole, its physical hash against
  the fact, its chain hash against the `.seg` just read), not taken on the
  fact's word. A start never meets either: it holds the directory's lock,
  so a file gone under it is a file lost, refused as before. Options were
  refusing the pass and reading everything again (what this did first:
  beside a busy `ingest` every pass failed, and after three `verify` said
  "corrupted log", exit 65), trusting any file that went (an `rm` would
  pass), or this: a file that vanished or changed form is accepted only
  when the log's facts, read again at the end, say it was deleted or
  retired.
- **The retry rule, for the rest.** A pass that fails (`WalCorrupted`,
  `FileNotFoundError`) is read again when a local read of the manifest,
  made before the pass and again after it, shows the log moved: the two
  differ, or a file went while it was read again, or the pass missed a
  file and the second local read accepts the directory as it is now (a
  local start would). That is a file gone between the listing and its
  open, a `.col` beside its `.seg` deleted before its late open (a restart
  of `ingest` deleting an aborted `.col`), a compaction's `.col` deleted
  again before the late read. A second read that refuses is no evidence:
  the pass's refusal stands, so an operator's `rm` of a segment the
  manifest lists is still refused. The next pass is compared with the
  manifest as the last read found it, so a pass that then fails on a log
  that stood still is damage, raised by its own refusal at once. After `retries` (3) passes that each saw the log move,
  `LogKeptMoving` says so, tells the operator to run it again and names
  the last pass's refusal; `gregoreo verify` exits 75 (sysexits'
  `EX_TEMPFAIL`), not 65: nothing was found damaged, and a supervisor
  that pages on 65 must not page for a busy `ingest`. Options were 65 (what
  this was), retrying until a pass finishes (a `verify` that may never
  return) or 75, the retry left to whoever runs it. Options for the
  comparison were the manifest alone (a false 65 beside every restart of
  `ingest`) or this. The cost:
  an `rm` of a file no fact or manifest entry needs is accepted, a file a
  writer would delete anyway.
- **Each pass gets its own checks**, deep-copied from the config: a check
  is stateful, and a pass that failed half way has fed it.
- **What the report says.** `segments` counts what the full read replays,
  a leftover included (a segment whose `RetentionForced` is durable and
  whose delete a crash cut short). `end` is where the valid records end: a
  torn tail, which the next start cuts, is accepted and not counted
  (`TenantLog.replayed_to`).
- **Refusals name the segment.** Every `WalCorrupted` raised while a
  segment is read is prefixed `segment S: ` unless it names it already, in
  a start's refusals too; a snapshot's `MalformedState` names the segment
  and section.
- **Exit codes:**

  | code | meaning |
  |---|---|
  | 0 | the log checks out; stdout: `verified N segments, LSN [START, END)`, followed without `--config` by `; check sections checked at the codec level only (no --config)` |
  | 65 | a mismatch; stderr: `data directory D: corrupted log: ...`, naming the segment and the check |
  | 75 | `EX_TEMPFAIL`: the log changed under every pass (a busy `ingest`); stderr: `data directory D: the log changed under verify N times; run it again (the last pass: ...)`. Nothing found damaged: run it again later |
  | 2 | unusable arguments: `--data` missing, not a directory, not readable (a segment included), or holding no log (none of the log's files, or a log caught mid-creation); a bad `--config` |
  | 70 | any other `OSError` (EIO), as for `ingest` |
  | 1 | anything else, with Python's traceback, as for `ingest`: a bug |

### The behaviour that changes for users: an old resend is late

A resent sample older than the hot tail's start, other than its series'
newest, is refused as late (`OutOfOrderSample`, a 400 on remote write),
where it was accepted as a duplicate (204) while every retained sample was
held. The registry can no longer tell it from a late sample, and a restart
from the hot tail couldn't either. Options were holding every retained
sample (memory growing with the TTL, and a restart holding less than live,
so the two decided differently) or this: Prometheus and vmagent resend
within minutes, and the hot tail at 64 MiB covers hours.

### Older logs are refused

Snapshot version 3, and the old `SEGMENT_COMPACTED` payload without
`SIZE`, are refused by number and by length as corruption (exit 65). No
reader of an older format is kept (the project's rule; nothing is deployed).
A data directory from before this change must be started fresh.

### Not in scope: the audit log is still read whole at every start

`audit.log` is read and checked from its first record at every start (ADR
0031), and it grows with the log's lifetime, not with the TTL: now with
one entry per TTL deletion too. That start cost remains. Cutting the audit
into files a start no longer reads belongs with cold storage. The
benchmark below counts it; its 25 runs show no growth only because their
audit is small.

### Testing (the condition set for local recovery)

- **Crash sweeps** on both media (every write of the model; every system
  call on disk) over a roll, a TTL deletion, a forced deletion, a
  compaction commit, a refused roll and the start's own deletions. After
  each cut the manifest equals the files, the restart refuses nothing it
  shouldn't, and every answer equals the model; a local restart also
  equals a full-read restart on a copy of the crashed medium. A test checks
  that each deleting sweep cuts the `fsync`, the `sync_directory` and the
  `unlink` (`tests/test_manifest_crashes.py`).
- **`LocalEqualsFullRead`** (`tests/test_local_recovery.py`): a Hypothesis
  machine of writes, rolls, compactions, retention, forced deletions,
  drops, config changes and quarantines. At every step a local start, a
  full-read start and the live store agree: `latest`, `read_series`, check
  states, problems, pending, the durable LSN and a drawn resend's decision
  (the boundary of the hot tail included); `held()` between local and full
  read.
- **Refusals**, each leaving the medium byte for byte as found: a segment
  missing from the middle or the front, an extra one, `.seg` and `.col`
  swapped, an older segment of another size, another log, a fork, a
  truncated manifest, a hot tail whose `PREV_HASH` or manifest end
  disagrees, a newest sample of an undefined series, a snapshot of version
  3. A same-size replacement older than the hot tail passes the start and
  is caught by `verify` alone.
- **Fuzz**: the manifest decoder, and snapshots with newest samples and
  manifests, round trip or refuse (`tests/test_fuzz_decoders.py`).
- **`verify`**: a differential against the full-read start over drawn
  damage, a refusal per damage kind, the retry rule with files vanishing
  mid-pass, and the medium unchanged after every run, the CLI's included.
- **Time-lapses**: every restart is local, and is compared at once with a
  full-read start on a copy of the medium (`_observed`: pending, audit,
  `/status`, `latest`, segments, the scanned window, `read_series`; the
  hourly window; `held()`), asserts that it didn't roll, and the held
  samples stay under the bound above every hour. `verify_log` runs at the
  end. The four `-m timelapse` tests took 22:43 on an M3 Pro under load;
  the nightly job's timeout is 120 minutes.

## Measurements

`bench/recovery.py`: a `DiskMedium` log of deterministic 15 s scrapes of
200 series, 1 MiB segments, a TTL of a year (nothing deleted), no checks,
built until N segments are closed; then 5 starts, each in a fresh child
that opens the store and writes one more scrape. Each cell is the median of
5 runs, [min, max] below it where they vary; M3 Pro, 12 cores, macOS,
2026-12-13.

| | before, 4 closed | before, 40 closed | after, 4 closed | after, 40 closed |
|---|---|---|---|---|
| start (s) | 0.591 [0.590, 0.595] | 5.983 [5.961, 6.037] | 0.171 [0.167, 0.172] | 0.172 [0.170, 0.178] |
| to the first write acked (s) | 0.596 [0.594, 0.599] | 5.989 [5.966, 6.043] | 0.176 [0.171, 0.177] | 0.177 [0.174, 0.183] |
| peak RSS (MiB) | 55.0 [54.8, 55.1] | 265.9 [265.8, 266.1] | 35.8 [35.7, 36.0] | 35.9 [35.8, 36.0] |
| RSS before the open (MiB) | 28.3 | 28.3 | 28.5 | 28.5 |
| bytes read | 8,480,366 | 84,579,758 | 2,185,921 | 2,207,089 |
| preads / opens | 3440 / 15 | 34112 / 87 | 898 / 19 | 898 / 127 |
| WAL bytes on disk | 4,224,366 | 42,274,062 | 4,238,966 | 42,490,586 |

- **Before**, 4 to 40 closed segments made the start 10.1 times slower, and
  RSS above the interpreter's grew from 26.7 to 237.6 MiB. It read twice
  the log: the pre-pass, then the replay.
- **After**, start, first write, RSS and bytes read stay flat: about
  2.2 MB read, the hot tail. At 40 closed segments the start is 35 times
  faster, peak RSS 7.4 times lower, and 38 times fewer bytes are read.
- **Method.** "Before" is master at `b8cd80e`, this change's merge base:
  the same `bench/recovery.py`, copied into a temporary checkout of master
  and run with that checkout as the working directory and its own
  environment. The working directory decides which `gregoreo` the child
  imports (`python -m` puts it first on `sys.path`, whatever `PYTHONPATH`
  says), so each JSON line carries `gregoreo.__file__`, and every before-run
  names master's checkout. The bench uses only what both versions have
  (`open_tenant_store`, `DiskMedium` with its `ops`, `Config`, `base_of`);
  bytes, `pread`s and opens are counted by an injected `FileOps`.
- **Load.** A podman data collection ran throughout (load average 3.6 to
  4.5 on 12 cores); the four blocks ran back to back between 05:19 and
  05:22, nothing else of ours running. Every run is within 3.7% of its
  point's median; the widest spread is the start after the change at 40
  closed segments, [0.1696, 0.1778] s around 0.1717 s (−1.2%, +3.6%).
- **Held samples**, the bound under "Memory is the hot tail": the
  time-lapse asserts it every simulated hour of every run and it holds.
  With the roll's eviction taken out, the first check after a segment
  leaves the hot tail fails at
  8,640 held samples against a bound of 5,040 (5,028 samples in the hot
  tail plus 12 series), and the excess grows with every segment retained.
- **Raw lines**, every run of the four points:
  [docs/bench/recovery/2026-12-13.txt](../bench/recovery/2026-12-13.txt).
- **The stack benchmark's charts** (`docs/bench/stack/STACK.md` and its
  memory charts) still say gregoreo keeps every sample in memory: CI
  generates them from `bench/stack_report.py`, which now says the registry
  holds the hot tail, so they change at the next CI run on master, not by
  hand here (ADR 0014's note).
- **Limits.**
  - `.seg` files only: the bench drives the store, and compaction runs in
    `ingest`'s writer and child. A start before this change expanded every
    `.col`, so with compacted segments "before" would be slower: the gap
    shown is a lower bound.
  - A warm page cache: every run after the build finds the files cached,
    so the times are the CPU work of reading and replaying, not the disk.
    A cold start widens the gap, since "before" reads twice the log.
  - Opens are still O(N): a local start opens every older segment to check
    its name, form and size (19 to 127 opens). Cheap here, invisible in
    the times, and the one per-segment cost left at start. Each stays
    open for the process's life, one descriptor per retained segment
    (60 segments held 63 after a start: the segments, the catalog, the
    audit and the directory's lock), so `RLIMIT_NOFILE` caps how many
    segments a tenant can retain: Linux's default soft limit of 1,024 is
    reached at about 1,000 samples/s kept a month in 64 MiB segments. On
    master too; docs/gotchas.md says what to do, and a fix (opening older
    segments on demand) belongs before cold storage.
  - The bench's segments are 1 MiB; the default is 64 MiB, and the hot
    tail's constant grows with it. Measured with `tracemalloc` on a
    `DiskMedium` (bench/recovery.py's scrape of 200 series, 400,000
    samples, 2026-12-13): the store's memory grows by about 80 bytes per
    sample (the registry, nearly all of it) and the WAL by about 25, so two 64 MiB segments are about 5.3 million samples
    and about 410 MiB of memory, and a start reads up to 128 MiB of WAL.
    The 36 MiB above is the 1 MiB-segment figure: memory is flat in the
    TTL, not small at every segment size.
  - The audit log is small in every run ("Not in scope" above).

## Consequences

- A start reads the catalog, the hot tail and the audit; its time and
  memory no longer grow with the TTL. Memory is the hot tail plus each
  series' newest sample, also without retention: the log and `read_series`
  keep everything, memory does not.
- **Damage older than the hot tail is found by `verify`**, or by the first
  read of that segment, not by a start. A same-size replacement, a `.col`
  whose blocks don't hash to its fact, a catalog entry out of step, an
  older snapshot that disagrees: all pass a start. Run `verify` after
  anything that touched the disk.
- **A resend older than the hot tail is late** (400), live and after a
  restart alike.
- **Every TTL deletion is a fact**: one `RetentionForced` (some 40 bytes)
  and one audit entry per deleted segment; LSNs after them shift against a
  log without retention.
- **Snapshots grow** by about 17 bytes per series and 98 per closed
  segment. Codec version 4; older logs are refused.
- **`verify`** is a second command, read-only, safe beside `ingest`.
- **A lazy read can raise `WalCorrupted` on a read path.** Today only the
  writer thread reads (`read_series` through the store), and `_file`
  mutates `_unread` as it recovers a segment. Once the query process (ADR
  0032) or an HTTP read path calls it, it needs a lock or a log view of its
  own, and a mapping of that `WalCorrupted` to an answer.
- **Next**: stage 2, cold-storage backends as output adapters, whose
  remote reads go through the same "verified when read"; and the audit
  log's start cost.

## Amended 2026-12-23: where the code is now

ADR [0075](0075-a-log-reader-and-a-log-writer.md) split `TenantLog` into
`LogReader` (`facts/`, cannot write) and `LogWriter` (`ingest/`). The text
above stays as it was written, and so does what it decides. Its names are now:

| Here | Now |
|---|---|
| `TenantLog.recover()` | `LogReader.recover`; a start calls `LogWriter.recover`, which reads through a `LogReader` and creates a log that is not there |
| `TenantLog(medium, ..., full_read=True)` | `LogReader(full_read=True)`; for a writer over a full read, `LogWriter`'s `new_reader` |
| `TenantLog(read_only=True)` | `LogReader`, which has no other mode |
| the store's `read_only` | a store given a `LogReader` takes no writes |
| `TenantLog.delete_segment`, `seal_compaction`, `finish_recovery` | `LogWriter`'s |
| `TenantLog.manifest()`, `replay_starts()`, `replay(start)`, `read_series` | the same methods of either |
| `TenantLog.replayed_to`, `TenantLog.gone` | `LogReader`'s only |
| `TenantLog._file` | `RetainedSegments.file` |
| `_predecessor` | a closure of `LogReader.recover` |
| `_check_files` | `FilesCheck.check_files` |
| `_read_beside` | part of `FilesCheck.settle_forms` |
| `_advance`, `_manifest_refusal` | `advance`, `manifest_refusal` in `log_checks.py` |

## Amended 2026-12-24: the active segment's file, and an unfinished segment

The manifest lists closed segments only, so nothing looked for the active
one's file. A start now looks for it by name at the end of its read, and refuses
a log whose file went meanwhile; the next start does not know of the file and
does not refuse. "A newest segment without a whole snapshot" is still a
crash's leftover, if the segment before it ends where it starts. A definition or
drop of a closed segment that the catalog lacks is refused by `verify` as by a
start (ADR [0078](0078-a-log-that-lost-data-is-refused.md)). Of the catalog's
entries for segments older than H, which a start trusts, one lost alone is now
refused at a start too: H's or the active segment's snapshot has the newest time
of every live series.

## Amended 2026-12-25: how a start finds what is owed

A start resumes delivery from names, not from a position (ADR
[0082](0082-delivered-names-its-notifications.md)). It takes what the snapshot owes and what the
replay decides, in the order of sending, and at the end subtracts every notification that a
replayed `Delivered` names. It cannot subtract as it goes: checks are drained in bulk, so a
`Delivered` can come before the decision it names.

A name that is not owed is passed over, not refused. The check may not be configured any more,
or a closing superseded the notification. A snapshot of version 6 and an audit of format 1 are
refused by their numbers.

## Amended 2026-12-25: a start does not deliver

`ingest` sends nothing (ADR [0032](0032-serve-and-query-are-separate-processes.md)), so a start no
longer ends with a delivery round. Its last write is a `DeliveryRestored`, if a delivery problem
is open and nothing is owed. `deliver()` is `roll_and_retain()`, the end of a batch and of a drop.
A start still never rolls, for the reasons above.

## Amended 2026-12-27: the checks come from the log

A start builds each check from its definition in the log (ADR [0089](0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md)), and the one in force at the
newest snapshot takes its section there. One whose life began before the hot tail and ended before the
newest snapshot takes its section in the first snapshot, and runs to its end. No check warms up.

So `gregoreo verify` restores every section with no config. `--config` is gone, with `sections_restored` and
the line `check sections checked at the codec level only`.

`verify` accepted logs that a start refuses. A start takes the first snapshot from the hot tail, and
refuses one that lacks the section of a check in force. A full read takes the first from the oldest
segment, and never asks the one that the start asks. So each full read that stands is followed by a
start's own read, in the same pass and under the same retry. A full read during which files went stands
once the facts explain them, and is followed by it too: an `ingest` that compacts or deletes each hour does so in
every full read of a long log, and leaving the start's read out there would leave it out always. A refusal found only there begins
`as a start reads it: `. Options were asking every snapshot of the full read (a second copy of what a
start asks, and refusals of snapshots that no start uses) or this. Cost: one start more for each
`verify`. What stays open: a start also writes to the audit what it lacks, and `verify` writes nothing. So an
`audit.log` put back from an older copy can stop a start that `verify` let pass.
