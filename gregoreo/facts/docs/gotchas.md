# Gotchas: the facts' language

Behaviour of the checks, the domain events, the log's formats and storage,
its reading, and the port's frames that is correct, deliberate, and still likely to surprise
you. Each entry says what you might expect, what happens instead, why, and
where the decision is recorded. A gotcha that spans packages stays in the
root [gotchas](../../../docs/gotchas.md).

## Checks

### A check measures time from sample timestamps, never the wall clock

- **You might expect:** `"debounce": "5m"` means five minutes on the clock.
- **What happens:** it means five minutes between sample timestamps. A series
  that stops reporting never fires or resolves a check on its own: absence of
  data is not a check today (planned as `absent`, decided in data time
  through a watermark, ADR
  [0044](../../../docs/adr/0044-the-check-language-and-the-config-compiler.md)). A NaN
  sample counts as no sample (Prometheus uses NaN as a staleness marker).
- **Why:** so replaying the log reproduces every decision exactly.
- **Where:** ADR [0005](../../../docs/adr/0005-data-time-in-checks.md).

### A count debounce is a duration that depends on the scrape interval

- **You might expect:** `"debounce": 3` is a fixed wait, or counts samples
  across all the series the check matches.
- **What happens:** it counts samples **per series**: the third sample in a
  row above the threshold *of that series*, so 3 scrapes of it. The sample
  that opens the wait counts as the first, so at a 15 s scrape it fires 30 s
  after the first sample above, at a 1 s scrape 2 s after. The real time
  changes with everything that changes how often a series is sampled:
  - **a scraping cluster** of two whose replicas both get through (no
    `scrapers` key in `shard.json`, ADR
    [0034](../../../docs/adr/0034-ha-pairs-a-leader-per-cluster.md)): two interleaved
    streams fill the count about twice as fast, on values from two
    sources;
  - **a changed scrape interval**: the same file fires sooner or later.
- **Also:** `"debounce": 1` (`Samples(1)`) behaves exactly like no debounce:
  both fire on the first sample above. It is a different definition, so a
  different check identity. `0` is refused: omit the key instead.
- **NaN:** a NaN sample neither counts nor breaks a count. `▲ NaN ▲ ▲`
  with `"debounce": 3` fires on the last sample. A gap longer than `max_gap`
  restarts the count at 1.
- **What to do:** use a duration (`"debounce": "30s"`) when wall time
  matters; a count when "this many observations" is the point, whatever
  their spacing.
- **See it:** the marble diagrams of
  [the series phase machine](checks.md#the-series-phase-machine-drawn) show the dip, the
  NaN, the gap and `debounce 1`; a test runs each of them.
- **Where:** `Samples` and `Duration` in
  [`checks/debounce.py`](../domain/checks/debounce.py),
  [`checks/series_phase_machine.py`](../domain/checks/series_phase_machine.py) (`_held`),
  ADR [0043](../../../docs/adr/0043-one-check-type.md).

### Renaming `for_duration` to `debounce` by hand turns milliseconds into samples

- **You might expect:** an old check file with `"for_duration": 30000` is
  fixed by renaming the key: `"debounce": 30000`.
- **What happens:** the old keys held milliseconds as a bare integer; a
  bare integer in `debounce` is now a **count of samples**. The renamed
  file loads without an error and waits for 30,000 samples in a row: over
  5 days at a 15 s scrape, so in practice the check never fires.
- **Why it is not refused:** 30,000 is a valid count, and a loader can't
  tell a migrated value from an intended one. The old keys themselves are
  refused, and their message says that an integer is now a count of
  samples, not milliseconds.
- **What to do:** write the old value as a duration string:
  `"debounce": "30s"` (or `"30000ms"`).
- **Where:** `_RENAMED_KEYS` and `parse_debounce` in
  [`config.py`](../../ingest/application/config.py), ADR [0043](../../../docs/adr/0043-one-check-type.md).

### A check knows nothing older than its definition

- **You might expect:** a check defined while a series is over its threshold to fire at once, and one
  with a debounce to count the samples that are in the log already.
- **What happens:** it is given only samples written after its definition. With no debounce it fires at
  the series' next sample. With `debounce = "10m"` it fires after ten more minutes of data, though the
  series may have been over the threshold for an hour. A series that gets no more samples opens
  nothing.
- **Consequence:** a threshold changed under an open alert closes that alert at the definition. The new
  version opens its own at the next sample, or after its debounce: a second page.
- **Why:** reading the hot tail back stops `ingest` for up to 17.7 s, and what it holds depends on
  how much the other series wrote.
- **Where:** `Lives` in `gregoreo/ingest/application/lives.py`, ADR
  [0089](../../../docs/adr/0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md),
  `tests/test_a_check_judges_from_its_definition.py`.

### A plain projection warms up from the hot tail only

- **You might expect:** a projection that isn't a check (one you `subscribe`
  in a test or an embedding) sees every retained event when it starts.
- **What happens:** it gets the hot tail: the catalog's
  definitions and drops below it, then every event from the newest closed
  segment on. The same on `subscribe` and after a restart.
- **What to do:** a projection that needs the whole retained log reads it
  through `read_series`.
- **Why:** a restart replays only the hot tail, and live must not see more
  than a restart would. Production subscribes nothing; a check is refused
  (`ValueError`), as only a definition begins one.
- **Watch out (tests):** a full-read store (its log read by a
  `LogReader(full_read=True)`) replays the whole log into a plain projection,
  so it is no oracle for how one warms up.
- **Where:** `TimeSeriesStore.subscribe`, ADR [0042](../../../docs/adr/0042-local-recovery.md)
  ("The replay crosses every start").

### A check removed and added back is a new check

- **You might expect:** re-adding a check with the same identity resumes where
  it left off.
- **What happens:** removing it closes the identity (`CheckClosing`). Added back,
  it starts fresh, with nothing seen, even if the newest snapshot
  still holds the memory of the old one.
- **Why:** that memory would reach back across a period when the check didn't
  exist.
- **Also:** added back with an identical definition, it gets the same identity
  again: the name and the hash of the definition are the same. Only its
  memory starts fresh.
- **Where:** ADR [0026](../../../docs/adr/0026-config-from-the-repo-identity-and-config-applied.md),
  ADR [0040](../../../docs/adr/0040-compacted-segments.md) ("The hot tail").

### Where the hot tail starts depends on where segments rolled

- **You might expect:** two stores fed the same samples warm a plain projection up
  from the same samples.
- **What happens:** the hot tail is defined by position (the newest closed
  segment), not by time. Facts take space in the log too: a store that
  compacted wrote `SegmentCompacted` facts, so its segments can roll at other
  samples, and a plain projection warms up from a slightly different first
  sample. A check is not concerned: it begins at its definition, wherever that is.
- **Why:** a position rule needs no clock and is the same on subscribe and on
  restart. A time rule would need a definition of "now".
- **Where:** ADR [0040](../../../docs/adr/0040-compacted-segments.md) ("The hot tail").

### A quarantine older than the hot tail still holds

- **You might expect:** after a restart, a quarantined check is re-judged on
  the samples it replays.
- **What happens:** the `CheckQuarantined` fact decides, by its LSN, whatever the
  check replays. A check quarantined by a sample before the hot tail stays out
  from that sample on. No new fact is written, and `/status` shows the same
  problem.
- **Where:** ADR [0007](../../../docs/adr/0007-quarantine.md), [0038](../../../docs/adr/0038-problems-are-facts.md).

### A check's `evaluate` runs twice per sample live, once on replay

- **You might expect:** each sample evaluated once by each check that
  tracks its series.
- **What happens:** live, a check decides each sample twice: once on the
  side before the batch is written (`Deciding`, through its `CheckScratchpad`),
  so the decisions go into the sample's record, and once in `apply`, after
  the record is durable. Replay evaluates once. A NaN, or a series the
  check doesn't track, reaches no `evaluate` either way.
- **Why:** the check may change only once the record is durable, and its
  decisions must be in that record. Options were a second record for the
  decisions (one more sync per batch, and a crash between the two leaves
  samples without them) or committing the tentative state (a second path
  that changes a check). A constant factor in the reference; counted as
  operations, never timed.
- **Where:** `gregoreo/ingest/application/deciding.py`, ADR
  [0049](../../../docs/adr/0049-decisions-are-facts-in-the-wal.md).

### A scratchpad is not held across a restore

- **You might expect:** a `CheckScratchpad` or `ScrapingScratchpad` made before a `restore`
  to decide from what was restored.
- **What happens:** it decides from the tables it was made over, which
  `Check.restore` and `ScrapingLeaders.restore` rebind. Nothing in the store
  reaches this: it restores only while it starts, and a scratchpad lives inside
  one `append_batch`.
- **Why:** a scratchpad is an overlay of tentative decisions on the state it was
  made over, and handing it the tables (not a copy) is what keeps a scratchpad
  from costing every tracked series. Refilling the tables in place would
  make `restore` pay for a case no caller has.
- **Where:** `gregoreo/facts/domain/checks/scratchpad.py`,
  `gregoreo/facts/domain/scraping.py`.

### A check that raises only while deciding is quarantined at that sample

- **You might expect:** a check is quarantined only when its `apply` raises.
- **What happens:** a check whose tentative `decide` raises at a sample
  records nothing from that sample on in its batch, and once the sample is
  durable it is quarantined there, its fact naming the sample, as if
  `apply` had raised. Its decisions recorded for earlier samples of the
  batch stay. If the log refuses that sample, nothing is quarantined and
  the check decides the batch's later samples again: nothing of it
  happened.
- **Why:** the earlier decisions came from a state still trusted, and a
  replay reproduces them, then stops the check at the same sample.
- **Where:** `Deciding` in `gregoreo/ingest/application/deciding.py`,
  `append_batch` in `gregoreo/ingest/application/store.py`.

### A WAL can hold decisions the audit never shows

- **You might expect:** every recorded `SeriesPhaseChanged` and
  `AlertChanged` in the WAL to be in the audit too.
- **What happens:** a check whose `apply` raises at a sample is quarantined
  there, but its decisions for that sample and the batch's later ones
  were decided before the write and are durable already. They stay in the WAL, *inert*:
  not compared, not audited, given to no projection, live and after a
  restart alike. The audit and the explorer keep the check's alerts as the
  quarantine froze them.
- **Why:** a quarantined check is frozen; an audit that said its alert
  resolved would contradict the store, which holds it firing. Only a check
  whose tentative side and `apply` disagree gets here, which the check
  contract forbids.
- **Where:** `inert` in `gregoreo/ingest/application/deciding.py`, ADR
  [0049](../../../docs/adr/0049-decisions-are-facts-in-the-wal.md).

### A check whose replay decides other than the log recorded is quarantined

- **You might expect:** a replay rebuilds a check's decisions and goes on.
- **What happens:** replay holds every sample's recorded decisions to what
  the check decides again, in order (`DecisionLedger`). At the first
  difference the check is quarantined at that sample's LSN with a
  `DecisionMismatch` (`recorded … / recomputed …`), and the start writes
  its fact; the other checks go on. A release that changes what `evaluate`
  decides without changing the check's definition (and so its identity)
  does exactly that, at the first sample it decides differently, unless
  it bumps `EVALUATION_SEMANTICS` (next entries). `gregoreo verify`
  reports it and exits 0.
- **Why:** a check that doesn't reproduce its own record can't be trusted;
  one such check is its own problem, not the shard's.
- **Where:** `mismatched` in `gregoreo/ingest/application/deciding.py`, ADR
  [0049](../../../docs/adr/0049-decisions-are-facts-in-the-wal.md).

### A mismatch's own recorded decisions are audited, an apply raise's are not

- **You might expect:** a quarantined check's decisions at the sample it
  was quarantined at treated alike, whatever quarantined it.
- **What happens:** at the sample of a `DecisionMismatch`, the recorded
  decisions stay in the audit: they are what ran live, and may have gone
  out. At the sample where `apply` raised, they are inert: the check broke
  on that sample. Later samples' decisions are inert either way.
- **Where:** `inert` in `gregoreo/ingest/application/deciding.py`, ADR
  [0049](../../../docs/adr/0049-decisions-are-facts-in-the-wal.md).

### An environmental error and a crash before its fact can quarantine at the next start

- **You might expect:** an error that doesn't repeat, with no fact written,
  to leave no trace (ADR 0038).
- **What happens:** when the error hit the check while it decided the
  sample too (an out of memory in `evaluate`), the sample's record holds
  none of its decisions there. The next start's clean replay decides
  them, so it quarantines the check at that sample as a
  `DecisionMismatch` (`recorded nothing / recomputed …`) and writes the
  fact. If only `apply` hit it, replay reproduces the record and nothing
  is written.
- **A new check that raised as it was given its series** has its quarantine written right after its
  definition. If the power is cut between the two and the error does not come back, the next start
  finds the check well: it runs, and nothing says that it raised.
- **Where:** ADR [0049](../../../docs/adr/0049-decisions-are-facts-in-the-wal.md),
  `tests/test_quarantine_as_a_check_comes.py`.

### An alert decided at the sample where a replay differs is owed by nobody

- **You might expect:** a recorded alert to be owed until it is delivered, whatever becomes of its
  check.
- **What happens:** a check that decides otherwise on replay than its record at a sample is quarantined
  at that sample (`DecisionMismatch`). The alert recorded there stays in the log and in the audit, but
  neither `ingest` nor a reader of the audit owes it. If it had not gone out yet, it never will.
- **Why:** a quarantine supersedes what its check decided from the failed LSN on, that LSN included
  ([owed.md](owed.md), "A quarantine"). The problem itself is a fact, seen at `/status`.
- **Where:** `Owed.quarantined` in `gregoreo/facts/domain/owed.py`,
  `tests/test_owed_in_the_audit.py`.

### The replay comparison sees the active segment only, and a quarantine has no re-arm

- **You might expect:** a start, or `gregoreo verify`'s full read, to hold
  the whole retained log's decisions to what the checks decide again.
- **What happens:** a check in force at the newest snapshot takes its
  section there, so its decisions are compared from that snapshot on. One
  whose life ended before is compared over the hot tail, but a mismatch in it
  writes nothing: it is no problem of today. A changed `evaluate` that differs only
  on samples behind the newest snapshot is never seen, and after the next
  roll nothing can see it. A check that was quarantined stays so when the
  fixed release starts: there is no re-arm. The way back is to remove it
  from the config and restart, then add it back and restart. Its alerts
  are closed by `CheckClosing`, and it begins as a new check, with nothing
  seen.
- **Why:** a start trusts the snapshot and replays the hot tail (ADR
  0042); the comparison runs where replay runs. The release test is the
  suite's own: every fixture log replayed, none quarantined.
- **Where:** `DecisionLedger` in
  `gregoreo/ingest/application/deciding.py`, ADR
  [0049](../../../docs/adr/0049-decisions-are-facts-in-the-wal.md).

### A release that bumps `EVALUATION_SEMANTICS` closes every alert, and each opens again at its series' next sample

- **You might expect:** a release that changes no config to leave every
  check's identity as it was.
- **What happens:** `"semantics"` is part of every check's
  definition, so a bump gives every check a new identity. The start
  writes a `CheckDefined` for each: it ends the old one (its alerts closed by
  `CheckClosing`) and begins the new, which knows nothing older. An alert
  opens again at the next sample of its series, or after its debounce. Nothing is quarantined.
- **Why:** the other way, every check would meet its own recorded
  decisions, decided by the old code, and be quarantined for a
  `DecisionMismatch`: the whole fleet at once, with no re-arm.
- **Where:** `EVALUATION_SEMANTICS` in
  `gregoreo/facts/domain/checks/check.py`, ADR
  [0056](../../../docs/adr/0056-evaluation-semantics-number.md).

### A check built before `EVALUATION_SEMANTICS` changes keeps its identity

- **You might expect:** a check's identity to follow the semantics number
  at every read, as `definition()` reads the constant when called.
- **What happens:** the version is computed once per check, when first
  asked, and kept. A test that patches the constant gets the new identity
  only from checks built after the patch; one built before keeps the old.
- **Why:** the number belongs to the release and never changes within a
  process. Hashing the definition at every read (a JSON dump and a
  SHA-256, about 4 µs) was done about 3K + 2R times per sample, K checks
  configured and R routed.
- **Where:** `Check.version` in `gregoreo/facts/domain/checks/check.py`,
  `tests/test_evaluation_semantics.py`.

### A check's guards cannot be assigned

- **You might expect:** `check.threshold = 0.8` on a built check to change
  what it decides, or at least to be allowed.
- **What happens:** it raises `AttributeError`, for `threshold`,
  `debounce`, `resolve_debounce` and `max_gap` alike. They are read-only
  properties over the check's series phase machine (`SeriesPhaseMachine`, a
  frozen value). To change a guard, build a new check: a changed
  definition is a new identity anyway.
- **Why:** a check's identity is its name and a hash of its definition
  (ADR 0026). Before the guards were read-only, an assignment changed what
  the check decided and what `definition()` said, while the version, cached
  at the first read, kept naming the old definition: two definitions under
  one identity. The guards are now stored once, in the machine, with no
  setter.
- **Where:** `Check` in `gregoreo/facts/domain/checks/check.py`,
  `gregoreo/facts/domain/checks/series_phase_machine.py`, ADR
  [0066](../../../docs/adr/0066-names-in-the-code-are-the-glossarys-terms.md)
  (amended 2026-12-21).

### A check that can be built in code can be refused as a file

- **You might expect:** a check file to load whenever `Check` takes its
  values.
- **What happens:** the file is refused, by its name, for an empty `"name"`, for
  more than 8 names in `"independent_by"` (or one over 255 bytes), for
  `"threshold": -0.0`, for half of a surrogate pair in the matcher or in
  `"independent_by"`, and for a definition of over 16,384 bytes. `Check(...)`
  takes all of these. Half of a pair in the name it refuses itself, with a
  `UnicodeEncodeError`, as it counts the name's bytes.
- **Why:** a file has to give a definition the log may hold, so
  `load_config` returns what `check_of` makes of the check's canonical bytes,
  and `check_of` is the stricter one.
- **Where:** `check_of` in `gregoreo/facts/domain/checks/definition.py`,
  `load_config` in `gregoreo/ingest/application/config.py`, ADR
  [0085](../../../docs/adr/0085-a-checks-definition-is-a-fact.md).

### `"threshold": -0` loads, `-0.0` is refused

- **You might expect:** both spellings of a negative zero to be treated alike.
- **What happens:** in a check file `-0` loads as `0.0`, while `-0.0` (and a
  number that rounds to it, `-1e-999`) is refused. In the bytes of a
  canonical definition both are refused.
- **Why:** `-0` has no fraction and no exponent, so it is read as an integer,
  and integers have one zero. `-0.0` is a float, and a float keeps the sign:
  it decides as `0.0` does and is hashed as other bytes, so one check would have
  two identities. Canonical bytes have one spelling for each value, and `-0` is
  not how `0.0` is written.
- **Where:** `check_of` in `gregoreo/facts/domain/checks/definition.py`, ADR
  [0085](../../../docs/adr/0085-a-checks-definition-is-a-fact.md).

## Storage

### An older data directory is refused by the audit's format number

- **You might expect:** an older directory refused by its snapshot's
  number, the format that changed.
- **What happens:** a start, `gregoreo verify` and the audit's follower
  each refuse it with `audit format version` in the message, and leave
  every file as found, the torn tail and a lagging catalog included. A
  start reads `audit.log`'s header before any snapshot; the follower reads
  nothing else.
- **Why:** an older audit holds entries the newer rules call damage (an
  alert transition with no phase entry before it), so it is refused by
  its number before it is scanned, never as corrupt. The number also speaks for the log: a
  record of a type that is retired (29 and 30, a check's definition and its removal) may lie in
  an older segment, which a start does not read, so nothing else would refuse it there.
- **Where:** `decode_audit_header` in
  `gregoreo/facts/infrastructure/audit_codec.py`, ADR
  [0031](../../../docs/adr/0031-audit-log.md), "Amendment: a format number".

### A leading part of a delivery delivers nothing

- **You might expect:** a notification that a `Delivered` in the log names to be delivered.
- **What happens:** with `last` false it is not. A delivery with more receipts than fit one
  record is cut into parts, each naming the notification, and only the final one has `last`.
  After a crash between two parts the notification is still owed and is sent again, also to
  those the first part names.
- **Why:** a part alone does not say that everybody was told. It stays in the log as evidence of
  who was.
- **Where:** `Delivery.last` in `gregoreo/facts/domain/delivery.py`, `pack_delivered` in
  `gregoreo/facts/infrastructure/event_log.py`, ADR
  [0082](../../../docs/adr/0082-delivered-names-its-notifications.md).

### A start reads only the hot tail and trusts what it doesn't read

- **You might expect:** a start checks the whole log, as it did.
- **What happens:** a start reads the catalog, the newest closed segment and
  the active one (the hot tail), and their snapshots. Every older segment is
  checked against the manifest in the active segment's snapshot by name
  (so its form, `.seg` or `.col`) and size, without being read. A segment
  missing, extra, of the other form or of another size is refused (exit
  65). What passes a start, and only `gregoreo verify` finds:
  - an older segment replaced by another of the same size and form (inside
    the hot tail it is refused: the hot tail is read; a `.seg` is refused
    by compaction's seal too, whose `.col` carries another chain hash than
    the manifest's, and the job fails at every retry until retention
    deletes it);
  - a `.col` whose blocks don't hash to its fact, or that breaks the chain;
  - catalog entries for segments older than the hot tail that disagree with
    them;
  - an older snapshot whose scraping leaders, scrapers' config, definitions or manifest
    disagree with its log.
- **What to do:** run `gregoreo verify` after anything that touched the disk
  (a restore, a disk error, a copy). Run it too when a start refuses a snapshot that disagrees with
  the log, before looking at the segment it names: a start takes the first snapshot it reads at
  its word, so when that one is wrong the start names the next. `verify` names the wrong one,
  unless it is the oldest retained.
- **Why:** start time and memory no longer grow with the TTL, and once old
  segments are in cold storage a start fetches none of them. Decided: option (b), on condition of exhaustive testing; a local start is
  held to a full read at every step of an equivalence machine.
- **Where:** `LogReader.recover`, `FilesCheck.check_files`; ADR [0042](../../../docs/adr/0042-local-recovery.md)
  ("What a local start trusts"); `test_a_same_size_replacement_outside_the_hot_tail_is_caught_by_verify_alone`.

### What looks like a crash's leftover may be the proof of a loss, and is refused

- **You might expect:** a start cleans up an unfinished segment or an old
  catalog file and goes on.
- **What happens:** it does so only if a crash can have left them. Exit 65,
  with nothing changed, when:
  - the segment before an unfinished one does not end where that one starts
    ("segment 1042 ends at 1640, yet the unfinished segment after it starts
    at 1682");
  - a catalog generation other than 0 is there and no segment has a whole
    snapshot (an emptied `wal/`, a volume that is not mounted);
  - a closed segment holds a definition or a drop that the catalog lacks (a
    start asks it of the hot tail only, `gregoreo verify` of every segment);
  - the catalog lost the drop of an older segment, so the snapshot has no newest
    time for a series that is defined ("segment 1682's last timestamps lack
    series 8, which the log defines and does not drop"). `query` has no store
    to ask it, and still reads such a log;
  - the active segment's file is gone when a start has read it (a start only).
- **What to do:** don't delete the unfinished file to get `ingest` up: it is
  what says that data is missing. Bring the lost file back from a copy, or move
  the data directory away and start a new log. A restart alone changes nothing,
  but for one message.
- **That one message:** "segment 1682, the active one, is gone from the medium".
  Don't restart before the file is back in `wal/`. It is said once: the next start
  doesn't know of the file, takes the segment before it as the newest and goes
  on from its end. The lost samples are then gone without a word, `gregoreo
  verify` accepts the log, and once that start wrote, the file fits no more.
- **Watch out:** the log's last records, back to any roll, can be lost unseen,
  when neither the audit nor the catalog names them. And a start
  does not see that the catalog lost a series' definition together with its
  drop, for a segment older than the hot tail. If no later series was defined,
  and no catalog generation written since, the next new series takes the lost ID
  and shows the old samples as its own. `gregoreo verify` refuses that log, so
  run it after anything that touched the disk.
- **Where:** `OpenLog.open`, `LogReader.recover`, `FilesCheck.check_files`,
  `TimeSeriesStore` restoring a snapshot; ADR [0078](../../../docs/adr/0078-a-log-that-lost-data-is-refused.md);
  `tests/test_log_refusals.py`, and what is never refused in
  `tests/test_sound_logs.py`.

### Damage in an older segment is found by its first reader, not at start

- **What happens:** a segment the start skipped is recovered strictly the
  first time something reads it: a query (`read_series`), or `replay` below
  the hot tail. Its frames, CRCs and header (this log, this start) are
  checked then, and damage there raises `WALCorrupted` to that reader. Its
  physical hash and its chain are not: those are `verify`'s.
- **Why:** "verified when read", the same rule cold segments will follow
  once they are fetched on read.
- **Where:** `RetainedSegments.file`, ADR [0042](../../../docs/adr/0042-local-recovery.md);
  `test_a_damaged_older_segment_is_found_by_its_first_reader`.

### A log refuses what it doesn't know yet, rather than answer empty

- **You might expect:** after `recover()` returned, the log's `segments()`,
  `manifest()` or `compactable()` answer, or are empty until they know.
- **What happens:** they raise `RuntimeError` ("read every recovered event
  first") until the last recovered event was read, during a second
  `recover()`, and after a refused read. A `LogReader` whose log was taken
  over refuses too. Known from `recover()` alone, so answered during the
  replay: `first_snapshot`, `replay_starts`, and on a reader
  `catalog_entries` and `snapshot_of` a segment the replay skips.
  A closed `LogWriter` refuses everything but `close` ("the log is closed").
- **Why:** an empty answer reads as a true one: "no segment to compact" when
  there is one.
- **Watch out:** over a torn active segment, `LogWriter.segments()` is refused
  until `finish_recovery` has cut the tail ("WAL not recovered yet"), though the
  other reads answer: the active segment has no end before that. And a
  `finish_recovery` that failed is not called again: `recover()` first.
- **Watch out:** `replay` is a generator, so it refuses at its first
  item, not at the call. And a `LogReader` refuses a second `recover()`,
  whatever became of the first: a log read again needs a new reader, which
  the writer's `recover` (`ingest`) makes each time.
- **Where:** `LogReader._known`, `LogWriter._needs` (`ingest`); ADR
  [0078](../../../docs/adr/0078-a-log-that-lost-data-is-refused.md);
  `tests/test_log_reader.py`, `tests/test_log_lifecycle.py`.

### Every retained segment holds a file descriptor

- **You might expect:** a local start reads two segments, so it holds two
  files open.
- **What happens:** it opens every retained segment, to check its name,
  form and size, and keeps each open for the process's life; each roll
  adds one. With `RLIMIT_NOFILE` below the segment count plus a few (the
  catalog, the audit log, the lock) and, with `--socket`, up to 64 for the
  port's clients, a start or the next roll fails with
  `EMFILE` (exit 70). Linux's default soft limit, 1,024, is reached at
  about 1,000 samples/s kept a month in 64 MiB segments.
- **What to do:** raise the limit for `ingest` (systemd: `LimitNOFILE=`)
  above the segments the TTL retains, with room to spare.
- **Why:** older segments are opened once and read on demand through the
  open file; opening them on demand instead is a change of its own, due
  before cold storage. On master too.
- **Where:** `OpenLog.open`, `RetainedSegments`, ADR
  [0042](../../../docs/adr/0042-local-recovery.md) "Measurements".

### The audit log is still read whole at every start

- **What happens:** a start reads `audit.log` from its first record, and the
  audit is never deleted, so this part of start time grows with the log's
  lifetime (not with the TTL), by an entry per TTL deletion among others.
- **Why it's left:** cutting the audit into files a start no longer reads
  belongs with cold storage, out of scope for local recovery.
- **Where:** ADR [0031](../../../docs/adr/0031-audit-log.md) (Consequences),
  [0042](../../../docs/adr/0042-local-recovery.md) ("Not in scope").

### Entries lost from an audit log are noticed by nobody

- **You might expect:** a start, or `gregoreo verify`, finds that `audit.log` was
  cut or lacks entries in the middle, and writes them again from the log.
- **What happens:** both ask only that the entries are in order and that the last
  one does not lead the log. A start writes again what comes after the last
  entry, and only from the hot tail. Anything older stays lost, and so does an
  entry missing in the middle, wherever it was.
- **Consequence:** `deliver` follows the audit, so a notification lost there
  before `deliver` journaled it is never delivered.
- **What to do:** bring `audit.log` back from the newest copy of the same log, but
  only if the copy holds more entries than the file it replaces. A start adds to
  it only what follows its last entry and is in the hot tail, so an older copy
  can lose more than it brings back. It can also stop the start that is to add to it, and
  `gregoreo verify` does not say so beforehand: it writes nothing, so it does not try.
- **Why:** a crash leaves the audit behind by the last write at most, and that is
  what a start makes good. What could close it is `verify` deriving the audit
  again over its full read.
- **Where:** `AuditScanner`, `LogReader.recover`; ADR
  [0078](../../../docs/adr/0078-a-log-that-lost-data-is-refused.md) (Consequences).

### A data directory from before local recovery is refused

- **What happens:** `ingest` and `verify` exit 65 on a log whose snapshots are
  version 3 or older ("unknown snapshot version 3"), or whose
  `SegmentCompacted` has no size. No reader of an older format is kept.
  Since one check type (2026-12-13, ADR [0043](../../../docs/adr/0043-one-check-type.md):
  the series state carries a sample count) the snapshot is version 5, so
  a version-4 log is refused the same way ("unknown snapshot version 4").
  Since decisions are entries of their sample's record the snapshot is
  version 6, and a version-5 log is refused ("unknown snapshot version 5"),
  though no section of the snapshot changed: read without the number, such
  a log would replay with every decision decided but not recorded.
  Since a `Delivered` names its notifications (ADR
  [0082](../../../docs/adr/0082-delivered-names-its-notifications.md)) the snapshot is
  version 7 and the audit format 2. Since a check's definition is a fact (ADR
  [0085](../../../docs/adr/0085-a-checks-definition-is-a-fact.md)) the snapshot is
  version 8, as it holds the definitions in force, and the audit format is 3. Since a removed check's entry has a
  time (ADR [0086](../../../docs/adr/0086-a-checks-removal-is-a-fact-that-cites-its-definition.md))
  the audit format is 4. Since a config's list of checks is no fact any more (ADR
  [0026](../../../docs/adr/0026-config-from-the-repo-identity-and-config-applied.md)) the snapshot is
  version 9 and the audit format 5. Since a definition says which one it replaced (ADR
  [0087](../../../docs/adr/0087-a-bundle-of-reported-facts-is-one-record.md)) the snapshot is
  version 10, with the newest end too, and the audit format 6. Since no alert is caused by a definition (ADR
  [0089](../../../docs/adr/0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md))
  the snapshot is version 11 and the audit format 7. Where the
  audit's number is an older one too, the start names that and not the snapshot's, as it reads
  it first ("An older data directory is refused by the audit's format number", above).
- **What to do:** start such a shard from an empty data directory.
- **Where:** `snapshot_codec._VERSION`, ADR [0042](../../../docs/adr/0042-local-recovery.md)
  ("Older logs are refused").

### A start accepts a cited definition that it did not read

- **You might expect:** a `CheckRemoved`, or a `CheckDefined` that replaces another, that cites a
  wrong LSN refused by every reader.
- **What happens:** the log's reader refuses it only if the LSN lies in a segment it read, for a
  start the hot tail. Below that it accepts any. `gregoreo verify` reads every retained segment and
  refuses it there; below the oldest it prints `<identity> removed at LSN <n>: its definition at LSN
  <m> is beyond retention`, or `<identity> defined at LSN <n>: the definition it replaced at LSN <m>
  is beyond retention`, and exits 0. A wrong LSN still gets by neither: the store applies each fact
  and refuses one that does not cite the definition in force.
- **Why:** a check may be defined months before it is changed or removed, and retention deletes
  segments. Refused, such a fact would make the log unreadable once the definition had gone.
- **Where:** `CitedDefinitions` in `gregoreo/facts/infrastructure/log_checks.py`, ADR
  [0086](../../../docs/adr/0086-a-checks-removal-is-a-fact-that-cites-its-definition.md),
  [0087](../../../docs/adr/0087-a-bundle-of-reported-facts-is-one-record.md).

### Nothing bounds the state of the checks in a snapshot

- **You might expect:** the limit of 100,000 checks to bound the snapshot each segment begins with.
- **What happens:** it bounds how many definitions there are. A check's state adds 35 bytes for
  each series the check follows, and a check that fires adds its open alert and the notification
  while it is owed: 123 bytes measured with one short label, 307 with labels 184 bytes longer. With
  100,000 checks of 335 bytes the snapshot passes 64 MiB, a segment's size, at nine series a check
  if all are quiet, and at one if all fire with the longer labels.
- **Why:** a snapshot larger than a segment is no error, as a segment rolls by its events alone
  (`LogWriter.roll`). It costs disk at each roll and time at each start. A bound on the state would
  have to refuse a new series of a check, which is a decision of its own.
- **Where:** `snapshot_codec.encode`; the numbers are in
  [checks-cost.md](../../../docs/bench/checks-cost.md).

### A decision entry read alone trusts its `BACK`

- **You might expect:** every decoder of a decision entry checks that its
  `BACK` lands on its sample.
- **What happens:** only `decode_record`, which has the whole record, checks
  it. `decode_entry` reads one entry without its neighbours (as a `.col`
  stores non-sample entries), so a `BACK` one byte off decodes, to a cause
  one byte off. The pairing there is guarded by the `.col`'s physical hash
  and `expand`'s chain hash instead. The one check it makes of `BACK` is
  that the cause is not before the log's start (`lsn - BACK >= 0`).
- **Where:** `event_log.decode_entry`, `decision_codec.py`.

### A `.col`'s items are checked at their real LSNs, even by `expand`

- **You might expect:** `expand` can check a non-sample item of RECORDS at
  any LSN, since it rebuilds the record's bytes and the chain hash checks
  the LSNs afterwards.
- **What happens:** it tracks the LSN of every rebuilt record through the
  frame, as `skim` does, and checks each item at the LSN its entry has in
  the segment. A decision read alone is refused when its cause, `lsn -
  BACK`, would be before LSN 0, so checked at a placeholder (such as
  `HEADER_SIZE`) every decision, `BACK` 25 or more, would be refused.
- **Why:** an item is read through `decode_entry`, the one reader of an
  entry alone, so `skim` and `expand` refuse the same items.
- **Where:** `compacted.expand`'s `_expand`, `compacted._non_sample`.

### A `.col` being written counts toward the disk limit

- **You might expect:** a disk limit counts the segments, one file each, so a
  compaction in progress changes nothing until it commits.
- **What happens:** `LogWriter.size()` (`ingest`) counts every file on the medium but
  the audit, a partial `.col` included, from its first record. While a job
  is open, its segment takes its `.seg` plus what of its `.col` is written,
  so a roll in the middle of a job can find the log over the limit and
  delete one segment more than it would have a moment later, once the
  `.seg` is retired.
- **Why:** the limit is what the disk holds, and the `.col` is on the disk.
  Leaving it out would let a job push the disk past the limit by up to a
  `.col` (a twentieth of a segment, for real data) with nothing counting it.
- **Where:** `LogWriter.size` (`ingest`), ADR [0040](../../../docs/adr/0040-compacted-segments.md)
  (Consequences); `test_size_counts_a_partial_col`.

### Every append is synced, and a compacted segment costs one fsync per record

- **What happens:** every write to the log (a batch, a fact, a piece of a `.col`)
  is fsynced before it counts. Compaction writes a `.col` in 64 KiB records,
  so its fsyncs scale with the segment's size, not with its number of series.
- **Why:** the WAL is the only source of truth; nothing is acknowledged that a
  power cut could take back.
- **Where:** ADR [0003](../../../docs/adr/0003-sync-every-record-and-torn-tail-recovery.md),
  [0039](../../../docs/adr/0039-the-disk-medium.md), [0040](../../../docs/adr/0040-compacted-segments.md) ("Packed records, because every
  append is synced").

### A segment spanning more than 2 GiB is not compacted

- **What happens:** a segment longer than `MAX_COL_SPAN` (2**31 bytes) stays a
  `.seg`; compaction skips it, and building one is refused.
- **Why:** the bound is a format constant, checked before anything is
  decompressed, so a forged `.col` can't make recovery inflate an unbounded
  amount. A bound taken from the file itself would protect nothing.
- **Where:** `gregoreo/facts/infrastructure/compacted.py`, ADR [0040](../../../docs/adr/0040-compacted-segments.md) ("Format bounds").

### How small a `.col` gets depends on your values

- **What happens:** timestamps at a steady interval and values with few decimal
  digits compress to about a byte per sample (1.1 for a real node_exporter,
  with 8 MiB segments; 2.4 with 1 MiB ones, since a block of few samples
  costs more per sample). Full-precision floats become
  long decimal mantissas (or raw 8 bytes, when a block's values can't share
  one exponent, and for NaN, infinities and -0.0) and compress far less.
- **A single zero costs a block its exponent:** `0.0` is the decimal (0, 0),
  so one zero among round values (thousands, say) pulls the block's shared
  exponent down to 0, and every other mantissa carries its zeros again:
  4096 round thousands take 6,375 bytes, 10,924 with 2% zeros among them.
  Deliberate in format version 1; a zero that fits any exponent changes
  what the encoder writes and the decoder accepts, so it waits for a
  format version 2, if real data shows the cost (the node_exporter figures
  include its zeros).
- **Why:** compaction is lossless, bit for bit, NaN payloads included, so values
  are never rounded to fit.
- **Where:** `gregoreo/facts/infrastructure/column_codec.py`, ADR [0040](../../../docs/adr/0040-compacted-segments.md) ("The codec",
  "Measurements").

### `read_series` answers segment by segment, by series ID, not in time order

- **You might expect:** a range read returns samples sorted by time, or in the
  order they were written.
- **What happens:** segments come oldest first; within a segment, series come
  by ID ascending, each series' samples in time order. Two series' samples
  interleave in time only across segments. A caller that wants one time
  order across series sorts.
- **Why:** it is the order a `.col` stores its blocks in, so a `.col` is read
  in one pass over its index, and a `.seg` is sorted into it. One order for
  both forms is what lets a test compare a store with its compacted self.
- **Where:** `RetainedSegments.read_series` in `gregoreo/facts/infrastructure/segments.py`,
  `tests/test_read_series.py`.

### A range read checks only what it reads

- **You might expect:** reading from a `.col` checks the whole file, as a full
  read (`gregoreo verify`) does.
- **What happens:** `read_series` reads a `.col`'s end, index and header, and
  the blocks its index picks, each record under its CRC. It doesn't check the
  physical hash or the blocks it skips. The index must be in the order its
  builder writes (series, then time, no block named twice, a series' blocks
  apart in time), a decoded block must match its entry (series, count,
  first and last time), and its times must strictly increase, or the read
  raises `WALCorrupted`. So the one lie a range read can't see is an
  omission: an entry left out of the index, or one whose time range makes
  the read skip its block, leaves those samples out of the answer. A
  sample is never returned twice or out of order.
- **A record it reads must frame whole:** each `COL_BLOCK` record a range
  read decodes from must be blocks head to head that fill it, as `expand`
  frames it, and the entry must name one of those blocks. So a read refuses
  a record whose blocks don't fill it, or an entry that names no block of
  it, even when the block it wants is intact. Damage inside another
  block's body is not seen: the read returns correct data and succeeds. A
  successful range read is no proof the file is whole.
- **Why:** checking the whole file would decode every block, which the index
  exists to avoid; framing a record walks its 12-byte block heads, no zstd
  (at worst about 35 times one block's decode, for one block wanted from a
  record of 1,722 one-sample blocks). Every `.col` is checked whole, index
  against blocks included (`compacted.expand`), by its builder before it is
  committed, and afterwards by `gregoreo verify`: a start no longer reads
  it. While `ingest` runs, bit rot in what a read touches is caught by each
  record's CRC; changed bytes under a CRC that still matches are a forgery
  (see below), not rot.
- **Where:** `compacted.read_tail`, `compacted.select` and `compacted.read_block`
  in `gregoreo/facts/infrastructure/compacted.py`; fuzzed in
  `tests/test_fuzz_decoders.py`,
  `test_every_reader_refuses_a_block_whose_times_do_not_strictly_increase`;
  the framing rule in ADR [0040](../../../docs/adr/0040-compacted-segments.md) (amendment):
  it fixed a bug present since compaction was merged, where a range read
  returned a block `expand` refused.

### The `.col` hash detects damage, it doesn't prove origin

- **What happens:** the sha256 in `COL_END` catches torn or flipped bytes. Anyone
  who can write to `wal/` can also recompute it.
- **Why:** integrity, not authentication; protecting the data directory is the
  filesystem's job.
- **Where:** ADR [0040](../../../docs/adr/0040-compacted-segments.md) ("Lossless, proven by the builder; integrity, not
  authentication").

### A `.col` that belongs to another log is refused, not deleted

- **What happens:** if `wal/` holds a `.col` whose log id isn't this log's (for
  example, copied from another shard), `ingest` refuses to start and leaves the
  file alone. It never deletes data it can't account for.
- **Where:** ADR [0040](../../../docs/adr/0040-compacted-segments.md) ("Recovery").

### A phase entry's series is not in its bytes

- **You might expect:** `PhaseEntry.series` written in the audit body, as
  its other fields are.
- **What happens:** the body holds the series' labels once, in its cause:
  the sample's labels or the dropped series'. `PhaseEntry` refuses a
  `series` different from them (`ValueError`), so an entry built with
  another one can't be encoded, and a decoded one always has its cause's.
- **Why:** one encoding per fact. Two copies of the labels would be 20 to
  200 bytes more per edge, and a body whose copies disagree would decode
  to an entry that encodes back to other bytes.
- **Where:** `PhaseEntry` in `gregoreo/facts/domain/audit.py`,
  `encode_phase_body` in `gregoreo/facts/infrastructure/phase_entry_codec.py`.

## Reading the log

### A read error never stops the reader; damage seen twice does

- **You might expect:** an I/O error reading the WAL or the audit to show
  as `series_problem` or `audit_problem`, or a chart to say nothing is
  wrong.
- **What happens:** an `OSError` (EIO, EMFILE, EACCES) is never believed:
  it is a doubt, read again on every poll for as long as it lasts. The
  header says "retrying" and a banner names the error; the audit is folded
  anyway. A chart whose series the cache has not read yet says `the series
  log could not be read on the last poll (<the error>); it is read again
  on the next one`; a held series answers its points with the note `…; the
  chart may end short`. The next clean poll clears it all. Damage (a
  record that does not decode) is believed when the next poll meets the
  same verdict at the same place: then `problem`, sticky, and every chart
  says `the log refused the read: <the error>`. Another log, rewritten
  bytes or a shorter file is believed at once.
- **Why:** "no series" would be false: the series exists, the log could
  not be read. An environmental fault (too many open files under a burst
  of streams, a remount) lasts as long as it lasts; believing it on a
  second look stopped the reader for good, until a restart. The cost: a
  file made unreadable for good reads "retrying" for ever, never stopped.
- **Where:** `judge` and `TRANSITIONS` in
  `gregoreo/facts/infrastructure/second_look.py`; `SeriesCache.read` in
  `gregoreo/query/application/series_cache.py`, `LogInDoubt` and `series_window`
  in `gregoreo/query/application/chart.py`.

### A log opened beside `ingest` may have to be read again, in known cases only

- **You might expect:** a `LogReader` that opened its files to read them to
  the end whatever `ingest` does, or any file deleted meanwhile to spoil the
  read.
- **What happens:** once the log is opened, a deletion matters in two cases
  only.
  - The fact of the deletion is in a segment begun after the opening, which
    the reader never reads. If the file is of a segment that was closed at the
    opening, the reader's manifest still names it: a local read refuses
    (`WALCorrupted`, "the manifest lists … which the medium doesn't hold"); a
    full read has read the segment through its open file, so it stands and
    names the file in `LogReader.gone()`. If the file is of the segment that
    was active at the opening, no manifest names it: a local read stands and
    says nothing, and a full read names it in `gone()`.
  - A `.col` the reader opens only at the end is deleted: one listed beside
    its `.seg`, or one named by a `SegmentCompacted` it read. Nothing of it
    was read, so both modes refuse (`FileNotFoundError` or `WALCorrupted`).

  Every read that is not refused is whole: each segment it replays, up to the
  last record written there when the reader reached its end. A deletion whose
  fact is in the segment the reader reads last is explained by the log itself.
  Before that, a file deleted between the reader's listing and its open makes
  the opening raise `FileNotFoundError`.
- **What to do:** open the log again; opened after the deletion, it is whole.
  `query` and `verify` do. `verify` does not read again for a file in `gone()`
  that a fact, read afterwards, explains; with no fact it refuses the log.
- **Why:** a reader holds no lock, and `ingest` does not wait for one.
  Refusing is the only answer a local read has: a file its manifest names,
  gone with no fact known to it, looks like a lost one. The segment active at
  the opening was read to its end, so nothing of the answer depends on its
  file.
- **Where:** `FilesCheck.settle_forms` and `FilesCheck.check_files` in
  `gregoreo/facts/infrastructure/files_check.py`, `LogReader.gone` in
  `gregoreo/facts/infrastructure/log_reader.py`; held by
  `test_an_opened_log_read_later_is_refused_only_when_its_facts_do_not_say_why`
  (`tests/test_reader_beside_writer.py`).

## The port

### A body of the port cut between two blocks still decodes

- **You might expect:** `port_codec.decode` refuses a BODY shorter than its head says,
  as every other damage.
- **What happens:** a SAMPLES body is blocks to its end. Cut where a block ends, it is
  another valid body with fewer samples, and `decode` returns it. Bytes missing from
  the padding pass too.
- **Why:** `decode` is given what the head announced and trusts its caller for that. The
  check would repeat what whoever reads a socket has to do anyway: wait until all
  the bytes are there.
- **What to do:** give `decode` exactly `Head.length + Head.padding` bytes.
- **Where:** `gregoreo/facts/infrastructure/port_codec.py`, the comment in
  `Connection.read` (`gregoreo/ingest/adapters/port/port_server.py`).

### A data directory made again refuses every bundle decided on the one before

- **You might expect:** a check defined in an emptied data directory by a client that kept what it
  had read, as the log is empty and nothing is in the way.
- **What happens:** the bundle is refused with code 20. The new log has another id, and the bundle
  carries the id of the log its client read.
- **Why:** LSNs are places in one log, and the new one gives the same ones again: the same checks
  defined in the same order stand at the same LSNs. An old REPLACES would then name another fact
  by accident, and an old first definition would bring back a check that was removed since.
- **What to do:** read the audit of the new log and decide anew. Keep no LSN over a change of the
  data directory.
- **Where:** [port.md](port.md#how-ingest-judges-a-bundle), ADR
  [0088](../../../docs/adr/0088-the-port-takes-bundles-and-no-fact-is-accepted-twice.md) ("A bundle
  names its log").

### A data directory put back from a copy can take an old bundle

- **You might expect:** the same protection as in a directory made again.
- **What happens:** the copy keeps its log's id, so code 20 sees nothing. What refuses a bundle
  decided on the log as it was before is code 19 alone, for a READ_UP_TO beyond the end of the log,
  and only until the log has grown past it. After that the bundle is judged like any other, though
  the LSNs above the copy's end now belong to other facts.
- **Example:** a client read up to 5000, and the copy ends at 3000. A first definition by that
  client is refused while the log ends below 5000. At 6000 it passes if nothing ended above 5000,
  also when the check was removed at 4000, in the log as it is now.
- **What to do:** after a copy was put back, have every client read the audit again before it
  reports anything from before, a bundle that it got no answer to included.
- **Why it is left:** nothing in the copy says that it is one.
- **Where:** [port.md](port.md#how-ingest-judges-a-bundle), ADR
  [0088](../../../docs/adr/0088-the-port-takes-bundles-and-no-fact-is-accepted-twice.md)
  (Consequences).

## Testing

### A `.col` record is not a unit you can decode alone

- **What happens:** each column stream (`COL_RECORDS`, `COL_FRAME`, `COL_INDEX`)
  is one zstd frame cut into 64 KiB records. Only the joined records
  decompress. A test or tool that reads one record of a stream fails as soon
  as a stream grows past one record, and small test data hides it.
- **Where:** `gregoreo/facts/infrastructure/compacted.py`, ADR [0040](../../../docs/adr/0040-compacted-segments.md) ("The `.col` is a
  record file").

### A segment written straight to the log must keep each series in time order

- **You might expect:** a test can write any samples through `LogWriter`
  (as `tests/test_compacted.py` does, below the store) and compact them.
- **What happens:** the log takes them, but `build` refuses the segment
  (`CompactionFailed`) if a series' samples don't strictly increase in
  time: every reader of a `.col` block refuses one whose times repeat or
  go back. A store never writes such a segment (its registry refuses an
  out-of-order sample), so property tests that draw raw times sort them
  per series first (`_in_time_order` in `tests/test_compacted.py`).
- **Where:** `compacted.read_block`, ADR [0040](../../../docs/adr/0040-compacted-segments.md)
  ("A block's times strictly increase").

### `MemoryMedium.replace` changes a file under its open handles

- **You might expect:** `replace` puts a new file in place of the old one,
  as a `rename(2)` over it would, so a log already holding the file keeps
  reading the records it had.
- **What happens:** the file is rewritten in place, but a handle opened
  before `replace` keeps the end it knew until it recovers again. Until then
  `read` stops at the old end, so a record added past it is not seen, and
  `append` refuses (`OSError`, nothing written) if the file no longer ends
  there. Only where the last record ends is compared, not the file's length
  as a `WriteAheadLog` does on disk: after damage that leaves that end where
  it was (a record cut from the middle, say), the model takes the append and
  the disk would refuse it. `follow` goes by
  the file as it is now, before any `recover`: it gives a held handle the new
  records, and raises `WALCorrupted` on a torn record in the middle. To give
  a live handle the old records and a new file to everyone opening it
  afterwards, `delete` the name first; `replace` then creates a new file.
- **Why:** damage on disk (a flipped byte, a cut, a file copied over
  another) is seen by a process that already holds the file, and the damage
  tests that change a file under a live log rely on that. `replace` is not
  a write of the process either, so it does not count against `fail_after`.
- **Where:** `MemoryMedium.replace` and `MemoryRecordFile.append` in
  `gregoreo/facts/infrastructure/medium.py`,
  ADR [0023](../../../docs/adr/0023-core-first-over-a-storage-medium.md),
  [0024](../../../docs/adr/0024-tested-like-sqlite.md).

### A damaged record on the model keeps its size, a torn write does not

- **You might expect:** `TORN` stands for any bytes that are not a valid
  record, wherever they are.
- **What happens:** `TORN` is a torn write at the tail, fewer bytes than a
  header, and a file's size counts it so. A record damaged where it stands
  (a flipped byte) is a `Torn` of the record's own size,
  `Torn(HEADER_SIZE + len(payload))`. Put `TORN` in the middle of a closed
  segment instead and a start refuses at once: the manifest lists the
  segment's old size, which the model no longer holds. On disk the same
  damage keeps the size, the start goes through, and only a full read
  refuses.
- **Why:** the model medium is the oracle the crash sweeps trust, and it
  must see recovery as the disk does; the size is one of the things a start
  checks.
- **Where:** `Torn` in `gregoreo/facts/infrastructure/medium.py`;
  `tests/test_damage_agreement.py`.
