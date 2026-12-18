# Gotchas: the facts' language

Behaviour of the checks and the domain events that is correct, deliberate,
and still likely to surprise you. Each entry says what you might expect,
what happens instead, why, and where the decision is recorded. A gotcha that
spans packages stays in the root [gotchas](../../../docs/gotchas.md).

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
  - **an HA pair** whose replicas both get through (no `ha` config, ADR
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
  [the phase machine](checks.md#the-phase-machine-drawn) show the dip, the
  NaN, the gap and `debounce 1`; a test runs each of them.
- **Where:** `Samples` and `Duration` in
  [`checks/debounce.py`](../domain/checks/debounce.py),
  [`checks/threshold.py`](../domain/checks/threshold.py) (`_held`),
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
- **Where:** `_RENAMED_KEYS` and `_parse_debounce` in
  [`config.py`](../../config.py), ADR [0043](../../../docs/adr/0043-one-check-type.md).

### A check warms up from the hot tail only, not from all retained data

- **You might expect:** a check added at runtime, or one restarted without
  saved memory, replays everything the log still holds.
- **What happens:** it replays only the samples from the start of the newest
  closed segment onward (the "hot tail"), on subscribe and on restart alike.
  Older samples are still stored and readable; they just don't reach checks.
  Series definitions and drops below the hot tail come from the catalog,
  HA leaders from the hot tail's snapshot, and both then from the hot tail
  itself. A check restored from a snapshot keeps its saved memory.
- **Consequence:** a check with a long window (say a `debounce` longer than a
  segment's span) may start without the history that would let it fire at
  once. It fires once enough new samples arrive.
- **Why:** checks work on fresh data, and compacted history (`.col`) never has
  to be decoded for alerting.
- **Where:** ADR [0040](../../../docs/adr/0040-compacted-segments.md) ("The hot tail"), which narrows ADR
  [0029](../../../docs/adr/0029-retention-ttl-per-tenant.md); [0042](../../../docs/adr/0042-local-recovery.md)
  (a start reads only the hot tail).

### A plain projection warms up from the hot tail too

- **You might expect:** a projection that isn't a check (one you `subscribe`
  in a test or an embedding) sees every retained event when it starts.
- **What happens:** like a check, it gets the hot tail: the catalog's
  definitions and drops below it, then every event from the newest closed
  segment on. The same on `subscribe` and after a restart.
- **What to do:** a projection that needs the whole retained log reads it
  through `read_series`.
- **Why:** a restart replays only the hot tail, and live must not see more
  than a restart would. Production subscribes only checks.
- **Watch out (tests):** a full-read store (`TenantLog(full_read=True)`)
  replays the whole log into a plain projection, so it is no oracle for how
  one warms up.
- **Where:** `TimeSeriesStore.subscribe`, ADR [0042](../../../docs/adr/0042-local-recovery.md)
  ("The replay crosses every start").

### A check removed from config and added back is a new check

- **You might expect:** re-adding a check with the same identity resumes where
  it left off.
- **What happens:** removing it closes the identity (`CheckRemoved`). Added back,
  it starts fresh and warms up from the hot tail, even if the newest snapshot
  still holds the memory of the old one.
- **Why:** that memory would reach back across a period when the check didn't
  exist.
- **Also:** added back with an identical definition, it gets the same identity
  again: the name and the hash of the definition are the same. Only its
  memory starts fresh.
- **Where:** ADR [0026](../../../docs/adr/0026-config-from-the-repo-identity-and-config-applied.md),
  ADR [0040](../../../docs/adr/0040-compacted-segments.md) ("The hot tail").

### Subscribing the same identity twice may restore the older memory

- **What happens:** `store.subscribe` (a tool for tests and embedding, not a
  config path) can subscribe a check whose identity is already in the newest
  snapshot. If no segment rolled since, the next restart restores the memory
  saved for the older object, which may differ from what the newer one held
  just before the restart.
- **Why it's accepted:** it can't happen through config, and at-least-once
  delivery makes the possible repeated notification harmless.
- **Where:** ADR [0040](../../../docs/adr/0040-compacted-segments.md) ("The hot tail"); `subscribe` in `gregoreo/application/store.py`.

### Where the hot tail starts depends on where segments rolled

- **You might expect:** two stores fed the same samples warm a check up from the
  same samples.
- **What happens:** the hot tail is defined by position (the newest closed
  segment), not by time. Facts take space in the log too: a store that
  compacted wrote `SegmentCompacted` facts, so its segments can roll at other
  samples, and its checks warm up from a slightly different first sample.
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
  side before the batch is written (`Deciding`, through its `CheckBatch`),
  so the decisions go into the sample's record, and once in `apply`, after
  the record is durable. Replay evaluates once. A NaN, or a series the
  check doesn't track, reaches no `evaluate` either way.
- **Why:** the check may change only once the record is durable, and its
  decisions must be in that record. Options were a second record for the
  decisions (one more sync per batch, and a crash between the two leaves
  samples without them) or committing the tentative state (a second path
  that changes a check). A constant factor in the reference; counted as
  operations, never timed.
- **Where:** `gregoreo/application/deciding.py`, ADR
  [0049](../../../docs/adr/0049-decisions-are-facts-in-the-wal.md).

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
- **Where:** `Deciding` in `gregoreo/application/deciding.py`,
  `append_batch` in `gregoreo/application/store.py`.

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
- **Where:** `inert` in `gregoreo/application/deciding.py`, ADR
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
- **Where:** `mismatched` in `gregoreo/application/deciding.py`, ADR
  [0049](../../../docs/adr/0049-decisions-are-facts-in-the-wal.md).

### A mismatch's own recorded decisions are audited, an apply raise's are not

- **You might expect:** a quarantined check's decisions at the sample it
  was quarantined at treated alike, whatever quarantined it.
- **What happens:** at the sample of a `DecisionMismatch`, the recorded
  decisions stay in the audit: they are what ran live, and may have gone
  out. At the sample where `apply` raised, they are inert: the check broke
  on that sample. Later samples' decisions are inert either way.
- **Where:** `inert` in `gregoreo/application/deciding.py`, ADR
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
- **Where:** ADR [0049](../../../docs/adr/0049-decisions-are-facts-in-the-wal.md).

### A check coming back is held to the record only from its config on

- **You might expect:** every applied identity's replayed decisions are
  compared with the recorded ones.
- **What happens:** an identity a `ConfigApplied` left out and a later one
  brought back (or whose quarantine a `ConfigApplied` closed) warms up over
  the hot tail and may decide where the record holds nothing of it. Its
  decisions are compared only past the last `ConfigApplied` that left it
  out. A check warming up, held until its snapshot, before the hot tail or
  quarantined is not compared at all.
- **Where:** `compared` in `gregoreo/application/deciding.py`.

### The replay comparison sees the active segment only, and a quarantine has no re-arm

- **You might expect:** a start, or `gregoreo verify`'s full read, to hold
  the whole retained log's decisions to what the checks decide again.
- **What happens:** only the decisions from the newest snapshot on are
  compared. A check with a snapshot section sits out until it; any other
  check is not applied before it. A changed `evaluate` that differs only
  on samples behind the newest snapshot is never seen, and after the next
  roll nothing can see it. A check that was quarantined stays so when the
  fixed release starts: there is no re-arm. The way back is to remove it
  from the config and restart, then add it back and restart. Its alerts
  are closed by `CheckRemoved`, it warms up over the hot tail as a new
  check, and its firing alerts are announced again.
- **Why:** a start trusts the snapshot and replays the hot tail (ADR
  0042); the comparison runs where replay runs. The release test is the
  suite's own: every fixture log replayed, none quarantined.
- **Where:** `DecisionLedger` and `compared` in
  `gregoreo/application/deciding.py`, ADR
  [0049](../../../docs/adr/0049-decisions-are-facts-in-the-wal.md).

### A release that bumps `EVALUATION_SEMANTICS` announces every firing alert again

- **You might expect:** a release that changes no config to leave every
  check's identity as it was.
- **What happens:** `"semantics"` is part of every threshold check's
  definition, so a bump gives every check a new identity. The start's
  `ConfigApplied` removes the old ones (their alerts closed by
  `CheckRemoved`) and adds the new: each warms up over the hot tail, and
  its firing alerts are announced again. Nothing is quarantined.
- **Why:** the other way, every check would meet its own recorded
  decisions, decided by the old code, and be quarantined for a
  `DecisionMismatch`: the whole fleet at once, with no re-arm.
- **Where:** `EVALUATION_SEMANTICS` in
  `gregoreo/facts/domain/checks/threshold.py`, ADR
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
- **Where:** `SeriesCheck.version` in `gregoreo/facts/domain/checks/base.py`,
  `tests/test_evaluation_semantics.py`.
