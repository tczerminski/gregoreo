# Local recovery: a start that reads only local state, and memory bounded by the hot tail

Status: draft (2026-12-12), waiting for the user's approval. This is stage 1 of cold storage; stage 2 (backends as output adapters) gets its own spec.

## Intent

Cold storage will move closed `.col` segments to remote backends, and keep
locally only the active segment and the newest closed one (the hot tail).
The user decided that **a restart reads only local state**. Downloading
the whole TTL window at every start would cost transfer fees and minutes
to hours of start time. Cold segments are fetched only when data is read,
and are verified then.

Two things stand in the way today, and this stage removes both, before any
backend exists:

1. **Recovery reads every retained segment.** It does so for the hash-chain
   check, for the quarantine pre-pass (ADR 0038), and to refill the
   registry.
2. **The registry keeps every sample within the TTL in memory**
   (`Series.samples`, ADR 0027's "the registry needs the samples"). So
   memory grows with the TTL. The stack benchmark shows it: "gregoreo
   keeps every sample in memory".

User decisions (2026-12-12):
- Option (b): start from local state, with a full check available as a
  separate command.
- The registry keeps only the hot tail. A resent sample older than the hot
  tail is refused as late, where today it is accepted as a duplicate.
- Two stages: this one first, with no network involved.
- **The condition: exhaustive SQLite-style testing.**

## Goals

- **A start reads at most:**
  - the catalog (definitions);
  - the newest closed segment and the active one (the hot tail);
  - the snapshot at the start of the active segment;
  - the manifest.

  It never reads an older segment's records. Start time no longer grows
  with the TTL.
- **The registry's memory is the hot tail.** It holds:
  - the samples from the start of the newest closed segment on;
  - each series' newest sample, whatever its age within the TTL, so that
    `latest` answers as it does today;
  - each series' newest time, for the out-of-order guard (it already does).

  Memory no longer grows with the TTL.
- **A manifest of closed segments**, in every snapshot, is the hash chain's
  local anchor. Each entry holds the segment's start, its end, its chain
  hash, its form (`.seg` or `.col`) and, for a `.col`, its physical hash.
  - A missing, extra or replaced segment is caught at start without reading
    it: by its presence and size, against the manifest.
  - Cutting the log from the front no longer looks like retention. This is
    the anchor the user asked for "before or with cold storage" (ADR 0027:
    "the oldest retained segment's own `PREV_HASH` isn't checked").
- **`gregoreo verify`.** A command that reads every retained segment, checks
  each one's chain hash, and for a `.col` its physical hash, against the
  manifest and the chain, and exits non-zero on any mismatch. That is the
  full check option (b) defers, the counterpart of `thanos tools bucket
  verify`.
- **Live equals restart, still.** Everything the live store answers equals
  what a restart at that moment answers: `latest`, `read_series`, check
  state, the durable LSN, and the resend-versus-late decision.

## Non-goals

- Backends, uploads, remote reads, and adapters (stage 2).
- A read cache.
- Changing the codec or the `.col` format.
- Making `read_series` faster. It already reads from the log, not from
  memory (ADR 0040, "The read API").

## Anti-goals

- **A start that silently trusts a log it hasn't checked.** Whatever the
  start doesn't read, it checks against the manifest (presence, size, and
  form). What it can't check without reading is stated in ADR and gotchas,
  and is `verify`'s job.
- **Live and restart diverging on any answer.** That is the user's rule.
- **A manifest that can disagree with the files after a crash at any
  syscall.** The crash sweeps must prove it can't.
- **Any regression in alerting.** Checks already warm up from the hot tail
  only (ADR 0040), so they need nothing older.

## The behaviour that changes for users

- **A resent sample older than the hot tail's start is refused as late**
  (`OutOfOrderSample`, 400 to the sender), where today it is accepted as a
  duplicate (204). Prometheus and vmagent resend within minutes, and the
  hot tail at 64 MiB covers hours. This goes in ADR 0029's live-equals-restart
  amendment and in gotchas.md.
- **Start time and memory become constant** in the TTL. Measure both:
  - before and after;
  - on the same data;
  - in ADR 0042's Measurements.

## Design (decided)

1. **The registry evicts by position.** When the newest closed segment
   changes, that is at a roll, the registry drops each series' samples
   older than the new hot tail's start, keeping the series' newest sample.
   - This is the same predicate a restart applies when it replays from the
     hot tail.
   - It joins today's eviction by time (`evict_before`, TTL), whichever is
     later.
2. **Resends:** `value_at` searches what is held. A resend older than that
   is late. Live and restart hold the same, so they decide the same.
3. **The manifest** is a new snapshot section, encoded by
   `snapshot_codec`, with a version.
   - The manifest at LSN L lists exactly the closed segments retained at L.
   - Events after the snapshot change it, and replay applies them: a
     `SegmentCompacted` changes a form and adds the physical hash, and a
     deletion removes the oldest.
   - If a deletion isn't a durable fact today, it becomes one, so that the
     manifest is always derivable from the snapshot plus the events after
     it. Whether that is a new fact, or the roll's own snapshot, is left to
     the builder; the invariant and the crash sweep are not.
4. **Recovery:**
   1. Read the catalog.
   2. Check the files on disk against the snapshot's manifest, as advanced
      by the hot tail's events: names, forms and sizes. Any mismatch is
      corruption (exit 65), and the log is left as found (ADR 0024).
   3. Check the chain within the hot tail by reading it, and check its
      oldest segment's chain hash against the manifest entry.
   4. Run the pre-pass over the hot tail only. Facts older than the hot
      tail live on in the snapshot's `problems`, as they already do past
      retention.
   5. Replay from the hot tail's start.
5. **`gregoreo verify [--data DIR]`:**
   - Exit 0 when the whole retained log matches the chain and the manifest.
   - Exit 65 on a mismatch, naming the segment and the check that failed.
   - Exit 2 on unusable arguments.

   It reads every segment and changes nothing, so it is safe to run beside
   `serve`.
6. **ADR 0042** records all of this with its options. ADRs 0027 (the
   recovery steps, the oldest `PREV_HASH`), 0029 (live equals restart, and
   resends), 0038 (the pre-pass scope) and 0040 (the start-time cost note)
   are amended. The glossary gets: manifest, eviction by position, verify.

## Testing (the user's condition, binding)

- **Crash sweeps.** A crash at every syscall of a roll, an eviction, a
  compaction commit, a retention deletion, and a forced deletion is
  followed by a restart. After each:
  - the manifest equals the files;
  - the restart refuses nothing it shouldn't;
  - every answer equals the model.

  Run under `for_each_syscall_failure` on both media.
- **Equivalence machine.**
  - A Hypothesis state machine: writes, rolls, compactions, retention,
    forced deletions, drops, config changes and quarantines.
  - At every step, a store started from local state equals a store started
    by a full read, which is kept as a test-only oracle: today's recovery
    path, retained in the tests.
  - Compared: `latest`, `read_series`, check states, problems, pending, the
    durable LSN, and the resend decision for a drawn resend.
- **Live equals restart.** A twin restarted at every step answers like the
  live store, including resends at the hot tail's boundary.
- **Refusal tests.** Each of these is refused at start (exit 65), and the log
  is left as found:
  - a segment missing from the middle or the front;
  - an extra segment;
  - a segment replaced by another of the right size (caught by `verify`,
    and by the start only within the hot tail; the gotcha states this);
  - a `.col` replaced by its `.seg` or the reverse, against the manifest's
    form;
  - a manifest from another log;
  - a truncated manifest.
- **Fuzz** the manifest section's decoder in tests/test_fuzz_decoders.py:
  any bytes give a manifest or a refusal, nothing else.
- **`verify`:**
  - a differential (it accepts exactly what a full-read recovery accepts);
  - a refusal test per damage kind;
  - a test that it writes nothing (the file tree is identical before and
    after).
- **Time-lapse.** The existing compaction and retention time-lapses gain
  restarts from local state, and assert that memory stays bounded: the
  samples held never exceed the hot tail plus one per series.
- **100% branch coverage**, with and without the fuzz file, as always.

## Constraints

- No new runtime dependencies.
- No new stateful file. The manifest is a snapshot section, inside the WAL.
- Python is the readable reference: why-comments with options, gotchas and
  glossary entries, and an ADR for every decision.

## Settled after the builder check (Claude's calls, correctable)

1. **`latest` after a local start.** Today the snapshot keeps only each
   series' newest time. It gains each series' newest **sample**: time,
   value bits, and the LSN it was written at.
   - Every deletion (see 3) trims the newest samples whose LSN lies in the
     deleted segment, both live and in replay. So `latest` answers the same
     live and after a restart, and the same as today: a forced deletion
     still removes what it deleted.
   - Cost: about 16 bytes more per series in every snapshot. This is a
     snapshot codec version bump, recorded in ADR 0042.
2. **The manifest entry also holds the segment's newest sample time**,
   which TTL retention deletes by (`newest_timestamp`), **and its size in
   bytes**, for the `.col` too. So retention runs, and presence and size
   are checked, without reading the segment.
3. **Every deletion becomes a durable fact before the file goes.** That is
   TTL deletion, forced deletion and compaction's retire, following the
   "record why first" rule `RetentionForced` already follows. The manifest
   is the snapshot's manifest advanced by the facts after it, at every LSN.
   - Crash leftovers that are legitimate today stay tolerated and are
     repaired by today's rules, decided by the manifest and the facts:
     - a `.col` with no fact (an uncommitted job);
     - a `.seg` beside a committed `.col` (retire not reached);
     - a newest segment without a whole snapshot.
   - Anything else extra or missing is corruption.
4. **`verify` is the full-read recovery, in read-only mode.** It is the
   same code that serves as the tests' oracle, so it checks everything a
   full read checks:
   - the chain and the physical hashes;
   - the catalog against the segments;
   - the lineage;
   - HA leaders against every snapshot;
   - the audit not leading the log;
   - snapshot sections that the store refuses.

   Beside `serve`, a segment that disappears or changes form during the
   read is accepted only if the log's facts, read again at the end, say it
   was deleted or retired. Otherwise it is a mismatch.
5. **The HA seed after a local start** comes from the hot tail's snapshot
   and is trusted, like every other snapshot field. The ADR 0034 check of
   every snapshot against the replay moves to `verify`. This follows the
   user's option (b): the start trusts local state, and the full check is
   a separate command. It goes in ADR 0042 and in gotchas.
6. **Plain projections and Observers.** Production subscribes only checks.
   Plain projections exist only in tests. After a local start every
   projection warms up from the hot tail, as checks already do (ADR 0040),
   and a projection that needs the whole retained log must read it through
   `read_series`. This goes in ADR 0042 and in gotchas.
7. **Eviction by position:** at each roll, the registry marks each
   series' sample count, so it knows where the new segment begins in that
   series' list. When a segment leaves the hot tail, each series drops the
   samples before that segment's mark and keeps its newest sample.
   - Cost: two integers per series, and O(series) work at a roll, which the
     roll's snapshot already does.
   - No segment is read on the writer thread.
8. **The oracle** is today's full-read recovery with the new eviction by
   position. Both hold the hot tail, so their resend decisions agree by
   construction. The old behaviour, keeping every sample, is not an oracle
   any more.
9. **Catalog checks for segments older than the hot tail** (stray entries,
   disagreement) are `verify`'s job, recorded in a gotchas entry. The
   catalog can lag the log only in the active segment, so the start's
   repair stays local.

## Left to the builder

- The manifest's byte layout.
- Whether deletions get their own fact.
- How the full-read oracle is kept for the tests.
- The CLI's output format.

## For the user

Nothing open beyond approving this document.
