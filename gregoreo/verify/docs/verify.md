# What `verify` checks

`verify_log` reads every retained segment of the log, in both forms (a
`.seg` and a compacted `.col`), with the code that wrote it: a full read
(`LogReader(full_read=True)`, the tests' oracle) under a read-only store.
So it accepts exactly what a full-read start accepts.

## What is checked

- every segment's records and its chain hash, and each `.col`'s physical
  hash;
- the series catalog against the segments;
- every snapshot's scraping section, definitions in force and manifest against the
  replay up to it, but the oldest retained, which has nothing before it;
- each removal of a check (`CheckRemoved`), and each definition that replaces another
  (`CheckDefined`), against the definition it cites: one of that name, and for a removal of that
  version, must begin at that LSN, if its segment is retained;
- the audit not leading the log;
- with `--config`, each check's section of the newest snapshot, restored
  as a start restores it. Older snapshots' sections are framed by the codec
  and held by the chain hash. Without `--config` the newest's are framed
  only too, and the report says so (`sections_restored`).

Known limit: a catalog that lost its last entries, those of a segment older
than the hot tail, passes. The full read finds the definitions in the segments
and takes the catalog for one that lags. `ingest` starts from the catalog alone
there and exits 65, so after such a refusal a sound report does not clear the
catalog (ADR [0075](../../../docs/adr/0075-a-log-reader-and-a-log-writer.md),
"Known limits").

## What it reports

`VerifyReport`: the number of retained segments, the LSN range
`[start, end)` where the valid records end (a torn tail, which the next
start cuts, is accepted and not counted), whether the sections were
restored, one line per fact whose cited definition is beyond retention
(`beyond_retention`), and one per check the read-only replay quarantined. A check
that does not reproduce its record (`DecisionMismatch`, ADR 0049) is a
check's problem, not damage: it is reported, not refused.

A line of `beyond_retention` is `<identity> removed at LSN <n>: its definition at LSN <m> is
beyond retention`, or `<identity> defined at LSN <n>: the definition it replaced at LSN <m> is
beyond retention`, in the order of the log. It is no damage: retention deleted the segment, so
nothing is left to hold the reference to. It is said because it was not checked (ADR
[0067](../../../docs/adr/0067-facts-form-a-causal-dag.md)). The command prints these with and
without `--config`, after its first line and before the quarantined checks.

There is no log to verify (`LogNotCreated`, exit 2) when the medium holds
none of the log's files, or a log caught mid-creation. A medium that holds
the log's other files but lost its segments lost data: `WALCorrupted`
(exit 65), as a start says.

## Beside a log that moves

Beside `ingest`, retention deletes the oldest segment, a compaction
retires a `.seg`, and a restart of `ingest` deletes an aborted `.col` or a
stale catalog generation. Two rules keep `verify` honest there:

- A segment the pass read whole whose file is gone at the end stands only
  if the manifest, read again locally, says a fact made it go (retention
  below every retained segment, or a compaction that listed it compacted).
  It is not read again. No fact explaining it is damage.
- A pass that fails is read again only if the log visibly moved: the
  manifest changed between the local reads before and after it, a file went
  while it was read again, or a missed file is one a local start would do
  without. After three such passes, `LogKeptMoving` (exit 75) with the last
  pass's refusal, so a damage hiding behind the movement is still named.

An operator's `rm` of a segment the manifest lists is refused either way:
no fact says it went. The exit codes:
[docs/features.md](../../../docs/features.md#verify-the-full-check-a-start-skips),
the decision: ADR [0042](../../../docs/adr/0042-local-recovery.md).
