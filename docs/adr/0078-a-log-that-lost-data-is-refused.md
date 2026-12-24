# 78. A log that lost acknowledged data is refused, never started from

- Status: Accepted
- Date: 2026-12-24
- Amends: [0025](0025-segments-and-series-catalog.md) and
  [0030](0030-dropping-series.md) (what the catalog may lack; a later
  generation without a segment),
  [0027](0027-snapshot-at-the-start-of-each-segment.md) (where the segment
  before an unfinished one ends),
  [0042](0042-local-recovery.md) (the active segment's file),
  [0075](0075-a-log-reader-and-a-log-writer.md) ("Known limits")

## Context

A start repairs what a crash leaves: a torn tail, a segment whose snapshot was
never finished, a catalog one write behind. Four damaged logs looked like such
leftovers and were judged wrongly (ADR 0075, "Known limits"). In three of them
a start went on, and acknowledged data was gone without a word. In the fourth
`ingest` refused and `gregoreo verify` said the log was sound.

Each of them holds the proof that something is missing. Nobody looked at it.

## Options

1. **Warn and start.** `ingest` stays up, and new samples are taken. But a
   start also repairs: it deletes the unfinished segment or the later catalog
   generation, which is the only trace of the loss. After that no tool can say
   what happened. A warning is a log line, and nobody is made to read it.
2. **Start, and write the loss as a fact.** The loss would be seen at `/status`
   and in the audit. It needs a new kind of fact, and an answer to what a check
   decides over a hole of unknown size. It can still be added: a refused log
   keeps everything such a fact would need.
3. **Refuse** (chosen). `WALCorrupted`, exit 65, before anything is deleted, cut
   or written.

## Decision

Every reader refuses the four logs and names the segment or the catalog
generation: a start, the read of `query`, and `gregoreo verify`. The second is
a rule for a start alone.

| What is found | Why no crash leaves it | Asked in |
|---|---|---|
| The segment before an unfinished one does not end where the unfinished one starts | A roll starts a segment where the last synced record ends, and a roll that fails ends the process | `FilesCheck.check_files` |
| Under the lock, the active segment's file is gone when the read ends | Nothing in gregoreo removes it | `FilesCheck.check_files` |
| No segment has a whole snapshot, and there is a catalog generation other than 0, finished or not | A creation writes generation 0. A later one is begun only by a log that has segments | `OpenLog.open` |
| A closed segment holds a definition or a drop that the catalog lacks | A roll waits until the catalog holds what the segment does, so the catalog lags in the active segment only | `LogReader.recover` |

Examples:

- Segment 1682 is unfinished, and the segment before it ends at 1640. Before: a
  start deleted segment 1682 and went on from 1640. Now: "segment 1042 ends at
  1640, yet the unfinished segment after it starts at 1682".
- `wal/` was emptied by hand, and `series.00000000000000001000.catalog` is
  still there. Before: a new log from LSN 0. Now: "catalog generation 1000
  without a segment that has a whole snapshot".

### Past the unfinished segment is refused only while its file is there

A segment that ends *before* the unfinished one lost records, always. One that
goes on *past* it can be a sound log, for a reader without the lock: the reader
lists the unfinished segment, `ingest` starts again, deletes it and writes on
in the segment before it. The start deletes before it writes, and no later roll
makes that name again, as the log is past it. So the file tells the two apart:
still there when the read ends, the log is refused.

- **Options:** refuse any other end (`verify` then fails a sound log beside a
  restart), refuse only a short segment (a file put back, or records of another
  log, pass), or this.

### The active segment's file is asked for once

It is looked for when the read ends. A file removed later is not noticed, and
records appended to it are lost with its handle, as before.

- **Options:** a listing of the directory before every append (it still leaves
  a moment between the two), or once per start (chosen).
- Without the lock nothing changes: `query` appends nothing, and `verify` holds
  the missing file to the log read again (ADR 0042).

## Consequences

- **`ingest` stays down until someone looks.** That is the cost. Samples are
  not taken meanwhile, and the senders keep what their own buffers hold. A
  restart does not help, so a supervisor should not retry exit 65.
- A refused log stays byte for byte as it was found, so the lost part can still
  be brought back: a file from a copy, a volume that was not mounted.
- There is no command that accepts the loss and goes on. Until there is one, an
  operator who has no copy moves the data directory away and starts a new log.
- Whatever a start refuses, `verify` refuses. The other way does not hold: a
  start does not read the segments older than the hot tail (ADR 0042).
- **What still passes unseen:** the last records of the newest segment, when no
  unfinished one follows it and neither the audit nor the catalog names them.
  Nothing on the medium says where such a log ended.
- The first start is not touched: whatever write or delete it is cut at, it
  leaves generation 0 or none, and the next start creates the log.

## How it is held

`tests/test_log_refusals.py` has each refusal by every reader, with the medium
unchanged. `tests/test_sound_logs.py` has the other side: a crash at every write
and delete of a roll, a creation, a drop and a catalog compaction, and `verify`
with `ingest`'s next changes between any two of its calls.
`tests/test_log_agreement.py` damages every file of a log in every way it knows
and holds `verify` to whatever a start refuses.

What would change this: a way to write the loss into the log as a fact
(option 2), or replication, where a node could take the lost part from another.
