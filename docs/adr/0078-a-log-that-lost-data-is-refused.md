# 78. A log that lost acknowledged data is refused, never started from

- Status: Accepted
- Date: 2026-12-24
- Amends: [0025](0025-segments-and-series-catalog.md) and
  [0030](0030-dropping-series.md) (what the catalog may lack; a later
  generation without a segment),
  [0027](0027-snapshot-at-the-start-of-each-segment.md) (where the segment
  before an unfinished one ends),
  [0042](0042-local-recovery.md) (the active segment's file),
  [0075](0075-a-log-reader-and-a-log-writer.md) ("Known limits"; what a closed
  writer answers; a close that fails)

## Context

A start repairs what a crash leaves: a torn tail, an unfinished segment (a
roll cut short before its snapshot's end), a catalog one write behind. Four
damaged logs looked like such leftovers and were judged wrongly (ADR 0075,
"Known limits"). In three of them a start went on, and acknowledged data was
gone without a word. In the fourth `ingest` refused and `gregoreo verify` said
the log was sound.

Each of them holds the proof that something is missing. Nobody looked at it.

The writer had holes of its own. How far it was, was told by a flag and by
attributes that were None until then, and each method asked another of them. So
a closed writer still began and aborted a compaction and deleted a segment, on
the medium. And a `close` that failed at one file left the ones after it open.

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

Every reader refuses these logs and names the segment or the catalog
generation: a start, the read of `query`, and `gregoreo verify`. Three limits: the
second is a rule for a start alone; the fourth is asked of the segments a
reader reads, which for a start and `query` is the hot tail; and the fifth is
asked by the store, which `query` does not have (`verify` reads the older segment
itself, and refuses by the fourth).

| What is found | Why no crash leaves it | Asked in |
|---|---|---|
| The segment before an unfinished one does not end where the unfinished one starts | A roll starts a segment where the last synced record ends, and a roll that fails ends the process | `FilesCheck.check_files` |
| Under the lock, the active segment's file is gone when the read ends | Nothing in gregoreo removes it | `FilesCheck.check_files` |
| No segment has a whole snapshot, and there is a catalog generation other than 0, finished or not | A creation writes generation 0. A later one is begun only by a log that has segments | `OpenLog.open` |
| A closed segment holds a definition or a drop that the catalog lacks | A roll waits until the catalog holds what the segment does, so the catalog lags in the active segment only | `LogReader.recover` |
| The snapshot a start restores has no newest time for a series that the log defines and does not drop before it: the catalog lost the drop of an older segment | A definition and its first sample are one record, and a series keeps its newest time until its drop | `TimeSeriesStore`, restoring the snapshot |

Examples:

- Segment 1682 is unfinished, and the segment before it ends at 1640. Before: a
  start deleted segment 1682 and went on from 1640. Now: "segment 1042 ends at
  1640, yet the unfinished segment after it starts at 1682".
- `wal/` was emptied by hand, and `series.00000000000000001000.catalog` is
  still there. Before: a new log from LSN 0. Now: "catalog generation 1000
  without a segment that has a whole snapshot".

### A lost drop is known by the snapshot

A start does not read the segments older than the hot tail and trusts the
catalog for them (ADR 0042). Without the entry of a drop, the dropped series was
defined again, with no newest time. Its next sample ended `ingest` (exit 70), and
so did the same sample, sent again, after every restart. Now the start is refused
(exit 65): "segment 1682's last timestamps lack series 8, which the log defines
and does not drop".

- **Options:** compare with the snapshot's newest samples (a series whose samples
  retention deleted has none and still lives, so sound logs would be refused),
  ask it in `LogReader` (it would cover `query` too, but that every series has a
  newest time is the store's rule, which a log written through `LogWriter` alone
  need not keep), or this.
- **Cost:** one set difference over the live series per start. `query` still
  reads such a log, with the dropped series defined again.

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

### A catalog behind the segment before an unfinished one is repaired

With the unfinished segment set aside, the one before it is the active one
again, so a definition or a drop of it that the catalog lacks is appended. No
crash leaves that, as the roll had waited for the catalog. But nothing is lost
by the repair: the segment holds the entry itself. A catalog that lost more than
that lacks an entry of a closed segment too, and the fourth rule refuses it.

- **Options:** refuse here as well (a log down for an entry that is at hand), or
  repair (chosen).

### The active segment's file is asked for once

It is looked for when the read ends. A file removed later is not noticed, and
records appended to it are lost with its handle, as before.

And it is refused once. The start had listed the file, and found it gone at the
end of its read. The next start does not list it, so the segment before it is
simply the newest one. That start, `query` and `verify` accept the medium, and
the lost segment's records are gone without a word, unless the audit or the
catalog names one of their LSNs. A refusal writes nothing, so it can leave no
mark for the next start. The rule still earns its place: no sample is
acknowledged into a file without a name, and the message is there once.

So at this message (`segment N, the active one, is gone from the medium`) the
file has to be put back before any restart. A start that wrote on goes past the
place where the lost segment began, and the file fits no more.

- **Options:** a listing of the directory before every append (it still leaves
  a moment between the two), or once per start (chosen).
- Without the lock nothing changes: `query` appends nothing, and `verify` holds
  the missing file to the log read again (ADR 0042).

### The writer is a state machine

`LogWriter`'s lifecycle is one inner `Enum`, `_State`. It changes in one method,
by one table.

| State | `recover` | last event read | `finish_recovery` | `close` |
|---|---|---|---|---|
| NEW | READING | - | refused | CLOSED |
| READING | READING | READ | refused | CLOSED |
| READ | READING | - | REPAIRING | CLOSED |
| REPAIRING | READING | - | refused | CLOSED |
| WRITABLE | READING | - | refused | CLOSED |
| CLOSED | refused | - | refused | CLOSED |

REPAIRING lasts as long as `finish_recovery` repairs. It ends in WRITABLE when
every repair is made, and in READING when one fails.

- From READING on, what `recover` alone makes known is answered
  (`first_snapshot`, `replay_starts`), from READ on every read, and in WRITABLE
  alone a write is taken. A refusal is a `RuntimeError`.
- **`log_id` and `next_series_id` answer in READ**: they are reads, and known by
  then. They were refused as writes are.
- **`size` waits for READ** like any read, where it used to answer at once.
- **The state is asked before the arguments.** A closed log says that it is
  closed, whatever it was asked with.
- **The repairs have a state of their own.** While they are made a torn tail may
  not be cut yet, so a write must wait, and a second `finish_recovery` would make
  a repair twice. Options were entering WRITABLE before the repairs (the state
  then says what is not true yet) or after them, still READ meanwhile (the
  refusal then needs a check apart from the change of state), or this.
- **A `finish_recovery` that failed leads back to READING.** Some repairs are
  made by then, and made again they could define a series twice. So the log is
  read again first. Options were a state for the failure, which would allow
  exactly what READING does, or this. The cost: the reads that still answered
  after such a failure are refused. No process asked them.
- **What a READ log holds has no value before** (`_segments`, `_catalog`,
  `_audit` are declared, not set). Options were None in each, checked at each
  use, which is a second answer to "how far is this log?", or this. A read that
  forgets to ask the state is an AttributeError, not an empty answer.

### A close closes everything

`close` of `RetainedSegments`, `OpenLog`, `LogReader` and `LogWriter` closes
every file it holds, also when closing one fails, and raises the first failure
with the later ones in its notes (`close_all`, `medium.py`).

- **Options:** `contextlib.ExitStack` closes them all too, but raises the last
  failure. And run while another error is handled, as after a creation that
  failed, it drops that error from the first failure's context, so the reason
  of it all is lost. An `ExceptionGroup` would have to be known to every caller
  that catches `OSError`. What is left is a loop that keeps the first failure
  and raises it at the end.
- **Cost:** raised while another error is handled, the first failure has that
  error as its context, and loses a context of its own (what a file was handling
  as its close failed). And a Ctrl-C that, after a first failure, cuts a later
  close becomes a note of that failure: the interrupt itself is lost.

## Consequences

- **`ingest` stays down until someone looks.** That is the cost. Samples are
  not taken meanwhile, and the senders keep what their own buffers hold. A
  restart does not help, so a supervisor should not retry exit 65. One refusal
  does not last: that of an active segment whose file went during the start. A
  restart is taken, and the loss with it.
- A refused log stays byte for byte as it was found, so the lost part can still
  be brought back: a file from a copy, a volume that was not mounted.
- There is no command that accepts the loss and goes on. Until there is one, an
  operator who has no copy moves the data directory away and starts a new log.
- Whatever a start refuses, `verify` refuses, but for the active segment whose
  file went during the start: `verify`, run after it, never sees that file. The
  other way does not hold: a start does not read the segments older than the hot
  tail (ADR 0042).
- **What a start still accepts and `verify` refuses:** a definition and its drop
  lost together, from a segment older than the hot tail. A drop lost alone is
  refused by the snapshot. So is a definition lost alone, or, if the catalog
  still has the series' drop, by the check that a dropped series was defined
  (`Lineage`). With both gone neither the catalog nor the snapshot names the
  series. If it had the highest ID given out, and no catalog generation was
  written since, the next new series is given that ID, and shows the old series'
  samples as its own.
- **What could close that hole later:** the audit log still has the drop, with
  its LSN. A start reads the audit, but does not compare it with the catalog.
  The comparison would be that each audited drop at or above the oldest retained
  segment is in the catalog. It has not been tried.
- **What still passes unseen, the log's end:** the log's last records, back to any
  roll, when neither the audit nor the catalog names them. The newest segments
  can be gone whole, or the newest cut back into its snapshot, which then looks
  like an unfinished segment. Nothing on the medium says where such a log ended.
- **What still passes unseen, the audit's entries:** an audit that was cut, or that
  lacks entries in the middle. A start and `verify` ask only that it is in order
  and does not lead the log. A start writes again what comes after the audit's
  last entry, and only from the hot tail, so older entries stay lost. `deliver`
  follows the audit, so a notification it had not journaled and that was lost
  there is never delivered. `verify` could close this, and the hole of the lost
  definition and drop, by deriving the audit again over its full read and
  comparing.
- The first start is not touched: whatever write or delete it is cut at, it
  leaves generation 0 or none, and the next start creates the log.

## How it is held

`tests/test_log_refusals.py` has each refusal by every reader, with the medium
unchanged. `tests/test_sound_logs.py` has the other side: a crash at every write
and delete of a roll, a creation, a drop and a catalog compaction, and `verify`
with `ingest`'s next changes between any two of its calls.
`tests/test_log_agreement.py` damages every file of a log in every way it knows
and holds `verify` to whatever a start refuses.

`tests/test_log_lifecycle.py` asks every public name of the writer in every
state, takes every edge and draws whole lives, all held to one table.
`tests/test_log_closing.py` fails the close of each file, and of each two.

What would change this: a way to write the loss into the log as a fact
(option 2), or replication, where a node could take the lost part from another.
