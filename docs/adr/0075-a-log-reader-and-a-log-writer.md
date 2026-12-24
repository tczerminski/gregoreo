# 75. The log is read by one class and written by another

- Status: Accepted
- Date: 2026-12-23
- Amends: [0042](0042-local-recovery.md) (where its code is now),
  [0044](0044-the-check-language-and-the-config-compiler.md) ("Order": one of
  the two splits is done), [0065](0065-one-directory-per-process.md) (rules 9
  and 12, and what the split was said to remove),
  [0070](0070-tests-use-public-api-only.md) (four overrides of private methods
  are gone)
- Builds on: [0032](0032-serve-and-query-are-separate-processes.md) (`ingest`
  is the only writer of the WAL)

## Context

`TenantLog` was one class in one file of 2838 lines, in `facts/`, which every
process may import. It opened, read, checked, created, repaired, wrote,
rolled, compacted and deleted a shard's log.

`ingest` is the only process that writes the log, for good (ADR 0032). The
class did not say so. `query` and `verify` got the class that can write, and
passed `read_only=True`. The flag was a promise the caller had to remember.
An architecture test looked for the keyword at each call. A call it could not
see (through an alias, say) that left the keyword out got a log that writes,
and only the layer below, the medium's own flag or the directory's lock, was
left to stop it.

Two planned changes, a new version of the WAL format and replication (Raft),
both change this code. In one class, a change to the writing can break the
reading without either being named in the diff.

## Options

1. **Files only.** Move the helpers out and keep the class. The file shrinks,
   but the class that writes can still be imported by every process.
2. **Inheritance**, a writer that extends the reader. The fewest changed
   lines. But about 35 private attributes would be shared across two packages,
   so a change in `facts/` could break `ingest` with nothing at the border to
   show it. A writer would also be a reader by type, and pass wherever a
   reader is asked for.
3. **Composition (chosen).** A reader in `facts/` with no method that writes,
   and a writer in `ingest/` that is given a reader and takes over what it
   found. The cost: what passes between them needs a name and a public type.

## Decision

Decided: `LogReader` (`gregoreo/facts/infrastructure/log_reader.py`) reads and
checks a log. `LogWriter` (`gregoreo/ingest/infrastructure/log_writer.py`)
creates it, repairs it and writes it. No class is called `TenantLog` any more,
and no alias is kept.

| Process | Opens | Over |
|---|---|---|
| `ingest` | `LogWriter`, which reads through a `LogReader` | a writable `DiskMedium`, which holds the directory's lock |
| `query` | `LogReader` | a `DiskMedium` with `read_only=True` |
| `verify` | `LogReader`, for its full read under a store that takes no writes | the same |

The medium keeps its flag. Every process shares `DiskMedium` and
`WriteAheadLog`, and the flag also decides whether the lock is taken.

### The hand-over is one value, and a file has one owner

Once the last event was read, `take_over` gives the writer one public value,
`LogReader.Found`: the open files, the hash of the active segment so far, the
manifest, the facts it needs and the repairs due. Before that it raises.

- **Options:** the writer reads the reader's fields as it needs them (option 2
  by another name), or the writer opens the files again (each is opened and
  read twice at every start), or one value (chosen).
- **Ownership moves with it.** The reader closes every file it opened, after a
  refusal too, until the writer takes them. From then on the writer closes
  them.
- **The segments are handed over, not copied.** `RetainedSegments` is the same
  object before and after, so a read made after a roll, a compaction or a
  deletion sees the segments as they are then. The cost is a mutable object
  that passes between two classes; one owner at a time is what keeps it safe.
- **It is a way to write, so only `ingest` may take it.** The reader has no
  method that writes, but the files it hands over can be appended to, cut and
  deleted when the medium is writable. The writer lives in another package, so
  `take_over` and `take_begun` are public, and any process could call them.
  Rule 9 of ADR 0065 refuses both names outside `ingest/` and the launcher.
- **The repairs still wait** for `finish_recovery`, after the store refused
  nothing either (ADR 0038). A refused log stays byte for byte as found.

### A creation cut short is taken, not carried by the exception

A log that is not there yet, or whose creation a crash cut short, is
`LogNotCreated` for every reader. `query` and `verify` report it. The writer
calls `take_begun`, gets what was left (`LogReader.Begun`), and creates the
log.

- **Options:** the exception carries the open files, or the caller asks for
  them (chosen). An exception that owns files has no owner of its own: whoever
  catches it and does not know closes nothing.
- The log just created is then read back through the same reader, over the
  files just written (`OpenLog`). The option was a second path in the writer
  for a new log's first state, to be kept in step with the reader's.
- `OpenLog` holds each file of a creation from the moment it is there, so a
  creation that fails closes them at once. If one of those closes fails too,
  the files after it stay open, as all of them did before, and its error is the
  one raised. Accepted: `ingest` ends on a failure of its log, and the system
  closes them.

### One reader makes one read

A second `recover` on a `LogReader` is a `RuntimeError`, before anything is
opened. Options were to start over, or to refuse (chosen). A second read would
open every file over the handles of the first, which nothing could close any
more. The writer can still recover twice: it makes a new reader each time.

### An answer the log cannot give is a refusal

Until the last recovered event was read, the log does not know its manifest,
its audit or which segment to compact. Some of these answers used to come back
empty or as None. "No segment to compact" then read as a true statement about
a log that had one.

Decided: each such question is a `RuntimeError`, in the reader and in the
writer. Options were an empty answer that every caller must know not to
believe, an `assert` (gone under `python -O`), or this. What `recover` alone
makes known is answered during the replay: `first_snapshot`, `replay_starts`
and, on a reader, `catalog_entries`. The cost: a caller has to read every
event first. No process asked earlier.

### No write until the last recovery is finished

The writer takes no write between `recover` and the end of `finish_recovery`,
at a second recovery too. The old class refused this at the first recovery
only, and not for `delete_segment`. After a second one it still counted itself
as recovered, so a write could land behind a torn tail that was not cut yet.

An open compaction does not survive a second `recover`. Its `.col` is closed,
and the recovery deletes it as any `.col` no fact names. The option was to
keep the job: it would go on over a closed file. The cost is one build done
again.

### The log a store is given says whether it may write

The store's port is two protocols in `gregoreo/ingest/application/store.py`
(since 2026-12-24 in `ports.py` beside it):
`ReadableLog` (recover and answer) and `Log`, which adds the writes.
`EventLog[Encoded]` is `Log` with its encoding (ADR 0068). The store's
`read_only` argument is gone. Over a `LogReader` it recovers and answers, and
refuses the rest, including questions only a writing store can answer
(`pending`: an empty one would say that nothing is owed).

- **Options:** the flag (it can contradict the log it comes with), two store
  classes (two copies of the rules a start checks, free to drift apart), or
  the log itself (chosen).
- Inside the store only `_writable` gives the log out as one that writes, so a
  write that skips the refusal does not type-check. **From outside it is still
  one class**: a write called on `verify`'s store type-checks, and is refused
  when it runs.
- **Cost:** which of the two a log is, the store finds with `isinstance` on a
  protocol, and that compares method names only.

### The writer is given what makes its reader

The writer used to take the reader's modes as arguments, only to pass them on:
`full_read`, `read_only` and `keeps_segs`. It takes `new_reader` instead, a
function that makes a reader, and `new_compaction`, one that makes a
compaction. gregoreo runs with the defaults. Tests pass a reader that reads
every segment (the oracle), and for the reference log that never deletes a
`.seg`, a reader and a compaction that keep it. `keeps_segs` remains on
`LogReader`, set by tests alone (ADR 0070).

- **Options:** three flags on the writer, protected methods for a test's
  subclass to override (what ADR 0070 wants gone), or two arguments (chosen).
- **Cost:** a reader that is not `locked` can be passed, and is not refused.
  It allows for a writer beside it, so a closed segment whose file went during
  a full read would be accepted. Only a test can do it: no process passes a
  reader, and a writable `DiskMedium` holds the lock.

`locked` itself is a flag on the reader. Under the directory's lock a missing
file is a lost file; beside a running `ingest` it may have been deleted by
retention. One rule for both would either start `ingest` on a log that lost a
file or refuse a sound log to `verify`.

### Which modules there are

| Module | Lines | Holds |
|---|---|---|
| `facts/infrastructure/log_reader.py` | 769 | `LogReader`: the replay and its checks |
| `facts/infrastructure/open_log.py` | 285 | `OpenLog`, the files opened; `LogNotCreated` |
| `facts/infrastructure/files_check.py` | 320 | `FilesCheck`: the files held to what the log says of them |
| `facts/infrastructure/segments.py` | 577 | `RetainedSegments`, and the reads over segments |
| `facts/infrastructure/catalog.py` | 312 | the series catalog's codec |
| `facts/infrastructure/log_checks.py` | 226 | the rules a log obeys as it is read |
| `ingest/infrastructure/log_writer.py` | 909 | `LogWriter` |
| `ingest/infrastructure/compaction.py` | 168 | `Compaction`: the `.col` being written |
| `ingest/infrastructure/catalog_writer.py` | 190 | `CatalogWriter`: the catalog as `ingest` changes it |

Together they are 3756 lines, 918 more than the one file: imports, docstrings
and the types at the borders.

Two modules are over the limit of about 600 lines:

- **`log_reader.py`.** The replay is one pass over the log, and its checks
  share the state of that pass. Cut in two, that state would become a type
  that exists only to be passed between the halves. What asks its question
  after the last record (`FilesCheck`) or before the first (`OpenLog`) did
  leave.
- **`log_writer.py`.** The open `.col` and the catalog left it, as each is a
  file and what it holds. What stays is the order between them: the WAL before
  the catalog, a fact before the delete it allows. A third cut would be made
  for the number alone.

`tests/test_module_sizes.py` holds a ceiling for each.

## What ADR 0065 got wrong

ADR 0065 said that this split removes `ingest`'s exception for the `.col`
codec. It does not. `ingest` handles `.col` files itself: it writes and seals
one, checks one that a crash left beside its `.seg`, skims one before
retention deletes it, and serves `read_series` from them. The old class hid
all of this behind one entry. The exceptions are now six, each with its
reason. Five stay until `compact` is a process of its own. The sixth,
`log_writer.py`, does not depend on that: it skims a `.col` before retention
deletes it and asks how long a segment a `.col` may span, so it stays as long
as `ingest` deletes segments and says which to compact.

The writer's exception did go: `facts/` holds no class that writes a log as a
whole, and rule 9 refuses any import of `LogWriter` or of its parts outside
`ingest/` and the launcher. The classes of the single files stay in `facts/`,
and rule 9 holds their use.

## How it was held

ADR 0024 asks for a differential test wherever two versions must agree. One
scripted history ran on the code before the split and after it: samples,
drops, rolls, compactions, retention, restarts, crashes, and a failure at each
call. In 1665 scenarios the files are the same byte for byte, and so are the
messages and the calls to the medium, in the same order, with one exception:
when files are closed after a failure. In 352 of them a file whose open or
first read failed used to stay open, and is closed now. A creation that fails
closes its files at once too, not only when the log is closed (but for a close
that fails itself, above).

`verify` was compared the same way over 1436 runs, with damaged logs and with
files that vanish during the pass. Its calls, reports and messages are the
same.

The history drives the log as the processes do, so it does not show the new
refusals above: a question asked too early, a second read, a write during a
second recovery. Those have tests of their own.

A review then compared the two versions beyond the history: 973 runs with a
failure, a close, a second recovery or an abort put in at each step, 14,324
restarts from every state a cut can leave, and 952 runs of `verify` beside a
living `ingest`. It found one more difference. `compact_catalog` on a closed
log with nothing to drop raises "WAL closed", where it answered False.
Accepted: it is a side effect, not a rule that a closed log refuses. A closed
writer still answers what it holds in memory (`manifest`, `compactable`,
`hot_tail_start`, `next_series_id`, `log_id`, `audited_to`), and refuses what
needs an open file (`segments`, `read_audit`, `read_series`, `replay`, `roll`).
`begin_compaction` still creates a `.col`, as before the split. No process
calls a closed log.

The last comparison ran 40 random histories, each mixing the mechanisms at
random sizes, limits and times: 6840 runs, with cuts, a second cut in the start
after the first, calls that fail once, readers beside a living writer, and
damaged logs. The answers, the messages, the files and the calls to the medium
are the same, but for the closes.

## Known limits

Four damaged logs are judged wrongly. A start accepts the first three and
should refuse them. The fourth is the reverse: a start refuses it, rightly, and
`verify` accepts it. All four are older than the split, were found while it was
tested, and are unchanged by it.

- **A shortened log beside an unfinished segment.** A crash inside a roll
  leaves a new segment without its whole snapshot. If the segment before it
  then loses its last record, a start accepts the shortened log and deletes
  the unfinished segment, although that segment's name says where the one
  before it ended. In one run the name said 1117 and the log ended at 1075.
  *Lost:* the acknowledged samples of that record, without a word. A record
  that the audit or the catalog also names is still refused, as either would
  then lead the log.
- **The active segment's file removed while a start holds the lock.** The
  manifest lists closed segments only, so nothing looks for the active one.
  Appends go to a file without a name. *Lost:* every record of that segment,
  the ones acknowledged after the removal too, once the process closes the
  file. The next start may accept what is left.
- **A catalog with no log.** A whole catalog generation named by a later LSN,
  holding no series, with no segment and no audit entry. No crash of a creation
  leaves this: the log had segments and lost them. A start creates a new log
  from LSN 0. *Lost:* every series and sample the log held, without a word. The
  generation stays as the new log's catalog, named by an LSN past that log's
  end, but nothing reads that as a sign of loss. The next series ID is kept, so
  no ID is given twice. The same generation left unfinished is refused.
- **A catalog that lost its last entries, for a segment older than the hot
  tail.** A start reads only the hot tail, so it has those series' definitions
  from the catalog alone, and refuses: "newest sample for undefined series 3".
  `verify` reads every segment, finds the definitions there, and takes the
  catalog for one that lags behind the log. A crash leaves the catalog behind
  only inside the active segment, so this is damage. *Cost:* `ingest` does not
  start (exit 65), and `gregoreo verify`, the tool an operator then turns to,
  reports a sound log. No sample is lost, but nothing points at the catalog as
  the damaged file. In the random histories 6 of 1200 damaged logs were
  this one.

## Consequences

- No class outside `ingest` creates, rolls, repairs or deletes a log. A process
  that reads one gets a class with no method that writes.
- **The single files can still be written with classes of `facts/`.**
  `WriteAheadLog` and `DiskMedium` are shared by every process and open for
  writing unless told not to, and `WriteAheadLog` asks for no lock. A record
  appended this way while `ingest` is down is valid: the next start and
  `verify` accept it. Beside a running `ingest`, its next append fails.
  Two things stand against it: the medium's `read_only` flag, and rule 9.
  Outside `ingest/` and the launcher the rule refuses the hand-over
  (`take_over`, `take_begun`), `OpenLog` and `WriteAheadLog` but in the one
  module of `facts/` that needs each, and `DiskMedium` but in a call with
  `read_only=True`.
- **What rule 9 does not see**, as it goes by names:
  - a class of `facts/` imported under another name
    (`from … import DiskMedium as DM`);
  - an alias of a package on the way to the writer's module
    (`import gregoreo.ingest.infrastructure as i`, then `i.log_writer`);
  - a name in a string or put together at run time
    (`getattr(reader, "take_over")`, `importlib.import_module`);
  - a class taken from an object (`type(medium)(path)`);
  - a private member that holds the open files (`reader._log`);
  - a file of the log opened without these classes (`open(path, "ab")`,
    `FileOps`).

  These are left to a review.
- Reading the log's code starts at one of two places, by the question: what a
  log is and when it is refused (`LogReader`), or in what order it changes
  (`LogWriter`).
- A new version of the format changes both sides, in two packages. What the
  writer needs from a read is the list of fields in `LogReader.Found`.
- `gregoreo/ingest/application/store.py` is the module still due to be split
  (ADR 0044, "Order").
- Older ADRs are records and keep the name `TenantLog`. ADR 0042, which walks
  through the code, has a table of its own. In the others:

| Where they say | Read |
|---|---|
| `TenantLog` as what writes: `append`, `delete_segment`, `compact_catalog`, `size`, `encode` | `LogWriter` |
| `TenantLog` as what checks a log at recovery | `LogReader` |
| `TenantLog.read_series` | the same method of either |
| `TenantLog(full_read=True)` | `LogReader(full_read=True)` |
| `TenantLog._predecessor` | a closure of `LogReader.recover` |
| `TenantLog.Leaders` | `ScrapingSuccession` in `log_checks.py` |
| `tenant_log.py` | the modules in the table above |

What would change this: a second kind of writer. ADR 0032 rules it out, and
under replication each node's `ingest` still writes its own log.

## Amended 2026-12-24: the known limits are refused

The four logs under "Known limits" are refused, by a start and by `verify`
(ADR [0078](0078-a-log-that-lost-data-is-refused.md)); the active segment's
file by a start alone, as `verify` already noted it as gone.

Two more things no longer hold. A closed `LogWriter` refuses everything but
`close`, also what it held in memory and `begin_compaction`. And a creation that
fails closes all of its files, also when one of those closes fails: the files
after it no longer stay open.
