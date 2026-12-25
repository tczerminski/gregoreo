# deliver's lifecycles

Two explicit machines (ADR 0048), each with its states, events and table
inside the class whose state they are (ADR 0066), and both stepped by the
one `step` of [lifecycle.py](../domain/lifecycle.py), which refuses any
pair the table has no row for. Each diagram draws its table, every edge
and nothing else; `tests/test_lifecycle.py` compares them edge for edge.

## `Deliverer.State`

The use case in [deliverer.py](../application/deliverer.py). It starts in
`RESUMING`, until a poll has read the whole audit. In `FOLLOWING`
nothing is in flight, and a poll hands on the next portion of what is owed. In
`REPORTING` a portion went out and `ingest` has not acknowledged it: a poll reads
the audit and reports the portion once more, and nothing further goes out.
`STOPPED` and `FAILED` are final, and a poll or a stop there is refused with
nothing called.

```mermaid
stateDiagram-v2
  RESUMING --> FOLLOWING : POLLED
  FOLLOWING --> FOLLOWING : POLLED
  FOLLOWING --> REPORTING : TOLD
  REPORTING --> REPORTING : POLLED
  REPORTING --> FOLLOWING : ACKNOWLEDGED
  RESUMING --> STOPPED : STOP_ASKED
  FOLLOWING --> STOPPED : STOP_ASKED
  REPORTING --> STOPPED : STOP_ASKED
  RESUMING --> FAILED : FAILED
  FOLLOWING --> FAILED : FAILED
  REPORTING --> FAILED : FAILED
```

One poll may take several edges. With `ingest` there, a poll that hands something on goes
`POLLED`, `TOLD`, `ACKNOWLEDGED`, and ends in `FOLLOWING`.

A poll that could not read the audit to its end (the source has a `doubt`) hands on nothing new.
In `RESUMING` it takes no edge: the start is over only once the whole audit was read. In
`FOLLOWING` and `REPORTING` it goes `POLLED`, and in `REPORTING` it still reports what is in flight.

A notification whose report fits no frame is told and never in flight, so that poll stays in
`FOLLOWING`.

A refused notification is acknowledged like any other: it is done with until the next
start. A stop in `REPORTING` reports the portion once more. Whether that is acknowledged or
not, `STOPPED` follows, and what is unreported is told again by the next start.

`FAILED` comes from four things, and the error propagates at once:

- a source whose poll raised, in any state;
- a sink that raised. What went out before it is reported first, and then the failure;
- a frame that `ingest` blames (`Blamed`), at a poll or at the stop;
- a source with a problem (`AuditDamaged`), once nothing before it is owed or in flight.

## `Journal.Tail`

The journal adapter in [journal.py](../adapters/journal/journal.py). At
open the tail is read from the file: `EMPTY` (no bytes), `COMPLETE` (ends
in `\n`) or `TORN` (does not), and a torn tail is sealed with `\n` at
once. `notify` steps `APPENDED` and takes `UNSYNCED` before writing
anything, so a refused one writes no byte, and `SYNCED` once `os.fsync`
returned. A write, flush or sync that fails leaves the tail `UNSYNCED`
(half a line may be in the file), and every later `notify` is refused
until the journal is opened again, which reads the real tail: a half line
is `TORN` there and sealed.

```mermaid
stateDiagram-v2
  TORN --> COMPLETE : SEALED
  EMPTY --> UNSYNCED : APPENDED
  COMPLETE --> UNSYNCED : APPENDED
  UNSYNCED --> COMPLETE : SYNCED
```
