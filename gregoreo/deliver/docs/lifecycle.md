# deliver's lifecycles

Two explicit machines (ADR 0048), each with its states, events and table
inside the class whose state they are (ADR 0066), and both stepped by the
one `step` of [lifecycle.py](../domain/lifecycle.py), which refuses any
pair the table has no row for. Each diagram draws its table, every edge
and nothing else; `tests/test_lifecycle.py` compares them edge for edge.

## `Deliverer.State`

The use case in [deliverer.py](../application/deliverer.py). A
`Deliverer` is built only once its sink is open, so it starts in
`RESUMING`, before its first poll; `STOPPED` and `FAILED` are final, and a
poll or a stop there is refused with nothing called. `after`, the last
position handed on, is the extended variable: a notification is handed on
only when its position is after it.

```mermaid
stateDiagram-v2
  RESUMING --> FOLLOWING : POLLED
  FOLLOWING --> FOLLOWING : POLLED
  RESUMING --> STOPPED : STOP_ASKED
  FOLLOWING --> STOPPED : STOP_ASKED
  RESUMING --> FAILED : FAILED
  FOLLOWING --> FAILED : FAILED
```

`FAILED` comes from a sink that raised (fail-stop: the error propagates at
once, from either state) or from a source that reported a problem after
the poll (`AuditDamaged`, after `POLLED`).

## `Journal.Tail`

The journal adapter in [journal.py](../adapters/journal/journal.py). At
open the tail is read from the file: `EMPTY` (no bytes), `COMPLETE` (ends
in `\n`) or `TORN` (does not), and a torn tail is sealed with `\n` at
once. `notify` steps `APPENDED` before writing anything, so a refused one
writes no byte; it takes the new tail once the line's write returned, and
`SYNCED` once `os.fsync` returned. A failed sync leaves the tail
`UNSYNCED`, and every later `notify` is refused until the journal is
opened again.

```mermaid
stateDiagram-v2
  TORN --> COMPLETE : SEALED
  EMPTY --> UNSYNCED : APPENDED
  COMPLETE --> UNSYNCED : APPENDED
  UNSYNCED --> COMPLETE : SYNCED
```
