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
poll or a stop there is refused with nothing called. A notification is
handed on only when its position is after `after`, the position the sink
held at start; the source never repeats a write, so later polls need no
other guard.

```mermaid
stateDiagram-v2
  RESUMING --> FOLLOWING : POLLED
  FOLLOWING --> FOLLOWING : POLLED
  RESUMING --> STOPPED : STOP_ASKED
  FOLLOWING --> STOPPED : STOP_ASKED
  RESUMING --> FAILED : FAILED
  FOLLOWING --> FAILED : FAILED
```

`FAILED` comes from a sink that raised or a source whose poll raised
(fail-stop: the error propagates at once, from either state), or from a
source that reported a problem after the poll (`AuditDamaged`, after
`POLLED`).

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
