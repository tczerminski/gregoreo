# The lifecycle of a notification: `Owed`

A notification is an alert's transition or a removed check's closing. `Owed`
in [owed.py](../domain/owed.py) says which of them still have to go out. It
is one machine per notification, with its states, events and table inside
the class (`Owed.State`, `Owed.Event`, `Owed.TRANSITIONS`). The diagram draws
that table, every row and nothing else.

```mermaid
stateDiagram-v2
  [*] --> OWED : DECIDED
  OWED --> DELIVERED : DELIVERED
  OWED --> SUPERSEDED : SUPERSEDED
```

`DELIVERED` and `SUPERSEDED` are final, and `Owed` forgets a notification that
reaches one of them. So the start, which the table writes as `None`, is any
name `Owed` does not hold.

| Event | What causes it | Refused |
|---|---|---|
| `DECIDED` | `decided`: a check moved an alert, a definition announced one, or a fact ended a version of a check | the name is owed already, or its LSN is below the newest decided: `ValueError` |
| `DELIVERED` | `delivered`: the notification went out | the name is not owed: `NotOwed` |
| `SUPERSEDED` | `decided` of a closing: one for each notification owed of the same check in the same version. `quarantined`: one for each alert owed of that check in that version, from the LSN it failed at on | never: only what is owed is superseded |

`ingest` applies these to the facts of the WAL. `query` (`ShardView`) applies them to
all of the audit's entries, through `audited`, so of a sound log the two owe the same
([with two exceptions](../../../docs/gotchas.md#what-ingest-owes-is-not-always-what-its-audit-says-in-two-cases)).

`deliver` (`Deliverer`) goes through `audited` too, over the whole audit, so at its start it
owes what `query` does. While it runs it also takes out what `ingest` has acknowledged, before
the audit shows it as `Delivered`, and what `ingest` has refused. The second stays owed in the audit
if no record could hold it, and the next start hands it on again.

A refusal changes nothing. `NotOwed` does not say whether the notification was
never decided, delivered already or superseded, as `Owed` no longer knows.

## An example

`cpu@a1` fires for host a and resolves. Then the check is removed.

| Fact | What happens | Owed after it | `summary()` |
|---|---|---|---|
| 10 | a fires | a at 10 | 1, oldest 10 |
| 20 | a resolves | a at 10, a at 20 | 2, oldest 10 |
| 21 | the one of 10 is delivered | a at 20 | 1, oldest 20 |
| 40 | `cpu@a1` is removed | the closing at 40 | 1, oldest 40 |

The closing closes every alert of `cpu@a1` at the receiver, so telling it first
that a had resolved adds nothing. Had an earlier closing of `cpu@a1` still been
owed, it would be superseded too. Other checks, and `cpu` in another version,
stay owed.

## A quarantine

Had `cpu@a1` failed at 20 instead, its quarantine would supersede the alert at 20
and leave the one at 10:

| Fact | What happens | Owed after it | `summary()` |
|---|---|---|---|
| 10 | a fires | a at 10 | 1, oldest 10 |
| 20 | a resolves | a at 10, a at 20 | 2, oldest 10 |
| 21 | `cpu@a1` is quarantined, failed at 20 | a at 10 | 1, oldest 10 |

`ingest` drops what a check decided from the LSN it failed at. The audit can hold
those decisions, written before the quarantine. A reader that kept them would owe
what `ingest` does not, and `deliver` would tell people of it.

A closing stays owed, whatever its LSN. The store decided it, not the check that
failed, and a receiver that holds the alert has to hear that it is closed. It can
be past the failed LSN: a check that is removed and comes back warms up on old
samples, and can fail at one from before its removal.
