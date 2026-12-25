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
| `DECIDED` | `decide`: a check moved an alert, or a config removed a check | the name is owed already, or its LSN is below the newest decided: `ValueError` |
| `DELIVERED` | `deliver`: the notification went out | the name is not owed: `NotOwed` |
| `SUPERSEDED` | `decide` of a closing: one for each notification owed of the same check in the same version | never: only what is owed is superseded |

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
