# deliver

The process that hands notifications on (ADR 0065). It follows `audit.log`
read-only, as `query` does, and appends each alert transition and check
removal to a journal on the host, one JSON line each. It is minimal: it
reports no `Delivered` back to `ingest` yet, because the ingest port over
Unix domain sockets does not exist, so `ingest` keeps its `Refusing`
notifier and `/status` keeps saying `delivery_failing`.

## What it holds

Ports and adapters: the domain says what is owed, the application is the
use case and the two ports it owns, and the adapters implement them. Only
the composition root, `compose.py`, imports the adapters.

```mermaid
flowchart LR
  subgraph core["gregoreo/deliver (core)"]
    D["domain: owed(), step()"]
    A["application: Deliverer<br/>(Deliverer.State)"]
    PS(["port AuditSource"])
    PN(["port NotificationSink"])
    A --> D
    A --> PS
    A --> PN
  end
  FA["adapters/audit: FollowedAudit<br/>(facts' AuditFollower)"] -. implements .-> PS
  J["adapters/journal: Journal<br/>(Journal.Tail; file, fsync, torn line)"] -. implements .-> PN
  M["gregoreo/deliver/compose.py<br/>(composition root)"] --> A
  M --> FA
  M --> J
```

- `domain/`: what is owed after an audit position (`owed.py`, `owed`,
  `AuditPosition`, `AuditedNotification`) and the one `step` both
  machines take (`lifecycle.py`, `IllegalTransition`).
- `application/`: the use case (`deliverer.py`, `Deliverer`,
  `AuditDamaged`) and its ports (`ports.py`, `AuditSource`,
  `NotificationSink`).
- `adapters/audit/`: `FollowedAudit`, the audit followed through facts'
  `AuditFollower`.
- `adapters/journal/`: `Journal`, the journal file.
- `docs/`: both lifecycles ([lifecycle.md](docs/lifecycle.md)), the
  journal's lines and its resume rule ([journal.md](docs/journal.md)), and
  the gotchas ([gotchas.md](docs/gotchas.md)).

Terms are defined in the [glossary](../../docs/glossary.md), decisions in
the [ADRs](../../docs/adr/README.md), the shared language and the log's
formats in [gregoreo/facts](../facts/README.md).

## Reads and writes

It reads `audit.log` in the data directory through a read-only medium: no
lock, nothing created, written or synced there. It writes only its
journal, a local file, appended to and synced line by line. It resumes
from the journal's last complete line ([journal.md](docs/journal.md)),
so there is no cursor file, and a deleted journal is rebuilt from the
audit.

## Ports and adapters

- In: `AuditSource`, implemented by `FollowedAudit`.
- Out: `NotificationSink`, implemented by `Journal`. Planned: notification
  adapters to other hosts (ADR 0059), and `Delivered` reported through the
  ingest port.

## SLA and failure behaviour

A notification is journaled within a poll of its audit write. Delivery is
at least once: a torn last line, or a line whose sync failed, is
journaled again after a restart. Fail-stop: a sink that raises stops the
poll at that notification and the `Deliverer` is `FAILED`; damage in the
audit (`AuditDamaged`) comes after everything before it was journaled.
Either way the remedy is a restart, which resumes from the journal.

## Running and testing

Its tests run in the gates (AGENTS.md, "Gates"):
`docker compose --profile dev run --rm gates`. The domain and the use case
are tested over in-memory fakes of the two ports, and each port's contract
suite runs on the fake and on the real adapter, so a fake cannot drift
([docs/development.md](../../docs/development.md)).
