# deliver

The process that hands notifications on (ADR 0065). It follows `audit.log`
read-only, as `query` does, and appends each notification owed (an alert's
transition or a removed check's closing) to a journal on the host, one JSON
line each. What is owed is said by `Owed`, the facts' machine that `ingest`
and `query` use too, folded from the audit after the journal's last position:
what the journal holds is not owed again
([owed.md](../facts/docs/owed.md)). It is minimal: it
reports nothing back to `ingest` yet, though the ingest port takes such
reports, so in `ingest` every alert stays owed, and the gateway's `/status` is 503 once one has
been for 60 seconds.

## What it holds

Ports and adapters: the domain says where in the audit a notification is
and how a machine steps, the application is the
use case and the two ports it owns, and the adapters implement them. Only
the composition root, `compose.py`, imports the adapters.

```mermaid
flowchart LR
  subgraph core["gregoreo/deliver (core)"]
    D["domain: AuditPosition, step()"]
    A["application: Deliverer<br/>(Deliverer.State)"]
    PS(["port AuditSource"])
    PN(["port NotificationSink"])
    A --> D
    A --> O["facts' domain: Owed, audited()"]
    A --> PS
    A --> PN
  end
  FA["adapters/audit: FollowedAudit<br/>(facts' AuditFollower)"] -. implements .-> PS
  J["adapters/journal: Journal<br/>(Journal.Tail; file, fsync, torn line)"] -. implements .-> PN
  M["gregoreo/deliver/compose.py<br/>(composition root)"] --> A
  M --> FA
  M --> J
```

- `domain/`: where a notification is in the audit (`audit_position.py`,
  `AuditPosition`) and the one `step` both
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

A notification is journaled within a poll of its audit write, unless the same
poll reads that it is owed no more: a closing or a quarantine superseded it,
or a `Delivered` names it
([gotchas](docs/gotchas.md#a-deliver-that-was-down-journals-less-than-one-that-ran)).
Between polls `deliver` keeps nothing of what it handed on, so its memory and
the cost of a poll grow with what is new, not with the audit. Delivery is
at least once: a torn last line that is no whole JSON object is journaled
again after a restart. A line whose sync failed is in the file whole, so
on reopen it is the last position, not journaled again. Fail-stop: a sink
or a source that raises stops the poll at once and the `Deliverer` is
`FAILED`; damage in the audit (`AuditDamaged`) comes after everything
before it was journaled. Either way the remedy is a restart, which
resumes from the journal. A SIGTERM during a start, before the handlers are
installed, ends the process with the signal (-15, or 143 from a shell) and not
with 0. Nothing is lost: the first poll comes after the handlers.

A stated limit: after an fsync that failed with EIO, Linux may mark the
page clean, so a reopen can read the line from the page cache and take it
as the last position, and the line can later be lost from the disk.
Fail-stop keeps later lines from being acknowledged on top of it in the
same process; across a restart the limit stands. It is the lesson
PostgreSQL learned in 2018: a failed fsync is not retried as if nothing
happened, and what was in the page cache is not proof of what is on disk.

A known limit, not checked today: an audit position carries no log id. A
journal kept across a replaced data directory (another audit log) resumes
from its old position in the new audit, and silently skips every
notification up to it. Planned: each line carries the audit's log id, and
a mismatch at open is refused (65)
([gotchas](docs/gotchas.md#a-journal-kept-across-a-replaced-data-directory-skips-notifications)).

## Running and testing

```sh
uv run python -m gregoreo deliver --data data --journal journal.jsonl
```

Its composition root, `compose.py`, opens the data directory read-only
first and the journal after it, so a refused data directory leaves no
journal behind; then it polls every 200 ms until SIGTERM or SIGINT.
Exit codes:

| Code | When | The `Deliverer` |
|---|---|---|
| 0 | SIGTERM or SIGINT, once the poll in progress is done | STOPPED |
| 2 | an unusable `--data` (missing, not a directory, not ours to read) or journal path (its directory missing, a directory, no permission), before the first poll | never built |
| 65 | damage in the audit | FAILED |
| 65 | a journal whose last JSON line is no notification line (`Journal.Refused`), before the first poll; nothing in it changed | never built |
| 70 | the journal failed while running (a write or a sync) | FAILED |
| 70 | any other error opening `--data` (EIO), as for `query` | never built |

The table: [docs/features.md](../../docs/features.md#handing-notifications-on-deliver).

Its tests run in the gates (AGENTS.md, "Gates"):
`docker compose --profile dev run --rm gates`. The domain and the use case
are tested over in-memory fakes of the two ports, and each port's contract
suite runs on the fake and on the real adapter, so a fake cannot drift
([docs/development.md](../../docs/development.md)). The process itself, in
this process: `tests/test_deliver_main.py`; as a real process beside
`ingest` and `query`: `tests/test_end_to_end.py` (`-m process`).
