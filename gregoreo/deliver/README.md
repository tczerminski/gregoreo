# deliver

The process that hands notifications on (ADR 0065). It follows `audit.log`
read-only, as `query` does, appends each notification owed (an alert's
transition or a removed check's closing) to a journal on the host, one JSON
line each, and reports it to `ingest` through the ingest port. What is owed is said by
`Owed`, the facts' machine that `ingest` and `query` use too, folded from the whole audit
([owed.md](../facts/docs/owed.md)). What was reported is in the audit as delivered, so a start
goes on from the oldest notification that nobody was told of (ADR
[0083](../../docs/adr/0083-deliver-goes-on-from-what-is-owed.md)).

Every 200 ms, on one thread, it does one of two things:

- **Nothing is in flight:** it takes a *portion*, the oldest owed, at most 100 and what
  fits one frame. It hands each to the sink and reports them together.
- **A portion is in flight,** as `ingest` has not acknowledged it: it reports that portion once more.
  Nothing further goes out until then.

## What it holds

Ports and adapters: the domain says where in the audit a notification is,
how much a report holds and how a machine steps, the application is the
use case and the three ports it owns, and the adapters implement them. Only
the composition root, `compose.py`, imports the adapters.

```mermaid
flowchart LR
  subgraph core["gregoreo/deliver (core)"]
    D["domain: AuditPosition, size_of(), step()"]
    A["application: Deliverer<br/>(Deliverer.State)"]
    PS(["port AuditSource"])
    PN(["port NotificationSink"])
    PR(["port Reports"])
    A --> D
    A --> O["facts' domain: Owed, audited()"]
    A --> PS
    A --> PN
    A --> PR
  end
  FA["adapters/audit: FollowedAudit<br/>(facts' AuditFollower)"] -. implements .-> PS
  J["adapters/journal: Journal<br/>(Journal.Tail; file, fsync, torn line)"] -. implements .-> PN
  R["adapters/port: PortReports<br/>(facts' PortConnection)"] -. implements .-> PR
  R --> I[ingest]
  M["gregoreo/deliver/compose.py<br/>(composition root)"] --> A
  M --> FA
  M --> J
  M --> R
```

- `domain/`: where a notification is in the audit (`audit_position.py`,
  `AuditPosition`), the bytes a portion takes in its report (`portion.py`) and the one `step` both
  machines take (`lifecycle.py`, `IllegalTransition`).
- `application/`: the use case (`deliverer.py`, `Deliverer`,
  `AuditDamaged`) and its ports (`ports.py`, `AuditSource`,
  `NotificationSink`, `Reports`, `Blamed`).
- `adapters/audit/`: `FollowedAudit`, the audit followed through facts'
  `AuditFollower`.
- `adapters/journal/`: `Journal`, the journal file.
- `adapters/port/`: `PortReports`, the reports as frames on a stream to `ingest`.
- `docs/`: both lifecycles ([lifecycle.md](docs/lifecycle.md)), the
  journal's lines ([journal.md](docs/journal.md)), and
  the gotchas ([gotchas.md](docs/gotchas.md)).

Terms are defined in the [glossary](../../docs/glossary.md), decisions in
the [ADRs](../../docs/adr/README.md), the shared language and the log's
formats in [gregoreo/facts](../facts/README.md).

## Reads and writes

It reads `audit.log` in the data directory through a read-only medium: no
lock, nothing created, written or synced there. It writes only its
journal, a local file, appended to and synced line by line
([journal.md](docs/journal.md)). There is no cursor file, and no start reads the
journal back: what `ingest` acknowledged is in the audit.

## Ports and adapters

- In: `AuditSource`, implemented by `FollowedAudit`.
- Out: `NotificationSink`, implemented by `Journal`. It returns a receipt for each message
  sent. Planned: notification adapters to other hosts (ADR 0059).
- Out: `Reports`, implemented by `PortReports`: DELIVERED and DELIVERY_FAILED frames on the
  ingest port ([port.md](../facts/docs/port.md)).

## SLA and failure behaviour

A notification is journaled within a poll of its audit write, unless the same
poll reads that it is owed no more: a closing or a quarantine superseded it,
or a `Delivered` names it
([gotchas](docs/gotchas.md#a-deliver-that-was-down-journals-less-than-one-that-ran)).
A long backlog goes out at 100 a poll.
Between polls `deliver` keeps what is owed and the portion in flight. A start reads the whole
audit, in pieces of 100 writes: its time grows with the audit, its memory does
not, beyond what is owed and one piece. A piece is bounded in writes and not in bytes, so large
writes make it larger.

**Delivery is at least once.** What was sent and not acknowledged is told again by the next
start: one portion, 100 notifications at most. While `ingest` is away nothing new is decided, and
`deliver` sends one portion and then waits, repeating the report. Started again in that time, it
tells the same portion again.

**It does not say why it waits.** An audit that cannot be read to its end (EIO, no permission) holds
back every new alert until it can
([gotcha](docs/gotchas.md#an-audit-that-cannot-be-read-holds-alerts-back-without-a-word)). A socket that is not there and one it may not write to look the same as an
`ingest` that is away. In each case there is nothing on stderr, and `/status` is 503 once the oldest has been owed for 60
seconds. Then check that `audit.log` can be read, that `--socket` is the path that `ingest` listens on, and that `deliver` may
write to it. The socket has mode 0600, so `deliver` has to run as the user of `ingest`.

**What `ingest` refuses is done with until the next start.** Code 13 says that it is not owed any
more. Code 12 says that no record can hold the delivery, so it stays owed, and each start
tells it again. One whose report fits no frame is treated the same, and no frame is sent
([gotcha](docs/gotchas.md#a-refused-notification-is-told-again-at-each-start)).

**What ends it.** `deliver` is fail-stop: each of these ends the process, and the next
start goes on from the oldest owed:

- *The sink fails.* What went out before is reported first, then the failure, which `/status`
  shows as `delivery_failed`. If the first is not acknowledged, the failure is not
  reported. A frame has 10 s, and there are two at most, so the process ends within 20 s.
- *`ingest` blames a frame* (codes 2 to 4). That is a bug in one of the two, and starting again
  repeats it: the text on stderr is what to report.
- *The audit is damaged* (`AuditDamaged`). All before the damage is told and
  acknowledged first, so with `ingest` away `deliver` waits. A restart can't repair it.

**A stop** (SIGTERM, SIGINT) lets the poll in progress finish and reports a portion in flight
once more. With an `ingest` that takes the connection and does not answer, that is up to 10 s for each
of the two, almost 20 s together: give a supervisor a longer grace period than that
(`compose.yaml` has 30 s). With no
portion in flight a stop is immediate. A SIGTERM during a start, before the handlers are
installed, ends the process with the signal (-15, or 143 from a shell) and not
with 0. Nothing is lost: the first poll comes after the handlers.

**One `deliver` for a data directory.** Two are not refused, and each would send
everything.

## Running and testing

```sh
uv run python -m gregoreo deliver --data data --journal journal.jsonl --socket run/port
```

Its composition root, `compose.py`, opens the data directory read-only
first, looks at the socket's path, and opens the journal last, so a refused start leaves no
journal behind; then it polls every 200 ms until SIGTERM or SIGINT. `--socket` is the one `ingest`
listens on. `ingest` need not run yet: `deliver` starts without it and reports once it is there.
Exit codes:

| Code | When | The `Deliverer` |
|---|---|---|
| 0 | SIGTERM or SIGINT, once the poll in progress is done and a portion in flight was reported once more | STOPPED |
| 2 | an unusable `--data` (missing, not a directory, not ours to read) or journal path (its directory missing, a directory, no permission), or a `--socket` that is over 107 bytes or no socket, before the first poll | never built |
| 65 | damage in the audit, once all before it is told and acknowledged | FAILED |
| 70 | the journal failed while running (a write, a sync, receipts no report can hold) | FAILED |
| 70 | `ingest` blamed a frame (codes 2 to 4) | FAILED |
| 70 | any other error opening `--data` (EIO), as for `query` | never built |

The table: [docs/features.md](../../docs/features.md#handing-notifications-on-deliver).

Its tests run in the gates (AGENTS.md, "Gates"):
`docker compose --profile dev run --rm gates`. The domain and the use case
are tested over in-memory fakes of the three ports, and each port's contract
suite runs on the fake and on the real adapter, so a fake cannot drift
([docs/development.md](../../docs/development.md)). The process itself, in
this process: `tests/test_deliver_main.py`; as a real process beside
`ingest`: `tests/test_processes_together.py` and, with both killed at random,
`tests/test_processes_killed.py`; with `query` and the gateway too: `tests/test_end_to_end.py`
(all `-m process`).
