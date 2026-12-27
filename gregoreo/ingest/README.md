# ingest

The write side (ADR 0032, ADR 0065): the only process that writes the WAL.
It takes samples in through the ingest port, runs every check on them in the write path,
and acknowledges a write only once it and its decisions are synced. One
shard per process, one `ingest` per data directory.

## What it holds

- `domain/`: the series registry (`registry.py`, `SeriesRegistry`), the
  aggregate that admits a sample into its series and holds the hot tail in
  memory, the rules a sender's labels pass first (`label_rules.py`,
  `normalize_labels`), the rule by which a bundle is judged (`entities.py`,
  `Entities`, [below](#the-facts-of-a-bundle)), and the lifecycle of a check's name
  (`defined_checks.py`, `DefinedChecks`, [below](#the-lifecycle-of-a-checks-name)).
- `application/`: the store (`store.py`, `TimeSeriesStore`), its port to the
  log (`ports.py`), a batch's
  admission (`admission.py`), the checks' decisions on it (`deciding.py`), a bundle before its
  record and after it (`bundles.py`), the checks that run (`lives.py`, `Lives`),
  the ingest port's side of one connection, each frame one call of the store (`stream.py`,
  `Stream`), and the shard's config (`config.py`, `load_config`).
- `infrastructure/`: the log's writer (`log_writer.py`, `LogWriter`),
  with the `.col` it has open (`compaction.py`, `Compaction`) and the series
  catalog as it changes it (`catalog_writer.py`, `CatalogWriter`); segment
  compaction, a step between two frames (`compactor.py`), and the child
  process that builds each `.col` and frames it on standard output
  (`build_child.py`; the build itself is in `gregoreo/facts`).
- `adapters/port/`: the ingest port on a Unix domain socket (`port_server.py`),
  and the one loop, on the one thread (`serving.py`). `listen` makes the socket,
  `PortServer` turns the bytes of each connection into frames for its `Stream`.
  `serve` gives each client its turn, then moves the compaction a step, and fails
  stop on a log failure.
- `__init__.py`: the composition roots, `open_store` and
  `open_memory_store`, and the builder both go through, `open_store_over`.
- `docs/`: the gotchas about admission, configuration, what is owed
  and compaction ([gotchas.md](docs/gotchas.md)).

Terms are defined in the [glossary](../../docs/glossary.md), decisions in
the [ADRs](../../docs/adr/README.md), the shared language and the log's
formats in [gregoreo/facts](../facts/README.md).

## Reads and writes

It writes the shard's log in `--data` through `LogWriter`
(`infrastructure/log_writer.py`), the only class that writes it (ADR
[0075](../../docs/adr/0075-a-log-reader-and-a-log-writer.md)): the WAL's segments, the series
catalog, a snapshot at each segment's start, and `audit.log`, written
after each WAL write and before the write is acknowledged. It reads its
config from `--config`, at a start: it says which checks should be in force. A start writes
the removal of each check that the config no longer has, then the definition of each one
that is not in force (below), so no reader of the log needs the config to know what runs and
by what rule (ADR [0085](../../docs/adr/0085-a-checks-definition-is-a-fact.md)). At `--socket` it makes
a socket file, which holds nothing
and stays after a stop. Every other process reads what it writes, read-only.

`ingest` does not know the `.col` format (ADR 0065), with four
allow-listed exceptions of its own. Until `compact` runs as its own
process, `compaction.py` writes and seals a `.col`, and `compactor.py` and
`build_child.py` import the build. `log_writer.py` skims a `.col` before
retention deletes it, and compacts no segment longer than a `.col` may span,
so it needs the codec as long as `ingest` does either. Two more are in
`gregoreo/facts`, as `ingest` reads its log through them until then:
`log_reader.py` and `segments.py`.

## The facts of a bundle

Every fact of a bundle goes through `Entities` (`domain/entities.py`), live and at a replay. It hands the
fact to the lifecycle of its entity, today `DefinedChecks`, and keeps the *newest end*: the LSN of the
last fact that ended an entity. The snapshot holds it, so it is known after retention deleted that
fact (ADR [0087](../../docs/adr/0087-a-bundle-of-reported-facts-is-one-record.md)).

A bundle that a client reports is judged first (`Entities.judge`), so that a repeat undoes nobody's
change (ADR [0088](../../docs/adr/0088-the-port-takes-bundles-and-no-fact-is-accepted-twice.md)). The
answer is what to write, with what each fact will cite, or every refusal; nothing changes. The rules, in
their order, are in
[port.md](../facts/docs/port.md#how-ingest-judges-a-bundle). They stand there once for every kind of
fact: a new kind is a row of `BUNDLE_FACTS` and a `Lifecycle`. A rule across entities would need a
step of its own in `judge`, and an end that nobody reports has to move the newest end as well (the
ADR's Consequences).

The store's `report_bundle` does the rest, in this order:

1. `judge`, and whether one record has room for what is to be written (12). A refused bundle ends
   here, with nothing changed;
2. one record of the log, synced;
3. each fact in the order of the bundle: it goes through `Entities`, the life of the check it ends is
   over and its alerts are closed, and the check it defines begins to judge
   (ADR [0089](../../docs/adr/0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md)).
   A check that raises as it begins adds its quarantine, a record of the log with a sync of its own;
4. one audit of the facts, the closings and those quarantines, in several records if it is over
   65,535 bytes;
5. the answer: an LSN for each report, 0 for a removal of what is not in force.

A bundle of nothing new is judged and answered, with no read and no write. The port's `Stream` hands
over the frame of a bundle as it came, in its place among the others, and makes ACCEPTED or REFUSED of
the answer. It knows nothing of checks. What the bundle changed in the store's state is told before.

## The lifecycle of a check's name

`DefinedChecks` holds which definition of each name is in force (ADR
[0086](../../docs/adr/0086-a-checks-removal-is-a-fact-that-cites-its-definition.md)). It tells
`Entities.judge` what is in force and which event a report becomes (`event`), and `apply`
moves the name:

```mermaid
stateDiagram-v2
  UNDEFINED --> DEFINED : CheckDefined
  DEFINED --> DEFINED : CheckDefined
  DEFINED --> UNDEFINED : CheckRemoved
```

What a client reports moves the name, or does not:

| The name is | Reported | REPLACES | |
|---|---|---|---|
| `UNDEFINED` | a definition | 0 | `CheckDefined`, if nothing ended since the client read; else refused (19) |
| `UNDEFINED` | a definition | an LSN | refused (15) |
| `UNDEFINED` | a removal | an LSN | so already, nothing written |
| `DEFINED` | the definition in force | any | so already, nothing written |
| `DEFINED` | another definition, a removal | the LSN in force | `CheckDefined`, `CheckRemoved` |
| `DEFINED` | another definition | 0 | refused (15) |
| `DEFINED` | another definition, a removal | another LSN | refused (15) |
| either | a removal | 0 | refused (16) |

An LSN beyond the end of the log is refused (15) in every row. A definition of the version in force
with other bytes, which only a collision of hashes gives, is refused (16) where another would be
written.

A `CheckDefined` in `DEFINED` is of other bytes: those in force already are no news. It cites the
LSN of the definition it replaces (signature `replacing`), one from `UNDEFINED` cites nothing
(`reported`), and a `CheckRemoved` cites the LSN of the definition it ends. A fact that cites
anything else is refused (ADR
[0087](../../docs/adr/0087-a-bundle-of-reported-facts-is-one-record.md)).
At most 100,000 names may be defined, and all definitions together may have 33,554,432 bytes. A
bundle that would leave more is refused (`room`, 18), unless it leaves no more than there was. `apply`
never asks, so a log written under higher limits is still read.

At a start the store asks it what the config changes (`changes`), after the replay and before the
first write, so a config with too many checks is refused with the log as it was. The bytes are not
asked of a config. Then it writes
the facts as bundles, as many to a record as fit (`Log.fits`): the removals by name, then the
definitions by name. A name that gets another version has the definition alone. At the LSN of each,
the version it ends is closed (`CheckClosing`), with nothing held of its alerts any more, and the
one it begins judges the samples after it
(ADR [0089](../../docs/adr/0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md)).
The checks themselves are built from the definitions in the log (`Lives`), never from the config. A start with the checks that are in force writes nothing.

For each record, before the next: one write and one sync of the log; the quarantines of its checks
that raised as they came; and one audit of all that, in several records if it is over 65,535 bytes.
1,000 checks of 250 bytes are 4 records of the log and 7 of the audit. A cut leaves whole records, and
the next start writes the rest.

## Ports and adapters

- In: the ingest port on a Unix domain socket, the only way in. Its protocol is
  [port.md](../facts/docs/port.md) (why it is so: ADR
  [0079](../../docs/adr/0079-the-ingest-port-is-a-stream-of-facts.md)). It takes samples,
  which the [gateway](../gateway/README.md) reports for the senders that speak HTTP,
  deliveries, which [`deliver`](../deliver/README.md) reports, and bundles of definitions and
  removals of checks. No tool of gregoreo reports those yet (planned: `gregoreo checks`).
  Planned: the other processes send their reports through it.
- Inside, for delivery: `report_delivered` and `report_delivery_failed` of the store, the
  only way a delivery enters the log (ADR
  [0082](../../docs/adr/0082-delivered-names-its-notifications.md)). The ingest port
  calls them for a client's frame. Each refuses by itself a report that names nothing
  owed or that no record can hold.
- Inside, for checks: `report_bundle` of the store takes the definitions and removals of a
  running shard from the port ([above](#the-facts-of-a-bundle)), and `defined` says which are in
  force.
- Out: nothing. `ingest` sends no notification: an alert stays owed until a client
  reports it delivered (ADR 0032).
- Inside: the store's log port, `EventLog[Encoded]`
  (`application/ports.py`), which `LogWriter` implements; the encoding is
  the log's own, bound once when the store is made. Given a log that can
  only be read (`ReadableLog`, a `LogReader`), the store recovers and
  answers, and refuses every write: `verify` uses it so.

## SLA and failure behaviour

An acknowledged write is never lost: it is synced, with its decisions,
before the answer. Checks decide before the acknowledgement, so a heavy read
elsewhere can never delay an alert. `ingest` has one thread
([ADR 0072](../../docs/adr/0072-ingest-has-one-thread.md)), and a slow or silent
client holds up nobody: a round of the loop takes one frame at most
from each, never waits for the rest of one, and does not read a client that leaves
its acknowledgements unread. The port serves 64 clients at once and closes one more
at once, so that a client that leaks connections cannot take the descriptors the log
needs for its files. Bytes that do not follow the protocol, or a client that
goes away, end that client's stream only.
A log failure is fail-stop (exit 70 with no acknowledgement, the supervisor restarts it
and recovery replays the log); a corrupted log
exits 65 and is never repaired by a restart. One refusal must not be restarted at
all: at `segment N, the active one, is gone from the medium`, put the file back
in `wal/` first, as the next start would accept the log without it
([ADR 0078](../../docs/adr/0078-a-log-that-lost-data-is-refused.md)).
A SIGTERM during a start, before the handlers are installed, ends the process with the
signal (-15, or 143 from a shell) and not with 0. Nothing is lost: the next start recovers
as after a kill. The exit codes and output:
[Running `ingest`](../../docs/features.md#running-ingest).

## Running and testing

```sh
mkdir -p run
uv run python -m gregoreo ingest --config config --data data --socket run/ingest.sock
```

Samples come by the [gateway](../gateway/README.md) on the same socket.

The path is 107 bytes at most, and its directory must exist and be writable by
`ingest`'s user only. The socket is mode
0600: only the user `ingest` runs as (and root) can connect. A socket that another
process listens on, a file that is no socket, or a symlink is refused with exit 2,
before the log is opened; a socket left by an `ingest` that is gone is replaced.

Its tests run in the gates (AGENTS.md, "Gates"):
`docker compose --profile dev run --rm gates`; as a real process in
`-m process`, and against real Prometheus and vmagent in `-m containers`
([docs/development.md](../../docs/development.md)).
