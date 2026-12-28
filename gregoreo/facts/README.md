# facts

The language every gregoreo process shares (ADR 0065). It is not a process:
nothing runs here on its own. `domain/` is pure: nothing there reads a
clock, a file or a socket. `infrastructure/` holds the shared formats and
the log, so it reads and writes files, and the client's socket of the ingest port.
Nothing else here does.
`ingest`, `query`, `compact`, `deliver` and `gateway` each keep their own model and
share only what is in this package.

## What it holds

- `domain/`: the facts (domain events, `events.py`, `delivery.py`,
  `scraping.py`, `series.py`), the audit's entries (`audit.py`), the check
  language and its one check (`checks/`), the problem fold
  (`problems.py`), the machine that says which notifications are owed
  (`owed.py`), the one that says for how long the oldest of them has been the same
  (`owed_watch.py`), a bundle as a client's reports and as the facts
  written, its two answers and the kinds of fact it holds (`bundle.py`), the other frames
  of the ingest port as values (`port.py`), the projections (`projection.py`, `open_alerts.py`),
  the snapshot's state (`snapshot.py`), the log's layout as a read sees it
  (`layout.py`) and the shared JSON shape (`status_json.py`). A pure
  domain: the standard library and itself, nothing else
  (`tests/test_architecture.py`, `tests/test_check_purity.py`).
- `infrastructure/`: the log's formats and their versions (the record
  file, the segment's EVENTS, its bundles of reported facts and the stored form of a
  definition in the audit and a snapshot (`bundle_codec.py`), the records of single
  facts, the snapshot (version 11, with the definitions in force and the newest
  end), the `.col`, the catalog, the audit), the medium they are written on
  (`medium.py`, `disk_medium.py`),
  the log's one reading (`open_log.py`, `OpenLog`, the files opened, and
  `log_reader.py`, `LogReader`, the replay, and `files_check.py`,
  `FilesCheck`, the files held to what the replay said; over
  `segments.py`, `catalog.py` and `log_checks.py`; and `layout_read.py`),
  and the audit's follower with its second look (`audit_follower.py`,
  `second_look.py`), the bytes of the ingest port's frames, both ways
  (`port_codec.py`), and the socket its three clients, the gateway, `deliver` and `gregoreo checks`,
  report on (`port_connection.py`). Which file holds which format:
  [formats.md](docs/formats.md).
- `docs/`: the series phase machine drawn as marble diagrams
  ([checks.md](docs/checks.md), run as tests by
  `tests/test_marble_docs.py`), the check language's specification
  ([check-language.md](docs/check-language.md)), the lifecycle of a
  notification ([owed.md](docs/owed.md)), the formats
  ([formats.md](docs/formats.md)), the ingest port's protocol, enough to write a
  client in any language ([port.md](docs/port.md)), and the gotchas about the checks, the
  log's formats and storage, and its reading ([gotchas.md](docs/gotchas.md)).

Terms are defined in the [glossary](../../docs/glossary.md), decisions in
the [ADRs](../../docs/adr/README.md).

## Reads and writes

The package writes nothing on its own. A fact is written to the WAL by
`ingest`, the only writer (ADR 0032), and read back by every process
through the same types and the same `LogReader`, which has no method that
writes (ADR [0075](../../docs/adr/0075-a-log-reader-and-a-log-writer.md)). Who
opens a log how:

- `ingest` opens `LogWriter`, its own class and the only one that writes a log: it
  reads the log through a `LogReader` and takes over what that found, its
  open files included. It holds the directory's lock.
- `query` and `verify` open a `LogReader`. `verify`'s full read gives one
  to a store, which then takes no writes.

Every process but `ingest` opens its `DiskMedium` with `read_only=True`,
which creates, writes and syncs nothing.

## Running and testing

There is nothing to run. Its tests run in the gates (AGENTS.md, "Gates"):
`docker compose --profile dev run --rm gates`.
