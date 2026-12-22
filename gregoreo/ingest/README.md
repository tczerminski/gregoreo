# ingest

The write side (ADR 0032, ADR 0065): the only process that writes the WAL.
It takes samples in over HTTP, runs every check on them in the write path,
and acknowledges a write only once it and its decisions are synced. One
tenant per process, one `ingest` per data directory.

## What it holds

- `domain/`: the series registry (`registry.py`, `SeriesRegistry`), the
  aggregate that admits a sample into its series and holds the hot tail in
  memory.
- `application/`: the store (`store.py`, `TimeSeriesStore`), a batch's
  admission (`admission.py`), the checks' decisions on it (`deciding.py`),
  delivery inside `ingest` with its `Notifier` port (`delivery.py`), and
  the tenant's config (`config.py`, `load_config`).
- `infrastructure/`: the one writer thread that merges requests into group
  commits and fails stop on a log failure (`writer.py`), and the
  scheduling of segment compaction in a spawned child
  (`compactor.py`; the build itself is in `gregoreo/facts`).
  `build_child.py` runs that build in a plain child process and frames it
  on standard output; nothing starts it yet.
- `adapters/remote_write/`: the HTTP entry (`http_ingest.py`, `serve`):
  Prometheus remote write at `/api/v1/write`, decoded by hand
  (`remote_write.py`, `snappy.py`), the text import at
  `/api/v1/import/prometheus`, and `GET /status` (`status.py`).
- `__init__.py`: the composition roots, `open_tenant_store` and
  `open_memory_store`, and the builder both go through, `open_store_over`.
- `docs/`: the gotchas about admission, delivery inside `ingest` and
  compaction ([gotchas.md](docs/gotchas.md)).

Terms are defined in the [glossary](../../docs/glossary.md), decisions in
the [ADRs](../../docs/adr/README.md), the shared language and the log's
formats in [gregoreo/facts](../facts/README.md).

## Reads and writes

It writes the tenant's log in `--data` through `TenantLog` (in
`gregoreo/facts`), opened as the writer: the WAL's segments, the series
catalog, a snapshot at each segment's start, and `audit.log`, written
after each WAL write and before the write is acknowledged. It reads its
config from `--config`. Every other process reads what it writes, read-only.

`ingest` does not know the `.col` format (ADR 0065), with three
allow-listed exceptions: `TenantLog` still reads `.col` on a full read, until
it is split into a reader and a writer, and `compactor.py` and
`build_child.py` import the build until `compact` runs as its own process.

## Ports and adapters

- In: HTTP (remote write and the text import). The planned way in is one
  ingest port over Unix domain sockets, where the other processes report
  their facts; it does not exist yet.
- Out: the `Notifier` port. `ingest` runs with `Refusing`, so every alert
  stays owed and `/status` shows `delivery_failing` (ADR 0039).
- Inside: the store's log port, `EventLog[Encoded]`
  (`application/store.py`), which `TenantLog` implements; the encoding is
  the log's own, bound once when the store is made. The writer thread
  reads the store through `Writer.Store` (`infrastructure/writer.py`), the
  four members it calls.

## SLA and failure behaviour

An acknowledged write is never lost: it is synced, with its decisions,
before the answer. Checks decide before the acknowledgement, so a heavy read
elsewhere can never delay an alert. A log failure is fail-stop (exit 70,
the supervisor restarts it and recovery replays the log); a corrupted log
exits 65 and is never repaired by a restart. The exit codes and output:
[Running `ingest`](../../docs/features.md#running-ingest).

## Running and testing

```sh
uv run python -m gregoreo ingest --config config --data data
```

Its tests run in the gates (AGENTS.md, "Gates"):
`docker compose --profile dev run --rm gates`; as a real process in
`-m process`, and against real Prometheus and vmagent in `-m containers`
([docs/development.md](../../docs/development.md)).
