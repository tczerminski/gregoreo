"""gregoreo: one package per process (docs/adr/0065).

- `facts/`: the shared language, the facts and the log's formats; every
  process imports it, and it imports none of them.
- `ingest/`: writes the log and decides the checks (gregoreo/ingest/README.md).
- `query/`: reads the log beside `ingest` and serves it (gregoreo/query/README.md).
- `compact/`: the planned compaction process (gregoreo/compact/README.md).
- `verify/`: the read-only full check of a log, a tool, not a process.
- `__main__.py`: the launcher, the one module that imports more than one
  process.

This module imports nothing from gregoreo, so importing one process never
loads another.
"""
