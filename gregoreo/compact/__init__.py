"""compact: the planned process that rewrites closed segments as `.col`
(docs/adr/0032, 0040, 0065).

Not a process yet, and nothing here yet. Today the build is in
gregoreo/facts/infrastructure/compacted.py, run in a child of `ingest` and
scheduled by gregoreo/ingest/infrastructure/compactor.py, which appends and
commits it between requests. They move here when `compact` runs as its own
process (gregoreo/compact/README.md).
"""
