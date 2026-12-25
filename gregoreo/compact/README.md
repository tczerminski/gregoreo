# compact

The planned compaction process (ADR 0032, ADR 0040, ADR 0065): it will
rewrite each closed WAL segment but the newest as a lossless columnar
`.col`, and report each one to `ingest` as a fact. It does not run as a
process yet, and this package holds only its docstring.

## What it holds

- `__init__.py`: a docstring naming where compaction lives today.
- `docs/`: how compaction runs today and what moves here
  ([compaction.md](docs/compaction.md)).

Terms are defined in the [glossary](../../docs/glossary.md), decisions in
the [ADRs](../../docs/adr/README.md), the `.col` format in
[gregoreo/facts](../facts/README.md).

## Reads and writes

Today: nothing of its own. Compaction runs inside `ingest`
([compaction.md](docs/compaction.md)). Planned: it reads closed `.seg`
files read-only and writes `.col` files; the commit, a `SegmentCompacted`
fact, is reported to `ingest`. A `.col` is derived and can be rebuilt
from its `.seg` only until that fact: after it, the `.col` replaces the
`.seg` and is the segment's only copy (ADR 0032, ADR 0040, ADR 0042).

## Ports and adapters

Planned: one way out, the ingest port over Unix domain sockets, to report
a compacted segment. The port has no kind of frame for it yet.

## SLA and failure behaviour

Compaction is never urgent: a failed build is a WARNING and a retry, never
an outage, because the `.seg` stays the segment until the commit. What a
reader sees of it: [Segment compaction](../../docs/features.md#segment-compaction).

## Running and testing

Nothing to run on its own. Compaction's tests (`tests/test_compactor.py`,
`tests/test_compaction_store.py`, `tests/test_compaction_crashes.py`) run
in the gates (AGENTS.md, "Gates"): `docker compose --profile dev run --rm gates`;
the long time-lapse in `-m timelapse`
([docs/development.md](../../docs/development.md)).
