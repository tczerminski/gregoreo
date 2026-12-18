# facts

The language every gregoreo process shares (ADR 0065). It is not a process:
nothing runs here on its own, and nothing here reads a clock, a file or a
socket. `ingest`, `query`, `compact` and `deliver` each keep their own model
and share only what is in this package.

## What it holds

- `domain/`: the facts (domain events, `events.py`, `delivery.py`,
  `ha.py`, `series.py`), the audit's entries (`audit.py`), the check
  language and its one check (`checks/`), the problem fold
  (`problems.py`), the projections (`projection.py`, `open_alerts.py`),
  the snapshot's state (`snapshot.py`), the log's layout as a read sees it
  (`layout.py`) and the shared JSON shape (`status_json.py`). A pure
  domain: the standard library and itself, nothing else
  (`tests/test_layering.py`, `tests/test_check_purity.py`).
- `docs/`: the check's phase machine drawn as marble diagrams
  ([checks.md](docs/checks.md), run as tests by
  `tests/test_marble_docs.py`), the check language's specification
  ([check-language.md](docs/check-language.md)) and the gotchas about
  the checks ([gotchas.md](docs/gotchas.md)).

Terms are defined in the [glossary](../../docs/glossary.md), decisions in
the [ADRs](../../docs/adr/README.md).

## Reads and writes

Nothing. A fact is written to the WAL by `ingest`, the only writer
(ADR 0032), and read back by every process through the same types.

## Running and testing

There is nothing to run. Its tests run in the gates (AGENTS.md, "Gates"):
`docker compose --profile dev run --rm gates`.
