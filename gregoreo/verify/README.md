# verify

A read-only tool, not a process (ADR 0042, ADR 0065): `gregoreo verify`
reads the whole retained log as a full-read start does, then its hot tail as the next start will, and
changes nothing.
A start reads only the hot tail; `verify` is the full check it skips.

## What it holds

- `__init__.py`: `verify_log`, its report (`VerifyReport`) and its
  give-up (`LogKeptMoving`).
- `docs/`: what it checks, what it reports, and how it reads a log that
  moves under it ([verify.md](docs/verify.md)).

It may import `gregoreo.facts`, `ingest` and `compact`, because it knows
both forms of a segment and replays them with the code that wrote them;
nothing but `gregoreo/__main__.py` imports it. Terms are defined in the
[glossary](../../docs/glossary.md), decisions in the
[ADRs](../../docs/adr/README.md).

## Reads and writes

It reads the log in `--data` through a read-only `DiskMedium`: every record
through a `LogReader(full_read=True)` under a store that takes no writes, then the hot tail through a
local `LogReader` under another such store, as a start does. The layout, to see whether the log moved, it
reads through a local `LogReader` alone. No lock, no sync, no file created or
deleted. So it runs beside `ingest`. It writes its verdict as one line to stdout or stderr,
and after a sound one a line for each finding that is no damage ([verify.md](docs/verify.md),
"What it reports").

The checks' definitions it compares are in the log (ADR
[0085](../../docs/adr/0085-a-checks-definition-is-a-fact.md)). So are the checks
it restores the saved state of, and it takes no config.

## Ports and adapters

None of its own: the command is wired in `gregoreo/__main__.py`. The
background scrubber (`verify --watch`, reporting damage as a fact) is
planned to grow from this package.

## Failure behaviour

Damage is exit 65, naming the segment and the check; a log that moved under
every pass is exit 75 (run it again); unusable arguments, or no log, exit 2.
The table: [`verify`](../../docs/features.md#verify-the-full-check-a-start-skips).

## Running and testing

```sh
uv run python -m gregoreo verify --data data
```

Its tests (`tests/test_verify.py`) run in the gates (AGENTS.md, "Gates"):
`docker compose --profile dev run --rm gates`.
