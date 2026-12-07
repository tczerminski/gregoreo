# gregoreo

A time series database in Python where alerting checks are part of the write
path instead of a separate system polling it.

A typical monitoring stack is a time series database, a separate rule engine
that queries it every N seconds, Alertmanager, and configuration management
to ship rule files around. gregoreo explores a different shape: every check
is a materialized view over the stream of incoming samples, updated the
moment the data arrives — no timer, no polling.

> An alert is a materialized view over metrics, so let the database compute it.

The name comes from the Greek γρηγορέω, "to keep watch".

This is an experiment and a showcase, not a product. The goal is to measure
the idea honestly — time to detection, CPU cost, behaviour under a traffic
spike — and to name the places where it breaks.

## Status

Early. What exists today:

- **Write-ahead log** — the single source of truth. CRC-checked records
  addressed by their byte offset (LSN), synced on every append, and a
  recovery that tells a torn write (truncated) from corruption (fatal).
- **Series definitions** — samples refer to a numeric series ID introduced
  once by a definition record; label sets are canonical, samples are
  strictly ordered in time per series.
- **Projections** — materialized views fed every event right after it is
  durable, rebuilt from the log on startup, and warmed up from history when
  added at runtime. Checks will be projections.

Not there yet: checks themselves, group commit, sharding, decision traces.

## Layout

```
gregoreo/
├── domain/            # Labels, Sample, Series, events, SeriesRegistry, Projection
├── infrastructure/    # WriteAheadLog (bytes on disk), WalEventLog (events <-> records)
└── application/       # TimeSeriesStore: the write path
```

## Development

Requires Python 3.13 and [uv](https://docs.astral.sh/uv/).

```sh
uv run pytest
```
