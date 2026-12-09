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
  added at runtime.
- **Checks** — projections that decide. Each tracks the series matching its
  labels (including series that appear later, with no reload) and keeps a
  per-series state of OK, PENDING or FIRING as plain data. Every state change
  is a transition that names the LSN of the sample that caused it, so any
  decision can be reproduced by replaying the log up to that point. Two
  types exist: `ThresholdCheck` (above a threshold for a duration, measured
  in data time — sample timestamps, never the wall clock) and `NOfMCheck`
  (at least n of the last m samples above a threshold). A new type only
  defines its initial state and how one sample moves it.
- **Notifications** — only on the live path. Decisions are derived data and
  are not written to the log; a restart or a check warming up from history
  rebuilds them and discards them instead of notifying again.

```python
from gregoreo import open_store
from gregoreo.domain.checks import ThresholdCheck

class Print:
    def notify(self, transition):
        print(transition)

cpu_high = ThresholdCheck("cpu_high", {"__name__": "cpu"}, threshold=0.9, for_duration=30)
with open_store("wal.bin", projections=[cpu_high], notifier=Print()) as store:
    store.append({"__name__": "cpu", "host": "a"}, timestamp=100, value=0.95)  # OK -> PENDING
    store.append({"__name__": "cpu", "host": "a"}, timestamp=130, value=0.97)  # PENDING -> FIRING
```

Not there yet: resolve debounce, absence-of-data alerts, snapshots, WAL
segments, group commit, sharding, check versions in the log.

## Layout

```
gregoreo/
├── domain/            # Labels, Sample, Series, events, SeriesRegistry, Projection
│   └── checks/        # Check, SeriesCheck, ThresholdCheck, NOfMCheck, Transition
├── infrastructure/    # WriteAheadLog (bytes on disk), WalEventLog (events <-> records)
└── application/       # TimeSeriesStore (the write path), Notifier
```

## Development

Requires Python 3.13 and [uv](https://docs.astral.sh/uv/).

```sh
uv run pytest
```
