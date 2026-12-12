# gregoreo benchmark: checks in the write path (push) vs polling (poll)

- commit `1a743a7`, SYNC_METHOD `fdatasync`, Python 3.14.4 (CPython)
- AMD EPYC 9V45 96-Core Processor, 4 CPUs, Linux 7.0.0-1020-azure
- preset `full`, seed 42, started 2026-12-12T05:29:19.052612+00:00, ran 1468.3 s

Data time is virtual: the workload advances a simulated clock and nothing sleeps. Latency is data-time delay plus measured processing wall time; utilization is processing wall time per second of data time (above 1.0 the system cannot keep up in real time). Both models run the same `ThresholdCheck` (for_duration=0) over the same seeded data; `tests/test_bench.py` checks that polling at the scrape interval makes exactly push's decisions.

**Poll here is a model of when a poller looks, not of what it costs.** It runs in the same process and queries the store with a function call: no rule engine process, no HTTP, no query parsing or serialization, no TSDB work. Use it for latency and misses; the cost of real polling (VictoriaMetrics + vmalert as their own processes) is measured by `python -m bench stack`, see STACK.md there.

## Charts

### Push fires 27.1 µs after the anomalous sample is written; polling every 60 s fires 20 s after it at the median

![Push fires 27.1 µs after the anomalous sample is written; polling every 60 s fires 20 s after it at the median](charts/latency.svg)

### With 1,000 varied checks a series matches 13 of them, so push pays 41.3 µs per sample for 1,000 checks

![With 1,000 varied checks a series matches 13 of them, so push pays 41.3 µs per sample for 1,000 checks](charts/mixed.svg)

### A spike is expensive because of new series, not checks: creating 9,000 series takes 0.1 busy s without any checks, 0.5 s with push's K=10

![A spike is expensive because of new series, not checks: creating 9,000 series takes 0.1 busy s without any checks, 0.5 s with push's K=10](charts/timeline-spike.svg)

### A storm of 500 alerts at once barely registers: push's second goes from 0.021 to 0.069 busy s

![A storm of 500 alerts at once barely registers: push's second goes from 0.021 to 0.069 busy s](charts/timeline-storm.svg)

### Polling every 60 s never fires for 91% of the anomalies shorter than 60 s: 82% fall between ticks, 9% merge into an alert still on from an earlier one. Push missed 0 of 120.

![Polling every 60 s never fires for 91% of the anomalies shorter than 60 s: 82% fall between ticks, 9% merge into an alert still on from an earlier one. Push missed 0 of 120.](charts/missed.svg)

### A WAL append is 89% waiting for the disk: 234 µs of 262 µs per sample is the sync (fdatasync); in memory the whole append takes 7.92 µs

![A WAL append is 89% waiting for the disk: 234 µs of 262 µs per sample is the sync (fdatasync); in memory the whole append takes 7.92 µs](charts/wal.svg)

### Syncing once per scrape cuts a WAL append from 262 µs to 12 µs per sample at N=100 and 11 µs at N=10,000; push then fires 108 ms after the sample, once its scrape is on disk

![Syncing once per scrape cuts a WAL append from 262 µs to 12 µs per sample at N=100 and 11 µs at N=10,000; push then fires 108 ms after the sample, once its scrape is on disk](charts/group-commit.svg)

## Caveats: read before quoting a number

- **Virtual clock not validated in this run.** Run `uv run python -m bench validate <this dir>` and re-render: it measures how far real-time latency is from the virtual one.
- **Missed = unseen + merged.** An anomaly is missed when it never produced a FIRING. *Unseen*: no tick fell inside it. *Merged*: a tick saw it, but the alert was still firing from an earlier anomaly of the same series, because no tick saw the series recover in between (1163 across poll runs). An operator would see an alert during a merged anomaly, but one raised for something else.
- **Push latency excludes the rest of the scrape.** As specified, push processing is the wall time of the one append that fired. Appends of the same scrape that ran before it are in `queue_p50_ms` / `queue_p99_ms` in results.csv.
- **Poll's query.** `TimeSeriesStore.latest` answers from an inverted label index (the intersection of each matcher pair's series); over all poll runs it is 21% of evaluation time. Each check queries on its own, as a rule in a rule group does, and there is no query cache across checks.
- **The spike measures series creation.** `SeriesRegistry.record` picks a new series id with `max()` over all ids, which is O(N) per new series, so the spike's first second costs up to 0.607 busy s (memory, N=1,000) for push and poll alike. That is a store cost, not a check cost; it was not changed here.
- **Poll keeps evaluating series that stopped.** After the spike, its extra series have no new samples, but their last sample is still the latest at or before each tick, so poll evaluates them; Prometheus would mark them stale after 5 minutes. No spike series has an anomaly, so no decision changes.
- **Mixed checks are one synthetic rule set.** Most select one job and metric, a few a whole metric, a handful every series (see `bench/rules.py`); at K=1000 a series matches 13.3 checks on average. Push routes a sample only to the checks that select its series (decided once, when the series is defined), so it pays per matching check per sample; poll pays per matching series per tick. A real rule set may be more or less selective.
- **No evaluation cost per sample in WAL modes.** Push's evaluation cost is a difference of two write times; run-to-run variation of the syncs dwarfs it, so it is left empty.
- **Group commit trades latency for syncs.** In `wal-batch` each scrape is one `append_batch`: one sync per scrape (a scrape over 64 KiB is split into several records, each synced), and checks see a sample only once its batch is durable. Push latency and processing there are the whole batch's wall time, so they grow with N, unlike in the other modes, where they are one append's. Poll's latency, as specified, is tick time minus anomaly start plus the tick's cost: it does not count writing the scrape that made the sample visible, so next to group commit it is the more flattering of the two.
- **Short runs have few ticks.** Data time shrinks with N, so some polls tick only a few times (memory N=1,000 every 60 s: 3 tick(s), memory N=10,000 every 15 s: 4 tick(s), memory N=10,000 every 60 s: 1 tick(s), wal N=100 every 60 s: 2 tick(s), wal-batch N=100 every 60 s: 2 tick(s), wal-batch N=1,000 every 60 s: 2 tick(s), wal-batch N=10,000 every 15 s: 4 tick(s), wal-batch N=10,000 every 60 s: 1 tick(s)). Their utilization is a fair average; their latency and miss statistics are not, and the latency and miss charts use the N with the longest run instead.
- **Storm phase.** The storm starts at half the run plus 7 s, off the ticks on purpose (memory N=100: t=307 s, 7 s after a 15 s tick, 7 s after a 60 s tick; memory N=1,000: t=97 s, 7 s after a 15 s tick, 37 s after a 60 s tick; memory N=10,000: t=37 s, 7 s after a 15 s tick, 37 s after a 60 s tick; wal N=100: t=67 s, 7 s after a 15 s tick, 7 s after a 60 s tick; wal-batch N=100: t=67 s, 7 s after a 15 s tick, 7 s after a 60 s tick; wal-batch N=1,000: t=67 s, 7 s after a 15 s tick, 7 s after a 60 s tick). Starting on a tick would be poll's best case, just before one its worst; this is one arbitrary phase, and the storm rows' poll latency depends on it.
- **One run per configuration.** Except the repeated configuration in Noise, every number is a single run; read small differences against the noise table.
- **Push and poll pay different write costs.** Poll's write pass has no checks; each poll interval is a separate evaluator over that same pass, timed on its own, and its utilization is the shared write time plus its own evaluation time.

## Caps

- Data time shrinks with N (memory: N=100 600 s, N=1000 180 s, N=10000 60 s): N=10000 x K=100 costs about 1 s of CPU per second of data for push and 2.5 s for the three pollers.
- With 60 s of data, N=10000 sees a single 60 s poll tick: its utilization is right on average, its latency and miss statistics come from smaller N.
- WAL mode runs only N=100 (120 s of data): one sync per sample makes N=1000 already slower than real time on a laptop SSD.
- Spike (10x series for 30 s) runs up to N=1000 in memory mode (N=10000 would mean 100k series), at N=1000 only up to K=10 (K=100 alone took six minutes), and only with K=1 in WAL mode.
- Mixed (varied, selective checks) runs in memory mode only, N in {1000, 10000}, K in {10, 100, 1000}.
- Group commit (wal-batch: one append_batch, so one sync, per scrape) runs steady at N in {100, 1000, 10000} (120, 120, 60 s of data), K in {1, 10, 100}; spike and storm only up to N=1000 and with K=1.

Skipped by the caps (25): `mixed memory N=100`, `spike memory N=1000 K=100`, `spike memory N=10000 K=1`, `spike memory N=10000 K=10`, `spike memory N=10000 K=100`, `spike wal N=100 K=10`, `spike wal N=100 K=100`, `mixed wal N=100`, `spike wal-batch N=100 K=10`, `spike wal-batch N=100 K=100`, `storm wal-batch N=100 K=10`, `storm wal-batch N=100 K=100`, `mixed wal-batch N=100`, `spike wal-batch N=1000 K=10`, `spike wal-batch N=1000 K=100`, `storm wal-batch N=1000 K=10`, `storm wal-batch N=1000 K=100`, `mixed wal-batch N=1000`, `spike wal-batch N=10000 K=1`, `spike wal-batch N=10000 K=10`, `spike wal-batch N=10000 K=100`, `storm wal-batch N=10000 K=1`, `storm wal-batch N=10000 K=10`, `storm wal-batch N=10000 K=100`, `mixed wal-batch N=10000`.

## Noise

One configuration runs several times. Spread = (max − min) / mean over the runs.

| configuration | runs | write µs/sample | spread | eval µs/sample | spread | utilization | spread |
|---|--:|--:|--:|--:|--:|--:|--:|
| steady memory N=1,000 K=10 poll every 1 s | 3 | 6.42 | 7% | 17.2 | 13% | 0.0236 | 11% |
| steady memory N=1,000 K=10 poll every 15 s | 3 | 6.42 | 7% | 1.41 | 15% | 0.00783 | 8% |
| steady memory N=1,000 K=10 poll every 60 s | 3 | 6.42 | 7% | 0.454 | 18% | 0.00688 | 5% |
| steady memory N=1,000 K=10 push | 3 | 19.8 | 11% | 13.4 | 14% | 0.0198 | 11% |

Push evaluation cost at K=10 is 13.4 µs per sample with a run-to-run range of 1.8 µs: the effect is larger than the noise (threshold: 3x the range).

## All configurations

| scenario | mode | N | K | model | interval | ticks | anomalies | missed | of which merged | latency p50 | latency p99 | utilization | peak 1 s | eval µs/sample |
|---|---|--:|--:|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| steady | memory | 100 | 1 | push | – | 600 | 120 | 0 (0%) | 0 | 27.1 µs | 47.9 µs | 0.000792 | 0.00219 | 0.642 |
| steady | memory | 100 | 1 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 231 µs | 366 µs | 0.000935 | 0.0021 | 2.07 |
| steady | memory | 100 | 1 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4 s | 14 s | 0.000744 | 0.00196 | 0.159 |
| steady | memory | 100 | 1 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.000732 | 0.00171 | 0.0381 |
| steady | memory | 100 | 10 | push | – | 600 | 120 | 0 (0%) | 0 | 112 µs | 157 µs | 0.00196 | 0.00559 | 12.3 |
| steady | memory | 100 | 10 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 1.87 ms | 2.09 ms | 0.00255 | 0.00577 | 18.2 |
| steady | memory | 100 | 10 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4 s | 14 s | 0.000865 | 0.00468 | 1.37 |
| steady | memory | 100 | 10 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.000765 | 0.0046 | 0.369 |
| steady | memory | 100 | 100 | push | – | 600 | 120 | 0 (0%) | 0 | 967 µs | 1.09 ms | 0.0136 | 0.0333 | 129 |
| steady | memory | 100 | 100 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 18 ms | 21.2 ms | 0.0184 | 0.0397 | 176 |
| steady | memory | 100 | 100 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4.02 s | 14 s | 0.00206 | 0.0387 | 13.3 |
| steady | memory | 100 | 100 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.00109 | 0.0424 | 3.64 |
| steady | memory | 1,000 | 1 | push | – | 180 | 330 | 0 (0%) | 0 | 27.8 µs | 54.9 µs | 0.00849 | 0.0343 | 1.78 |
| steady | memory | 1,000 | 1 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 1.89 ms | 58.5 ms | 0.00965 | 0.0675 | 2.94 |
| steady | memory | 1,000 | 1 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4 s | 14 s | 0.00684 | 0.0156 | 0.137 |
| steady | memory | 1,000 | 1 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17 s | 54.3 s | 0.00675 | 0.0156 | 0.0424 |
| steady | memory | 1,000 | 10 | push | – | 180 | 330 | 0 (0%) | 0 | 122 µs | 216 µs | 0.0212 | 0.0434 | 14.5 |
| steady | memory | 1,000 | 10 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 17.4 ms | 38.9 ms | 0.0253 | 0.101 | 18.6 |
| steady | memory | 1,000 | 10 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4.02 s | 14 s | 0.00823 | 0.0524 | 1.53 |
| steady | memory | 1,000 | 10 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17 s | 54.3 s | 0.00712 | 0.0443 | 0.421 |
| steady | memory | 1,000 | 100 | push | – | 180 | 330 | 0 (0%) | 0 | 1.08 ms | 1.26 ms | 0.14 | 0.384 | 133 |
| steady | memory | 1,000 | 100 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 168 ms | 225 ms | 0.177 | 0.406 | 170 |
| steady | memory | 1,000 | 100 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4.23 s | 14.2 s | 0.0206 | 0.425 | 13.9 |
| steady | memory | 1,000 | 100 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17.2 s | 54.5 s | 0.0112 | 0.435 | 4.49 |
| steady | memory | 10,000 | 1 | push | – | 60 | 1186 | 0 (0%) | 0 | 28.1 µs | 66.8 µs | 0.0925 | 0.149 | 2.24 |
| steady | memory | 10,000 | 1 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 19.9 ms | 50.8 ms | 0.0927 | 0.161 | 2.26 |
| steady | memory | 10,000 | 1 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.02 s | 14 s | 0.072 | 0.14 | 0.191 |
| steady | memory | 10,000 | 1 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.0708 | 0.126 | 0.0672 |
| steady | memory | 10,000 | 10 | push | – | 60 | 1186 | 0 (0%) | 0 | 124 µs | 214 µs | 0.234 | 0.489 | 16.4 |
| steady | memory | 10,000 | 10 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 194 ms | 303 ms | 0.281 | 0.547 | 20.9 |
| steady | memory | 10,000 | 10 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.18 s | 14.3 s | 0.0916 | 0.559 | 1.96 |
| steady | memory | 10,000 | 10 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.08 | 0.562 | 0.792 |
| steady | memory | 10,000 | 100 | push | – | 60 | 1186 | 0 (0%) | 0 | 1.1 ms | 1.59 ms | 1.43 | 4.14 | 136 |
| steady | memory | 10,000 | 100 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 1.96 s | 2.57 s | 2.17 | 5.11 | 210 |
| steady | memory | 10,000 | 100 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 5.76 s | 15.9 s | 0.257 | 5.18 | 18.8 |
| steady | memory | 10,000 | 100 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.151 | 5.03 | 8.25 |
| steady | wal | 100 | 1 | push | – | 120 | 29 | 0 (0%) | 0 | 1.02 ms | 1.26 ms | 0.0262 | 0.16 | – |
| steady | wal | 100 | 1 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 330 µs | 388 µs | 0.0221 | 0.0429 | 2.95 |
| steady | wal | 100 | 1 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.0218 | 0.0428 | 0.171 |
| steady | wal | 100 | 1 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.0218 | 0.0428 | 0.0477 |
| steady | wal | 100 | 10 | push | – | 120 | 29 | 0 (0%) | 0 | 1.12 ms | 1.37 ms | 0.0239 | 0.0533 | – |
| steady | wal | 100 | 10 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 1.87 ms | 2 ms | 0.0236 | 0.046 | 18.3 |
| steady | wal | 100 | 10 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.0219 | 0.046 | 1.45 |
| steady | wal | 100 | 10 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.0218 | 0.0461 | 0.466 |
| steady | wal | 100 | 100 | push | – | 120 | 29 | 0 (0%) | 0 | 2.54 ms | 2.7 ms | 0.0374 | 0.0828 | – |
| steady | wal | 100 | 100 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 18.3 ms | 24.5 ms | 0.0396 | 0.0788 | 178 |
| steady | wal | 100 | 100 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4.02 s | 11 s | 0.0234 | 0.0972 | 15.8 |
| steady | wal | 100 | 100 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.0223 | 0.0805 | 4.77 |
| steady | wal-batch | 100 | 1 | push | – | 120 | 29 | 0 (0%) | 0 | 1.59 ms | 1.85 ms | 0.0012 | 0.00358 | – |
| steady | wal-batch | 100 | 1 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 238 µs | 280 µs | 0.00135 | 0.00196 | 2.16 |
| steady | wal-batch | 100 | 1 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.00115 | 0.00194 | 0.156 |
| steady | wal-batch | 100 | 1 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.00114 | 0.00195 | 0.0457 |
| steady | wal-batch | 100 | 10 | push | – | 120 | 29 | 0 (0%) | 0 | 2.79 ms | 3.06 ms | 0.00229 | 0.00608 | – |
| steady | wal-batch | 100 | 10 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 1.82 ms | 1.98 ms | 0.0029 | 0.00519 | 17.7 |
| steady | wal-batch | 100 | 10 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.00127 | 0.00515 | 1.41 |
| steady | wal-batch | 100 | 10 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.00118 | 0.00517 | 0.453 |
| steady | wal-batch | 100 | 100 | push | – | 120 | 29 | 0 (0%) | 0 | 14.4 ms | 16.2 ms | 0.0131 | 0.0325 | – |
| steady | wal-batch | 100 | 100 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 17.7 ms | 19.3 ms | 0.0184 | 0.0416 | 173 |
| steady | wal-batch | 100 | 100 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4.02 s | 11 s | 0.00249 | 0.0389 | 13.6 |
| steady | wal-batch | 100 | 100 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.00163 | 0.0435 | 4.99 |
| steady | wal-batch | 1,000 | 1 | push | – | 120 | 193 | 0 (0%) | 0 | 7.93 ms | 18.6 ms | 0.00825 | 0.0186 | – |
| steady | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 1.94 ms | 2.65 ms | 0.0137 | 0.105 | 1.96 |
| steady | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3 s | 14 s | 0.0119 | 0.103 | 0.143 |
| steady | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8 s | 27.8 s | 0.0118 | 0.103 | 0.0471 |
| steady | wal-batch | 1,000 | 10 | push | – | 120 | 193 | 0 (0%) | 0 | 20 ms | 23.8 ms | 0.0198 | 0.0428 | – |
| steady | wal-batch | 1,000 | 10 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 17.1 ms | 35.5 ms | 0.0292 | 0.12 | 17.5 |
| steady | wal-batch | 1,000 | 10 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3.02 s | 14 s | 0.0132 | 0.103 | 1.45 |
| steady | wal-batch | 1,000 | 10 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8.02 s | 27.8 s | 0.0122 | 0.103 | 0.444 |
| steady | wal-batch | 1,000 | 100 | push | – | 120 | 193 | 0 (0%) | 0 | 132 ms | 170 ms | 0.138 | 0.352 | – |
| steady | wal-batch | 1,000 | 100 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 167 ms | 217 ms | 0.181 | 0.402 | 169 |
| steady | wal-batch | 1,000 | 100 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3.2 s | 14.2 s | 0.0269 | 0.439 | 15.1 |
| steady | wal-batch | 1,000 | 100 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8.18 s | 28 s | 0.0168 | 0.435 | 5.06 |
| steady | wal-batch | 10,000 | 1 | push | – | 60 | 1186 | 0 (0%) | 0 | 108 ms | 187 ms | 0.11 | 0.199 | – |
| steady | wal-batch | 10,000 | 1 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 19.9 ms | 85.7 ms | 0.123 | 0.236 | 2.23 |
| steady | wal-batch | 10,000 | 1 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.02 s | 14 s | 0.103 | 0.216 | 0.229 |
| steady | wal-batch | 10,000 | 1 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.101 | 0.216 | 0.0701 |
| steady | wal-batch | 10,000 | 10 | push | – | 60 | 1186 | 0 (0%) | 0 | 211 ms | 350 ms | 0.233 | 0.464 | – |
| steady | wal-batch | 10,000 | 10 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 181 ms | 294 ms | 0.307 | 0.614 | 20.2 |
| steady | wal-batch | 10,000 | 10 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.18 s | 14.2 s | 0.123 | 0.611 | 1.69 |
| steady | wal-batch | 10,000 | 10 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.114 | 0.602 | 0.772 |
| steady | wal-batch | 10,000 | 100 | push | – | 60 | 1186 | 0 (0%) | 0 | 1.33 s | 1.75 s | 1.44 | 4.04 | – |
| steady | wal-batch | 10,000 | 100 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 1.85 s | 2.75 s | 2.07 | 5.16 | 198 |
| steady | wal-batch | 10,000 | 100 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 5.79 s | 15.8 s | 0.269 | 5.11 | 17.3 |
| steady | wal-batch | 10,000 | 100 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.176 | 4.95 | 8.01 |
| spike | memory | 100 | 1 | push | – | 600 | 117 | 0 (0%) | 0 | 26.4 µs | 101 µs | 0.00115 | 0.0117 | 0.621 |
| spike | memory | 100 | 1 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 1.74 ms | 1.86 ms | 0.0023 | 0.012 | 8.58 |
| spike | memory | 100 | 1 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5 s | 14 s | 0.00117 | 0.0302 | 0.786 |
| spike | memory | 100 | 1 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14 s | 58 s | 0.00108 | 0.00856 | 0.153 |
| spike | memory | 100 | 10 | push | – | 600 | 117 | 0 (0%) | 0 | 118 µs | 217 µs | 0.00296 | 0.0442 | 13.2 |
| spike | memory | 100 | 10 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 16.5 ms | 46.5 ms | 0.0137 | 0.0795 | 87.5 |
| spike | memory | 100 | 10 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5.02 s | 14 s | 0.00188 | 0.0453 | 5.67 |
| spike | memory | 100 | 10 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14 s | 58 s | 0.00127 | 0.037 | 1.47 |
| spike | memory | 100 | 100 | push | – | 600 | 117 | 0 (0%) | 0 | 1.05 ms | 1.2 ms | 0.0202 | 0.376 | 132 |
| spike | memory | 100 | 100 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 163 ms | 200 ms | 0.118 | 0.395 | 804 |
| spike | memory | 100 | 100 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5.17 s | 14.2 s | 0.00913 | 0.414 | 55.7 |
| spike | memory | 100 | 100 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14.2 s | 58.2 s | 0.00337 | 0.435 | 16 |
| spike | memory | 1,000 | 1 | push | – | 180 | 350 | 0 (0%) | 0 | 27.7 µs | 101 µs | 0.0214 | 0.137 | 1.62 |
| spike | memory | 1,000 | 1 | poll | 1 s | 180 | 350 | 0 (0%) | 0 | 14.5 ms | 72.3 ms | 0.0315 | 0.151 | 5.68 |
| spike | memory | 1,000 | 1 | poll | 15 s | 12 | 350 | 174 (50%) | 17 | 5 s | 14 s | 0.0183 | 0.137 | 0.389 |
| spike | memory | 1,000 | 1 | poll | 60 s | 3 | 350 | 286 (82%) | 5 | 13.5 s | 54.4 s | 0.0177 | 0.138 | 0.134 |
| spike | memory | 1,000 | 10 | push | – | 180 | 350 | 0 (0%) | 0 | 123 µs | 223 µs | 0.055 | 0.501 | 15.1 |
| spike | memory | 1,000 | 10 | poll | 1 s | 180 | 350 | 0 (0%) | 0 | 19.4 ms | 287 ms | 0.157 | 0.607 | 55.8 |
| spike | memory | 1,000 | 10 | poll | 15 s | 12 | 350 | 174 (50%) | 17 | 5.02 s | 14.2 s | 0.0269 | 0.5 | 3.84 |
| spike | memory | 1,000 | 10 | poll | 60 s | 3 | 350 | 286 (82%) | 5 | 13.9 s | 54.8 s | 0.0209 | 0.545 | 1.45 |
| spike | wal | 100 | 1 | push | – | 120 | 30 | 0 (0%) | 0 | 971 µs | 1.08 ms | 0.0725 | 0.407 | – |
| spike | wal | 100 | 1 | poll | 1 s | 120 | 30 | 0 (0%) | 0 | 2.26 ms | 3.22 ms | 0.075 | 0.415 | 5.28 |
| spike | wal | 100 | 1 | poll | 15 s | 8 | 30 | 15 (50%) | 4 | 3 s | 12.6 s | 0.0733 | 0.41 | 0.333 |
| spike | wal | 100 | 1 | poll | 60 s | 2 | 30 | 25 (83%) | 0 | 6 s | 23.6 s | 0.0733 | 0.41 | 0.113 |
| spike | wal-batch | 100 | 1 | push | – | 120 | 30 | 0 (0%) | 0 | 1.65 ms | 8.5 ms | 0.00293 | 0.0151 | – |
| spike | wal-batch | 100 | 1 | poll | 1 s | 120 | 30 | 0 (0%) | 0 | 1.61 ms | 1.72 ms | 0.0034 | 0.0138 | 3.56 |
| spike | wal-batch | 100 | 1 | poll | 15 s | 8 | 30 | 15 (50%) | 4 | 3 s | 12.6 s | 0.00234 | 0.0107 | 0.281 |
| spike | wal-batch | 100 | 1 | poll | 60 s | 2 | 30 | 25 (83%) | 0 | 6 s | 23.6 s | 0.00228 | 0.0107 | 0.0996 |
| spike | wal-batch | 1,000 | 1 | push | – | 120 | 265 | 0 (0%) | 0 | 8.14 ms | 153 ms | 0.0329 | 0.153 | – |
| spike | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 265 | 0 (0%) | 0 | 16.6 ms | 62.7 ms | 0.042 | 0.164 | 4.34 |
| spike | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 265 | 153 (58%) | 16 | 3.03 s | 14 s | 0.0289 | 0.136 | 0.314 |
| spike | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 265 | 234 (88%) | 0 | 7.04 s | 29 s | 0.0282 | 0.147 | 0.105 |
| storm | memory | 100 | 1 | push | – | 600 | 183 | 0 (0%) | 0 | 26.5 µs | 63.5 µs | 0.000788 | 0.00338 | 0.781 |
| storm | memory | 100 | 1 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 225 µs | 444 µs | 0.000916 | 0.00213 | 2.06 |
| storm | memory | 100 | 1 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8 s | 13 s | 0.000726 | 0.00164 | 0.16 |
| storm | memory | 100 | 1 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.3 s | 0.000714 | 0.00164 | 0.0392 |
| storm | memory | 100 | 10 | push | – | 600 | 183 | 0 (0%) | 0 | 114 µs | 188 µs | 0.00198 | 0.00684 | 12.7 |
| storm | memory | 100 | 10 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 1.83 ms | 4.18 ms | 0.0025 | 0.0192 | 17.9 |
| storm | memory | 100 | 10 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8 s | 13 s | 0.000851 | 0.00496 | 1.41 |
| storm | memory | 100 | 10 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.3 s | 0.000747 | 0.00461 | 0.365 |
| storm | memory | 100 | 100 | push | – | 600 | 183 | 0 (0%) | 0 | 1.02 ms | 3.49 ms | 0.0139 | 0.0529 | 132 |
| storm | memory | 100 | 100 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 18 ms | 41.2 ms | 0.0181 | 0.0419 | 174 |
| storm | memory | 100 | 100 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8.04 s | 13 s | 0.0021 | 0.0431 | 13.9 |
| storm | memory | 100 | 100 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.3 s | 0.00107 | 0.0446 | 3.63 |
| storm | memory | 1,000 | 1 | push | – | 180 | 774 | 0 (0%) | 0 | 23.2 µs | 39.5 µs | 0.00802 | 0.0263 | 1.31 |
| storm | memory | 1,000 | 1 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 4.34 ms | 4.34 ms | 0.00936 | 0.0803 | 2.64 |
| storm | memory | 1,000 | 1 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8 s | 13 s | 0.00688 | 0.0132 | 0.166 |
| storm | memory | 1,000 | 1 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.5 s | 50.2 s | 0.00676 | 0.0132 | 0.0427 |
| storm | memory | 1,000 | 10 | push | – | 180 | 774 | 0 (0%) | 0 | 101 µs | 190 µs | 0.0214 | 0.0694 | 14.7 |
| storm | memory | 1,000 | 10 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 41.5 ms | 41.5 ms | 0.025 | 0.0627 | 18.3 |
| storm | memory | 1,000 | 10 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8.04 s | 13 s | 0.00837 | 0.051 | 1.65 |
| storm | memory | 1,000 | 10 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.5 s | 50.2 s | 0.00718 | 0.0536 | 0.466 |
| storm | memory | 1,000 | 100 | push | – | 180 | 774 | 0 (0%) | 0 | 848 µs | 1.3 ms | 0.147 | 0.562 | 141 |
| storm | memory | 1,000 | 100 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 455 ms | 455 ms | 0.183 | 0.497 | 176 |
| storm | memory | 1,000 | 100 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8.45 s | 13.3 s | 0.0227 | 0.457 | 16 |
| storm | memory | 1,000 | 100 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.7 s | 50.4 s | 0.0114 | 0.413 | 4.7 |
| storm | memory | 10,000 | 1 | push | – | 60 | 5871 | 0 (0%) | 0 | 24.6 µs | 47.6 µs | 0.0955 | 0.19 | 2.5 |
| storm | memory | 10,000 | 1 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 44.9 ms | 62.8 ms | 0.0947 | 0.17 | 2.5 |
| storm | memory | 10,000 | 1 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 8.04 s | 8.04 s | 0.0719 | 0.154 | 0.217 |
| storm | memory | 10,000 | 1 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.0711 | 0.188 | 0.129 |
| storm | memory | 10,000 | 10 | push | – | 60 | 5871 | 0 (0%) | 0 | 99 µs | 188 µs | 0.246 | 0.729 | 17.5 |
| storm | memory | 10,000 | 10 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 425 ms | 425 ms | 0.303 | 0.653 | 23.2 |
| storm | memory | 10,000 | 10 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 8.42 s | 8.42 s | 0.0944 | 0.615 | 2.39 |
| storm | memory | 10,000 | 10 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.0796 | 0.659 | 0.911 |
| storm | memory | 10,000 | 100 | push | – | 60 | 5871 | 0 (0%) | 0 | 816 µs | 1.28 ms | 1.6 | 6.1 | 152 |
| storm | memory | 10,000 | 100 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 4.68 s | 4.68 s | 2.5 | 4.98 | 242 |
| storm | memory | 10,000 | 100 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 12.9 s | 12.9 s | 0.321 | 5 | 24.4 |
| storm | memory | 10,000 | 100 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.157 | 4.87 | 7.97 |
| storm | wal | 100 | 1 | push | – | 120 | 69 | 0 (0%) | 0 | 930 µs | 1.08 ms | 0.0242 | 0.0581 | – |
| storm | wal | 100 | 1 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 600 µs | 600 µs | 0.0235 | 0.0456 | 2.7 |
| storm | wal | 100 | 1 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | 12.2 s | 0.0232 | 0.0456 | 0.224 |
| storm | wal | 100 | 1 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.0232 | 0.0456 | 0.0458 |
| storm | wal | 100 | 10 | push | – | 120 | 69 | 0 (0%) | 0 | 1.14 ms | 1.45 ms | 0.0258 | 0.0722 | – |
| storm | wal | 100 | 10 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 4.16 ms | 4.16 ms | 0.025 | 0.0489 | 17.9 |
| storm | wal | 100 | 10 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | 12.2 s | 0.0234 | 0.0487 | 1.77 |
| storm | wal | 100 | 10 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.0232 | 0.0487 | 0.433 |
| storm | wal | 100 | 100 | push | – | 120 | 69 | 0 (0%) | 0 | 2.15 ms | 2.58 ms | 0.0406 | 0.139 | – |
| storm | wal | 100 | 100 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 40.4 ms | 40.4 ms | 0.0406 | 0.0824 | 174 |
| storm | wal | 100 | 100 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8.04 s | 12.2 s | 0.0249 | 0.0812 | 17.2 |
| storm | wal | 100 | 100 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.0237 | 0.0853 | 4.74 |
| storm | wal-batch | 100 | 1 | push | – | 120 | 69 | 0 (0%) | 0 | 2.1 ms | 2.1 ms | 0.00115 | 0.00328 | – |
| storm | wal-batch | 100 | 1 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 417 µs | 417 µs | 0.00101 | 0.00181 | 1.78 |
| storm | wal-batch | 100 | 1 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | 12.2 s | 0.000847 | 0.00182 | 0.183 |
| storm | wal-batch | 100 | 1 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.000833 | 0.0018 | 0.0441 |
| storm | wal-batch | 1,000 | 1 | push | – | 120 | 685 | 0 (0%) | 0 | 18.8 ms | 18.8 ms | 0.00878 | 0.0226 | – |
| storm | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 685 | 0 (0%) | 0 | 4.06 ms | 4.06 ms | 0.00831 | 0.0218 | 1.73 |
| storm | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 685 | 106 (15%) | 12 | 8 s | 12 s | 0.00675 | 0.0201 | 0.175 |
| storm | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 685 | 671 (98%) | 0 | 4.5 s | 22.5 s | 0.00662 | 0.0201 | 0.0451 |
| mixed | memory | 1,000 | 10 | push | – | 180 | 340 | 0 (0%) | 0 | 30.5 µs | 58.8 µs | 0.00937 | 0.0312 | 2.1 |
| mixed | memory | 1,000 | 10 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 2.26 ms | 13.7 ms | 0.00961 | 0.0256 | 2.33 |
| mixed | memory | 1,000 | 10 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5 s | 14 s | 0.00744 | 0.0225 | 0.167 |
| mixed | memory | 1,000 | 10 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | 54.3 s | 0.00733 | 0.0223 | 0.0542 |
| mixed | memory | 1,000 | 100 | push | – | 180 | 340 | 0 (0%) | 0 | 46.4 µs | 86.6 µs | 0.0121 | 0.0932 | 4.8 |
| mixed | memory | 1,000 | 100 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 4.48 ms | 7.12 ms | 0.0118 | 0.0183 | 4.54 |
| mixed | memory | 1,000 | 100 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5 s | 14 s | 0.00757 | 0.0178 | 0.331 |
| mixed | memory | 1,000 | 100 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | 54.3 s | 0.00734 | 0.0178 | 0.1 |
| mixed | memory | 1,000 | 1000 | push | – | 180 | 340 | 0 (0%) | 0 | 150 µs | 237 µs | 0.0382 | 0.733 | 30.9 |
| mixed | memory | 1,000 | 1000 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 32.7 ms | 59.8 ms | 0.0414 | 0.0775 | 33.9 |
| mixed | memory | 1,000 | 1000 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5.03 s | 14 s | 0.00996 | 0.0846 | 2.51 |
| mixed | memory | 1,000 | 1000 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | 54.4 s | 0.00822 | 0.0697 | 0.762 |
| mixed | memory | 10,000 | 10 | push | – | 60 | 1192 | 0 (0%) | 0 | 31.3 µs | 91.5 µs | 0.107 | 0.266 | 2.5 |
| mixed | memory | 10,000 | 10 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 27.6 ms | 116 ms | 0.114 | 0.211 | 3.19 |
| mixed | memory | 10,000 | 10 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.03 s | 14 s | 0.0852 | 0.227 | 0.299 |
| mixed | memory | 10,000 | 10 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.0841 | 0.246 | 0.19 |
| mixed | memory | 10,000 | 100 | push | – | 60 | 1192 | 0 (0%) | 0 | 50.4 µs | 110 µs | 0.139 | 1 | 5.67 |
| mixed | memory | 10,000 | 100 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 52.4 ms | 172 ms | 0.138 | 0.253 | 5.84 |
| mixed | memory | 10,000 | 100 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.05 s | 14.1 s | 0.0854 | 0.262 | 0.559 |
| mixed | memory | 10,000 | 100 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.0816 | 0.199 | 0.174 |
| mixed | memory | 10,000 | 1000 | push | – | 60 | 1192 | 0 (0%) | 0 | 164 µs | 277 µs | 0.495 | 7.9 | 41.3 |
| mixed | memory | 10,000 | 1000 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 407 ms | 552 ms | 0.508 | 1.04 | 42.2 |
| mixed | memory | 10,000 | 1000 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.39 s | 14.4 s | 0.121 | 0.979 | 3.48 |
| mixed | memory | 10,000 | 1000 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.102 | 1.03 | 1.56 |

Columns are described in `bench/run.py`; every row is in results.csv, per-second data for spike and storm in timeline.csv.
