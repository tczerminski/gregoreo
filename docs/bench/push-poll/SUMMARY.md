# gregoreo benchmark: checks in the write path (push) vs polling (poll)

- commit `43cfd79`, SYNC_METHOD `fdatasync`, Python 3.14.4 (CPython)
- AMD EPYC 9V74 80-Core Processor, 4 CPUs, Linux 7.0.0-1024-azure
- preset `full`, seed 42, started 2026-12-20T13:22:54.610064+00:00, ran 4134.3 s

Data time is virtual: the workload advances a simulated clock and nothing sleeps. Latency is data-time delay plus measured processing wall time; utilization is processing wall time per second of data time (above 1.0 the system cannot keep up in real time). Both models run the same `Check` (no debounce) over the same seeded data; `tests/test_bench.py` checks that polling at the scrape interval makes exactly push's decisions.

**Poll here is a model of when a poller looks, not of what it costs.** It runs in the same process and queries the store with a function call: no rule engine process, no HTTP, no query parsing or serialization, no TSDB work. Use it for latency and misses; the cost of real polling (VictoriaMetrics + vmalert as their own processes) is measured by `python -m bench stack`, see STACK.md there.

## Charts

### Push fires 73.6 µs after the anomalous sample is written; polling every 60 s fires 20 s after it at the median

![Push fires 73.6 µs after the anomalous sample is written; polling every 60 s fires 20 s after it at the median](charts/latency.svg)

### With 1,000 varied checks a series matches 13 of them, so push pays 137 µs per sample for 1,000 checks

![With 1,000 varied checks a series matches 13 of them, so push pays 137 µs per sample for 1,000 checks](charts/mixed.svg)

### A spike is expensive because of new series, not checks: creating 9,000 series takes 0.21 busy s without any checks, 1.3 s with push's K=10

![A spike is expensive because of new series, not checks: creating 9,000 series takes 0.21 busy s without any checks, 1.3 s with push's K=10](charts/timeline-spike.svg)

### A storm of 500 alerts at once barely registers: push's second goes from 0.083 to 0.22 busy s

![A storm of 500 alerts at once barely registers: push's second goes from 0.083 to 0.22 busy s](charts/timeline-storm.svg)

### Polling every 60 s never fires for 91% of the anomalies shorter than 60 s: 82% fall between ticks, 9% merge into an alert still on from an earlier one. Push missed 0 of 120.

![Polling every 60 s never fires for 91% of the anomalies shorter than 60 s: 82% fall between ticks, 9% merge into an alert still on from an earlier one. Push missed 0 of 120.](charts/missed.svg)

### A WAL append is 91% waiting for the disk: 704 µs of 777 µs per sample is the sync (fdatasync); in memory the whole append takes 23.1 µs

![A WAL append is 91% waiting for the disk: 704 µs of 777 µs per sample is the sync (fdatasync); in memory the whole append takes 23.1 µs](charts/wal.svg)

### Syncing once per scrape cuts a WAL append from 777 µs to 40 µs per sample at N=100 and 30.2 µs at N=10,000; push then fires 276 ms after the sample, once its scrape is on disk

![Syncing once per scrape cuts a WAL append from 777 µs to 40 µs per sample at N=100 and 30.2 µs at N=10,000; push then fires 276 ms after the sample, once its scrape is on disk](charts/group-commit.svg)

## Caveats: read before quoting a number

- **Virtual clock not validated in this run.** Run `uv run python -m bench validate <this dir>` and re-render: it measures how far real-time latency is from the virtual one.
- **Missed = unseen + merged.** An anomaly is missed when it never produced a FIRING. *Unseen*: no tick fell inside it. *Merged*: a tick saw it, but the alert was still firing from an earlier anomaly of the same series, because no tick saw the series recover in between (1163 across poll runs). An operator would see an alert during a merged anomaly, but one raised for something else.
- **Push latency excludes the rest of the scrape.** As specified, push processing is the wall time of the one append that fired. Appends of the same scrape that ran before it are in `queue_p50_ms` / `queue_p99_ms` in results.csv.
- **Poll's query.** `TimeSeriesStore.latest` answers from an inverted label index (the intersection of each matcher pair's series); over all poll runs it is 14% of evaluation time. Each check queries on its own, as a rule in a rule group does, and there is no query cache across checks.
- **The spike measures series creation.** `SeriesRegistry.record` picks a new series id with `max()` over all ids, which is O(N) per new series, so the spike's first second costs up to 1.3 busy s (memory, N=1,000) for push and poll alike. That is a store cost, not a check cost; it was not changed here.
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
| steady memory N=1,000 K=10 poll every 1 s | 3 | 15.8 | 2% | 33.2 | 10% | 0.049 | 8% |
| steady memory N=1,000 K=10 poll every 15 s | 3 | 15.8 | 2% | 2.44 | 7% | 0.0182 | 3% |
| steady memory N=1,000 K=10 poll every 60 s | 3 | 15.8 | 2% | 0.73 | 12% | 0.0165 | 2% |
| steady memory N=1,000 K=10 push | 3 | 82.9 | 3% | 67.2 | 3% | 0.0829 | 3% |

Push evaluation cost at K=10 is 67.2 µs per sample with a run-to-run range of 1.8 µs: the effect is larger than the noise (threshold: 3x the range).

## All configurations

| scenario | mode | N | K | model | interval | ticks | anomalies | missed | of which merged | latency p50 | latency p99 | utilization | peak 1 s | eval µs/sample |
|---|---|--:|--:|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| steady | memory | 100 | 1 | push | – | 600 | 120 | 0 (0%) | 0 | 73.6 µs | 133 µs | 0.00231 | 0.00438 | 6.01 |
| steady | memory | 100 | 1 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 396 µs | 574 µs | 0.00209 | 0.00365 | 3.8 |
| steady | memory | 100 | 1 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4 s | 14 s | 0.00174 | 0.00301 | 0.272 |
| steady | memory | 100 | 1 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.00172 | 0.00301 | 0.0733 |
| steady | memory | 100 | 10 | push | – | 600 | 120 | 0 (0%) | 0 | 392 µs | 512 µs | 0.00826 | 0.0152 | 65.5 |
| steady | memory | 100 | 10 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 3.47 ms | 3.99 ms | 0.00511 | 0.00787 | 34.1 |
| steady | memory | 100 | 10 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4 s | 14 s | 0.00198 | 0.0242 | 2.69 |
| steady | memory | 100 | 10 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.00177 | 0.0077 | 0.628 |
| steady | memory | 100 | 100 | push | – | 600 | 120 | 0 (0%) | 0 | 4.25 ms | 6.52 ms | 0.0709 | 0.113 | 692 |
| steady | memory | 100 | 100 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 33.1 ms | 35.9 ms | 0.0343 | 0.0607 | 326 |
| steady | memory | 100 | 100 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4.04 s | 14 s | 0.004 | 0.0607 | 22.9 |
| steady | memory | 100 | 100 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.00234 | 0.065 | 6.26 |
| steady | memory | 1,000 | 1 | push | – | 180 | 330 | 0 (0%) | 0 | 81.6 µs | 214 µs | 0.0241 | 0.0383 | 8.09 |
| steady | memory | 1,000 | 1 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 3.71 ms | 27.1 ms | 0.0213 | 0.0922 | 5.32 |
| steady | memory | 1,000 | 1 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4 s | 14 s | 0.0162 | 0.0252 | 0.254 |
| steady | memory | 1,000 | 1 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17 s | 54.3 s | 0.016 | 0.0251 | 0.0734 |
| steady | memory | 1,000 | 10 | push | – | 180 | 330 | 0 (0%) | 0 | 412 µs | 470 µs | 0.084 | 0.131 | 68 |
| steady | memory | 1,000 | 10 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 33.1 ms | 88.6 ms | 0.0513 | 0.111 | 35.3 |
| steady | memory | 1,000 | 10 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4.04 s | 14 s | 0.0185 | 0.0833 | 2.53 |
| steady | memory | 1,000 | 10 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17 s | 54.4 s | 0.0167 | 0.0754 | 0.697 |
| steady | memory | 1,000 | 100 | push | – | 180 | 330 | 0 (0%) | 0 | 4.32 ms | 50 ms | 0.712 | 1.18 | 696 |
| steady | memory | 1,000 | 100 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 319 ms | 383 ms | 0.34 | 0.601 | 324 |
| steady | memory | 1,000 | 100 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4.4 s | 14.4 s | 0.0418 | 0.615 | 25.8 |
| steady | memory | 1,000 | 100 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17.4 s | 54.7 s | 0.0232 | 0.617 | 7.23 |
| steady | memory | 10,000 | 1 | push | – | 60 | 1186 | 0 (0%) | 0 | 70.5 µs | 119 µs | 0.24 | 0.313 | 7.75 |
| steady | memory | 10,000 | 1 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 36.2 ms | 67.6 ms | 0.202 | 0.264 | 3.94 |
| steady | memory | 10,000 | 1 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.04 s | 14 s | 0.166 | 0.272 | 0.316 |
| steady | memory | 10,000 | 1 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.164 | 0.258 | 0.102 |
| steady | memory | 10,000 | 10 | push | – | 60 | 1186 | 0 (0%) | 0 | 368 µs | 519 µs | 0.838 | 1.3 | 67.5 |
| steady | memory | 10,000 | 10 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 351 ms | 508 ms | 0.529 | 0.857 | 36.6 |
| steady | memory | 10,000 | 10 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.35 s | 14.4 s | 0.192 | 0.84 | 2.96 |
| steady | memory | 10,000 | 10 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.173 | 0.844 | 1.07 |
| steady | memory | 10,000 | 100 | push | – | 60 | 1186 | 0 (0%) | 0 | 4.3 ms | 4.88 ms | 7.31 | 12.5 | 715 |
| steady | memory | 10,000 | 100 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 3.42 s | 4.12 s | 3.67 | 6.56 | 351 |
| steady | memory | 10,000 | 100 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 7.4 s | 17.5 s | 0.44 | 6.63 | 28.1 |
| steady | memory | 10,000 | 100 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.265 | 6.53 | 10.6 |
| steady | wal | 100 | 1 | push | – | 120 | 29 | 0 (0%) | 0 | 1.05 ms | 83 ms | 0.0777 | 0.359 | – |
| steady | wal | 100 | 1 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 438 µs | 504 µs | 0.0474 | 0.358 | 4.16 |
| steady | wal | 100 | 1 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.047 | 0.357 | 0.269 |
| steady | wal | 100 | 1 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.047 | 0.357 | 0.0791 |
| steady | wal | 100 | 10 | push | – | 120 | 29 | 0 (0%) | 0 | 1.54 ms | 30.2 ms | 0.0656 | 0.55 | – |
| steady | wal | 100 | 10 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 3.35 ms | 5.62 ms | 0.0503 | 0.36 | 33.3 |
| steady | wal | 100 | 10 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.0473 | 0.357 | 2.46 |
| steady | wal | 100 | 10 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.0471 | 0.357 | 0.739 |
| steady | wal | 100 | 100 | push | – | 120 | 29 | 0 (0%) | 0 | 6.95 ms | 59 ms | 0.137 | 0.473 | – |
| steady | wal | 100 | 100 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 32.5 ms | 38.1 ms | 0.0793 | 0.389 | 323 |
| steady | wal | 100 | 100 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4.04 s | 11 s | 0.0495 | 0.357 | 24.6 |
| steady | wal | 100 | 100 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.0478 | 0.357 | 7.39 |
| steady | wal-batch | 100 | 1 | push | – | 120 | 29 | 0 (0%) | 0 | 2.94 ms | 12.9 ms | 0.004 | 0.101 | – |
| steady | wal-batch | 100 | 1 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 388 µs | 484 µs | 0.00397 | 0.0644 | 3.72 |
| steady | wal-batch | 100 | 1 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.00363 | 0.0644 | 0.267 |
| steady | wal-batch | 100 | 1 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.00361 | 0.064 | 0.0787 |
| steady | wal-batch | 100 | 10 | push | – | 120 | 29 | 0 (0%) | 0 | 9.62 ms | 54.5 ms | 0.0102 | 0.0605 | – |
| steady | wal-batch | 100 | 10 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 3.31 ms | 4.16 ms | 0.00691 | 0.0673 | 33 |
| steady | wal-batch | 100 | 10 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.00385 | 0.0674 | 2.48 |
| steady | wal-batch | 100 | 10 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.00368 | 0.064 | 0.745 |
| steady | wal-batch | 100 | 100 | push | – | 120 | 29 | 0 (0%) | 0 | 71.3 ms | 234 ms | 0.0832 | 0.434 | – |
| steady | wal-batch | 100 | 100 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 32.7 ms | 34.7 ms | 0.0358 | 0.0953 | 322 |
| steady | wal-batch | 100 | 100 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4.03 s | 11 s | 0.00597 | 0.0955 | 23.7 |
| steady | wal-batch | 100 | 100 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.00439 | 0.064 | 7.83 |
| steady | wal-batch | 1,000 | 1 | push | – | 120 | 193 | 0 (0%) | 0 | 21 ms | 38.6 ms | 0.0229 | 0.0738 | – |
| steady | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 3.38 ms | 4.16 ms | 0.0337 | 0.236 | 3.42 |
| steady | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3 s | 14 s | 0.0306 | 0.233 | 0.241 |
| steady | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8 s | 27.8 s | 0.0304 | 0.233 | 0.0728 |
| steady | wal-batch | 1,000 | 10 | push | – | 120 | 193 | 0 (0%) | 0 | 84.7 ms | 111 ms | 0.0848 | 0.171 | – |
| steady | wal-batch | 1,000 | 10 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 30.9 ms | 63.8 ms | 0.0623 | 0.263 | 32 |
| steady | wal-batch | 1,000 | 10 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3.03 s | 14 s | 0.0327 | 0.233 | 2.39 |
| steady | wal-batch | 1,000 | 10 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8.03 s | 27.9 s | 0.0311 | 0.233 | 0.756 |
| steady | wal-batch | 1,000 | 100 | push | – | 120 | 193 | 0 (0%) | 0 | 732 ms | 1.14 s | 0.731 | 1.14 | – |
| steady | wal-batch | 1,000 | 100 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 315 ms | 347 ms | 0.349 | 0.602 | 318 |
| steady | wal-batch | 1,000 | 100 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3.38 s | 14.4 s | 0.0559 | 0.598 | 25.6 |
| steady | wal-batch | 1,000 | 100 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8.32 s | 28.1 s | 0.0379 | 0.606 | 7.56 |
| steady | wal-batch | 10,000 | 1 | push | – | 60 | 1186 | 0 (0%) | 0 | 276 ms | 511 ms | 0.302 | 0.511 | – |
| steady | wal-batch | 10,000 | 1 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 37.3 ms | 138 ms | 0.287 | 0.625 | 4 |
| steady | wal-batch | 10,000 | 1 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.04 s | 14 s | 0.25 | 0.587 | 0.289 |
| steady | wal-batch | 10,000 | 1 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.248 | 0.587 | 0.104 |
| steady | wal-batch | 10,000 | 10 | push | – | 60 | 1186 | 0 (0%) | 0 | 956 ms | 1.45 s | 0.976 | 1.66 | – |
| steady | wal-batch | 10,000 | 10 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 354 ms | 443 ms | 0.591 | 0.934 | 36 |
| steady | wal-batch | 10,000 | 10 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.35 s | 14.4 s | 0.263 | 0.998 | 3.12 |
| steady | wal-batch | 10,000 | 10 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.243 | 0.974 | 1.15 |
| steady | wal-batch | 10,000 | 100 | push | – | 60 | 1186 | 0 (0%) | 0 | 8.2 s | 9.35 s | 8.08 | 12.4 | – |
| steady | wal-batch | 10,000 | 100 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 3.44 s | 4.09 s | 3.73 | 6.79 | 355 |
| steady | wal-batch | 10,000 | 100 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 7.5 s | 17.9 s | 0.472 | 6.88 | 29.4 |
| steady | wal-batch | 10,000 | 100 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.287 | 6.78 | 10.8 |
| spike | memory | 100 | 1 | push | – | 600 | 117 | 0 (0%) | 0 | 78 µs | 134 µs | 0.00332 | 0.0303 | 6.01 |
| spike | memory | 100 | 1 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 3.22 ms | 23.5 ms | 0.00482 | 0.0435 | 16.4 |
| spike | memory | 100 | 1 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5 s | 14 s | 0.00259 | 0.0215 | 1.03 |
| spike | memory | 100 | 1 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14 s | 58 s | 0.00248 | 0.0188 | 0.264 |
| spike | memory | 100 | 10 | push | – | 600 | 117 | 0 (0%) | 0 | 394 µs | 438 µs | 0.0117 | 0.124 | 64.2 |
| spike | memory | 100 | 10 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 31.4 ms | 33.1 ms | 0.0255 | 0.14 | 159 |
| spike | memory | 100 | 10 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5.03 s | 14 s | 0.0042 | 0.12 | 12.1 |
| spike | memory | 100 | 10 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14 s | 58 s | 0.00282 | 0.0578 | 2.61 |
| spike | memory | 100 | 100 | push | – | 600 | 117 | 0 (0%) | 0 | 4.28 ms | 21.9 ms | 0.103 | 1.14 | 695 |
| spike | memory | 100 | 100 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 308 ms | 331 ms | 0.221 | 0.593 | 1.51e+03 |
| spike | memory | 100 | 100 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5.31 s | 14.3 s | 0.0175 | 0.644 | 104 |
| spike | memory | 100 | 100 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14.3 s | 58.3 s | 0.00635 | 0.634 | 26.9 |
| spike | memory | 1,000 | 1 | push | – | 180 | 350 | 0 (0%) | 0 | 85.5 µs | 149 µs | 0.0606 | 0.319 | 8 |
| spike | memory | 1,000 | 1 | poll | 1 s | 180 | 350 | 0 (0%) | 0 | 5.56 ms | 104 ms | 0.0663 | 0.273 | 10.3 |
| spike | memory | 1,000 | 1 | poll | 15 s | 12 | 350 | 174 (50%) | 17 | 5 s | 14 s | 0.0425 | 0.268 | 0.763 |
| spike | memory | 1,000 | 1 | poll | 60 s | 3 | 350 | 286 (82%) | 5 | 13.6 s | 54.4 s | 0.0412 | 0.268 | 0.235 |
| spike | memory | 1,000 | 10 | push | – | 180 | 350 | 0 (0%) | 0 | 410 µs | 470 µs | 0.21 | 1.3 | 67.8 |
| spike | memory | 1,000 | 10 | poll | 1 s | 180 | 350 | 0 (0%) | 0 | 34.6 ms | 431 ms | 0.294 | 0.849 | 101 |
| spike | memory | 1,000 | 10 | poll | 15 s | 12 | 350 | 174 (50%) | 17 | 5.03 s | 14.3 s | 0.0593 | 0.844 | 7.5 |
| spike | memory | 1,000 | 10 | poll | 60 s | 3 | 350 | 286 (82%) | 5 | 14.1 s | 55 s | 0.0464 | 0.851 | 2.32 |
| spike | wal | 100 | 1 | push | – | 120 | 30 | 0 (0%) | 0 | 1.02 ms | 1.46 ms | 0.119 | 0.678 | – |
| spike | wal | 100 | 1 | poll | 1 s | 120 | 30 | 0 (0%) | 0 | 3.63 ms | 5.04 ms | 0.103 | 0.647 | 8.19 |
| spike | wal | 100 | 1 | poll | 15 s | 8 | 30 | 15 (50%) | 4 | 3 s | 12.6 s | 0.101 | 0.643 | 0.523 |
| spike | wal | 100 | 1 | poll | 60 s | 2 | 30 | 25 (83%) | 0 | 6.01 s | 23.6 s | 0.101 | 0.643 | 0.162 |
| spike | wal-batch | 100 | 1 | push | – | 120 | 30 | 0 (0%) | 0 | 3.13 ms | 80.5 ms | 0.00868 | 0.0963 | – |
| spike | wal-batch | 100 | 1 | poll | 1 s | 120 | 30 | 0 (0%) | 0 | 3.01 ms | 3.36 ms | 0.00784 | 0.1 | 6.88 |
| spike | wal-batch | 100 | 1 | poll | 15 s | 8 | 30 | 15 (50%) | 4 | 3 s | 12.6 s | 0.00578 | 0.0972 | 0.525 |
| spike | wal-batch | 100 | 1 | poll | 60 s | 2 | 30 | 25 (83%) | 0 | 6.01 s | 23.6 s | 0.00566 | 0.0972 | 0.17 |
| spike | wal-batch | 1,000 | 1 | push | – | 120 | 265 | 0 (0%) | 0 | 93.2 ms | 599 ms | 0.116 | 0.599 | – |
| spike | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 265 | 0 (0%) | 0 | 34.1 ms | 84.9 ms | 0.091 | 0.66 | 8.1 |
| spike | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 265 | 153 (58%) | 16 | 3.05 s | 14.1 s | 0.0665 | 0.601 | 0.547 |
| spike | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 265 | 234 (88%) | 0 | 7.06 s | 29.1 s | 0.0652 | 0.601 | 0.167 |
| storm | memory | 100 | 1 | push | – | 600 | 183 | 0 (0%) | 0 | 68.9 µs | 116 µs | 0.00225 | 0.00563 | 5.59 |
| storm | memory | 100 | 1 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 391 µs | 702 µs | 0.00207 | 0.00454 | 3.78 |
| storm | memory | 100 | 1 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8 s | 13 s | 0.00172 | 0.00353 | 0.271 |
| storm | memory | 100 | 1 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.3 s | 0.00169 | 0.00353 | 0.0656 |
| storm | memory | 100 | 10 | push | – | 600 | 183 | 0 (0%) | 0 | 397 µs | 437 µs | 0.00832 | 0.0221 | 66.4 |
| storm | memory | 100 | 10 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 3.5 ms | 6.56 ms | 0.00511 | 0.0109 | 34.3 |
| storm | memory | 100 | 10 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8.01 s | 13 s | 0.00194 | 0.0083 | 2.5 |
| storm | memory | 100 | 10 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.3 s | 0.00175 | 0.00792 | 0.635 |
| storm | memory | 100 | 100 | push | – | 600 | 183 | 0 (0%) | 0 | 4.21 ms | 7.7 ms | 0.071 | 0.261 | 693 |
| storm | memory | 100 | 100 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 33.3 ms | 64 ms | 0.0343 | 0.0711 | 326 |
| storm | memory | 100 | 100 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8.07 s | 13 s | 0.00408 | 0.0725 | 23.9 |
| storm | memory | 100 | 100 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.3 s | 0.00231 | 0.0651 | 6.23 |
| storm | memory | 1,000 | 1 | push | – | 180 | 774 | 0 (0%) | 0 | 57.5 µs | 136 µs | 0.0243 | 0.044 | 8.49 |
| storm | memory | 1,000 | 1 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 6.61 ms | 6.61 ms | 0.0196 | 0.0379 | 3.81 |
| storm | memory | 1,000 | 1 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8.01 s | 13 s | 0.016 | 0.0246 | 0.271 |
| storm | memory | 1,000 | 1 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.5 s | 50.2 s | 0.0158 | 0.0245 | 0.0684 |
| storm | memory | 1,000 | 10 | push | – | 180 | 774 | 0 (0%) | 0 | 336 µs | 468 µs | 0.0853 | 0.217 | 69.5 |
| storm | memory | 1,000 | 10 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 63.6 ms | 63.6 ms | 0.0487 | 0.0875 | 32.9 |
| storm | memory | 1,000 | 10 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8.06 s | 13.1 s | 0.0186 | 0.0792 | 2.8 |
| storm | memory | 1,000 | 10 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.5 s | 50.2 s | 0.0165 | 0.0827 | 0.722 |
| storm | memory | 1,000 | 100 | push | – | 180 | 774 | 0 (0%) | 0 | 4.08 ms | 30.2 ms | 0.726 | 2.62 | 710 |
| storm | memory | 1,000 | 100 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 792 ms | 792 ms | 0.337 | 0.808 | 321 |
| storm | memory | 1,000 | 100 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8.63 s | 13.6 s | 0.0434 | 0.772 | 27.6 |
| storm | memory | 1,000 | 100 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.9 s | 50.5 s | 0.0229 | 0.597 | 7.09 |
| storm | memory | 10,000 | 1 | push | – | 60 | 5871 | 0 (0%) | 0 | 56.9 µs | 93.4 µs | 0.248 | 0.496 | 8.54 |
| storm | memory | 10,000 | 1 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 64.7 ms | 75.3 ms | 0.201 | 0.294 | 3.83 |
| storm | memory | 10,000 | 1 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 8.07 s | 8.07 s | 0.166 | 0.287 | 0.326 |
| storm | memory | 10,000 | 1 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.164 | 0.317 | 0.155 |
| storm | memory | 10,000 | 10 | push | – | 60 | 5871 | 0 (0%) | 0 | 336 µs | 444 µs | 0.901 | 2.24 | 73.9 |
| storm | memory | 10,000 | 10 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 728 ms | 728 ms | 0.534 | 0.901 | 37.2 |
| storm | memory | 10,000 | 10 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 8.64 s | 8.64 s | 0.194 | 0.855 | 3.34 |
| storm | memory | 10,000 | 10 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.172 | 0.871 | 1.08 |
| storm | memory | 10,000 | 100 | push | – | 60 | 5871 | 0 (0%) | 0 | 4.19 ms | 4.92 ms | 8.2 | 27.8 | 804 |
| storm | memory | 10,000 | 100 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 7.32 s | 7.32 s | 3.91 | 7.48 | 375 |
| storm | memory | 10,000 | 100 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 15.1 s | 15.1 s | 0.512 | 7.24 | 34.7 |
| storm | memory | 10,000 | 100 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.272 | 6.66 | 10.8 |
| storm | wal | 100 | 1 | push | – | 120 | 69 | 0 (0%) | 0 | 901 µs | 15.5 ms | 0.048 | 0.334 | – |
| storm | wal | 100 | 1 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 824 µs | 824 µs | 0.085 | 0.817 | 4.62 |
| storm | wal | 100 | 1 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | 12.2 s | 0.0845 | 0.817 | 0.335 |
| storm | wal | 100 | 1 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.0845 | 0.817 | 0.073 |
| storm | wal | 100 | 10 | push | – | 120 | 69 | 0 (0%) | 0 | 1.5 ms | 17.3 ms | 0.0631 | 0.254 | – |
| storm | wal | 100 | 10 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 6.39 ms | 6.39 ms | 0.0878 | 0.82 | 33.5 |
| storm | wal | 100 | 10 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8.01 s | 12.2 s | 0.0848 | 0.817 | 2.96 |
| storm | wal | 100 | 10 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.0846 | 0.817 | 0.715 |
| storm | wal | 100 | 100 | push | – | 120 | 69 | 0 (0%) | 0 | 6.73 ms | 53.4 ms | 0.153 | 0.544 | – |
| storm | wal | 100 | 100 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 61.4 ms | 61.4 ms | 0.116 | 0.847 | 318 |
| storm | wal | 100 | 100 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8.06 s | 12.3 s | 0.0873 | 0.817 | 28.4 |
| storm | wal | 100 | 100 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.0852 | 0.817 | 7.48 |
| storm | wal-batch | 100 | 1 | push | – | 120 | 69 | 0 (0%) | 0 | 4.79 ms | 4.79 ms | 0.00274 | 0.0153 | – |
| storm | wal-batch | 100 | 1 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 646 µs | 646 µs | 0.00185 | 0.00646 | 3.27 |
| storm | wal-batch | 100 | 1 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | 12.2 s | 0.00155 | 0.00642 | 0.307 |
| storm | wal-batch | 100 | 1 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.00153 | 0.00642 | 0.0717 |
| storm | wal-batch | 1,000 | 1 | push | – | 120 | 685 | 0 (0%) | 0 | 77.1 ms | 141 ms | 0.0449 | 0.203 | – |
| storm | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 685 | 0 (0%) | 0 | 6.16 ms | 6.16 ms | 0.02 | 0.104 | 3.26 |
| storm | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 685 | 106 (15%) | 12 | 8.01 s | 12 s | 0.017 | 0.101 | 0.288 |
| storm | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 685 | 671 (98%) | 0 | 4.5 s | 22.5 s | 0.0168 | 0.101 | 0.0719 |
| mixed | memory | 1,000 | 10 | push | – | 180 | 340 | 0 (0%) | 0 | 77 µs | 127 µs | 0.0255 | 0.0514 | 9.16 |
| mixed | memory | 1,000 | 10 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 3.64 ms | 6.06 ms | 0.0202 | 0.0381 | 3.86 |
| mixed | memory | 1,000 | 10 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5 s | 14 s | 0.0167 | 0.0338 | 0.278 |
| mixed | memory | 1,000 | 10 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | 54.3 s | 0.0165 | 0.0337 | 0.0806 |
| mixed | memory | 1,000 | 100 | push | – | 180 | 340 | 0 (0%) | 0 | 130 µs | 293 µs | 0.0333 | 0.163 | 17 |
| mixed | memory | 1,000 | 100 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 7.49 ms | 9.74 ms | 0.024 | 0.0448 | 7.63 |
| mixed | memory | 1,000 | 100 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5.01 s | 14 s | 0.0169 | 0.0332 | 0.549 |
| mixed | memory | 1,000 | 100 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | 54.3 s | 0.0165 | 0.0331 | 0.158 |
| mixed | memory | 1,000 | 1000 | push | – | 180 | 340 | 0 (0%) | 0 | 1.4 ms | 2.68 ms | 0.141 | 1.28 | 125 |
| mixed | memory | 1,000 | 1000 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 54.6 ms | 63.4 ms | 0.072 | 0.115 | 55.2 |
| mixed | memory | 1,000 | 1000 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5.06 s | 14.1 s | 0.0209 | 0.12 | 4.04 |
| mixed | memory | 1,000 | 1000 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23.1 s | 54.4 s | 0.018 | 0.108 | 1.12 |
| mixed | memory | 10,000 | 10 | push | – | 60 | 1192 | 0 (0%) | 0 | 75.2 µs | 140 µs | 0.266 | 0.481 | 9.34 |
| mixed | memory | 10,000 | 10 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 40.4 ms | 88 ms | 0.215 | 0.307 | 4.29 |
| mixed | memory | 10,000 | 10 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.04 s | 14 s | 0.175 | 0.313 | 0.339 |
| mixed | memory | 10,000 | 10 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.174 | 0.346 | 0.186 |
| mixed | memory | 10,000 | 100 | push | – | 60 | 1192 | 0 (0%) | 0 | 135 µs | 232 µs | 0.355 | 1.64 | 18.3 |
| mixed | memory | 10,000 | 100 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 82.2 ms | 172 ms | 0.257 | 0.36 | 8.51 |
| mixed | memory | 10,000 | 100 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.08 s | 14.1 s | 0.18 | 0.392 | 0.725 |
| mixed | memory | 10,000 | 100 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.175 | 0.343 | 0.228 |
| mixed | memory | 10,000 | 1000 | push | – | 60 | 1192 | 0 (0%) | 0 | 1.42 ms | 2.7 ms | 1.54 | 13.2 | 137 |
| mixed | memory | 10,000 | 1000 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 614 ms | 690 ms | 0.793 | 1.35 | 61.4 |
| mixed | memory | 10,000 | 1000 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.59 s | 14.7 s | 0.229 | 1.28 | 5.01 |
| mixed | memory | 10,000 | 1000 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.198 | 1.37 | 1.94 |

Columns are described in `bench/run.py`; every row is in results.csv, per-second data for spike and storm in timeline.csv.
