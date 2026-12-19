# gregoreo benchmark: checks in the write path (push) vs polling (poll)

- commit `cdc2a52`, SYNC_METHOD `fdatasync`, Python 3.14.4 (CPython)
- AMD EPYC 7763 64-Core Processor, 4 CPUs, Linux 7.0.0-1024-azure
- preset `full`, seed 42, started 2026-12-19T08:21:41.996855+00:00, ran 5543.5 s

Data time is virtual: the workload advances a simulated clock and nothing sleeps. Latency is data-time delay plus measured processing wall time; utilization is processing wall time per second of data time (above 1.0 the system cannot keep up in real time). Both models run the same `Check` (no debounce) over the same seeded data; `tests/test_bench.py` checks that polling at the scrape interval makes exactly push's decisions.

**Poll here is a model of when a poller looks, not of what it costs.** It runs in the same process and queries the store with a function call: no rule engine process, no HTTP, no query parsing or serialization, no TSDB work. Use it for latency and misses; the cost of real polling (VictoriaMetrics + vmalert as their own processes) is measured by `python -m bench stack`, see STACK.md there.

## Charts

### Push fires 110 µs after the anomalous sample is written; polling every 60 s fires 20 s after it at the median

![Push fires 110 µs after the anomalous sample is written; polling every 60 s fires 20 s after it at the median](charts/latency.svg)

### With 1,000 varied checks a series matches 13 of them, so push pays 189 µs per sample for 1,000 checks

![With 1,000 varied checks a series matches 13 of them, so push pays 189 µs per sample for 1,000 checks](charts/mixed.svg)

### A spike is expensive because of new series, not checks: creating 9,000 series takes 0.31 busy s without any checks, 2 s with push's K=10

![A spike is expensive because of new series, not checks: creating 9,000 series takes 0.31 busy s without any checks, 2 s with push's K=10](charts/timeline-spike.svg)

### A storm of 500 alerts at once barely registers: push's second goes from 0.13 to 0.29 busy s

![A storm of 500 alerts at once barely registers: push's second goes from 0.13 to 0.29 busy s](charts/timeline-storm.svg)

### Polling every 60 s never fires for 91% of the anomalies shorter than 60 s: 82% fall between ticks, 9% merge into an alert still on from an earlier one. Push missed 0 of 120.

![Polling every 60 s never fires for 91% of the anomalies shorter than 60 s: 82% fall between ticks, 9% merge into an alert still on from an earlier one. Push missed 0 of 120.](charts/missed.svg)

### A WAL append is 68% waiting for the disk: 215 µs of 318 µs per sample is the sync (fdatasync); in memory the whole append takes 41.5 µs

![A WAL append is 68% waiting for the disk: 215 µs of 318 µs per sample is the sync (fdatasync); in memory the whole append takes 41.5 µs](charts/wal.svg)

### Syncing once per scrape cuts a WAL append from 318 µs to 35.1 µs per sample at N=100 and 30.4 µs at N=10,000; push then fires 290 ms after the sample, once its scrape is on disk

![Syncing once per scrape cuts a WAL append from 318 µs to 35.1 µs per sample at N=100 and 30.4 µs at N=10,000; push then fires 290 ms after the sample, once its scrape is on disk](charts/group-commit.svg)

## Caveats: read before quoting a number

- **Virtual clock not validated in this run.** Run `uv run python -m bench validate <this dir>` and re-render: it measures how far real-time latency is from the virtual one.
- **Missed = unseen + merged.** An anomaly is missed when it never produced a FIRING. *Unseen*: no tick fell inside it. *Merged*: a tick saw it, but the alert was still firing from an earlier anomaly of the same series, because no tick saw the series recover in between (1163 across poll runs). An operator would see an alert during a merged anomaly, but one raised for something else.
- **Push latency excludes the rest of the scrape.** As specified, push processing is the wall time of the one append that fired. Appends of the same scrape that ran before it are in `queue_p50_ms` / `queue_p99_ms` in results.csv.
- **Poll's query.** `TimeSeriesStore.latest` answers from an inverted label index (the intersection of each matcher pair's series); over all poll runs it is 13% of evaluation time. Each check queries on its own, as a rule in a rule group does, and there is no query cache across checks.
- **The spike measures series creation.** `SeriesRegistry.record` picks a new series id with `max()` over all ids, which is O(N) per new series, so the spike's first second costs up to 1.99 busy s (memory, N=1,000) for push and poll alike. That is a store cost, not a check cost; it was not changed here.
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
| steady memory N=1,000 K=10 poll every 1 s | 3 | 23.1 | 2% | 44.4 | 1% | 0.0674 | 2% |
| steady memory N=1,000 K=10 poll every 15 s | 3 | 23.1 | 2% | 3.25 | 3% | 0.0263 | 2% |
| steady memory N=1,000 K=10 poll every 60 s | 3 | 23.1 | 2% | 0.994 | 13% | 0.0241 | 2% |
| steady memory N=1,000 K=10 push | 3 | 130 | 0% | 106 | 0% | 0.13 | 0% |

Push evaluation cost at K=10 is 106 µs per sample with a run-to-run range of 0.43 µs: the effect is larger than the noise (threshold: 3x the range).

## All configurations

| scenario | mode | N | K | model | interval | ticks | anomalies | missed | of which merged | latency p50 | latency p99 | utilization | peak 1 s | eval µs/sample |
|---|---|--:|--:|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| steady | memory | 100 | 1 | push | – | 600 | 120 | 0 (0%) | 0 | 110 µs | 153 µs | 0.00415 | 0.00698 | 17.3 |
| steady | memory | 100 | 1 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 496 µs | 591 µs | 0.0029 | 0.00425 | 4.78 |
| steady | memory | 100 | 1 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4 s | 14 s | 0.00246 | 0.00393 | 0.333 |
| steady | memory | 100 | 1 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.00243 | 0.00393 | 0.0879 |
| steady | memory | 100 | 10 | push | – | 600 | 120 | 0 (0%) | 0 | 483 µs | 599 µs | 0.0129 | 0.0232 | 105 |
| steady | memory | 100 | 10 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 4.52 ms | 5.29 ms | 0.00685 | 0.0114 | 44.3 |
| steady | memory | 100 | 10 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4 s | 14 s | 0.00274 | 0.0112 | 3.17 |
| steady | memory | 100 | 10 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.00251 | 0.0111 | 0.846 |
| steady | memory | 100 | 100 | push | – | 600 | 120 | 0 (0%) | 0 | 5.12 ms | 7.13 ms | 0.0989 | 0.164 | 965 |
| steady | memory | 100 | 100 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 44.6 ms | 53.2 ms | 0.0461 | 0.0872 | 437 |
| steady | memory | 100 | 100 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4.05 s | 14 s | 0.00552 | 0.0848 | 31 |
| steady | memory | 100 | 100 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.00326 | 0.0896 | 8.39 |
| steady | memory | 1,000 | 1 | push | – | 180 | 330 | 0 (0%) | 0 | 99 µs | 145 µs | 0.0416 | 0.0606 | 18.8 |
| steady | memory | 1,000 | 1 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 4.48 ms | 35.3 ms | 0.0287 | 0.0896 | 5.94 |
| steady | memory | 1,000 | 1 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4 s | 14 s | 0.0231 | 0.0367 | 0.321 |
| steady | memory | 1,000 | 1 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17 s | 54.3 s | 0.0229 | 0.0366 | 0.0949 |
| steady | memory | 1,000 | 10 | push | – | 180 | 330 | 0 (0%) | 0 | 467 µs | 571 µs | 0.129 | 0.205 | 107 |
| steady | memory | 1,000 | 10 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 43 ms | 94.3 ms | 0.067 | 0.117 | 44.2 |
| steady | memory | 1,000 | 10 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4.05 s | 14 s | 0.026 | 0.118 | 3.21 |
| steady | memory | 1,000 | 10 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17 s | 54.4 s | 0.0237 | 0.106 | 0.935 |
| steady | memory | 1,000 | 100 | push | – | 180 | 330 | 0 (0%) | 0 | 5.06 ms | 34.9 ms | 1.01 | 1.68 | 989 |
| steady | memory | 1,000 | 100 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 425 ms | 459 ms | 0.451 | 0.856 | 428 |
| steady | memory | 1,000 | 100 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4.5 s | 14.5 s | 0.0563 | 0.83 | 33.5 |
| steady | memory | 1,000 | 100 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17.5 s | 54.8 s | 0.0323 | 0.854 | 9.52 |
| steady | memory | 10,000 | 1 | push | – | 60 | 1186 | 0 (0%) | 0 | 97.2 µs | 135 µs | 0.418 | 0.621 | 18.8 |
| steady | memory | 10,000 | 1 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 46.1 ms | 74.9 ms | 0.278 | 0.386 | 4.88 |
| steady | memory | 10,000 | 1 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.05 s | 14 s | 0.233 | 0.392 | 0.398 |
| steady | memory | 10,000 | 1 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.23 | 0.375 | 0.138 |
| steady | memory | 10,000 | 10 | push | – | 60 | 1186 | 0 (0%) | 0 | 460 µs | 575 µs | 1.3 | 2.04 | 107 |
| steady | memory | 10,000 | 10 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 446 ms | 586 ms | 0.703 | 1.15 | 47 |
| steady | memory | 10,000 | 10 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.45 s | 14.5 s | 0.271 | 1.18 | 3.87 |
| steady | memory | 10,000 | 10 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.247 | 1.18 | 1.47 |
| steady | memory | 10,000 | 100 | push | – | 60 | 1186 | 0 (0%) | 0 | 5.13 ms | 5.94 ms | 10.4 | 18.2 | 1.02e+03 |
| steady | memory | 10,000 | 100 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 4.4 s | 5.29 s | 4.88 | 9.07 | 465 |
| steady | memory | 10,000 | 100 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 8.42 s | 18.6 s | 0.6 | 9.05 | 37 |
| steady | memory | 10,000 | 100 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.373 | 8.86 | 14.3 |
| steady | wal | 100 | 1 | push | – | 120 | 29 | 0 (0%) | 0 | 1.12 ms | 2.14 ms | 0.0318 | 0.0624 | – |
| steady | wal | 100 | 1 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 519 µs | 579 µs | 0.0291 | 0.0507 | 5.07 |
| steady | wal | 100 | 1 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.0286 | 0.0507 | 0.36 |
| steady | wal | 100 | 1 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.0286 | 0.0507 | 0.11 |
| steady | wal | 100 | 10 | push | – | 120 | 29 | 0 (0%) | 0 | 1.79 ms | 2.36 ms | 0.0409 | 0.0775 | – |
| steady | wal | 100 | 10 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 4.48 ms | 10.9 ms | 0.0331 | 0.0577 | 45.1 |
| steady | wal | 100 | 10 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.0289 | 0.0577 | 3.35 |
| steady | wal | 100 | 10 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.0287 | 0.0577 | 1.05 |
| steady | wal | 100 | 100 | push | – | 120 | 29 | 0 (0%) | 0 | 8.2 ms | 12.1 ms | 0.132 | 0.222 | – |
| steady | wal | 100 | 100 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 43.9 ms | 57.2 ms | 0.072 | 0.128 | 435 |
| steady | wal | 100 | 100 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4.05 s | 11 s | 0.032 | 0.136 | 34.1 |
| steady | wal | 100 | 100 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.0296 | 0.13 | 10.6 |
| steady | wal-batch | 100 | 1 | push | – | 120 | 29 | 0 (0%) | 0 | 3.89 ms | 6.4 ms | 0.00351 | 0.00812 | – |
| steady | wal-batch | 100 | 1 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 495 µs | 539 µs | 0.00261 | 0.00557 | 4.8 |
| steady | wal-batch | 100 | 1 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.00217 | 0.00513 | 0.349 |
| steady | wal-batch | 100 | 1 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.00214 | 0.00513 | 0.107 |
| steady | wal-batch | 100 | 10 | push | – | 120 | 29 | 0 (0%) | 0 | 12 ms | 13.1 ms | 0.0111 | 0.0209 | – |
| steady | wal-batch | 100 | 10 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 4.43 ms | 4.57 ms | 0.00646 | 0.011 | 43.3 |
| steady | wal-batch | 100 | 10 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.00247 | 0.011 | 3.35 |
| steady | wal-batch | 100 | 10 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.00223 | 0.0109 | 1.03 |
| steady | wal-batch | 100 | 100 | push | – | 120 | 29 | 0 (0%) | 0 | 93.6 ms | 105 ms | 0.0901 | 0.152 | – |
| steady | wal-batch | 100 | 100 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 43.8 ms | 50 ms | 0.0454 | 0.0852 | 432 |
| steady | wal-batch | 100 | 100 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4.05 s | 11 s | 0.00544 | 0.0822 | 33.1 |
| steady | wal-batch | 100 | 100 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.00323 | 0.0889 | 10.9 |
| steady | wal-batch | 1,000 | 1 | push | – | 120 | 193 | 0 (0%) | 0 | 29 ms | 35.9 ms | 0.0288 | 0.0524 | – |
| steady | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 4.46 ms | 5.13 ms | 0.0251 | 0.102 | 4.51 |
| steady | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3 s | 14 s | 0.0209 | 0.0974 | 0.332 |
| steady | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8 s | 27.8 s | 0.0207 | 0.0974 | 0.106 |
| steady | wal-batch | 1,000 | 10 | push | – | 120 | 193 | 0 (0%) | 0 | 108 ms | 121 ms | 0.109 | 0.189 | – |
| steady | wal-batch | 1,000 | 10 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 43.2 ms | 48.1 ms | 0.0646 | 0.141 | 44 |
| steady | wal-batch | 1,000 | 10 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3.05 s | 14 s | 0.0239 | 0.11 | 3.32 |
| steady | wal-batch | 1,000 | 10 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8.04 s | 27.9 s | 0.0216 | 0.102 | 1.01 |
| steady | wal-batch | 1,000 | 100 | push | – | 120 | 193 | 0 (0%) | 0 | 973 ms | 1.03 s | 0.958 | 1.57 | – |
| steady | wal-batch | 1,000 | 100 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 430 ms | 471 ms | 0.455 | 0.847 | 434 |
| steady | wal-batch | 1,000 | 100 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3.54 s | 14.5 s | 0.0565 | 0.852 | 35.9 |
| steady | wal-batch | 1,000 | 100 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8.43 s | 28.3 s | 0.0311 | 0.844 | 10.4 |
| steady | wal-batch | 10,000 | 1 | push | – | 60 | 1186 | 0 (0%) | 0 | 290 ms | 364 ms | 0.304 | 0.499 | – |
| steady | wal-batch | 10,000 | 1 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 47.5 ms | 110 ms | 0.232 | 0.348 | 5.08 |
| steady | wal-batch | 10,000 | 1 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.05 s | 14 s | 0.185 | 0.351 | 0.386 |
| steady | wal-batch | 10,000 | 1 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.183 | 0.355 | 0.145 |
| steady | wal-batch | 10,000 | 10 | push | – | 60 | 1186 | 0 (0%) | 0 | 1.15 s | 1.26 s | 1.16 | 1.97 | – |
| steady | wal-batch | 10,000 | 10 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 465 ms | 526 ms | 0.663 | 1.15 | 47.7 |
| steady | wal-batch | 10,000 | 10 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.45 s | 14.5 s | 0.225 | 1.19 | 3.92 |
| steady | wal-batch | 10,000 | 10 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.201 | 1.17 | 1.48 |
| steady | wal-batch | 10,000 | 100 | push | – | 60 | 1186 | 0 (0%) | 0 | 10.3 s | 11.3 s | 10.4 | 17.3 | – |
| steady | wal-batch | 10,000 | 100 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 4.56 s | 5.51 s | 4.96 | 9.18 | 478 |
| steady | wal-batch | 10,000 | 100 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 8.58 s | 19.3 s | 0.568 | 9.15 | 38.9 |
| steady | wal-batch | 10,000 | 100 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.324 | 8.94 | 14.4 |
| spike | memory | 100 | 1 | push | – | 600 | 117 | 0 (0%) | 0 | 108 µs | 178 µs | 0.006 | 0.0559 | 17.2 |
| spike | memory | 100 | 1 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 4.29 ms | 26.6 ms | 0.00661 | 0.0535 | 21.4 |
| spike | memory | 100 | 1 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5 s | 14 s | 0.00371 | 0.0307 | 1.42 |
| spike | memory | 100 | 1 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14 s | 58 s | 0.00356 | 0.0307 | 0.366 |
| spike | memory | 100 | 10 | push | – | 600 | 117 | 0 (0%) | 0 | 478 µs | 511 µs | 0.0185 | 0.2 | 104 |
| spike | memory | 100 | 10 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 42.2 ms | 44.2 ms | 0.0339 | 0.119 | 210 |
| spike | memory | 100 | 10 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5.04 s | 14 s | 0.00576 | 0.0988 | 15.5 |
| spike | memory | 100 | 10 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14 s | 58 s | 0.00402 | 0.08 | 3.52 |
| spike | memory | 100 | 100 | push | – | 600 | 117 | 0 (0%) | 0 | 5.11 ms | 8.26 ms | 0.144 | 1.61 | 969 |
| spike | memory | 100 | 100 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 419 ms | 436 ms | 0.301 | 0.817 | 2.05e+03 |
| spike | memory | 100 | 100 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5.42 s | 14.4 s | 0.0235 | 0.863 | 138 |
| spike | memory | 100 | 100 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14.4 s | 58.4 s | 0.00887 | 0.875 | 37 |
| spike | memory | 1,000 | 1 | push | – | 180 | 350 | 0 (0%) | 0 | 102 µs | 140 µs | 0.103 | 0.573 | 18.4 |
| spike | memory | 1,000 | 1 | poll | 1 s | 180 | 350 | 0 (0%) | 0 | 5.9 ms | 79.4 ms | 0.09 | 0.385 | 13 |
| spike | memory | 1,000 | 1 | poll | 15 s | 12 | 350 | 174 (50%) | 17 | 5 s | 14 s | 0.0598 | 0.384 | 0.896 |
| spike | memory | 1,000 | 1 | poll | 60 s | 3 | 350 | 286 (82%) | 5 | 13.6 s | 54.4 s | 0.0583 | 0.384 | 0.288 |
| spike | memory | 1,000 | 10 | push | – | 180 | 350 | 0 (0%) | 0 | 458 µs | 546 µs | 0.323 | 1.99 | 106 |
| spike | memory | 1,000 | 10 | poll | 1 s | 180 | 350 | 0 (0%) | 0 | 46.4 ms | 547 ms | 0.376 | 1.16 | 127 |
| spike | memory | 1,000 | 10 | poll | 15 s | 12 | 350 | 174 (50%) | 17 | 5.04 s | 14.4 s | 0.0807 | 1.15 | 9.22 |
| spike | memory | 1,000 | 10 | poll | 60 s | 3 | 350 | 286 (82%) | 5 | 14.3 s | 55.2 s | 0.065 | 1.13 | 2.97 |
| spike | wal | 100 | 1 | push | – | 120 | 30 | 0 (0%) | 0 | 1.07 ms | 1.4 ms | 0.101 | 0.519 | – |
| spike | wal | 100 | 1 | poll | 1 s | 120 | 30 | 0 (0%) | 0 | 4.26 ms | 6.65 ms | 0.0948 | 0.511 | 9.87 |
| spike | wal | 100 | 1 | poll | 15 s | 8 | 30 | 15 (50%) | 4 | 3 s | 12.6 s | 0.0918 | 0.503 | 0.689 |
| spike | wal | 100 | 1 | poll | 60 s | 2 | 30 | 25 (83%) | 0 | 6.01 s | 23.6 s | 0.0916 | 0.503 | 0.218 |
| spike | wal-batch | 100 | 1 | push | – | 120 | 30 | 0 (0%) | 0 | 4.07 ms | 27.9 ms | 0.00942 | 0.0481 | – |
| spike | wal-batch | 100 | 1 | poll | 1 s | 120 | 30 | 0 (0%) | 0 | 4.17 ms | 4.61 ms | 0.00878 | 0.0322 | 9.43 |
| spike | wal-batch | 100 | 1 | poll | 15 s | 8 | 30 | 15 (50%) | 4 | 3 s | 12.6 s | 0.00594 | 0.0246 | 0.702 |
| spike | wal-batch | 100 | 1 | poll | 60 s | 2 | 30 | 25 (83%) | 0 | 6.01 s | 23.6 s | 0.00579 | 0.0246 | 0.231 |
| spike | wal-batch | 1,000 | 1 | push | – | 120 | 265 | 0 (0%) | 0 | 28.8 ms | 491 ms | 0.0977 | 0.491 | – |
| spike | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 265 | 0 (0%) | 0 | 44.4 ms | 91.8 ms | 0.0908 | 0.347 | 10.3 |
| spike | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 265 | 153 (58%) | 16 | 3.06 s | 14.1 s | 0.0595 | 0.267 | 0.718 |
| spike | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 265 | 234 (88%) | 0 | 7.12 s | 29.1 s | 0.0583 | 0.289 | 0.332 |
| storm | memory | 100 | 1 | push | – | 600 | 183 | 0 (0%) | 0 | 97.6 µs | 139 µs | 0.0041 | 0.00774 | 17 |
| storm | memory | 100 | 1 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 485 µs | 868 µs | 0.00287 | 0.00421 | 4.69 |
| storm | memory | 100 | 1 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8 s | 13 s | 0.00244 | 0.00387 | 0.342 |
| storm | memory | 100 | 1 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.3 s | 0.00241 | 0.00387 | 0.0872 |
| storm | memory | 100 | 10 | push | – | 600 | 183 | 0 (0%) | 0 | 463 µs | 518 µs | 0.0128 | 0.0291 | 104 |
| storm | memory | 100 | 10 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 4.48 ms | 8.05 ms | 0.0068 | 0.0159 | 44 |
| storm | memory | 100 | 10 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8.02 s | 13 s | 0.00275 | 0.0209 | 3.45 |
| storm | memory | 100 | 10 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.3 s | 0.00249 | 0.011 | 0.85 |
| storm | memory | 100 | 100 | push | – | 600 | 183 | 0 (0%) | 0 | 5.01 ms | 9.05 ms | 0.0975 | 0.316 | 951 |
| storm | memory | 100 | 100 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 44.5 ms | 80.4 ms | 0.0458 | 0.0945 | 433 |
| storm | memory | 100 | 100 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8.08 s | 13 s | 0.00566 | 0.0902 | 32.6 |
| storm | memory | 100 | 100 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.4 s | 0.00325 | 0.0911 | 8.49 |
| storm | memory | 1,000 | 1 | push | – | 180 | 774 | 0 (0%) | 0 | 91.4 µs | 138 µs | 0.0417 | 0.0715 | 18.8 |
| storm | memory | 1,000 | 1 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 8.29 ms | 8.29 ms | 0.0296 | 0.159 | 6.59 |
| storm | memory | 1,000 | 1 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8.01 s | 13 s | 0.0233 | 0.0366 | 0.366 |
| storm | memory | 1,000 | 1 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.5 s | 50.2 s | 0.0231 | 0.0366 | 0.0954 |
| storm | memory | 1,000 | 10 | push | – | 180 | 774 | 0 (0%) | 0 | 435 µs | 541 µs | 0.13 | 0.291 | 107 |
| storm | memory | 1,000 | 10 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 80.8 ms | 80.8 ms | 0.0675 | 0.107 | 44.5 |
| storm | memory | 1,000 | 10 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8.08 s | 13.1 s | 0.0268 | 0.117 | 3.87 |
| storm | memory | 1,000 | 10 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.5 s | 50.2 s | 0.024 | 0.117 | 0.996 |
| storm | memory | 1,000 | 100 | push | – | 180 | 774 | 0 (0%) | 0 | 5.01 ms | 34.2 ms | 1.03 | 3.28 | 1.01e+03 |
| storm | memory | 1,000 | 100 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 998 ms | 998 ms | 0.462 | 1.02 | 439 |
| storm | memory | 1,000 | 100 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8.79 s | 13.8 s | 0.0604 | 1.03 | 37.4 |
| storm | memory | 1,000 | 100 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 13 s | 50.6 s | 0.0326 | 0.849 | 9.6 |
| storm | memory | 10,000 | 1 | push | – | 60 | 5871 | 0 (0%) | 0 | 89.7 µs | 131 µs | 0.431 | 0.7 | 19.5 |
| storm | memory | 10,000 | 1 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 80.8 ms | 80.8 ms | 0.278 | 0.402 | 4.88 |
| storm | memory | 10,000 | 1 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 8.08 s | 8.08 s | 0.234 | 0.399 | 0.433 |
| storm | memory | 10,000 | 1 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.231 | 0.423 | 0.189 |
| storm | memory | 10,000 | 10 | push | – | 60 | 5871 | 0 (0%) | 0 | 435 µs | 519 µs | 1.37 | 2.99 | 114 |
| storm | memory | 10,000 | 10 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 910 ms | 910 ms | 0.723 | 1.23 | 48.7 |
| storm | memory | 10,000 | 10 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 8.79 s | 8.79 s | 0.28 | 1.19 | 4.41 |
| storm | memory | 10,000 | 10 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.251 | 1.22 | 1.52 |
| storm | memory | 10,000 | 100 | push | – | 60 | 5871 | 0 (0%) | 0 | 5.01 ms | 5.81 ms | 11.2 | 34.2 | 1.09e+03 |
| storm | memory | 10,000 | 100 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 9.15 s | 9.15 s | 5.09 | 9.38 | 485 |
| storm | memory | 10,000 | 100 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 16.7 s | 16.7 s | 0.676 | 8.95 | 43.8 |
| storm | memory | 10,000 | 100 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.381 | 8.9 | 14.4 |
| storm | wal | 100 | 1 | push | – | 120 | 69 | 0 (0%) | 0 | 1.02 ms | 1.62 ms | 0.0315 | 0.0719 | – |
| storm | wal | 100 | 1 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 904 µs | 904 µs | 0.0296 | 0.0525 | 5.29 |
| storm | wal | 100 | 1 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | 12.2 s | 0.0292 | 0.0524 | 0.425 |
| storm | wal | 100 | 1 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.0291 | 0.0524 | 0.103 |
| storm | wal | 100 | 10 | push | – | 120 | 69 | 0 (0%) | 0 | 1.71 ms | 2.89 ms | 0.0421 | 0.111 | – |
| storm | wal | 100 | 10 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 7.91 ms | 7.91 ms | 0.0336 | 0.0595 | 44.6 |
| storm | wal | 100 | 10 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8.01 s | 12.2 s | 0.0295 | 0.0595 | 3.91 |
| storm | wal | 100 | 10 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.0292 | 0.0594 | 1 |
| storm | wal | 100 | 100 | push | – | 120 | 69 | 0 (0%) | 0 | 8 ms | 11.7 ms | 0.136 | 0.482 | – |
| storm | wal | 100 | 100 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 78.2 ms | 78.2 ms | 0.073 | 0.136 | 439 |
| storm | wal | 100 | 100 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8.08 s | 12.3 s | 0.033 | 0.13 | 38.5 |
| storm | wal | 100 | 100 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.0302 | 0.139 | 10.8 |
| storm | wal-batch | 100 | 1 | push | – | 120 | 69 | 0 (0%) | 0 | 7.28 ms | 7.28 ms | 0.00349 | 0.00835 | – |
| storm | wal-batch | 100 | 1 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 816 µs | 816 µs | 0.00231 | 0.00513 | 4.51 |
| storm | wal-batch | 100 | 1 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | 12.2 s | 0.0019 | 0.00468 | 0.413 |
| storm | wal-batch | 100 | 1 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.00187 | 0.00468 | 0.103 |
| storm | wal-batch | 1,000 | 1 | push | – | 120 | 685 | 0 (0%) | 0 | 59.8 ms | 59.8 ms | 0.0284 | 0.0598 | – |
| storm | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 685 | 0 (0%) | 0 | 7.73 ms | 7.73 ms | 0.0203 | 0.036 | 4.39 |
| storm | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 685 | 106 (15%) | 12 | 8.01 s | 12 s | 0.0162 | 0.0329 | 0.385 |
| storm | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 685 | 671 (98%) | 0 | 4.5 s | 22.5 s | 0.016 | 0.0328 | 0.101 |
| mixed | memory | 1,000 | 10 | push | – | 180 | 340 | 0 (0%) | 0 | 107 µs | 163 µs | 0.0452 | 0.0844 | 20.9 |
| mixed | memory | 1,000 | 10 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 4.89 ms | 5.87 ms | 0.0295 | 0.0479 | 5.18 |
| mixed | memory | 1,000 | 10 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5.01 s | 14 s | 0.0247 | 0.0475 | 0.37 |
| mixed | memory | 1,000 | 10 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | 54.3 s | 0.0245 | 0.0474 | 0.111 |
| mixed | memory | 1,000 | 100 | push | – | 180 | 340 | 0 (0%) | 0 | 175 µs | 287 µs | 0.0569 | 0.24 | 32.6 |
| mixed | memory | 1,000 | 100 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 9.94 ms | 13 ms | 0.0345 | 0.0575 | 10.3 |
| mixed | memory | 1,000 | 100 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5.01 s | 14 s | 0.025 | 0.05 | 0.739 |
| mixed | memory | 1,000 | 100 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | 54.4 s | 0.0245 | 0.0499 | 0.218 |
| mixed | memory | 1,000 | 1000 | push | – | 180 | 340 | 0 (0%) | 0 | 1.77 ms | 3.32 ms | 0.197 | 1.78 | 172 |
| mixed | memory | 1,000 | 1000 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 73 ms | 82 ms | 0.0985 | 0.164 | 73.6 |
| mixed | memory | 1,000 | 1000 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5.08 s | 14.1 s | 0.0303 | 0.175 | 5.45 |
| mixed | memory | 1,000 | 1000 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23.1 s | 54.4 s | 0.0264 | 0.154 | 1.56 |
| mixed | memory | 10,000 | 10 | push | – | 60 | 1192 | 0 (0%) | 0 | 103 µs | 167 µs | 0.457 | 0.806 | 21 |
| mixed | memory | 10,000 | 10 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 51.4 ms | 105 ms | 0.301 | 0.456 | 5.43 |
| mixed | memory | 10,000 | 10 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.05 s | 14.1 s | 0.251 | 0.467 | 0.444 |
| mixed | memory | 10,000 | 10 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.249 | 0.498 | 0.234 |
| mixed | memory | 10,000 | 100 | push | – | 60 | 1192 | 0 (0%) | 0 | 178 µs | 286 µs | 0.592 | 2.39 | 34.5 |
| mixed | memory | 10,000 | 100 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 102 ms | 176 ms | 0.354 | 0.513 | 10.7 |
| mixed | memory | 10,000 | 100 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.1 s | 14.1 s | 0.256 | 0.541 | 0.896 |
| mixed | memory | 10,000 | 100 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.25 | 0.498 | 0.303 |
| mixed | memory | 10,000 | 1000 | push | – | 60 | 1192 | 0 (0%) | 0 | 1.75 ms | 3.27 ms | 2.14 | 18 | 189 |
| mixed | memory | 10,000 | 1000 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 769 ms | 815 ms | 1.03 | 1.72 | 77.3 |
| mixed | memory | 10,000 | 1000 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.73 s | 14.8 s | 0.323 | 1.65 | 6.28 |
| mixed | memory | 10,000 | 1000 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.283 | 1.72 | 2.35 |

Columns are described in `bench/run.py`; every row is in results.csv, per-second data for spike and storm in timeline.csv.
