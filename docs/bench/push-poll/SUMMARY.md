# gregoreo benchmark: checks in the write path (push) vs polling (poll)

- commit `4d7ab4f`, SYNC_METHOD `F_FULLFSYNC`, Python 3.13.3 (CPython)
- Apple M3 Pro, 12 CPUs, Darwin 25.6.0
- preset `full`, seed 42, started 2026-12-09T12:27:08.156209+00:00, ran 1576.1 s

Data time is virtual: the workload advances a simulated clock and nothing sleeps. Latency is data-time delay plus measured processing wall time; utilization is processing wall time per second of data time (above 1.0 the system cannot keep up in real time). Both models run the same `ThresholdCheck` (for_duration=0) over the same seeded data; `tests/test_bench.py` checks that polling at the scrape interval makes exactly push's decisions.

**Poll here is a model of when a poller looks, not of what it costs.** It runs in the same process and queries the store with a function call: no rule engine process, no HTTP, no query parsing or serialization, no TSDB work. Use it for latency and misses; the cost of real polling (VictoriaMetrics + vmalert as their own processes) is measured by `python -m bench stack`, see STACK.md there.

## Charts

### Push fires 5.25 µs after the anomalous sample is written; polling every 60 s fires 20 s after it at the median

![Push fires 5.25 µs after the anomalous sample is written; polling every 60 s fires 20 s after it at the median](charts/latency.svg)

### With 1,000 varied checks a series matches 13 of them, so push pays 23.6 µs per sample for 1,000 checks

![With 1,000 varied checks a series matches 13 of them, so push pays 23.6 µs per sample for 1,000 checks](charts/mixed.svg)

### A spike is expensive because of new series, not checks: creating 9,000 series takes 0.39 busy s without any checks, 0.55 s with push's K=10

![A spike is expensive because of new series, not checks: creating 9,000 series takes 0.39 busy s without any checks, 0.55 s with push's K=10](charts/timeline-spike.svg)

### A storm of 500 alerts at once barely registers: push's second goes from 0.013 to 0.019 busy s

![A storm of 500 alerts at once barely registers: push's second goes from 0.013 to 0.019 busy s](charts/timeline-storm.svg)

### Polling every 60 s never fires for 91% of the anomalies shorter than 60 s: 82% fall between ticks, 9% merge into an alert still on from an earlier one. Push missed 0 of 120.

![Polling every 60 s never fires for 91% of the anomalies shorter than 60 s: 82% fall between ticks, 9% merge into an alert still on from an earlier one. Push missed 0 of 120.](charts/missed.svg)

### A WAL append is 92% waiting for the disk: 2.17 ms of 2.37 ms per sample is the sync (F_FULLFSYNC); in memory the whole append takes 4.01 µs

![A WAL append is 92% waiting for the disk: 2.17 ms of 2.37 ms per sample is the sync (F_FULLFSYNC); in memory the whole append takes 4.01 µs](charts/wal.svg)

### Syncing once per scrape cuts a WAL append from 2.37 ms to 66.1 µs per sample at N=100 and 5.99 µs at N=10,000; push then fires 54.5 ms after the sample, once its scrape is on disk

![Syncing once per scrape cuts a WAL append from 2.37 ms to 66.1 µs per sample at N=100 and 5.99 µs at N=10,000; push then fires 54.5 ms after the sample, once its scrape is on disk](charts/group-commit.svg)

## Caveats: read before quoting a number

- **Virtual clock vs real time (FAIL).** `validate` ran N=300, K=1 in real time: the same anomalies were detected, and the worst per-anomaly latency difference was 20.121 ms for push and 18.099 ms for poll (tolerance 20.0 ms). But processing itself was 8.0x (push, per scrape) and 6.2x (poll, per tick) slower in real time than in the busy loop: a process that sleeps between scrapes runs on a slower, colder CPU. So push's microsecond latencies and utilizations far below 1.0 are lower bounds; in real time push detection took 13.278 ms more at the median, mostly waking up (8.285 ms) and the scrape's earlier appends.
- **Missed = unseen + merged.** An anomaly is missed when it never produced a FIRING. *Unseen*: no tick fell inside it. *Merged*: a tick saw it, but the alert was still firing from an earlier anomaly of the same series, because no tick saw the series recover in between (1163 across poll runs). An operator would see an alert during a merged anomaly, but one raised for something else.
- **Push latency excludes the rest of the scrape.** As specified, push processing is the wall time of the one append that fired. Appends of the same scrape that ran before it are in `queue_p50_ms` / `queue_p99_ms` in results.csv.
- **Poll's query.** `TimeSeriesStore.latest` answers from an inverted label index (the intersection of each matcher pair's series); over all poll runs it is 25% of evaluation time. Each check queries on its own, as a rule in a rule group does, and there is no query cache across checks.
- **The spike measures series creation.** `SeriesRegistry.record` picks a new series id with `max()` over all ids, which is O(N) per new series, so the spike's first second costs up to 2.92 busy s (wal, N=100) for push and poll alike. That is a store cost, not a check cost; it was not changed here.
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
| steady memory N=1,000 K=10 poll every 1 s | 3 | 3.73 | 46% | 14.2 | 1% | 0.0179 | 10% |
| steady memory N=1,000 K=10 poll every 15 s | 3 | 3.73 | 46% | 1.01 | 2% | 0.00474 | 36% |
| steady memory N=1,000 K=10 poll every 60 s | 3 | 3.73 | 46% | 0.285 | 1% | 0.00402 | 43% |
| steady memory N=1,000 K=10 push | 3 | 12.8 | 1% | 9.09 | 20% | 0.0128 | 1% |

Push evaluation cost at K=10 is 9.09 µs per sample with a run-to-run range of 1.8 µs: the effect is larger than the noise (threshold: 3x the range).

## All configurations

| scenario | mode | N | K | model | interval | ticks | anomalies | missed | of which merged | latency p50 | latency p99 | utilization | peak 1 s | eval µs/sample |
|---|---|--:|--:|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| steady | memory | 100 | 1 | push | – | 600 | 120 | 0 (0%) | 0 | 5.25 µs | 10.6 µs | 0.000401 | 0.00102 | 0.822 |
| steady | memory | 100 | 1 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 146 µs | 161 µs | 0.000466 | 0.0018 | 1.47 |
| steady | memory | 100 | 1 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4 s | 14 s | 0.000329 | 0.00166 | 0.0993 |
| steady | memory | 100 | 1 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.000321 | 0.00166 | 0.027 |
| steady | memory | 100 | 10 | push | – | 600 | 120 | 0 (0%) | 0 | 19.7 µs | 30.9 µs | 0.00127 | 0.00223 | 9.54 |
| steady | memory | 100 | 10 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 1.43 ms | 1.51 ms | 0.00176 | 0.00309 | 14.4 |
| steady | memory | 100 | 10 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4 s | 14 s | 0.000417 | 0.00281 | 0.983 |
| steady | memory | 100 | 10 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.000344 | 0.0027 | 0.257 |
| steady | memory | 100 | 100 | push | – | 600 | 120 | 0 (0%) | 0 | 165 µs | 526 µs | 0.00988 | 0.0231 | 95.6 |
| steady | memory | 100 | 100 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 14.3 ms | 15.5 ms | 0.0147 | 0.0233 | 143 |
| steady | memory | 100 | 100 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4.01 s | 14 s | 0.0013 | 0.0243 | 9.84 |
| steady | memory | 100 | 100 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.000582 | 0.0233 | 2.63 |
| steady | memory | 1,000 | 1 | push | – | 180 | 330 | 0 (0%) | 0 | 5.17 µs | 6.95 µs | 0.00408 | 0.00986 | -0.796 |
| steady | memory | 1,000 | 1 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 1.44 ms | 1.62 ms | 0.00632 | 0.0308 | 1.45 |
| steady | memory | 1,000 | 1 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4 s | 14 s | 0.00497 | 0.0293 | 0.1 |
| steady | memory | 1,000 | 1 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17 s | 54.3 s | 0.0049 | 0.0293 | 0.0286 |
| steady | memory | 1,000 | 10 | push | – | 180 | 330 | 0 (0%) | 0 | 19.4 µs | 26.7 µs | 0.0128 | 0.0248 | 7.9 |
| steady | memory | 1,000 | 10 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 14.1 ms | 15.2 ms | 0.0191 | 0.0438 | 14.2 |
| steady | memory | 1,000 | 10 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4.01 s | 14 s | 0.00587 | 0.0301 | 0.998 |
| steady | memory | 1,000 | 10 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17 s | 54.3 s | 0.00516 | 0.0303 | 0.285 |
| steady | memory | 1,000 | 100 | push | – | 180 | 330 | 0 (0%) | 0 | 180 µs | 3.02 ms | 0.101 | 0.176 | 95.8 |
| steady | memory | 1,000 | 100 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 141 ms | 148 ms | 0.147 | 0.236 | 142 |
| steady | memory | 1,000 | 100 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4.15 s | 14.1 s | 0.0152 | 0.235 | 10.3 |
| steady | memory | 1,000 | 100 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17.2 s | 54.5 s | 0.00792 | 0.253 | 3.04 |
| steady | memory | 10,000 | 1 | push | – | 60 | 1186 | 0 (0%) | 0 | 5.38 µs | 7.21 µs | 0.048 | 0.412 | 1.05 |
| steady | memory | 10,000 | 1 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 14.6 ms | 38.3 ms | 0.053 | 0.429 | 1.6 |
| steady | memory | 10,000 | 1 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.01 s | 14 s | 0.0382 | 0.427 | 0.114 |
| steady | memory | 10,000 | 1 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.0375 | 0.427 | 0.0391 |
| steady | memory | 10,000 | 10 | push | – | 60 | 1186 | 0 (0%) | 0 | 21.2 µs | 27 µs | 0.141 | 0.565 | 10.4 |
| steady | memory | 10,000 | 10 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 151 ms | 204 ms | 0.204 | 0.625 | 16.5 |
| steady | memory | 10,000 | 10 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.15 s | 14.2 s | 0.0517 | 0.641 | 1.26 |
| steady | memory | 10,000 | 10 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.0434 | 0.651 | 0.432 |
| steady | memory | 10,000 | 100 | push | – | 60 | 1186 | 0 (0%) | 0 | 181 µs | 4.18 ms | 1.07 | 2.29 | 103 |
| steady | memory | 10,000 | 100 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 1.91 s | 2.13 s | 1.99 | 3.07 | 195 |
| steady | memory | 10,000 | 100 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 5.82 s | 15.9 s | 0.181 | 3.21 | 14.4 |
| steady | memory | 10,000 | 100 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.0834 | 3.14 | 4.59 |
| steady | wal | 100 | 1 | push | – | 120 | 29 | 0 (0%) | 0 | 5 ms | 6.98 ms | 0.237 | 0.333 | – |
| steady | wal | 100 | 1 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 1.75 ms | 1.92 ms | 0.215 | 0.317 | 15.2 |
| steady | wal | 100 | 1 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.214 | 0.316 | 1.02 |
| steady | wal | 100 | 1 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.214 | 0.316 | 0.278 |
| steady | wal | 100 | 10 | push | – | 120 | 29 | 0 (0%) | 0 | 5.88 ms | 7.94 ms | 0.252 | 0.393 | – |
| steady | wal | 100 | 10 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 11.3 ms | 13.4 ms | 0.224 | 0.325 | 103 |
| steady | wal | 100 | 10 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4.01 s | 11 s | 0.214 | 0.316 | 4.39 |
| steady | wal | 100 | 10 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.214 | 0.316 | 0.948 |
| steady | wal | 100 | 100 | push | – | 120 | 29 | 0 (0%) | 0 | 6.45 ms | 9.94 ms | 0.318 | 0.436 | – |
| steady | wal | 100 | 100 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 40.2 ms | 43.7 ms | 0.253 | 0.36 | 395 |
| steady | wal | 100 | 100 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4.02 s | 11 s | 0.215 | 0.316 | 14.6 |
| steady | wal | 100 | 100 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.214 | 0.316 | 3.18 |
| steady | wal-batch | 100 | 1 | push | – | 120 | 29 | 0 (0%) | 0 | 7.85 ms | 10.7 ms | 0.00661 | 0.0116 | – |
| steady | wal-batch | 100 | 1 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 142 µs | 147 µs | 0.00324 | 0.00511 | 1.42 |
| steady | wal-batch | 100 | 1 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.00311 | 0.00497 | 0.0987 |
| steady | wal-batch | 100 | 1 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.0031 | 0.00497 | 0.0291 |
| steady | wal-batch | 100 | 10 | push | – | 120 | 29 | 0 (0%) | 0 | 10.9 ms | 12.8 ms | 0.00912 | 0.0172 | – |
| steady | wal-batch | 100 | 10 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 1.35 ms | 1.38 ms | 0.00445 | 0.00681 | 13.6 |
| steady | wal-batch | 100 | 10 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.00319 | 0.00689 | 0.992 |
| steady | wal-batch | 100 | 10 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.00313 | 0.00679 | 0.295 |
| steady | wal-batch | 100 | 100 | push | – | 120 | 29 | 0 (0%) | 0 | 15.4 ms | 16.9 ms | 0.0132 | 0.0401 | – |
| steady | wal-batch | 100 | 100 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 14.1 ms | 14.5 ms | 0.0173 | 0.027 | 142 |
| steady | wal-batch | 100 | 100 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4.01 s | 11 s | 0.00415 | 0.0281 | 10.5 |
| steady | wal-batch | 100 | 100 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.0034 | 0.0272 | 3.08 |
| steady | wal-batch | 1,000 | 1 | push | – | 120 | 193 | 0 (0%) | 0 | 15.6 ms | 22.2 ms | 0.0153 | 0.0227 | – |
| steady | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 1.43 ms | 1.59 ms | 0.0116 | 0.0383 | 1.45 |
| steady | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3 s | 14 s | 0.0103 | 0.0369 | 0.104 |
| steady | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8 s | 27.8 s | 0.0102 | 0.0369 | 0.032 |
| steady | wal-batch | 1,000 | 10 | push | – | 120 | 193 | 0 (0%) | 0 | 18.2 ms | 20.1 ms | 0.0179 | 0.0384 | – |
| steady | wal-batch | 1,000 | 10 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 14.5 ms | 14.9 ms | 0.0247 | 0.0514 | 14.6 |
| steady | wal-batch | 1,000 | 10 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3.01 s | 14 s | 0.0112 | 0.041 | 1.05 |
| steady | wal-batch | 1,000 | 10 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8.01 s | 27.8 s | 0.0105 | 0.0418 | 0.325 |
| steady | wal-batch | 1,000 | 100 | push | – | 120 | 193 | 0 (0%) | 0 | 99.9 ms | 111 ms | 0.101 | 0.17 | – |
| steady | wal-batch | 1,000 | 100 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 145 ms | 150 ms | 0.156 | 0.251 | 146 |
| steady | wal-batch | 1,000 | 100 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3.15 s | 14.2 s | 0.021 | 0.252 | 10.8 |
| steady | wal-batch | 1,000 | 100 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8.15 s | 28 s | 0.0135 | 0.271 | 3.34 |
| steady | wal-batch | 10,000 | 1 | push | – | 60 | 1186 | 0 (0%) | 0 | 54.5 ms | 110 ms | 0.0599 | 0.117 | – |
| steady | wal-batch | 10,000 | 1 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 15.5 ms | 56.1 ms | 0.0688 | 0.14 | 1.62 |
| steady | wal-batch | 10,000 | 1 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.02 s | 14 s | 0.0537 | 0.124 | 0.119 |
| steady | wal-batch | 10,000 | 1 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.0529 | 0.124 | 0.0389 |
| steady | wal-batch | 10,000 | 10 | push | – | 60 | 1186 | 0 (0%) | 0 | 142 ms | 236 ms | 0.155 | 0.252 | – |
| steady | wal-batch | 10,000 | 10 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 158 ms | 261 ms | 0.234 | 0.329 | 17.7 |
| steady | wal-batch | 10,000 | 10 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.16 s | 14.2 s | 0.0696 | 0.314 | 1.25 |
| steady | wal-batch | 10,000 | 10 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.0613 | 0.335 | 0.423 |
| steady | wal-batch | 10,000 | 100 | push | – | 60 | 1186 | 0 (0%) | 0 | 984 ms | 1.18 s | 1.03 | 1.92 | – |
| steady | wal-batch | 10,000 | 100 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 1.99 s | 2.11 s | 2.03 | 2.72 | 198 |
| steady | wal-batch | 10,000 | 100 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 5.85 s | 16 s | 0.194 | 2.9 | 14.5 |
| steady | wal-batch | 10,000 | 100 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.0968 | 2.92 | 4.72 |
| spike | memory | 100 | 1 | push | – | 600 | 117 | 0 (0%) | 0 | 5.12 µs | 6.13 µs | 0.000587 | 0.0103 | -0.578 |
| spike | memory | 100 | 1 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 1.41 ms | 1.45 ms | 0.00168 | 0.0117 | 6.93 |
| spike | memory | 100 | 1 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5 s | 14 s | 0.000743 | 0.0103 | 0.504 |
| spike | memory | 100 | 1 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14 s | 58 s | 0.000692 | 0.0103 | 0.149 |
| spike | memory | 100 | 10 | push | – | 600 | 117 | 0 (0%) | 0 | 19.1 µs | 25.6 µs | 0.00185 | 0.0241 | 8.15 |
| spike | memory | 100 | 10 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 14 ms | 14.7 ms | 0.0107 | 0.03 | 69.3 |
| spike | memory | 100 | 10 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5.01 s | 14 s | 0.00133 | 0.0248 | 4.57 |
| spike | memory | 100 | 10 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14 s | 58 s | 0.000841 | 0.0255 | 1.18 |
| spike | memory | 100 | 100 | push | – | 600 | 117 | 0 (0%) | 0 | 161 µs | 539 µs | 0.0144 | 0.171 | 94.6 |
| spike | memory | 100 | 100 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 140 ms | 147 ms | 0.101 | 0.228 | 692 |
| spike | memory | 100 | 100 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5.14 s | 14.1 s | 0.00733 | 0.247 | 46 |
| spike | memory | 100 | 100 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14.1 s | 58.1 s | 0.00236 | 0.231 | 11.6 |
| spike | memory | 1,000 | 1 | push | – | 180 | 350 | 0 (0%) | 0 | 5.21 µs | 8.44 µs | 0.0126 | 0.409 | 1.06 |
| spike | memory | 1,000 | 1 | poll | 1 s | 180 | 350 | 0 (0%) | 0 | 1.46 ms | 55.1 ms | 0.0219 | 0.411 | 4.76 |
| spike | memory | 1,000 | 1 | poll | 15 s | 12 | 350 | 174 (50%) | 17 | 5 s | 14 s | 0.0109 | 0.41 | 0.381 |
| spike | memory | 1,000 | 1 | poll | 60 s | 3 | 350 | 286 (82%) | 5 | 13.5 s | 54.4 s | 0.0102 | 0.411 | 0.0892 |
| spike | memory | 1,000 | 10 | push | – | 180 | 350 | 0 (0%) | 0 | 20.5 µs | 28.7 µs | 0.0353 | 0.553 | 10.1 |
| spike | memory | 1,000 | 10 | poll | 1 s | 180 | 350 | 0 (0%) | 0 | 14.4 ms | 206 ms | 0.124 | 0.63 | 45.8 |
| spike | memory | 1,000 | 10 | poll | 15 s | 12 | 350 | 174 (50%) | 17 | 5.01 s | 14.1 s | 0.0178 | 0.639 | 3.13 |
| spike | memory | 1,000 | 10 | poll | 60 s | 3 | 350 | 286 (82%) | 5 | 13.7 s | 54.6 s | 0.0122 | 0.614 | 0.883 |
| spike | wal | 100 | 1 | push | – | 120 | 30 | 0 (0%) | 0 | 4.85 ms | 7.65 ms | 0.741 | 2.82 | – |
| spike | wal | 100 | 1 | poll | 1 s | 120 | 30 | 0 (0%) | 0 | 5.88 ms | 13.2 ms | 0.799 | 2.92 | 24.4 |
| spike | wal | 100 | 1 | poll | 15 s | 8 | 30 | 15 (50%) | 4 | 3 s | 12.6 s | 0.791 | 2.91 | 1.22 |
| spike | wal | 100 | 1 | poll | 60 s | 2 | 30 | 25 (83%) | 0 | 6.01 s | 23.6 s | 0.791 | 2.91 | 0.249 |
| spike | wal-batch | 100 | 1 | push | – | 120 | 30 | 0 (0%) | 0 | 6.89 ms | 15.2 ms | 0.00715 | 0.0239 | – |
| spike | wal-batch | 100 | 1 | poll | 1 s | 120 | 30 | 0 (0%) | 0 | 1.56 ms | 3.43 ms | 0.007 | 0.0311 | 5.6 |
| spike | wal-batch | 100 | 1 | poll | 15 s | 8 | 30 | 15 (50%) | 4 | 3 s | 12.6 s | 0.0053 | 0.0245 | 0.373 |
| spike | wal-batch | 100 | 1 | poll | 60 s | 2 | 30 | 25 (83%) | 0 | 6 s | 23.6 s | 0.00521 | 0.0245 | 0.0896 |
| spike | wal-batch | 1,000 | 1 | push | – | 120 | 265 | 0 (0%) | 0 | 13.8 ms | 138 ms | 0.0261 | 0.138 | – |
| spike | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 265 | 0 (0%) | 0 | 14.8 ms | 53.7 ms | 0.0285 | 0.102 | 3.53 |
| spike | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 265 | 153 (58%) | 16 | 3.02 s | 14 s | 0.0177 | 0.0823 | 0.23 |
| spike | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 265 | 234 (88%) | 0 | 7.02 s | 29 s | 0.0172 | 0.0823 | 0.0686 |
| storm | memory | 100 | 1 | push | – | 600 | 183 | 0 (0%) | 0 | 5.04 µs | 6.03 µs | 0.000393 | 0.00111 | 0.752 |
| storm | memory | 100 | 1 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 147 µs | 173 µs | 0.000465 | 0.00193 | 1.47 |
| storm | memory | 100 | 1 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8 s | 13 s | 0.000328 | 0.00179 | 0.0997 |
| storm | memory | 100 | 1 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.3 s | 0.000321 | 0.00179 | 0.0267 |
| storm | memory | 100 | 10 | push | – | 600 | 183 | 0 (0%) | 0 | 18.9 µs | 26.3 µs | 0.00127 | 0.00227 | 9.48 |
| storm | memory | 100 | 10 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 1.43 ms | 1.7 ms | 0.00176 | 0.00321 | 14.4 |
| storm | memory | 100 | 10 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8 s | 13 s | 0.000417 | 0.00279 | 0.986 |
| storm | memory | 100 | 10 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.3 s | 0.000344 | 0.00269 | 0.263 |
| storm | memory | 100 | 100 | push | – | 600 | 183 | 0 (0%) | 0 | 155 µs | 508 µs | 0.00977 | 0.0171 | 94.5 |
| storm | memory | 100 | 100 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 14.3 ms | 17.7 ms | 0.0146 | 0.0233 | 143 |
| storm | memory | 100 | 100 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8.02 s | 13 s | 0.00131 | 0.0244 | 9.93 |
| storm | memory | 100 | 100 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.3 s | 0.000579 | 0.0233 | 2.6 |
| storm | memory | 1,000 | 1 | push | – | 180 | 774 | 0 (0%) | 0 | 5.04 µs | 5.83 µs | 0.0041 | 0.00992 | -0.849 |
| storm | memory | 1,000 | 1 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 1.82 ms | 1.82 ms | 0.00644 | 0.0365 | 1.49 |
| storm | memory | 1,000 | 1 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8 s | 13 s | 0.00505 | 0.035 | 0.103 |
| storm | memory | 1,000 | 1 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.5 s | 50.2 s | 0.00498 | 0.035 | 0.0286 |
| storm | memory | 1,000 | 10 | push | – | 180 | 774 | 0 (0%) | 0 | 19 µs | 28.7 µs | 0.013 | 0.0248 | 8.03 |
| storm | memory | 1,000 | 10 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 17.7 ms | 17.7 ms | 0.0193 | 0.0494 | 14.3 |
| storm | memory | 1,000 | 10 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8.02 s | 13 s | 0.00599 | 0.035 | 1.04 |
| storm | memory | 1,000 | 10 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.5 s | 50.2 s | 0.00523 | 0.035 | 0.283 |
| storm | memory | 1,000 | 100 | push | – | 180 | 774 | 0 (0%) | 0 | 158 µs | 3.13 ms | 0.101 | 0.176 | 96.4 |
| storm | memory | 1,000 | 100 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 183 ms | 183 ms | 0.148 | 0.236 | 144 |
| storm | memory | 1,000 | 100 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8.19 s | 13.2 s | 0.0157 | 0.235 | 10.8 |
| storm | memory | 1,000 | 100 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.6 s | 50.3 s | 0.00794 | 0.254 | 2.99 |
| storm | memory | 10,000 | 1 | push | – | 60 | 5871 | 0 (0%) | 0 | 5.5 µs | 6.43 µs | 0.0497 | 0.412 | 0.735 |
| storm | memory | 10,000 | 1 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 18.7 ms | 18.7 ms | 0.0542 | 0.429 | 1.59 |
| storm | memory | 10,000 | 1 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 8.02 s | 8.02 s | 0.0395 | 0.428 | 0.12 |
| storm | memory | 10,000 | 1 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.0387 | 0.428 | 0.0395 |
| storm | memory | 10,000 | 10 | push | – | 60 | 5871 | 0 (0%) | 0 | 19.4 µs | 28.4 µs | 0.146 | 0.566 | 10.3 |
| storm | memory | 10,000 | 10 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 199 ms | 254 ms | 0.235 | 0.662 | 19.2 |
| storm | memory | 10,000 | 10 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 8.31 s | 8.31 s | 0.0595 | 0.668 | 1.64 |
| storm | memory | 10,000 | 10 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.0479 | 0.692 | 0.49 |
| storm | memory | 10,000 | 100 | push | – | 60 | 5871 | 0 (0%) | 0 | 160 µs | 1.37 ms | 1.14 | 2.4 | 110 |
| storm | memory | 10,000 | 100 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 2.53 s | 2.53 s | 2.12 | 3.46 | 207 |
| storm | memory | 10,000 | 100 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 10.5 s | 10.5 s | 0.198 | 3.57 | 15.6 |
| storm | memory | 10,000 | 100 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.0931 | 3.45 | 5.07 |
| storm | wal | 100 | 1 | push | – | 120 | 69 | 0 (0%) | 0 | 5.2 ms | 7.2 ms | 0.249 | 0.373 | – |
| storm | wal | 100 | 1 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 2.11 ms | 2.59 ms | 0.247 | 0.925 | 15.6 |
| storm | wal | 100 | 1 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | 12.2 s | 0.245 | 0.923 | 1.2 |
| storm | wal | 100 | 1 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.245 | 0.923 | 0.296 |
| storm | wal | 100 | 10 | push | – | 120 | 69 | 0 (0%) | 0 | 4.55 ms | 9.45 ms | 0.269 | 0.401 | – |
| storm | wal | 100 | 10 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 14.1 ms | 14.1 ms | 0.255 | 0.935 | 102 |
| storm | wal | 100 | 10 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8.01 s | 12.2 s | 0.245 | 0.923 | 4.37 |
| storm | wal | 100 | 10 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.245 | 0.923 | 0.922 |
| storm | wal | 100 | 100 | push | – | 120 | 69 | 0 (0%) | 0 | 10.3 ms | 19.1 ms | 0.534 | 1.1 | – |
| storm | wal | 100 | 100 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 44.1 ms | 44.1 ms | 0.285 | 0.964 | 401 |
| storm | wal | 100 | 100 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8.03 s | 12.2 s | 0.246 | 0.923 | 14.8 |
| storm | wal | 100 | 100 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.245 | 0.923 | 3.13 |
| storm | wal-batch | 100 | 1 | push | – | 120 | 69 | 0 (0%) | 0 | 6.45 ms | 10.9 ms | 0.00679 | 0.0115 | – |
| storm | wal-batch | 100 | 1 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 1.86 ms | 1.86 ms | 0.00664 | 0.00981 | 11.6 |
| storm | wal-batch | 100 | 1 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | 12.2 s | 0.00556 | 0.00899 | 0.846 |
| storm | wal-batch | 100 | 1 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.00549 | 0.00899 | 0.131 |
| storm | wal-batch | 1,000 | 1 | push | – | 120 | 685 | 0 (0%) | 0 | 15.6 ms | 20.8 ms | 0.013 | 0.0249 | – |
| storm | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 685 | 0 (0%) | 0 | 1.78 ms | 2 ms | 0.00818 | 0.0174 | 1.67 |
| storm | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 685 | 106 (15%) | 12 | 8 s | 12 s | 0.00664 | 0.0169 | 0.132 |
| storm | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 685 | 671 (98%) | 0 | 4.5 s | 22.5 s | 0.00655 | 0.0169 | 0.0421 |
| mixed | memory | 1,000 | 10 | push | – | 180 | 340 | 0 (0%) | 0 | 5.33 µs | 8.63 µs | 0.00443 | 0.016 | 1.25 |
| mixed | memory | 1,000 | 10 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 1.6 ms | 1.64 ms | 0.00476 | 0.011 | 1.6 |
| mixed | memory | 1,000 | 10 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5 s | 14 s | 0.00327 | 0.0109 | 0.115 |
| mixed | memory | 1,000 | 10 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | 54.3 s | 0.00319 | 0.011 | 0.0333 |
| mixed | memory | 1,000 | 100 | push | – | 180 | 340 | 0 (0%) | 0 | 6.96 µs | 10.4 µs | 0.00554 | 0.0658 | 2.36 |
| mixed | memory | 1,000 | 100 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 3.35 ms | 3.41 ms | 0.00654 | 0.0135 | 3.36 |
| mixed | memory | 1,000 | 100 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5 s | 14 s | 0.00342 | 0.0135 | 0.238 |
| mixed | memory | 1,000 | 100 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | 54.3 s | 0.00325 | 0.0135 | 0.0668 |
| mixed | memory | 1,000 | 1000 | push | – | 180 | 340 | 0 (0%) | 0 | 23.6 µs | 37.5 µs | 0.0198 | 0.553 | 16.6 |
| mixed | memory | 1,000 | 1000 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 24.4 ms | 28.3 ms | 0.0285 | 0.0459 | 24.9 |
| mixed | memory | 1,000 | 1000 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5.03 s | 14 s | 0.00541 | 0.0468 | 1.88 |
| mixed | memory | 1,000 | 1000 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | 54.4 s | 0.00403 | 0.0464 | 0.498 |
| mixed | memory | 10,000 | 10 | push | – | 60 | 1192 | 0 (0%) | 0 | 5.71 µs | 9.23 µs | 0.054 | 0.478 | 1.29 |
| mixed | memory | 10,000 | 10 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 16.3 ms | 76.5 ms | 0.0589 | 0.425 | 1.78 |
| mixed | memory | 10,000 | 10 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.02 s | 14 s | 0.0424 | 0.424 | 0.134 |
| mixed | memory | 10,000 | 10 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.0416 | 0.425 | 0.0451 |
| mixed | memory | 10,000 | 100 | push | – | 60 | 1192 | 0 (0%) | 0 | 7.58 µs | 11.4 µs | 0.072 | 0.983 | 3.09 |
| mixed | memory | 10,000 | 100 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 33.1 ms | 96.4 ms | 0.0762 | 0.451 | 3.59 |
| mixed | memory | 10,000 | 100 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.03 s | 14 s | 0.0429 | 0.45 | 0.261 |
| mixed | memory | 10,000 | 100 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.0412 | 0.45 | 0.0876 |
| mixed | memory | 10,000 | 1000 | push | – | 60 | 1192 | 0 (0%) | 0 | 25.8 µs | 45.1 µs | 0.277 | 5.96 | 23.6 |
| mixed | memory | 10,000 | 1000 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 245 ms | 342 ms | 0.304 | 0.816 | 25.7 |
| mixed | memory | 10,000 | 1000 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.25 s | 14.3 s | 0.0662 | 0.768 | 1.89 |
| mixed | memory | 10,000 | 1000 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.0547 | 0.847 | 0.745 |

Columns are described in `bench/run.py`; every row is in results.csv, per-second data for spike and storm in timeline.csv.
