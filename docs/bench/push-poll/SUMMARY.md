# gregoreo benchmark: checks in the write path (push) vs polling (poll)

- commit `93a63c2`, SYNC_METHOD `fdatasync`, Python 3.14.4 (CPython)
- AMD EPYC 9V74 80-Core Processor, 4 CPUs, Linux 7.0.0-1020-azure
- preset `full`, seed 42, started 2026-12-11T20:22:11.166135+00:00, ran 1963.3 s

Data time is virtual: the workload advances a simulated clock and nothing sleeps. Latency is data-time delay plus measured processing wall time; utilization is processing wall time per second of data time (above 1.0 the system cannot keep up in real time). Both models run the same `ThresholdCheck` (for_duration=0) over the same seeded data; `tests/test_bench.py` checks that polling at the scrape interval makes exactly push's decisions.

**Poll here is a model of when a poller looks, not of what it costs.** It runs in the same process and queries the store with a function call: no rule engine process, no HTTP, no query parsing or serialization, no TSDB work. Use it for latency and misses; the cost of real polling (VictoriaMetrics + vmalert as their own processes) is measured by `python -m bench stack`, see STACK.md there.

## Charts

### Push fires 33.1 µs after the anomalous sample is written; polling every 60 s fires 20 s after it at the median

![Push fires 33.1 µs after the anomalous sample is written; polling every 60 s fires 20 s after it at the median](charts/latency.svg)

### With 1,000 varied checks a series matches 13 of them, so push pays 46.4 µs per sample for 1,000 checks

![With 1,000 varied checks a series matches 13 of them, so push pays 46.4 µs per sample for 1,000 checks](charts/mixed.svg)

### A spike is expensive because of new series, not checks: creating 9,000 series takes 0.12 busy s without any checks, 0.57 s with push's K=10

![A spike is expensive because of new series, not checks: creating 9,000 series takes 0.12 busy s without any checks, 0.57 s with push's K=10](charts/timeline-spike.svg)

### A storm of 500 alerts at once barely registers: push's second goes from 0.028 to 0.082 busy s

![A storm of 500 alerts at once barely registers: push's second goes from 0.028 to 0.082 busy s](charts/timeline-storm.svg)

### Polling every 60 s never fires for 91% of the anomalies shorter than 60 s: 82% fall between ticks, 9% merge into an alert still on from an earlier one. Push missed 0 of 120.

![Polling every 60 s never fires for 91% of the anomalies shorter than 60 s: 82% fall between ticks, 9% merge into an alert still on from an earlier one. Push missed 0 of 120.](charts/missed.svg)

### A WAL append is 91% waiting for the disk: 317 µs of 348 µs per sample is the sync (fdatasync); in memory the whole append takes 10.5 µs

![A WAL append is 91% waiting for the disk: 317 µs of 348 µs per sample is the sync (fdatasync); in memory the whole append takes 10.5 µs](charts/wal.svg)

### Syncing once per scrape cuts a WAL append from 348 µs to 16.6 µs per sample at N=100 and 11.6 µs at N=10,000; push then fires 104 ms after the sample, once its scrape is on disk

![Syncing once per scrape cuts a WAL append from 348 µs to 16.6 µs per sample at N=100 and 11.6 µs at N=10,000; push then fires 104 ms after the sample, once its scrape is on disk](charts/group-commit.svg)

## Caveats: read before quoting a number

- **Virtual clock not validated in this run.** Run `uv run python -m bench validate <this dir>` and re-render: it measures how far real-time latency is from the virtual one.
- **Missed = unseen + merged.** An anomaly is missed when it never produced a FIRING. *Unseen*: no tick fell inside it. *Merged*: a tick saw it, but the alert was still firing from an earlier anomaly of the same series, because no tick saw the series recover in between (1163 across poll runs). An operator would see an alert during a merged anomaly, but one raised for something else.
- **Push latency excludes the rest of the scrape.** As specified, push processing is the wall time of the one append that fired. Appends of the same scrape that ran before it are in `queue_p50_ms` / `queue_p99_ms` in results.csv.
- **Poll's query.** `TimeSeriesStore.latest` answers from an inverted label index (the intersection of each matcher pair's series); over all poll runs it is 18% of evaluation time. Each check queries on its own, as a rule in a rule group does, and there is no query cache across checks.
- **The spike measures series creation.** `SeriesRegistry.record` picks a new series id with `max()` over all ids, which is O(N) per new series, so the spike's first second costs up to 0.723 busy s (memory, N=1,000) for push and poll alike. That is a store cost, not a check cost; it was not changed here.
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
| steady memory N=1,000 K=10 poll every 1 s | 3 | 8.44 | 2% | 25.6 | 8% | 0.034 | 6% |
| steady memory N=1,000 K=10 poll every 15 s | 3 | 8.44 | 2% | 1.97 | 2% | 0.0104 | 2% |
| steady memory N=1,000 K=10 poll every 60 s | 3 | 8.44 | 2% | 0.625 | 15% | 0.00906 | 1% |
| steady memory N=1,000 K=10 push | 3 | 27.5 | 6% | 19 | 8% | 0.0275 | 6% |

Push evaluation cost at K=10 is 19 µs per sample with a run-to-run range of 1.5 µs: the effect is larger than the noise (threshold: 3x the range).

## All configurations

| scenario | mode | N | K | model | interval | ticks | anomalies | missed | of which merged | latency p50 | latency p99 | utilization | peak 1 s | eval µs/sample |
|---|---|--:|--:|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| steady | memory | 100 | 1 | push | – | 600 | 120 | 0 (0%) | 0 | 33.1 µs | 59.1 µs | 0.00105 | 0.00216 | 1.93 |
| steady | memory | 100 | 1 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 291 µs | 420 µs | 0.00112 | 0.00164 | 2.67 |
| steady | memory | 100 | 1 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4 s | 14 s | 0.000877 | 0.0016 | 0.205 |
| steady | memory | 100 | 1 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.000861 | 0.00161 | 0.0542 |
| steady | memory | 100 | 10 | push | – | 600 | 120 | 0 (0%) | 0 | 143 µs | 186 µs | 0.00269 | 0.00635 | 18.3 |
| steady | memory | 100 | 10 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 2.56 ms | 3.54 ms | 0.00334 | 0.00887 | 24.9 |
| steady | memory | 100 | 10 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4 s | 14 s | 0.00104 | 0.00619 | 1.87 |
| steady | memory | 100 | 10 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.000908 | 0.00611 | 0.521 |
| steady | memory | 100 | 100 | push | – | 600 | 120 | 0 (0%) | 0 | 1.24 ms | 1.77 ms | 0.0189 | 0.0443 | 180 |
| steady | memory | 100 | 100 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 25.2 ms | 27.4 ms | 0.0253 | 0.053 | 245 |
| steady | memory | 100 | 100 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4.03 s | 14 s | 0.00269 | 0.0532 | 18.3 |
| steady | memory | 100 | 100 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.00137 | 0.0566 | 5.15 |
| steady | memory | 1,000 | 1 | push | – | 180 | 330 | 0 (0%) | 0 | 31.3 µs | 63.4 µs | 0.0108 | 0.0259 | 2.24 |
| steady | memory | 1,000 | 1 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 2.71 ms | 28 ms | 0.0123 | 0.0675 | 3.78 |
| steady | memory | 1,000 | 1 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4 s | 14 s | 0.00873 | 0.0154 | 0.196 |
| steady | memory | 1,000 | 1 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17 s | 54.3 s | 0.00859 | 0.0155 | 0.0594 |
| steady | memory | 1,000 | 10 | push | – | 180 | 330 | 0 (0%) | 0 | 169 µs | 237 µs | 0.0285 | 0.0559 | 20 |
| steady | memory | 1,000 | 10 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 24.9 ms | 77.7 ms | 0.0354 | 0.111 | 26.8 |
| steady | memory | 1,000 | 10 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4.03 s | 14 s | 0.0105 | 0.068 | 2 |
| steady | memory | 1,000 | 10 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17 s | 54.3 s | 0.00912 | 0.0596 | 0.585 |
| steady | memory | 1,000 | 100 | push | – | 180 | 330 | 0 (0%) | 0 | 1.44 ms | 1.57 ms | 0.192 | 0.477 | 184 |
| steady | memory | 1,000 | 100 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 244 ms | 299 ms | 0.255 | 0.544 | 247 |
| steady | memory | 1,000 | 100 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4.29 s | 14.3 s | 0.0277 | 0.554 | 19.2 |
| steady | memory | 1,000 | 100 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17.3 s | 54.6 s | 0.0147 | 0.555 | 6.15 |
| steady | memory | 10,000 | 1 | push | – | 60 | 1186 | 0 (0%) | 0 | 31.1 µs | 65.6 µs | 0.116 | 0.168 | 2.55 |
| steady | memory | 10,000 | 1 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 28.4 ms | 58.4 ms | 0.12 | 0.186 | 2.96 |
| steady | memory | 10,000 | 1 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.03 s | 14 s | 0.0931 | 0.177 | 0.26 |
| steady | memory | 10,000 | 1 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.0914 | 0.164 | 0.0901 |
| steady | memory | 10,000 | 10 | push | – | 60 | 1186 | 0 (0%) | 0 | 163 µs | 254 µs | 0.298 | 0.584 | 20.8 |
| steady | memory | 10,000 | 10 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 280 ms | 403 ms | 0.389 | 0.717 | 29.9 |
| steady | memory | 10,000 | 10 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.29 s | 14.4 s | 0.117 | 0.757 | 2.69 |
| steady | memory | 10,000 | 10 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.0993 | 0.661 | 0.919 |
| steady | memory | 10,000 | 100 | push | – | 60 | 1186 | 0 (0%) | 0 | 1.5 ms | 1.7 ms | 1.95 | 5.24 | 186 |
| steady | memory | 10,000 | 100 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 2.78 s | 3.4 s | 3.04 | 6.32 | 296 |
| steady | memory | 10,000 | 100 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 6.85 s | 17 s | 0.343 | 6.19 | 25.5 |
| steady | memory | 10,000 | 100 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.189 | 6.11 | 10 |
| steady | wal | 100 | 1 | push | – | 120 | 29 | 0 (0%) | 0 | 504 µs | 4.43 ms | 0.0348 | 0.209 | – |
| steady | wal | 100 | 1 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 358 µs | 392 µs | 0.0347 | 0.156 | 3.21 |
| steady | wal | 100 | 1 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.0344 | 0.156 | 0.22 |
| steady | wal | 100 | 1 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.0344 | 0.156 | 0.0664 |
| steady | wal | 100 | 10 | push | – | 120 | 29 | 0 (0%) | 0 | 618 µs | 6 ms | 0.0329 | 0.152 | – |
| steady | wal | 100 | 10 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 2.62 ms | 2.71 ms | 0.0369 | 0.159 | 25.4 |
| steady | wal | 100 | 10 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.0346 | 0.156 | 2.03 |
| steady | wal | 100 | 10 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.0345 | 0.156 | 0.636 |
| steady | wal | 100 | 100 | push | – | 120 | 29 | 0 (0%) | 0 | 1.72 ms | 4.77 ms | 0.0442 | 0.0712 | – |
| steady | wal | 100 | 100 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 25.7 ms | 36 ms | 0.0596 | 0.18 | 252 |
| steady | wal | 100 | 100 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4.03 s | 11 s | 0.0366 | 0.156 | 21.5 |
| steady | wal | 100 | 100 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.0351 | 0.156 | 6.51 |
| steady | wal-batch | 100 | 1 | push | – | 120 | 29 | 0 (0%) | 0 | 1.38 ms | 9.02 ms | 0.00166 | 0.0134 | – |
| steady | wal-batch | 100 | 1 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 301 µs | 333 µs | 0.00294 | 0.06 | 2.84 |
| steady | wal-batch | 100 | 1 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.00268 | 0.0596 | 0.218 |
| steady | wal-batch | 100 | 1 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.00267 | 0.0596 | 0.0653 |
| steady | wal-batch | 100 | 10 | push | – | 120 | 29 | 0 (0%) | 0 | 2.88 ms | 3.6 ms | 0.00272 | 0.00649 | – |
| steady | wal-batch | 100 | 10 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 2.54 ms | 2.71 ms | 0.00517 | 0.0622 | 25.1 |
| steady | wal-batch | 100 | 10 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.00286 | 0.0596 | 2.02 |
| steady | wal-batch | 100 | 10 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.00272 | 0.0596 | 0.635 |
| steady | wal-batch | 100 | 100 | push | – | 120 | 29 | 0 (0%) | 0 | 18.3 ms | 20.6 ms | 0.0179 | 0.0423 | – |
| steady | wal-batch | 100 | 100 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 24.9 ms | 26.5 ms | 0.0273 | 0.0851 | 247 |
| steady | wal-batch | 100 | 100 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4.03 s | 11 s | 0.00465 | 0.0596 | 19.9 |
| steady | wal-batch | 100 | 100 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.00333 | 0.0596 | 6.7 |
| steady | wal-batch | 1,000 | 1 | push | – | 120 | 193 | 0 (0%) | 0 | 9.36 ms | 44.4 ms | 0.0105 | 0.0444 | – |
| steady | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 2.63 ms | 3.46 ms | 0.0174 | 0.199 | 2.67 |
| steady | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3 s | 14 s | 0.0149 | 0.196 | 0.2 |
| steady | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8 s | 27.8 s | 0.0148 | 0.196 | 0.0625 |
| steady | wal-batch | 1,000 | 10 | push | – | 120 | 193 | 0 (0%) | 0 | 25 ms | 43.2 ms | 0.0258 | 0.0729 | – |
| steady | wal-batch | 1,000 | 10 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 24.8 ms | 27.2 ms | 0.0405 | 0.221 | 25.8 |
| steady | wal-batch | 1,000 | 10 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3.03 s | 14 s | 0.0168 | 0.196 | 2.03 |
| steady | wal-batch | 1,000 | 10 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8.03 s | 27.8 s | 0.0154 | 0.196 | 0.622 |
| steady | wal-batch | 1,000 | 100 | push | – | 120 | 193 | 0 (0%) | 0 | 178 ms | 212 ms | 0.183 | 0.45 | – |
| steady | wal-batch | 1,000 | 100 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 244 ms | 262 ms | 0.26 | 0.534 | 246 |
| steady | wal-batch | 1,000 | 100 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3.28 s | 14.3 s | 0.0352 | 0.569 | 20.5 |
| steady | wal-batch | 1,000 | 100 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8.33 s | 28.1 s | 0.022 | 0.565 | 7.3 |
| steady | wal-batch | 10,000 | 1 | push | – | 60 | 1186 | 0 (0%) | 0 | 104 ms | 171 ms | 0.116 | 0.191 | – |
| steady | wal-batch | 10,000 | 1 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 26.8 ms | 65.5 ms | 0.125 | 0.183 | 2.84 |
| steady | wal-batch | 10,000 | 1 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.03 s | 14 s | 0.0988 | 0.183 | 0.23 |
| steady | wal-batch | 10,000 | 1 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.0974 | 0.184 | 0.0879 |
| steady | wal-batch | 10,000 | 10 | push | – | 60 | 1186 | 0 (0%) | 0 | 269 ms | 399 ms | 0.292 | 0.563 | – |
| steady | wal-batch | 10,000 | 10 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 266 ms | 367 ms | 0.385 | 0.712 | 28.1 |
| steady | wal-batch | 10,000 | 10 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.27 s | 14.3 s | 0.129 | 0.76 | 2.53 |
| steady | wal-batch | 10,000 | 10 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.114 | 0.744 | 1.01 |
| steady | wal-batch | 10,000 | 100 | push | – | 60 | 1186 | 0 (0%) | 0 | 1.8 s | 2.16 s | 1.91 | 5.01 | – |
| steady | wal-batch | 10,000 | 100 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 2.6 s | 3.15 s | 2.84 | 5.9 | 275 |
| steady | wal-batch | 10,000 | 100 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 6.7 s | 16.9 s | 0.334 | 5.93 | 23.6 |
| steady | wal-batch | 10,000 | 100 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.195 | 5.93 | 9.66 |
| spike | memory | 100 | 1 | push | – | 600 | 117 | 0 (0%) | 0 | 31 µs | 67.9 µs | 0.0015 | 0.0149 | 1.41 |
| spike | memory | 100 | 1 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 2.51 ms | 2.97 ms | 0.00312 | 0.038 | 12.6 |
| spike | memory | 100 | 1 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5 s | 14 s | 0.00141 | 0.0133 | 0.821 |
| spike | memory | 100 | 1 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14 s | 58 s | 0.00132 | 0.0101 | 0.215 |
| spike | memory | 100 | 10 | push | – | 600 | 117 | 0 (0%) | 0 | 141 µs | 214 µs | 0.0038 | 0.0524 | 17.3 |
| spike | memory | 100 | 10 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 24.2 ms | 26.6 ms | 0.0186 | 0.0723 | 120 |
| spike | memory | 100 | 10 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5.03 s | 14 s | 0.00247 | 0.0685 | 8.14 |
| spike | memory | 100 | 10 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14 s | 58 s | 0.0016 | 0.0509 | 2.13 |
| spike | memory | 100 | 100 | push | – | 600 | 117 | 0 (0%) | 0 | 1.23 ms | 1.41 ms | 0.0268 | 0.448 | 176 |
| spike | memory | 100 | 100 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 239 ms | 269 ms | 0.169 | 0.507 | 1.16e+03 |
| spike | memory | 100 | 100 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5.24 s | 14.2 s | 0.0128 | 0.528 | 79.5 |
| spike | memory | 100 | 100 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14.2 s | 58.2 s | 0.00447 | 0.558 | 21.9 |
| spike | memory | 1,000 | 1 | push | – | 180 | 350 | 0 (0%) | 0 | 35.5 µs | 107 µs | 0.0286 | 0.169 | 2.46 |
| spike | memory | 1,000 | 1 | poll | 1 s | 180 | 350 | 0 (0%) | 0 | 14.3 ms | 83.8 ms | 0.0434 | 0.18 | 8.37 |
| spike | memory | 1,000 | 1 | poll | 15 s | 12 | 350 | 174 (50%) | 17 | 5 s | 14 s | 0.0239 | 0.174 | 0.574 |
| spike | memory | 1,000 | 1 | poll | 60 s | 3 | 350 | 286 (82%) | 5 | 13.6 s | 54.4 s | 0.0229 | 0.173 | 0.188 |
| spike | memory | 1,000 | 10 | push | – | 180 | 350 | 0 (0%) | 0 | 167 µs | 263 µs | 0.0722 | 0.572 | 19.9 |
| spike | memory | 1,000 | 10 | poll | 1 s | 180 | 350 | 0 (0%) | 0 | 26.2 ms | 390 ms | 0.223 | 0.723 | 80.3 |
| spike | memory | 1,000 | 10 | poll | 15 s | 12 | 350 | 174 (50%) | 17 | 5.03 s | 14.3 s | 0.0367 | 0.657 | 5.69 |
| spike | memory | 1,000 | 10 | poll | 60 s | 3 | 350 | 286 (82%) | 5 | 14.1 s | 54.9 s | 0.0274 | 0.692 | 2 |
| spike | wal | 100 | 1 | push | – | 120 | 30 | 0 (0%) | 0 | 463 µs | 531 µs | 0.0788 | 0.358 | – |
| spike | wal | 100 | 1 | poll | 1 s | 120 | 30 | 0 (0%) | 0 | 2.52 ms | 3.1 ms | 0.0735 | 0.27 | 5.94 |
| spike | wal | 100 | 1 | poll | 15 s | 8 | 30 | 15 (50%) | 4 | 3 s | 12.6 s | 0.0717 | 0.267 | 0.424 |
| spike | wal | 100 | 1 | poll | 60 s | 2 | 30 | 25 (83%) | 0 | 6 s | 23.6 s | 0.0716 | 0.267 | 0.141 |
| spike | wal-batch | 100 | 1 | push | – | 120 | 30 | 0 (0%) | 0 | 1.36 ms | 11.5 ms | 0.00329 | 0.0148 | – |
| spike | wal-batch | 100 | 1 | poll | 1 s | 120 | 30 | 0 (0%) | 0 | 2.4 ms | 2.46 ms | 0.00453 | 0.015 | 5.29 |
| spike | wal-batch | 100 | 1 | poll | 15 s | 8 | 30 | 15 (50%) | 4 | 3 s | 12.6 s | 0.00294 | 0.0136 | 0.403 |
| spike | wal-batch | 100 | 1 | poll | 60 s | 2 | 30 | 25 (83%) | 0 | 6 s | 23.6 s | 0.00286 | 0.0136 | 0.134 |
| spike | wal-batch | 1,000 | 1 | push | – | 120 | 265 | 0 (0%) | 0 | 9.99 ms | 172 ms | 0.0395 | 0.172 | – |
| spike | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 265 | 0 (0%) | 0 | 25 ms | 70.3 ms | 0.0545 | 0.211 | 5.99 |
| spike | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 265 | 153 (58%) | 16 | 3.04 s | 14.1 s | 0.0364 | 0.185 | 0.42 |
| spike | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 265 | 234 (88%) | 0 | 7.05 s | 29.1 s | 0.0355 | 0.185 | 0.142 |
| storm | memory | 100 | 1 | push | – | 600 | 183 | 0 (0%) | 0 | 28.2 µs | 47.7 µs | 0.00103 | 0.00402 | 1.25 |
| storm | memory | 100 | 1 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 319 µs | 671 µs | 0.0012 | 0.00218 | 2.96 |
| storm | memory | 100 | 1 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8 s | 13 s | 0.000928 | 0.00164 | 0.219 |
| storm | memory | 100 | 1 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.3 s | 0.000912 | 0.00165 | 0.0538 |
| storm | memory | 100 | 10 | push | – | 600 | 183 | 0 (0%) | 0 | 141 µs | 208 µs | 0.00264 | 0.00777 | 17.3 |
| storm | memory | 100 | 10 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 2.67 ms | 6.04 ms | 0.00349 | 0.0153 | 25.9 |
| storm | memory | 100 | 10 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8.01 s | 13 s | 0.00111 | 0.00705 | 2.01 |
| storm | memory | 100 | 10 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.3 s | 0.000959 | 0.00619 | 0.523 |
| storm | memory | 100 | 100 | push | – | 600 | 183 | 0 (0%) | 0 | 1.35 ms | 2.45 ms | 0.0195 | 0.0751 | 185 |
| storm | memory | 100 | 100 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 26.6 ms | 60.2 ms | 0.0264 | 0.0611 | 255 |
| storm | memory | 100 | 100 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8.06 s | 13 s | 0.0029 | 0.062 | 19.9 |
| storm | memory | 100 | 100 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.3 s | 0.00143 | 0.0583 | 5.21 |
| storm | memory | 1,000 | 1 | push | – | 180 | 774 | 0 (0%) | 0 | 23.9 µs | 83.2 µs | 0.0112 | 0.0279 | 2.63 |
| storm | memory | 1,000 | 1 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 6.09 ms | 6.09 ms | 0.0128 | 0.09 | 4.21 |
| storm | memory | 1,000 | 1 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8.01 s | 13 s | 0.00883 | 0.0155 | 0.231 |
| storm | memory | 1,000 | 1 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.5 s | 50.2 s | 0.00866 | 0.0155 | 0.0594 |
| storm | memory | 1,000 | 10 | push | – | 180 | 774 | 0 (0%) | 0 | 125 µs | 239 µs | 0.0291 | 0.0823 | 20.5 |
| storm | memory | 1,000 | 10 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 60 ms | 60 ms | 0.0367 | 0.128 | 28 |
| storm | memory | 1,000 | 10 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8.09 s | 13 s | 0.0111 | 0.103 | 2.51 |
| storm | memory | 1,000 | 10 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.5 s | 50.2 s | 0.00923 | 0.0684 | 0.63 |
| storm | memory | 1,000 | 100 | push | – | 180 | 774 | 0 (0%) | 0 | 1.15 ms | 1.51 ms | 0.198 | 0.735 | 189 |
| storm | memory | 1,000 | 100 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 637 ms | 637 ms | 0.262 | 0.662 | 254 |
| storm | memory | 1,000 | 100 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8.64 s | 13.5 s | 0.0322 | 0.677 | 23.6 |
| storm | memory | 1,000 | 100 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.8 s | 50.5 s | 0.0146 | 0.56 | 6.04 |
| storm | memory | 10,000 | 1 | push | – | 60 | 5871 | 0 (0%) | 0 | 23.9 µs | 66.3 µs | 0.12 | 0.191 | 3.13 |
| storm | memory | 10,000 | 1 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 62.5 ms | 69.3 ms | 0.122 | 0.196 | 3.32 |
| storm | memory | 10,000 | 1 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 8.06 s | 8.06 s | 0.0918 | 0.191 | 0.293 |
| storm | memory | 10,000 | 1 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.0904 | 0.225 | 0.151 |
| storm | memory | 10,000 | 10 | push | – | 60 | 5871 | 0 (0%) | 0 | 123 µs | 236 µs | 0.321 | 0.923 | 23.2 |
| storm | memory | 10,000 | 10 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 622 ms | 622 ms | 0.411 | 0.781 | 31.8 |
| storm | memory | 10,000 | 10 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 8.62 s | 8.62 s | 0.125 | 0.752 | 3.17 |
| storm | memory | 10,000 | 10 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.104 | 0.772 | 1.07 |
| storm | memory | 10,000 | 100 | push | – | 60 | 5871 | 0 (0%) | 0 | 1.19 ms | 1.61 ms | 2.2 | 8.1 | 211 |
| storm | memory | 10,000 | 100 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 6.25 s | 6.25 s | 3.25 | 6.6 | 316 |
| storm | memory | 10,000 | 100 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 14.6 s | 14.6 s | 0.412 | 6.68 | 32.4 |
| storm | memory | 10,000 | 100 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.192 | 6.3 | 10.3 |
| storm | wal | 100 | 1 | push | – | 120 | 69 | 0 (0%) | 0 | 429 µs | 1.07 ms | 0.0223 | 0.0589 | – |
| storm | wal | 100 | 1 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 741 µs | 741 µs | 0.0478 | 0.35 | 3.28 |
| storm | wal | 100 | 1 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | 12.2 s | 0.0475 | 0.349 | 0.29 |
| storm | wal | 100 | 1 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.0475 | 0.349 | 0.0619 |
| storm | wal | 100 | 10 | push | – | 120 | 69 | 0 (0%) | 0 | 570 µs | 6.88 ms | 0.0263 | 0.0722 | – |
| storm | wal | 100 | 10 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 5.85 ms | 5.85 ms | 0.05 | 0.352 | 25.5 |
| storm | wal | 100 | 10 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8.01 s | 12.2 s | 0.0477 | 0.349 | 2.57 |
| storm | wal | 100 | 10 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.0475 | 0.349 | 0.609 |
| storm | wal | 100 | 100 | push | – | 120 | 69 | 0 (0%) | 0 | 1.55 ms | 2.19 ms | 0.0493 | 0.216 | – |
| storm | wal | 100 | 100 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 57.7 ms | 57.7 ms | 0.0727 | 0.374 | 253 |
| storm | wal | 100 | 100 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8.06 s | 12.2 s | 0.05 | 0.349 | 25.3 |
| storm | wal | 100 | 100 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.0481 | 0.349 | 6.53 |
| storm | wal-batch | 100 | 1 | push | – | 120 | 69 | 0 (0%) | 0 | 1.86 ms | 1.99 ms | 0.00122 | 0.00339 | – |
| storm | wal-batch | 100 | 1 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 612 µs | 612 µs | 0.00156 | 0.0361 | 2.63 |
| storm | wal-batch | 100 | 1 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | 12.2 s | 0.00132 | 0.0357 | 0.263 |
| storm | wal-batch | 100 | 1 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.0013 | 0.0357 | 0.0626 |
| storm | wal-batch | 1,000 | 1 | push | – | 120 | 685 | 0 (0%) | 0 | 14 ms | 119 ms | 0.0196 | 0.195 | – |
| storm | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 685 | 0 (0%) | 0 | 5.76 ms | 5.76 ms | 0.0105 | 0.0229 | 2.55 |
| storm | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 685 | 106 (15%) | 12 | 8.01 s | 12 s | 0.0082 | 0.0203 | 0.247 |
| storm | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 685 | 671 (98%) | 0 | 4.5 s | 22.5 s | 0.00802 | 0.0203 | 0.0625 |
| mixed | memory | 1,000 | 10 | push | – | 180 | 340 | 0 (0%) | 0 | 36.5 µs | 77.6 µs | 0.0124 | 0.0365 | 3.15 |
| mixed | memory | 1,000 | 10 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 2.94 ms | 5.25 ms | 0.0123 | 0.0284 | 3.1 |
| mixed | memory | 1,000 | 10 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5 s | 14 s | 0.0094 | 0.0247 | 0.226 |
| mixed | memory | 1,000 | 10 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | 54.3 s | 0.00925 | 0.0245 | 0.0706 |
| mixed | memory | 1,000 | 100 | push | – | 180 | 340 | 0 (0%) | 0 | 50.9 µs | 92.1 µs | 0.0146 | 0.119 | 5.34 |
| mixed | memory | 1,000 | 100 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 6.27 ms | 9.94 ms | 0.0157 | 0.0241 | 6.4 |
| mixed | memory | 1,000 | 100 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5.01 s | 14 s | 0.00979 | 0.0235 | 0.461 |
| mixed | memory | 1,000 | 100 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | 54.3 s | 0.00947 | 0.0234 | 0.139 |
| mixed | memory | 1,000 | 1000 | push | – | 180 | 340 | 0 (0%) | 0 | 183 µs | 275 µs | 0.0463 | 0.983 | 37 |
| mixed | memory | 1,000 | 1000 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 44.1 ms | 55.5 ms | 0.0542 | 0.106 | 44.9 |
| mixed | memory | 1,000 | 1000 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5.05 s | 14 s | 0.0126 | 0.105 | 3.32 |
| mixed | memory | 1,000 | 1000 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | 54.4 s | 0.0103 | 0.0905 | 0.981 |
| mixed | memory | 10,000 | 10 | push | – | 60 | 1192 | 0 (0%) | 0 | 34.1 µs | 68.1 µs | 0.129 | 0.292 | 3.37 |
| mixed | memory | 10,000 | 10 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 30.7 ms | 121 ms | 0.13 | 0.224 | 3.41 |
| mixed | memory | 10,000 | 10 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.03 s | 14 s | 0.0987 | 0.224 | 0.286 |
| mixed | memory | 10,000 | 10 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.0977 | 0.262 | 0.191 |
| mixed | memory | 10,000 | 100 | push | – | 60 | 1192 | 0 (0%) | 0 | 50.4 µs | 92.1 µs | 0.161 | 1.16 | 6.48 |
| mixed | memory | 10,000 | 100 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 62.6 ms | 159 ms | 0.162 | 0.255 | 6.75 |
| mixed | memory | 10,000 | 100 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.06 s | 14.1 s | 0.101 | 0.278 | 0.598 |
| mixed | memory | 10,000 | 100 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.0968 | 0.233 | 0.199 |
| mixed | memory | 10,000 | 1000 | push | – | 60 | 1192 | 0 (0%) | 0 | 183 µs | 280 µs | 0.559 | 10 | 46.4 |
| mixed | memory | 10,000 | 1000 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 440 ms | 610 ms | 0.556 | 1.07 | 45.8 |
| mixed | memory | 10,000 | 1000 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.44 s | 14.5 s | 0.136 | 1.07 | 3.83 |
| mixed | memory | 10,000 | 1000 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.116 | 1.17 | 1.76 |

Columns are described in `bench/run.py`; every row is in results.csv, per-second data for spike and storm in timeline.csv.
