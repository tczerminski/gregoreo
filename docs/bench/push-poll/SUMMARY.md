# gregoreo benchmark: checks in the write path (push) vs polling (poll)

- commit `ef22173`, SYNC_METHOD `fdatasync`, Python 3.14.4 (CPython)
- AMD EPYC 7763 64-Core Processor, 4 CPUs, Linux 7.0.0-1024-azure
- preset `full`, seed 42, started 2026-12-17T19:29:06.041750+00:00, ran 2644.4 s

Data time is virtual: the workload advances a simulated clock and nothing sleeps. Latency is data-time delay plus measured processing wall time; utilization is processing wall time per second of data time (above 1.0 the system cannot keep up in real time). Both models run the same `ThresholdCheck` (no debounce) over the same seeded data; `tests/test_bench.py` checks that polling at the scrape interval makes exactly push's decisions.

**Poll here is a model of when a poller looks, not of what it costs.** It runs in the same process and queries the store with a function call: no rule engine process, no HTTP, no query parsing or serialization, no TSDB work. Use it for latency and misses; the cost of real polling (VictoriaMetrics + vmalert as their own processes) is measured by `python -m bench stack`, see STACK.md there.

## Charts

### Push fires 63.2 µs after the anomalous sample is written; polling every 60 s fires 20 s after it at the median

![Push fires 63.2 µs after the anomalous sample is written; polling every 60 s fires 20 s after it at the median](charts/latency.svg)

### With 1,000 varied checks a series matches 13 of them, so push pays 63.3 µs per sample for 1,000 checks

![With 1,000 varied checks a series matches 13 of them, so push pays 63.3 µs per sample for 1,000 checks](charts/mixed.svg)

### A spike is expensive because of new series, not checks: creating 9,000 series takes 0.2 busy s without any checks, 0.86 s with push's K=10

![A spike is expensive because of new series, not checks: creating 9,000 series takes 0.2 busy s without any checks, 0.86 s with push's K=10](charts/timeline-spike.svg)

### A storm of 500 alerts at once barely registers: push's second goes from 0.043 to 0.13 busy s

![A storm of 500 alerts at once barely registers: push's second goes from 0.043 to 0.13 busy s](charts/timeline-storm.svg)

### Polling every 60 s never fires for 91% of the anomalies shorter than 60 s: 82% fall between ticks, 9% merge into an alert still on from an earlier one. Push missed 0 of 120.

![Polling every 60 s never fires for 91% of the anomalies shorter than 60 s: 82% fall between ticks, 9% merge into an alert still on from an earlier one. Push missed 0 of 120.](charts/missed.svg)

### A WAL append is 75% waiting for the disk: 228 µs of 303 µs per sample is the sync (fdatasync); in memory the whole append takes 19.8 µs

![A WAL append is 75% waiting for the disk: 228 µs of 303 µs per sample is the sync (fdatasync); in memory the whole append takes 19.8 µs](charts/wal.svg)

### Syncing once per scrape cuts a WAL append from 303 µs to 20.7 µs per sample at N=100 and 16.8 µs at N=10,000; push then fires 161 ms after the sample, once its scrape is on disk

![Syncing once per scrape cuts a WAL append from 303 µs to 20.7 µs per sample at N=100 and 16.8 µs at N=10,000; push then fires 161 ms after the sample, once its scrape is on disk](charts/group-commit.svg)

## Caveats: read before quoting a number

- **Virtual clock not validated in this run.** Run `uv run python -m bench validate <this dir>` and re-render: it measures how far real-time latency is from the virtual one.
- **Missed = unseen + merged.** An anomaly is missed when it never produced a FIRING. *Unseen*: no tick fell inside it. *Merged*: a tick saw it, but the alert was still firing from an earlier anomaly of the same series, because no tick saw the series recover in between (1163 across poll runs). An operator would see an alert during a merged anomaly, but one raised for something else.
- **Push latency excludes the rest of the scrape.** As specified, push processing is the wall time of the one append that fired. Appends of the same scrape that ran before it are in `queue_p50_ms` / `queue_p99_ms` in results.csv.
- **Poll's query.** `TimeSeriesStore.latest` answers from an inverted label index (the intersection of each matcher pair's series); over all poll runs it is 16% of evaluation time. Each check queries on its own, as a rule in a rule group does, and there is no query cache across checks.
- **The spike measures series creation.** `SeriesRegistry.record` picks a new series id with `max()` over all ids, which is O(N) per new series, so the spike's first second costs up to 0.924 busy s (memory, N=1,000) for push and poll alike. That is a store cost, not a check cost; it was not changed here.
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
| steady memory N=1,000 K=10 poll every 1 s | 3 | 14.2 | 2% | 34 | 3% | 0.0482 | 2% |
| steady memory N=1,000 K=10 poll every 15 s | 3 | 14.2 | 2% | 2.66 | 6% | 0.0169 | 3% |
| steady memory N=1,000 K=10 poll every 60 s | 3 | 14.2 | 2% | 0.833 | 10% | 0.0151 | 2% |
| steady memory N=1,000 K=10 push | 3 | 44.3 | 4% | 30.1 | 4% | 0.0443 | 4% |

Push evaluation cost at K=10 is 30.1 µs per sample with a run-to-run range of 1.3 µs: the effect is larger than the noise (threshold: 3x the range).

## All configurations

| scenario | mode | N | K | model | interval | ticks | anomalies | missed | of which merged | latency p50 | latency p99 | utilization | peak 1 s | eval µs/sample |
|---|---|--:|--:|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| steady | memory | 100 | 1 | push | – | 600 | 120 | 0 (0%) | 0 | 63.2 µs | 108 µs | 0.00198 | 0.00419 | 4.21 |
| steady | memory | 100 | 1 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 412 µs | 543 µs | 0.00194 | 0.00278 | 3.76 |
| steady | memory | 100 | 1 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4 s | 14 s | 0.00159 | 0.00277 | 0.278 |
| steady | memory | 100 | 1 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.00157 | 0.00276 | 0.0738 |
| steady | memory | 100 | 10 | push | – | 600 | 120 | 0 (0%) | 0 | 232 µs | 294 µs | 0.00441 | 0.0105 | 28.5 |
| steady | memory | 100 | 10 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 3.57 ms | 4.03 ms | 0.00498 | 0.00918 | 34.3 |
| steady | memory | 100 | 10 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4 s | 14 s | 0.00182 | 0.00901 | 2.62 |
| steady | memory | 100 | 10 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.00163 | 0.0089 | 0.708 |
| steady | memory | 100 | 100 | push | – | 600 | 120 | 0 (0%) | 0 | 1.78 ms | 2.05 ms | 0.0276 | 0.0637 | 260 |
| steady | memory | 100 | 100 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 34.8 ms | 38.7 ms | 0.035 | 0.0705 | 334 |
| steady | memory | 100 | 100 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4.04 s | 14 s | 0.00405 | 0.0744 | 24.9 |
| steady | memory | 100 | 100 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.00227 | 0.078 | 7.07 |
| steady | memory | 1,000 | 1 | push | – | 180 | 330 | 0 (0%) | 0 | 61.8 µs | 134 µs | 0.0203 | 0.0376 | 5.83 |
| steady | memory | 1,000 | 1 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 3.53 ms | 45.1 ms | 0.0193 | 0.0769 | 4.86 |
| steady | memory | 1,000 | 1 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4 s | 14 s | 0.0147 | 0.0255 | 0.262 |
| steady | memory | 1,000 | 1 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17 s | 54.3 s | 0.0145 | 0.0254 | 0.079 |
| steady | memory | 1,000 | 10 | push | – | 180 | 330 | 0 (0%) | 0 | 227 µs | 435 µs | 0.0453 | 0.0896 | 30.9 |
| steady | memory | 1,000 | 10 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 33.4 ms | 62.8 ms | 0.049 | 0.108 | 34.6 |
| steady | memory | 1,000 | 10 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4.06 s | 14.1 s | 0.0172 | 0.0973 | 2.75 |
| steady | memory | 1,000 | 10 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17 s | 54.4 s | 0.0152 | 0.0856 | 0.79 |
| steady | memory | 1,000 | 100 | push | – | 180 | 330 | 0 (0%) | 0 | 1.78 ms | 1.95 ms | 0.273 | 0.673 | 258 |
| steady | memory | 1,000 | 100 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 328 ms | 360 ms | 0.343 | 0.711 | 328 |
| steady | memory | 1,000 | 100 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4.39 s | 14.4 s | 0.0401 | 0.709 | 25.6 |
| steady | memory | 1,000 | 100 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17.4 s | 54.7 s | 0.0225 | 0.736 | 8.11 |
| steady | memory | 10,000 | 1 | push | – | 60 | 1186 | 0 (0%) | 0 | 63.2 µs | 112 µs | 0.2 | 0.313 | 5.92 |
| steady | memory | 10,000 | 1 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 35.7 ms | 81.3 ms | 0.179 | 0.26 | 3.8 |
| steady | memory | 10,000 | 1 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.04 s | 14 s | 0.144 | 0.266 | 0.324 |
| steady | memory | 10,000 | 1 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.142 | 0.252 | 0.112 |
| steady | memory | 10,000 | 10 | push | – | 60 | 1186 | 0 (0%) | 0 | 233 µs | 316 µs | 0.451 | 0.904 | 31 |
| steady | memory | 10,000 | 10 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 354 ms | 440 ms | 0.512 | 0.921 | 36.8 |
| steady | memory | 10,000 | 10 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.37 s | 14.5 s | 0.178 | 0.935 | 3.47 |
| steady | memory | 10,000 | 10 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.156 | 0.929 | 1.23 |
| steady | memory | 10,000 | 100 | push | – | 60 | 1186 | 0 (0%) | 0 | 1.87 ms | 2.05 ms | 2.76 | 7.19 | 262 |
| steady | memory | 10,000 | 100 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 3.48 s | 4.24 s | 3.79 | 7.79 | 365 |
| steady | memory | 10,000 | 100 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 7.57 s | 17.8 s | 0.459 | 7.86 | 31.8 |
| steady | memory | 10,000 | 100 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.268 | 7.81 | 12.7 |
| steady | wal | 100 | 1 | push | – | 120 | 29 | 0 (0%) | 0 | 1.09 ms | 1.45 ms | 0.0303 | 0.0608 | – |
| steady | wal | 100 | 1 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 454 µs | 530 µs | 0.0282 | 0.0513 | 4.17 |
| steady | wal | 100 | 1 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.0278 | 0.0513 | 0.31 |
| steady | wal | 100 | 1 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.0278 | 0.0512 | 0.09 |
| steady | wal | 100 | 10 | push | – | 120 | 29 | 0 (0%) | 0 | 1.32 ms | 1.85 ms | 0.0322 | 0.0642 | – |
| steady | wal | 100 | 10 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 3.62 ms | 8.16 ms | 0.0313 | 0.0574 | 35.1 |
| steady | wal | 100 | 10 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.028 | 0.0574 | 2.76 |
| steady | wal | 100 | 10 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.0278 | 0.0573 | 0.861 |
| steady | wal | 100 | 100 | push | – | 120 | 29 | 0 (0%) | 0 | 3.48 ms | 3.88 ms | 0.0569 | 0.122 | – |
| steady | wal | 100 | 100 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 34.8 ms | 38.7 ms | 0.0615 | 0.118 | 337 |
| steady | wal | 100 | 100 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4.04 s | 11 s | 0.0305 | 0.125 | 27.8 |
| steady | wal | 100 | 100 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.0286 | 0.12 | 8.83 |
| steady | wal-batch | 100 | 1 | push | – | 120 | 29 | 0 (0%) | 0 | 2.28 ms | 7 ms | 0.00207 | 0.00937 | – |
| steady | wal-batch | 100 | 1 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 412 µs | 509 µs | 0.00205 | 0.00476 | 3.94 |
| steady | wal-batch | 100 | 1 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.00168 | 0.00456 | 0.304 |
| steady | wal-batch | 100 | 1 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.00166 | 0.00456 | 0.0901 |
| steady | wal-batch | 100 | 10 | push | – | 120 | 29 | 0 (0%) | 0 | 4.7 ms | 5.53 ms | 0.00412 | 0.0104 | – |
| steady | wal-batch | 100 | 10 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 3.62 ms | 3.81 ms | 0.00517 | 0.0109 | 35.2 |
| steady | wal-batch | 100 | 10 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.00194 | 0.0108 | 2.82 |
| steady | wal-batch | 100 | 10 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.00174 | 0.0107 | 0.88 |
| steady | wal-batch | 100 | 100 | push | – | 120 | 29 | 0 (0%) | 0 | 27.2 ms | 33 ms | 0.0254 | 0.0593 | – |
| steady | wal-batch | 100 | 100 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 35.6 ms | 37.8 ms | 0.0363 | 0.0725 | 347 |
| steady | wal-batch | 100 | 100 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4.04 s | 11 s | 0.0045 | 0.0773 | 28.5 |
| steady | wal-batch | 100 | 100 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.00261 | 0.0807 | 9.54 |
| steady | wal-batch | 1,000 | 1 | push | – | 120 | 193 | 0 (0%) | 0 | 14 ms | 24 ms | 0.0146 | 0.0266 | – |
| steady | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 3.51 ms | 4.56 ms | 0.0196 | 0.0945 | 3.57 |
| steady | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3 s | 14 s | 0.0163 | 0.0907 | 0.27 |
| steady | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8 s | 27.8 s | 0.0161 | 0.0907 | 0.0835 |
| steady | wal-batch | 1,000 | 10 | push | – | 120 | 193 | 0 (0%) | 0 | 35.6 ms | 43.5 ms | 0.0361 | 0.0757 | – |
| steady | wal-batch | 1,000 | 10 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 33.5 ms | 48 ms | 0.0506 | 0.123 | 34.6 |
| steady | wal-batch | 1,000 | 10 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3.04 s | 14 s | 0.0187 | 0.0915 | 2.73 |
| steady | wal-batch | 1,000 | 10 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8.04 s | 27.9 s | 0.0168 | 0.0907 | 0.842 |
| steady | wal-batch | 1,000 | 100 | push | – | 120 | 193 | 0 (0%) | 0 | 247 ms | 278 ms | 0.249 | 0.646 | – |
| steady | wal-batch | 1,000 | 100 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 333 ms | 353 ms | 0.351 | 0.709 | 335 |
| steady | wal-batch | 1,000 | 100 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3.41 s | 14.4 s | 0.0432 | 0.711 | 27.2 |
| steady | wal-batch | 1,000 | 100 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8.36 s | 28.2 s | 0.0249 | 0.721 | 8.87 |
| steady | wal-batch | 10,000 | 1 | push | – | 60 | 1186 | 0 (0%) | 0 | 161 ms | 223 ms | 0.168 | 0.268 | – |
| steady | wal-batch | 10,000 | 1 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 36.6 ms | 121 ms | 0.177 | 0.277 | 4.01 |
| steady | wal-batch | 10,000 | 1 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.04 s | 14 s | 0.14 | 0.284 | 0.335 |
| steady | wal-batch | 10,000 | 1 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.138 | 0.281 | 0.124 |
| steady | wal-batch | 10,000 | 10 | push | – | 60 | 1186 | 0 (0%) | 0 | 379 ms | 510 ms | 0.399 | 0.81 | – |
| steady | wal-batch | 10,000 | 10 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 360 ms | 443 ms | 0.524 | 0.949 | 37.9 |
| steady | wal-batch | 10,000 | 10 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.37 s | 14.4 s | 0.177 | 1 | 3.23 |
| steady | wal-batch | 10,000 | 10 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.158 | 0.977 | 1.27 |
| steady | wal-batch | 10,000 | 100 | push | – | 60 | 1186 | 0 (0%) | 0 | 2.48 s | 2.75 s | 2.58 | 6.64 | – |
| steady | wal-batch | 10,000 | 100 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 3.63 s | 4.29 s | 3.86 | 7.85 | 373 |
| steady | wal-batch | 10,000 | 100 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 7.9 s | 18 s | 0.461 | 7.92 | 32.6 |
| steady | wal-batch | 10,000 | 100 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.265 | 7.99 | 13 |
| spike | memory | 100 | 1 | push | – | 600 | 117 | 0 (0%) | 0 | 61.2 µs | 115 µs | 0.00277 | 0.029 | 3.74 |
| spike | memory | 100 | 1 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 3.31 ms | 3.39 ms | 0.0046 | 0.0432 | 16.4 |
| spike | memory | 100 | 1 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5 s | 14 s | 0.00238 | 0.0205 | 1.09 |
| spike | memory | 100 | 1 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14 s | 58 s | 0.00227 | 0.0182 | 0.284 |
| spike | memory | 100 | 10 | push | – | 600 | 117 | 0 (0%) | 0 | 223 µs | 352 µs | 0.00619 | 0.0832 | 27.4 |
| spike | memory | 100 | 10 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 32 ms | 68.6 ms | 0.0253 | 0.0825 | 159 |
| spike | memory | 100 | 10 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5.03 s | 14 s | 0.00379 | 0.0909 | 10.8 |
| spike | memory | 100 | 10 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14 s | 58 s | 0.00263 | 0.0663 | 2.81 |
| spike | memory | 100 | 100 | push | – | 600 | 117 | 0 (0%) | 0 | 1.76 ms | 2.7 ms | 0.0389 | 0.633 | 253 |
| spike | memory | 100 | 100 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 317 ms | 327 ms | 0.225 | 0.695 | 1.54e+03 |
| spike | memory | 100 | 100 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5.32 s | 14.3 s | 0.0176 | 0.702 | 106 |
| spike | memory | 100 | 100 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14.3 s | 58.3 s | 0.00642 | 0.72 | 28.9 |
| spike | memory | 1,000 | 1 | push | – | 180 | 350 | 0 (0%) | 0 | 59.9 µs | 112 µs | 0.0492 | 0.302 | 5.17 |
| spike | memory | 1,000 | 1 | poll | 1 s | 180 | 350 | 0 (0%) | 0 | 6.7 ms | 85.9 ms | 0.0611 | 0.261 | 9.95 |
| spike | memory | 1,000 | 1 | poll | 15 s | 12 | 350 | 174 (50%) | 17 | 5 s | 14 s | 0.038 | 0.262 | 0.703 |
| spike | memory | 1,000 | 1 | poll | 60 s | 3 | 350 | 286 (82%) | 5 | 13.6 s | 54.4 s | 0.0369 | 0.262 | 0.236 |
| spike | memory | 1,000 | 10 | push | – | 180 | 350 | 0 (0%) | 0 | 225 µs | 324 µs | 0.11 | 0.856 | 29.6 |
| spike | memory | 1,000 | 10 | poll | 1 s | 180 | 350 | 0 (0%) | 0 | 35 ms | 417 ms | 0.275 | 0.924 | 95.6 |
| spike | memory | 1,000 | 10 | poll | 15 s | 12 | 350 | 174 (50%) | 17 | 5.04 s | 14.3 s | 0.0538 | 0.866 | 7 |
| spike | memory | 1,000 | 10 | poll | 60 s | 3 | 350 | 286 (82%) | 5 | 14.2 s | 55.1 s | 0.0425 | 0.914 | 2.49 |
| spike | wal | 100 | 1 | push | – | 120 | 30 | 0 (0%) | 0 | 1.04 ms | 1.35 ms | 0.0983 | 0.515 | – |
| spike | wal | 100 | 1 | poll | 1 s | 120 | 30 | 0 (0%) | 0 | 3.28 ms | 4.29 ms | 0.0944 | 0.517 | 7.87 |
| spike | wal | 100 | 1 | poll | 15 s | 8 | 30 | 15 (50%) | 4 | 3 s | 12.6 s | 0.092 | 0.51 | 0.556 |
| spike | wal | 100 | 1 | poll | 60 s | 2 | 30 | 25 (83%) | 0 | 6.01 s | 23.6 s | 0.0919 | 0.51 | 0.184 |
| spike | wal-batch | 100 | 1 | push | – | 120 | 30 | 0 (0%) | 0 | 2.43 ms | 16.5 ms | 0.00507 | 0.0264 | – |
| spike | wal-batch | 100 | 1 | poll | 1 s | 120 | 30 | 0 (0%) | 0 | 3.23 ms | 3.31 ms | 0.00631 | 0.0241 | 7.23 |
| spike | wal-batch | 100 | 1 | poll | 15 s | 8 | 30 | 15 (50%) | 4 | 3 s | 12.6 s | 0.00414 | 0.0177 | 0.545 |
| spike | wal-batch | 100 | 1 | poll | 60 s | 2 | 30 | 25 (83%) | 0 | 6.01 s | 23.6 s | 0.00402 | 0.018 | 0.18 |
| spike | wal-batch | 1,000 | 1 | push | – | 120 | 265 | 0 (0%) | 0 | 14.5 ms | 261 ms | 0.0519 | 0.261 | – |
| spike | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 265 | 0 (0%) | 0 | 33.7 ms | 71.4 ms | 0.068 | 0.265 | 7.96 |
| spike | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 265 | 153 (58%) | 16 | 3.05 s | 14.1 s | 0.0439 | 0.198 | 0.557 |
| spike | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 265 | 234 (88%) | 0 | 7.08 s | 29.1 s | 0.0428 | 0.198 | 0.213 |
| storm | memory | 100 | 1 | push | – | 600 | 183 | 0 (0%) | 0 | 63.5 µs | 112 µs | 0.00198 | 0.00544 | 4.1 |
| storm | memory | 100 | 1 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 425 µs | 909 µs | 0.00196 | 0.00288 | 3.93 |
| storm | memory | 100 | 1 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8 s | 13 s | 0.0016 | 0.00273 | 0.3 |
| storm | memory | 100 | 1 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.3 s | 0.00157 | 0.00274 | 0.0732 |
| storm | memory | 100 | 10 | push | – | 600 | 183 | 0 (0%) | 0 | 241 µs | 377 µs | 0.00435 | 0.0134 | 27.8 |
| storm | memory | 100 | 10 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 3.65 ms | 8.49 ms | 0.00503 | 0.0101 | 34.7 |
| storm | memory | 100 | 10 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8.01 s | 13 s | 0.00184 | 0.0102 | 2.75 |
| storm | memory | 100 | 10 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.3 s | 0.00164 | 0.00876 | 0.707 |
| storm | memory | 100 | 100 | push | – | 600 | 183 | 0 (0%) | 0 | 1.71 ms | 5.29 ms | 0.0271 | 0.0989 | 256 |
| storm | memory | 100 | 100 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 35.7 ms | 91 ms | 0.0357 | 0.0925 | 341 |
| storm | memory | 100 | 100 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8.08 s | 13 s | 0.00429 | 0.0861 | 27.2 |
| storm | memory | 100 | 100 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.4 s | 0.00228 | 0.0777 | 7.12 |
| storm | memory | 1,000 | 1 | push | – | 180 | 774 | 0 (0%) | 0 | 55 µs | 113 µs | 0.0198 | 0.0417 | 5.14 |
| storm | memory | 1,000 | 1 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 69.9 ms | 69.9 ms | 0.0204 | 0.0844 | 5.73 |
| storm | memory | 1,000 | 1 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8.01 s | 13 s | 0.015 | 0.028 | 0.329 |
| storm | memory | 1,000 | 1 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.5 s | 50.2 s | 0.0148 | 0.0258 | 0.0808 |
| storm | memory | 1,000 | 10 | push | – | 180 | 774 | 0 (0%) | 0 | 203 µs | 293 µs | 0.0447 | 0.131 | 30 |
| storm | memory | 1,000 | 10 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 83.2 ms | 83.2 ms | 0.051 | 0.119 | 36.3 |
| storm | memory | 1,000 | 10 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8.08 s | 13.1 s | 0.018 | 0.0992 | 3.28 |
| storm | memory | 1,000 | 10 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.5 s | 50.2 s | 0.0156 | 0.0978 | 0.849 |
| storm | memory | 1,000 | 100 | push | – | 180 | 774 | 0 (0%) | 0 | 1.57 ms | 1.9 ms | 0.279 | 1.01 | 264 |
| storm | memory | 1,000 | 100 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 865 ms | 865 ms | 0.356 | 0.928 | 341 |
| storm | memory | 1,000 | 100 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8.92 s | 13.7 s | 0.0465 | 0.93 | 31.8 |
| storm | memory | 1,000 | 100 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.9 s | 50.5 s | 0.0226 | 0.721 | 7.9 |
| storm | memory | 10,000 | 1 | push | – | 60 | 5871 | 0 (0%) | 0 | 51.6 µs | 104 µs | 0.208 | 0.401 | 6.43 |
| storm | memory | 10,000 | 1 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 84.5 ms | 84.5 ms | 0.183 | 0.285 | 3.89 |
| storm | memory | 10,000 | 1 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 8.09 s | 8.09 s | 0.148 | 0.28 | 0.384 |
| storm | memory | 10,000 | 1 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.146 | 0.315 | 0.179 |
| storm | memory | 10,000 | 10 | push | – | 60 | 5871 | 0 (0%) | 0 | 199 µs | 309 µs | 0.49 | 1.44 | 34.6 |
| storm | memory | 10,000 | 10 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 819 ms | 819 ms | 0.535 | 1.06 | 39 |
| storm | memory | 10,000 | 10 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 8.84 s | 8.84 s | 0.185 | 0.988 | 3.99 |
| storm | memory | 10,000 | 10 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.158 | 0.997 | 1.32 |
| storm | memory | 10,000 | 100 | push | – | 60 | 5871 | 0 (0%) | 0 | 1.61 ms | 1.98 ms | 3.06 | 10.4 | 292 |
| storm | memory | 10,000 | 100 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 8.38 s | 8.38 s | 3.99 | 8.52 | 385 |
| storm | memory | 10,000 | 100 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 16.8 s | 16.8 s | 0.542 | 8.99 | 40 |
| storm | memory | 10,000 | 100 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.268 | 7.77 | 12.6 |
| storm | wal | 100 | 1 | push | – | 120 | 69 | 0 (0%) | 0 | 1 ms | 2.9 ms | 0.0292 | 0.0701 | – |
| storm | wal | 100 | 1 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 921 µs | 921 µs | 0.0282 | 0.049 | 4.36 |
| storm | wal | 100 | 1 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | 12.2 s | 0.0278 | 0.0489 | 0.4 |
| storm | wal | 100 | 1 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.0278 | 0.0489 | 0.0881 |
| storm | wal | 100 | 10 | push | – | 120 | 69 | 0 (0%) | 0 | 1.29 ms | 1.79 ms | 0.0326 | 0.0861 | – |
| storm | wal | 100 | 10 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 8.12 ms | 8.12 ms | 0.0313 | 0.0549 | 35 |
| storm | wal | 100 | 10 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8.01 s | 12.2 s | 0.0282 | 0.0551 | 3.52 |
| storm | wal | 100 | 10 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.0279 | 0.055 | 0.846 |
| storm | wal | 100 | 100 | push | – | 120 | 69 | 0 (0%) | 0 | 3.36 ms | 7.8 ms | 0.0588 | 0.21 | – |
| storm | wal | 100 | 100 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 82.2 ms | 82.2 ms | 0.0619 | 0.115 | 341 |
| storm | wal | 100 | 100 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8.08 s | 12.3 s | 0.0313 | 0.12 | 35.1 |
| storm | wal | 100 | 100 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.0287 | 0.123 | 8.92 |
| storm | wal-batch | 100 | 1 | push | – | 120 | 69 | 0 (0%) | 0 | 3.48 ms | 3.48 ms | 0.00191 | 0.00553 | – |
| storm | wal-batch | 100 | 1 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 875 µs | 875 µs | 0.00179 | 0.0075 | 3.64 |
| storm | wal-batch | 100 | 1 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | 12.2 s | 0.00147 | 0.00711 | 0.387 |
| storm | wal-batch | 100 | 1 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.00144 | 0.00711 | 0.0827 |
| storm | wal-batch | 1,000 | 1 | push | – | 120 | 685 | 0 (0%) | 0 | 33.8 ms | 33.8 ms | 0.0147 | 0.0338 | – |
| storm | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 685 | 0 (0%) | 0 | 8.15 ms | 8.15 ms | 0.0152 | 0.0287 | 3.51 |
| storm | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 685 | 106 (15%) | 12 | 8.01 s | 12 s | 0.0121 | 0.0264 | 0.343 |
| storm | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 685 | 671 (98%) | 0 | 4.5 s | 22.5 s | 0.0118 | 0.0265 | 0.0842 |
| mixed | memory | 1,000 | 10 | push | – | 180 | 340 | 0 (0%) | 0 | 63.6 µs | 111 µs | 0.0215 | 0.0519 | 5.74 |
| mixed | memory | 1,000 | 10 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 3.9 ms | 6.53 ms | 0.0195 | 0.0364 | 4.08 |
| mixed | memory | 1,000 | 10 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5 s | 14 s | 0.0157 | 0.0356 | 0.298 |
| mixed | memory | 1,000 | 10 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | 54.3 s | 0.0155 | 0.0356 | 0.0913 |
| mixed | memory | 1,000 | 100 | push | – | 180 | 340 | 0 (0%) | 0 | 88.8 µs | 146 µs | 0.0254 | 0.164 | 9.59 |
| mixed | memory | 1,000 | 100 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 8.39 ms | 9.57 ms | 0.0242 | 0.0361 | 8.46 |
| mixed | memory | 1,000 | 100 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5.01 s | 14 s | 0.0164 | 0.0358 | 0.62 |
| mixed | memory | 1,000 | 100 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | 54.3 s | 0.0159 | 0.0359 | 0.184 |
| mixed | memory | 1,000 | 1000 | push | – | 180 | 340 | 0 (0%) | 0 | 267 µs | 375 µs | 0.0679 | 1.3 | 52.2 |
| mixed | memory | 1,000 | 1000 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 61.7 ms | 72.6 ms | 0.0785 | 0.133 | 62.5 |
| mixed | memory | 1,000 | 1000 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5.07 s | 14.1 s | 0.0206 | 0.149 | 4.66 |
| mixed | memory | 1,000 | 1000 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23.1 s | 54.4 s | 0.0174 | 0.13 | 1.46 |
| mixed | memory | 10,000 | 10 | push | – | 60 | 1192 | 0 (0%) | 0 | 60.8 µs | 110 µs | 0.219 | 0.485 | 6.27 |
| mixed | memory | 10,000 | 10 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 40.2 ms | 128 ms | 0.201 | 0.316 | 4.44 |
| mixed | memory | 10,000 | 10 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.04 s | 14 s | 0.16 | 0.324 | 0.367 |
| mixed | memory | 10,000 | 10 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.158 | 0.361 | 0.215 |
| mixed | memory | 10,000 | 100 | push | – | 60 | 1192 | 0 (0%) | 0 | 88.2 µs | 145 µs | 0.266 | 1.65 | 11 |
| mixed | memory | 10,000 | 100 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 81.8 ms | 153 ms | 0.241 | 0.361 | 8.69 |
| mixed | memory | 10,000 | 100 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.08 s | 14.1 s | 0.161 | 0.402 | 0.761 |
| mixed | memory | 10,000 | 100 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.156 | 0.352 | 0.256 |
| mixed | memory | 10,000 | 1000 | push | – | 60 | 1192 | 0 (0%) | 0 | 261 µs | 376 µs | 0.789 | 13.2 | 63.3 |
| mixed | memory | 10,000 | 1000 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 588 ms | 685 ms | 0.773 | 1.41 | 61 |
| mixed | memory | 10,000 | 1000 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.59 s | 14.7 s | 0.216 | 1.4 | 5.24 |
| mixed | memory | 10,000 | 1000 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.185 | 1.47 | 2.11 |

Columns are described in `bench/run.py`; every row is in results.csv, per-second data for spike and storm in timeline.csv.
