# gregoreo benchmark: checks in the write path (push) vs polling (poll)

- commit `91ddd18`, SYNC_METHOD `fdatasync`, Python 3.14.4 (CPython)
- INTEL(R) XEON(R) PLATINUM 8573C, 4 CPUs, Linux 7.0.0-1024-azure
- preset `full`, seed 42, started 2026-12-18T13:12:20.745219+00:00, ran 5058.6 s

Data time is virtual: the workload advances a simulated clock and nothing sleeps. Latency is data-time delay plus measured processing wall time; utilization is processing wall time per second of data time (above 1.0 the system cannot keep up in real time). Both models run the same `ThresholdCheck` (no debounce) over the same seeded data; `tests/test_bench.py` checks that polling at the scrape interval makes exactly push's decisions.

**Poll here is a model of when a poller looks, not of what it costs.** It runs in the same process and queries the store with a function call: no rule engine process, no HTTP, no query parsing or serialization, no TSDB work. Use it for latency and misses; the cost of real polling (VictoriaMetrics + vmalert as their own processes) is measured by `python -m bench stack`, see STACK.md there.

## Charts

### Push fires 106 µs after the anomalous sample is written; polling every 60 s fires 20 s after it at the median

![Push fires 106 µs after the anomalous sample is written; polling every 60 s fires 20 s after it at the median](charts/latency.svg)

### With 1,000 varied checks a series matches 13 of them, so push pays 183 µs per sample for 1,000 checks

![With 1,000 varied checks a series matches 13 of them, so push pays 183 µs per sample for 1,000 checks](charts/mixed.svg)

### A spike is expensive because of new series, not checks: creating 9,000 series takes 0.29 busy s without any checks, 1.9 s with push's K=10

![A spike is expensive because of new series, not checks: creating 9,000 series takes 0.29 busy s without any checks, 1.9 s with push's K=10](charts/timeline-spike.svg)

### A storm of 500 alerts at once barely registers: push's second goes from 0.12 to 0.26 busy s

![A storm of 500 alerts at once barely registers: push's second goes from 0.12 to 0.26 busy s](charts/timeline-storm.svg)

### Polling every 60 s never fires for 91% of the anomalies shorter than 60 s: 82% fall between ticks, 9% merge into an alert still on from an earlier one. Push missed 0 of 120.

![Polling every 60 s never fires for 91% of the anomalies shorter than 60 s: 82% fall between ticks, 9% merge into an alert still on from an earlier one. Push missed 0 of 120.](charts/missed.svg)

### A WAL append is 78% waiting for the disk: 380 µs of 487 µs per sample is the sync (fdatasync); in memory the whole append takes 40.8 µs

![A WAL append is 78% waiting for the disk: 380 µs of 487 µs per sample is the sync (fdatasync); in memory the whole append takes 40.8 µs](charts/wal.svg)

### Syncing once per scrape cuts a WAL append from 487 µs to 33.6 µs per sample at N=100 and 27 µs at N=10,000; push then fires 271 ms after the sample, once its scrape is on disk

![Syncing once per scrape cuts a WAL append from 487 µs to 33.6 µs per sample at N=100 and 27 µs at N=10,000; push then fires 271 ms after the sample, once its scrape is on disk](charts/group-commit.svg)

## Caveats: read before quoting a number

- **Virtual clock not validated in this run.** Run `uv run python -m bench validate <this dir>` and re-render: it measures how far real-time latency is from the virtual one.
- **Missed = unseen + merged.** An anomaly is missed when it never produced a FIRING. *Unseen*: no tick fell inside it. *Merged*: a tick saw it, but the alert was still firing from an earlier anomaly of the same series, because no tick saw the series recover in between (1163 across poll runs). An operator would see an alert during a merged anomaly, but one raised for something else.
- **Push latency excludes the rest of the scrape.** As specified, push processing is the wall time of the one append that fired. Appends of the same scrape that ran before it are in `queue_p50_ms` / `queue_p99_ms` in results.csv.
- **Poll's query.** `TimeSeriesStore.latest` answers from an inverted label index (the intersection of each matcher pair's series); over all poll runs it is 12% of evaluation time. Each check queries on its own, as a rule in a rule group does, and there is no query cache across checks.
- **The spike measures series creation.** `SeriesRegistry.record` picks a new series id with `max()` over all ids, which is O(N) per new series, so the spike's first second costs up to 1.94 busy s (memory, N=1,000) for push and poll alike. That is a store cost, not a check cost; it was not changed here.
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
| steady memory N=1,000 K=10 poll every 1 s | 3 | 18.9 | 12% | 37.8 | 9% | 0.0567 | 10% |
| steady memory N=1,000 K=10 poll every 15 s | 3 | 18.9 | 12% | 2.78 | 7% | 0.0216 | 11% |
| steady memory N=1,000 K=10 poll every 60 s | 3 | 18.9 | 12% | 0.874 | 5% | 0.0197 | 11% |
| steady memory N=1,000 K=10 push | 3 | 115 | 9% | 96 | 8% | 0.115 | 9% |

Push evaluation cost at K=10 is 96 µs per sample with a run-to-run range of 8.1 µs: the effect is larger than the noise (threshold: 3x the range).

## All configurations

| scenario | mode | N | K | model | interval | ticks | anomalies | missed | of which merged | latency p50 | latency p99 | utilization | peak 1 s | eval µs/sample |
|---|---|--:|--:|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| steady | memory | 100 | 1 | push | – | 600 | 120 | 0 (0%) | 0 | 106 µs | 168 µs | 0.00408 | 0.00612 | 18.9 |
| steady | memory | 100 | 1 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 440 µs | 660 µs | 0.00261 | 0.00351 | 4.25 |
| steady | memory | 100 | 1 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4 s | 14 s | 0.00222 | 0.00347 | 0.303 |
| steady | memory | 100 | 1 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.0022 | 0.00347 | 0.0774 |
| steady | memory | 100 | 10 | push | – | 600 | 120 | 0 (0%) | 0 | 420 µs | 643 µs | 0.012 | 0.0213 | 98.5 |
| steady | memory | 100 | 10 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 4.03 ms | 4.59 ms | 0.00614 | 0.0103 | 39.5 |
| steady | memory | 100 | 10 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4 s | 14 s | 0.0025 | 0.0212 | 3.1 |
| steady | memory | 100 | 10 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.00227 | 0.00999 | 0.758 |
| steady | memory | 100 | 100 | push | – | 600 | 120 | 0 (0%) | 0 | 4.5 ms | 6.18 ms | 0.086 | 0.15 | 838 |
| steady | memory | 100 | 100 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 39.9 ms | 49.7 ms | 0.0412 | 0.0741 | 391 |
| steady | memory | 100 | 100 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4.04 s | 14 s | 0.00498 | 0.0808 | 27.9 |
| steady | memory | 100 | 100 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.00295 | 0.084 | 7.61 |
| steady | memory | 1,000 | 1 | push | – | 180 | 330 | 0 (0%) | 0 | 104 µs | 148 µs | 0.0405 | 0.0606 | 20.2 |
| steady | memory | 1,000 | 1 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 4.05 ms | 76.5 ms | 0.0264 | 0.121 | 6.12 |
| steady | memory | 1,000 | 1 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4 s | 14 s | 0.0205 | 0.0349 | 0.286 |
| steady | memory | 1,000 | 1 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17 s | 54.3 s | 0.0203 | 0.0349 | 0.0856 |
| steady | memory | 1,000 | 10 | push | – | 180 | 330 | 0 (0%) | 0 | 433 µs | 502 µs | 0.122 | 0.192 | 101 |
| steady | memory | 1,000 | 10 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 38.5 ms | 81.8 ms | 0.0603 | 0.13 | 40 |
| steady | memory | 1,000 | 10 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4.04 s | 14 s | 0.0231 | 0.111 | 2.89 |
| steady | memory | 1,000 | 10 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17 s | 54.4 s | 0.0211 | 0.1 | 0.859 |
| steady | memory | 1,000 | 100 | push | – | 180 | 330 | 0 (0%) | 0 | 4.58 ms | 42.8 ms | 0.916 | 1.55 | 896 |
| steady | memory | 1,000 | 100 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 378 ms | 430 ms | 0.402 | 0.806 | 381 |
| steady | memory | 1,000 | 100 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4.45 s | 14.5 s | 0.051 | 0.829 | 30.8 |
| steady | memory | 1,000 | 100 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17.5 s | 54.8 s | 0.0294 | 0.817 | 9.15 |
| steady | memory | 10,000 | 1 | push | – | 60 | 1186 | 0 (0%) | 0 | 101 µs | 142 µs | 0.41 | 0.59 | 20.2 |
| steady | memory | 10,000 | 1 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 40.7 ms | 69.6 ms | 0.25 | 0.363 | 4.3 |
| steady | memory | 10,000 | 1 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.04 s | 14 s | 0.211 | 0.373 | 0.359 |
| steady | memory | 10,000 | 1 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.209 | 0.354 | 0.121 |
| steady | memory | 10,000 | 10 | push | – | 60 | 1186 | 0 (0%) | 0 | 425 µs | 506 µs | 1.24 | 1.95 | 103 |
| steady | memory | 10,000 | 10 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 399 ms | 505 ms | 0.635 | 1.08 | 42.7 |
| steady | memory | 10,000 | 10 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.41 s | 14.4 s | 0.242 | 1.09 | 3.42 |
| steady | memory | 10,000 | 10 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.221 | 1.09 | 1.34 |
| steady | memory | 10,000 | 100 | push | – | 60 | 1186 | 0 (0%) | 0 | 4.65 ms | 5.25 ms | 9.41 | 16.8 | 920 |
| steady | memory | 10,000 | 100 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 3.95 s | 5.01 s | 4.43 | 8.52 | 421 |
| steady | memory | 10,000 | 100 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 8 s | 18.1 s | 0.559 | 8.63 | 34.2 |
| steady | memory | 10,000 | 100 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.354 | 8.52 | 13.7 |
| steady | wal | 100 | 1 | push | – | 120 | 29 | 0 (0%) | 0 | 1.73 ms | 3.2 ms | 0.0487 | 0.0869 | – |
| steady | wal | 100 | 1 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 526 µs | 987 µs | 0.0423 | 0.0741 | 5.55 |
| steady | wal | 100 | 1 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.0418 | 0.074 | 0.332 |
| steady | wal | 100 | 1 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.0418 | 0.074 | 0.101 |
| steady | wal | 100 | 10 | push | – | 120 | 29 | 0 (0%) | 0 | 2.13 ms | 3.41 ms | 0.0518 | 0.102 | – |
| steady | wal | 100 | 10 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 4.12 ms | 5.97 ms | 0.046 | 0.0809 | 42 |
| steady | wal | 100 | 10 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.0421 | 0.0809 | 3.05 |
| steady | wal | 100 | 10 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.0418 | 0.0807 | 0.967 |
| steady | wal | 100 | 100 | push | – | 120 | 29 | 0 (0%) | 0 | 8.45 ms | 9.64 ms | 0.141 | 0.247 | – |
| steady | wal | 100 | 100 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 40.7 ms | 42.6 ms | 0.082 | 0.15 | 402 |
| steady | wal | 100 | 100 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4.04 s | 11 s | 0.0449 | 0.158 | 31.6 |
| steady | wal | 100 | 100 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.0427 | 0.151 | 9.94 |
| steady | wal-batch | 100 | 1 | push | – | 120 | 29 | 0 (0%) | 0 | 3.96 ms | 4.99 ms | 0.00336 | 0.0123 | – |
| steady | wal-batch | 100 | 1 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 463 µs | 542 µs | 0.00276 | 0.00415 | 4.55 |
| steady | wal-batch | 100 | 1 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.00233 | 0.00418 | 0.321 |
| steady | wal-batch | 100 | 1 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.00231 | 0.00413 | 0.0983 |
| steady | wal-batch | 100 | 10 | push | – | 120 | 29 | 0 (0%) | 0 | 11.8 ms | 12.4 ms | 0.0104 | 0.0205 | – |
| steady | wal-batch | 100 | 10 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 4.01 ms | 4.16 ms | 0.00628 | 0.0106 | 39.7 |
| steady | wal-batch | 100 | 10 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.0026 | 0.0107 | 3.04 |
| steady | wal-batch | 100 | 10 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.0024 | 0.0108 | 0.973 |
| steady | wal-batch | 100 | 100 | push | – | 120 | 29 | 0 (0%) | 0 | 81.3 ms | 99 ms | 0.0784 | 0.133 | – |
| steady | wal-batch | 100 | 100 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 39.9 ms | 43.8 ms | 0.0415 | 0.0755 | 392 |
| steady | wal-batch | 100 | 100 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4.04 s | 11 s | 0.00531 | 0.0823 | 30 |
| steady | wal-batch | 100 | 100 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.00332 | 0.0846 | 10.2 |
| steady | wal-batch | 1,000 | 1 | push | – | 120 | 193 | 0 (0%) | 0 | 25.1 ms | 35.1 ms | 0.0259 | 0.0417 | – |
| steady | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 3.89 ms | 4.86 ms | 0.0264 | 0.113 | 3.95 |
| steady | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3 s | 14 s | 0.0228 | 0.109 | 0.287 |
| steady | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8 s | 27.8 s | 0.0226 | 0.109 | 0.0954 |
| steady | wal-batch | 1,000 | 10 | push | – | 120 | 193 | 0 (0%) | 0 | 94.5 ms | 106 ms | 0.096 | 0.165 | – |
| steady | wal-batch | 1,000 | 10 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 36.6 ms | 71.2 ms | 0.061 | 0.145 | 38.6 |
| steady | wal-batch | 1,000 | 10 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3.04 s | 14 s | 0.0254 | 0.109 | 2.89 |
| steady | wal-batch | 1,000 | 10 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8.04 s | 27.9 s | 0.0234 | 0.109 | 0.936 |
| steady | wal-batch | 1,000 | 100 | push | – | 120 | 193 | 0 (0%) | 0 | 914 ms | 995 ms | 0.907 | 1.51 | – |
| steady | wal-batch | 1,000 | 100 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 361 ms | 418 ms | 0.393 | 0.8 | 370 |
| steady | wal-batch | 1,000 | 100 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3.45 s | 14.4 s | 0.0532 | 0.813 | 30.7 |
| steady | wal-batch | 1,000 | 100 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8.37 s | 28.2 s | 0.0321 | 0.809 | 9.61 |
| steady | wal-batch | 10,000 | 1 | push | – | 60 | 1186 | 0 (0%) | 0 | 271 ms | 340 ms | 0.27 | 0.419 | – |
| steady | wal-batch | 10,000 | 1 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 40 ms | 91.8 ms | 0.202 | 0.311 | 4.3 |
| steady | wal-batch | 10,000 | 1 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.04 s | 14 s | 0.162 | 0.312 | 0.325 |
| steady | wal-batch | 10,000 | 1 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.16 | 0.312 | 0.118 |
| steady | wal-batch | 10,000 | 10 | push | – | 60 | 1186 | 0 (0%) | 0 | 1.08 s | 1.19 s | 1.06 | 1.78 | – |
| steady | wal-batch | 10,000 | 10 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 383 ms | 478 ms | 0.571 | 0.995 | 40.3 |
| steady | wal-batch | 10,000 | 10 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.38 s | 14.4 s | 0.203 | 1.07 | 3.47 |
| steady | wal-batch | 10,000 | 10 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.182 | 1.05 | 1.34 |
| steady | wal-batch | 10,000 | 100 | push | – | 60 | 1186 | 0 (0%) | 0 | 9.2 s | 10.3 s | 9.37 | 15.3 | – |
| steady | wal-batch | 10,000 | 100 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 3.98 s | 4.77 s | 4.32 | 8.16 | 413 |
| steady | wal-batch | 10,000 | 100 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 8.08 s | 18.6 s | 0.534 | 8.37 | 34.9 |
| steady | wal-batch | 10,000 | 100 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.325 | 8.6 | 13.9 |
| spike | memory | 100 | 1 | push | – | 600 | 117 | 0 (0%) | 0 | 104 µs | 139 µs | 0.00586 | 0.0564 | 18.8 |
| spike | memory | 100 | 1 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 3.8 ms | 4.12 ms | 0.00588 | 0.0343 | 18.9 |
| spike | memory | 100 | 1 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5 s | 14 s | 0.00331 | 0.028 | 1.25 |
| spike | memory | 100 | 1 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14 s | 58 s | 0.00318 | 0.027 | 0.325 |
| spike | memory | 100 | 10 | push | – | 600 | 117 | 0 (0%) | 0 | 423 µs | 494 µs | 0.0174 | 0.188 | 98.4 |
| spike | memory | 100 | 10 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 37.6 ms | 91.4 ms | 0.0314 | 0.14 | 195 |
| spike | memory | 100 | 10 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5.04 s | 14 s | 0.00498 | 0.125 | 12.7 |
| spike | memory | 100 | 10 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14 s | 58 s | 0.0036 | 0.0742 | 3.23 |
| spike | memory | 100 | 100 | push | – | 600 | 117 | 0 (0%) | 0 | 4.56 ms | 6.51 ms | 0.129 | 1.49 | 869 |
| spike | memory | 100 | 100 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 375 ms | 398 ms | 0.271 | 0.768 | 1.84e+03 |
| spike | memory | 100 | 100 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5.38 s | 14.4 s | 0.021 | 0.794 | 123 |
| spike | memory | 100 | 100 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14.4 s | 58.4 s | 0.00801 | 0.842 | 33.6 |
| spike | memory | 1,000 | 1 | push | – | 180 | 350 | 0 (0%) | 0 | 103 µs | 154 µs | 0.101 | 0.572 | 19.5 |
| spike | memory | 1,000 | 1 | poll | 1 s | 180 | 350 | 0 (0%) | 0 | 9.29 ms | 115 ms | 0.0811 | 0.361 | 11.6 |
| spike | memory | 1,000 | 1 | poll | 15 s | 12 | 350 | 174 (50%) | 17 | 5 s | 14 s | 0.0546 | 0.362 | 0.987 |
| spike | memory | 1,000 | 1 | poll | 60 s | 3 | 350 | 286 (82%) | 5 | 13.6 s | 54.4 s | 0.0528 | 0.362 | 0.259 |
| spike | memory | 1,000 | 10 | push | – | 180 | 350 | 0 (0%) | 0 | 428 µs | 502 µs | 0.307 | 1.94 | 102 |
| spike | memory | 1,000 | 10 | poll | 1 s | 180 | 350 | 0 (0%) | 0 | 40.8 ms | 504 ms | 0.338 | 1.05 | 114 |
| spike | memory | 1,000 | 10 | poll | 15 s | 12 | 350 | 174 (50%) | 17 | 5.04 s | 14.4 s | 0.0731 | 1.07 | 8.36 |
| spike | memory | 1,000 | 10 | poll | 60 s | 3 | 350 | 286 (82%) | 5 | 14.3 s | 55.1 s | 0.0591 | 1.07 | 2.76 |
| spike | wal | 100 | 1 | push | – | 120 | 30 | 0 (0%) | 0 | 1.63 ms | 3.69 ms | 0.144 | 0.816 | – |
| spike | wal | 100 | 1 | poll | 1 s | 120 | 30 | 0 (0%) | 0 | 4.01 ms | 6.29 ms | 0.133 | 0.71 | 9.51 |
| spike | wal | 100 | 1 | poll | 15 s | 8 | 30 | 15 (50%) | 4 | 3 s | 12.6 s | 0.13 | 0.702 | 0.638 |
| spike | wal | 100 | 1 | poll | 60 s | 2 | 30 | 25 (83%) | 0 | 6.01 s | 23.6 s | 0.13 | 0.702 | 0.209 |
| spike | wal-batch | 100 | 1 | push | – | 120 | 30 | 0 (0%) | 0 | 4.09 ms | 25.1 ms | 0.00861 | 0.0417 | – |
| spike | wal-batch | 100 | 1 | poll | 1 s | 120 | 30 | 0 (0%) | 0 | 3.57 ms | 4.03 ms | 0.00769 | 0.0285 | 8.2 |
| spike | wal-batch | 100 | 1 | poll | 15 s | 8 | 30 | 15 (50%) | 4 | 3 s | 12.6 s | 0.00522 | 0.0219 | 0.612 |
| spike | wal-batch | 100 | 1 | poll | 60 s | 2 | 30 | 25 (83%) | 0 | 6.01 s | 23.6 s | 0.00508 | 0.0219 | 0.186 |
| spike | wal-batch | 1,000 | 1 | push | – | 120 | 265 | 0 (0%) | 0 | 26.7 ms | 470 ms | 0.0912 | 0.47 | – |
| spike | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 265 | 0 (0%) | 0 | 37.6 ms | 77.8 ms | 0.0809 | 0.314 | 8.71 |
| spike | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 265 | 153 (58%) | 16 | 3.06 s | 14.1 s | 0.0547 | 0.245 | 0.64 |
| spike | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 265 | 234 (88%) | 0 | 7.07 s | 29.1 s | 0.0532 | 0.237 | 0.19 |
| storm | memory | 100 | 1 | push | – | 600 | 183 | 0 (0%) | 0 | 97 µs | 136 µs | 0.00395 | 0.00791 | 18 |
| storm | memory | 100 | 1 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 449 µs | 791 µs | 0.00258 | 0.00354 | 4.29 |
| storm | memory | 100 | 1 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8 s | 13 s | 0.00218 | 0.00349 | 0.306 |
| storm | memory | 100 | 1 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.3 s | 0.00216 | 0.00353 | 0.0797 |
| storm | memory | 100 | 10 | push | – | 600 | 183 | 0 (0%) | 0 | 408 µs | 469 µs | 0.0118 | 0.0261 | 96.3 |
| storm | memory | 100 | 10 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 4.03 ms | 7.09 ms | 0.0061 | 0.0099 | 39.5 |
| storm | memory | 100 | 10 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8.01 s | 13 s | 0.00245 | 0.0162 | 3.01 |
| storm | memory | 100 | 10 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.3 s | 0.00223 | 0.01 | 0.768 |
| storm | memory | 100 | 100 | push | – | 600 | 183 | 0 (0%) | 0 | 4.45 ms | 6.86 ms | 0.0856 | 0.279 | 834 |
| storm | memory | 100 | 100 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 39.8 ms | 70 ms | 0.0412 | 0.0749 | 391 |
| storm | memory | 100 | 100 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8.08 s | 13 s | 0.00509 | 0.0862 | 29.4 |
| storm | memory | 100 | 100 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.4 s | 0.00295 | 0.0842 | 7.98 |
| storm | memory | 1,000 | 1 | push | – | 180 | 774 | 0 (0%) | 0 | 91 µs | 137 µs | 0.0409 | 0.0686 | 20.4 |
| storm | memory | 1,000 | 1 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 7.02 ms | 7.03 ms | 0.0249 | 0.0598 | 4.38 |
| storm | memory | 1,000 | 1 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8.01 s | 13 s | 0.0208 | 0.0352 | 0.323 |
| storm | memory | 1,000 | 1 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.5 s | 50.2 s | 0.0206 | 0.0352 | 0.0861 |
| storm | memory | 1,000 | 10 | push | – | 180 | 774 | 0 (0%) | 0 | 396 µs | 482 µs | 0.121 | 0.264 | 100 |
| storm | memory | 1,000 | 10 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 69.5 ms | 74.8 ms | 0.061 | 0.149 | 40.5 |
| storm | memory | 1,000 | 10 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8.07 s | 13.1 s | 0.0237 | 0.107 | 3.22 |
| storm | memory | 1,000 | 10 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.5 s | 50.2 s | 0.0214 | 0.11 | 0.9 |
| storm | memory | 1,000 | 100 | push | – | 180 | 774 | 0 (0%) | 0 | 4.5 ms | 43.1 ms | 0.938 | 2.94 | 917 |
| storm | memory | 1,000 | 100 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 843 ms | 843 ms | 0.411 | 0.863 | 390 |
| storm | memory | 1,000 | 100 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8.69 s | 13.7 s | 0.0543 | 0.865 | 33.7 |
| storm | memory | 1,000 | 100 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.9 s | 50.6 s | 0.0295 | 0.799 | 9.04 |
| storm | memory | 10,000 | 1 | push | – | 60 | 5871 | 0 (0%) | 0 | 89.6 µs | 136 µs | 0.431 | 0.704 | 22.3 |
| storm | memory | 10,000 | 1 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 70.6 ms | 83.4 ms | 0.253 | 0.388 | 4.47 |
| storm | memory | 10,000 | 1 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 8.07 s | 8.07 s | 0.212 | 0.38 | 0.383 |
| storm | memory | 10,000 | 1 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.21 | 0.417 | 0.191 |
| storm | memory | 10,000 | 10 | push | – | 60 | 5871 | 0 (0%) | 0 | 393 µs | 521 µs | 1.31 | 2.78 | 111 |
| storm | memory | 10,000 | 10 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 847 ms | 847 ms | 0.653 | 1.15 | 44.4 |
| storm | memory | 10,000 | 10 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 8.7 s | 8.7 s | 0.249 | 1.14 | 4.02 |
| storm | memory | 10,000 | 10 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.223 | 1.16 | 1.42 |
| storm | memory | 10,000 | 100 | push | – | 60 | 5871 | 0 (0%) | 0 | 4.55 ms | 5.23 ms | 10.2 | 31.8 | 998 |
| storm | memory | 10,000 | 100 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 8.34 s | 8.34 s | 4.58 | 8.54 | 437 |
| storm | memory | 10,000 | 100 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 16 s | 16 s | 0.611 | 8.52 | 40.4 |
| storm | memory | 10,000 | 100 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.344 | 8.5 | 13.7 |
| storm | wal | 100 | 1 | push | – | 120 | 69 | 0 (0%) | 0 | 1.7 ms | 4.52 ms | 0.0445 | 0.133 | – |
| storm | wal | 100 | 1 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 798 µs | 923 µs | 0.0403 | 0.0735 | 5.24 |
| storm | wal | 100 | 1 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | 12.2 s | 0.0398 | 0.0734 | 0.38 |
| storm | wal | 100 | 1 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.0397 | 0.0734 | 0.0901 |
| storm | wal | 100 | 10 | push | – | 120 | 69 | 0 (0%) | 0 | 2.24 ms | 3.65 ms | 0.0539 | 0.147 | – |
| storm | wal | 100 | 10 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 6.58 ms | 6.58 ms | 0.0438 | 0.0795 | 41 |
| storm | wal | 100 | 10 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8.01 s | 12.2 s | 0.0401 | 0.0796 | 3.55 |
| storm | wal | 100 | 10 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.0398 | 0.0795 | 0.881 |
| storm | wal | 100 | 100 | push | – | 120 | 69 | 0 (0%) | 0 | 8.23 ms | 13.4 ms | 0.143 | 0.506 | – |
| storm | wal | 100 | 100 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 63.9 ms | 63.9 ms | 0.0795 | 0.141 | 397 |
| storm | wal | 100 | 100 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8.07 s | 12.3 s | 0.0432 | 0.146 | 34.9 |
| storm | wal | 100 | 100 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.0407 | 0.148 | 9.43 |
| storm | wal-batch | 100 | 1 | push | – | 120 | 69 | 0 (0%) | 0 | 7.32 ms | 7.32 ms | 0.0034 | 0.00734 | – |
| storm | wal-batch | 100 | 1 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 663 µs | 663 µs | 0.00216 | 0.00406 | 3.96 |
| storm | wal-batch | 100 | 1 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | 12.2 s | 0.00179 | 0.00373 | 0.353 |
| storm | wal-batch | 100 | 1 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.00177 | 0.00373 | 0.0916 |
| storm | wal-batch | 1,000 | 1 | push | – | 120 | 685 | 0 (0%) | 0 | 62.4 ms | 62.4 ms | 0.0257 | 0.0624 | – |
| storm | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 685 | 0 (0%) | 0 | 6.71 ms | 6.71 ms | 0.0188 | 0.0321 | 3.93 |
| storm | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 685 | 106 (15%) | 12 | 8.01 s | 12 s | 0.0152 | 0.0322 | 0.335 |
| storm | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 685 | 671 (98%) | 0 | 4.5 s | 22.5 s | 0.015 | 0.0321 | 0.0919 |
| mixed | memory | 1,000 | 10 | push | – | 180 | 340 | 0 (0%) | 0 | 113 µs | 161 µs | 0.044 | 0.0842 | 22 |
| mixed | memory | 1,000 | 10 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 4.43 ms | 8.13 ms | 0.0266 | 0.0453 | 4.63 |
| mixed | memory | 1,000 | 10 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5 s | 14 s | 0.0223 | 0.0452 | 0.331 |
| mixed | memory | 1,000 | 10 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | 54.3 s | 0.0221 | 0.045 | 0.099 |
| mixed | memory | 1,000 | 100 | push | – | 180 | 340 | 0 (0%) | 0 | 168 µs | 285 µs | 0.0556 | 0.221 | 33.6 |
| mixed | memory | 1,000 | 100 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 9.09 ms | 10.5 ms | 0.0314 | 0.058 | 9.39 |
| mixed | memory | 1,000 | 100 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5.01 s | 14 s | 0.0227 | 0.0476 | 0.677 |
| mixed | memory | 1,000 | 100 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | 54.4 s | 0.0222 | 0.0473 | 0.201 |
| mixed | memory | 1,000 | 1000 | push | – | 180 | 340 | 0 (0%) | 0 | 1.5 ms | 2.77 ms | 0.182 | 1.55 | 160 |
| mixed | memory | 1,000 | 1000 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 67.4 ms | 77.9 ms | 0.0906 | 0.156 | 68.3 |
| mixed | memory | 1,000 | 1000 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5.07 s | 14.1 s | 0.0274 | 0.166 | 5.06 |
| mixed | memory | 1,000 | 1000 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23.1 s | 54.4 s | 0.0238 | 0.145 | 1.45 |
| mixed | memory | 10,000 | 10 | push | – | 60 | 1192 | 0 (0%) | 0 | 113 µs | 187 µs | 0.456 | 0.821 | 23 |
| mixed | memory | 10,000 | 10 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 46.8 ms | 119 ms | 0.278 | 0.433 | 5.25 |
| mixed | memory | 10,000 | 10 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.05 s | 14 s | 0.23 | 0.442 | 0.406 |
| mixed | memory | 10,000 | 10 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.228 | 0.484 | 0.235 |
| mixed | memory | 10,000 | 100 | push | – | 60 | 1192 | 0 (0%) | 0 | 175 µs | 270 µs | 0.587 | 2.23 | 36.2 |
| mixed | memory | 10,000 | 100 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 92.7 ms | 171 ms | 0.324 | 0.483 | 9.91 |
| mixed | memory | 10,000 | 100 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.09 s | 14.1 s | 0.234 | 0.521 | 0.893 |
| mixed | memory | 10,000 | 100 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.228 | 0.466 | 0.277 |
| mixed | memory | 10,000 | 1000 | push | – | 60 | 1192 | 0 (0%) | 0 | 1.5 ms | 2.83 ms | 2.05 | 16 | 183 |
| mixed | memory | 10,000 | 1000 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 716 ms | 761 ms | 0.939 | 1.62 | 70.8 |
| mixed | memory | 10,000 | 1000 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.72 s | 14.7 s | 0.289 | 1.58 | 5.79 |
| mixed | memory | 10,000 | 1000 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.253 | 1.63 | 2.22 |

Columns are described in `bench/run.py`; every row is in results.csv, per-second data for spike and storm in timeline.csv.
