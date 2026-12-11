# gregoreo benchmark: checks in the write path (push) vs polling (poll)

- commit `28b99e2`, SYNC_METHOD `fdatasync`, Python 3.13.13 (CPython)
- AMD EPYC 9V74 80-Core Processor, 4 CPUs, Linux 7.0.0-1020-azure
- preset `full`, seed 42, started 2026-12-11T11:41:41.051406+00:00, ran 2319.4 s

Data time is virtual: the workload advances a simulated clock and nothing sleeps. Latency is data-time delay plus measured processing wall time; utilization is processing wall time per second of data time (above 1.0 the system cannot keep up in real time). Both models run the same `ThresholdCheck` (for_duration=0) over the same seeded data; `tests/test_bench.py` checks that polling at the scrape interval makes exactly push's decisions.

**Poll here is a model of when a poller looks, not of what it costs.** It runs in the same process and queries the store with a function call: no rule engine process, no HTTP, no query parsing or serialization, no TSDB work. Use it for latency and misses; the cost of real polling (VictoriaMetrics + vmalert as their own processes) is measured by `python -m bench stack`, see STACK.md there.

## Charts

### Push fires 27.1 µs after the anomalous sample is written; polling every 60 s fires 20 s after it at the median

![Push fires 27.1 µs after the anomalous sample is written; polling every 60 s fires 20 s after it at the median](charts/latency.svg)

### With 1,000 varied checks a series matches 13 of them, so push pays 50.6 µs per sample for 1,000 checks

![With 1,000 varied checks a series matches 13 of them, so push pays 50.6 µs per sample for 1,000 checks](charts/mixed.svg)

### A spike is expensive because of new series, not checks: creating 9,000 series takes 0.14 busy s without any checks, 0.65 s with push's K=10

![A spike is expensive because of new series, not checks: creating 9,000 series takes 0.14 busy s without any checks, 0.65 s with push's K=10](charts/timeline-spike.svg)

### A storm of 500 alerts at once barely registers: push's second goes from 0.025 to 0.078 busy s

![A storm of 500 alerts at once barely registers: push's second goes from 0.025 to 0.078 busy s](charts/timeline-storm.svg)

### Polling every 60 s never fires for 91% of the anomalies shorter than 60 s: 82% fall between ticks, 9% merge into an alert still on from an earlier one. Push missed 0 of 120.

![Polling every 60 s never fires for 91% of the anomalies shorter than 60 s: 82% fall between ticks, 9% merge into an alert still on from an earlier one. Push missed 0 of 120.](charts/missed.svg)

### A WAL append is 89% waiting for the disk: 206 µs of 231 µs per sample is the sync (fdatasync); in memory the whole append takes 7.77 µs

![A WAL append is 89% waiting for the disk: 206 µs of 231 µs per sample is the sync (fdatasync); in memory the whole append takes 7.77 µs](charts/wal.svg)

### Syncing once per scrape cuts a WAL append from 231 µs to 11.2 µs per sample at N=100 and 12.6 µs at N=10,000; push then fires 98.8 ms after the sample, once its scrape is on disk

![Syncing once per scrape cuts a WAL append from 231 µs to 11.2 µs per sample at N=100 and 12.6 µs at N=10,000; push then fires 98.8 ms after the sample, once its scrape is on disk](charts/group-commit.svg)

## Caveats: read before quoting a number

- **Virtual clock not validated in this run.** Run `uv run python -m bench validate <this dir>` and re-render: it measures how far real-time latency is from the virtual one.
- **Missed = unseen + merged.** An anomaly is missed when it never produced a FIRING. *Unseen*: no tick fell inside it. *Merged*: a tick saw it, but the alert was still firing from an earlier anomaly of the same series, because no tick saw the series recover in between (1163 across poll runs). An operator would see an alert during a merged anomaly, but one raised for something else.
- **Push latency excludes the rest of the scrape.** As specified, push processing is the wall time of the one append that fired. Appends of the same scrape that ran before it are in `queue_p50_ms` / `queue_p99_ms` in results.csv.
- **Poll's query.** `TimeSeriesStore.latest` answers from an inverted label index (the intersection of each matcher pair's series); over all poll runs it is 31% of evaluation time. Each check queries on its own, as a rule in a rule group does, and there is no query cache across checks.
- **The spike measures series creation.** `SeriesRegistry.record` picks a new series id with `max()` over all ids, which is O(N) per new series, so the spike's first second costs up to 0.987 busy s (memory, N=1,000) for push and poll alike. That is a store cost, not a check cost; it was not changed here.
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
| steady memory N=1,000 K=10 poll every 1 s | 3 | 10.1 | 84% | 26 | 1% | 0.0361 | 24% |
| steady memory N=1,000 K=10 poll every 15 s | 3 | 10.1 | 84% | 2.05 | 1% | 0.0122 | 69% |
| steady memory N=1,000 K=10 poll every 60 s | 3 | 10.1 | 84% | 0.639 | 2% | 0.0108 | 79% |
| steady memory N=1,000 K=10 push | 3 | 25 | 4% | 14.8 | 53% | 0.025 | 4% |

Push evaluation cost at K=10 is 14.8 µs per sample with a run-to-run range of 7.9 µs: the effect is NOT clearly larger than the noise (threshold: 3x the range).

## All configurations

| scenario | mode | N | K | model | interval | ticks | anomalies | missed | of which merged | latency p50 | latency p99 | utilization | peak 1 s | eval µs/sample |
|---|---|--:|--:|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| steady | memory | 100 | 1 | push | – | 600 | 120 | 0 (0%) | 0 | 27.1 µs | 69.1 µs | 0.000777 | 0.00199 | 0.468 |
| steady | memory | 100 | 1 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 312 µs | 337 µs | 0.00102 | 0.00622 | 2.86 |
| steady | memory | 100 | 1 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4 s | 14 s | 0.000751 | 0.00593 | 0.206 |
| steady | memory | 100 | 1 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.000736 | 0.00593 | 0.0539 |
| steady | memory | 100 | 10 | push | – | 600 | 120 | 0 (0%) | 0 | 139 µs | 269 µs | 0.00231 | 0.0052 | 15.8 |
| steady | memory | 100 | 10 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 2.63 ms | 2.93 ms | 0.00329 | 0.00839 | 25.6 |
| steady | memory | 100 | 10 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4 s | 14 s | 0.000918 | 0.00611 | 1.88 |
| steady | memory | 100 | 10 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.000785 | 0.00754 | 0.545 |
| steady | memory | 100 | 100 | push | – | 600 | 120 | 0 (0%) | 0 | 1.28 ms | 3.03 ms | 0.018 | 0.0441 | 172 |
| steady | memory | 100 | 100 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 25.9 ms | 31 ms | 0.0261 | 0.0557 | 253 |
| steady | memory | 100 | 100 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4.03 s | 14 s | 0.00262 | 0.0559 | 18.9 |
| steady | memory | 100 | 100 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.00126 | 0.0541 | 5.31 |
| steady | memory | 1,000 | 1 | push | – | 180 | 330 | 0 (0%) | 0 | 26 µs | 67.3 µs | 0.00831 | 0.013 | -7.44 |
| steady | memory | 1,000 | 1 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 2.94 ms | 3.76 ms | 0.0187 | 0.144 | 2.93 |
| steady | memory | 1,000 | 1 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4 s | 14 s | 0.016 | 0.141 | 0.209 |
| steady | memory | 1,000 | 1 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17 s | 54.3 s | 0.0158 | 0.141 | 0.071 |
| steady | memory | 1,000 | 10 | push | – | 180 | 330 | 0 (0%) | 0 | 144 µs | 981 µs | 0.0255 | 0.0539 | 9.75 |
| steady | memory | 1,000 | 10 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 25.9 ms | 27.9 ms | 0.0419 | 0.169 | 26.2 |
| steady | memory | 1,000 | 10 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4.03 s | 14 s | 0.0178 | 0.141 | 2.04 |
| steady | memory | 1,000 | 10 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17 s | 54.4 s | 0.0164 | 0.141 | 0.646 |
| steady | memory | 1,000 | 100 | push | – | 180 | 330 | 0 (0%) | 0 | 1.34 ms | 20.8 ms | 0.196 | 0.495 | 180 |
| steady | memory | 1,000 | 100 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 255 ms | 279 ms | 0.274 | 0.695 | 258 |
| steady | memory | 1,000 | 100 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4.31 s | 14.3 s | 0.0375 | 0.671 | 21.8 |
| steady | memory | 1,000 | 100 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17.3 s | 54.6 s | 0.0233 | 0.794 | 7.56 |
| steady | memory | 10,000 | 1 | push | – | 60 | 1186 | 0 (0%) | 0 | 25 µs | 72.1 µs | 0.092 | 0.164 | 1.75 |
| steady | memory | 10,000 | 1 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 31.1 ms | 34.9 ms | 0.103 | 0.193 | 3.31 |
| steady | memory | 10,000 | 1 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.03 s | 14 s | 0.0739 | 0.204 | 0.44 |
| steady | memory | 10,000 | 1 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.0706 | 0.147 | 0.103 |
| steady | memory | 10,000 | 10 | push | – | 60 | 1186 | 0 (0%) | 0 | 139 µs | 1.6 ms | 0.278 | 0.57 | 20.3 |
| steady | memory | 10,000 | 10 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 321 ms | 538 ms | 0.455 | 0.855 | 38 |
| steady | memory | 10,000 | 10 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.36 s | 14.4 s | 0.111 | 0.826 | 3.61 |
| steady | memory | 10,000 | 10 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.0892 | 0.971 | 1.47 |
| steady | memory | 10,000 | 100 | push | – | 60 | 1186 | 0 (0%) | 0 | 1.45 ms | 148 ms | 2.1 | 6.41 | 202 |
| steady | memory | 10,000 | 100 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 3.94 s | 4.1 s | 4.03 | 8.3 | 395 |
| steady | memory | 10,000 | 100 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 8.03 s | 18.2 s | 0.424 | 8.23 | 34.3 |
| steady | memory | 10,000 | 100 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.215 | 8.14 | 13.4 |
| steady | wal | 100 | 1 | push | – | 120 | 29 | 0 (0%) | 0 | 471 µs | 4.66 ms | 0.0231 | 0.054 | – |
| steady | wal | 100 | 1 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 398 µs | 455 µs | 0.0646 | 0.606 | 3.65 |
| steady | wal | 100 | 1 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.0643 | 0.606 | 0.228 |
| steady | wal | 100 | 1 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.0643 | 0.606 | 0.0739 |
| steady | wal | 100 | 10 | push | – | 120 | 29 | 0 (0%) | 0 | 574 µs | 1.2 ms | 0.0251 | 0.069 | – |
| steady | wal | 100 | 10 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 2.67 ms | 2.86 ms | 0.0669 | 0.609 | 26.4 |
| steady | wal | 100 | 10 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.0645 | 0.609 | 2.14 |
| steady | wal | 100 | 10 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.0644 | 0.606 | 0.787 |
| steady | wal | 100 | 100 | push | – | 120 | 29 | 0 (0%) | 0 | 1.81 ms | 3.64 ms | 0.0607 | 0.341 | – |
| steady | wal | 100 | 100 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 26.2 ms | 29.4 ms | 0.0902 | 0.631 | 259 |
| steady | wal | 100 | 100 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4.03 s | 11 s | 0.0664 | 0.632 | 21.1 |
| steady | wal | 100 | 100 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.0649 | 0.606 | 6.68 |
| steady | wal-batch | 100 | 1 | push | – | 120 | 29 | 0 (0%) | 0 | 1.16 ms | 1.48 ms | 0.00112 | 0.0129 | – |
| steady | wal-batch | 100 | 1 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 334 µs | 398 µs | 0.00177 | 0.0133 | 3.11 |
| steady | wal-batch | 100 | 1 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.00148 | 0.013 | 0.219 |
| steady | wal-batch | 100 | 1 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.00146 | 0.013 | 0.0722 |
| steady | wal-batch | 100 | 10 | push | – | 120 | 29 | 0 (0%) | 0 | 2.79 ms | 10.4 ms | 0.00292 | 0.0228 | – |
| steady | wal-batch | 100 | 10 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 2.67 ms | 2.8 ms | 0.00407 | 0.0155 | 26.1 |
| steady | wal-batch | 100 | 10 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.00167 | 0.0139 | 2.1 |
| steady | wal-batch | 100 | 10 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.00152 | 0.013 | 0.677 |
| steady | wal-batch | 100 | 100 | push | – | 120 | 29 | 0 (0%) | 0 | 19.2 ms | 25.3 ms | 0.0186 | 0.045 | – |
| steady | wal-batch | 100 | 100 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 26.8 ms | 30.5 ms | 0.0276 | 0.0566 | 261 |
| steady | wal-batch | 100 | 100 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4.03 s | 11 s | 0.00353 | 0.0553 | 20.7 |
| steady | wal-batch | 100 | 100 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.00211 | 0.0538 | 6.57 |
| steady | wal-batch | 1,000 | 1 | push | – | 120 | 193 | 0 (0%) | 0 | 8.48 ms | 16.2 ms | 0.0087 | 0.0229 | – |
| steady | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 2.91 ms | 3.63 ms | 0.025 | 0.151 | 2.92 |
| steady | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3 s | 14 s | 0.0223 | 0.147 | 0.212 |
| steady | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8 s | 27.8 s | 0.0222 | 0.147 | 0.0674 |
| steady | wal-batch | 1,000 | 10 | push | – | 120 | 193 | 0 (0%) | 0 | 25.3 ms | 38.4 ms | 0.0259 | 0.0541 | – |
| steady | wal-batch | 1,000 | 10 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 25.9 ms | 41.4 ms | 0.0484 | 0.174 | 26.3 |
| steady | wal-batch | 1,000 | 10 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3.03 s | 14 s | 0.0242 | 0.147 | 2.07 |
| steady | wal-batch | 1,000 | 10 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8.03 s | 27.8 s | 0.0228 | 0.147 | 0.683 |
| steady | wal-batch | 1,000 | 100 | push | – | 120 | 193 | 0 (0%) | 0 | 182 ms | 252 ms | 0.185 | 0.46 | – |
| steady | wal-batch | 1,000 | 100 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 253 ms | 271 ms | 0.278 | 0.617 | 256 |
| steady | wal-batch | 1,000 | 100 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3.31 s | 14.3 s | 0.0451 | 0.64 | 23 |
| steady | wal-batch | 1,000 | 100 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8.27 s | 28.1 s | 0.0305 | 0.747 | 8.39 |
| steady | wal-batch | 10,000 | 1 | push | – | 60 | 1186 | 0 (0%) | 0 | 98.8 ms | 259 ms | 0.126 | 0.274 | – |
| steady | wal-batch | 10,000 | 1 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 30.8 ms | 97.9 ms | 0.144 | 0.295 | 3.76 |
| steady | wal-batch | 10,000 | 1 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.03 s | 14 s | 0.109 | 0.264 | 0.267 |
| steady | wal-batch | 10,000 | 1 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.108 | 0.264 | 0.158 |
| steady | wal-batch | 10,000 | 10 | push | – | 60 | 1186 | 0 (0%) | 0 | 283 ms | 577 ms | 0.324 | 0.664 | – |
| steady | wal-batch | 10,000 | 10 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 345 ms | 608 ms | 0.536 | 0.86 | 41.5 |
| steady | wal-batch | 10,000 | 10 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.35 s | 14.6 s | 0.157 | 1 | 3.65 |
| steady | wal-batch | 10,000 | 10 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.136 | 1.05 | 1.57 |
| steady | wal-batch | 10,000 | 100 | push | – | 60 | 1186 | 0 (0%) | 0 | 2 s | 2.67 s | 2.18 | 6.31 | – |
| steady | wal-batch | 10,000 | 100 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 4.25 s | 4.41 s | 4.34 | 8.97 | 423 |
| steady | wal-batch | 10,000 | 100 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 8.29 s | 18.5 s | 0.465 | 8.2 | 35.5 |
| steady | wal-batch | 10,000 | 100 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.247 | 8.31 | 13.7 |
| spike | memory | 100 | 1 | push | – | 600 | 117 | 0 (0%) | 0 | 24.4 µs | 87 µs | 0.00113 | 0.014 | -3.31 |
| spike | memory | 100 | 1 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 2.57 ms | 2.93 ms | 0.00344 | 0.0313 | 12.6 |
| spike | memory | 100 | 1 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5 s | 14 s | 0.00175 | 0.0283 | 0.975 |
| spike | memory | 100 | 1 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14 s | 58 s | 0.00166 | 0.0283 | 0.341 |
| spike | memory | 100 | 10 | push | – | 600 | 117 | 0 (0%) | 0 | 139 µs | 213 µs | 0.00344 | 0.0499 | 12.6 |
| spike | memory | 100 | 10 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 25 ms | 26.6 ms | 0.0194 | 0.0644 | 123 |
| spike | memory | 100 | 10 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5.03 s | 14 s | 0.00283 | 0.0767 | 8.43 |
| spike | memory | 100 | 10 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14 s | 58 s | 0.00198 | 0.0797 | 2.53 |
| spike | memory | 100 | 100 | push | – | 600 | 117 | 0 (0%) | 0 | 1.34 ms | 6.21 ms | 0.0271 | 0.47 | 176 |
| spike | memory | 100 | 100 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 249 ms | 262 ms | 0.178 | 0.62 | 1.21e+03 |
| spike | memory | 100 | 100 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5.27 s | 14.3 s | 0.0139 | 0.637 | 85 |
| spike | memory | 100 | 100 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14.3 s | 58.3 s | 0.00506 | 0.656 | 23.8 |
| spike | memory | 1,000 | 1 | push | – | 180 | 350 | 0 (0%) | 0 | 28.9 µs | 92.9 µs | 0.0231 | 0.135 | 2.24 |
| spike | memory | 1,000 | 1 | poll | 1 s | 180 | 350 | 0 (0%) | 0 | 2.91 ms | 189 ms | 0.0401 | 0.256 | 9.07 |
| spike | memory | 1,000 | 1 | poll | 15 s | 12 | 350 | 174 (50%) | 17 | 5 s | 14 s | 0.019 | 0.197 | 0.635 |
| spike | memory | 1,000 | 1 | poll | 60 s | 3 | 350 | 286 (82%) | 5 | 13.6 s | 54.4 s | 0.018 | 0.198 | 0.211 |
| spike | memory | 1,000 | 10 | push | – | 180 | 350 | 0 (0%) | 0 | 151 µs | 2 ms | 0.0685 | 0.652 | 20.4 |
| spike | memory | 1,000 | 10 | poll | 1 s | 180 | 350 | 0 (0%) | 0 | 27.9 ms | 484 ms | 0.265 | 0.911 | 98.9 |
| spike | memory | 1,000 | 10 | poll | 15 s | 12 | 350 | 174 (50%) | 17 | 5.03 s | 14.5 s | 0.0376 | 0.832 | 8.06 |
| spike | memory | 1,000 | 10 | poll | 60 s | 3 | 350 | 286 (82%) | 5 | 14.3 s | 55.2 s | 0.0242 | 0.987 | 2.69 |
| spike | wal | 100 | 1 | push | – | 120 | 30 | 0 (0%) | 0 | 432 µs | 517 µs | 0.0851 | 0.446 | – |
| spike | wal | 100 | 1 | poll | 1 s | 120 | 30 | 0 (0%) | 0 | 3.04 ms | 3.43 ms | 0.0839 | 0.504 | 6.72 |
| spike | wal | 100 | 1 | poll | 15 s | 8 | 30 | 15 (50%) | 4 | 3 s | 12.6 s | 0.0819 | 0.501 | 0.488 |
| spike | wal | 100 | 1 | poll | 60 s | 2 | 30 | 25 (83%) | 0 | 6.01 s | 23.6 s | 0.0817 | 0.501 | 0.158 |
| spike | wal-batch | 100 | 1 | push | – | 120 | 30 | 0 (0%) | 0 | 1.16 ms | 8.24 ms | 0.00273 | 0.0146 | – |
| spike | wal-batch | 100 | 1 | poll | 1 s | 120 | 30 | 0 (0%) | 0 | 2.49 ms | 2.78 ms | 0.004 | 0.0146 | 5.68 |
| spike | wal-batch | 100 | 1 | poll | 15 s | 8 | 30 | 15 (50%) | 4 | 3 s | 12.6 s | 0.0023 | 0.0107 | 0.438 |
| spike | wal-batch | 100 | 1 | poll | 60 s | 2 | 30 | 25 (83%) | 0 | 6.01 s | 23.6 s | 0.00221 | 0.0112 | 0.151 |
| spike | wal-batch | 1,000 | 1 | push | – | 120 | 265 | 0 (0%) | 0 | 8.75 ms | 189 ms | 0.0372 | 0.209 | – |
| spike | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 265 | 0 (0%) | 0 | 29.6 ms | 87.8 ms | 0.0553 | 0.222 | 7.88 |
| spike | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 265 | 153 (58%) | 16 | 3.05 s | 14.1 s | 0.0314 | 0.191 | 0.532 |
| spike | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 265 | 234 (88%) | 0 | 7.07 s | 29.1 s | 0.0303 | 0.191 | 0.191 |
| storm | memory | 100 | 1 | push | – | 600 | 183 | 0 (0%) | 0 | 23.2 µs | 72.3 µs | 0.000775 | 0.00252 | -0.0999 |
| storm | memory | 100 | 1 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 314 µs | 614 µs | 0.00108 | 0.0327 | 2.96 |
| storm | memory | 100 | 1 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8 s | 13 s | 0.000807 | 0.0324 | 0.22 |
| storm | memory | 100 | 1 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.3 s | 0.000791 | 0.0324 | 0.0549 |
| storm | memory | 100 | 10 | push | – | 600 | 183 | 0 (0%) | 0 | 136 µs | 213 µs | 0.00232 | 0.0075 | 15.4 |
| storm | memory | 100 | 10 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 2.7 ms | 8.28 ms | 0.00342 | 0.0349 | 26.3 |
| storm | memory | 100 | 10 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8.01 s | 13 s | 0.000988 | 0.0324 | 2.03 |
| storm | memory | 100 | 10 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.3 s | 0.000838 | 0.0324 | 0.532 |
| storm | memory | 100 | 100 | push | – | 600 | 183 | 0 (0%) | 0 | 1.31 ms | 4.43 ms | 0.0189 | 0.0714 | 181 |
| storm | memory | 100 | 100 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 26.8 ms | 58.7 ms | 0.0268 | 0.0623 | 260 |
| storm | memory | 100 | 100 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8.07 s | 13 s | 0.00287 | 0.0682 | 20.9 |
| storm | memory | 100 | 100 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.3 s | 0.00134 | 0.0549 | 5.5 |
| storm | memory | 1,000 | 1 | push | – | 180 | 774 | 0 (0%) | 0 | 19.5 µs | 49.4 µs | 0.00808 | 0.0148 | -9.27 |
| storm | memory | 1,000 | 1 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 6.18 ms | 6.18 ms | 0.0204 | 0.0564 | 3.06 |
| storm | memory | 1,000 | 1 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8.01 s | 13 s | 0.0176 | 0.0533 | 0.244 |
| storm | memory | 1,000 | 1 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.5 s | 50.2 s | 0.0174 | 0.0533 | 0.0701 |
| storm | memory | 1,000 | 10 | push | – | 180 | 774 | 0 (0%) | 0 | 114 µs | 606 µs | 0.0261 | 0.0782 | 8.71 |
| storm | memory | 1,000 | 10 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 106 ms | 106 ms | 0.0445 | 0.134 | 27.1 |
| storm | memory | 1,000 | 10 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8.06 s | 13.1 s | 0.0199 | 0.107 | 2.59 |
| storm | memory | 1,000 | 10 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.5 s | 50.2 s | 0.018 | 0.0625 | 0.623 |
| storm | memory | 1,000 | 100 | push | – | 180 | 774 | 0 (0%) | 0 | 1.11 ms | 20.4 ms | 0.202 | 0.841 | 185 |
| storm | memory | 1,000 | 100 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 787 ms | 787 ms | 0.286 | 0.815 | 269 |
| storm | memory | 1,000 | 100 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8.64 s | 13.5 s | 0.0432 | 0.685 | 25.9 |
| storm | memory | 1,000 | 100 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.8 s | 50.5 s | 0.0247 | 0.775 | 7.36 |
| storm | memory | 10,000 | 1 | push | – | 60 | 5871 | 0 (0%) | 0 | 20 µs | 52.5 µs | 0.0962 | 0.2 | 2.39 |
| storm | memory | 10,000 | 1 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 64.5 ms | 64.5 ms | 0.114 | 0.277 | 3.87 |
| storm | memory | 10,000 | 1 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 8.06 s | 8.06 s | 0.0785 | 0.246 | 0.327 |
| storm | memory | 10,000 | 1 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.0763 | 0.246 | 0.107 |
| storm | memory | 10,000 | 10 | push | – | 60 | 5871 | 0 (0%) | 0 | 114 µs | 304 µs | 0.318 | 1.1 | 24.6 |
| storm | memory | 10,000 | 10 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 952 ms | 952 ms | 0.506 | 1.03 | 43.4 |
| storm | memory | 10,000 | 10 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 8.66 s | 8.66 s | 0.112 | 0.862 | 3.92 |
| storm | memory | 10,000 | 10 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.0891 | 1.09 | 1.68 |
| storm | memory | 10,000 | 100 | push | – | 60 | 5871 | 0 (0%) | 0 | 1.12 ms | 17.5 ms | 2.51 | 9.4 | 244 |
| storm | memory | 10,000 | 100 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 7.79 s | 7.79 s | 4.56 | 9.46 | 450 |
| storm | memory | 10,000 | 100 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 15.6 s | 15.6 s | 0.49 | 9.19 | 42.2 |
| storm | memory | 10,000 | 100 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.199 | 7.96 | 13.1 |
| storm | wal | 100 | 1 | push | – | 120 | 69 | 0 (0%) | 0 | 392 µs | 609 µs | 0.0263 | 0.105 | – |
| storm | wal | 100 | 1 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 722 µs | 722 µs | 0.0241 | 0.0605 | 3.86 |
| storm | wal | 100 | 1 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | 12.2 s | 0.0238 | 0.0602 | 0.296 |
| storm | wal | 100 | 1 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.0237 | 0.0602 | 0.0733 |
| storm | wal | 100 | 10 | push | – | 120 | 69 | 0 (0%) | 0 | 504 µs | 4.78 ms | 0.0269 | 0.0843 | – |
| storm | wal | 100 | 10 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 5.74 ms | 5.74 ms | 0.0264 | 0.0626 | 26.5 |
| storm | wal | 100 | 10 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8.01 s | 12.2 s | 0.024 | 0.0602 | 2.6 |
| storm | wal | 100 | 10 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.0238 | 0.0602 | 0.663 |
| storm | wal | 100 | 100 | push | – | 120 | 69 | 0 (0%) | 0 | 1.65 ms | 9.83 ms | 0.057 | 0.249 | – |
| storm | wal | 100 | 100 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 57.5 ms | 57.5 ms | 0.0501 | 0.0849 | 264 |
| storm | wal | 100 | 100 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8.06 s | 12.2 s | 0.0263 | 0.0825 | 25.8 |
| storm | wal | 100 | 100 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.0244 | 0.0724 | 6.42 |
| storm | wal-batch | 100 | 1 | push | – | 120 | 69 | 0 (0%) | 0 | 1.56 ms | 2.47 ms | 0.00104 | 0.00281 | – |
| storm | wal-batch | 100 | 1 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 610 µs | 610 µs | 0.00111 | 0.00948 | 2.68 |
| storm | wal-batch | 100 | 1 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | 12.2 s | 0.000868 | 0.00922 | 0.28 |
| storm | wal-batch | 100 | 1 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.000846 | 0.00922 | 0.0656 |
| storm | wal-batch | 1,000 | 1 | push | – | 120 | 685 | 0 (0%) | 0 | 14.1 ms | 14.1 ms | 0.00883 | 0.0293 | – |
| storm | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 685 | 0 (0%) | 0 | 6.3 ms | 6.3 ms | 0.00949 | 0.0278 | 2.84 |
| storm | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 685 | 106 (15%) | 12 | 8.01 s | 12 s | 0.00691 | 0.028 | 0.265 |
| storm | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 685 | 671 (98%) | 0 | 4.5 s | 22.5 s | 0.00672 | 0.0278 | 0.0746 |
| mixed | memory | 1,000 | 10 | push | – | 180 | 340 | 0 (0%) | 0 | 29.7 µs | 73.5 µs | 0.0093 | 0.0233 | 2.41 |
| mixed | memory | 1,000 | 10 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 3.03 ms | 3.62 ms | 0.00984 | 0.0163 | 3.07 |
| mixed | memory | 1,000 | 10 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5 s | 14 s | 0.007 | 0.016 | 0.238 |
| mixed | memory | 1,000 | 10 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | 54.3 s | 0.00685 | 0.0176 | 0.0832 |
| mixed | memory | 1,000 | 100 | push | – | 180 | 340 | 0 (0%) | 0 | 44.2 µs | 82.4 µs | 0.0117 | 0.108 | 4.84 |
| mixed | memory | 1,000 | 100 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 6.35 ms | 7.13 ms | 0.0133 | 0.0223 | 6.41 |
| mixed | memory | 1,000 | 100 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5.01 s | 14 s | 0.00738 | 0.0232 | 0.488 |
| mixed | memory | 1,000 | 100 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | 54.3 s | 0.00703 | 0.0218 | 0.146 |
| mixed | memory | 1,000 | 1000 | push | – | 180 | 340 | 0 (0%) | 0 | 174 µs | 280 µs | 0.0442 | 0.98 | 37.3 |
| mixed | memory | 1,000 | 1000 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 46 ms | 54.2 ms | 0.0547 | 0.112 | 46.3 |
| mixed | memory | 1,000 | 1000 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5.05 s | 14 s | 0.0119 | 0.0976 | 3.46 |
| mixed | memory | 1,000 | 1000 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23.1 s | 54.4 s | 0.00948 | 0.0971 | 1.03 |
| mixed | memory | 10,000 | 10 | push | – | 60 | 1192 | 0 (0%) | 0 | 27.5 µs | 68.5 µs | 0.104 | 0.259 | 2.4 |
| mixed | memory | 10,000 | 10 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 36.1 ms | 42.3 ms | 0.121 | 0.341 | 4.4 |
| mixed | memory | 10,000 | 10 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.04 s | 14 s | 0.0826 | 0.305 | 0.554 |
| mixed | memory | 10,000 | 10 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.0783 | 0.265 | 0.122 |
| mixed | memory | 10,000 | 100 | push | – | 60 | 1192 | 0 (0%) | 0 | 44.8 µs | 128 µs | 0.139 | 1.08 | 5.98 |
| mixed | memory | 10,000 | 100 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 71.4 ms | 284 ms | 0.159 | 0.375 | 7.97 |
| mixed | memory | 10,000 | 100 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.07 s | 14.1 s | 0.0877 | 0.351 | 0.812 |
| mixed | memory | 10,000 | 100 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.0819 | 0.261 | 0.226 |
| mixed | memory | 10,000 | 1000 | push | – | 60 | 1192 | 0 (0%) | 0 | 181 µs | 3.53 ms | 0.586 | 10.3 | 50.6 |
| mixed | memory | 10,000 | 1000 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 547 ms | 933 ms | 0.718 | 1.32 | 57.9 |
| mixed | memory | 10,000 | 1000 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.59 s | 15.1 s | 0.201 | 1.5 | 6.18 |
| mixed | memory | 10,000 | 1000 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.165 | 1.64 | 2.57 |

Columns are described in `bench/run.py`; every row is in results.csv, per-second data for spike and storm in timeline.csv.
