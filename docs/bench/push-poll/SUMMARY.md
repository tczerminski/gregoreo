# gregoreo benchmark: checks in the write path (push) vs polling (poll)

- commit `45b8fe8`, SYNC_METHOD `fdatasync`, Python 3.13.13 (CPython)
- AMD EPYC 9V74 80-Core Processor, 4 CPUs, Linux 7.0.0-1020-azure
- preset `full`, seed 42, started 2026-12-10T09:56:11.941732+00:00, ran 2005.1 s

Data time is virtual: the workload advances a simulated clock and nothing sleeps. Latency is data-time delay plus measured processing wall time; utilization is processing wall time per second of data time (above 1.0 the system cannot keep up in real time). Both models run the same `ThresholdCheck` (for_duration=0) over the same seeded data; `tests/test_bench.py` checks that polling at the scrape interval makes exactly push's decisions.

**Poll here is a model of when a poller looks, not of what it costs.** It runs in the same process and queries the store with a function call: no rule engine process, no HTTP, no query parsing or serialization, no TSDB work. Use it for latency and misses; the cost of real polling (VictoriaMetrics + vmalert as their own processes) is measured by `python -m bench stack`, see STACK.md there.

## Charts

### Push fires 10.3 µs after the anomalous sample is written; polling every 60 s fires 20 s after it at the median

![Push fires 10.3 µs after the anomalous sample is written; polling every 60 s fires 20 s after it at the median](charts/latency.svg)

### With 1,000 varied checks a series matches 13 of them, so push pays 43.4 µs per sample for 1,000 checks

![With 1,000 varied checks a series matches 13 of them, so push pays 43.4 µs per sample for 1,000 checks](charts/mixed.svg)

### A spike is expensive because of new series, not checks: creating 9,000 series takes 0.55 busy s without any checks, 0.85 s with push's K=10

![A spike is expensive because of new series, not checks: creating 9,000 series takes 0.55 busy s without any checks, 0.85 s with push's K=10](charts/timeline-spike.svg)

### A storm of 500 alerts at once barely registers: push's second goes from 0.022 to 0.033 busy s

![A storm of 500 alerts at once barely registers: push's second goes from 0.022 to 0.033 busy s](charts/timeline-storm.svg)

### Polling every 60 s never fires for 91% of the anomalies shorter than 60 s: 82% fall between ticks, 9% merge into an alert still on from an earlier one. Push missed 0 of 120.

![Polling every 60 s never fires for 91% of the anomalies shorter than 60 s: 82% fall between ticks, 9% merge into an alert still on from an earlier one. Push missed 0 of 120.](charts/missed.svg)

### A WAL append is 91% waiting for the disk: 222 µs of 243 µs per sample is the sync (fdatasync); in memory the whole append takes 6.75 µs

![A WAL append is 91% waiting for the disk: 222 µs of 243 µs per sample is the sync (fdatasync); in memory the whole append takes 6.75 µs](charts/wal.svg)

### Syncing once per scrape cuts a WAL append from 243 µs to 9.77 µs per sample at N=100 and 11.2 µs at N=10,000; push then fires 89.3 ms after the sample, once its scrape is on disk

![Syncing once per scrape cuts a WAL append from 243 µs to 9.77 µs per sample at N=100 and 11.2 µs at N=10,000; push then fires 89.3 ms after the sample, once its scrape is on disk](charts/group-commit.svg)

## Caveats: read before quoting a number

- **Virtual clock not validated in this run.** Run `uv run python -m bench validate <this dir>` and re-render: it measures how far real-time latency is from the virtual one.
- **Missed = unseen + merged.** An anomaly is missed when it never produced a FIRING. *Unseen*: no tick fell inside it. *Merged*: a tick saw it, but the alert was still firing from an earlier anomaly of the same series, because no tick saw the series recover in between (1163 across poll runs). An operator would see an alert during a merged anomaly, but one raised for something else.
- **Push latency excludes the rest of the scrape.** As specified, push processing is the wall time of the one append that fired. Appends of the same scrape that ran before it are in `queue_p50_ms` / `queue_p99_ms` in results.csv.
- **Poll's query.** `TimeSeriesStore.latest` answers from an inverted label index (the intersection of each matcher pair's series); over all poll runs it is 28% of evaluation time. Each check queries on its own, as a rule in a rule group does, and there is no query cache across checks.
- **The spike measures series creation.** `SeriesRegistry.record` picks a new series id with `max()` over all ids, which is O(N) per new series, so the spike's first second costs up to 1.03 busy s (wal, N=100) for push and poll alike. That is a store cost, not a check cost; it was not changed here.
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
| steady memory N=1,000 K=10 poll every 1 s | 3 | 7.07 | 36% | 25.1 | 4% | 0.0322 | 6% |
| steady memory N=1,000 K=10 poll every 15 s | 3 | 7.07 | 36% | 1.79 | 6% | 0.00886 | 28% |
| steady memory N=1,000 K=10 poll every 60 s | 3 | 7.07 | 36% | 0.509 | 4% | 0.00758 | 34% |
| steady memory N=1,000 K=10 push | 3 | 22.7 | 3% | 15.7 | 21% | 0.0227 | 3% |

Push evaluation cost at K=10 is 15.7 µs per sample with a run-to-run range of 3.3 µs: the effect is larger than the noise (threshold: 3x the range).

## All configurations

| scenario | mode | N | K | model | interval | ticks | anomalies | missed | of which merged | latency p50 | latency p99 | utilization | peak 1 s | eval µs/sample |
|---|---|--:|--:|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| steady | memory | 100 | 1 | push | – | 600 | 120 | 0 (0%) | 0 | 10.3 µs | 19 µs | 0.000675 | 0.0018 | 0.865 |
| steady | memory | 100 | 1 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 253 µs | 273 µs | 0.000843 | 0.00378 | 2.54 |
| steady | memory | 100 | 1 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4 s | 14 s | 0.000605 | 0.00353 | 0.171 |
| steady | memory | 100 | 1 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.000593 | 0.00353 | 0.0446 |
| steady | memory | 100 | 10 | push | – | 600 | 120 | 0 (0%) | 0 | 37.7 µs | 59.6 µs | 0.00209 | 0.00363 | 15.1 |
| steady | memory | 100 | 10 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 2.45 ms | 2.61 ms | 0.00304 | 0.00597 | 24.5 |
| steady | memory | 100 | 10 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4 s | 14 s | 0.000754 | 0.00457 | 1.66 |
| steady | memory | 100 | 10 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.000631 | 0.00444 | 0.431 |
| steady | memory | 100 | 100 | push | – | 600 | 120 | 0 (0%) | 0 | 346 µs | 1.07 ms | 0.0165 | 0.0276 | 159 |
| steady | memory | 100 | 100 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 24.1 ms | 26 ms | 0.0247 | 0.0383 | 241 |
| steady | memory | 100 | 100 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4.02 s | 14 s | 0.00224 | 0.0401 | 16.5 |
| steady | memory | 100 | 100 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.00103 | 0.039 | 4.44 |
| steady | memory | 1,000 | 1 | push | – | 180 | 330 | 0 (0%) | 0 | 10.7 µs | 17.9 µs | 0.00699 | 0.015 | -1.66 |
| steady | memory | 1,000 | 1 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 2.53 ms | 2.91 ms | 0.0112 | 0.0651 | 2.56 |
| steady | memory | 1,000 | 1 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4 s | 14 s | 0.00883 | 0.0624 | 0.174 |
| steady | memory | 1,000 | 1 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17 s | 54.3 s | 0.00871 | 0.0624 | 0.0501 |
| steady | memory | 1,000 | 10 | push | – | 180 | 330 | 0 (0%) | 0 | 41.4 µs | 61.3 µs | 0.0224 | 0.0416 | 13.7 |
| steady | memory | 1,000 | 10 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 24.2 ms | 27 ms | 0.0332 | 0.0871 | 24.5 |
| steady | memory | 1,000 | 10 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4.02 s | 14 s | 0.0104 | 0.0624 | 1.73 |
| steady | memory | 1,000 | 10 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17 s | 54.3 s | 0.00916 | 0.0624 | 0.504 |
| steady | memory | 1,000 | 100 | push | – | 180 | 330 | 0 (0%) | 0 | 358 µs | 5.76 ms | 0.172 | 0.288 | 163 |
| steady | memory | 1,000 | 100 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 243 ms | 269 ms | 0.254 | 0.398 | 246 |
| steady | memory | 1,000 | 100 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4.25 s | 14.2 s | 0.0264 | 0.393 | 17.7 |
| steady | memory | 1,000 | 100 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17.3 s | 54.6 s | 0.0139 | 0.432 | 5.25 |
| steady | memory | 10,000 | 1 | push | – | 60 | 1186 | 0 (0%) | 0 | 11.3 µs | 19.4 µs | 0.0885 | 0.598 | 2.13 |
| steady | memory | 10,000 | 1 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 26.3 ms | 85.9 ms | 0.0956 | 0.6 | 2.91 |
| steady | memory | 10,000 | 1 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.03 s | 14 s | 0.0685 | 0.599 | 0.202 |
| steady | memory | 10,000 | 1 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.0672 | 0.6 | 0.073 |
| steady | memory | 10,000 | 10 | push | – | 60 | 1186 | 0 (0%) | 0 | 42.2 µs | 63.1 µs | 0.252 | 0.851 | 18.5 |
| steady | memory | 10,000 | 10 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 275 ms | 399 ms | 0.375 | 0.989 | 30.4 |
| steady | memory | 10,000 | 10 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.27 s | 14.4 s | 0.0939 | 1.02 | 2.34 |
| steady | memory | 10,000 | 10 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.0787 | 1.04 | 0.82 |
| steady | memory | 10,000 | 100 | push | – | 60 | 1186 | 0 (0%) | 0 | 382 µs | 8.07 ms | 1.83 | 3.94 | 176 |
| steady | memory | 10,000 | 100 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 3.35 s | 4.26 s | 3.46 | 5.52 | 340 |
| steady | memory | 10,000 | 100 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 7.02 s | 17.4 s | 0.319 | 5.96 | 25.2 |
| steady | memory | 10,000 | 100 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.152 | 5.62 | 8.44 |
| steady | wal | 100 | 1 | push | – | 120 | 29 | 0 (0%) | 0 | 423 µs | 603 µs | 0.0243 | 0.0892 | – |
| steady | wal | 100 | 1 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 299 µs | 356 µs | 0.0334 | 0.227 | 3.01 |
| steady | wal | 100 | 1 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.0332 | 0.226 | 0.186 |
| steady | wal | 100 | 1 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.0332 | 0.226 | 0.0568 |
| steady | wal | 100 | 10 | push | – | 120 | 29 | 0 (0%) | 0 | 429 µs | 581 µs | 0.0296 | 0.182 | – |
| steady | wal | 100 | 10 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 2.5 ms | 2.6 ms | 0.0356 | 0.229 | 25 |
| steady | wal | 100 | 10 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.0333 | 0.226 | 1.78 |
| steady | wal | 100 | 10 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.0332 | 0.226 | 0.514 |
| steady | wal | 100 | 100 | push | – | 120 | 29 | 0 (0%) | 0 | 772 µs | 1.45 ms | 0.0642 | 0.254 | – |
| steady | wal | 100 | 100 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 24.6 ms | 25 ms | 0.0577 | 0.252 | 246 |
| steady | wal | 100 | 100 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4.03 s | 11 s | 0.035 | 0.226 | 18.1 |
| steady | wal | 100 | 100 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.0337 | 0.226 | 5.2 |
| steady | wal-batch | 100 | 1 | push | – | 120 | 29 | 0 (0%) | 0 | 1.03 ms | 2.39 ms | 0.000977 | 0.00266 | – |
| steady | wal-batch | 100 | 1 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 258 µs | 284 µs | 0.00207 | 0.0576 | 2.65 |
| steady | wal-batch | 100 | 1 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.00182 | 0.0573 | 0.184 |
| steady | wal-batch | 100 | 1 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.00181 | 0.0573 | 0.0527 |
| steady | wal-batch | 100 | 10 | push | – | 120 | 29 | 0 (0%) | 0 | 2.4 ms | 3.76 ms | 0.0023 | 0.00376 | – |
| steady | wal-batch | 100 | 10 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 2.44 ms | 2.56 ms | 0.00424 | 0.0597 | 24.4 |
| steady | wal-batch | 100 | 10 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.00198 | 0.0573 | 1.79 |
| steady | wal-batch | 100 | 10 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.00185 | 0.0573 | 0.517 |
| steady | wal-batch | 100 | 100 | push | – | 120 | 29 | 0 (0%) | 0 | 16.3 ms | 25.8 ms | 0.017 | 0.047 | – |
| steady | wal-batch | 100 | 100 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 24.2 ms | 25 ms | 0.0261 | 0.081 | 243 |
| steady | wal-batch | 100 | 100 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4.02 s | 11 s | 0.00358 | 0.0573 | 17.8 |
| steady | wal-batch | 100 | 100 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.00231 | 0.0573 | 5.1 |
| steady | wal-batch | 1,000 | 1 | push | – | 120 | 193 | 0 (0%) | 0 | 7.1 ms | 13.9 ms | 0.00814 | 0.0507 | – |
| steady | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 2.5 ms | 2.92 ms | 0.016 | 0.0969 | 2.54 |
| steady | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3 s | 14 s | 0.0137 | 0.0943 | 0.176 |
| steady | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8 s | 27.8 s | 0.0135 | 0.0943 | 0.0532 |
| steady | wal-batch | 1,000 | 10 | push | – | 120 | 193 | 0 (0%) | 0 | 21.3 ms | 45.3 ms | 0.0241 | 0.126 | – |
| steady | wal-batch | 1,000 | 10 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 24.4 ms | 25.6 ms | 0.0381 | 0.118 | 24.6 |
| steady | wal-batch | 1,000 | 10 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3.02 s | 14 s | 0.0152 | 0.0943 | 1.76 |
| steady | wal-batch | 1,000 | 10 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8.02 s | 27.8 s | 0.014 | 0.0943 | 0.537 |
| steady | wal-batch | 1,000 | 100 | push | – | 120 | 193 | 0 (0%) | 0 | 159 ms | 230 ms | 0.164 | 0.335 | – |
| steady | wal-batch | 1,000 | 100 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 239 ms | 245 ms | 0.255 | 0.391 | 242 |
| steady | wal-batch | 1,000 | 100 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3.25 s | 14.3 s | 0.0312 | 0.393 | 17.8 |
| steady | wal-batch | 1,000 | 100 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8.25 s | 28.1 s | 0.0189 | 0.417 | 5.47 |
| steady | wal-batch | 10,000 | 1 | push | – | 60 | 1186 | 0 (0%) | 0 | 89.3 ms | 285 ms | 0.112 | 0.353 | – |
| steady | wal-batch | 10,000 | 1 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 28 ms | 132 ms | 0.118 | 0.289 | 3 |
| steady | wal-batch | 10,000 | 1 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.03 s | 14 s | 0.0905 | 0.26 | 0.208 |
| steady | wal-batch | 10,000 | 1 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.0891 | 0.26 | 0.0683 |
| steady | wal-batch | 10,000 | 10 | push | – | 60 | 1186 | 0 (0%) | 0 | 249 ms | 646 ms | 0.305 | 0.767 | – |
| steady | wal-batch | 10,000 | 10 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 290 ms | 545 ms | 0.443 | 0.65 | 33.6 |
| steady | wal-batch | 10,000 | 10 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.28 s | 14.3 s | 0.13 | 0.525 | 2.3 |
| steady | wal-batch | 10,000 | 10 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.115 | 0.576 | 0.791 |
| steady | wal-batch | 10,000 | 100 | push | – | 60 | 1186 | 0 (0%) | 0 | 1.66 s | 2.03 s | 1.76 | 3.29 | – |
| steady | wal-batch | 10,000 | 100 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 3.57 s | 4.38 s | 3.77 | 5.16 | 367 |
| steady | wal-batch | 10,000 | 100 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 7.29 s | 17.7 s | 0.36 | 5.33 | 26.3 |
| steady | wal-batch | 10,000 | 100 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.183 | 5.26 | 8.6 |
| spike | memory | 100 | 1 | push | – | 600 | 117 | 0 (0%) | 0 | 10.3 µs | 22.8 µs | 0.001 | 0.0157 | -1.42 |
| spike | memory | 100 | 1 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 2.43 ms | 2.58 ms | 0.00295 | 0.0192 | 12 |
| spike | memory | 100 | 1 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5 s | 14 s | 0.00133 | 0.0165 | 0.848 |
| spike | memory | 100 | 1 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14 s | 58 s | 0.00124 | 0.0165 | 0.259 |
| spike | memory | 100 | 10 | push | – | 600 | 117 | 0 (0%) | 0 | 38.5 µs | 58.1 µs | 0.00308 | 0.0381 | 12.9 |
| spike | memory | 100 | 10 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 24.1 ms | 25.5 ms | 0.0183 | 0.0494 | 118 |
| spike | memory | 100 | 10 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5.02 s | 14 s | 0.00234 | 0.0427 | 7.8 |
| spike | memory | 100 | 10 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14 s | 58 s | 0.0015 | 0.0446 | 2.03 |
| spike | memory | 100 | 100 | push | – | 600 | 117 | 0 (0%) | 0 | 338 µs | 880 µs | 0.024 | 0.276 | 157 |
| spike | memory | 100 | 100 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 240 ms | 255 ms | 0.172 | 0.384 | 1.18e+03 |
| spike | memory | 100 | 100 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5.25 s | 14.2 s | 0.0127 | 0.435 | 79 |
| spike | memory | 100 | 100 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14.2 s | 58.2 s | 0.00408 | 0.392 | 19.8 |
| spike | memory | 1,000 | 1 | push | – | 180 | 350 | 0 (0%) | 0 | 10.9 µs | 27 µs | 0.0222 | 0.603 | 1.87 |
| spike | memory | 1,000 | 1 | poll | 1 s | 180 | 350 | 0 (0%) | 0 | 2.53 ms | 118 ms | 0.04 | 0.596 | 8.98 |
| spike | memory | 1,000 | 1 | poll | 15 s | 12 | 350 | 174 (50%) | 17 | 5 s | 14 s | 0.0194 | 0.593 | 0.736 |
| spike | memory | 1,000 | 1 | poll | 60 s | 3 | 350 | 286 (82%) | 5 | 13.5 s | 54.4 s | 0.0179 | 0.594 | 0.161 |
| spike | memory | 1,000 | 10 | push | – | 180 | 350 | 0 (0%) | 0 | 40 µs | 64.4 µs | 0.0602 | 0.846 | 17.1 |
| spike | memory | 1,000 | 10 | poll | 1 s | 180 | 350 | 0 (0%) | 0 | 24.7 ms | 427 ms | 0.228 | 0.997 | 84.2 |
| spike | memory | 1,000 | 10 | poll | 15 s | 12 | 350 | 174 (50%) | 17 | 5.03 s | 14.3 s | 0.0321 | 1.01 | 5.82 |
| spike | memory | 1,000 | 10 | poll | 60 s | 3 | 350 | 286 (82%) | 5 | 13.9 s | 54.8 s | 0.0214 | 0.942 | 1.54 |
| spike | wal | 100 | 1 | push | – | 120 | 30 | 0 (0%) | 0 | 387 µs | 3.15 ms | 0.1 | 0.544 | – |
| spike | wal | 100 | 1 | poll | 1 s | 120 | 30 | 0 (0%) | 0 | 2.53 ms | 2.97 ms | 0.111 | 1.03 | 6.03 |
| spike | wal | 100 | 1 | poll | 15 s | 8 | 30 | 15 (50%) | 4 | 3 s | 12.6 s | 0.109 | 1.02 | 0.386 |
| spike | wal | 100 | 1 | poll | 60 s | 2 | 30 | 25 (83%) | 0 | 6 s | 23.6 s | 0.109 | 1.02 | 0.116 |
| spike | wal-batch | 100 | 1 | push | – | 120 | 30 | 0 (0%) | 0 | 1.16 ms | 15.4 ms | 0.00282 | 0.0161 | – |
| spike | wal-batch | 100 | 1 | poll | 1 s | 120 | 30 | 0 (0%) | 0 | 2.38 ms | 2.54 ms | 0.00405 | 0.0181 | 5.35 |
| spike | wal-batch | 100 | 1 | poll | 15 s | 8 | 30 | 15 (50%) | 4 | 3 s | 12.6 s | 0.00244 | 0.0193 | 0.379 |
| spike | wal-batch | 100 | 1 | poll | 60 s | 2 | 30 | 25 (83%) | 0 | 6 s | 23.6 s | 0.00235 | 0.0156 | 0.105 |
| spike | wal-batch | 1,000 | 1 | push | – | 120 | 265 | 0 (0%) | 0 | 7.36 ms | 209 ms | 0.0349 | 0.209 | – |
| spike | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 265 | 0 (0%) | 0 | 26.4 ms | 152 ms | 0.0506 | 0.228 | 6.73 |
| spike | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 265 | 153 (58%) | 16 | 3.04 s | 14 s | 0.0301 | 0.2 | 0.419 |
| spike | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 265 | 234 (88%) | 0 | 7.04 s | 29 s | 0.0292 | 0.2 | 0.118 |
| storm | memory | 100 | 1 | push | – | 600 | 183 | 0 (0%) | 0 | 10.1 µs | 17 µs | 0.000682 | 0.0022 | 0.636 |
| storm | memory | 100 | 1 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 261 µs | 303 µs | 0.000878 | 0.00559 | 2.6 |
| storm | memory | 100 | 1 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8 s | 13 s | 0.000636 | 0.00531 | 0.178 |
| storm | memory | 100 | 1 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.3 s | 0.000623 | 0.00531 | 0.0464 |
| storm | memory | 100 | 10 | push | – | 600 | 183 | 0 (0%) | 0 | 39 µs | 57.4 µs | 0.0021 | 0.00376 | 14.8 |
| storm | memory | 100 | 10 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 2.51 ms | 2.93 ms | 0.00312 | 0.00776 | 25 |
| storm | memory | 100 | 10 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8 s | 13 s | 0.000792 | 0.00531 | 1.74 |
| storm | memory | 100 | 10 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.3 s | 0.000664 | 0.00531 | 0.457 |
| storm | memory | 100 | 100 | push | – | 600 | 183 | 0 (0%) | 0 | 344 µs | 1.05 ms | 0.0169 | 0.0296 | 163 |
| storm | memory | 100 | 100 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 24.8 ms | 30.5 ms | 0.0252 | 0.039 | 246 |
| storm | memory | 100 | 100 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8.03 s | 13 s | 0.00234 | 0.0416 | 17.2 |
| storm | memory | 100 | 100 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.3 s | 0.00107 | 0.0387 | 4.54 |
| storm | memory | 1,000 | 1 | push | – | 180 | 774 | 0 (0%) | 0 | 10.1 µs | 17.3 µs | 0.00706 | 0.0149 | -2.19 |
| storm | memory | 1,000 | 1 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 3.26 ms | 3.26 ms | 0.0118 | 0.0784 | 2.57 |
| storm | memory | 1,000 | 1 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8 s | 13 s | 0.00943 | 0.0758 | 0.176 |
| storm | memory | 1,000 | 1 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.5 s | 50.2 s | 0.0093 | 0.0758 | 0.0486 |
| storm | memory | 1,000 | 10 | push | – | 180 | 774 | 0 (0%) | 0 | 36 µs | 57.8 µs | 0.022 | 0.0394 | 12.7 |
| storm | memory | 1,000 | 10 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 30.3 ms | 30.3 ms | 0.0336 | 0.101 | 24.3 |
| storm | memory | 1,000 | 10 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8.03 s | 13 s | 0.011 | 0.0758 | 1.76 |
| storm | memory | 1,000 | 10 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.5 s | 50.2 s | 0.00973 | 0.0758 | 0.481 |
| storm | memory | 1,000 | 100 | push | – | 180 | 774 | 0 (0%) | 0 | 304 µs | 5.9 ms | 0.173 | 0.286 | 164 |
| storm | memory | 1,000 | 100 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 306 ms | 306 ms | 0.255 | 0.397 | 245 |
| storm | memory | 1,000 | 100 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8.31 s | 13.3 s | 0.0274 | 0.394 | 18.1 |
| storm | memory | 1,000 | 100 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.7 s | 50.4 s | 0.0142 | 0.428 | 5 |
| storm | memory | 10,000 | 1 | push | – | 60 | 5871 | 0 (0%) | 0 | 10.5 µs | 17.7 µs | 0.0902 | 0.59 | 1.56 |
| storm | memory | 10,000 | 1 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 31.9 ms | 31.9 ms | 0.0988 | 0.64 | 2.9 |
| storm | memory | 10,000 | 1 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 8.03 s | 8.03 s | 0.072 | 0.638 | 0.213 |
| storm | memory | 10,000 | 1 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.0706 | 0.638 | 0.0708 |
| storm | memory | 10,000 | 10 | push | – | 60 | 5871 | 0 (0%) | 0 | 37.3 µs | 62.4 µs | 0.26 | 0.855 | 18.5 |
| storm | memory | 10,000 | 10 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 427 ms | 434 ms | 0.453 | 1.07 | 37.2 |
| storm | memory | 10,000 | 10 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 8.68 s | 8.68 s | 0.114 | 1.16 | 3.23 |
| storm | memory | 10,000 | 10 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.0912 | 1.18 | 0.972 |
| storm | memory | 10,000 | 100 | push | – | 60 | 5871 | 0 (0%) | 0 | 303 µs | 1.92 ms | 1.94 | 4.25 | 187 |
| storm | memory | 10,000 | 100 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 4.3 s | 4.66 s | 3.84 | 6.08 | 376 |
| storm | memory | 10,000 | 100 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 12.2 s | 12.2 s | 0.343 | 6.24 | 26.9 |
| storm | memory | 10,000 | 100 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.164 | 5.93 | 8.91 |
| storm | wal | 100 | 1 | push | – | 120 | 69 | 0 (0%) | 0 | 374 µs | 1.56 ms | 0.0468 | 0.841 | – |
| storm | wal | 100 | 1 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 353 µs | 400 µs | 0.0342 | 0.292 | 3.11 |
| storm | wal | 100 | 1 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | 12.2 s | 0.0339 | 0.292 | 0.296 |
| storm | wal | 100 | 1 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.0339 | 0.292 | 0.0645 |
| storm | wal | 100 | 10 | push | – | 120 | 69 | 0 (0%) | 0 | 441 µs | 38.9 ms | 0.0659 | 0.704 | – |
| storm | wal | 100 | 10 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 2.95 ms | 2.95 ms | 0.0364 | 0.295 | 25.2 |
| storm | wal | 100 | 10 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | 12.2 s | 0.0341 | 0.295 | 1.9 |
| storm | wal | 100 | 10 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.0339 | 0.292 | 0.521 |
| storm | wal | 100 | 100 | push | – | 120 | 69 | 0 (0%) | 0 | 729 µs | 1.87 ms | 0.0655 | 0.249 | – |
| storm | wal | 100 | 100 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 29.9 ms | 29.9 ms | 0.0589 | 0.317 | 250 |
| storm | wal | 100 | 100 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8.03 s | 12.2 s | 0.0358 | 0.316 | 19.1 |
| storm | wal | 100 | 100 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.0344 | 0.292 | 5.19 |
| storm | wal-batch | 100 | 1 | push | – | 120 | 69 | 0 (0%) | 0 | 1.11 ms | 1.31 ms | 0.0011 | 0.0083 | – |
| storm | wal-batch | 100 | 1 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 303 µs | 303 µs | 0.00153 | 0.0223 | 2.49 |
| storm | wal-batch | 100 | 1 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | 12.2 s | 0.0013 | 0.022 | 0.186 |
| storm | wal-batch | 100 | 1 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.00129 | 0.022 | 0.0501 |
| storm | wal-batch | 1,000 | 1 | push | – | 120 | 685 | 0 (0%) | 0 | 7.5 ms | 9.78 ms | 0.00794 | 0.0223 | – |
| storm | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 685 | 0 (0%) | 0 | 2.95 ms | 2.95 ms | 0.00796 | 0.0204 | 2.49 |
| storm | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 685 | 106 (15%) | 12 | 8 s | 12 s | 0.00566 | 0.0179 | 0.187 |
| storm | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 685 | 671 (98%) | 0 | 4.5 s | 22.5 s | 0.00553 | 0.0179 | 0.0545 |
| mixed | memory | 1,000 | 10 | push | – | 180 | 340 | 0 (0%) | 0 | 12.2 µs | 24.5 µs | 0.00769 | 0.0248 | 1.85 |
| mixed | memory | 1,000 | 10 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 2.75 ms | 2.93 ms | 0.00837 | 0.0176 | 2.77 |
| mixed | memory | 1,000 | 10 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5 s | 14 s | 0.0058 | 0.0173 | 0.199 |
| mixed | memory | 1,000 | 10 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | 54.3 s | 0.00566 | 0.0174 | 0.0575 |
| mixed | memory | 1,000 | 100 | push | – | 180 | 340 | 0 (0%) | 0 | 23.6 µs | 32.7 µs | 0.00983 | 0.108 | 3.99 |
| mixed | memory | 1,000 | 100 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 5.8 ms | 6.35 ms | 0.0117 | 0.0232 | 5.88 |
| mixed | memory | 1,000 | 100 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5.01 s | 14 s | 0.00626 | 0.0224 | 0.419 |
| mixed | memory | 1,000 | 100 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | 54.3 s | 0.00596 | 0.0223 | 0.117 |
| mixed | memory | 1,000 | 1000 | push | – | 180 | 340 | 0 (0%) | 0 | 145 µs | 186 µs | 0.0374 | 0.949 | 31.6 |
| mixed | memory | 1,000 | 1000 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 43.6 ms | 45.5 ms | 0.0505 | 0.0795 | 44 |
| mixed | memory | 1,000 | 1000 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5.04 s | 14 s | 0.00986 | 0.0969 | 3.34 |
| mixed | memory | 1,000 | 1000 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | 54.4 s | 0.00738 | 0.0805 | 0.863 |
| mixed | memory | 10,000 | 10 | push | – | 60 | 1192 | 0 (0%) | 0 | 12.7 µs | 21.4 µs | 0.0973 | 0.7 | 2.15 |
| mixed | memory | 10,000 | 10 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 30.5 ms | 198 ms | 0.11 | 0.65 | 3.39 |
| mixed | memory | 10,000 | 10 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.03 s | 14 s | 0.0782 | 0.647 | 0.244 |
| mixed | memory | 10,000 | 10 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.0766 | 0.646 | 0.0878 |
| mixed | memory | 10,000 | 100 | push | – | 60 | 1192 | 0 (0%) | 0 | 24.9 µs | 35.1 µs | 0.131 | 1.53 | 5.51 |
| mixed | memory | 10,000 | 100 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 62 ms | 231 ms | 0.144 | 0.69 | 6.84 |
| mixed | memory | 10,000 | 100 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.06 s | 14.1 s | 0.0804 | 0.688 | 0.486 |
| mixed | memory | 10,000 | 100 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.0772 | 0.684 | 0.161 |
| mixed | memory | 10,000 | 1000 | push | – | 60 | 1192 | 0 (0%) | 0 | 148 µs | 202 µs | 0.51 | 10.2 | 43.4 |
| mixed | memory | 10,000 | 1000 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 446 ms | 695 ms | 0.568 | 1.36 | 47.7 |
| mixed | memory | 10,000 | 1000 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.47 s | 14.5 s | 0.126 | 1.27 | 3.5 |
| mixed | memory | 10,000 | 1000 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.105 | 1.43 | 1.4 |

Columns are described in `bench/run.py`; every row is in results.csv, per-second data for spike and storm in timeline.csv.
