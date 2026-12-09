# gregoreo benchmark: checks in the write path (push) vs polling (poll)

- commit `7e8e73a`, SYNC_METHOD `fdatasync`, Python 3.13.13 (CPython)
- AMD EPYC 9V74 80-Core Processor, 4 CPUs, Linux 7.0.0-1020-azure
- preset `full`, seed 42, started 2026-12-09T20:43:56.278905+00:00, ran 2076.1 s

Data time is virtual: the workload advances a simulated clock and nothing sleeps. Latency is data-time delay plus measured processing wall time; utilization is processing wall time per second of data time (above 1.0 the system cannot keep up in real time). Both models run the same `ThresholdCheck` (for_duration=0) over the same seeded data; `tests/test_bench.py` checks that polling at the scrape interval makes exactly push's decisions.

**Poll here is a model of when a poller looks, not of what it costs.** It runs in the same process and queries the store with a function call: no rule engine process, no HTTP, no query parsing or serialization, no TSDB work. Use it for latency and misses; the cost of real polling (VictoriaMetrics + vmalert as their own processes) is measured by `python -m bench stack`, see STACK.md there.

## Charts

### Push fires 8.9 µs after the anomalous sample is written; polling every 60 s fires 20 s after it at the median

![Push fires 8.9 µs after the anomalous sample is written; polling every 60 s fires 20 s after it at the median](charts/latency.svg)

### With 1,000 varied checks a series matches 13 of them, so push pays 44.3 µs per sample for 1,000 checks

![With 1,000 varied checks a series matches 13 of them, so push pays 44.3 µs per sample for 1,000 checks](charts/mixed.svg)

### A spike is expensive because of new series, not checks: creating 9,000 series takes 0.56 busy s without any checks, 0.85 s with push's K=10

![A spike is expensive because of new series, not checks: creating 9,000 series takes 0.56 busy s without any checks, 0.85 s with push's K=10](charts/timeline-spike.svg)

### A storm of 500 alerts at once barely registers: push's second goes from 0.022 to 0.032 busy s

![A storm of 500 alerts at once barely registers: push's second goes from 0.022 to 0.032 busy s](charts/timeline-storm.svg)

### Polling every 60 s never fires for 91% of the anomalies shorter than 60 s: 82% fall between ticks, 9% merge into an alert still on from an earlier one. Push missed 0 of 120.

![Polling every 60 s never fires for 91% of the anomalies shorter than 60 s: 82% fall between ticks, 9% merge into an alert still on from an earlier one. Push missed 0 of 120.](charts/missed.svg)

### A WAL append is 97% waiting for the disk: 750 µs of 774 µs per sample is the sync (fdatasync); in memory the whole append takes 6.67 µs

![A WAL append is 97% waiting for the disk: 750 µs of 774 µs per sample is the sync (fdatasync); in memory the whole append takes 6.67 µs](charts/wal.svg)

### Syncing once per scrape cuts a WAL append from 774 µs to 9.87 µs per sample at N=100 and 13.9 µs at N=10,000; push then fires 101 ms after the sample, once its scrape is on disk

![Syncing once per scrape cuts a WAL append from 774 µs to 9.87 µs per sample at N=100 and 13.9 µs at N=10,000; push then fires 101 ms after the sample, once its scrape is on disk](charts/group-commit.svg)

## Caveats: read before quoting a number

- **Virtual clock not validated in this run.** Run `uv run python -m bench validate <this dir>` and re-render: it measures how far real-time latency is from the virtual one.
- **Missed = unseen + merged.** An anomaly is missed when it never produced a FIRING. *Unseen*: no tick fell inside it. *Merged*: a tick saw it, but the alert was still firing from an earlier anomaly of the same series, because no tick saw the series recover in between (1163 across poll runs). An operator would see an alert during a merged anomaly, but one raised for something else.
- **Push latency excludes the rest of the scrape.** As specified, push processing is the wall time of the one append that fired. Appends of the same scrape that ran before it are in `queue_p50_ms` / `queue_p99_ms` in results.csv.
- **Poll's query.** `TimeSeriesStore.latest` answers from an inverted label index (the intersection of each matcher pair's series); over all poll runs it is 30% of evaluation time. Each check queries on its own, as a rule in a rule group does, and there is no query cache across checks.
- **The spike measures series creation.** `SeriesRegistry.record` picks a new series id with `max()` over all ids, which is O(N) per new series, so the spike's first second costs up to 1.03 busy s (memory, N=1,000) for push and poll alike. That is a store cost, not a check cost; it was not changed here.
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
| steady memory N=1,000 K=10 poll every 1 s | 3 | 7.13 | 34% | 25.1 | 6% | 0.0322 | 3% |
| steady memory N=1,000 K=10 poll every 15 s | 3 | 7.13 | 34% | 1.77 | 6% | 0.0089 | 27% |
| steady memory N=1,000 K=10 poll every 60 s | 3 | 7.13 | 34% | 0.5 | 1% | 0.00763 | 32% |
| steady memory N=1,000 K=10 push | 3 | 22.8 | 3% | 15.7 | 13% | 0.0228 | 3% |

Push evaluation cost at K=10 is 15.7 µs per sample with a run-to-run range of 2 µs: the effect is larger than the noise (threshold: 3x the range).

## All configurations

| scenario | mode | N | K | model | interval | ticks | anomalies | missed | of which merged | latency p50 | latency p99 | utilization | peak 1 s | eval µs/sample |
|---|---|--:|--:|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| steady | memory | 100 | 1 | push | – | 600 | 120 | 0 (0%) | 0 | 8.9 µs | 20.3 µs | 0.000667 | 0.00189 | 0.422 |
| steady | memory | 100 | 1 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 257 µs | 432 µs | 0.000887 | 0.00431 | 2.62 |
| steady | memory | 100 | 1 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4 s | 14 s | 0.000642 | 0.00403 | 0.172 |
| steady | memory | 100 | 1 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.00063 | 0.00403 | 0.0454 |
| steady | memory | 100 | 10 | push | – | 600 | 120 | 0 (0%) | 0 | 34.6 µs | 58.2 µs | 0.00207 | 0.00369 | 14.4 |
| steady | memory | 100 | 10 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 2.46 ms | 3.47 ms | 0.00311 | 0.00642 | 24.8 |
| steady | memory | 100 | 10 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4 s | 14 s | 0.000793 | 0.00518 | 1.68 |
| steady | memory | 100 | 10 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.000668 | 0.00447 | 0.428 |
| steady | memory | 100 | 100 | push | – | 600 | 120 | 0 (0%) | 0 | 317 µs | 938 µs | 0.0166 | 0.0276 | 160 |
| steady | memory | 100 | 100 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 24.1 ms | 27.1 ms | 0.0249 | 0.0382 | 243 |
| steady | memory | 100 | 100 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4.03 s | 14 s | 0.00228 | 0.0402 | 16.5 |
| steady | memory | 100 | 100 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.00107 | 0.0386 | 4.42 |
| steady | memory | 1,000 | 1 | push | – | 180 | 330 | 0 (0%) | 0 | 9.69 µs | 17.2 µs | 0.00755 | 0.0152 | -1.2 |
| steady | memory | 1,000 | 1 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 2.57 ms | 2.86 ms | 0.0113 | 0.0656 | 2.58 |
| steady | memory | 1,000 | 1 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4 s | 14 s | 0.00892 | 0.0628 | 0.173 |
| steady | memory | 1,000 | 1 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17 s | 54.3 s | 0.0088 | 0.0628 | 0.049 |
| steady | memory | 1,000 | 10 | push | – | 180 | 330 | 0 (0%) | 0 | 38.9 µs | 57.4 µs | 0.0232 | 0.0402 | 14.4 |
| steady | memory | 1,000 | 10 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 24 ms | 25.3 ms | 0.0329 | 0.0875 | 24.1 |
| steady | memory | 1,000 | 10 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4.02 s | 14 s | 0.0105 | 0.0628 | 1.7 |
| steady | memory | 1,000 | 10 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17 s | 54.3 s | 0.00925 | 0.0628 | 0.502 |
| steady | memory | 1,000 | 100 | push | – | 180 | 330 | 0 (0%) | 0 | 326 µs | 6.88 ms | 0.171 | 0.29 | 162 |
| steady | memory | 1,000 | 100 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 240 ms | 249 ms | 0.25 | 0.405 | 241 |
| steady | memory | 1,000 | 100 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4.25 s | 14.2 s | 0.0262 | 0.405 | 17.4 |
| steady | memory | 1,000 | 100 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17.3 s | 54.6 s | 0.014 | 0.446 | 5.25 |
| steady | memory | 10,000 | 1 | push | – | 60 | 1186 | 0 (0%) | 0 | 9.44 µs | 16.6 µs | 0.0858 | 0.589 | 1.88 |
| steady | memory | 10,000 | 1 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 26.9 ms | 85.6 ms | 0.0953 | 0.592 | 2.96 |
| steady | memory | 10,000 | 1 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.03 s | 14 s | 0.0677 | 0.591 | 0.204 |
| steady | memory | 10,000 | 1 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.0664 | 0.592 | 0.0714 |
| steady | memory | 10,000 | 10 | push | – | 60 | 1186 | 0 (0%) | 0 | 35.8 µs | 50.2 µs | 0.243 | 0.846 | 17.5 |
| steady | memory | 10,000 | 10 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 288 ms | 452 ms | 0.394 | 1.01 | 32.2 |
| steady | memory | 10,000 | 10 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.29 s | 14.4 s | 0.0977 | 1.06 | 2.5 |
| steady | memory | 10,000 | 10 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.0815 | 1.09 | 0.877 |
| steady | memory | 10,000 | 100 | push | – | 60 | 1186 | 0 (0%) | 0 | 341 µs | 8.27 ms | 1.8 | 3.82 | 173 |
| steady | memory | 10,000 | 100 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 3.54 s | 3.72 s | 3.6 | 5.73 | 353 |
| steady | memory | 10,000 | 100 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 7.24 s | 17.6 s | 0.332 | 5.96 | 26.5 |
| steady | memory | 10,000 | 100 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.155 | 5.81 | 8.74 |
| steady | wal | 100 | 1 | push | – | 120 | 29 | 0 (0%) | 0 | 461 µs | 10.1 ms | 0.0774 | 0.555 | – |
| steady | wal | 100 | 1 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 345 µs | 389 µs | 0.0647 | 0.329 | 3.46 |
| steady | wal | 100 | 1 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.0644 | 0.329 | 0.183 |
| steady | wal | 100 | 1 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.0644 | 0.329 | 0.064 |
| steady | wal | 100 | 10 | push | – | 120 | 29 | 0 (0%) | 0 | 433 µs | 2.56 ms | 0.0333 | 0.218 | – |
| steady | wal | 100 | 10 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 2.47 ms | 3.03 ms | 0.0668 | 0.331 | 24.7 |
| steady | wal | 100 | 10 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.0645 | 0.329 | 1.77 |
| steady | wal | 100 | 10 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.0644 | 0.329 | 0.512 |
| steady | wal | 100 | 100 | push | – | 120 | 29 | 0 (0%) | 0 | 758 µs | 66.3 ms | 0.0769 | 0.433 | – |
| steady | wal | 100 | 100 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 24.5 ms | 31.8 ms | 0.0889 | 0.353 | 246 |
| steady | wal | 100 | 100 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4.03 s | 11 s | 0.0662 | 0.329 | 18.1 |
| steady | wal | 100 | 100 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.0649 | 0.329 | 5.19 |
| steady | wal-batch | 100 | 1 | push | – | 120 | 29 | 0 (0%) | 0 | 1.05 ms | 1.3 ms | 0.000987 | 0.00238 | – |
| steady | wal-batch | 100 | 1 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 295 µs | 342 µs | 0.00595 | 0.113 | 2.94 |
| steady | wal-batch | 100 | 1 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.00568 | 0.112 | 0.182 |
| steady | wal-batch | 100 | 1 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.00566 | 0.112 | 0.0531 |
| steady | wal-batch | 100 | 10 | push | – | 120 | 29 | 0 (0%) | 0 | 2.49 ms | 18.1 ms | 0.00334 | 0.023 | – |
| steady | wal-batch | 100 | 10 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 2.49 ms | 2.65 ms | 0.00816 | 0.115 | 25 |
| steady | wal-batch | 100 | 10 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.00584 | 0.112 | 1.79 |
| steady | wal-batch | 100 | 10 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.00571 | 0.112 | 0.518 |
| steady | wal-batch | 100 | 100 | push | – | 120 | 29 | 0 (0%) | 0 | 16.9 ms | 33.2 ms | 0.0172 | 0.0332 | – |
| steady | wal-batch | 100 | 100 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 24.7 ms | 25.6 ms | 0.0304 | 0.138 | 247 |
| steady | wal-batch | 100 | 100 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4.02 s | 11 s | 0.00744 | 0.112 | 17.9 |
| steady | wal-batch | 100 | 100 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.00618 | 0.112 | 5.18 |
| steady | wal-batch | 1,000 | 1 | push | – | 120 | 193 | 0 (0%) | 0 | 8.09 ms | 46 ms | 0.0109 | 0.0529 | – |
| steady | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 2.73 ms | 3.3 ms | 0.0237 | 0.327 | 2.76 |
| steady | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3 s | 14 s | 0.0211 | 0.325 | 0.178 |
| steady | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8 s | 27.8 s | 0.0209 | 0.325 | 0.0538 |
| steady | wal-batch | 1,000 | 10 | push | – | 120 | 193 | 0 (0%) | 0 | 23.7 ms | 225 ms | 0.0317 | 0.225 | – |
| steady | wal-batch | 1,000 | 10 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 25 ms | 26.3 ms | 0.0462 | 0.349 | 25.3 |
| steady | wal-batch | 1,000 | 10 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3.03 s | 14 s | 0.0227 | 0.325 | 1.85 |
| steady | wal-batch | 1,000 | 10 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8.02 s | 27.8 s | 0.0215 | 0.325 | 0.56 |
| steady | wal-batch | 1,000 | 100 | push | – | 120 | 193 | 0 (0%) | 0 | 164 ms | 257 ms | 0.175 | 0.347 | – |
| steady | wal-batch | 1,000 | 100 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 243 ms | 264 ms | 0.267 | 0.564 | 246 |
| steady | wal-batch | 1,000 | 100 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3.26 s | 14.3 s | 0.0393 | 0.425 | 18.4 |
| steady | wal-batch | 1,000 | 100 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8.25 s | 28.1 s | 0.0266 | 0.464 | 5.69 |
| steady | wal-batch | 10,000 | 1 | push | – | 60 | 1186 | 0 (0%) | 0 | 101 ms | 382 ms | 0.139 | 0.382 | – |
| steady | wal-batch | 10,000 | 1 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 30.3 ms | 169 ms | 0.182 | 0.677 | 3.27 |
| steady | wal-batch | 10,000 | 1 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.03 s | 14 s | 0.152 | 0.645 | 0.23 |
| steady | wal-batch | 10,000 | 1 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.15 | 0.645 | 0.0766 |
| steady | wal-batch | 10,000 | 10 | push | – | 60 | 1186 | 0 (0%) | 0 | 259 ms | 625 ms | 0.31 | 0.625 | – |
| steady | wal-batch | 10,000 | 10 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 320 ms | 575 ms | 0.538 | 0.829 | 37.5 |
| steady | wal-batch | 10,000 | 10 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.31 s | 14.3 s | 0.188 | 0.659 | 2.55 |
| steady | wal-batch | 10,000 | 10 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.171 | 0.649 | 0.862 |
| steady | wal-batch | 10,000 | 100 | push | – | 60 | 1186 | 0 (0%) | 0 | 1.65 s | 2.08 s | 1.76 | 3.29 | – |
| steady | wal-batch | 10,000 | 100 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 3.93 s | 4.29 s | 4.12 | 5.56 | 399 |
| steady | wal-batch | 10,000 | 100 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 7.87 s | 18.2 s | 0.423 | 5.89 | 29.7 |
| steady | wal-batch | 10,000 | 100 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.219 | 5.74 | 9.38 |
| spike | memory | 100 | 1 | push | – | 600 | 117 | 0 (0%) | 0 | 8.57 µs | 16.5 µs | 0.000997 | 0.0162 | -1.5 |
| spike | memory | 100 | 1 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 2.42 ms | 2.65 ms | 0.00296 | 0.0214 | 12.1 |
| spike | memory | 100 | 1 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5 s | 14 s | 0.00134 | 0.0188 | 0.838 |
| spike | memory | 100 | 1 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14 s | 58 s | 0.00125 | 0.0188 | 0.256 |
| spike | memory | 100 | 10 | push | – | 600 | 117 | 0 (0%) | 0 | 34.8 µs | 55.7 µs | 0.00309 | 0.0382 | 12.9 |
| spike | memory | 100 | 10 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 24 ms | 25.7 ms | 0.0183 | 0.0504 | 118 |
| spike | memory | 100 | 10 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5.02 s | 14 s | 0.00234 | 0.0427 | 7.78 |
| spike | memory | 100 | 10 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14 s | 58 s | 0.00151 | 0.0448 | 2.01 |
| spike | memory | 100 | 100 | push | – | 600 | 117 | 0 (0%) | 0 | 327 µs | 1.2 ms | 0.0246 | 0.278 | 161 |
| spike | memory | 100 | 100 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 238 ms | 251 ms | 0.171 | 0.391 | 1.17e+03 |
| spike | memory | 100 | 100 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5.24 s | 14.2 s | 0.0126 | 0.431 | 78.7 |
| spike | memory | 100 | 100 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14.2 s | 58.3 s | 0.00409 | 0.393 | 19.8 |
| spike | memory | 1,000 | 1 | push | – | 180 | 350 | 0 (0%) | 0 | 9.32 µs | 21.1 µs | 0.0225 | 0.604 | 1.93 |
| spike | memory | 1,000 | 1 | poll | 1 s | 180 | 350 | 0 (0%) | 0 | 2.55 ms | 125 ms | 0.0404 | 0.597 | 9.1 |
| spike | memory | 1,000 | 1 | poll | 15 s | 12 | 350 | 174 (50%) | 17 | 5 s | 14 s | 0.0195 | 0.596 | 0.753 |
| spike | memory | 1,000 | 1 | poll | 60 s | 3 | 350 | 286 (82%) | 5 | 13.5 s | 54.4 s | 0.0181 | 0.598 | 0.168 |
| spike | memory | 1,000 | 10 | push | – | 180 | 350 | 0 (0%) | 0 | 36.2 µs | 53.5 µs | 0.0606 | 0.854 | 17.2 |
| spike | memory | 1,000 | 10 | poll | 1 s | 180 | 350 | 0 (0%) | 0 | 25.1 ms | 387 ms | 0.232 | 1.02 | 85.7 |
| spike | memory | 1,000 | 10 | poll | 15 s | 12 | 350 | 174 (50%) | 17 | 5.02 s | 14.3 s | 0.0321 | 1.03 | 5.77 |
| spike | memory | 1,000 | 10 | poll | 60 s | 3 | 350 | 286 (82%) | 5 | 13.9 s | 54.8 s | 0.0217 | 0.965 | 1.61 |
| spike | wal | 100 | 1 | push | – | 120 | 30 | 0 (0%) | 0 | 436 µs | 10.5 ms | 0.119 | 0.929 | – |
| spike | wal | 100 | 1 | poll | 1 s | 120 | 30 | 0 (0%) | 0 | 2.89 ms | 3.83 ms | 0.165 | 0.995 | 6.54 |
| spike | wal | 100 | 1 | poll | 15 s | 8 | 30 | 15 (50%) | 4 | 3 s | 12.6 s | 0.163 | 0.992 | 0.397 |
| spike | wal | 100 | 1 | poll | 60 s | 2 | 30 | 25 (83%) | 0 | 6 s | 23.6 s | 0.163 | 0.992 | 0.126 |
| spike | wal-batch | 100 | 1 | push | – | 120 | 30 | 0 (0%) | 0 | 1.18 ms | 25.2 ms | 0.00391 | 0.054 | – |
| spike | wal-batch | 100 | 1 | poll | 1 s | 120 | 30 | 0 (0%) | 0 | 2.5 ms | 3.08 ms | 0.00908 | 0.147 | 5.82 |
| spike | wal-batch | 100 | 1 | poll | 15 s | 8 | 30 | 15 (50%) | 4 | 3 s | 12.6 s | 0.00732 | 0.144 | 0.392 |
| spike | wal-batch | 100 | 1 | poll | 60 s | 2 | 30 | 25 (83%) | 0 | 6 s | 23.6 s | 0.00723 | 0.144 | 0.111 |
| spike | wal-batch | 1,000 | 1 | push | – | 120 | 265 | 0 (0%) | 0 | 11.2 ms | 347 ms | 0.0507 | 0.359 | – |
| spike | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 265 | 0 (0%) | 0 | 30.3 ms | 182 ms | 0.0641 | 0.32 | 7.69 |
| spike | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 265 | 153 (58%) | 16 | 3.04 s | 14 s | 0.0406 | 0.289 | 0.467 |
| spike | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 265 | 234 (88%) | 0 | 7.05 s | 29 s | 0.0395 | 0.289 | 0.137 |
| storm | memory | 100 | 1 | push | – | 600 | 183 | 0 (0%) | 0 | 8.42 µs | 16.6 µs | 0.000675 | 0.00224 | 0.272 |
| storm | memory | 100 | 1 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 270 µs | 324 µs | 0.000917 | 0.00625 | 2.69 |
| storm | memory | 100 | 1 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8 s | 13 s | 0.000666 | 0.00595 | 0.177 |
| storm | memory | 100 | 1 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.3 s | 0.000653 | 0.00595 | 0.0454 |
| storm | memory | 100 | 10 | push | – | 600 | 183 | 0 (0%) | 0 | 33.1 µs | 46.5 µs | 0.00207 | 0.00371 | 14.3 |
| storm | memory | 100 | 10 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 2.53 ms | 2.91 ms | 0.00318 | 0.00837 | 25.3 |
| storm | memory | 100 | 10 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8 s | 13 s | 0.000819 | 0.00595 | 1.71 |
| storm | memory | 100 | 10 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.3 s | 0.000694 | 0.00595 | 0.456 |
| storm | memory | 100 | 100 | push | – | 600 | 183 | 0 (0%) | 0 | 311 µs | 1.07 ms | 0.0169 | 0.0279 | 162 |
| storm | memory | 100 | 100 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 24.7 ms | 30.3 ms | 0.0253 | 0.039 | 247 |
| storm | memory | 100 | 100 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8.03 s | 13 s | 0.00236 | 0.0415 | 17.1 |
| storm | memory | 100 | 100 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.3 s | 0.0011 | 0.0391 | 4.55 |
| storm | memory | 1,000 | 1 | push | – | 180 | 774 | 0 (0%) | 0 | 8.63 µs | 15.7 µs | 0.00713 | 0.0152 | -2.53 |
| storm | memory | 1,000 | 1 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 3.14 ms | 3.14 ms | 0.0123 | 0.0813 | 2.59 |
| storm | memory | 1,000 | 1 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8 s | 13 s | 0.00984 | 0.0787 | 0.175 |
| storm | memory | 1,000 | 1 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.5 s | 50.2 s | 0.00971 | 0.0787 | 0.049 |
| storm | memory | 1,000 | 10 | push | – | 180 | 774 | 0 (0%) | 0 | 32.9 µs | 54.3 µs | 0.0227 | 0.0395 | 13 |
| storm | memory | 1,000 | 10 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 29.7 ms | 29.7 ms | 0.0339 | 0.103 | 24.2 |
| storm | memory | 1,000 | 10 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8.03 s | 13 s | 0.0114 | 0.0787 | 1.76 |
| storm | memory | 1,000 | 10 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.5 s | 50.2 s | 0.0101 | 0.0787 | 0.481 |
| storm | memory | 1,000 | 100 | push | – | 180 | 774 | 0 (0%) | 0 | 270 µs | 7.28 ms | 0.173 | 0.29 | 163 |
| storm | memory | 1,000 | 100 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 307 ms | 307 ms | 0.254 | 0.401 | 245 |
| storm | memory | 1,000 | 100 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8.31 s | 13.3 s | 0.0278 | 0.392 | 18.1 |
| storm | memory | 1,000 | 100 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.7 s | 50.4 s | 0.0147 | 0.438 | 5.07 |
| storm | memory | 10,000 | 1 | push | – | 60 | 5871 | 0 (0%) | 0 | 9.36 µs | 17.5 µs | 0.0918 | 0.608 | 1.85 |
| storm | memory | 10,000 | 1 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 32.6 ms | 32.6 ms | 0.0988 | 0.625 | 2.93 |
| storm | memory | 10,000 | 1 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 8.03 s | 8.03 s | 0.0716 | 0.623 | 0.216 |
| storm | memory | 10,000 | 1 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.0702 | 0.624 | 0.0741 |
| storm | memory | 10,000 | 10 | push | – | 60 | 5871 | 0 (0%) | 0 | 33.9 µs | 116 µs | 0.266 | 0.855 | 19.3 |
| storm | memory | 10,000 | 10 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 340 ms | 418 ms | 0.401 | 1.05 | 32.8 |
| storm | memory | 10,000 | 10 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 8.5 s | 8.5 s | 0.102 | 1.1 | 2.88 |
| storm | memory | 10,000 | 10 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.0824 | 1.12 | 0.868 |
| storm | memory | 10,000 | 100 | push | – | 60 | 5871 | 0 (0%) | 0 | 269 µs | 1.97 ms | 1.93 | 4.21 | 185 |
| storm | memory | 10,000 | 100 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 4.52 s | 4.52 s | 3.8 | 5.98 | 373 |
| storm | memory | 10,000 | 100 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 12.4 s | 12.4 s | 0.348 | 6.12 | 27.5 |
| storm | memory | 10,000 | 100 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.161 | 5.83 | 8.75 |
| storm | wal | 100 | 1 | push | – | 120 | 69 | 0 (0%) | 0 | 421 µs | 1.33 ms | 0.0389 | 0.267 | – |
| storm | wal | 100 | 1 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 412 µs | 412 µs | 0.0491 | 0.34 | 3.52 |
| storm | wal | 100 | 1 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | 12.2 s | 0.0487 | 0.34 | 0.306 |
| storm | wal | 100 | 1 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.0487 | 0.34 | 0.0606 |
| storm | wal | 100 | 10 | push | – | 120 | 69 | 0 (0%) | 0 | 410 µs | 834 µs | 0.0318 | 0.142 | – |
| storm | wal | 100 | 10 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 2.92 ms | 2.92 ms | 0.0512 | 0.342 | 24.9 |
| storm | wal | 100 | 10 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | 12.2 s | 0.0489 | 0.34 | 1.84 |
| storm | wal | 100 | 10 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.0488 | 0.34 | 0.515 |
| storm | wal | 100 | 100 | push | – | 120 | 69 | 0 (0%) | 0 | 687 µs | 22.3 ms | 0.0717 | 0.748 | – |
| storm | wal | 100 | 100 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 30.3 ms | 30.3 ms | 0.0732 | 0.364 | 245 |
| storm | wal | 100 | 100 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8.03 s | 12.2 s | 0.0506 | 0.34 | 18.6 |
| storm | wal | 100 | 100 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.0492 | 0.34 | 5.09 |
| storm | wal-batch | 100 | 1 | push | – | 120 | 69 | 0 (0%) | 0 | 1.17 ms | 2.55 ms | 0.00275 | 0.0781 | – |
| storm | wal-batch | 100 | 1 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 290 µs | 290 µs | 0.00125 | 0.00952 | 2.51 |
| storm | wal-batch | 100 | 1 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | 12.2 s | 0.00102 | 0.00921 | 0.19 |
| storm | wal-batch | 100 | 1 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.00101 | 0.00921 | 0.0512 |
| storm | wal-batch | 1,000 | 1 | push | – | 120 | 685 | 0 (0%) | 0 | 9.08 ms | 27.7 ms | 0.0105 | 0.0893 | – |
| storm | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 685 | 0 (0%) | 0 | 2.91 ms | 2.91 ms | 0.00913 | 0.0334 | 2.6 |
| storm | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 685 | 106 (15%) | 12 | 8 s | 12 s | 0.00672 | 0.0307 | 0.19 |
| storm | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 685 | 671 (98%) | 0 | 4.5 s | 22.5 s | 0.00659 | 0.0307 | 0.0554 |
| mixed | memory | 1,000 | 10 | push | – | 180 | 340 | 0 (0%) | 0 | 9.56 µs | 15.4 µs | 0.00768 | 0.0245 | 2.07 |
| mixed | memory | 1,000 | 10 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 2.73 ms | 3.75 ms | 0.0083 | 0.0175 | 2.74 |
| mixed | memory | 1,000 | 10 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5 s | 14 s | 0.00575 | 0.0172 | 0.198 |
| mixed | memory | 1,000 | 10 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | 54.3 s | 0.00561 | 0.0173 | 0.0561 |
| mixed | memory | 1,000 | 100 | push | – | 180 | 340 | 0 (0%) | 0 | 12.1 µs | 19.2 µs | 0.00964 | 0.106 | 4.03 |
| mixed | memory | 1,000 | 100 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 5.64 ms | 5.91 ms | 0.0113 | 0.0221 | 5.7 |
| mixed | memory | 1,000 | 100 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5.01 s | 14 s | 0.00602 | 0.0217 | 0.41 |
| mixed | memory | 1,000 | 100 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | 54.3 s | 0.00573 | 0.0217 | 0.114 |
| mixed | memory | 1,000 | 1000 | push | – | 180 | 340 | 0 (0%) | 0 | 42.5 µs | 72.6 µs | 0.0347 | 0.917 | 29.1 |
| mixed | memory | 1,000 | 1000 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 43.2 ms | 47.4 ms | 0.0505 | 0.0771 | 43.8 |
| mixed | memory | 1,000 | 1000 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5.04 s | 14 s | 0.0101 | 0.106 | 3.38 |
| mixed | memory | 1,000 | 1000 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | 54.4 s | 0.00761 | 0.0794 | 0.858 |
| mixed | memory | 10,000 | 10 | push | – | 60 | 1192 | 0 (0%) | 0 | 10.1 µs | 17.8 µs | 0.0975 | 0.701 | 1.87 |
| mixed | memory | 10,000 | 10 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 34 ms | 214 ms | 0.116 | 0.678 | 3.75 |
| mixed | memory | 10,000 | 10 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.03 s | 14 s | 0.0815 | 0.676 | 0.27 |
| mixed | memory | 10,000 | 10 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.0798 | 0.677 | 0.0975 |
| mixed | memory | 10,000 | 100 | push | – | 60 | 1192 | 0 (0%) | 0 | 13.2 µs | 20.7 µs | 0.129 | 1.51 | 5.02 |
| mixed | memory | 10,000 | 100 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 69.5 ms | 240 ms | 0.153 | 0.71 | 7.53 |
| mixed | memory | 10,000 | 100 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.07 s | 14.1 s | 0.0834 | 0.709 | 0.549 |
| mixed | memory | 10,000 | 100 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.0797 | 0.706 | 0.186 |
| mixed | memory | 10,000 | 1000 | push | – | 60 | 1192 | 0 (0%) | 0 | 47.6 µs | 93.9 µs | 0.521 | 9.97 | 44.3 |
| mixed | memory | 10,000 | 1000 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 495 ms | 749 ms | 0.627 | 1.46 | 52.2 |
| mixed | memory | 10,000 | 1000 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.49 s | 14.6 s | 0.143 | 1.36 | 3.86 |
| mixed | memory | 10,000 | 1000 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.119 | 1.48 | 1.48 |

Columns are described in `bench/run.py`; every row is in results.csv, per-second data for spike and storm in timeline.csv.
