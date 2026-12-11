# gregoreo benchmark: checks in the write path (push) vs polling (poll)

- commit `19c4078`, SYNC_METHOD `fdatasync`, Python 3.13.13 (CPython)
- AMD EPYC 9V45 96-Core Processor, 4 CPUs, Linux 7.0.0-1020-azure
- preset `full`, seed 42, started 2026-12-11T08:25:54.957347+00:00, ran 2058.8 s

Data time is virtual: the workload advances a simulated clock and nothing sleeps. Latency is data-time delay plus measured processing wall time; utilization is processing wall time per second of data time (above 1.0 the system cannot keep up in real time). Both models run the same `ThresholdCheck` (for_duration=0) over the same seeded data; `tests/test_bench.py` checks that polling at the scrape interval makes exactly push's decisions.

**Poll here is a model of when a poller looks, not of what it costs.** It runs in the same process and queries the store with a function call: no rule engine process, no HTTP, no query parsing or serialization, no TSDB work. Use it for latency and misses; the cost of real polling (VictoriaMetrics + vmalert as their own processes) is measured by `python -m bench stack`, see STACK.md there.

## Charts

### Push fires 18.9 µs after the anomalous sample is written; polling every 60 s fires 20 s after it at the median

![Push fires 18.9 µs after the anomalous sample is written; polling every 60 s fires 20 s after it at the median](charts/latency.svg)

### With 1,000 varied checks a series matches 13 of them, so push pays 43.2 µs per sample for 1,000 checks

![With 1,000 varied checks a series matches 13 of them, so push pays 43.2 µs per sample for 1,000 checks](charts/mixed.svg)

### A spike is expensive because of new series, not checks: creating 9,000 series takes 0.5 busy s without any checks, 1 s with push's K=10

![A spike is expensive because of new series, not checks: creating 9,000 series takes 0.5 busy s without any checks, 1 s with push's K=10](charts/timeline-spike.svg)

### A storm of 500 alerts at once barely registers: push's second goes from 0.021 to 0.065 busy s

![A storm of 500 alerts at once barely registers: push's second goes from 0.021 to 0.065 busy s](charts/timeline-storm.svg)

### Polling every 60 s never fires for 91% of the anomalies shorter than 60 s: 82% fall between ticks, 9% merge into an alert still on from an earlier one. Push missed 0 of 120.

![Polling every 60 s never fires for 91% of the anomalies shorter than 60 s: 82% fall between ticks, 9% merge into an alert still on from an earlier one. Push missed 0 of 120.](charts/missed.svg)

### A WAL append is 93% waiting for the disk: 205 µs of 221 µs per sample is the sync (fdatasync); in memory the whole append takes 6.44 µs

![A WAL append is 93% waiting for the disk: 205 µs of 221 µs per sample is the sync (fdatasync); in memory the whole append takes 6.44 µs](charts/wal.svg)

### Syncing once per scrape cuts a WAL append from 221 µs to 8.73 µs per sample at N=100 and 10.8 µs at N=10,000; push then fires 84.8 ms after the sample, once its scrape is on disk

![Syncing once per scrape cuts a WAL append from 221 µs to 8.73 µs per sample at N=100 and 10.8 µs at N=10,000; push then fires 84.8 ms after the sample, once its scrape is on disk](charts/group-commit.svg)

## Caveats: read before quoting a number

- **Virtual clock not validated in this run.** Run `uv run python -m bench validate <this dir>` and re-render: it measures how far real-time latency is from the virtual one.
- **Missed = unseen + merged.** An anomaly is missed when it never produced a FIRING. *Unseen*: no tick fell inside it. *Merged*: a tick saw it, but the alert was still firing from an earlier anomaly of the same series, because no tick saw the series recover in between (1163 across poll runs). An operator would see an alert during a merged anomaly, but one raised for something else.
- **Push latency excludes the rest of the scrape.** As specified, push processing is the wall time of the one append that fired. Appends of the same scrape that ran before it are in `queue_p50_ms` / `queue_p99_ms` in results.csv.
- **Poll's query.** `TimeSeriesStore.latest` answers from an inverted label index (the intersection of each matcher pair's series); over all poll runs it is 37% of evaluation time. Each check queries on its own, as a rule in a rule group does, and there is no query cache across checks.
- **The spike measures series creation.** `SeriesRegistry.record` picks a new series id with `max()` over all ids, which is O(N) per new series, so the spike's first second costs up to 1.36 busy s (memory, N=1,000) for push and poll alike. That is a store cost, not a check cost; it was not changed here.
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
| steady memory N=1,000 K=10 poll every 1 s | 3 | 9.58 | 101% | 20.6 | 2% | 0.0302 | 33% |
| steady memory N=1,000 K=10 poll every 15 s | 3 | 9.58 | 101% | 1.64 | 2% | 0.0112 | 86% |
| steady memory N=1,000 K=10 poll every 60 s | 3 | 9.58 | 101% | 0.526 | 4% | 0.0101 | 95% |
| steady memory N=1,000 K=10 push | 3 | 20.9 | 5% | 11.3 | 95% | 0.0209 | 5% |

Push evaluation cost at K=10 is 11.3 µs per sample with a run-to-run range of 11 µs: the effect is NOT clearly larger than the noise (threshold: 3x the range).

## All configurations

| scenario | mode | N | K | model | interval | ticks | anomalies | missed | of which merged | latency p50 | latency p99 | utilization | peak 1 s | eval µs/sample |
|---|---|--:|--:|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| steady | memory | 100 | 1 | push | – | 600 | 120 | 0 (0%) | 0 | 18.9 µs | 51.2 µs | 0.000644 | 0.00165 | 0.5 |
| steady | memory | 100 | 1 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 256 µs | 292 µs | 0.000827 | 0.00466 | 2.33 |
| steady | memory | 100 | 1 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4 s | 14 s | 0.000612 | 0.00444 | 0.173 |
| steady | memory | 100 | 1 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.000599 | 0.00444 | 0.0457 |
| steady | memory | 100 | 10 | push | – | 600 | 120 | 0 (0%) | 0 | 98.2 µs | 208 µs | 0.00193 | 0.00459 | 13.4 |
| steady | memory | 100 | 10 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 2.17 ms | 2.4 ms | 0.00271 | 0.00651 | 21.2 |
| steady | memory | 100 | 10 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4 s | 14 s | 0.000751 | 0.00546 | 1.57 |
| steady | memory | 100 | 10 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.000638 | 0.00537 | 0.439 |
| steady | memory | 100 | 100 | push | – | 600 | 120 | 0 (0%) | 0 | 1.05 ms | 2.29 ms | 0.0153 | 0.0386 | 147 |
| steady | memory | 100 | 100 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 21.6 ms | 25.7 ms | 0.0216 | 0.0487 | 210 |
| steady | memory | 100 | 100 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4.03 s | 14 s | 0.00217 | 0.0494 | 15.7 |
| steady | memory | 100 | 100 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.00104 | 0.0474 | 4.43 |
| steady | memory | 1,000 | 1 | push | – | 180 | 330 | 0 (0%) | 0 | 19.4 µs | 46.9 µs | 0.00669 | 0.0154 | -9.3 |
| steady | memory | 1,000 | 1 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 2.29 ms | 2.67 ms | 0.0183 | 0.162 | 2.31 |
| steady | memory | 1,000 | 1 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4 s | 14 s | 0.0161 | 0.16 | 0.165 |
| steady | memory | 1,000 | 1 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17 s | 54.3 s | 0.016 | 0.16 | 0.0571 |
| steady | memory | 1,000 | 10 | push | – | 180 | 330 | 0 (0%) | 0 | 105 µs | 130 µs | 0.0204 | 0.0521 | 4.39 |
| steady | memory | 1,000 | 10 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 20.5 ms | 22.6 ms | 0.0367 | 0.181 | 20.7 |
| steady | memory | 1,000 | 10 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4.02 s | 14 s | 0.0176 | 0.16 | 1.62 |
| steady | memory | 1,000 | 10 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17 s | 54.3 s | 0.0165 | 0.16 | 0.514 |
| steady | memory | 1,000 | 100 | push | – | 180 | 330 | 0 (0%) | 0 | 1.08 ms | 21.7 ms | 0.166 | 0.424 | 150 |
| steady | memory | 1,000 | 100 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 205 ms | 226 ms | 0.223 | 0.578 | 207 |
| steady | memory | 1,000 | 100 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4.26 s | 14.2 s | 0.034 | 0.573 | 18 |
| steady | memory | 1,000 | 100 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17.2 s | 54.6 s | 0.0226 | 0.74 | 6.66 |
| steady | memory | 10,000 | 1 | push | – | 60 | 1186 | 0 (0%) | 0 | 20.6 µs | 71 µs | 0.0897 | 0.491 | 2.29 |
| steady | memory | 10,000 | 1 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 25.1 ms | 27.4 ms | 0.0944 | 0.496 | 2.77 |
| steady | memory | 10,000 | 1 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.03 s | 14 s | 0.0712 | 0.496 | 0.442 |
| steady | memory | 10,000 | 1 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.0677 | 0.496 | 0.0924 |
| steady | memory | 10,000 | 10 | push | – | 60 | 1186 | 0 (0%) | 0 | 124 µs | 2.56 ms | 0.272 | 0.936 | 20.6 |
| steady | memory | 10,000 | 10 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 265 ms | 549 ms | 0.416 | 1.18 | 34.2 |
| steady | memory | 10,000 | 10 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.32 s | 14.3 s | 0.109 | 1.16 | 3.54 |
| steady | memory | 10,000 | 10 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.0893 | 1.4 | 1.59 |
| steady | memory | 10,000 | 100 | push | – | 60 | 1186 | 0 (0%) | 0 | 1.23 ms | 160 ms | 2.02 | 7.12 | 195 |
| steady | memory | 10,000 | 100 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 3.9 s | 4.1 s | 4 | 9.16 | 393 |
| steady | memory | 10,000 | 100 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 7.83 s | 18.2 s | 0.417 | 9.39 | 35.3 |
| steady | memory | 10,000 | 100 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.209 | 9.13 | 14.5 |
| steady | wal | 100 | 1 | push | – | 120 | 29 | 0 (0%) | 0 | 487 µs | 614 µs | 0.0221 | 0.0365 | – |
| steady | wal | 100 | 1 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 271 µs | 337 µs | 0.0208 | 0.0244 | 2.5 |
| steady | wal | 100 | 1 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.0206 | 0.0242 | 0.183 |
| steady | wal | 100 | 1 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.0206 | 0.0242 | 0.0615 |
| steady | wal | 100 | 10 | push | – | 120 | 29 | 0 (0%) | 0 | 603 µs | 4.71 ms | 0.0232 | 0.0363 | – |
| steady | wal | 100 | 10 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 2.05 ms | 2.21 ms | 0.0226 | 0.0262 | 20.4 |
| steady | wal | 100 | 10 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.0208 | 0.0253 | 1.66 |
| steady | wal | 100 | 10 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.0207 | 0.0252 | 0.703 |
| steady | wal | 100 | 100 | push | – | 120 | 29 | 0 (0%) | 0 | 1.48 ms | 4.68 ms | 0.0362 | 0.0625 | – |
| steady | wal | 100 | 100 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 20.1 ms | 23.3 ms | 0.0406 | 0.0686 | 200 |
| steady | wal | 100 | 100 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4.02 s | 11 s | 0.0223 | 0.0673 | 16.7 |
| steady | wal | 100 | 100 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.0212 | 0.0665 | 5.58 |
| steady | wal-batch | 100 | 1 | push | – | 120 | 29 | 0 (0%) | 0 | 999 µs | 1.1 ms | 0.000873 | 0.00162 | – |
| steady | wal-batch | 100 | 1 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 225 µs | 257 µs | 0.0011 | 0.00341 | 2.15 |
| steady | wal-batch | 100 | 1 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.000899 | 0.00343 | 0.167 |
| steady | wal-batch | 100 | 1 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.000888 | 0.00318 | 0.058 |
| steady | wal-batch | 100 | 10 | push | – | 120 | 29 | 0 (0%) | 0 | 2.24 ms | 2.99 ms | 0.0021 | 0.00445 | – |
| steady | wal-batch | 100 | 10 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 1.97 ms | 2.07 ms | 0.00284 | 0.00548 | 19.6 |
| steady | wal-batch | 100 | 10 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.00105 | 0.00545 | 1.63 |
| steady | wal-batch | 100 | 10 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.000937 | 0.00543 | 0.541 |
| steady | wal-batch | 100 | 100 | push | – | 120 | 29 | 0 (0%) | 0 | 14.2 ms | 15.7 ms | 0.0138 | 0.0382 | – |
| steady | wal-batch | 100 | 100 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 19.5 ms | 21.9 ms | 0.0203 | 0.0455 | 195 |
| steady | wal-batch | 100 | 100 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4.02 s | 11 s | 0.0025 | 0.0448 | 16.2 |
| steady | wal-batch | 100 | 100 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.00142 | 0.0443 | 5.36 |
| steady | wal-batch | 1,000 | 1 | push | – | 120 | 193 | 0 (0%) | 0 | 6.32 ms | 9.58 ms | 0.00652 | 0.0186 | – |
| steady | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 2.33 ms | 2.85 ms | 0.0255 | 0.186 | 2.36 |
| steady | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3 s | 14 s | 0.0233 | 0.184 | 0.172 |
| steady | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8 s | 27.8 s | 0.0232 | 0.184 | 0.0561 |
| steady | wal-batch | 1,000 | 10 | push | – | 120 | 193 | 0 (0%) | 0 | 19.5 ms | 25.1 ms | 0.0202 | 0.0458 | – |
| steady | wal-batch | 1,000 | 10 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 20.1 ms | 20.9 ms | 0.0433 | 0.204 | 20.2 |
| steady | wal-batch | 1,000 | 10 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3.02 s | 14 s | 0.0248 | 0.184 | 1.64 |
| steady | wal-batch | 1,000 | 10 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8.02 s | 27.8 s | 0.0237 | 0.184 | 0.554 |
| steady | wal-batch | 1,000 | 100 | push | – | 120 | 193 | 0 (0%) | 0 | 151 ms | 213 ms | 0.154 | 0.402 | – |
| steady | wal-batch | 1,000 | 100 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 196 ms | 204 ms | 0.221 | 0.546 | 198 |
| steady | wal-batch | 1,000 | 100 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3.24 s | 14.2 s | 0.0415 | 0.544 | 18.3 |
| steady | wal-batch | 1,000 | 100 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8.21 s | 28 s | 0.0306 | 0.698 | 7.5 |
| steady | wal-batch | 10,000 | 1 | push | – | 60 | 1186 | 0 (0%) | 0 | 84.8 ms | 256 ms | 0.108 | 0.285 | – |
| steady | wal-batch | 10,000 | 1 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 25.4 ms | 79.8 ms | 0.126 | 0.294 | 3.29 |
| steady | wal-batch | 10,000 | 1 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.03 s | 14 s | 0.0958 | 0.257 | 0.226 |
| steady | wal-batch | 10,000 | 1 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.0951 | 0.257 | 0.152 |
| steady | wal-batch | 10,000 | 10 | push | – | 60 | 1186 | 0 (0%) | 0 | 229 ms | 487 ms | 0.276 | 0.611 | – |
| steady | wal-batch | 10,000 | 10 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 268 ms | 582 ms | 0.458 | 0.78 | 34.6 |
| steady | wal-batch | 10,000 | 10 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.26 s | 14.6 s | 0.144 | 0.85 | 3.12 |
| steady | wal-batch | 10,000 | 10 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.127 | 0.961 | 1.42 |
| steady | wal-batch | 10,000 | 100 | push | – | 60 | 1186 | 0 (0%) | 0 | 1.73 s | 2.49 s | 1.87 | 5.87 | – |
| steady | wal-batch | 10,000 | 100 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 3.79 s | 4.34 s | 3.98 | 8.26 | 387 |
| steady | wal-batch | 10,000 | 100 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 7.88 s | 18.2 s | 0.447 | 7.78 | 33.2 |
| steady | wal-batch | 10,000 | 100 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.247 | 8.05 | 13.2 |
| spike | memory | 100 | 1 | push | – | 600 | 117 | 0 (0%) | 0 | 18.6 µs | 75.6 µs | 0.000961 | 0.016 | -4.49 |
| spike | memory | 100 | 1 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 2.01 ms | 2.3 ms | 0.00305 | 0.04 | 9.91 |
| spike | memory | 100 | 1 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5 s | 14 s | 0.00173 | 0.0378 | 0.796 |
| spike | memory | 100 | 1 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14 s | 58 s | 0.00166 | 0.0378 | 0.332 |
| spike | memory | 100 | 10 | push | – | 600 | 117 | 0 (0%) | 0 | 102 µs | 204 µs | 0.00293 | 0.0478 | 9.11 |
| spike | memory | 100 | 10 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 19.4 ms | 20.6 ms | 0.0156 | 0.058 | 96.4 |
| spike | memory | 100 | 10 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5.02 s | 14 s | 0.00259 | 0.0698 | 6.72 |
| spike | memory | 100 | 10 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14 s | 58 s | 0.00194 | 0.0859 | 2.27 |
| spike | memory | 100 | 100 | push | – | 600 | 117 | 0 (0%) | 0 | 1.03 ms | 2.44 ms | 0.0225 | 0.423 | 144 |
| spike | memory | 100 | 100 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 193 ms | 210 ms | 0.14 | 0.561 | 957 |
| spike | memory | 100 | 100 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5.22 s | 14.2 s | 0.0115 | 0.559 | 68.2 |
| spike | memory | 100 | 100 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14.2 s | 58.2 s | 0.00447 | 0.58 | 19.7 |
| spike | memory | 1,000 | 1 | push | – | 180 | 350 | 0 (0%) | 0 | 20.4 µs | 85.3 µs | 0.0217 | 0.512 | 1.51 |
| spike | memory | 1,000 | 1 | poll | 1 s | 180 | 350 | 0 (0%) | 0 | 2.25 ms | 229 ms | 0.0418 | 0.56 | 9.53 |
| spike | memory | 1,000 | 1 | poll | 15 s | 12 | 350 | 174 (50%) | 17 | 5 s | 14 s | 0.0194 | 0.559 | 0.557 |
| spike | memory | 1,000 | 1 | poll | 60 s | 3 | 350 | 286 (82%) | 5 | 13.6 s | 54.4 s | 0.0184 | 0.559 | 0.19 |
| spike | memory | 1,000 | 10 | push | – | 180 | 350 | 0 (0%) | 0 | 118 µs | 757 µs | 0.0634 | 1.03 | 18.2 |
| spike | memory | 1,000 | 10 | poll | 1 s | 180 | 350 | 0 (0%) | 0 | 22.8 ms | 505 ms | 0.246 | 1.28 | 91.3 |
| spike | memory | 1,000 | 10 | poll | 15 s | 12 | 350 | 174 (50%) | 17 | 5.02 s | 14.3 s | 0.0335 | 1.16 | 6.2 |
| spike | memory | 1,000 | 10 | poll | 60 s | 3 | 350 | 286 (82%) | 5 | 14.4 s | 55.2 s | 0.0244 | 1.36 | 2.58 |
| spike | wal | 100 | 1 | push | – | 120 | 30 | 0 (0%) | 0 | 482 µs | 606 µs | 0.0672 | 0.216 | – |
| spike | wal | 100 | 1 | poll | 1 s | 120 | 30 | 0 (0%) | 0 | 2.46 ms | 2.74 ms | 0.0692 | 0.235 | 5.53 |
| spike | wal | 100 | 1 | poll | 15 s | 8 | 30 | 15 (50%) | 4 | 3 s | 12.6 s | 0.0675 | 0.232 | 0.437 |
| spike | wal | 100 | 1 | poll | 60 s | 2 | 30 | 25 (83%) | 0 | 6 s | 23.6 s | 0.0674 | 0.232 | 0.141 |
| spike | wal-batch | 100 | 1 | push | – | 120 | 30 | 0 (0%) | 0 | 1.04 ms | 6.34 ms | 0.00223 | 0.0116 | – |
| spike | wal-batch | 100 | 1 | poll | 1 s | 120 | 30 | 0 (0%) | 0 | 1.88 ms | 2.19 ms | 0.00306 | 0.0108 | 4.18 |
| spike | wal-batch | 100 | 1 | poll | 15 s | 8 | 30 | 15 (50%) | 4 | 3 s | 12.6 s | 0.0018 | 0.00876 | 0.33 |
| spike | wal-batch | 100 | 1 | poll | 60 s | 2 | 30 | 25 (83%) | 0 | 6 s | 23.6 s | 0.00174 | 0.0089 | 0.122 |
| spike | wal-batch | 1,000 | 1 | push | – | 120 | 265 | 0 (0%) | 0 | 6.65 ms | 196 ms | 0.0329 | 0.207 | – |
| spike | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 265 | 0 (0%) | 0 | 21 ms | 69.2 ms | 0.0437 | 0.199 | 6.04 |
| spike | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 265 | 153 (58%) | 16 | 3.04 s | 14 s | 0.0253 | 0.176 | 0.383 |
| spike | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 265 | 234 (88%) | 0 | 7.06 s | 29.1 s | 0.0246 | 0.176 | 0.157 |
| storm | memory | 100 | 1 | push | – | 600 | 183 | 0 (0%) | 0 | 17 µs | 61.8 µs | 0.00063 | 0.00279 | -0.445 |
| storm | memory | 100 | 1 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 261 µs | 498 µs | 0.000915 | 0.0331 | 2.41 |
| storm | memory | 100 | 1 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8 s | 13 s | 0.000693 | 0.0328 | 0.183 |
| storm | memory | 100 | 1 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.3 s | 0.000679 | 0.0328 | 0.0469 |
| storm | memory | 100 | 10 | push | – | 600 | 183 | 0 (0%) | 0 | 97.5 µs | 238 µs | 0.00189 | 0.00594 | 12.2 |
| storm | memory | 100 | 10 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 2.21 ms | 7.14 ms | 0.00284 | 0.035 | 21.6 |
| storm | memory | 100 | 10 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8.01 s | 13 s | 0.000843 | 0.0328 | 1.69 |
| storm | memory | 100 | 10 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.3 s | 0.000718 | 0.0328 | 0.439 |
| storm | memory | 100 | 100 | push | – | 600 | 183 | 0 (0%) | 0 | 990 µs | 3.11 ms | 0.0151 | 0.0533 | 145 |
| storm | memory | 100 | 100 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 21.9 ms | 49.3 ms | 0.022 | 0.0545 | 213 |
| storm | memory | 100 | 100 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8.05 s | 13 s | 0.00242 | 0.058 | 17.5 |
| storm | memory | 100 | 100 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.3 s | 0.00114 | 0.0476 | 4.65 |
| storm | memory | 1,000 | 1 | push | – | 180 | 774 | 0 (0%) | 0 | 15.1 µs | 42.1 µs | 0.00658 | 0.0148 | -12.6 |
| storm | memory | 1,000 | 1 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 5.4 ms | 5.4 ms | 0.0218 | 0.0732 | 2.54 |
| storm | memory | 1,000 | 1 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8.01 s | 13 s | 0.0194 | 0.0706 | 0.199 |
| storm | memory | 1,000 | 1 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.5 s | 50.2 s | 0.0193 | 0.0706 | 0.0599 |
| storm | memory | 1,000 | 10 | push | – | 180 | 774 | 0 (0%) | 0 | 93.3 µs | 290 µs | 0.0223 | 0.0676 | 3.09 |
| storm | memory | 1,000 | 10 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 107 ms | 107 ms | 0.0408 | 0.138 | 21.6 |
| storm | memory | 1,000 | 10 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8.05 s | 13.1 s | 0.0214 | 0.0959 | 2.18 |
| storm | memory | 1,000 | 10 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.5 s | 50.2 s | 0.0197 | 0.0706 | 0.521 |
| storm | memory | 1,000 | 100 | push | – | 180 | 774 | 0 (0%) | 0 | 843 µs | 23.6 ms | 0.178 | 0.716 | 159 |
| storm | memory | 1,000 | 100 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 772 ms | 772 ms | 0.236 | 0.803 | 217 |
| storm | memory | 1,000 | 100 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8.57 s | 13.5 s | 0.0415 | 0.606 | 22.3 |
| storm | memory | 1,000 | 100 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.7 s | 50.4 s | 0.026 | 0.784 | 6.82 |
| storm | memory | 10,000 | 1 | push | – | 60 | 5871 | 0 (0%) | 0 | 16.6 µs | 57.4 µs | 0.0917 | 0.498 | 2.65 |
| storm | memory | 10,000 | 1 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 52.5 ms | 52.5 ms | 0.0987 | 0.529 | 3.08 |
| storm | memory | 10,000 | 1 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 8.05 s | 8.05 s | 0.0705 | 0.529 | 0.263 |
| storm | memory | 10,000 | 1 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.0688 | 0.529 | 0.0917 |
| storm | memory | 10,000 | 10 | push | – | 60 | 5871 | 0 (0%) | 0 | 94.6 µs | 318 µs | 0.308 | 1.07 | 24.3 |
| storm | memory | 10,000 | 10 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 861 ms | 861 ms | 0.423 | 1.2 | 35.8 |
| storm | memory | 10,000 | 10 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 8.53 s | 8.53 s | 0.0982 | 1.13 | 3.29 |
| storm | memory | 10,000 | 10 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.0807 | 1.37 | 1.55 |
| storm | memory | 10,000 | 100 | push | – | 60 | 5871 | 0 (0%) | 0 | 820 µs | 15.8 ms | 2.25 | 8.02 | 218 |
| storm | memory | 10,000 | 100 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 6.74 s | 6.74 s | 3.99 | 9.51 | 393 |
| storm | memory | 10,000 | 100 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 14.7 s | 14.7 s | 0.451 | 9.56 | 39 |
| storm | memory | 10,000 | 100 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.187 | 7.96 | 12.6 |
| storm | wal | 100 | 1 | push | – | 120 | 69 | 0 (0%) | 0 | 412 µs | 532 µs | 0.0205 | 0.031 | – |
| storm | wal | 100 | 1 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 499 µs | 499 µs | 0.0212 | 0.0238 | 2.55 |
| storm | wal | 100 | 1 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | 12.2 s | 0.021 | 0.0233 | 0.229 |
| storm | wal | 100 | 1 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.021 | 0.0233 | 0.0576 |
| storm | wal | 100 | 10 | push | – | 120 | 69 | 0 (0%) | 0 | 514 µs | 730 µs | 0.0226 | 0.0376 | – |
| storm | wal | 100 | 10 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 4.64 ms | 4.64 ms | 0.023 | 0.028 | 20.7 |
| storm | wal | 100 | 10 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | 12.2 s | 0.0212 | 0.0266 | 2.06 |
| storm | wal | 100 | 10 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.021 | 0.0253 | 0.533 |
| storm | wal | 100 | 100 | push | – | 120 | 69 | 0 (0%) | 0 | 1.3 ms | 3.14 ms | 0.037 | 0.086 | – |
| storm | wal | 100 | 100 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 45.6 ms | 45.6 ms | 0.0413 | 0.0689 | 204 |
| storm | wal | 100 | 100 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8.05 s | 12.2 s | 0.023 | 0.0701 | 20.5 |
| storm | wal | 100 | 100 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.0215 | 0.0651 | 5.35 |
| storm | wal-batch | 100 | 1 | push | – | 120 | 69 | 0 (0%) | 0 | 1.3 ms | 1.3 ms | 0.000882 | 0.00148 | – |
| storm | wal-batch | 100 | 1 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 452 µs | 452 µs | 0.000897 | 0.0015 | 2.15 |
| storm | wal-batch | 100 | 1 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | 12.2 s | 0.000702 | 0.00154 | 0.21 |
| storm | wal-batch | 100 | 1 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.000687 | 0.0015 | 0.0536 |
| storm | wal-batch | 1,000 | 1 | push | – | 120 | 685 | 0 (0%) | 0 | 9.26 ms | 9.26 ms | 0.00643 | 0.0178 | – |
| storm | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 685 | 0 (0%) | 0 | 4.38 ms | 4.38 ms | 0.00673 | 0.0201 | 1.99 |
| storm | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 685 | 106 (15%) | 12 | 8 s | 12 s | 0.00495 | 0.0202 | 0.199 |
| storm | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 685 | 671 (98%) | 0 | 4.5 s | 22.5 s | 0.00481 | 0.0201 | 0.057 |
| mixed | memory | 1,000 | 10 | push | – | 180 | 340 | 0 (0%) | 0 | 22.9 µs | 79.4 µs | 0.0081 | 0.0233 | 2.33 |
| mixed | memory | 1,000 | 10 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 2.4 ms | 2.59 ms | 0.00801 | 0.0175 | 2.44 |
| mixed | memory | 1,000 | 10 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5 s | 14 s | 0.00577 | 0.0173 | 0.193 |
| mixed | memory | 1,000 | 10 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | 54.3 s | 0.00564 | 0.0186 | 0.0701 |
| mixed | memory | 1,000 | 100 | push | – | 180 | 340 | 0 (0%) | 0 | 37.5 µs | 67.5 µs | 0.0101 | 0.0904 | 4.32 |
| mixed | memory | 1,000 | 100 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 5.14 ms | 5.71 ms | 0.0109 | 0.0238 | 5.17 |
| mixed | memory | 1,000 | 100 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5.01 s | 14 s | 0.00617 | 0.0241 | 0.405 |
| mixed | memory | 1,000 | 100 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | 54.3 s | 0.00589 | 0.0225 | 0.123 |
| mixed | memory | 1,000 | 1000 | push | – | 180 | 340 | 0 (0%) | 0 | 147 µs | 237 µs | 0.0384 | 0.782 | 32.6 |
| mixed | memory | 1,000 | 1000 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 38.6 ms | 44.6 ms | 0.0477 | 0.126 | 39.3 |
| mixed | memory | 1,000 | 1000 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5.04 s | 14 s | 0.0113 | 0.0907 | 2.95 |
| mixed | memory | 1,000 | 1000 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | 54.4 s | 0.00931 | 0.0908 | 0.916 |
| mixed | memory | 10,000 | 10 | push | – | 60 | 1192 | 0 (0%) | 0 | 20.9 µs | 44.7 µs | 0.0914 | 0.549 | 1.68 |
| mixed | memory | 10,000 | 10 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 29.5 ms | 34.5 ms | 0.109 | 0.503 | 3.82 |
| mixed | memory | 10,000 | 10 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.03 s | 14 s | 0.0767 | 0.504 | 0.545 |
| mixed | memory | 10,000 | 10 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.0724 | 0.505 | 0.113 |
| mixed | memory | 10,000 | 100 | push | – | 60 | 1192 | 0 (0%) | 0 | 35.7 µs | 85.8 µs | 0.124 | 1.22 | 4.94 |
| mixed | memory | 10,000 | 100 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 57.9 ms | 304 ms | 0.143 | 0.561 | 6.8 |
| mixed | memory | 10,000 | 100 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.06 s | 14.1 s | 0.0821 | 0.707 | 0.759 |
| mixed | memory | 10,000 | 100 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.0766 | 0.56 | 0.201 |
| mixed | memory | 10,000 | 1000 | push | – | 60 | 1192 | 0 (0%) | 0 | 147 µs | 4.08 ms | 0.507 | 8.55 | 43.2 |
| mixed | memory | 10,000 | 1000 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 424 ms | 880 ms | 0.598 | 1.6 | 46 |
| mixed | memory | 10,000 | 1000 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.47 s | 14.5 s | 0.185 | 1.77 | 4.69 |
| mixed | memory | 10,000 | 1000 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.164 | 1.95 | 2.52 |

Columns are described in `bench/run.py`; every row is in results.csv, per-second data for spike and storm in timeline.csv.
