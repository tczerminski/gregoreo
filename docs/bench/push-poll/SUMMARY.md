# gregoreo benchmark: checks in the write path (push) vs polling (poll)

- commit `b8cd80e`, SYNC_METHOD `fdatasync`, Python 3.14.4 (CPython)
- AMD EPYC 9V74 80-Core Processor, 4 CPUs, Linux 7.0.0-1020-azure
- preset `full`, seed 42, started 2026-12-12T19:57:53.956277+00:00, ran 1988.0 s

Data time is virtual: the workload advances a simulated clock and nothing sleeps. Latency is data-time delay plus measured processing wall time; utilization is processing wall time per second of data time (above 1.0 the system cannot keep up in real time). Both models run the same `ThresholdCheck` (for_duration=0) over the same seeded data; `tests/test_bench.py` checks that polling at the scrape interval makes exactly push's decisions.

**Poll here is a model of when a poller looks, not of what it costs.** It runs in the same process and queries the store with a function call: no rule engine process, no HTTP, no query parsing or serialization, no TSDB work. Use it for latency and misses; the cost of real polling (VictoriaMetrics + vmalert as their own processes) is measured by `python -m bench stack`, see STACK.md there.

## Charts

### Push fires 35.1 µs after the anomalous sample is written; polling every 60 s fires 20 s after it at the median

![Push fires 35.1 µs after the anomalous sample is written; polling every 60 s fires 20 s after it at the median](charts/latency.svg)

### With 1,000 varied checks a series matches 13 of them, so push pays 46.2 µs per sample for 1,000 checks

![With 1,000 varied checks a series matches 13 of them, so push pays 46.2 µs per sample for 1,000 checks](charts/mixed.svg)

### A spike is expensive because of new series, not checks: creating 9,000 series takes 0.13 busy s without any checks, 0.59 s with push's K=10

![A spike is expensive because of new series, not checks: creating 9,000 series takes 0.13 busy s without any checks, 0.59 s with push's K=10](charts/timeline-spike.svg)

### A storm of 500 alerts at once barely registers: push's second goes from 0.028 to 0.081 busy s

![A storm of 500 alerts at once barely registers: push's second goes from 0.028 to 0.081 busy s](charts/timeline-storm.svg)

### Polling every 60 s never fires for 91% of the anomalies shorter than 60 s: 82% fall between ticks, 9% merge into an alert still on from an earlier one. Push missed 0 of 120.

![Polling every 60 s never fires for 91% of the anomalies shorter than 60 s: 82% fall between ticks, 9% merge into an alert still on from an earlier one. Push missed 0 of 120.](charts/missed.svg)

### A WAL append is 87% waiting for the disk: 291 µs of 336 µs per sample is the sync (fdatasync); in memory the whole append takes 10.9 µs

![A WAL append is 87% waiting for the disk: 291 µs of 336 µs per sample is the sync (fdatasync); in memory the whole append takes 10.9 µs](charts/wal.svg)

### Syncing once per scrape cuts a WAL append from 336 µs to 14.3 µs per sample at N=100 and 16.4 µs at N=10,000; push then fires 157 ms after the sample, once its scrape is on disk

![Syncing once per scrape cuts a WAL append from 336 µs to 14.3 µs per sample at N=100 and 16.4 µs at N=10,000; push then fires 157 ms after the sample, once its scrape is on disk](charts/group-commit.svg)

## Caveats: read before quoting a number

- **Virtual clock not validated in this run.** Run `uv run python -m bench validate <this dir>` and re-render: it measures how far real-time latency is from the virtual one.
- **Missed = unseen + merged.** An anomaly is missed when it never produced a FIRING. *Unseen*: no tick fell inside it. *Merged*: a tick saw it, but the alert was still firing from an earlier anomaly of the same series, because no tick saw the series recover in between (1163 across poll runs). An operator would see an alert during a merged anomaly, but one raised for something else.
- **Push latency excludes the rest of the scrape.** As specified, push processing is the wall time of the one append that fired. Appends of the same scrape that ran before it are in `queue_p50_ms` / `queue_p99_ms` in results.csv.
- **Poll's query.** `TimeSeriesStore.latest` answers from an inverted label index (the intersection of each matcher pair's series); over all poll runs it is 19% of evaluation time. Each check queries on its own, as a rule in a rule group does, and there is no query cache across checks.
- **The spike measures series creation.** `SeriesRegistry.record` picks a new series id with `max()` over all ids, which is O(N) per new series, so the spike's first second costs up to 1.59 busy s (wal, N=100) for push and poll alike. That is a store cost, not a check cost; it was not changed here.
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
| steady memory N=1,000 K=10 poll every 1 s | 3 | 9.06 | 5% | 25.5 | 13% | 0.0346 | 11% |
| steady memory N=1,000 K=10 poll every 15 s | 3 | 9.06 | 5% | 1.95 | 5% | 0.011 | 5% |
| steady memory N=1,000 K=10 poll every 60 s | 3 | 9.06 | 5% | 0.676 | 14% | 0.00974 | 5% |
| steady memory N=1,000 K=10 push | 3 | 27.5 | 0% | 18.5 | 2% | 0.0275 | 0% |

Push evaluation cost at K=10 is 18.5 µs per sample with a run-to-run range of 0.42 µs: the effect is larger than the noise (threshold: 3x the range).

## All configurations

| scenario | mode | N | K | model | interval | ticks | anomalies | missed | of which merged | latency p50 | latency p99 | utilization | peak 1 s | eval µs/sample |
|---|---|--:|--:|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| steady | memory | 100 | 1 | push | – | 600 | 120 | 0 (0%) | 0 | 35.1 µs | 79.7 µs | 0.00109 | 0.0023 | 1.55 |
| steady | memory | 100 | 1 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 303 µs | 351 µs | 0.00121 | 0.00181 | 2.73 |
| steady | memory | 100 | 1 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4 s | 14 s | 0.000959 | 0.00162 | 0.2 |
| steady | memory | 100 | 1 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.000944 | 0.00161 | 0.0518 |
| steady | memory | 100 | 10 | push | – | 600 | 120 | 0 (0%) | 0 | 143 µs | 209 µs | 0.0027 | 0.0064 | 17.6 |
| steady | memory | 100 | 10 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 2.55 ms | 2.82 ms | 0.0034 | 0.00611 | 24.6 |
| steady | memory | 100 | 10 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4 s | 14 s | 0.00112 | 0.00611 | 1.86 |
| steady | memory | 100 | 10 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.00099 | 0.00627 | 0.513 |
| steady | memory | 100 | 100 | push | – | 600 | 120 | 0 (0%) | 0 | 1.3 ms | 1.73 ms | 0.019 | 0.044 | 180 |
| steady | memory | 100 | 100 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 25 ms | 28 ms | 0.0251 | 0.0609 | 241 |
| steady | memory | 100 | 100 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4.03 s | 14 s | 0.00273 | 0.0515 | 17.9 |
| steady | memory | 100 | 100 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.00144 | 0.0572 | 5.05 |
| steady | memory | 1,000 | 1 | push | – | 180 | 330 | 0 (0%) | 0 | 34.8 µs | 78 µs | 0.0112 | 0.0272 | 1.88 |
| steady | memory | 1,000 | 1 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 2.76 ms | 30.6 ms | 0.013 | 0.0769 | 3.6 |
| steady | memory | 1,000 | 1 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4 s | 14 s | 0.00955 | 0.0166 | 0.196 |
| steady | memory | 1,000 | 1 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17 s | 54.3 s | 0.00941 | 0.0166 | 0.0605 |
| steady | memory | 1,000 | 10 | push | – | 180 | 330 | 0 (0%) | 0 | 151 µs | 228 µs | 0.0276 | 0.0559 | 18.2 |
| steady | memory | 1,000 | 10 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 25.3 ms | 68.1 ms | 0.0369 | 0.107 | 27.6 |
| steady | memory | 1,000 | 10 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4.03 s | 14 s | 0.0114 | 0.0696 | 2.01 |
| steady | memory | 1,000 | 10 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17 s | 54.3 s | 0.0101 | 0.061 | 0.72 |
| steady | memory | 1,000 | 100 | push | – | 180 | 330 | 0 (0%) | 0 | 1.42 ms | 1.62 ms | 0.196 | 0.478 | 187 |
| steady | memory | 1,000 | 100 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 245 ms | 275 ms | 0.255 | 0.567 | 246 |
| steady | memory | 1,000 | 100 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4.3 s | 14.3 s | 0.0291 | 0.575 | 19.7 |
| steady | memory | 1,000 | 100 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17.4 s | 54.7 s | 0.016 | 0.574 | 6.66 |
| steady | memory | 10,000 | 1 | push | – | 60 | 1186 | 0 (0%) | 0 | 32.7 µs | 71.2 µs | 0.12 | 0.176 | 2.47 |
| steady | memory | 10,000 | 1 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 27.5 ms | 67.5 ms | 0.125 | 0.182 | 3.01 |
| steady | memory | 10,000 | 1 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.03 s | 14 s | 0.0979 | 0.18 | 0.256 |
| steady | memory | 10,000 | 1 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.0962 | 0.167 | 0.0868 |
| steady | memory | 10,000 | 10 | push | – | 60 | 1186 | 0 (0%) | 0 | 149 µs | 220 µs | 0.291 | 0.58 | 19.6 |
| steady | memory | 10,000 | 10 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 264 ms | 366 ms | 0.379 | 0.688 | 28.1 |
| steady | memory | 10,000 | 10 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.27 s | 14.4 s | 0.123 | 0.703 | 2.56 |
| steady | memory | 10,000 | 10 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.108 | 0.704 | 0.98 |
| steady | memory | 10,000 | 100 | push | – | 60 | 1186 | 0 (0%) | 0 | 1.46 ms | 1.68 ms | 1.97 | 5.12 | 187 |
| steady | memory | 10,000 | 100 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 2.61 s | 3.52 s | 2.87 | 6.24 | 278 |
| steady | memory | 10,000 | 100 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 6.62 s | 16.8 s | 0.334 | 6.03 | 24.1 |
| steady | memory | 10,000 | 100 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.19 | 5.96 | 9.75 |
| steady | wal | 100 | 1 | push | – | 120 | 29 | 0 (0%) | 0 | 922 µs | 7.99 ms | 0.0336 | 0.252 | – |
| steady | wal | 100 | 1 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 390 µs | 466 µs | 0.0526 | 0.333 | 3.6 |
| steady | wal | 100 | 1 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.0523 | 0.333 | 0.232 |
| steady | wal | 100 | 1 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.0522 | 0.333 | 0.0674 |
| steady | wal | 100 | 10 | push | – | 120 | 29 | 0 (0%) | 0 | 1.09 ms | 3.9 ms | 0.0526 | 0.344 | – |
| steady | wal | 100 | 10 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 2.67 ms | 2.87 ms | 0.0548 | 0.336 | 25.8 |
| steady | wal | 100 | 10 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.0524 | 0.333 | 2.06 |
| steady | wal | 100 | 10 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.0523 | 0.333 | 0.669 |
| steady | wal | 100 | 100 | push | – | 120 | 29 | 0 (0%) | 0 | 2.72 ms | 7.02 ms | 0.0624 | 0.362 | – |
| steady | wal | 100 | 100 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 26 ms | 32.1 ms | 0.0777 | 0.358 | 254 |
| steady | wal | 100 | 100 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4.03 s | 11 s | 0.0543 | 0.333 | 21.1 |
| steady | wal | 100 | 100 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.0529 | 0.333 | 6.57 |
| steady | wal-batch | 100 | 1 | push | – | 120 | 29 | 0 (0%) | 0 | 1.75 ms | 1.86 ms | 0.00143 | 0.00451 | – |
| steady | wal-batch | 100 | 1 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 311 µs | 378 µs | 0.00169 | 0.0111 | 2.89 |
| steady | wal-batch | 100 | 1 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.00142 | 0.0111 | 0.216 |
| steady | wal-batch | 100 | 1 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.0014 | 0.0111 | 0.0634 |
| steady | wal-batch | 100 | 10 | push | – | 120 | 29 | 0 (0%) | 0 | 3.49 ms | 4.02 ms | 0.00305 | 0.01 | – |
| steady | wal-batch | 100 | 10 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 2.55 ms | 2.67 ms | 0.00389 | 0.0155 | 24.9 |
| steady | wal-batch | 100 | 10 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.00159 | 0.0154 | 1.97 |
| steady | wal-batch | 100 | 10 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.00146 | 0.0155 | 0.627 |
| steady | wal-batch | 100 | 100 | push | – | 120 | 29 | 0 (0%) | 0 | 19.9 ms | 168 ms | 0.0205 | 0.168 | – |
| steady | wal-batch | 100 | 100 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 24.9 ms | 28.8 ms | 0.0258 | 0.0625 | 244 |
| steady | wal-batch | 100 | 100 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4.03 s | 11 s | 0.00335 | 0.0596 | 19.6 |
| steady | wal-batch | 100 | 100 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.00207 | 0.0654 | 6.71 |
| steady | wal-batch | 1,000 | 1 | push | – | 120 | 193 | 0 (0%) | 0 | 19.8 ms | 96.2 ms | 0.0246 | 0.0962 | – |
| steady | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 2.63 ms | 3.34 ms | 0.017 | 0.133 | 2.67 |
| steady | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3 s | 14 s | 0.0146 | 0.131 | 0.2 |
| steady | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8 s | 27.8 s | 0.0144 | 0.131 | 0.0657 |
| steady | wal-batch | 1,000 | 10 | push | – | 120 | 193 | 0 (0%) | 0 | 39.6 ms | 116 ms | 0.0415 | 0.417 | – |
| steady | wal-batch | 1,000 | 10 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 24.3 ms | 25.7 ms | 0.0394 | 0.156 | 25.1 |
| steady | wal-batch | 1,000 | 10 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3.03 s | 14 s | 0.0164 | 0.131 | 2.01 |
| steady | wal-batch | 1,000 | 10 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8.03 s | 27.8 s | 0.015 | 0.131 | 0.611 |
| steady | wal-batch | 1,000 | 100 | push | – | 120 | 193 | 0 (0%) | 0 | 185 ms | 235 ms | 0.189 | 0.454 | – |
| steady | wal-batch | 1,000 | 100 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 241 ms | 264 ms | 0.258 | 0.525 | 244 |
| steady | wal-batch | 1,000 | 100 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3.28 s | 14.3 s | 0.0347 | 0.57 | 20.3 |
| steady | wal-batch | 1,000 | 100 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8.26 s | 28.1 s | 0.0209 | 0.544 | 6.57 |
| steady | wal-batch | 10,000 | 1 | push | – | 60 | 1186 | 0 (0%) | 0 | 157 ms | 276 ms | 0.164 | 0.315 | – |
| steady | wal-batch | 10,000 | 1 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 27 ms | 78.5 ms | 0.152 | 0.267 | 2.96 |
| steady | wal-batch | 10,000 | 1 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.03 s | 14 s | 0.125 | 0.239 | 0.229 |
| steady | wal-batch | 10,000 | 1 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.124 | 0.239 | 0.0918 |
| steady | wal-batch | 10,000 | 10 | push | – | 60 | 1186 | 0 (0%) | 0 | 294 ms | 444 ms | 0.323 | 0.749 | – |
| steady | wal-batch | 10,000 | 10 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 269 ms | 366 ms | 0.41 | 0.777 | 28.4 |
| steady | wal-batch | 10,000 | 10 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.27 s | 14.3 s | 0.15 | 0.848 | 2.46 |
| steady | wal-batch | 10,000 | 10 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.136 | 0.817 | 1.01 |
| steady | wal-batch | 10,000 | 100 | push | – | 60 | 1186 | 0 (0%) | 0 | 1.81 s | 2.15 s | 1.92 | 5.09 | – |
| steady | wal-batch | 10,000 | 100 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 2.74 s | 3.44 s | 3.05 | 6.23 | 289 |
| steady | wal-batch | 10,000 | 100 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 6.67 s | 17 s | 0.404 | 6.28 | 24.5 |
| steady | wal-batch | 10,000 | 100 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.261 | 6.28 | 10.2 |
| spike | memory | 100 | 1 | push | – | 600 | 117 | 0 (0%) | 0 | 34.4 µs | 93.7 µs | 0.00156 | 0.015 | 1.34 |
| spike | memory | 100 | 1 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 2.48 ms | 2.63 ms | 0.00311 | 0.0156 | 12 |
| spike | memory | 100 | 1 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5 s | 14 s | 0.00148 | 0.0137 | 0.793 |
| spike | memory | 100 | 1 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14 s | 58 s | 0.0014 | 0.0109 | 0.209 |
| spike | memory | 100 | 10 | push | – | 600 | 117 | 0 (0%) | 0 | 146 µs | 245 µs | 0.00389 | 0.0539 | 17.4 |
| spike | memory | 100 | 10 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 23.2 ms | 24.2 ms | 0.0183 | 0.0734 | 117 |
| spike | memory | 100 | 10 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5.02 s | 14 s | 0.00251 | 0.0727 | 7.91 |
| spike | memory | 100 | 10 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14 s | 58 s | 0.00166 | 0.0488 | 2.06 |
| spike | memory | 100 | 100 | push | – | 600 | 117 | 0 (0%) | 0 | 1.26 ms | 1.55 ms | 0.0266 | 0.468 | 174 |
| spike | memory | 100 | 100 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 230 ms | 241 ms | 0.164 | 0.505 | 1.12e+03 |
| spike | memory | 100 | 100 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5.23 s | 14.2 s | 0.0126 | 0.524 | 77.5 |
| spike | memory | 100 | 100 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14.2 s | 58.2 s | 0.0045 | 0.565 | 21.6 |
| spike | memory | 1,000 | 1 | push | – | 180 | 350 | 0 (0%) | 0 | 35.5 µs | 110 µs | 0.0295 | 0.174 | 2.37 |
| spike | memory | 1,000 | 1 | poll | 1 s | 180 | 350 | 0 (0%) | 0 | 5.03 ms | 49.2 ms | 0.0431 | 0.177 | 7.83 |
| spike | memory | 1,000 | 1 | poll | 15 s | 12 | 350 | 174 (50%) | 17 | 5 s | 14 s | 0.0249 | 0.176 | 0.55 |
| spike | memory | 1,000 | 1 | poll | 60 s | 3 | 350 | 286 (82%) | 5 | 13.6 s | 54.4 s | 0.024 | 0.177 | 0.184 |
| spike | memory | 1,000 | 10 | push | – | 180 | 350 | 0 (0%) | 0 | 155 µs | 264 µs | 0.0724 | 0.586 | 19.5 |
| spike | memory | 1,000 | 10 | poll | 1 s | 180 | 350 | 0 (0%) | 0 | 27.3 ms | 364 ms | 0.217 | 0.721 | 77.4 |
| spike | memory | 1,000 | 10 | poll | 15 s | 12 | 350 | 174 (50%) | 17 | 5.03 s | 14.3 s | 0.0373 | 0.649 | 5.5 |
| spike | memory | 1,000 | 10 | poll | 60 s | 3 | 350 | 286 (82%) | 5 | 14.1 s | 54.9 s | 0.0283 | 0.681 | 1.93 |
| spike | wal | 100 | 1 | push | – | 120 | 30 | 0 (0%) | 0 | 831 µs | 3.96 ms | 0.116 | 1.59 | – |
| spike | wal | 100 | 1 | poll | 1 s | 120 | 30 | 0 (0%) | 0 | 2.74 ms | 4.5 ms | 0.126 | 1.09 | 6.44 |
| spike | wal | 100 | 1 | poll | 15 s | 8 | 30 | 15 (50%) | 4 | 3 s | 12.6 s | 0.124 | 1.09 | 0.43 |
| spike | wal | 100 | 1 | poll | 60 s | 2 | 30 | 25 (83%) | 0 | 6.01 s | 23.6 s | 0.124 | 1.09 | 0.142 |
| spike | wal-batch | 100 | 1 | push | – | 120 | 30 | 0 (0%) | 0 | 7.59 ms | 28.7 ms | 0.00718 | 0.0621 | – |
| spike | wal-batch | 100 | 1 | poll | 1 s | 120 | 30 | 0 (0%) | 0 | 2.35 ms | 2.48 ms | 0.00707 | 0.0296 | 5.15 |
| spike | wal-batch | 100 | 1 | poll | 15 s | 8 | 30 | 15 (50%) | 4 | 3 s | 12.6 s | 0.00553 | 0.025 | 0.396 |
| spike | wal-batch | 100 | 1 | poll | 60 s | 2 | 30 | 25 (83%) | 0 | 6 s | 23.6 s | 0.00544 | 0.025 | 0.14 |
| spike | wal-batch | 1,000 | 1 | push | – | 120 | 265 | 0 (0%) | 0 | 11.9 ms | 254 ms | 0.0493 | 0.254 | – |
| spike | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 265 | 0 (0%) | 0 | 25.3 ms | 76.7 ms | 0.0555 | 0.211 | 6.37 |
| spike | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 265 | 153 (58%) | 16 | 3.04 s | 14.1 s | 0.0362 | 0.171 | 0.425 |
| spike | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 265 | 234 (88%) | 0 | 7.05 s | 29.1 s | 0.0353 | 0.171 | 0.149 |
| storm | memory | 100 | 1 | push | – | 600 | 183 | 0 (0%) | 0 | 32.1 µs | 66 µs | 0.00109 | 0.00452 | 1.48 |
| storm | memory | 100 | 1 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 308 µs | 648 µs | 0.00123 | 0.00231 | 2.83 |
| storm | memory | 100 | 1 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8 s | 13 s | 0.000968 | 0.00171 | 0.22 |
| storm | memory | 100 | 1 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.3 s | 0.000952 | 0.0017 | 0.0533 |
| storm | memory | 100 | 10 | push | – | 600 | 183 | 0 (0%) | 0 | 139 µs | 187 µs | 0.00269 | 0.00805 | 17.4 |
| storm | memory | 100 | 10 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 2.6 ms | 5.87 ms | 0.00345 | 0.0201 | 25.1 |
| storm | memory | 100 | 10 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8.01 s | 13 s | 0.00114 | 0.00699 | 1.96 |
| storm | memory | 100 | 10 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.3 s | 0.000997 | 0.00625 | 0.511 |
| storm | memory | 100 | 100 | push | – | 600 | 183 | 0 (0%) | 0 | 1.23 ms | 4.23 ms | 0.0186 | 0.0703 | 176 |
| storm | memory | 100 | 100 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 25.6 ms | 58.6 ms | 0.0256 | 0.0598 | 247 |
| storm | memory | 100 | 100 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8.06 s | 13 s | 0.0029 | 0.061 | 19.5 |
| storm | memory | 100 | 100 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.3 s | 0.00146 | 0.0586 | 5.15 |
| storm | memory | 1,000 | 1 | push | – | 180 | 774 | 0 (0%) | 0 | 25.2 µs | 79.4 µs | 0.0113 | 0.0274 | 2.24 |
| storm | memory | 1,000 | 1 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 5.85 ms | 5.85 ms | 0.0141 | 0.128 | 5.01 |
| storm | memory | 1,000 | 1 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8.01 s | 13 s | 0.00929 | 0.0163 | 0.224 |
| storm | memory | 1,000 | 1 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.5 s | 50.2 s | 0.00912 | 0.0163 | 0.0568 |
| storm | memory | 1,000 | 10 | push | – | 180 | 774 | 0 (0%) | 0 | 124 µs | 235 µs | 0.029 | 0.0818 | 20 |
| storm | memory | 1,000 | 10 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 60.2 ms | 60.2 ms | 0.0349 | 0.131 | 25.9 |
| storm | memory | 1,000 | 10 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8.06 s | 13 s | 0.0114 | 0.0703 | 2.29 |
| storm | memory | 1,000 | 10 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.5 s | 50.2 s | 0.00968 | 0.0692 | 0.616 |
| storm | memory | 1,000 | 100 | push | – | 180 | 774 | 0 (0%) | 0 | 1.19 ms | 1.52 ms | 0.198 | 0.795 | 189 |
| storm | memory | 1,000 | 100 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 607 ms | 607 ms | 0.254 | 0.641 | 245 |
| storm | memory | 1,000 | 100 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8.61 s | 13.5 s | 0.0314 | 0.617 | 22.3 |
| storm | memory | 1,000 | 100 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.8 s | 50.4 s | 0.015 | 0.553 | 5.9 |
| storm | memory | 10,000 | 1 | push | – | 60 | 5871 | 0 (0%) | 0 | 26.2 µs | 53.1 µs | 0.126 | 0.204 | 3.3 |
| storm | memory | 10,000 | 1 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 60.6 ms | 68.1 ms | 0.124 | 0.197 | 3.14 |
| storm | memory | 10,000 | 1 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 8.06 s | 8.06 s | 0.0956 | 0.191 | 0.277 |
| storm | memory | 10,000 | 1 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.0943 | 0.225 | 0.147 |
| storm | memory | 10,000 | 10 | push | – | 60 | 5871 | 0 (0%) | 0 | 123 µs | 202 µs | 0.316 | 0.849 | 22.3 |
| storm | memory | 10,000 | 10 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 626 ms | 626 ms | 0.397 | 0.764 | 30.2 |
| storm | memory | 10,000 | 10 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 8.61 s | 8.61 s | 0.125 | 0.738 | 3 |
| storm | memory | 10,000 | 10 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.106 | 0.772 | 1.05 |
| storm | memory | 10,000 | 100 | push | – | 60 | 5871 | 0 (0%) | 0 | 1.18 ms | 1.58 ms | 2.16 | 8.15 | 207 |
| storm | memory | 10,000 | 100 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 6.03 s | 6.03 s | 3.1 | 6.31 | 301 |
| storm | memory | 10,000 | 100 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 14.7 s | 14.7 s | 0.407 | 6.76 | 31.5 |
| storm | memory | 10,000 | 100 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.19 | 6.01 | 9.83 |
| storm | wal | 100 | 1 | push | – | 120 | 69 | 0 (0%) | 0 | 746 µs | 1.9 ms | 0.0334 | 0.172 | – |
| storm | wal | 100 | 1 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 689 µs | 689 µs | 0.0595 | 0.376 | 3.61 |
| storm | wal | 100 | 1 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | 12.2 s | 0.0592 | 0.376 | 0.296 |
| storm | wal | 100 | 1 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.0592 | 0.376 | 0.0622 |
| storm | wal | 100 | 10 | push | – | 120 | 69 | 0 (0%) | 0 | 944 µs | 2.81 ms | 0.0354 | 0.334 | – |
| storm | wal | 100 | 10 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 5.85 ms | 5.85 ms | 0.0617 | 0.378 | 25.8 |
| storm | wal | 100 | 10 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8.01 s | 12.2 s | 0.0594 | 0.376 | 2.54 |
| storm | wal | 100 | 10 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.0592 | 0.376 | 0.606 |
| storm | wal | 100 | 100 | push | – | 120 | 69 | 0 (0%) | 0 | 2.46 ms | 18.3 ms | 0.0698 | 0.496 | – |
| storm | wal | 100 | 100 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 57.6 ms | 57.6 ms | 0.0844 | 0.4 | 253 |
| storm | wal | 100 | 100 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8.06 s | 12.2 s | 0.0616 | 0.376 | 24.8 |
| storm | wal | 100 | 100 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.0598 | 0.376 | 6.55 |
| storm | wal-batch | 100 | 1 | push | – | 120 | 69 | 0 (0%) | 0 | 2.42 ms | 17.8 ms | 0.00435 | 0.0178 | – |
| storm | wal-batch | 100 | 1 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 614 µs | 614 µs | 0.00128 | 0.00237 | 2.6 |
| storm | wal-batch | 100 | 1 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | 12.2 s | 0.00105 | 0.0022 | 0.262 |
| storm | wal-batch | 100 | 1 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.00103 | 0.00219 | 0.0615 |
| storm | wal-batch | 1,000 | 1 | push | – | 120 | 685 | 0 (0%) | 0 | 18.8 ms | 24.6 ms | 0.0169 | 0.0825 | – |
| storm | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 685 | 0 (0%) | 0 | 5.68 ms | 5.68 ms | 0.0113 | 0.0249 | 2.54 |
| storm | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 685 | 106 (15%) | 12 | 8.01 s | 12 s | 0.00903 | 0.0225 | 0.249 |
| storm | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 685 | 671 (98%) | 0 | 4.5 s | 22.5 s | 0.00885 | 0.0225 | 0.0621 |
| mixed | memory | 1,000 | 10 | push | – | 180 | 340 | 0 (0%) | 0 | 36.1 µs | 63.3 µs | 0.0121 | 0.0327 | 2.47 |
| mixed | memory | 1,000 | 10 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 2.79 ms | 5.47 ms | 0.0124 | 0.028 | 2.94 |
| mixed | memory | 1,000 | 10 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5 s | 14 s | 0.00963 | 0.0243 | 0.217 |
| mixed | memory | 1,000 | 10 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | 54.3 s | 0.00948 | 0.0242 | 0.0669 |
| mixed | memory | 1,000 | 100 | push | – | 180 | 340 | 0 (0%) | 0 | 51.2 µs | 93.4 µs | 0.0145 | 0.117 | 4.92 |
| mixed | memory | 1,000 | 100 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 5.94 ms | 10.3 ms | 0.0157 | 0.0249 | 6.08 |
| mixed | memory | 1,000 | 100 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5.01 s | 14 s | 0.01 | 0.0235 | 0.444 |
| mixed | memory | 1,000 | 100 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | 54.3 s | 0.00972 | 0.0235 | 0.133 |
| mixed | memory | 1,000 | 1000 | push | – | 180 | 340 | 0 (0%) | 0 | 180 µs | 263 µs | 0.0449 | 0.974 | 35.3 |
| mixed | memory | 1,000 | 1000 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 43.4 ms | 51.5 ms | 0.054 | 0.0998 | 44.3 |
| mixed | memory | 1,000 | 1000 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5.05 s | 14 s | 0.0131 | 0.106 | 3.29 |
| mixed | memory | 1,000 | 1000 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | 54.4 s | 0.0107 | 0.0897 | 0.941 |
| mixed | memory | 10,000 | 10 | push | – | 60 | 1192 | 0 (0%) | 0 | 37.7 µs | 82.9 µs | 0.137 | 0.298 | 3.41 |
| mixed | memory | 10,000 | 10 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 33.2 ms | 113 ms | 0.14 | 0.227 | 3.62 |
| mixed | memory | 10,000 | 10 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.03 s | 14 s | 0.107 | 0.234 | 0.305 |
| mixed | memory | 10,000 | 10 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.106 | 0.273 | 0.194 |
| mixed | memory | 10,000 | 100 | push | – | 60 | 1192 | 0 (0%) | 0 | 53.4 µs | 100 µs | 0.166 | 1.17 | 6.37 |
| mixed | memory | 10,000 | 100 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 63.4 ms | 174 ms | 0.17 | 0.277 | 6.88 |
| mixed | memory | 10,000 | 100 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.06 s | 14.1 s | 0.107 | 0.289 | 0.616 |
| mixed | memory | 10,000 | 100 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.103 | 0.235 | 0.193 |
| mixed | memory | 10,000 | 1000 | push | – | 60 | 1192 | 0 (0%) | 0 | 182 µs | 283 µs | 0.565 | 9.92 | 46.2 |
| mixed | memory | 10,000 | 1000 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 445 ms | 660 ms | 0.579 | 1.17 | 47.6 |
| mixed | memory | 10,000 | 1000 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.44 s | 14.5 s | 0.142 | 1.1 | 3.89 |
| mixed | memory | 10,000 | 1000 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.12 | 1.14 | 1.7 |

Columns are described in `bench/run.py`; every row is in results.csv, per-second data for spike and storm in timeline.csv.
