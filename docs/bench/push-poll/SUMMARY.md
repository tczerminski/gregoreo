# gregoreo benchmark: checks in the write path (push) vs polling (poll)

- commit `a9caf67`, SYNC_METHOD `fdatasync`, Python 3.14.4 (CPython)
- AMD EPYC 9V74 80-Core Processor, 4 CPUs, Linux 7.0.0-1020-azure
- preset `full`, seed 42, started 2026-12-11T23:44:06.999539+00:00, ran 1900.4 s

Data time is virtual: the workload advances a simulated clock and nothing sleeps. Latency is data-time delay plus measured processing wall time; utilization is processing wall time per second of data time (above 1.0 the system cannot keep up in real time). Both models run the same `ThresholdCheck` (for_duration=0) over the same seeded data; `tests/test_bench.py` checks that polling at the scrape interval makes exactly push's decisions.

**Poll here is a model of when a poller looks, not of what it costs.** It runs in the same process and queries the store with a function call: no rule engine process, no HTTP, no query parsing or serialization, no TSDB work. Use it for latency and misses; the cost of real polling (VictoriaMetrics + vmalert as their own processes) is measured by `python -m bench stack`, see STACK.md there.

## Charts

### Push fires 34.4 µs after the anomalous sample is written; polling every 60 s fires 20 s after it at the median

![Push fires 34.4 µs after the anomalous sample is written; polling every 60 s fires 20 s after it at the median](charts/latency.svg)

### With 1,000 varied checks a series matches 13 of them, so push pays 45.5 µs per sample for 1,000 checks

![With 1,000 varied checks a series matches 13 of them, so push pays 45.5 µs per sample for 1,000 checks](charts/mixed.svg)

### A spike is expensive because of new series, not checks: creating 9,000 series takes 0.13 busy s without any checks, 0.56 s with push's K=10

![A spike is expensive because of new series, not checks: creating 9,000 series takes 0.13 busy s without any checks, 0.56 s with push's K=10](charts/timeline-spike.svg)

### A storm of 500 alerts at once barely registers: push's second goes from 0.027 to 0.077 busy s

![A storm of 500 alerts at once barely registers: push's second goes from 0.027 to 0.077 busy s](charts/timeline-storm.svg)

### Polling every 60 s never fires for 91% of the anomalies shorter than 60 s: 82% fall between ticks, 9% merge into an alert still on from an earlier one. Push missed 0 of 120.

![Polling every 60 s never fires for 91% of the anomalies shorter than 60 s: 82% fall between ticks, 9% merge into an alert still on from an earlier one. Push missed 0 of 120.](charts/missed.svg)

### A WAL append is 90% waiting for the disk: 298 µs of 331 µs per sample is the sync (fdatasync); in memory the whole append takes 10.8 µs

![A WAL append is 90% waiting for the disk: 298 µs of 331 µs per sample is the sync (fdatasync); in memory the whole append takes 10.8 µs](charts/wal.svg)

### Syncing once per scrape cuts a WAL append from 331 µs to 14.6 µs per sample at N=100 and 14.1 µs at N=10,000; push then fires 117 ms after the sample, once its scrape is on disk

![Syncing once per scrape cuts a WAL append from 331 µs to 14.6 µs per sample at N=100 and 14.1 µs at N=10,000; push then fires 117 ms after the sample, once its scrape is on disk](charts/group-commit.svg)

## Caveats: read before quoting a number

- **Virtual clock not validated in this run.** Run `uv run python -m bench validate <this dir>` and re-render: it measures how far real-time latency is from the virtual one.
- **Missed = unseen + merged.** An anomaly is missed when it never produced a FIRING. *Unseen*: no tick fell inside it. *Merged*: a tick saw it, but the alert was still firing from an earlier anomaly of the same series, because no tick saw the series recover in between (1163 across poll runs). An operator would see an alert during a merged anomaly, but one raised for something else.
- **Push latency excludes the rest of the scrape.** As specified, push processing is the wall time of the one append that fired. Appends of the same scrape that ran before it are in `queue_p50_ms` / `queue_p99_ms` in results.csv.
- **Poll's query.** `TimeSeriesStore.latest` answers from an inverted label index (the intersection of each matcher pair's series); over all poll runs it is 18% of evaluation time. Each check queries on its own, as a rule in a rule group does, and there is no query cache across checks.
- **The spike measures series creation.** `SeriesRegistry.record` picks a new series id with `max()` over all ids, which is O(N) per new series, so the spike's first second costs up to 0.691 busy s (memory, N=1,000) for push and poll alike. That is a store cost, not a check cost; it was not changed here.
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
| steady memory N=1,000 K=10 poll every 1 s | 3 | 8.89 | 1% | 24.9 | 6% | 0.0338 | 4% |
| steady memory N=1,000 K=10 poll every 15 s | 3 | 8.89 | 1% | 1.95 | 3% | 0.0108 | 0% |
| steady memory N=1,000 K=10 poll every 60 s | 3 | 8.89 | 1% | 0.618 | 16% | 0.00951 | 1% |
| steady memory N=1,000 K=10 push | 3 | 27 | 1% | 18.1 | 2% | 0.027 | 1% |

Push evaluation cost at K=10 is 18.1 µs per sample with a run-to-run range of 0.28 µs: the effect is larger than the noise (threshold: 3x the range).

## All configurations

| scenario | mode | N | K | model | interval | ticks | anomalies | missed | of which merged | latency p50 | latency p99 | utilization | peak 1 s | eval µs/sample |
|---|---|--:|--:|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| steady | memory | 100 | 1 | push | – | 600 | 120 | 0 (0%) | 0 | 34.4 µs | 76.3 µs | 0.00108 | 0.00224 | 1.8 |
| steady | memory | 100 | 1 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 283 µs | 372 µs | 0.00116 | 0.00207 | 2.61 |
| steady | memory | 100 | 1 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4 s | 14 s | 0.000923 | 0.00163 | 0.2 |
| steady | memory | 100 | 1 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.000908 | 0.00164 | 0.0516 |
| steady | memory | 100 | 10 | push | – | 600 | 120 | 0 (0%) | 0 | 143 µs | 210 µs | 0.0027 | 0.00635 | 17.9 |
| steady | memory | 100 | 10 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 2.5 ms | 2.87 ms | 0.00332 | 0.0062 | 24.1 |
| steady | memory | 100 | 10 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4 s | 14 s | 0.00109 | 0.00616 | 1.83 |
| steady | memory | 100 | 10 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.000956 | 0.00602 | 0.535 |
| steady | memory | 100 | 100 | push | – | 600 | 120 | 0 (0%) | 0 | 1.24 ms | 1.37 ms | 0.0186 | 0.0437 | 177 |
| steady | memory | 100 | 100 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 24.5 ms | 28.2 ms | 0.0247 | 0.0523 | 238 |
| steady | memory | 100 | 100 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4.03 s | 14 s | 0.00267 | 0.0526 | 17.7 |
| steady | memory | 100 | 100 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.0014 | 0.0553 | 4.97 |
| steady | memory | 1,000 | 1 | push | – | 180 | 330 | 0 (0%) | 0 | 32.9 µs | 54.8 µs | 0.0109 | 0.023 | 1.95 |
| steady | memory | 1,000 | 1 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 2.61 ms | 28.1 ms | 0.012 | 0.0595 | 3.07 |
| steady | memory | 1,000 | 1 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4 s | 14 s | 0.00911 | 0.0156 | 0.19 |
| steady | memory | 1,000 | 1 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17 s | 54.3 s | 0.00898 | 0.0156 | 0.0573 |
| steady | memory | 1,000 | 10 | push | – | 180 | 330 | 0 (0%) | 0 | 146 µs | 194 µs | 0.0268 | 0.0545 | 17.9 |
| steady | memory | 1,000 | 10 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 24.3 ms | 46.3 ms | 0.0347 | 0.0868 | 25.8 |
| steady | memory | 1,000 | 10 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4.03 s | 14 s | 0.0109 | 0.0667 | 1.94 |
| steady | memory | 1,000 | 10 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17 s | 54.3 s | 0.0095 | 0.0593 | 0.573 |
| steady | memory | 1,000 | 100 | push | – | 180 | 330 | 0 (0%) | 0 | 1.29 ms | 1.56 ms | 0.186 | 0.461 | 177 |
| steady | memory | 1,000 | 100 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 238 ms | 287 ms | 0.249 | 0.525 | 240 |
| steady | memory | 1,000 | 100 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4.28 s | 14.3 s | 0.0276 | 0.533 | 18.7 |
| steady | memory | 1,000 | 100 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17.3 s | 54.6 s | 0.0149 | 0.543 | 5.95 |
| steady | memory | 10,000 | 1 | push | – | 60 | 1186 | 0 (0%) | 0 | 32.4 µs | 61.8 µs | 0.117 | 0.167 | 2.53 |
| steady | memory | 10,000 | 1 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 26.3 ms | 49.7 ms | 0.12 | 0.183 | 2.85 |
| steady | memory | 10,000 | 1 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.03 s | 14 s | 0.0945 | 0.175 | 0.245 |
| steady | memory | 10,000 | 1 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.0929 | 0.164 | 0.0836 |
| steady | memory | 10,000 | 10 | push | – | 60 | 1186 | 0 (0%) | 0 | 147 µs | 214 µs | 0.288 | 0.57 | 19.6 |
| steady | memory | 10,000 | 10 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 255 ms | 349 ms | 0.363 | 0.673 | 26.9 |
| steady | memory | 10,000 | 10 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.27 s | 14.4 s | 0.118 | 0.675 | 2.43 |
| steady | memory | 10,000 | 10 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.103 | 0.669 | 0.925 |
| steady | memory | 10,000 | 100 | push | – | 60 | 1186 | 0 (0%) | 0 | 1.33 ms | 1.58 ms | 1.88 | 5.12 | 179 |
| steady | memory | 10,000 | 100 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 2.56 s | 3.19 s | 2.81 | 5.99 | 272 |
| steady | memory | 10,000 | 100 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 6.65 s | 16.8 s | 0.331 | 5.94 | 24 |
| steady | memory | 10,000 | 100 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.187 | 5.86 | 9.58 |
| steady | wal | 100 | 1 | push | – | 120 | 29 | 0 (0%) | 0 | 463 µs | 10.8 ms | 0.0331 | 0.228 | – |
| steady | wal | 100 | 1 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 334 µs | 464 µs | 0.0233 | 0.0729 | 3.13 |
| steady | wal | 100 | 1 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.023 | 0.0726 | 0.218 |
| steady | wal | 100 | 1 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.023 | 0.0726 | 0.0665 |
| steady | wal | 100 | 10 | push | – | 120 | 29 | 0 (0%) | 0 | 625 µs | 1.41 ms | 0.0281 | 0.0908 | – |
| steady | wal | 100 | 10 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 2.54 ms | 3.5 ms | 0.0254 | 0.075 | 24.8 |
| steady | wal | 100 | 10 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.0232 | 0.0726 | 1.96 |
| steady | wal | 100 | 10 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.023 | 0.0726 | 0.63 |
| steady | wal | 100 | 100 | push | – | 120 | 29 | 0 (0%) | 0 | 1.71 ms | 2.13 ms | 0.0459 | 0.0936 | – |
| steady | wal | 100 | 100 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 24.8 ms | 31.1 ms | 0.0474 | 0.0962 | 244 |
| steady | wal | 100 | 100 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4.03 s | 11 s | 0.0249 | 0.0961 | 19.9 |
| steady | wal | 100 | 100 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.0236 | 0.0931 | 6.38 |
| steady | wal-batch | 100 | 1 | push | – | 120 | 29 | 0 (0%) | 0 | 1.38 ms | 4.38 ms | 0.00146 | 0.0193 | – |
| steady | wal-batch | 100 | 1 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 294 µs | 363 µs | 0.00474 | 0.205 | 2.77 |
| steady | wal-batch | 100 | 1 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.00448 | 0.205 | 0.212 |
| steady | wal-batch | 100 | 1 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.00447 | 0.205 | 0.0635 |
| steady | wal-batch | 100 | 10 | push | – | 120 | 29 | 0 (0%) | 0 | 2.87 ms | 5.79 ms | 0.00278 | 0.0146 | – |
| steady | wal-batch | 100 | 10 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 2.48 ms | 2.6 ms | 0.00687 | 0.207 | 24.1 |
| steady | wal-batch | 100 | 10 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.00466 | 0.205 | 1.97 |
| steady | wal-batch | 100 | 10 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.00453 | 0.205 | 0.617 |
| steady | wal-batch | 100 | 100 | push | – | 120 | 29 | 0 (0%) | 0 | 18.2 ms | 24.6 ms | 0.0174 | 0.0414 | – |
| steady | wal-batch | 100 | 100 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 24.3 ms | 25.6 ms | 0.0283 | 0.229 | 239 |
| steady | wal-batch | 100 | 100 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4.03 s | 11 s | 0.00641 | 0.205 | 19.5 |
| steady | wal-batch | 100 | 100 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.00512 | 0.205 | 6.58 |
| steady | wal-batch | 1,000 | 1 | push | – | 120 | 193 | 0 (0%) | 0 | 9.36 ms | 26.6 ms | 0.0109 | 0.036 | – |
| steady | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 2.57 ms | 3.3 ms | 0.0185 | 0.256 | 2.59 |
| steady | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3 s | 14 s | 0.0161 | 0.254 | 0.193 |
| steady | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8 s | 27.8 s | 0.016 | 0.254 | 0.0621 |
| steady | wal-batch | 1,000 | 10 | push | – | 120 | 193 | 0 (0%) | 0 | 24.6 ms | 199 ms | 0.0337 | 0.199 | – |
| steady | wal-batch | 1,000 | 10 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 24 ms | 36.9 ms | 0.0403 | 0.277 | 24.3 |
| steady | wal-batch | 1,000 | 10 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3.03 s | 14 s | 0.0179 | 0.254 | 1.98 |
| steady | wal-batch | 1,000 | 10 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8.03 s | 27.8 s | 0.0165 | 0.254 | 0.611 |
| steady | wal-batch | 1,000 | 100 | push | – | 120 | 193 | 0 (0%) | 0 | 172 ms | 203 ms | 0.176 | 0.436 | – |
| steady | wal-batch | 1,000 | 100 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 237 ms | 257 ms | 0.255 | 0.525 | 239 |
| steady | wal-batch | 1,000 | 100 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3.27 s | 14.3 s | 0.036 | 0.558 | 20.1 |
| steady | wal-batch | 1,000 | 100 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8.25 s | 28.1 s | 0.0225 | 0.547 | 6.56 |
| steady | wal-batch | 10,000 | 1 | push | – | 60 | 1186 | 0 (0%) | 0 | 117 ms | 621 ms | 0.141 | 0.621 | – |
| steady | wal-batch | 10,000 | 1 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 26.6 ms | 98.6 ms | 0.133 | 0.217 | 2.91 |
| steady | wal-batch | 10,000 | 1 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.03 s | 14 s | 0.106 | 0.207 | 0.228 |
| steady | wal-batch | 10,000 | 1 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.105 | 0.207 | 0.0877 |
| steady | wal-batch | 10,000 | 10 | push | – | 60 | 1186 | 0 (0%) | 0 | 268 ms | 393 ms | 0.291 | 0.565 | – |
| steady | wal-batch | 10,000 | 10 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 265 ms | 345 ms | 0.39 | 0.711 | 27.9 |
| steady | wal-batch | 10,000 | 10 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.27 s | 14.3 s | 0.137 | 0.757 | 2.6 |
| steady | wal-batch | 10,000 | 10 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.121 | 0.756 | 1.03 |
| steady | wal-batch | 10,000 | 100 | push | – | 60 | 1186 | 0 (0%) | 0 | 1.74 s | 2.08 s | 1.84 | 5.03 | – |
| steady | wal-batch | 10,000 | 100 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 2.63 s | 3.38 s | 2.93 | 6.13 | 282 |
| steady | wal-batch | 10,000 | 100 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 6.76 s | 16.9 s | 0.345 | 6.13 | 24.1 |
| steady | wal-batch | 10,000 | 100 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.202 | 6 | 9.76 |
| spike | memory | 100 | 1 | push | – | 600 | 117 | 0 (0%) | 0 | 33.3 µs | 80.9 µs | 0.00154 | 0.0149 | 1.12 |
| spike | memory | 100 | 1 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 2.37 ms | 2.51 ms | 0.00305 | 0.0155 | 11.6 |
| spike | memory | 100 | 1 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5 s | 14 s | 0.00151 | 0.0251 | 0.938 |
| spike | memory | 100 | 1 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14 s | 58 s | 0.00141 | 0.0109 | 0.21 |
| spike | memory | 100 | 10 | push | – | 600 | 117 | 0 (0%) | 0 | 141 µs | 225 µs | 0.00383 | 0.0521 | 16.9 |
| spike | memory | 100 | 10 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 23.1 ms | 44.1 ms | 0.0183 | 0.0695 | 117 |
| spike | memory | 100 | 10 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5.02 s | 14 s | 0.00249 | 0.0568 | 7.68 |
| spike | memory | 100 | 10 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14 s | 58 s | 0.00167 | 0.0484 | 2.03 |
| spike | memory | 100 | 100 | push | – | 600 | 117 | 0 (0%) | 0 | 1.23 ms | 1.45 ms | 0.0261 | 0.441 | 171 |
| spike | memory | 100 | 100 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 229 ms | 235 ms | 0.163 | 0.502 | 1.11e+03 |
| spike | memory | 100 | 100 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5.23 s | 14.2 s | 0.0125 | 0.536 | 77 |
| spike | memory | 100 | 100 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14.2 s | 58.2 s | 0.00445 | 0.542 | 21.2 |
| spike | memory | 1,000 | 1 | push | – | 180 | 350 | 0 (0%) | 0 | 32.6 µs | 98.7 µs | 0.0285 | 0.17 | 2.34 |
| spike | memory | 1,000 | 1 | poll | 1 s | 180 | 350 | 0 (0%) | 0 | 8.44 ms | 85.1 ms | 0.0421 | 0.177 | 7.79 |
| spike | memory | 1,000 | 1 | poll | 15 s | 12 | 350 | 174 (50%) | 17 | 5 s | 14 s | 0.0244 | 0.177 | 0.7 |
| spike | memory | 1,000 | 1 | poll | 60 s | 3 | 350 | 286 (82%) | 5 | 13.5 s | 54.4 s | 0.0231 | 0.176 | 0.176 |
| spike | memory | 1,000 | 10 | push | – | 180 | 350 | 0 (0%) | 0 | 146 µs | 238 µs | 0.0692 | 0.559 | 18.6 |
| spike | memory | 1,000 | 10 | poll | 1 s | 180 | 350 | 0 (0%) | 0 | 28.1 ms | 337 ms | 0.204 | 0.691 | 72.7 |
| spike | memory | 1,000 | 10 | poll | 15 s | 12 | 350 | 174 (50%) | 17 | 5.03 s | 14.2 s | 0.0358 | 0.629 | 5.27 |
| spike | memory | 1,000 | 10 | poll | 60 s | 3 | 350 | 286 (82%) | 5 | 14 s | 54.9 s | 0.0273 | 0.673 | 1.87 |
| spike | wal | 100 | 1 | push | – | 120 | 30 | 0 (0%) | 0 | 459 µs | 999 µs | 0.071 | 0.296 | – |
| spike | wal | 100 | 1 | poll | 1 s | 120 | 30 | 0 (0%) | 0 | 2.44 ms | 2.91 ms | 0.0855 | 0.418 | 5.89 |
| spike | wal | 100 | 1 | poll | 15 s | 8 | 30 | 15 (50%) | 4 | 3 s | 12.6 s | 0.0837 | 0.42 | 0.405 |
| spike | wal | 100 | 1 | poll | 60 s | 2 | 30 | 25 (83%) | 0 | 6 s | 23.6 s | 0.0837 | 0.415 | 0.137 |
| spike | wal-batch | 100 | 1 | push | – | 120 | 30 | 0 (0%) | 0 | 1.34 ms | 59.3 ms | 0.00474 | 0.0635 | – |
| spike | wal-batch | 100 | 1 | poll | 1 s | 120 | 30 | 0 (0%) | 0 | 2.34 ms | 2.48 ms | 0.00522 | 0.0839 | 5.16 |
| spike | wal-batch | 100 | 1 | poll | 15 s | 8 | 30 | 15 (50%) | 4 | 3 s | 12.6 s | 0.00367 | 0.0814 | 0.398 |
| spike | wal-batch | 100 | 1 | poll | 60 s | 2 | 30 | 25 (83%) | 0 | 6 s | 23.6 s | 0.00359 | 0.0814 | 0.14 |
| spike | wal-batch | 1,000 | 1 | push | – | 120 | 265 | 0 (0%) | 0 | 9.82 ms | 359 ms | 0.0527 | 0.359 | – |
| spike | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 265 | 0 (0%) | 0 | 25 ms | 63 ms | 0.0643 | 0.422 | 5.91 |
| spike | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 265 | 153 (58%) | 16 | 3.04 s | 14.1 s | 0.0465 | 0.396 | 0.437 |
| spike | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 265 | 234 (88%) | 0 | 7.05 s | 29.1 s | 0.0456 | 0.396 | 0.147 |
| storm | memory | 100 | 1 | push | – | 600 | 183 | 0 (0%) | 0 | 29.9 µs | 46.4 µs | 0.00107 | 0.00322 | 1.53 |
| storm | memory | 100 | 1 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 293 µs | 591 µs | 0.00118 | 0.00208 | 2.71 |
| storm | memory | 100 | 1 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8 s | 13 s | 0.000933 | 0.00164 | 0.208 |
| storm | memory | 100 | 1 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.3 s | 0.000918 | 0.00163 | 0.0513 |
| storm | memory | 100 | 10 | push | – | 600 | 183 | 0 (0%) | 0 | 134 µs | 172 µs | 0.00263 | 0.00756 | 17.1 |
| storm | memory | 100 | 10 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 2.52 ms | 5.77 ms | 0.00335 | 0.0129 | 24.4 |
| storm | memory | 100 | 10 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8.01 s | 13 s | 0.00111 | 0.00684 | 1.94 |
| storm | memory | 100 | 10 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.3 s | 0.000963 | 0.0061 | 0.502 |
| storm | memory | 100 | 100 | push | – | 600 | 183 | 0 (0%) | 0 | 1.17 ms | 3.77 ms | 0.0181 | 0.0674 | 172 |
| storm | memory | 100 | 100 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 25 ms | 56.7 ms | 0.025 | 0.0582 | 241 |
| storm | memory | 100 | 100 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8.06 s | 13 s | 0.00283 | 0.0597 | 19.2 |
| storm | memory | 100 | 100 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.3 s | 0.00141 | 0.0561 | 5.01 |
| storm | memory | 1,000 | 1 | push | – | 180 | 774 | 0 (0%) | 0 | 24 µs | 52.3 µs | 0.011 | 0.0235 | 2.04 |
| storm | memory | 1,000 | 1 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 5.78 ms | 5.78 ms | 0.012 | 0.0622 | 3.11 |
| storm | memory | 1,000 | 1 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8.01 s | 13 s | 0.00915 | 0.0157 | 0.224 |
| storm | memory | 1,000 | 1 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.5 s | 50.2 s | 0.00898 | 0.0157 | 0.0569 |
| storm | memory | 1,000 | 10 | push | – | 180 | 774 | 0 (0%) | 0 | 119 µs | 211 µs | 0.0275 | 0.0794 | 18.6 |
| storm | memory | 1,000 | 10 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 57.5 ms | 57.5 ms | 0.0339 | 0.0663 | 25 |
| storm | memory | 1,000 | 10 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8.06 s | 13 s | 0.0112 | 0.0669 | 2.25 |
| storm | memory | 1,000 | 10 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.5 s | 50.2 s | 0.00954 | 0.0674 | 0.613 |
| storm | memory | 1,000 | 100 | push | – | 180 | 774 | 0 (0%) | 0 | 1.09 ms | 1.43 ms | 0.19 | 0.69 | 181 |
| storm | memory | 1,000 | 100 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 588 ms | 588 ms | 0.255 | 0.648 | 246 |
| storm | memory | 1,000 | 100 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8.6 s | 13.5 s | 0.031 | 0.609 | 22 |
| storm | memory | 1,000 | 100 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.8 s | 50.5 s | 0.0151 | 0.547 | 6.21 |
| storm | memory | 10,000 | 1 | push | – | 60 | 5871 | 0 (0%) | 0 | 24.1 µs | 49.5 µs | 0.12 | 0.191 | 2.92 |
| storm | memory | 10,000 | 1 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 58.8 ms | 64.6 ms | 0.121 | 0.197 | 3.09 |
| storm | memory | 10,000 | 1 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 8.06 s | 8.06 s | 0.0933 | 0.189 | 0.277 |
| storm | memory | 10,000 | 1 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.092 | 0.223 | 0.146 |
| storm | memory | 10,000 | 10 | push | – | 60 | 5871 | 0 (0%) | 0 | 121 µs | 198 µs | 0.31 | 0.854 | 21.8 |
| storm | memory | 10,000 | 10 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 586 ms | 586 ms | 0.384 | 0.752 | 29.2 |
| storm | memory | 10,000 | 10 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 8.59 s | 8.59 s | 0.12 | 0.717 | 2.92 |
| storm | memory | 10,000 | 10 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.101 | 0.735 | 1 |
| storm | memory | 10,000 | 100 | push | – | 60 | 5871 | 0 (0%) | 0 | 1.12 ms | 1.52 ms | 2.11 | 7.79 | 202 |
| storm | memory | 10,000 | 100 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 6.03 s | 6.03 s | 3.01 | 6.12 | 292 |
| storm | memory | 10,000 | 100 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 14.4 s | 14.4 s | 0.403 | 6.46 | 30.5 |
| storm | memory | 10,000 | 100 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.195 | 5.95 | 9.72 |
| storm | wal | 100 | 1 | push | – | 120 | 69 | 0 (0%) | 0 | 435 µs | 3.66 ms | 0.023 | 0.103 | – |
| storm | wal | 100 | 1 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 655 µs | 655 µs | 0.0261 | 0.146 | 3.27 |
| storm | wal | 100 | 1 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | 12.2 s | 0.0258 | 0.147 | 0.281 |
| storm | wal | 100 | 1 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.0258 | 0.146 | 0.0605 |
| storm | wal | 100 | 10 | push | – | 120 | 69 | 0 (0%) | 0 | 548 µs | 935 µs | 0.024 | 0.0616 | – |
| storm | wal | 100 | 10 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 5.64 ms | 5.64 ms | 0.0283 | 0.148 | 25.1 |
| storm | wal | 100 | 10 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8.01 s | 12.2 s | 0.0261 | 0.152 | 2.47 |
| storm | wal | 100 | 10 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.0259 | 0.146 | 0.603 |
| storm | wal | 100 | 100 | push | – | 120 | 69 | 0 (0%) | 0 | 1.52 ms | 5.74 ms | 0.0467 | 0.16 | – |
| storm | wal | 100 | 100 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 56 ms | 56 ms | 0.0502 | 0.17 | 244 |
| storm | wal | 100 | 100 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8.06 s | 12.2 s | 0.0282 | 0.203 | 24.3 |
| storm | wal | 100 | 100 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.0265 | 0.146 | 6.45 |
| storm | wal-batch | 100 | 1 | push | – | 120 | 69 | 0 (0%) | 0 | 1.75 ms | 1.75 ms | 0.00132 | 0.0107 | – |
| storm | wal-batch | 100 | 1 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 598 µs | 598 µs | 0.0019 | 0.0485 | 2.61 |
| storm | wal-batch | 100 | 1 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | 12.2 s | 0.00167 | 0.0482 | 0.259 |
| storm | wal-batch | 100 | 1 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.00165 | 0.0482 | 0.0605 |
| storm | wal-batch | 1,000 | 1 | push | – | 120 | 685 | 0 (0%) | 0 | 13.4 ms | 45.7 ms | 0.0156 | 0.147 | – |
| storm | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 685 | 0 (0%) | 0 | 5.53 ms | 5.53 ms | 0.0128 | 0.0932 | 2.48 |
| storm | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 685 | 106 (15%) | 12 | 8.01 s | 12 s | 0.0105 | 0.0902 | 0.243 |
| storm | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 685 | 671 (98%) | 0 | 4.5 s | 22.5 s | 0.0103 | 0.0902 | 0.0619 |
| mixed | memory | 1,000 | 10 | push | – | 180 | 340 | 0 (0%) | 0 | 34.9 µs | 58.4 µs | 0.012 | 0.0322 | 2.67 |
| mixed | memory | 1,000 | 10 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 2.8 ms | 13.5 ms | 0.0123 | 0.0282 | 2.96 |
| mixed | memory | 1,000 | 10 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5 s | 14 s | 0.00958 | 0.0241 | 0.219 |
| mixed | memory | 1,000 | 10 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | 54.3 s | 0.00943 | 0.0241 | 0.0673 |
| mixed | memory | 1,000 | 100 | push | – | 180 | 340 | 0 (0%) | 0 | 48.7 µs | 82.7 µs | 0.0142 | 0.118 | 4.8 |
| mixed | memory | 1,000 | 100 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 5.83 ms | 8.62 ms | 0.0152 | 0.0232 | 5.9 |
| mixed | memory | 1,000 | 100 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5.01 s | 14 s | 0.00978 | 0.0227 | 0.44 |
| mixed | memory | 1,000 | 100 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | 54.3 s | 0.00947 | 0.0228 | 0.131 |
| mixed | memory | 1,000 | 1000 | push | – | 180 | 340 | 0 (0%) | 0 | 171 µs | 246 µs | 0.0434 | 0.982 | 34.1 |
| mixed | memory | 1,000 | 1000 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 43 ms | 58.3 ms | 0.0533 | 0.102 | 43.7 |
| mixed | memory | 1,000 | 1000 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5.05 s | 14 s | 0.0128 | 0.105 | 3.27 |
| mixed | memory | 1,000 | 1000 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | 54.4 s | 0.0106 | 0.0903 | 0.974 |
| mixed | memory | 10,000 | 10 | push | – | 60 | 1192 | 0 (0%) | 0 | 35.2 µs | 68.8 µs | 0.132 | 0.29 | 3.18 |
| mixed | memory | 10,000 | 10 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 30.4 ms | 97.8 ms | 0.134 | 0.22 | 3.34 |
| mixed | memory | 10,000 | 10 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.03 s | 14 s | 0.103 | 0.219 | 0.275 |
| mixed | memory | 10,000 | 10 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.102 | 0.259 | 0.182 |
| mixed | memory | 10,000 | 100 | push | – | 60 | 1192 | 0 (0%) | 0 | 53.4 µs | 89.5 µs | 0.164 | 1.17 | 6.36 |
| mixed | memory | 10,000 | 100 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 61 ms | 162 ms | 0.165 | 0.263 | 6.65 |
| mixed | memory | 10,000 | 100 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.06 s | 14.1 s | 0.105 | 0.283 | 0.59 |
| mixed | memory | 10,000 | 100 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.101 | 0.235 | 0.195 |
| mixed | memory | 10,000 | 1000 | push | – | 60 | 1192 | 0 (0%) | 0 | 179 µs | 278 µs | 0.556 | 10.1 | 45.5 |
| mixed | memory | 10,000 | 1000 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 438 ms | 601 ms | 0.558 | 1.09 | 45.5 |
| mixed | memory | 10,000 | 1000 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.44 s | 14.5 s | 0.141 | 1.03 | 3.77 |
| mixed | memory | 10,000 | 1000 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.119 | 1.08 | 1.6 |

Columns are described in `bench/run.py`; every row is in results.csv, per-second data for spike and storm in timeline.csv.
