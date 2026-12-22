# gregoreo benchmark: checks in the write path (push) vs polling (poll)

- commit `f537d2a`, SYNC_METHOD `fdatasync`, Python 3.14.4 (CPython)
- Intel(R) Xeon(R) Platinum 8370C CPU @ 2.80GHz, 4 CPUs, Linux 7.0.0-1024-azure
- preset `full`, seed 42, started 2026-12-22T13:57:10.677041+00:00, ran 5011.8 s

Data time is virtual: the workload advances a simulated clock and nothing sleeps. Push's latency is data-time delay plus measured processing wall time; poll's rows give the data-time delay alone. Utilization is push's processing wall time per second of data time (above 1.0 the system cannot keep up in real time). Both models run the same `Check` (no debounce) over the same seeded data; `tests/test_bench.py` checks that polling at the scrape interval makes exactly push's decisions.

**Poll here is a model of when a poller looks, not of what it costs.** It runs in the same process and queries the store with a function call: no rule engine process, no HTTP, no query parsing or serialization, no TSDB work. Use it for data-time delay and misses; the cost of real polling (VictoriaMetrics + vmalert as their own processes) is measured by `python -m bench stack`, see STACK.md there.

## Charts

### Push fires 104 µs after the anomalous sample is written at the median, with 10,000 series

![Push fires 104 µs after the anomalous sample is written at the median, with 10,000 series](charts/latency.svg)

### With 1,000 varied checks a series matches 13 of them, so push pays 176 µs per sample for 1,000 checks

![With 1,000 varied checks a series matches 13 of them, so push pays 176 µs per sample for 1,000 checks](charts/mixed.svg)

### A spike is expensive because of new series, not checks: creating 9,000 series takes 0.36 busy s without any checks, 1.8 s with push's K=10

![A spike is expensive because of new series, not checks: creating 9,000 series takes 0.36 busy s without any checks, 1.8 s with push's K=10](charts/timeline-spike.svg)

### A storm of 500 alerts at once barely registers: push's second goes from 0.12 to 0.28 busy s

![A storm of 500 alerts at once barely registers: push's second goes from 0.12 to 0.28 busy s](charts/timeline-storm.svg)

### Polling every 60 s never fires for 91% of the anomalies shorter than 60 s: 82% fall between ticks, 9% merge into an alert still on from an earlier one. Push missed 0 of 120.

![Polling every 60 s never fires for 91% of the anomalies shorter than 60 s: 82% fall between ticks, 9% merge into an alert still on from an earlier one. Push missed 0 of 120.](charts/missed.svg)

### A WAL append is 67% waiting for the disk: 177 µs of 265 µs per sample is the sync (fdatasync); in memory the whole append takes 43.8 µs

![A WAL append is 67% waiting for the disk: 177 µs of 265 µs per sample is the sync (fdatasync); in memory the whole append takes 43.8 µs](charts/wal.svg)

### Syncing once per scrape cuts a WAL append from 265 µs to 31.7 µs per sample at N=100 and 29.4 µs at N=10,000; push then fires 281 ms after the sample, once its scrape is on disk

![Syncing once per scrape cuts a WAL append from 265 µs to 31.7 µs per sample at N=100 and 29.4 µs at N=10,000; push then fires 281 ms after the sample, once its scrape is on disk](charts/group-commit.svg)

## Caveats: read before quoting a number

- **Virtual clock not validated in this run.** Run `uv run python -m bench validate <this dir>` and re-render: it measures how far real-time latency is from the virtual one.
- **Missed = unseen + merged.** An anomaly is missed when it never produced a FIRING. *Unseen*: no tick fell inside it. *Merged*: a tick saw it, but the alert was still firing from an earlier anomaly of the same series, because no tick saw the series recover in between (1163 across poll runs). An operator would see an alert during a merged anomaly, but one raised for something else.
- **Push latency excludes the rest of the scrape.** As specified, push processing is the wall time of the one append that fired. Appends of the same scrape that ran before it are in `queue_p50_ms` / `queue_p99_ms` in results.csv.
- **The spike measures series creation.** The spike's first second costs up to 1.8 busy s (memory, N=1,000) for push. That is a store cost, not a check cost.
- **Poll keeps evaluating series that stopped.** After the spike, its extra series have no new samples, but their last sample is still the latest at or before each tick, so poll evaluates them; Prometheus would mark them stale after 5 minutes. No spike series has an anomaly, so no decision changes.
- **Mixed checks are one synthetic rule set.** Most select one job and metric, a few a whole metric, a handful every series (see `bench/rules.py`); at K=1000 a series matches 13.3 checks on average. Push routes a sample only to the checks that select its series (decided once, when the series is defined), so it pays per matching check per sample; poll pays per matching series per tick. A real rule set may be more or less selective.
- **No evaluation cost per sample in WAL modes.** Push's evaluation cost is a difference of two write times; run-to-run variation of the syncs dwarfs it, so it is left empty.
- **Group commit trades latency for syncs.** In `wal-batch` each scrape is one `append_batch`: one sync per scrape (a scrape over 64 KiB is split into several records, each synced), and checks see a sample only once its batch is durable. Push latency and processing there are the whole batch's wall time, so they grow with N, unlike in the other modes, where they are one append's. Poll's data-time delay does not count writing the scrape that made the sample visible, so next to group commit it is the more flattering of the two.
- **Short runs have few ticks.** Data time shrinks with N, so some polls tick only a few times (memory N=1,000 every 60 s: 3 tick(s), memory N=10,000 every 15 s: 4 tick(s), memory N=10,000 every 60 s: 1 tick(s), wal N=100 every 60 s: 2 tick(s), wal-batch N=100 every 60 s: 2 tick(s), wal-batch N=1,000 every 60 s: 2 tick(s), wal-batch N=10,000 every 15 s: 4 tick(s), wal-batch N=10,000 every 60 s: 1 tick(s)). Their delay and miss statistics are not a fair average, and the miss chart uses the N with the longest run instead.
- **Storm phase.** The storm starts at half the run plus 7 s, off the ticks on purpose (memory N=100: t=307 s, 7 s after a 15 s tick, 7 s after a 60 s tick; memory N=1,000: t=97 s, 7 s after a 15 s tick, 37 s after a 60 s tick; memory N=10,000: t=37 s, 7 s after a 15 s tick, 37 s after a 60 s tick; wal N=100: t=67 s, 7 s after a 15 s tick, 7 s after a 60 s tick; wal-batch N=100: t=67 s, 7 s after a 15 s tick, 7 s after a 60 s tick; wal-batch N=1,000: t=67 s, 7 s after a 15 s tick, 7 s after a 60 s tick). Starting on a tick would be poll's best case, just before one its worst; this is one arbitrary phase, and the storm rows' poll delay depends on it.
- **One run per configuration.** Except the repeated configuration in Noise, every number is a single run; read small differences against the noise table.
- **Poll reports no cost.** Poll's write pass has no checks; each poll interval is a separate evaluator over that same pass, reported by its outcomes and its data-time delay only: its latency would add its tick time, a cost. Its write time is the no-check baseline of push's evaluation cost.

## Caps

- Data time shrinks with N (memory: N=100 600 s, N=1000 180 s, N=10000 60 s): the benchmark spends about 3.5 s of CPU per second of data on N=10000 x K=100, push and the three pollers together.
- With 60 s of data, N=10000 sees a single 60 s poll tick: its delay and miss statistics come from smaller N.
- WAL mode runs only N=100 (120 s of data): one sync per sample makes N=1000 already slower than real time on a laptop SSD.
- Spike (10x series for 30 s) runs up to N=1000 in memory mode (N=10000 would mean 100k series), at N=1000 only up to K=10 (K=100 alone took six minutes), and only with K=1 in WAL mode.
- Mixed (varied, selective checks) runs in memory mode only, N in {1000, 10000}, K in {10, 100, 1000}.
- Group commit (wal-batch: one append_batch, so one sync, per scrape) runs steady at N in {100, 1000, 10000} (120, 120, 60 s of data), K in {1, 10, 100}; spike and storm only up to N=1000 and with K=1.

Skipped by the caps (25): `mixed memory N=100`, `spike memory N=1000 K=100`, `spike memory N=10000 K=1`, `spike memory N=10000 K=10`, `spike memory N=10000 K=100`, `spike wal N=100 K=10`, `spike wal N=100 K=100`, `mixed wal N=100`, `spike wal-batch N=100 K=10`, `spike wal-batch N=100 K=100`, `storm wal-batch N=100 K=10`, `storm wal-batch N=100 K=100`, `mixed wal-batch N=100`, `spike wal-batch N=1000 K=10`, `spike wal-batch N=1000 K=100`, `storm wal-batch N=1000 K=10`, `storm wal-batch N=1000 K=100`, `mixed wal-batch N=1000`, `spike wal-batch N=10000 K=1`, `spike wal-batch N=10000 K=10`, `spike wal-batch N=10000 K=100`, `storm wal-batch N=10000 K=1`, `storm wal-batch N=10000 K=10`, `storm wal-batch N=10000 K=100`, `mixed wal-batch N=10000`.

## Noise

One configuration runs several times. Spread = (max − min) / mean over the runs.

| configuration | runs | write µs/sample | spread | eval µs/sample | spread | utilization | spread |
|---|--:|--:|--:|--:|--:|--:|--:|
| steady memory N=1,000 K=10 poll every 1 s | 3 | 27.2 | 1% | – | – | – | – |
| steady memory N=1,000 K=10 poll every 15 s | 3 | 27.2 | 1% | – | – | – | – |
| steady memory N=1,000 K=10 poll every 60 s | 3 | 27.2 | 1% | – | – | – | – |
| steady memory N=1,000 K=10 push | 3 | 121 | 1% | 94 | 1% | 0.121 | 1% |

Push evaluation cost at K=10 is 94 µs per sample with a run-to-run range of 0.91 µs: the effect is larger than the noise (threshold: 3x the range).

## All configurations

| scenario | mode | N | K | model | interval | ticks | anomalies | missed | of which merged | delay p50 | latency p50 | latency p99 | utilization | peak 1 s | eval µs/sample |
|---|---|--:|--:|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| steady | memory | 100 | 1 | push | – | 600 | 120 | 0 (0%) | 0 | 0 s | 111 µs | 202 µs | 0.00438 | 0.00666 | 15.8 |
| steady | memory | 100 | 1 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | memory | 100 | 1 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4 s | – | – | – | – | – |
| steady | memory | 100 | 1 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | – | – | – | – | – |
| steady | memory | 100 | 10 | push | – | 600 | 120 | 0 (0%) | 0 | 0 s | 480 µs | 539 µs | 0.0123 | 0.0211 | 94.7 |
| steady | memory | 100 | 10 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | memory | 100 | 10 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4 s | – | – | – | – | – |
| steady | memory | 100 | 10 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | – | – | – | – | – |
| steady | memory | 100 | 100 | push | – | 600 | 120 | 0 (0%) | 0 | 0 s | 5.06 ms | 6.91 ms | 0.0878 | 0.143 | 850 |
| steady | memory | 100 | 100 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | memory | 100 | 100 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4 s | – | – | – | – | – |
| steady | memory | 100 | 100 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | – | – | – | – | – |
| steady | memory | 1,000 | 1 | push | – | 180 | 330 | 0 (0%) | 0 | 0 s | 112 µs | 155 µs | 0.0438 | 0.0628 | 16.8 |
| steady | memory | 1,000 | 1 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | memory | 1,000 | 1 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4 s | – | – | – | – | – |
| steady | memory | 1,000 | 1 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17 s | – | – | – | – | – |
| steady | memory | 1,000 | 10 | push | – | 180 | 330 | 0 (0%) | 0 | 0 s | 483 µs | 544 µs | 0.121 | 0.183 | 94.4 |
| steady | memory | 1,000 | 10 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | memory | 1,000 | 10 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4 s | – | – | – | – | – |
| steady | memory | 1,000 | 10 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17 s | – | – | – | – | – |
| steady | memory | 1,000 | 100 | push | – | 180 | 330 | 0 (0%) | 0 | 0 s | 5.01 ms | 35.2 ms | 0.877 | 1.44 | 850 |
| steady | memory | 1,000 | 100 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | memory | 1,000 | 100 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4 s | – | – | – | – | – |
| steady | memory | 1,000 | 100 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17 s | – | – | – | – | – |
| steady | memory | 10,000 | 1 | push | – | 60 | 1186 | 0 (0%) | 0 | 0 s | 104 µs | 157 µs | 0.441 | 0.613 | 16.6 |
| steady | memory | 10,000 | 1 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | memory | 10,000 | 1 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4 s | – | – | – | – | – |
| steady | memory | 10,000 | 1 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | – | – | – | – |
| steady | memory | 10,000 | 10 | push | – | 60 | 1186 | 0 (0%) | 0 | 0 s | 484 µs | 540 µs | 1.23 | 1.85 | 95.8 |
| steady | memory | 10,000 | 10 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | memory | 10,000 | 10 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4 s | – | – | – | – | – |
| steady | memory | 10,000 | 10 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | – | – | – | – |
| steady | memory | 10,000 | 100 | push | – | 60 | 1186 | 0 (0%) | 0 | 0 s | 5.06 ms | 5.69 ms | 8.95 | 15.4 | 868 |
| steady | memory | 10,000 | 100 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | memory | 10,000 | 100 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4 s | – | – | – | – | – |
| steady | memory | 10,000 | 100 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | – | – | – | – |
| steady | wal | 100 | 1 | push | – | 120 | 29 | 0 (0%) | 0 | 0 s | 1.04 ms | 2.1 ms | 0.0265 | 0.0583 | – |
| steady | wal | 100 | 1 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | wal | 100 | 1 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | – | – | – | – | – |
| steady | wal | 100 | 1 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | – | – | – | – | – |
| steady | wal | 100 | 10 | push | – | 120 | 29 | 0 (0%) | 0 | 0 s | 1.7 ms | 2.79 ms | 0.0343 | 0.0626 | – |
| steady | wal | 100 | 10 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | wal | 100 | 10 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | – | – | – | – | – |
| steady | wal | 100 | 10 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | – | – | – | – | – |
| steady | wal | 100 | 100 | push | – | 120 | 29 | 0 (0%) | 0 | 0 s | 8.29 ms | 9.19 ms | 0.12 | 0.198 | – |
| steady | wal | 100 | 100 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | wal | 100 | 100 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | – | – | – | – | – |
| steady | wal | 100 | 100 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | – | – | – | – | – |
| steady | wal-batch | 100 | 1 | push | – | 120 | 29 | 0 (0%) | 0 | 0 s | 3.63 ms | 3.93 ms | 0.00317 | 0.00794 | – |
| steady | wal-batch | 100 | 1 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | wal-batch | 100 | 1 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | – | – | – | – | – |
| steady | wal-batch | 100 | 1 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | – | – | – | – | – |
| steady | wal-batch | 100 | 10 | push | – | 120 | 29 | 0 (0%) | 0 | 0 s | 11.1 ms | 13 ms | 0.0104 | 0.0199 | – |
| steady | wal-batch | 100 | 10 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | wal-batch | 100 | 10 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | – | – | – | – | – |
| steady | wal-batch | 100 | 10 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | – | – | – | – | – |
| steady | wal-batch | 100 | 100 | push | – | 120 | 29 | 0 (0%) | 0 | 0 s | 85.6 ms | 94.5 ms | 0.0819 | 0.131 | – |
| steady | wal-batch | 100 | 100 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | wal-batch | 100 | 100 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | – | – | – | – | – |
| steady | wal-batch | 100 | 100 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | – | – | – | – | – |
| steady | wal-batch | 1,000 | 1 | push | – | 120 | 193 | 0 (0%) | 0 | 0 s | 27.2 ms | 34.5 ms | 0.0275 | 0.0505 | – |
| steady | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3 s | – | – | – | – | – |
| steady | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8 s | – | – | – | – | – |
| steady | wal-batch | 1,000 | 10 | push | – | 120 | 193 | 0 (0%) | 0 | 0 s | 103 ms | 115 ms | 0.103 | 0.17 | – |
| steady | wal-batch | 1,000 | 10 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | wal-batch | 1,000 | 10 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3 s | – | – | – | – | – |
| steady | wal-batch | 1,000 | 10 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8 s | – | – | – | – | – |
| steady | wal-batch | 1,000 | 100 | push | – | 120 | 193 | 0 (0%) | 0 | 0 s | 856 ms | 926 ms | 0.856 | 1.36 | – |
| steady | wal-batch | 1,000 | 100 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | wal-batch | 1,000 | 100 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3 s | – | – | – | – | – |
| steady | wal-batch | 1,000 | 100 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8 s | – | – | – | – | – |
| steady | wal-batch | 10,000 | 1 | push | – | 60 | 1186 | 0 (0%) | 0 | 0 s | 281 ms | 370 ms | 0.294 | 0.498 | – |
| steady | wal-batch | 10,000 | 1 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | wal-batch | 10,000 | 1 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4 s | – | – | – | – | – |
| steady | wal-batch | 10,000 | 1 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | – | – | – | – |
| steady | wal-batch | 10,000 | 10 | push | – | 60 | 1186 | 0 (0%) | 0 | 0 s | 1.08 s | 1.21 s | 1.09 | 1.8 | – |
| steady | wal-batch | 10,000 | 10 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | wal-batch | 10,000 | 10 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4 s | – | – | – | – | – |
| steady | wal-batch | 10,000 | 10 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | – | – | – | – |
| steady | wal-batch | 10,000 | 100 | push | – | 60 | 1186 | 0 (0%) | 0 | 0 s | 9.06 s | 9.52 s | 9.03 | 14.7 | – |
| steady | wal-batch | 10,000 | 100 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | wal-batch | 10,000 | 100 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4 s | – | – | – | – | – |
| steady | wal-batch | 10,000 | 100 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | – | – | – | – |
| spike | memory | 100 | 1 | push | – | 600 | 117 | 0 (0%) | 0 | 0 s | 106 µs | 155 µs | 0.00632 | 0.0586 | 15.9 |
| spike | memory | 100 | 1 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| spike | memory | 100 | 1 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5 s | – | – | – | – | – |
| spike | memory | 100 | 1 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14 s | – | – | – | – | – |
| spike | memory | 100 | 10 | push | – | 600 | 117 | 0 (0%) | 0 | 0 s | 476 µs | 502 µs | 0.0175 | 0.177 | 92.7 |
| spike | memory | 100 | 10 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| spike | memory | 100 | 10 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5 s | – | – | – | – | – |
| spike | memory | 100 | 10 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14 s | – | – | – | – | – |
| spike | memory | 100 | 100 | push | – | 600 | 117 | 0 (0%) | 0 | 0 s | 4.99 ms | 7.6 ms | 0.126 | 1.38 | 840 |
| spike | memory | 100 | 100 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| spike | memory | 100 | 100 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5 s | – | – | – | – | – |
| spike | memory | 100 | 100 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14 s | – | – | – | – | – |
| spike | memory | 1,000 | 1 | push | – | 180 | 350 | 0 (0%) | 0 | 0 s | 107 µs | 156 µs | 0.11 | 0.594 | 16.6 |
| spike | memory | 1,000 | 1 | poll | 1 s | 180 | 350 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| spike | memory | 1,000 | 1 | poll | 15 s | 12 | 350 | 174 (50%) | 17 | 5 s | – | – | – | – | – |
| spike | memory | 1,000 | 1 | poll | 60 s | 3 | 350 | 286 (82%) | 5 | 13.5 s | – | – | – | – | – |
| spike | memory | 1,000 | 10 | push | – | 180 | 350 | 0 (0%) | 0 | 0 s | 483 µs | 586 µs | 0.307 | 1.8 | 95.3 |
| spike | memory | 1,000 | 10 | poll | 1 s | 180 | 350 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| spike | memory | 1,000 | 10 | poll | 15 s | 12 | 350 | 174 (50%) | 17 | 5 s | – | – | – | – | – |
| spike | memory | 1,000 | 10 | poll | 60 s | 3 | 350 | 286 (82%) | 5 | 13.5 s | – | – | – | – | – |
| spike | wal | 100 | 1 | push | – | 120 | 30 | 0 (0%) | 0 | 0 s | 997 µs | 1.36 ms | 0.0842 | 0.426 | – |
| spike | wal | 100 | 1 | poll | 1 s | 120 | 30 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| spike | wal | 100 | 1 | poll | 15 s | 8 | 30 | 15 (50%) | 4 | 3 s | – | – | – | – | – |
| spike | wal | 100 | 1 | poll | 60 s | 2 | 30 | 25 (83%) | 0 | 6 s | – | – | – | – | – |
| spike | wal-batch | 100 | 1 | push | – | 120 | 30 | 0 (0%) | 0 | 0 s | 3.8 ms | 28.6 ms | 0.00924 | 0.0505 | – |
| spike | wal-batch | 100 | 1 | poll | 1 s | 120 | 30 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| spike | wal-batch | 100 | 1 | poll | 15 s | 8 | 30 | 15 (50%) | 4 | 3 s | – | – | – | – | – |
| spike | wal-batch | 100 | 1 | poll | 60 s | 2 | 30 | 25 (83%) | 0 | 6 s | – | – | – | – | – |
| spike | wal-batch | 1,000 | 1 | push | – | 120 | 265 | 0 (0%) | 0 | 0 s | 29.3 ms | 485 ms | 0.0941 | 0.485 | – |
| spike | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 265 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| spike | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 265 | 153 (58%) | 16 | 3 s | – | – | – | – | – |
| spike | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 265 | 234 (88%) | 0 | 7 s | – | – | – | – | – |
| storm | memory | 100 | 1 | push | – | 600 | 183 | 0 (0%) | 0 | 0 s | 101 µs | 135 µs | 0.00435 | 0.00756 | 15.6 |
| storm | memory | 100 | 1 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | memory | 100 | 1 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8 s | – | – | – | – | – |
| storm | memory | 100 | 1 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | – | – | – | – | – |
| storm | memory | 100 | 10 | push | – | 600 | 183 | 0 (0%) | 0 | 0 s | 463 µs | 500 µs | 0.0121 | 0.0289 | 92.7 |
| storm | memory | 100 | 10 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | memory | 100 | 10 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8 s | – | – | – | – | – |
| storm | memory | 100 | 10 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | – | – | – | – | – |
| storm | memory | 100 | 100 | push | – | 600 | 183 | 0 (0%) | 0 | 0 s | 4.98 ms | 6.89 ms | 0.087 | 0.311 | 842 |
| storm | memory | 100 | 100 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | memory | 100 | 100 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8 s | – | – | – | – | – |
| storm | memory | 100 | 100 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | – | – | – | – | – |
| storm | memory | 1,000 | 1 | push | – | 180 | 774 | 0 (0%) | 0 | 0 s | 93.1 µs | 151 µs | 0.0441 | 0.0716 | 17 |
| storm | memory | 1,000 | 1 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | memory | 1,000 | 1 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8 s | – | – | – | – | – |
| storm | memory | 1,000 | 1 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.5 s | – | – | – | – | – |
| storm | memory | 1,000 | 10 | push | – | 180 | 774 | 0 (0%) | 0 | 0 s | 427 µs | 514 µs | 0.123 | 0.281 | 96.1 |
| storm | memory | 1,000 | 10 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | memory | 1,000 | 10 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8 s | – | – | – | – | – |
| storm | memory | 1,000 | 10 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.5 s | – | – | – | – | – |
| storm | memory | 1,000 | 100 | push | – | 180 | 774 | 0 (0%) | 0 | 0 s | 4.97 ms | 36.6 ms | 0.907 | 3.18 | 880 |
| storm | memory | 1,000 | 100 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | memory | 1,000 | 100 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8 s | – | – | – | – | – |
| storm | memory | 1,000 | 100 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.5 s | – | – | – | – | – |
| storm | memory | 10,000 | 1 | push | – | 60 | 5871 | 0 (0%) | 0 | 0 s | 92.7 µs | 147 µs | 0.452 | 0.719 | 17.7 |
| storm | memory | 10,000 | 1 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | memory | 10,000 | 1 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 8 s | – | – | – | – | – |
| storm | memory | 10,000 | 1 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | – | – | – | – |
| storm | memory | 10,000 | 10 | push | – | 60 | 5871 | 0 (0%) | 0 | 0 s | 428 µs | 520 µs | 1.3 | 2.92 | 103 |
| storm | memory | 10,000 | 10 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | memory | 10,000 | 10 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 8 s | – | – | – | – | – |
| storm | memory | 10,000 | 10 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | – | – | – | – |
| storm | memory | 10,000 | 100 | push | – | 60 | 5871 | 0 (0%) | 0 | 0 s | 4.97 ms | 5.66 ms | 9.84 | 32.3 | 956 |
| storm | memory | 10,000 | 100 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | memory | 10,000 | 100 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 8 s | – | – | – | – | – |
| storm | memory | 10,000 | 100 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | – | – | – | – |
| storm | wal | 100 | 1 | push | – | 120 | 69 | 0 (0%) | 0 | 0 s | 903 µs | 1.46 ms | 0.0264 | 0.0584 | – |
| storm | wal | 100 | 1 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | wal | 100 | 1 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | – | – | – | – | – |
| storm | wal | 100 | 1 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | – | – | – | – |
| storm | wal | 100 | 10 | push | – | 120 | 69 | 0 (0%) | 0 | 0 s | 1.5 ms | 1.92 ms | 0.0345 | 0.092 | – |
| storm | wal | 100 | 10 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | wal | 100 | 10 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | – | – | – | – | – |
| storm | wal | 100 | 10 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | – | – | – | – |
| storm | wal | 100 | 100 | push | – | 120 | 69 | 0 (0%) | 0 | 0 s | 8.22 ms | 12.5 ms | 0.126 | 0.492 | – |
| storm | wal | 100 | 100 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | wal | 100 | 100 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | – | – | – | – | – |
| storm | wal | 100 | 100 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | – | – | – | – |
| storm | wal-batch | 100 | 1 | push | – | 120 | 69 | 0 (0%) | 0 | 0 s | 7.48 ms | 7.48 ms | 0.00314 | 0.00752 | – |
| storm | wal-batch | 100 | 1 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | wal-batch | 100 | 1 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | – | – | – | – | – |
| storm | wal-batch | 100 | 1 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | – | – | – | – |
| storm | wal-batch | 1,000 | 1 | push | – | 120 | 685 | 0 (0%) | 0 | 0 s | 64.4 ms | 64.4 ms | 0.0288 | 0.0779 | – |
| storm | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 685 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 685 | 106 (15%) | 12 | 8 s | – | – | – | – | – |
| storm | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 685 | 671 (98%) | 0 | 4.5 s | – | – | – | – | – |
| mixed | memory | 1,000 | 10 | push | – | 180 | 340 | 0 (0%) | 0 | 0 s | 125 µs | 184 µs | 0.0475 | 0.0862 | 18.9 |
| mixed | memory | 1,000 | 10 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| mixed | memory | 1,000 | 10 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5 s | – | – | – | – | – |
| mixed | memory | 1,000 | 10 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | – | – | – | – | – |
| mixed | memory | 1,000 | 100 | push | – | 180 | 340 | 0 (0%) | 0 | 0 s | 181 µs | 315 µs | 0.0585 | 0.223 | 29.9 |
| mixed | memory | 1,000 | 100 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| mixed | memory | 1,000 | 100 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5 s | – | – | – | – | – |
| mixed | memory | 1,000 | 100 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | – | – | – | – | – |
| mixed | memory | 1,000 | 1000 | push | – | 180 | 340 | 0 (0%) | 0 | 0 s | 1.77 ms | 3.28 ms | 0.191 | 1.64 | 163 |
| mixed | memory | 1,000 | 1000 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| mixed | memory | 1,000 | 1000 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5 s | – | – | – | – | – |
| mixed | memory | 1,000 | 1000 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | – | – | – | – | – |
| mixed | memory | 10,000 | 10 | push | – | 60 | 1192 | 0 (0%) | 0 | 0 s | 120 µs | 194 µs | 0.483 | 0.827 | 19.2 |
| mixed | memory | 10,000 | 10 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| mixed | memory | 10,000 | 10 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4 s | – | – | – | – | – |
| mixed | memory | 10,000 | 10 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | – | – | – | – |
| mixed | memory | 10,000 | 100 | push | – | 60 | 1192 | 0 (0%) | 0 | 0 s | 189 µs | 287 µs | 0.606 | 2.2 | 31.5 |
| mixed | memory | 10,000 | 100 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| mixed | memory | 10,000 | 100 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4 s | – | – | – | – | – |
| mixed | memory | 10,000 | 100 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | – | – | – | – |
| mixed | memory | 10,000 | 1000 | push | – | 60 | 1192 | 0 (0%) | 0 | 0 s | 1.76 ms | 3.32 ms | 2.05 | 16.6 | 176 |
| mixed | memory | 10,000 | 1000 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| mixed | memory | 10,000 | 1000 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4 s | – | – | – | – | – |
| mixed | memory | 10,000 | 1000 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | – | – | – | – |

Columns are described in `bench/run.py`; every row is in results.csv, per-second data for spike and storm in timeline.csv.
