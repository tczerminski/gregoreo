# gregoreo benchmark: checks in the write path (push) vs polling (poll)

- commit `49b58b5`, SYNC_METHOD `fdatasync`, Python 3.14.4 (CPython)
- AMD EPYC 9V74 80-Core Processor, 4 CPUs, Linux 7.0.0-1024-azure
- preset `full`, seed 42, started 2026-12-27T10:58:58.305151+00:00, ran 3990.6 s

Data time is virtual: the workload advances a simulated clock and nothing sleeps. Push's latency is data-time delay plus measured processing wall time; poll's rows give the data-time delay alone. Utilization is push's processing wall time per second of data time (above 1.0 the system cannot keep up in real time). Both models run the same `Check` (no debounce) over the same seeded data; `tests/test_bench.py` checks that polling at the scrape interval makes exactly push's decisions.

**Poll here is a model of when a poller looks, not of what it costs.** It runs in the same process and queries the store with a function call: no rule engine process, no HTTP, no query parsing or serialization, no TSDB work. Use it for data-time delay and misses; the cost of real polling (VictoriaMetrics + vmalert as their own processes) is measured by `python -m bench stack`, see STACK.md there.

## Charts

### Push fires 70.7 µs after the anomalous sample is written at the median, with 10,000 series

![Push fires 70.7 µs after the anomalous sample is written at the median, with 10,000 series](charts/latency.svg)

### With 1,000 varied checks a series matches 13 of them, so push pays 126 µs per sample for 1,000 checks

![With 1,000 varied checks a series matches 13 of them, so push pays 126 µs per sample for 1,000 checks](charts/mixed.svg)

### A spike is expensive because of new series, not checks: creating 9,000 series takes 0.22 busy s without any checks, 1.3 s with push's K=10

![A spike is expensive because of new series, not checks: creating 9,000 series takes 0.22 busy s without any checks, 1.3 s with push's K=10](charts/timeline-spike.svg)

### A storm of 500 alerts at once barely registers: push's second goes from 0.082 to 0.24 busy s

![A storm of 500 alerts at once barely registers: push's second goes from 0.082 to 0.24 busy s](charts/timeline-storm.svg)

### Polling every 60 s never fires for 91% of the anomalies shorter than 60 s: 82% fall between ticks, 9% merge into an alert still on from an earlier one. Push missed 0 of 120.

![Polling every 60 s never fires for 91% of the anomalies shorter than 60 s: 82% fall between ticks, 9% merge into an alert still on from an earlier one. Push missed 0 of 120.](charts/missed.svg)

### A WAL append is 86% waiting for the disk: 435 µs of 506 µs per sample is the sync (fdatasync); in memory the whole append takes 22.7 µs

![A WAL append is 86% waiting for the disk: 435 µs of 506 µs per sample is the sync (fdatasync); in memory the whole append takes 22.7 µs](charts/wal.svg)

### Syncing once per scrape cuts a WAL append from 506 µs to 23.5 µs per sample at N=100 and 26.9 µs at N=10,000; push then fires 252 ms after the sample, once its scrape is on disk

![Syncing once per scrape cuts a WAL append from 506 µs to 23.5 µs per sample at N=100 and 26.9 µs at N=10,000; push then fires 252 ms after the sample, once its scrape is on disk](charts/group-commit.svg)

## Caveats: read before quoting a number

- **Virtual clock not validated in this run.** Run `uv run python -m bench validate <this dir>` and re-render: it measures how far real-time latency is from the virtual one.
- **Missed = unseen + merged.** An anomaly is missed when it never produced a FIRING. *Unseen*: no tick fell inside it. *Merged*: a tick saw it, but the alert was still firing from an earlier anomaly of the same series, because no tick saw the series recover in between (1163 across poll runs). An operator would see an alert during a merged anomaly, but one raised for something else.
- **Push latency excludes the rest of the scrape.** As specified, push processing is the wall time of the one append that fired. Appends of the same scrape that ran before it are in `queue_p50_ms` / `queue_p99_ms` in results.csv.
- **The spike measures series creation.** The spike's first second costs up to 1.28 busy s (memory, N=1,000) for push. That is a store cost, not a check cost.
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
| steady memory N=1,000 K=10 poll every 1 s | 3 | 15.8 | 3% | – | – | – | – |
| steady memory N=1,000 K=10 poll every 15 s | 3 | 15.8 | 3% | – | – | – | – |
| steady memory N=1,000 K=10 poll every 60 s | 3 | 15.8 | 3% | – | – | – | – |
| steady memory N=1,000 K=10 push | 3 | 83.4 | 1% | 67.7 | 0% | 0.0834 | 1% |

Push evaluation cost at K=10 is 67.7 µs per sample with a run-to-run range of 0.32 µs: the effect is larger than the noise (threshold: 3x the range).

## All configurations

| scenario | mode | N | K | model | interval | ticks | anomalies | missed | of which merged | delay p50 | latency p50 | latency p99 | utilization | peak 1 s | eval µs/sample |
|---|---|--:|--:|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| steady | memory | 100 | 1 | push | – | 600 | 120 | 0 (0%) | 0 | 0 s | 71.2 µs | 128 µs | 0.00227 | 0.00446 | 5.96 |
| steady | memory | 100 | 1 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | memory | 100 | 1 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4 s | – | – | – | – | – |
| steady | memory | 100 | 1 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | – | – | – | – | – |
| steady | memory | 100 | 10 | push | – | 600 | 120 | 0 (0%) | 0 | 0 s | 418 µs | 503 µs | 0.00831 | 0.0153 | 66.4 |
| steady | memory | 100 | 10 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | memory | 100 | 10 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4 s | – | – | – | – | – |
| steady | memory | 100 | 10 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | – | – | – | – | – |
| steady | memory | 100 | 100 | push | – | 600 | 120 | 0 (0%) | 0 | 0 s | 3.61 ms | 5.31 ms | 0.0707 | 0.117 | 690 |
| steady | memory | 100 | 100 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | memory | 100 | 100 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4 s | – | – | – | – | – |
| steady | memory | 100 | 100 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | – | – | – | – | – |
| steady | memory | 1,000 | 1 | push | – | 180 | 330 | 0 (0%) | 0 | 0 s | 74.1 µs | 127 µs | 0.0234 | 0.0396 | 7.79 |
| steady | memory | 1,000 | 1 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | memory | 1,000 | 1 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4 s | – | – | – | – | – |
| steady | memory | 1,000 | 1 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17 s | – | – | – | – | – |
| steady | memory | 1,000 | 10 | push | – | 180 | 330 | 0 (0%) | 0 | 0 s | 422 µs | 469 µs | 0.0835 | 0.13 | 67.9 |
| steady | memory | 1,000 | 10 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | memory | 1,000 | 10 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4 s | – | – | – | – | – |
| steady | memory | 1,000 | 10 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17 s | – | – | – | – | – |
| steady | memory | 1,000 | 100 | push | – | 180 | 330 | 0 (0%) | 0 | 0 s | 3.61 ms | 31.1 ms | 0.699 | 1.17 | 684 |
| steady | memory | 1,000 | 100 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | memory | 1,000 | 100 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4 s | – | – | – | – | – |
| steady | memory | 1,000 | 100 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17 s | – | – | – | – | – |
| steady | memory | 10,000 | 1 | push | – | 60 | 1186 | 0 (0%) | 0 | 0 s | 70.7 µs | 112 µs | 0.239 | 0.329 | 7.92 |
| steady | memory | 10,000 | 1 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | memory | 10,000 | 1 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4 s | – | – | – | – | – |
| steady | memory | 10,000 | 1 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | – | – | – | – |
| steady | memory | 10,000 | 10 | push | – | 60 | 1186 | 0 (0%) | 0 | 0 s | 412 µs | 481 µs | 0.841 | 1.32 | 68.2 |
| steady | memory | 10,000 | 10 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | memory | 10,000 | 10 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4 s | – | – | – | – | – |
| steady | memory | 10,000 | 10 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | – | – | – | – |
| steady | memory | 10,000 | 100 | push | – | 60 | 1186 | 0 (0%) | 0 | 0 s | 3.66 ms | 4.54 ms | 7.19 | 12.9 | 703 |
| steady | memory | 10,000 | 100 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | memory | 10,000 | 100 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4 s | – | – | – | – | – |
| steady | memory | 10,000 | 100 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | – | – | – | – |
| steady | wal | 100 | 1 | push | – | 120 | 29 | 0 (0%) | 0 | 0 s | 786 µs | 1.42 ms | 0.0506 | 0.205 | – |
| steady | wal | 100 | 1 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | wal | 100 | 1 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | – | – | – | – | – |
| steady | wal | 100 | 1 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | – | – | – | – | – |
| steady | wal | 100 | 10 | push | – | 120 | 29 | 0 (0%) | 0 | 0 s | 1.17 ms | 2.11 ms | 0.0388 | 0.123 | – |
| steady | wal | 100 | 10 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | wal | 100 | 10 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | – | – | – | – | – |
| steady | wal | 100 | 10 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | – | – | – | – | – |
| steady | wal | 100 | 100 | push | – | 120 | 29 | 0 (0%) | 0 | 0 s | 5.83 ms | 9.12 ms | 0.117 | 0.456 | – |
| steady | wal | 100 | 100 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | wal | 100 | 100 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | – | – | – | – | – |
| steady | wal | 100 | 100 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | – | – | – | – | – |
| steady | wal-batch | 100 | 1 | push | – | 120 | 29 | 0 (0%) | 0 | 0 s | 2.52 ms | 3.11 ms | 0.00235 | 0.00626 | – |
| steady | wal-batch | 100 | 1 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | wal-batch | 100 | 1 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | – | – | – | – | – |
| steady | wal-batch | 100 | 1 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | – | – | – | – | – |
| steady | wal-batch | 100 | 10 | push | – | 120 | 29 | 0 (0%) | 0 | 0 s | 8.26 ms | 9.17 ms | 0.00828 | 0.0427 | – |
| steady | wal-batch | 100 | 10 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | wal-batch | 100 | 10 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | – | – | – | – | – |
| steady | wal-batch | 100 | 10 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | – | – | – | – | – |
| steady | wal-batch | 100 | 100 | push | – | 120 | 29 | 0 (0%) | 0 | 0 s | 68.8 ms | 209 ms | 0.0719 | 0.35 | – |
| steady | wal-batch | 100 | 100 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | wal-batch | 100 | 100 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | – | – | – | – | – |
| steady | wal-batch | 100 | 100 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | – | – | – | – | – |
| steady | wal-batch | 1,000 | 1 | push | – | 120 | 193 | 0 (0%) | 0 | 0 s | 20.5 ms | 83.5 ms | 0.0225 | 0.0835 | – |
| steady | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3 s | – | – | – | – | – |
| steady | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8 s | – | – | – | – | – |
| steady | wal-batch | 1,000 | 10 | push | – | 120 | 193 | 0 (0%) | 0 | 0 s | 82.7 ms | 160 ms | 0.0851 | 0.184 | – |
| steady | wal-batch | 1,000 | 10 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | wal-batch | 1,000 | 10 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3 s | – | – | – | – | – |
| steady | wal-batch | 1,000 | 10 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8 s | – | – | – | – | – |
| steady | wal-batch | 1,000 | 100 | push | – | 120 | 193 | 0 (0%) | 0 | 0 s | 689 ms | 849 ms | 0.701 | 1.1 | – |
| steady | wal-batch | 1,000 | 100 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | wal-batch | 1,000 | 100 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3 s | – | – | – | – | – |
| steady | wal-batch | 1,000 | 100 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8 s | – | – | – | – | – |
| steady | wal-batch | 10,000 | 1 | push | – | 60 | 1186 | 0 (0%) | 0 | 0 s | 252 ms | 463 ms | 0.269 | 0.463 | – |
| steady | wal-batch | 10,000 | 1 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | wal-batch | 10,000 | 1 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4 s | – | – | – | – | – |
| steady | wal-batch | 10,000 | 1 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | – | – | – | – |
| steady | wal-batch | 10,000 | 10 | push | – | 60 | 1186 | 0 (0%) | 0 | 0 s | 891 ms | 1.21 s | 0.906 | 1.34 | – |
| steady | wal-batch | 10,000 | 10 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | wal-batch | 10,000 | 10 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4 s | – | – | – | – | – |
| steady | wal-batch | 10,000 | 10 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | – | – | – | – |
| steady | wal-batch | 10,000 | 100 | push | – | 60 | 1186 | 0 (0%) | 0 | 0 s | 7.49 s | 8.38 s | 7.57 | 12.6 | – |
| steady | wal-batch | 10,000 | 100 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | wal-batch | 10,000 | 100 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4 s | – | – | – | – | – |
| steady | wal-batch | 10,000 | 100 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | – | – | – | – |
| spike | memory | 100 | 1 | push | – | 600 | 117 | 0 (0%) | 0 | 0 s | 73.4 µs | 127 µs | 0.00335 | 0.0312 | 6.35 |
| spike | memory | 100 | 1 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| spike | memory | 100 | 1 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5 s | – | – | – | – | – |
| spike | memory | 100 | 1 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14 s | – | – | – | – | – |
| spike | memory | 100 | 10 | push | – | 600 | 117 | 0 (0%) | 0 | 0 s | 412 µs | 464 µs | 0.0117 | 0.127 | 63.8 |
| spike | memory | 100 | 10 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| spike | memory | 100 | 10 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5 s | – | – | – | – | – |
| spike | memory | 100 | 10 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14 s | – | – | – | – | – |
| spike | memory | 100 | 100 | push | – | 600 | 117 | 0 (0%) | 0 | 0 s | 3.61 ms | 6.49 ms | 0.1 | 1.14 | 675 |
| spike | memory | 100 | 100 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| spike | memory | 100 | 100 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5 s | – | – | – | – | – |
| spike | memory | 100 | 100 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14 s | – | – | – | – | – |
| spike | memory | 1,000 | 1 | push | – | 180 | 350 | 0 (0%) | 0 | 0 s | 73.7 µs | 138 µs | 0.0588 | 0.331 | 7.53 |
| spike | memory | 1,000 | 1 | poll | 1 s | 180 | 350 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| spike | memory | 1,000 | 1 | poll | 15 s | 12 | 350 | 174 (50%) | 17 | 5 s | – | – | – | – | – |
| spike | memory | 1,000 | 1 | poll | 60 s | 3 | 350 | 286 (82%) | 5 | 13.5 s | – | – | – | – | – |
| spike | memory | 1,000 | 10 | push | – | 180 | 350 | 0 (0%) | 0 | 0 s | 425 µs | 582 µs | 0.209 | 1.28 | 67.5 |
| spike | memory | 1,000 | 10 | poll | 1 s | 180 | 350 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| spike | memory | 1,000 | 10 | poll | 15 s | 12 | 350 | 174 (50%) | 17 | 5 s | – | – | – | – | – |
| spike | memory | 1,000 | 10 | poll | 60 s | 3 | 350 | 286 (82%) | 5 | 13.5 s | – | – | – | – | – |
| spike | wal | 100 | 1 | push | – | 120 | 30 | 0 (0%) | 0 | 0 s | 605 µs | 1.57 ms | 0.108 | 1.14 | – |
| spike | wal | 100 | 1 | poll | 1 s | 120 | 30 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| spike | wal | 100 | 1 | poll | 15 s | 8 | 30 | 15 (50%) | 4 | 3 s | – | – | – | – | – |
| spike | wal | 100 | 1 | poll | 60 s | 2 | 30 | 25 (83%) | 0 | 6 s | – | – | – | – | – |
| spike | wal-batch | 100 | 1 | push | – | 120 | 30 | 0 (0%) | 0 | 0 s | 2.54 ms | 70.4 ms | 0.00776 | 0.0898 | – |
| spike | wal-batch | 100 | 1 | poll | 1 s | 120 | 30 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| spike | wal-batch | 100 | 1 | poll | 15 s | 8 | 30 | 15 (50%) | 4 | 3 s | – | – | – | – | – |
| spike | wal-batch | 100 | 1 | poll | 60 s | 2 | 30 | 25 (83%) | 0 | 6 s | – | – | – | – | – |
| spike | wal-batch | 1,000 | 1 | push | – | 120 | 265 | 0 (0%) | 0 | 0 s | 20.8 ms | 383 ms | 0.0831 | 0.383 | – |
| spike | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 265 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| spike | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 265 | 153 (58%) | 16 | 3 s | – | – | – | – | – |
| spike | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 265 | 234 (88%) | 0 | 7 s | – | – | – | – | – |
| storm | memory | 100 | 1 | push | – | 600 | 183 | 0 (0%) | 0 | 0 s | 68.4 µs | 109 µs | 0.00229 | 0.00677 | 5.94 |
| storm | memory | 100 | 1 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | memory | 100 | 1 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8 s | – | – | – | – | – |
| storm | memory | 100 | 1 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | – | – | – | – | – |
| storm | memory | 100 | 10 | push | – | 600 | 183 | 0 (0%) | 0 | 0 s | 408 µs | 612 µs | 0.00812 | 0.0237 | 64.3 |
| storm | memory | 100 | 10 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | memory | 100 | 10 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8 s | – | – | – | – | – |
| storm | memory | 100 | 10 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | – | – | – | – | – |
| storm | memory | 100 | 100 | push | – | 600 | 183 | 0 (0%) | 0 | 0 s | 3.56 ms | 5.58 ms | 0.0695 | 0.228 | 678 |
| storm | memory | 100 | 100 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | memory | 100 | 100 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8 s | – | – | – | – | – |
| storm | memory | 100 | 100 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | – | – | – | – | – |
| storm | memory | 1,000 | 1 | push | – | 180 | 774 | 0 (0%) | 0 | 0 s | 57.4 µs | 111 µs | 0.0236 | 0.0436 | 7.95 |
| storm | memory | 1,000 | 1 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | memory | 1,000 | 1 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8 s | – | – | – | – | – |
| storm | memory | 1,000 | 1 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.5 s | – | – | – | – | – |
| storm | memory | 1,000 | 10 | push | – | 180 | 774 | 0 (0%) | 0 | 0 s | 368 µs | 642 µs | 0.0845 | 0.239 | 68.8 |
| storm | memory | 1,000 | 10 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | memory | 1,000 | 10 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8 s | – | – | – | – | – |
| storm | memory | 1,000 | 10 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.5 s | – | – | – | – | – |
| storm | memory | 1,000 | 100 | push | – | 180 | 774 | 0 (0%) | 0 | 0 s | 3.49 ms | 28.8 ms | 0.719 | 2.38 | 703 |
| storm | memory | 1,000 | 100 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | memory | 1,000 | 100 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8 s | – | – | – | – | – |
| storm | memory | 1,000 | 100 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.5 s | – | – | – | – | – |
| storm | memory | 10,000 | 1 | push | – | 60 | 5871 | 0 (0%) | 0 | 0 s | 56.4 µs | 100 µs | 0.246 | 0.443 | 8.68 |
| storm | memory | 10,000 | 1 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | memory | 10,000 | 1 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 8 s | – | – | – | – | – |
| storm | memory | 10,000 | 1 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | – | – | – | – |
| storm | memory | 10,000 | 10 | push | – | 60 | 5871 | 0 (0%) | 0 | 0 s | 368 µs | 463 µs | 0.902 | 2.48 | 74.3 |
| storm | memory | 10,000 | 10 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | memory | 10,000 | 10 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 8 s | – | – | – | – | – |
| storm | memory | 10,000 | 10 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | – | – | – | – |
| storm | memory | 10,000 | 100 | push | – | 60 | 5871 | 0 (0%) | 0 | 0 s | 3.47 ms | 4.06 ms | 7.8 | 25.2 | 764 |
| storm | memory | 10,000 | 100 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | memory | 10,000 | 100 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 8 s | – | – | – | – | – |
| storm | memory | 10,000 | 100 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | – | – | – | – |
| storm | wal | 100 | 1 | push | – | 120 | 69 | 0 (0%) | 0 | 0 s | 511 µs | 1.59 ms | 0.0439 | 0.166 | – |
| storm | wal | 100 | 1 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | wal | 100 | 1 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | – | – | – | – | – |
| storm | wal | 100 | 1 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | – | – | – | – |
| storm | wal | 100 | 10 | push | – | 120 | 69 | 0 (0%) | 0 | 0 s | 1.08 ms | 1.68 ms | 0.0383 | 0.153 | – |
| storm | wal | 100 | 10 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | wal | 100 | 10 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | – | – | – | – | – |
| storm | wal | 100 | 10 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | – | – | – | – |
| storm | wal | 100 | 100 | push | – | 120 | 69 | 0 (0%) | 0 | 0 s | 5.75 ms | 12.2 ms | 0.112 | 0.388 | – |
| storm | wal | 100 | 100 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | wal | 100 | 100 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | – | – | – | – | – |
| storm | wal | 100 | 100 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | – | – | – | – |
| storm | wal-batch | 100 | 1 | push | – | 120 | 69 | 0 (0%) | 0 | 0 s | 5.8 ms | 14.1 ms | 0.00374 | 0.0896 | – |
| storm | wal-batch | 100 | 1 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | wal-batch | 100 | 1 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | – | – | – | – | – |
| storm | wal-batch | 100 | 1 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | – | – | – | – |
| storm | wal-batch | 1,000 | 1 | push | – | 120 | 685 | 0 (0%) | 0 | 0 s | 59 ms | 157 ms | 0.0347 | 0.391 | – |
| storm | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 685 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 685 | 106 (15%) | 12 | 8 s | – | – | – | – | – |
| storm | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 685 | 671 (98%) | 0 | 4.5 s | – | – | – | – | – |
| mixed | memory | 1,000 | 10 | push | – | 180 | 340 | 0 (0%) | 0 | 0 s | 78.2 µs | 131 µs | 0.0256 | 0.0534 | 9.27 |
| mixed | memory | 1,000 | 10 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| mixed | memory | 1,000 | 10 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5 s | – | – | – | – | – |
| mixed | memory | 1,000 | 10 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | – | – | – | – | – |
| mixed | memory | 1,000 | 100 | push | – | 180 | 340 | 0 (0%) | 0 | 0 s | 107 µs | 198 µs | 0.0331 | 0.165 | 16.8 |
| mixed | memory | 1,000 | 100 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| mixed | memory | 1,000 | 100 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5 s | – | – | – | – | – |
| mixed | memory | 1,000 | 100 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | – | – | – | – | – |
| mixed | memory | 1,000 | 1000 | push | – | 180 | 340 | 0 (0%) | 0 | 0 s | 395 µs | 701 µs | 0.127 | 1.28 | 111 |
| mixed | memory | 1,000 | 1000 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| mixed | memory | 1,000 | 1000 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5 s | – | – | – | – | – |
| mixed | memory | 1,000 | 1000 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | – | – | – | – | – |
| mixed | memory | 10,000 | 10 | push | – | 60 | 1192 | 0 (0%) | 0 | 0 s | 73.5 µs | 128 µs | 0.26 | 0.497 | 9.52 |
| mixed | memory | 10,000 | 10 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| mixed | memory | 10,000 | 10 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4 s | – | – | – | – | – |
| mixed | memory | 10,000 | 10 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | – | – | – | – |
| mixed | memory | 10,000 | 100 | push | – | 60 | 1192 | 0 (0%) | 0 | 0 s | 109 µs | 183 µs | 0.346 | 1.65 | 18.1 |
| mixed | memory | 10,000 | 100 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| mixed | memory | 10,000 | 100 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4 s | – | – | – | – | – |
| mixed | memory | 10,000 | 100 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | – | – | – | – |
| mixed | memory | 10,000 | 1000 | push | – | 60 | 1192 | 0 (0%) | 0 | 0 s | 399 µs | 728 µs | 1.42 | 12.9 | 126 |
| mixed | memory | 10,000 | 1000 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| mixed | memory | 10,000 | 1000 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4 s | – | – | – | – | – |
| mixed | memory | 10,000 | 1000 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | – | – | – | – |

Columns are described in `bench/run.py`; every row is in results.csv, per-second data for spike and storm in timeline.csv.
