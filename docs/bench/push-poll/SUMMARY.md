# gregoreo benchmark: checks in the write path (push) vs polling (poll)

- commit `855223d`, SYNC_METHOD `fdatasync`, Python 3.14.4 (CPython)
- AMD EPYC 9V45 96-Core Processor, 4 CPUs, Linux 7.0.0-1024-azure
- preset `full`, seed 42, started 2026-12-26T11:03:00.970694+00:00, ran 3517.5 s

Data time is virtual: the workload advances a simulated clock and nothing sleeps. Push's latency is data-time delay plus measured processing wall time; poll's rows give the data-time delay alone. Utilization is push's processing wall time per second of data time (above 1.0 the system cannot keep up in real time). Both models run the same `Check` (no debounce) over the same seeded data; `tests/test_bench.py` checks that polling at the scrape interval makes exactly push's decisions.

**Poll here is a model of when a poller looks, not of what it costs.** It runs in the same process and queries the store with a function call: no rule engine process, no HTTP, no query parsing or serialization, no TSDB work. Use it for data-time delay and misses; the cost of real polling (VictoriaMetrics + vmalert as their own processes) is measured by `python -m bench stack`, see STACK.md there.

## Charts

### Push fires 71.5 µs after the anomalous sample is written at the median, with 10,000 series

![Push fires 71.5 µs after the anomalous sample is written at the median, with 10,000 series](charts/latency.svg)

### With 1,000 varied checks a series matches 13 of them, so push pays 125 µs per sample for 1,000 checks

![With 1,000 varied checks a series matches 13 of them, so push pays 125 µs per sample for 1,000 checks](charts/mixed.svg)

### A spike is expensive because of new series, not checks: creating 9,000 series takes 0.21 busy s without any checks, 1.3 s with push's K=10

![A spike is expensive because of new series, not checks: creating 9,000 series takes 0.21 busy s without any checks, 1.3 s with push's K=10](charts/timeline-spike.svg)

### A storm of 500 alerts at once barely registers: push's second goes from 0.082 to 0.23 busy s

![A storm of 500 alerts at once barely registers: push's second goes from 0.082 to 0.23 busy s](charts/timeline-storm.svg)

### Polling every 60 s never fires for 91% of the anomalies shorter than 60 s: 82% fall between ticks, 9% merge into an alert still on from an earlier one. Push missed 0 of 120.

![Polling every 60 s never fires for 91% of the anomalies shorter than 60 s: 82% fall between ticks, 9% merge into an alert still on from an earlier one. Push missed 0 of 120.](charts/missed.svg)

### A WAL append is 80% waiting for the disk: 216 µs of 271 µs per sample is the sync (fdatasync); in memory the whole append takes 25.4 µs

![A WAL append is 80% waiting for the disk: 216 µs of 271 µs per sample is the sync (fdatasync); in memory the whole append takes 25.4 µs](charts/wal.svg)

### Syncing once per scrape cuts a WAL append from 271 µs to 20.3 µs per sample at N=100 and 23.4 µs at N=10,000; push then fires 224 ms after the sample, once its scrape is on disk

![Syncing once per scrape cuts a WAL append from 271 µs to 20.3 µs per sample at N=100 and 23.4 µs at N=10,000; push then fires 224 ms after the sample, once its scrape is on disk](charts/group-commit.svg)

## Caveats: read before quoting a number

- **Virtual clock not validated in this run.** Run `uv run python -m bench validate <this dir>` and re-render: it measures how far real-time latency is from the virtual one.
- **Missed = unseen + merged.** An anomaly is missed when it never produced a FIRING. *Unseen*: no tick fell inside it. *Merged*: a tick saw it, but the alert was still firing from an earlier anomaly of the same series, because no tick saw the series recover in between (1163 across poll runs). An operator would see an alert during a merged anomaly, but one raised for something else.
- **Push latency excludes the rest of the scrape.** As specified, push processing is the wall time of the one append that fired. Appends of the same scrape that ran before it are in `queue_p50_ms` / `queue_p99_ms` in results.csv.
- **The spike measures series creation.** The spike's first second costs up to 1.29 busy s (memory, N=1,000) for push. That is a store cost, not a check cost.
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
| steady memory N=1,000 K=10 poll every 1 s | 3 | 13.9 | 2% | – | – | – | – |
| steady memory N=1,000 K=10 poll every 15 s | 3 | 13.9 | 2% | – | – | – | – |
| steady memory N=1,000 K=10 poll every 60 s | 3 | 13.9 | 2% | – | – | – | – |
| steady memory N=1,000 K=10 push | 3 | 81.6 | 4% | 67.7 | 5% | 0.0816 | 4% |

Push evaluation cost at K=10 is 67.7 µs per sample with a run-to-run range of 3.3 µs: the effect is larger than the noise (threshold: 3x the range).

## All configurations

| scenario | mode | N | K | model | interval | ticks | anomalies | missed | of which merged | delay p50 | latency p50 | latency p99 | utilization | peak 1 s | eval µs/sample |
|---|---|--:|--:|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| steady | memory | 100 | 1 | push | – | 600 | 120 | 0 (0%) | 0 | 0 s | 76.2 µs | 150 µs | 0.00254 | 0.0046 | 10.2 |
| steady | memory | 100 | 1 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | memory | 100 | 1 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4 s | – | – | – | – | – |
| steady | memory | 100 | 1 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | – | – | – | – | – |
| steady | memory | 100 | 10 | push | – | 600 | 120 | 0 (0%) | 0 | 0 s | 381 µs | 521 µs | 0.00792 | 0.014 | 64.1 |
| steady | memory | 100 | 10 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | memory | 100 | 10 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4 s | – | – | – | – | – |
| steady | memory | 100 | 10 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | – | – | – | – | – |
| steady | memory | 100 | 100 | push | – | 600 | 120 | 0 (0%) | 0 | 0 s | 3.92 ms | 6.69 ms | 0.061 | 0.104 | 595 |
| steady | memory | 100 | 100 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | memory | 100 | 100 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4 s | – | – | – | – | – |
| steady | memory | 100 | 100 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | – | – | – | – | – |
| steady | memory | 1,000 | 1 | push | – | 180 | 330 | 0 (0%) | 0 | 0 s | 73.6 µs | 121 µs | 0.0254 | 0.0419 | 11.6 |
| steady | memory | 1,000 | 1 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | memory | 1,000 | 1 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4 s | – | – | – | – | – |
| steady | memory | 1,000 | 1 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17 s | – | – | – | – | – |
| steady | memory | 1,000 | 10 | push | – | 180 | 330 | 0 (0%) | 0 | 0 s | 363 µs | 463 µs | 0.0795 | 0.127 | 65.7 |
| steady | memory | 1,000 | 10 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | memory | 1,000 | 10 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4 s | – | – | – | – | – |
| steady | memory | 1,000 | 10 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17 s | – | – | – | – | – |
| steady | memory | 1,000 | 100 | push | – | 180 | 330 | 0 (0%) | 0 | 0 s | 3.94 ms | 30.9 ms | 0.608 | 1.04 | 594 |
| steady | memory | 1,000 | 100 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | memory | 1,000 | 100 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4 s | – | – | – | – | – |
| steady | memory | 1,000 | 100 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17 s | – | – | – | – | – |
| steady | memory | 10,000 | 1 | push | – | 60 | 1186 | 0 (0%) | 0 | 0 s | 71.5 µs | 110 µs | 0.256 | 0.388 | 12.1 |
| steady | memory | 10,000 | 1 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | memory | 10,000 | 1 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4 s | – | – | – | – | – |
| steady | memory | 10,000 | 1 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | – | – | – | – |
| steady | memory | 10,000 | 10 | push | – | 60 | 1186 | 0 (0%) | 0 | 0 s | 362 µs | 430 µs | 0.811 | 1.28 | 67.6 |
| steady | memory | 10,000 | 10 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | memory | 10,000 | 10 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4 s | – | – | – | – | – |
| steady | memory | 10,000 | 10 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | – | – | – | – |
| steady | memory | 10,000 | 100 | push | – | 60 | 1186 | 0 (0%) | 0 | 0 s | 3.91 ms | 4.53 ms | 6.09 | 11.2 | 596 |
| steady | memory | 10,000 | 100 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | memory | 10,000 | 100 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4 s | – | – | – | – | – |
| steady | memory | 10,000 | 100 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | – | – | – | – |
| steady | wal | 100 | 1 | push | – | 120 | 29 | 0 (0%) | 0 | 0 s | 611 µs | 795 µs | 0.0271 | 0.0574 | – |
| steady | wal | 100 | 1 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | wal | 100 | 1 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | – | – | – | – | – |
| steady | wal | 100 | 1 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | – | – | – | – | – |
| steady | wal | 100 | 10 | push | – | 120 | 29 | 0 (0%) | 0 | 0 s | 1.11 ms | 1.42 ms | 0.0327 | 0.065 | – |
| steady | wal | 100 | 10 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | wal | 100 | 10 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | – | – | – | – | – |
| steady | wal | 100 | 10 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | – | – | – | – | – |
| steady | wal | 100 | 100 | push | – | 120 | 29 | 0 (0%) | 0 | 0 s | 5.81 ms | 25.7 ms | 0.0859 | 0.157 | – |
| steady | wal | 100 | 100 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | wal | 100 | 100 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | – | – | – | – | – |
| steady | wal | 100 | 100 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | – | – | – | – | – |
| steady | wal-batch | 100 | 1 | push | – | 120 | 29 | 0 (0%) | 0 | 0 s | 2.25 ms | 2.49 ms | 0.00203 | 0.00486 | – |
| steady | wal-batch | 100 | 1 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | wal-batch | 100 | 1 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | – | – | – | – | – |
| steady | wal-batch | 100 | 1 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | – | – | – | – | – |
| steady | wal-batch | 100 | 10 | push | – | 120 | 29 | 0 (0%) | 0 | 0 s | 7.05 ms | 7.95 ms | 0.00664 | 0.0122 | – |
| steady | wal-batch | 100 | 10 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | wal-batch | 100 | 10 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | – | – | – | – | – |
| steady | wal-batch | 100 | 10 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | – | – | – | – | – |
| steady | wal-batch | 100 | 100 | push | – | 120 | 29 | 0 (0%) | 0 | 0 s | 54.6 ms | 62.7 ms | 0.0517 | 0.0919 | – |
| steady | wal-batch | 100 | 100 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | wal-batch | 100 | 100 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | – | – | – | – | – |
| steady | wal-batch | 100 | 100 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | – | – | – | – | – |
| steady | wal-batch | 1,000 | 1 | push | – | 120 | 193 | 0 (0%) | 0 | 0 s | 16 ms | 20.6 ms | 0.0163 | 0.027 | – |
| steady | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3 s | – | – | – | – | – |
| steady | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8 s | – | – | – | – | – |
| steady | wal-batch | 1,000 | 10 | push | – | 120 | 193 | 0 (0%) | 0 | 0 s | 61.1 ms | 70.1 ms | 0.0616 | 0.105 | – |
| steady | wal-batch | 1,000 | 10 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | wal-batch | 1,000 | 10 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3 s | – | – | – | – | – |
| steady | wal-batch | 1,000 | 10 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8 s | – | – | – | – | – |
| steady | wal-batch | 1,000 | 100 | push | – | 120 | 193 | 0 (0%) | 0 | 0 s | 566 ms | 644 ms | 0.571 | 0.962 | – |
| steady | wal-batch | 1,000 | 100 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | wal-batch | 1,000 | 100 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3 s | – | – | – | – | – |
| steady | wal-batch | 1,000 | 100 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8 s | – | – | – | – | – |
| steady | wal-batch | 10,000 | 1 | push | – | 60 | 1186 | 0 (0%) | 0 | 0 s | 224 ms | 333 ms | 0.234 | 0.359 | – |
| steady | wal-batch | 10,000 | 1 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | wal-batch | 10,000 | 1 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4 s | – | – | – | – | – |
| steady | wal-batch | 10,000 | 1 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | – | – | – | – |
| steady | wal-batch | 10,000 | 10 | push | – | 60 | 1186 | 0 (0%) | 0 | 0 s | 809 ms | 1.02 s | 0.846 | 1.26 | – |
| steady | wal-batch | 10,000 | 10 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | wal-batch | 10,000 | 10 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4 s | – | – | – | – | – |
| steady | wal-batch | 10,000 | 10 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | – | – | – | – |
| steady | wal-batch | 10,000 | 100 | push | – | 60 | 1186 | 0 (0%) | 0 | 0 s | 6.82 s | 7.68 s | 6.79 | 11.6 | – |
| steady | wal-batch | 10,000 | 100 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| steady | wal-batch | 10,000 | 100 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4 s | – | – | – | – | – |
| steady | wal-batch | 10,000 | 100 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | – | – | – | – |
| spike | memory | 100 | 1 | push | – | 600 | 117 | 0 (0%) | 0 | 0 s | 74.1 µs | 147 µs | 0.00364 | 0.0366 | 10.1 |
| spike | memory | 100 | 1 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| spike | memory | 100 | 1 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5 s | – | – | – | – | – |
| spike | memory | 100 | 1 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14 s | – | – | – | – | – |
| spike | memory | 100 | 10 | push | – | 600 | 117 | 0 (0%) | 0 | 0 s | 376 µs | 458 µs | 0.0113 | 0.123 | 62.9 |
| spike | memory | 100 | 10 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| spike | memory | 100 | 10 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5 s | – | – | – | – | – |
| spike | memory | 100 | 10 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14 s | – | – | – | – | – |
| spike | memory | 100 | 100 | push | – | 600 | 117 | 0 (0%) | 0 | 0 s | 3.9 ms | 6.94 ms | 0.0871 | 1.03 | 586 |
| spike | memory | 100 | 100 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| spike | memory | 100 | 100 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5 s | – | – | – | – | – |
| spike | memory | 100 | 100 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14 s | – | – | – | – | – |
| spike | memory | 1,000 | 1 | push | – | 180 | 350 | 0 (0%) | 0 | 0 s | 77.6 µs | 148 µs | 0.0665 | 0.381 | 12.9 |
| spike | memory | 1,000 | 1 | poll | 1 s | 180 | 350 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| spike | memory | 1,000 | 1 | poll | 15 s | 12 | 350 | 174 (50%) | 17 | 5 s | – | – | – | – | – |
| spike | memory | 1,000 | 1 | poll | 60 s | 3 | 350 | 286 (82%) | 5 | 13.5 s | – | – | – | – | – |
| spike | memory | 1,000 | 10 | push | – | 180 | 350 | 0 (0%) | 0 | 0 s | 387 µs | 488 µs | 0.204 | 1.29 | 68 |
| spike | memory | 1,000 | 10 | poll | 1 s | 180 | 350 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| spike | memory | 1,000 | 10 | poll | 15 s | 12 | 350 | 174 (50%) | 17 | 5 s | – | – | – | – | – |
| spike | memory | 1,000 | 10 | poll | 60 s | 3 | 350 | 286 (82%) | 5 | 13.5 s | – | – | – | – | – |
| spike | wal | 100 | 1 | push | – | 120 | 30 | 0 (0%) | 0 | 0 s | 623 µs | 733 µs | 0.0872 | 0.478 | – |
| spike | wal | 100 | 1 | poll | 1 s | 120 | 30 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| spike | wal | 100 | 1 | poll | 15 s | 8 | 30 | 15 (50%) | 4 | 3 s | – | – | – | – | – |
| spike | wal | 100 | 1 | poll | 60 s | 2 | 30 | 25 (83%) | 0 | 6 s | – | – | – | – | – |
| spike | wal-batch | 100 | 1 | push | – | 120 | 30 | 0 (0%) | 0 | 0 s | 2.27 ms | 16.5 ms | 0.00563 | 0.0268 | – |
| spike | wal-batch | 100 | 1 | poll | 1 s | 120 | 30 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| spike | wal-batch | 100 | 1 | poll | 15 s | 8 | 30 | 15 (50%) | 4 | 3 s | – | – | – | – | – |
| spike | wal-batch | 100 | 1 | poll | 60 s | 2 | 30 | 25 (83%) | 0 | 6 s | – | – | – | – | – |
| spike | wal-batch | 1,000 | 1 | push | – | 120 | 265 | 0 (0%) | 0 | 0 s | 16.6 ms | 280 ms | 0.0682 | 0.285 | – |
| spike | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 265 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| spike | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 265 | 153 (58%) | 16 | 3 s | – | – | – | – | – |
| spike | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 265 | 234 (88%) | 0 | 7 s | – | – | – | – | – |
| storm | memory | 100 | 1 | push | – | 600 | 183 | 0 (0%) | 0 | 0 s | 70 µs | 102 µs | 0.00248 | 0.00504 | 9.89 |
| storm | memory | 100 | 1 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | memory | 100 | 1 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8 s | – | – | – | – | – |
| storm | memory | 100 | 1 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | – | – | – | – | – |
| storm | memory | 100 | 10 | push | – | 600 | 183 | 0 (0%) | 0 | 0 s | 354 µs | 611 µs | 0.00782 | 0.0219 | 63.3 |
| storm | memory | 100 | 10 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | memory | 100 | 10 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8 s | – | – | – | – | – |
| storm | memory | 100 | 10 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | – | – | – | – | – |
| storm | memory | 100 | 100 | push | – | 600 | 183 | 0 (0%) | 0 | 0 s | 3.79 ms | 5.53 ms | 0.0588 | 0.236 | 573 |
| storm | memory | 100 | 100 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | memory | 100 | 100 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8 s | – | – | – | – | – |
| storm | memory | 100 | 100 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | – | – | – | – | – |
| storm | memory | 1,000 | 1 | push | – | 180 | 774 | 0 (0%) | 0 | 0 s | 65.8 µs | 133 µs | 0.0265 | 0.0507 | 12.8 |
| storm | memory | 1,000 | 1 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | memory | 1,000 | 1 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8 s | – | – | – | – | – |
| storm | memory | 1,000 | 1 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.5 s | – | – | – | – | – |
| storm | memory | 1,000 | 10 | push | – | 180 | 774 | 0 (0%) | 0 | 0 s | 355 µs | 469 µs | 0.0842 | 0.233 | 70.4 |
| storm | memory | 1,000 | 10 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | memory | 1,000 | 10 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8 s | – | – | – | – | – |
| storm | memory | 1,000 | 10 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.5 s | – | – | – | – | – |
| storm | memory | 1,000 | 100 | push | – | 180 | 774 | 0 (0%) | 0 | 0 s | 3.83 ms | 28.2 ms | 0.634 | 2.63 | 620 |
| storm | memory | 1,000 | 100 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | memory | 1,000 | 100 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8 s | – | – | – | – | – |
| storm | memory | 1,000 | 100 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.5 s | – | – | – | – | – |
| storm | memory | 10,000 | 1 | push | – | 60 | 5871 | 0 (0%) | 0 | 0 s | 66.5 µs | 115 µs | 0.281 | 0.518 | 13.9 |
| storm | memory | 10,000 | 1 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | memory | 10,000 | 1 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 8 s | – | – | – | – | – |
| storm | memory | 10,000 | 1 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | – | – | – | – |
| storm | memory | 10,000 | 10 | push | – | 60 | 5871 | 0 (0%) | 0 | 0 s | 343 µs | 458 µs | 0.888 | 2.32 | 74.7 |
| storm | memory | 10,000 | 10 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | memory | 10,000 | 10 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 8 s | – | – | – | – | – |
| storm | memory | 10,000 | 10 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | – | – | – | – |
| storm | memory | 10,000 | 100 | push | – | 60 | 5871 | 0 (0%) | 0 | 0 s | 3.91 ms | 4.46 ms | 7.02 | 27.2 | 687 |
| storm | memory | 10,000 | 100 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | memory | 10,000 | 100 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 8 s | – | – | – | – | – |
| storm | memory | 10,000 | 100 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | – | – | – | – |
| storm | wal | 100 | 1 | push | – | 120 | 69 | 0 (0%) | 0 | 0 s | 541 µs | 693 µs | 0.0263 | 0.0487 | – |
| storm | wal | 100 | 1 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | wal | 100 | 1 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | – | – | – | – | – |
| storm | wal | 100 | 1 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | – | – | – | – |
| storm | wal | 100 | 10 | push | – | 120 | 69 | 0 (0%) | 0 | 0 s | 986 µs | 1.29 ms | 0.0334 | 0.115 | – |
| storm | wal | 100 | 10 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | wal | 100 | 10 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | – | – | – | – | – |
| storm | wal | 100 | 10 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | – | – | – | – |
| storm | wal | 100 | 100 | push | – | 120 | 69 | 0 (0%) | 0 | 0 s | 5.67 ms | 8.26 ms | 0.0897 | 0.342 | – |
| storm | wal | 100 | 100 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | wal | 100 | 100 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | – | – | – | – | – |
| storm | wal | 100 | 100 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | – | – | – | – |
| storm | wal-batch | 100 | 1 | push | – | 120 | 69 | 0 (0%) | 0 | 0 s | 4.58 ms | 4.58 ms | 0.00201 | 0.00487 | – |
| storm | wal-batch | 100 | 1 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | wal-batch | 100 | 1 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | – | – | – | – | – |
| storm | wal-batch | 100 | 1 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | – | – | – | – |
| storm | wal-batch | 1,000 | 1 | push | – | 120 | 685 | 0 (0%) | 0 | 0 s | 46.6 ms | 46.6 ms | 0.0189 | 0.0601 | – |
| storm | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 685 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| storm | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 685 | 106 (15%) | 12 | 8 s | – | – | – | – | – |
| storm | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 685 | 671 (98%) | 0 | 4.5 s | – | – | – | – | – |
| mixed | memory | 1,000 | 10 | push | – | 180 | 340 | 0 (0%) | 0 | 0 s | 83.6 µs | 159 µs | 0.0288 | 0.0617 | 14.7 |
| mixed | memory | 1,000 | 10 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| mixed | memory | 1,000 | 10 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5 s | – | – | – | – | – |
| mixed | memory | 1,000 | 10 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | – | – | – | – | – |
| mixed | memory | 1,000 | 100 | push | – | 180 | 340 | 0 (0%) | 0 | 0 s | 132 µs | 228 µs | 0.0373 | 0.153 | 23.2 |
| mixed | memory | 1,000 | 100 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| mixed | memory | 1,000 | 100 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5 s | – | – | – | – | – |
| mixed | memory | 1,000 | 100 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | – | – | – | – | – |
| mixed | memory | 1,000 | 1000 | push | – | 180 | 340 | 0 (0%) | 0 | 0 s | 1.19 ms | 2.26 ms | 0.136 | 1.13 | 122 |
| mixed | memory | 1,000 | 1000 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| mixed | memory | 1,000 | 1000 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5 s | – | – | – | – | – |
| mixed | memory | 1,000 | 1000 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | – | – | – | – | – |
| mixed | memory | 10,000 | 10 | push | – | 60 | 1192 | 0 (0%) | 0 | 0 s | 80.5 µs | 148 µs | 0.293 | 0.535 | 14.9 |
| mixed | memory | 10,000 | 10 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| mixed | memory | 10,000 | 10 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4 s | – | – | – | – | – |
| mixed | memory | 10,000 | 10 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | – | – | – | – |
| mixed | memory | 10,000 | 100 | push | – | 60 | 1192 | 0 (0%) | 0 | 0 s | 137 µs | 234 µs | 0.391 | 1.51 | 24.8 |
| mixed | memory | 10,000 | 100 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| mixed | memory | 10,000 | 100 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4 s | – | – | – | – | – |
| mixed | memory | 10,000 | 100 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | – | – | – | – |
| mixed | memory | 10,000 | 1000 | push | – | 60 | 1192 | 0 (0%) | 0 | 0 s | 1.17 ms | 2.24 ms | 1.39 | 11.1 | 125 |
| mixed | memory | 10,000 | 1000 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 0 s | – | – | – | – | – |
| mixed | memory | 10,000 | 1000 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4 s | – | – | – | – | – |
| mixed | memory | 10,000 | 1000 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | – | – | – | – |

Columns are described in `bench/run.py`; every row is in results.csv, per-second data for spike and storm in timeline.csv.
