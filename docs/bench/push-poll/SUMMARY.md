# gregoreo benchmark: checks in the write path (push) vs polling (poll)

- commit `c836270`, SYNC_METHOD `fdatasync`, Python 3.14.4 (CPython)
- Intel(R) Xeon(R) 6975P-C, 4 CPUs, Linux 7.0.0-1018-aws
- preset `full`, seed 42, started 2026-12-13T11:25:46.163337+00:00, ran 1548.8 s

Data time is virtual: the workload advances a simulated clock and nothing sleeps. Latency is data-time delay plus measured processing wall time; utilization is processing wall time per second of data time (above 1.0 the system cannot keep up in real time). Both models run the same `ThresholdCheck` (for_duration=0) over the same seeded data; `tests/test_bench.py` checks that polling at the scrape interval makes exactly push's decisions.

**Poll here is a model of when a poller looks, not of what it costs.** It runs in the same process and queries the store with a function call: no rule engine process, no HTTP, no query parsing or serialization, no TSDB work. Use it for latency and misses; the cost of real polling (VictoriaMetrics + vmalert as their own processes) is measured by `python -m bench stack`, see STACK.md there.

## Charts

### Push fires 39.6 µs after the anomalous sample is written; polling every 60 s fires 20 s after it at the median

![Push fires 39.6 µs after the anomalous sample is written; polling every 60 s fires 20 s after it at the median](charts/latency.svg)

### With 1,000 varied checks a series matches 13 of them, so push pays 43.9 µs per sample for 1,000 checks

![With 1,000 varied checks a series matches 13 of them, so push pays 43.9 µs per sample for 1,000 checks](charts/mixed.svg)

### A spike is expensive because of new series, not checks: creating 9,000 series takes 0.12 busy s without any checks, 0.56 s with push's K=10

![A spike is expensive because of new series, not checks: creating 9,000 series takes 0.12 busy s without any checks, 0.56 s with push's K=10](charts/timeline-spike.svg)

### A storm of 500 alerts at once barely registers: push's second goes from 0.025 to 0.087 busy s

![A storm of 500 alerts at once barely registers: push's second goes from 0.025 to 0.087 busy s](charts/timeline-storm.svg)

### Polling every 60 s never fires for 91% of the anomalies shorter than 60 s: 82% fall between ticks, 9% merge into an alert still on from an earlier one. Push missed 0 of 120.

![Polling every 60 s never fires for 91% of the anomalies shorter than 60 s: 82% fall between ticks, 9% merge into an alert still on from an earlier one. Push missed 0 of 120.](charts/missed.svg)

### A WAL append is 74% waiting for the disk: 106 µs of 142 µs per sample is the sync (fdatasync); in memory the whole append takes 11.1 µs

![A WAL append is 74% waiting for the disk: 106 µs of 142 µs per sample is the sync (fdatasync); in memory the whole append takes 11.1 µs](charts/wal.svg)

### Syncing once per scrape cuts a WAL append from 142 µs to 11.4 µs per sample at N=100 and 11.2 µs at N=10,000; push then fires 104 ms after the sample, once its scrape is on disk

![Syncing once per scrape cuts a WAL append from 142 µs to 11.4 µs per sample at N=100 and 11.2 µs at N=10,000; push then fires 104 ms after the sample, once its scrape is on disk](charts/group-commit.svg)

## Caveats: read before quoting a number

- **Virtual clock not validated in this run.** Run `uv run python -m bench validate <this dir>` and re-render: it measures how far real-time latency is from the virtual one.
- **Missed = unseen + merged.** An anomaly is missed when it never produced a FIRING. *Unseen*: no tick fell inside it. *Merged*: a tick saw it, but the alert was still firing from an earlier anomaly of the same series, because no tick saw the series recover in between (1163 across poll runs). An operator would see an alert during a merged anomaly, but one raised for something else.
- **Push latency excludes the rest of the scrape.** As specified, push processing is the wall time of the one append that fired. Appends of the same scrape that ran before it are in `queue_p50_ms` / `queue_p99_ms` in results.csv.
- **Poll's query.** `TimeSeriesStore.latest` answers from an inverted label index (the intersection of each matcher pair's series); over all poll runs it is 16% of evaluation time. Each check queries on its own, as a rule in a rule group does, and there is no query cache across checks.
- **The spike measures series creation.** `SeriesRegistry.record` picks a new series id with `max()` over all ids, which is O(N) per new series, so the spike's first second costs up to 0.583 busy s (memory, N=1,000) for push and poll alike. That is a store cost, not a check cost; it was not changed here.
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
| steady memory N=1,000 K=10 poll every 1 s | 3 | 8.94 | 4% | 19.7 | 5% | 0.0287 | 5% |
| steady memory N=1,000 K=10 poll every 15 s | 3 | 8.94 | 4% | 1.54 | 1% | 0.0105 | 4% |
| steady memory N=1,000 K=10 poll every 60 s | 3 | 8.94 | 4% | 0.548 | 20% | 0.00949 | 5% |
| steady memory N=1,000 K=10 push | 3 | 24.7 | 1% | 15.8 | 3% | 0.0247 | 1% |

Push evaluation cost at K=10 is 15.8 µs per sample with a run-to-run range of 0.5 µs: the effect is larger than the noise (threshold: 3x the range).

## All configurations

| scenario | mode | N | K | model | interval | ticks | anomalies | missed | of which merged | latency p50 | latency p99 | utilization | peak 1 s | eval µs/sample |
|---|---|--:|--:|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| steady | memory | 100 | 1 | push | – | 600 | 120 | 0 (0%) | 0 | 39.6 µs | 69.3 µs | 0.00111 | 0.00304 | 2.05 |
| steady | memory | 100 | 1 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 241 µs | 331 µs | 0.00113 | 0.0016 | 2.16 |
| steady | memory | 100 | 1 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4 s | 14 s | 0.000927 | 0.00159 | 0.166 |
| steady | memory | 100 | 1 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.000914 | 0.00157 | 0.0424 |
| steady | memory | 100 | 10 | push | – | 600 | 120 | 0 (0%) | 0 | 143 µs | 173 µs | 0.00248 | 0.00659 | 15.7 |
| steady | memory | 100 | 10 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 2 ms | 2.16 ms | 0.00282 | 0.00539 | 19.1 |
| steady | memory | 100 | 10 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4 s | 14 s | 0.00106 | 0.00532 | 1.48 |
| steady | memory | 100 | 10 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.00095 | 0.00518 | 0.4 |
| steady | memory | 100 | 100 | push | – | 600 | 120 | 0 (0%) | 0 | 1.14 ms | 1.33 ms | 0.0153 | 0.0381 | 144 |
| steady | memory | 100 | 100 | poll | 1 s | 600 | 120 | 0 (0%) | 0 | 19.6 ms | 21.7 ms | 0.0201 | 0.0452 | 192 |
| steady | memory | 100 | 100 | poll | 15 s | 40 | 120 | 63 (52%) | 10 | 4.02 s | 14 s | 0.00235 | 0.0436 | 14.4 |
| steady | memory | 100 | 100 | poll | 60 s | 10 | 120 | 99 (82%) | 16 | 20 s | 52 s | 0.00132 | 0.0487 | 4.09 |
| steady | memory | 1,000 | 1 | push | – | 180 | 330 | 0 (0%) | 0 | 40 µs | 66.8 µs | 0.0114 | 0.0226 | 2.2 |
| steady | memory | 1,000 | 1 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 2.09 ms | 24.3 ms | 0.0117 | 0.0603 | 2.5 |
| steady | memory | 1,000 | 1 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4 s | 14 s | 0.00932 | 0.015 | 0.153 |
| steady | memory | 1,000 | 1 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17 s | 54.3 s | 0.00922 | 0.015 | 0.0469 |
| steady | memory | 1,000 | 10 | push | – | 180 | 330 | 0 (0%) | 0 | 149 µs | 197 µs | 0.0246 | 0.0538 | 15.5 |
| steady | memory | 1,000 | 10 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 18.9 ms | 43.7 ms | 0.0295 | 0.0975 | 20.4 |
| steady | memory | 1,000 | 10 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4.02 s | 14 s | 0.0107 | 0.0592 | 1.54 |
| steady | memory | 1,000 | 10 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17 s | 54.3 s | 0.00977 | 0.054 | 0.597 |
| steady | memory | 1,000 | 100 | push | – | 180 | 330 | 0 (0%) | 0 | 1.18 ms | 1.31 ms | 0.148 | 0.39 | 139 |
| steady | memory | 1,000 | 100 | poll | 1 s | 180 | 330 | 0 (0%) | 0 | 189 ms | 235 ms | 0.2 | 0.456 | 191 |
| steady | memory | 1,000 | 100 | poll | 15 s | 12 | 330 | 159 (48%) | 23 | 4.23 s | 14.2 s | 0.0246 | 0.465 | 15.4 |
| steady | memory | 1,000 | 100 | poll | 60 s | 3 | 330 | 261 (79%) | 5 | 17.3 s | 54.6 s | 0.0145 | 0.477 | 5.31 |
| steady | memory | 10,000 | 1 | push | – | 60 | 1186 | 0 (0%) | 0 | 39.2 µs | 67.3 µs | 0.12 | 0.195 | 2.99 |
| steady | memory | 10,000 | 1 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 20.1 ms | 39.4 ms | 0.112 | 0.16 | 2.18 |
| steady | memory | 10,000 | 1 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.02 s | 14 s | 0.0918 | 0.167 | 0.197 |
| steady | memory | 10,000 | 1 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.0905 | 0.154 | 0.0675 |
| steady | memory | 10,000 | 10 | push | – | 60 | 1186 | 0 (0%) | 0 | 152 µs | 216 µs | 0.267 | 0.587 | 17.8 |
| steady | memory | 10,000 | 10 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 195 ms | 266 ms | 0.302 | 0.577 | 21.1 |
| steady | memory | 10,000 | 10 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.2 s | 14.3 s | 0.111 | 0.582 | 1.95 |
| steady | memory | 10,000 | 10 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.0991 | 0.576 | 0.773 |
| steady | memory | 10,000 | 100 | push | – | 60 | 1186 | 0 (0%) | 0 | 1.26 ms | 1.47 ms | 1.54 | 4.5 | 145 |
| steady | memory | 10,000 | 100 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 1.93 s | 2.64 s | 2.2 | 4.78 | 211 |
| steady | memory | 10,000 | 100 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 6.07 s | 16.1 s | 0.281 | 5.03 | 19.3 |
| steady | memory | 10,000 | 100 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.169 | 4.96 | 8.08 |
| steady | wal | 100 | 1 | push | – | 120 | 29 | 0 (0%) | 0 | 557 µs | 906 µs | 0.0142 | 0.0322 | – |
| steady | wal | 100 | 1 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 278 µs | 330 µs | 0.0133 | 0.0241 | 2.52 |
| steady | wal | 100 | 1 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.013 | 0.0241 | 0.185 |
| steady | wal | 100 | 1 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.013 | 0.0241 | 0.0531 |
| steady | wal | 100 | 10 | push | – | 120 | 29 | 0 (0%) | 0 | 679 µs | 1.01 ms | 0.0141 | 0.0315 | – |
| steady | wal | 100 | 10 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 2.07 ms | 2.22 ms | 0.015 | 0.0278 | 19.9 |
| steady | wal | 100 | 10 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.0132 | 0.0278 | 1.61 |
| steady | wal | 100 | 10 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.0131 | 0.0279 | 0.521 |
| steady | wal | 100 | 100 | push | – | 120 | 29 | 0 (0%) | 0 | 2.14 ms | 2.68 ms | 0.028 | 0.0639 | – |
| steady | wal | 100 | 100 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 19.9 ms | 23.9 ms | 0.0326 | 0.0649 | 196 |
| steady | wal | 100 | 100 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4.02 s | 11 s | 0.0147 | 0.0725 | 16.6 |
| steady | wal | 100 | 100 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.0136 | 0.0694 | 5.54 |
| steady | wal-batch | 100 | 1 | push | – | 120 | 29 | 0 (0%) | 0 | 1.31 ms | 1.72 ms | 0.00114 | 0.00337 | – |
| steady | wal-batch | 100 | 1 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 255 µs | 295 µs | 0.00135 | 0.002 | 2.31 |
| steady | wal-batch | 100 | 1 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.00113 | 0.00194 | 0.176 |
| steady | wal-batch | 100 | 1 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.00112 | 0.00196 | 0.0535 |
| steady | wal-batch | 100 | 10 | push | – | 120 | 29 | 0 (0%) | 0 | 2.92 ms | 3.94 ms | 0.00255 | 0.00634 | – |
| steady | wal-batch | 100 | 10 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 2.03 ms | 2.12 ms | 0.00308 | 0.00563 | 19.7 |
| steady | wal-batch | 100 | 10 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4 s | 11 s | 0.00128 | 0.00558 | 1.61 |
| steady | wal-batch | 100 | 10 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.00117 | 0.00563 | 0.515 |
| steady | wal-batch | 100 | 100 | push | – | 120 | 29 | 0 (0%) | 0 | 15.7 ms | 18.8 ms | 0.0142 | 0.0353 | – |
| steady | wal-batch | 100 | 100 | poll | 1 s | 120 | 29 | 0 (0%) | 0 | 20.1 ms | 20.9 ms | 0.0207 | 0.0451 | 196 |
| steady | wal-batch | 100 | 100 | poll | 15 s | 8 | 29 | 18 (62%) | 0 | 4.02 s | 11 s | 0.00271 | 0.0429 | 15.9 |
| steady | wal-batch | 100 | 100 | poll | 60 s | 2 | 29 | 27 (93%) | 0 | 18.5 s | 25.9 s | 0.00168 | 0.048 | 5.6 |
| steady | wal-batch | 1,000 | 1 | push | – | 120 | 193 | 0 (0%) | 0 | 9.78 ms | 16.7 ms | 0.0101 | 0.0192 | – |
| steady | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 2.18 ms | 2.78 ms | 0.0147 | 0.066 | 2.2 |
| steady | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3 s | 14 s | 0.0126 | 0.0638 | 0.163 |
| steady | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8 s | 27.8 s | 0.0125 | 0.0638 | 0.0517 |
| steady | wal-batch | 1,000 | 10 | push | – | 120 | 193 | 0 (0%) | 0 | 22.1 ms | 23.9 ms | 0.0221 | 0.05 | – |
| steady | wal-batch | 1,000 | 10 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 19.5 ms | 20.2 ms | 0.0322 | 0.0833 | 19.7 |
| steady | wal-batch | 1,000 | 10 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3.02 s | 14 s | 0.0141 | 0.0638 | 1.63 |
| steady | wal-batch | 1,000 | 10 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8.02 s | 27.8 s | 0.013 | 0.0638 | 0.513 |
| steady | wal-batch | 1,000 | 100 | push | – | 120 | 193 | 0 (0%) | 0 | 140 ms | 166 ms | 0.143 | 0.38 | – |
| steady | wal-batch | 1,000 | 100 | poll | 1 s | 120 | 193 | 0 (0%) | 0 | 193 ms | 214 ms | 0.208 | 0.455 | 195 |
| steady | wal-batch | 1,000 | 100 | poll | 15 s | 8 | 193 | 91 (47%) | 10 | 3.22 s | 14.2 s | 0.0291 | 0.491 | 16.6 |
| steady | wal-batch | 1,000 | 100 | poll | 60 s | 2 | 193 | 174 (90%) | 0 | 8.25 s | 28.1 s | 0.0182 | 0.447 | 5.73 |
| steady | wal-batch | 10,000 | 1 | push | – | 60 | 1186 | 0 (0%) | 0 | 104 ms | 147 ms | 0.112 | 0.179 | – |
| steady | wal-batch | 10,000 | 1 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 22.4 ms | 39.1 ms | 0.119 | 0.186 | 2.36 |
| steady | wal-batch | 10,000 | 1 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.02 s | 14 s | 0.0975 | 0.188 | 0.192 |
| steady | wal-batch | 10,000 | 1 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.0963 | 0.189 | 0.0762 |
| steady | wal-batch | 10,000 | 10 | push | – | 60 | 1186 | 0 (0%) | 0 | 235 ms | 293 ms | 0.252 | 0.527 | – |
| steady | wal-batch | 10,000 | 10 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 210 ms | 294 ms | 0.325 | 0.625 | 22.3 |
| steady | wal-batch | 10,000 | 10 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 4.21 s | 14.2 s | 0.122 | 0.684 | 2 |
| steady | wal-batch | 10,000 | 10 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.11 | 0.665 | 0.865 |
| steady | wal-batch | 10,000 | 100 | push | – | 60 | 1186 | 0 (0%) | 0 | 1.4 s | 1.68 s | 1.49 | 4.43 | – |
| steady | wal-batch | 10,000 | 100 | poll | 1 s | 60 | 1186 | 0 (0%) | 0 | 2.06 s | 2.78 s | 2.33 | 5.24 | 223 |
| steady | wal-batch | 10,000 | 100 | poll | 15 s | 4 | 1186 | 632 (53%) | 38 | 6.1 s | 16.3 s | 0.289 | 5.35 | 19.8 |
| steady | wal-batch | 10,000 | 100 | poll | 60 s | 1 | 1186 | 1186 (100%) | 0 | – | – | 0.178 | 5.33 | 8.65 |
| spike | memory | 100 | 1 | push | – | 600 | 117 | 0 (0%) | 0 | 38.9 µs | 98.1 µs | 0.0016 | 0.0177 | 1.3 |
| spike | memory | 100 | 1 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 1.99 ms | 2.14 ms | 0.00282 | 0.015 | 9.66 |
| spike | memory | 100 | 1 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5 s | 14 s | 0.00151 | 0.0132 | 0.639 |
| spike | memory | 100 | 1 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14 s | 58 s | 0.00144 | 0.0111 | 0.171 |
| spike | memory | 100 | 10 | push | – | 600 | 117 | 0 (0%) | 0 | 142 µs | 224 µs | 0.00351 | 0.0533 | 14.5 |
| spike | memory | 100 | 10 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 18.7 ms | 19.4 ms | 0.0153 | 0.0797 | 95.9 |
| spike | memory | 100 | 10 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5.02 s | 14 s | 0.00235 | 0.0662 | 6.45 |
| spike | memory | 100 | 10 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14 s | 58 s | 0.00166 | 0.0415 | 1.68 |
| spike | memory | 100 | 100 | push | – | 600 | 117 | 0 (0%) | 0 | 1.12 ms | 1.36 ms | 0.0212 | 0.378 | 137 |
| spike | memory | 100 | 100 | poll | 1 s | 600 | 117 | 0 (0%) | 0 | 187 ms | 190 ms | 0.133 | 0.446 | 909 |
| spike | memory | 100 | 100 | poll | 15 s | 40 | 117 | 59 (50%) | 10 | 5.19 s | 14.2 s | 0.0105 | 0.452 | 62.9 |
| spike | memory | 100 | 100 | poll | 60 s | 10 | 117 | 94 (80%) | 14 | 14.2 s | 58.2 s | 0.00399 | 0.482 | 17.8 |
| spike | memory | 1,000 | 1 | push | – | 180 | 350 | 0 (0%) | 0 | 40.3 µs | 116 µs | 0.0286 | 0.191 | 2.45 |
| spike | memory | 1,000 | 1 | poll | 1 s | 180 | 350 | 0 (0%) | 0 | 3.69 ms | 66.3 ms | 0.037 | 0.161 | 5.81 |
| spike | memory | 1,000 | 1 | poll | 15 s | 12 | 350 | 174 (50%) | 17 | 5 s | 14 s | 0.0236 | 0.161 | 0.428 |
| spike | memory | 1,000 | 1 | poll | 60 s | 3 | 350 | 286 (82%) | 5 | 13.5 s | 54.4 s | 0.0229 | 0.161 | 0.141 |
| spike | memory | 1,000 | 10 | push | – | 180 | 350 | 0 (0%) | 0 | 149 µs | 257 µs | 0.0637 | 0.555 | 16.5 |
| spike | memory | 1,000 | 10 | poll | 1 s | 180 | 350 | 0 (0%) | 0 | 20.3 ms | 265 ms | 0.167 | 0.567 | 57.9 |
| spike | memory | 1,000 | 10 | poll | 15 s | 12 | 350 | 174 (50%) | 17 | 5.02 s | 14.2 s | 0.0332 | 0.567 | 4.27 |
| spike | memory | 1,000 | 10 | poll | 60 s | 3 | 350 | 286 (82%) | 5 | 14 s | 54.8 s | 0.0264 | 0.583 | 1.55 |
| spike | wal | 100 | 1 | push | – | 120 | 30 | 0 (0%) | 0 | 524 µs | 818 µs | 0.0416 | 0.235 | – |
| spike | wal | 100 | 1 | poll | 1 s | 120 | 30 | 0 (0%) | 0 | 1.94 ms | 3.82 ms | 0.042 | 0.228 | 4.62 |
| spike | wal | 100 | 1 | poll | 15 s | 8 | 30 | 15 (50%) | 4 | 3 s | 12.6 s | 0.0406 | 0.224 | 0.332 |
| spike | wal | 100 | 1 | poll | 60 s | 2 | 30 | 25 (83%) | 0 | 6 s | 23.6 s | 0.0406 | 0.224 | 0.114 |
| spike | wal-batch | 100 | 1 | push | – | 120 | 30 | 0 (0%) | 0 | 1.72 ms | 11 ms | 0.00343 | 0.0168 | – |
| spike | wal-batch | 100 | 1 | poll | 1 s | 120 | 30 | 0 (0%) | 0 | 1.93 ms | 2.02 ms | 0.00401 | 0.0155 | 4.22 |
| spike | wal-batch | 100 | 1 | poll | 15 s | 8 | 30 | 15 (50%) | 4 | 3 s | 12.6 s | 0.00275 | 0.0116 | 0.324 |
| spike | wal-batch | 100 | 1 | poll | 60 s | 2 | 30 | 25 (83%) | 0 | 6 s | 23.6 s | 0.00268 | 0.0116 | 0.112 |
| spike | wal-batch | 1,000 | 1 | push | – | 120 | 265 | 0 (0%) | 0 | 10.1 ms | 184 ms | 0.036 | 0.184 | – |
| spike | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 265 | 0 (0%) | 0 | 20 ms | 42.3 ms | 0.0443 | 0.178 | 4.69 |
| spike | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 265 | 153 (58%) | 16 | 3.03 s | 14 s | 0.0302 | 0.135 | 0.337 |
| spike | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 265 | 234 (88%) | 0 | 7.04 s | 29 s | 0.0295 | 0.135 | 0.122 |
| storm | memory | 100 | 1 | push | – | 600 | 183 | 0 (0%) | 0 | 36.5 µs | 53.1 µs | 0.00111 | 0.00435 | 1.75 |
| storm | memory | 100 | 1 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 257 µs | 564 µs | 0.00116 | 0.00197 | 2.3 |
| storm | memory | 100 | 1 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8 s | 13 s | 0.00095 | 0.0016 | 0.175 |
| storm | memory | 100 | 1 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.3 s | 0.000937 | 0.00157 | 0.0424 |
| storm | memory | 100 | 10 | push | – | 600 | 183 | 0 (0%) | 0 | 135 µs | 171 µs | 0.00244 | 0.00821 | 15.1 |
| storm | memory | 100 | 10 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 2.05 ms | 5.06 ms | 0.0029 | 0.0132 | 19.7 |
| storm | memory | 100 | 10 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8.01 s | 13 s | 0.00109 | 0.00625 | 1.59 |
| storm | memory | 100 | 10 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.3 s | 0.000974 | 0.00526 | 0.412 |
| storm | memory | 100 | 100 | push | – | 600 | 183 | 0 (0%) | 0 | 1.09 ms | 1.97 ms | 0.0147 | 0.0583 | 138 |
| storm | memory | 100 | 100 | poll | 1 s | 600 | 183 | 0 (0%) | 0 | 20 ms | 50.9 ms | 0.0203 | 0.0522 | 193 |
| storm | memory | 100 | 100 | poll | 15 s | 40 | 183 | 70 (38%) | 11 | 8.05 s | 13 s | 0.0025 | 0.0536 | 15.7 |
| storm | memory | 100 | 100 | poll | 60 s | 10 | 183 | 159 (87%) | 13 | 12.5 s | 56.3 s | 0.00135 | 0.0493 | 4.15 |
| storm | memory | 1,000 | 1 | push | – | 180 | 774 | 0 (0%) | 0 | 32.8 µs | 62.9 µs | 0.0114 | 0.0248 | 2.45 |
| storm | memory | 1,000 | 1 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 5.13 ms | 5.13 ms | 0.0123 | 0.0951 | 3.36 |
| storm | memory | 1,000 | 1 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8.01 s | 13 s | 0.00912 | 0.0148 | 0.185 |
| storm | memory | 1,000 | 1 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.5 s | 50.2 s | 0.00898 | 0.0149 | 0.0463 |
| storm | memory | 1,000 | 10 | push | – | 180 | 774 | 0 (0%) | 0 | 130 µs | 222 µs | 0.0259 | 0.0879 | 17 |
| storm | memory | 1,000 | 10 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 50.4 ms | 50.4 ms | 0.0297 | 0.107 | 20.7 |
| storm | memory | 1,000 | 10 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8.05 s | 13 s | 0.0108 | 0.0603 | 1.85 |
| storm | memory | 1,000 | 10 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.5 s | 50.2 s | 0.00944 | 0.0603 | 0.508 |
| storm | memory | 1,000 | 100 | push | – | 180 | 774 | 0 (0%) | 0 | 1.01 ms | 1.35 ms | 0.156 | 0.669 | 147 |
| storm | memory | 1,000 | 100 | poll | 1 s | 180 | 774 | 0 (0%) | 0 | 532 ms | 532 ms | 0.203 | 0.571 | 194 |
| storm | memory | 1,000 | 100 | poll | 15 s | 12 | 774 | 134 (17%) | 18 | 8.55 s | 13.4 s | 0.0275 | 0.563 | 18.6 |
| storm | memory | 1,000 | 100 | poll | 60 s | 3 | 774 | 732 (95%) | 5 | 12.7 s | 50.4 s | 0.0137 | 0.455 | 4.78 |
| storm | memory | 10,000 | 1 | push | – | 60 | 5871 | 0 (0%) | 0 | 32.8 µs | 59.4 µs | 0.123 | 0.254 | 3.27 |
| storm | memory | 10,000 | 1 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 51.6 ms | 54.6 ms | 0.113 | 0.179 | 2.28 |
| storm | memory | 10,000 | 1 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 8.05 s | 8.05 s | 0.0924 | 0.192 | 0.227 |
| storm | memory | 10,000 | 1 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.0913 | 0.202 | 0.119 |
| storm | memory | 10,000 | 10 | push | – | 60 | 5871 | 0 (0%) | 0 | 129 µs | 183 µs | 0.291 | 0.922 | 20.1 |
| storm | memory | 10,000 | 10 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 508 ms | 508 ms | 0.313 | 0.631 | 22.3 |
| storm | memory | 10,000 | 10 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 8.52 s | 8.52 s | 0.114 | 0.607 | 2.38 |
| storm | memory | 10,000 | 10 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.0986 | 0.614 | 0.803 |
| storm | memory | 10,000 | 100 | push | – | 60 | 5871 | 0 (0%) | 0 | 1.02 ms | 1.37 ms | 1.72 | 6.73 | 163 |
| storm | memory | 10,000 | 100 | poll | 1 s | 60 | 5871 | 0 (0%) | 0 | 5.16 s | 5.16 s | 2.37 | 5.25 | 228 |
| storm | memory | 10,000 | 100 | poll | 15 s | 4 | 5871 | 547 (9%) | 69 | 13.7 s | 13.7 s | 0.342 | 5.81 | 25.2 |
| storm | memory | 10,000 | 100 | poll | 60 s | 1 | 5871 | 5871 (100%) | 0 | – | – | 0.169 | 4.86 | 7.91 |
| storm | wal | 100 | 1 | push | – | 120 | 69 | 0 (0%) | 0 | 421 µs | 680 µs | 0.0133 | 0.0324 | – |
| storm | wal | 100 | 1 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 591 µs | 591 µs | 0.013 | 0.0245 | 2.65 |
| storm | wal | 100 | 1 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | 12.2 s | 0.0128 | 0.0245 | 0.241 |
| storm | wal | 100 | 1 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.0128 | 0.0245 | 0.0485 |
| storm | wal | 100 | 10 | push | – | 120 | 69 | 0 (0%) | 0 | 641 µs | 1.06 ms | 0.0143 | 0.0425 | – |
| storm | wal | 100 | 10 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 5.23 ms | 5.23 ms | 0.0148 | 0.0281 | 20.3 |
| storm | wal | 100 | 10 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8.01 s | 12.2 s | 0.013 | 0.0281 | 2.12 |
| storm | wal | 100 | 10 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.0128 | 0.0281 | 0.491 |
| storm | wal | 100 | 100 | push | – | 120 | 69 | 0 (0%) | 0 | 1.89 ms | 3.85 ms | 0.029 | 0.121 | – |
| storm | wal | 100 | 100 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 51.9 ms | 51.9 ms | 0.0329 | 0.0678 | 201 |
| storm | wal | 100 | 100 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8.05 s | 12.2 s | 0.0149 | 0.0668 | 21 |
| storm | wal | 100 | 100 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.0133 | 0.071 | 5.52 |
| storm | wal-batch | 100 | 1 | push | – | 120 | 69 | 0 (0%) | 0 | 2.06 ms | 2.06 ms | 0.00114 | 0.00308 | – |
| storm | wal-batch | 100 | 1 | poll | 1 s | 120 | 69 | 0 (0%) | 0 | 547 µs | 547 µs | 0.00104 | 0.0023 | 2.1 |
| storm | wal-batch | 100 | 1 | poll | 15 s | 8 | 69 | 8 (12%) | 0 | 8 s | 12.2 s | 0.000855 | 0.0021 | 0.218 |
| storm | wal-batch | 100 | 1 | poll | 60 s | 2 | 69 | 69 (100%) | 0 | – | – | 0.000838 | 0.0021 | 0.049 |
| storm | wal-batch | 1,000 | 1 | push | – | 120 | 685 | 0 (0%) | 0 | 15.5 ms | 15.5 ms | 0.01 | 0.02 | – |
| storm | wal-batch | 1,000 | 1 | poll | 1 s | 120 | 685 | 0 (0%) | 0 | 5.3 ms | 5.3 ms | 0.0098 | 0.0211 | 2.1 |
| storm | wal-batch | 1,000 | 1 | poll | 15 s | 8 | 685 | 106 (15%) | 12 | 8.01 s | 12 s | 0.00791 | 0.0191 | 0.209 |
| storm | wal-batch | 1,000 | 1 | poll | 60 s | 2 | 685 | 671 (98%) | 0 | 4.5 s | 22.5 s | 0.00775 | 0.0191 | 0.0513 |
| mixed | memory | 1,000 | 10 | push | – | 180 | 340 | 0 (0%) | 0 | 43.4 µs | 67.8 µs | 0.0125 | 0.0356 | 3.16 |
| mixed | memory | 1,000 | 10 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 2.21 ms | 5.02 ms | 0.0117 | 0.0244 | 2.37 |
| mixed | memory | 1,000 | 10 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5 s | 14 s | 0.00947 | 0.0221 | 0.176 |
| mixed | memory | 1,000 | 10 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | 54.3 s | 0.00935 | 0.0221 | 0.0554 |
| mixed | memory | 1,000 | 100 | push | – | 180 | 340 | 0 (0%) | 0 | 58.2 µs | 96.3 µs | 0.0147 | 0.113 | 5.45 |
| mixed | memory | 1,000 | 100 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 4.88 ms | 6.12 ms | 0.0142 | 0.0217 | 4.95 |
| mixed | memory | 1,000 | 100 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5.01 s | 14 s | 0.00965 | 0.0214 | 0.365 |
| mixed | memory | 1,000 | 100 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | 54.3 s | 0.00939 | 0.0215 | 0.111 |
| mixed | memory | 1,000 | 1000 | push | – | 180 | 340 | 0 (0%) | 0 | 174 µs | 273 µs | 0.0434 | 0.871 | 34.1 |
| mixed | memory | 1,000 | 1000 | poll | 1 s | 180 | 340 | 0 (0%) | 0 | 37.1 ms | 44.5 ms | 0.0474 | 0.0847 | 37.7 |
| mixed | memory | 1,000 | 1000 | poll | 15 s | 12 | 340 | 165 (49%) | 32 | 5.04 s | 14 s | 0.0125 | 0.0953 | 2.79 |
| mixed | memory | 1,000 | 1000 | poll | 60 s | 3 | 340 | 273 (80%) | 5 | 23 s | 54.4 s | 0.0105 | 0.0791 | 0.798 |
| mixed | memory | 10,000 | 10 | push | – | 60 | 1192 | 0 (0%) | 0 | 41.3 µs | 77.5 µs | 0.13 | 0.331 | 3.41 |
| mixed | memory | 10,000 | 10 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 22.1 ms | 74.9 ms | 0.121 | 0.197 | 2.48 |
| mixed | memory | 10,000 | 10 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.02 s | 14 s | 0.0983 | 0.206 | 0.213 |
| mixed | memory | 10,000 | 10 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.0977 | 0.24 | 0.153 |
| mixed | memory | 10,000 | 100 | push | – | 60 | 1192 | 0 (0%) | 0 | 59.9 µs | 95.5 µs | 0.165 | 1.11 | 6.88 |
| mixed | memory | 10,000 | 100 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 46.5 ms | 115 ms | 0.146 | 0.222 | 5.1 |
| mixed | memory | 10,000 | 100 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.05 s | 14 s | 0.0997 | 0.254 | 0.474 |
| mixed | memory | 10,000 | 100 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.0965 | 0.209 | 0.153 |
| mixed | memory | 10,000 | 1000 | push | – | 60 | 1192 | 0 (0%) | 0 | 179 µs | 277 µs | 0.535 | 8.95 | 43.9 |
| mixed | memory | 10,000 | 1000 | poll | 1 s | 60 | 1192 | 0 (0%) | 0 | 349 ms | 481 ms | 0.467 | 0.906 | 37 |
| mixed | memory | 10,000 | 1000 | poll | 15 s | 4 | 1192 | 636 (53%) | 44 | 4.35 s | 14.4 s | 0.127 | 0.876 | 3.05 |
| mixed | memory | 10,000 | 1000 | poll | 60 s | 1 | 1192 | 1192 (100%) | 0 | – | – | 0.11 | 0.915 | 1.33 |

Columns are described in `bench/run.py`; every row is in results.csv, per-second data for spike and storm in timeline.csv.
