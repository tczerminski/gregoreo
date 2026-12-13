# `.col` against VictoriaMetrics: node-15s.jsonl.zst

Corpus: 641 series, 2692200 samples, scrape interval 15 s, 0 NaN and 0 stale markers (stale markers are samples too and are in every count). Digest `f0c402256023a650d3200222258f19814230c27885b15215e71c233d7211353e`.

Both sides were fed the same samples, shifted by one constant so the newest lands at 2026-12-13T16:59:00+00:00 (1797181140000 ms). That is a minute before `now` = 2026-12-13T17:00:00+00:00 (1797181200000 ms), or, when the window would cross the start of a UTC month, a minute before that month's start.

| target | full segments: samples/series | full segments: blocks B/sample | full segments: .col B/sample | all segments: samples/series | all segments: blocks B/sample | all segments: .col B/sample | VM storage B/sample | VM with indexdb B/sample | VM rows vs sent |
|---|---|---|---|---|---|---|---|---|---|
| 26 | 26.0 (161 of 162 segments) | 3.030 | 5.254 | 25.9 | 3.033 | 5.265 | | | |
| 64 | 63.9 (65 of 66 segments) | 2.074 | 2.867 | 63.6 | 2.079 | 2.876 | | | |
| 512 | 511.5 (8 of 9 segments) | 1.218 | 1.306 | 466.7 | 1.232 | 1.329 | | | |
| 4096 | 4088.0 (1 of 2 segments) | 1.043 | 1.050 | 2100.0 | 1.061 | 1.079 | | | |
| VictoriaMetrics | | | | | | | 0.459 | 0.495 | all 2692200 |

## What this measures

- The headline is storage bytes divided by the samples sent, on both sides. It is not divided by the rows VictoriaMetrics reports storing: a row it dropped or merged would otherwise make it look cheaper.
- gregoreo's headline is the full segments: every segment but the last, which is the only one cut by the corpus' end rather than by the segment size, and holds fewer samples per series than the target. The all-segments columns include it. Each figure divides its own bytes by its own samples; every segment together holds every corpus sample, or the run fails.
- VictoriaMetrics' indexdb (the series index) is reported separately in the `with indexdb` column; the headline column leaves it out.
- VictoriaMetrics' merge: `vm_merges_total` 16 before `/internal/force_merge`, 17 after; the wait ended on: merge seen. Parts after it (`vm_parts`): indexdb/file 1, indexdb/inmemory 0, storage/big 0, storage/inmemory 0, storage/small 1.
- gregoreo's two figures: `blocks` is the COL_BLOCK records' payloads, the codec's output plus each block's 12-byte head (series id and length); `.col` is the whole file, which adds the head, the streams, the index and every record's header, so it carries per-segment overhead. That overhead is why the target matters: a small target means many small segments and the overhead is paid for each. The `.col` total may also drift by a few bytes with `now`, because absolute timestamps sit in headers and varints.

## Read back from VictoriaMetrics

Every sample was exported again (`/api/v1/export`) and compared with the corpus, values as float64 bits and timestamps exactly: 2692200 compared, 50037 values differ (43660 in series no anonymization shifts, 6377 in the shifted wall-clock series `go_memstats_last_gc_time_seconds`, `node_boot_time_seconds`, `node_time_seconds`, `process_start_time_seconds`), 0 missing, 0 extra, 0 moved timestamps, 0 timestamps the export repeated; 0 NaN payloads and 0 negative zeros unchecked (the export writes `null` and `0`). The read-back took 2.7 s.

**VictoriaMetrics did not give back every sample bit for bit**, so its figure is lossy storage set against gregoreo's lossless `.col`: different categories, compared here by size only.

Largest difference: 2.38419e-06 absolute, 9.98107e-13 relative. Values that differ, per metric: `go_memstats_last_gc_time_seconds` 3143, `node_disk_flush_requests_time_seconds_total` 605, `node_disk_io_time_seconds_total` 618, `node_disk_io_time_weighted_seconds_total` 448, `node_disk_read_time_seconds_total` 1, `node_disk_write_time_seconds_total` 394, `node_pressure_cpu_waiting_seconds_total` 1101, `node_pressure_io_stalled_seconds_total` 1134, `node_pressure_io_waiting_seconds_total` 1030, `node_pressure_irq_stalled_seconds_total` 1062, `node_pressure_memory_stalled_seconds_total` 987, `node_pressure_memory_waiting_seconds_total` 497, `node_schedstat_running_seconds_total` 13277, `node_schedstat_waiting_seconds_total` 18306, `node_time_seconds` 3234, `node_timex_frequency_adjustment_ratio` 4200.

| series | corpus t (ms) | corpus bits | VM bits | corpus value | VM value |
|---|---|---|---|---|---|
| `{__name__="node_disk_flush_requests_time_seconds_total",device="vda",instance="node-exporter:9100",job="node"}` | 1767225645000 | `4077d8f9db22d0e6` | `4077d8f9db22d0e5` | 381.56100000000004 | 381.561 |
| `{__name__="node_disk_io_time_seconds_total",device="vda",instance="node-exporter:9100",job="node"}` | 1767225750000 | `4089adf9db22d0e6` | `4089adf9db22d0e5` | 821.7470000000001 | 821.747 |
| `{__name__="node_disk_io_time_weighted_seconds_total",device="vda",instance="node-exporter:9100",job="node"}` | 1767225765000 | `40b30181cac08313` | `40b30181cac08312` | 4865.5070000000005 | 4865.507 |
| `{__name__="node_disk_read_time_seconds_total",device="vda",instance="node-exporter:9100",job="node"}` | 1767272024534 | `406da4189374bc6b` | `406da4189374bc6a` | 237.12800000000001 | 237.128 |
| `{__name__="node_disk_write_time_seconds_total",device="vda",instance="node-exporter:9100",job="node"}` | 1767225615000 | `40b07a389374bc6b` | `40b07a389374bc6a` | 4218.2210000000005 | 4218.221 |
| `{__name__="node_pressure_cpu_waiting_seconds_total",instance="node-exporter:9100",job="node"}` | 1767225735000 | `407775f1d712a0ed` | `407775f1d712a0ec` | 375.37154300000003 | 375.371543 |
| `{__name__="node_pressure_io_stalled_seconds_total",instance="node-exporter:9100",job="node"}` | 1767225690000 | `405842a58b3f63c4` | `405842a58b3f63c3` | 97.04135400000001 | 97.041354 |
| `{__name__="node_pressure_io_waiting_seconds_total",instance="node-exporter:9100",job="node"}` | 1767225600000 | `40591b14163779e9` | `40591b14163779ea` | 100.42310099999999 | 100.423101 |
| `{__name__="node_pressure_irq_stalled_seconds_total",instance="node-exporter:9100",job="node"}` | 1767225645000 | `409117830014f8b5` | `409117830014f8b6` | 1093.8779299999999 | 1093.87793 |
| `{__name__="node_pressure_memory_stalled_seconds_total",instance="node-exporter:9100",job="node"}` | 1767248550000 | `4013daafbc1acde1` | `4013daafbc1acde2` | 4.9635609999999994 | 4.963561 |
| `{__name__="node_pressure_memory_waiting_seconds_total",instance="node-exporter:9100",job="node"}` | 1767245520009 | `40145afa7221858b` | `40145afa7221858c` | 5.088845999999999 | 5.088846 |
| `{__name__="node_schedstat_running_seconds_total",cpu="0",instance="node-exporter:9100",job="node"}` | 1767225630000 | `40a2f80982206765` | `40a2f80982205637` | 2428.018570912 | 2428.01857091 |
| `{__name__="node_schedstat_waiting_seconds_total",cpu="0",instance="node-exporter:9100",job="node"}` | 1767225600000 | `40acd3227b4d3980` | `40acd3227b4d5345` | 3689.567346967 | 3689.56734697 |
| `{__name__="node_timex_frequency_adjustment_ratio",instance="node-exporter:9100",job="node"}` | 1767225600000 | `3ff000024228997c` | `3ff0000242288f0a` | 1.0000021538085937 | 1.000002153808 |
| `{__name__="go_memstats_last_gc_time_seconds",instance="node-exporter:9100",job="node"}` | 1767225645000 | `41da556e4781672c` | `41da556e4781672d` | 1767225630.021922 | 1767225630.0219223 |
| `{__name__="node_time_seconds",instance="node-exporter:9100",job="node"}` | 1767225600000 | `41da556e4000f059` | `41da556e4000f05a` | 1767225600.0146697 | 1767225600.01467 |

The largest relative difference: `{__name__="node_schedstat_waiting_seconds_total",cpu="3",instance="node-exporter:9100",job="node"}` at 1767234345000 ms, 7013.654424667 (`40bb65a7885ffe76`) given back as 7013.65442466 (`40bb65a7885fe065`).

## What this does not measure

- CPU, memory, latency or query speed, on either side. The replay times are not a benchmark of either system.
- VictoriaMetrics' deduplication or retention: retention is set to 100 years so it cannot drop samples; the `VM rows vs sent` column shows any difference.
- NaN payloads and the sign of -0.0 on VictoriaMetrics' side: its JSON export writes every NaN as `null` and -0.0 as `0`, so the read-back counts them as unchecked, not as kept or lost.
- Why the two codecs differ in size: timestamp bytes and value bytes are not measured apart on either side.
- Anything but this one corpus: another workload may compress differently.
