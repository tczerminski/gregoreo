# `.col` against VictoriaMetrics: node-1s.jsonl.zst

Corpus: 641 series, 2881936 samples, scrape interval 1 s, 0 NaN and 0 stale markers (stale markers are samples too and are in every count). Digest `8064f4e652af555bf114a129614595fab0e0ee61dd0da4d5fb0729e8e2812dda`.

Both sides were fed the same samples, shifted by one constant so the newest lands at 2026-12-13T16:59:00+00:00 (1797181140000 ms). That is a minute before `now` = 2026-12-13T17:00:00+00:00 (1797181200000 ms), or, when the window would cross the start of a UTC month, a minute before that month's start.

| target | full segments: samples/series | full segments: blocks B/sample | full segments: .col B/sample | all segments: samples/series | all segments: blocks B/sample | all segments: .col B/sample | VM storage B/sample | VM with indexdb B/sample | VM rows vs sent |
|---|---|---|---|---|---|---|---|---|---|
| 26 | 26.0 (173 of 174 segments) | 2.937 | 5.195 | 25.8 | 2.944 | 5.217 | | | |
| 64 | 63.9 (70 of 71 segments) | 2.011 | 2.809 | 63.3 | 2.017 | 2.824 | | | |
| 512 | 511.5 (8 of 9 segments) | 1.140 | 1.228 | 499.6 | 1.150 | 1.241 | | | |
| 4096 | 4088.0 (1 of 2 segments) | 0.940 | 0.947 | 2248.0 | 0.968 | 0.985 | | | |
| VictoriaMetrics | | | | | | | 0.407 | 0.425 | all 2881936 |

## What this measures

- The headline is storage bytes divided by the samples sent, on both sides. It is not divided by the rows VictoriaMetrics reports storing: a row it dropped or merged would otherwise make it look cheaper.
- gregoreo's headline is the full segments: every segment but the last, which is the only one cut by the corpus' end rather than by the segment size, and holds fewer samples per series than the target. The all-segments columns include it. Each figure divides its own bytes by its own samples; every segment together holds every corpus sample, or the run fails.
- VictoriaMetrics' indexdb (the series index) is reported separately in the `with indexdb` column; the headline column leaves it out.
- VictoriaMetrics' merge: `vm_merges_total` 11 before `/internal/force_merge`, 12 after; the wait ended on: merge seen. Parts after it (`vm_parts`): indexdb/file 1, indexdb/inmemory 0, storage/big 0, storage/inmemory 0, storage/small 1.
- gregoreo's two figures: `blocks` is the COL_BLOCK records' payloads, the codec's output plus each block's 12-byte head (series id and length); `.col` is the whole file, which adds the head, the streams, the index and every record's header, so it carries per-segment overhead. That overhead is why the target matters: a small target means many small segments and the overhead is paid for each. The `.col` total may also drift by a few bytes with `now`, because absolute timestamps sit in headers and varints.

## Read back from VictoriaMetrics

Every sample was exported again (`/api/v1/export`) and compared with the corpus, values as float64 bits and timestamps exactly: 2881936 compared, 49995 values differ (43232 in series no anonymization shifts, 6763 in the shifted wall-clock series `go_memstats_last_gc_time_seconds`, `node_boot_time_seconds`, `node_time_seconds`, `process_start_time_seconds`), 0 missing, 0 extra, 0 moved timestamps, 0 timestamps the export repeated; 0 NaN payloads and 0 negative zeros unchecked (the export writes `null` and `0`). The read-back took 2.8 s.

**VictoriaMetrics did not give back every sample bit for bit**, so its figure is lossy storage set against gregoreo's lossless `.col`: different categories, compared here by size only.

Largest difference: 2.38419e-06 absolute, 9.96622e-13 relative. Values that differ, per metric: `go_memstats_last_gc_time_seconds` 3387, `node_disk_flush_requests_time_seconds_total` 676, `node_disk_io_time_seconds_total` 614, `node_disk_io_time_weighted_seconds_total` 396, `node_disk_write_time_seconds_total` 424, `node_pressure_cpu_waiting_seconds_total` 1177, `node_pressure_io_stalled_seconds_total` 1200, `node_pressure_io_waiting_seconds_total` 1297, `node_pressure_irq_stalled_seconds_total` 1151, `node_schedstat_running_seconds_total` 13663, `node_schedstat_waiting_seconds_total` 18138, `node_time_seconds` 3376, `node_timex_frequency_adjustment_ratio` 4496.

| series | corpus t (ms) | corpus bits | VM bits | corpus value | VM value |
|---|---|---|---|---|---|
| `{__name__="node_disk_flush_requests_time_seconds_total",device="vda",instance="node-exporter:9100",job="node"}` | 1767225647007 | `4077d8f9db22d0e6` | `4077d8f9db22d0e5` | 381.56100000000004 | 381.561 |
| `{__name__="node_disk_io_time_seconds_total",device="vda",instance="node-exporter:9100",job="node"}` | 1767225625000 | `4089acf9db22d0e6` | `4089acf9db22d0e5` | 821.6220000000001 | 821.622 |
| `{__name__="node_disk_io_time_weighted_seconds_total",device="vda",instance="node-exporter:9100",job="node"}` | 1767225745000 | `40b3014666666667` | `40b3014666666666` | 4865.275000000001 | 4865.275 |
| `{__name__="node_disk_write_time_seconds_total",device="vda",instance="node-exporter:9100",job="node"}` | 1767225613008 | `40b07a389374bc6b` | `40b07a389374bc6a` | 4218.2210000000005 | 4218.221 |
| `{__name__="node_pressure_cpu_waiting_seconds_total",instance="node-exporter:9100",job="node"}` | 1767225600000 | `407771e3400b88cb` | `407771e3400b88ca` | 375.11798100000004 | 375.117981 |
| `{__name__="node_pressure_io_stalled_seconds_total",instance="node-exporter:9100",job="node"}` | 1767225690007 | `405842a58b3f63c4` | `405842a58b3f63c3` | 97.04135400000001 | 97.041354 |
| `{__name__="node_pressure_io_waiting_seconds_total",instance="node-exporter:9100",job="node"}` | 1767225600000 | `40591b14163779e9` | `40591b14163779ea` | 100.42310099999999 | 100.423101 |
| `{__name__="node_pressure_irq_stalled_seconds_total",instance="node-exporter:9100",job="node"}` | 1767225608002 | `4091169daf4adbc7` | `4091169daf4adbc6` | 1093.6539890000001 | 1093.653989 |
| `{__name__="node_schedstat_running_seconds_total",cpu="0",instance="node-exporter:9100",job="node"}` | 1767225602002 | `40a2f78ab8525b30` | `40a2f78ab8525a55` | 2427.770937513 | 2427.7709375129 |
| `{__name__="node_schedstat_waiting_seconds_total",cpu="0",instance="node-exporter:9100",job="node"}` | 1767225600000 | `40acd32233cbf92c` | `40acd32233cc0a5a` | 3689.566801428 | 3689.56680143 |
| `{__name__="node_timex_frequency_adjustment_ratio",instance="node-exporter:9100",job="node"}` | 1767225600000 | `3ff000024228997c` | `3ff0000242288f0a` | 1.0000021538085937 | 1.000002153808 |
| `{__name__="go_memstats_last_gc_time_seconds",instance="node-exporter:9100",job="node"}` | 1767225602002 | `41da556e404106f5` | `41da556e404106f7` | 1767225601.0160496 | 1767225601.01605 |
| `{__name__="node_time_seconds",instance="node-exporter:9100",job="node"}` | 1767225600000 | `41da556e4000eab4` | `41da556e4000eab5` | 1767225600.0143251 | 1767225600.0143254 |

The largest relative difference: `{__name__="node_schedstat_waiting_seconds_total",cpu="1",instance="node-exporter:9100",job="node"}` at 1767229702005 ms, 3010.592485163 (`40a7852f5a371ce7`) given back as 3010.59248516 (`40a7852f5a370321`).

## What this does not measure

- CPU, memory, latency or query speed, on either side. The replay times are not a benchmark of either system.
- VictoriaMetrics' deduplication or retention: retention is set to 100 years so it cannot drop samples; the `VM rows vs sent` column shows any difference.
- NaN payloads and the sign of -0.0 on VictoriaMetrics' side: its JSON export writes every NaN as `null` and -0.0 as `0`, so the read-back counts them as unchecked, not as kept or lost.
- Why the two codecs differ in size: timestamp bytes and value bytes are not measured apart on either side.
- Anything but this one corpus: another workload may compress differently.
