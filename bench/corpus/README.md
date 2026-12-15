# The codec corpora

Real samples from a node_exporter, as Prometheus remote-wrote them, kept
bit for bit so that gregoreo's `.col` codec and VictoriaMetrics can be fed
exactly the same input and their stored bytes per sample compared.
Why a corpus and a replay, the format, the denominator and how a corpus is
regenerated: [ADR 0041](../../docs/adr/0041-codec-corpus.md). The format
itself (every rule a reader must enforce, and the digest's byte layout):
the docstring of [`bench/corpus.py`](../corpus.py).

Replay one into both databases (needs Podman or Docker for
VictoriaMetrics):

    uv run python -m bench corpus compare bench/corpus/node-15s.jsonl.zst

The nightly CI job replays both (`tests/containers/test_codec_corpus.py`).

## The files

| file | scrape interval | series | samples | samples per series | span | gaps | size on disk |
|---|---|---|---|---|---|---|---|
| `node-15s.jsonl.zst` | 15 s | 641 | 2,692,200 | 4,200 each | 66,204 s (18 h 23 min) | 2 per series | 2,996,418 B |
| `node-1s.jsonl.zst` | 1 s | 641 | 2,881,936 | 4,496 each | 4,495 s (75 min) | none | 2,624,671 B |

Both: 0 duplicates, 0 NaN, 0 stale markers, every series from the first
scrape to the last (none starts late or ends early).

`node-15s` is the usual production interval. `node-1s` repeats the data
shape of ADR 0040's first measurement, for continuity. Each is one
separate recording, long enough for every series to pass 4,096 samples
(`MAX_BLOCK_SAMPLES`, one full `.col` block).

## How they were collected (`meta`)

On an ARM64 laptop (Apple Silicon) running the containers in a Podman VM,
then anonymized, then repaired (below):

    uv run python -m bench corpus collect --interval 15 --duration 1050m --out node-15s.raw.jsonl.zst
    uv run python -m bench corpus collect --interval 1 --duration 75m --out node-1s.raw.jsonl.zst
    uv run python -m bench corpus anonymize node-15s.raw.jsonl.zst node-15s.anon.jsonl.zst
    uv run python -m bench corpus anonymize node-1s.raw.jsonl.zst node-1s.anon.jsonl.zst
    uv run python -m bench corpus round node-15s.anon.jsonl.zst bench/corpus/node-15s.jsonl.zst --metric process_start_time_seconds --decimals 3
    uv run python -m bench corpus round node-1s.anon.jsonl.zst bench/corpus/node-1s.jsonl.zst --metric process_start_time_seconds --decimals 3

While `collect` runs, its recorder (the endpoint Prometheus remote-writes
to) listens on every interface, unauthenticated, on an ephemeral port:
containers reach the host by a different address on each runtime, so it
cannot bind to just that one portably. Anyone who can reach the machine on
that port during the hours of a collection can POST into the recording.
Collect on a trusted network or behind a host firewall, and check the
counts (series, `duplicates`) before committing a corpus
(`serve_recorder` in `bench/corpus_collect.py`).

Each file's header line carries:

```json
{
  "interval_s": 15,
  "collected_at": "2026-01-01T00:00:00+00:00",
  "prometheus_image": "docker.io/prom/prometheus:v3.17.0@sha256:a6f2ddb4d32d78318cb4b13444db5bc15121785be19b74599ae1067a9a20761c",
  "node_exporter_image": "docker.io/prom/node-exporter:v1.13.1@sha256:7296504d4ada44b7d7ab4431e27e9f9900d8488f8d55842f4b12ae2704e16dfe",
  "victoria_metrics_image": "docker.io/victoriametrics/victoria-metrics:v1.158.0@sha256:ba4d76cc1259e3cd11333778b303a9ba3e0929c7d6331888596abb056b31e4af",
  "duplicates": 0,
  "gaps": [
    [
      "{__name__=\"go_gc_duration_seconds\",instance=\"node-exporter:9100\",job=\"node\",quantile=\"0.0\"}",
      1767269145004,
      1767271439534
    ]
  ],
  "rounded": [
    {
      "metric": "process_start_time_seconds",
      "decimals": 3
    }
  ]
}
```

(`gaps` shortened to its first entry; `node-1s` has `"interval_s": 1` and
`"gaps": []`.) `collected_at` is the anonymized epoch, not the real date.
`rounded` is the repair below. A corpus collected with the current
collector also has `duration_s` and `ragged_edges`.

### The gaps in `node-15s`

The recording machine slept twice during the 17.5 hours. Every series has
the same two holes: one step of 2,294.5 s (about 38 minutes) and one of
954.5 s (about 16 minutes), 1,282 entries in `meta.gaps` (641 series times
2). The scrape count is still complete, 4,200 per series (17.5 hours at
15 s): the collector times its duration with a monotonic clock, which
stops while the machine sleeps, so it recorded 17.5 hours of scraping,
not of wall clock.

The gaps are kept, not cut out: they are real data (a Prometheus that
restarts or loses its target leaves the same), both databases are fed the
same gaps, and each costs a codec one irregular timestamp delta per series
(two large delta-of-delta steps) among 4,200 regular ones.

## Anonymized

A capture from a personal machine tells its hardware and when it ran:
the host name, the kernel build, the firmware and hardware vendor strings,
MAC addresses, an ephemeral port in `instance`, and, through every
timestamp and the sleep gaps' positions, when the machine was awake.
`python -m bench corpus anonymize` (`bench/corpus_anonymize.py`) removed
the identifiers and the absolute times before the files were committed:

- `instance` is `node-exporter:9100` on every series;
- `node_uname_info`'s `nodename` is `node`, its `release` and `version`
  are `redacted`; every label of `node_dmi_info` but `__name__`, `job` and
  `instance` is `redacted`;
- a real MAC in `node_network_info` became `02:00:00:00:00:01`;
- every timestamp moved by one constant so the first sample is at
  2026-01-01T00:00:00Z (`meta.collected_at` and `meta.gaps` with it);
- the values of the four wall-clock series (`node_time_seconds`,
  `node_boot_time_seconds`, `process_start_time_seconds`,
  `go_memstats_last_gc_time_seconds`) moved by the same offset in seconds,
  as a binary float add. That left `process_start_time_seconds` one ulp
  off its three decimals (1767225592.5640001 for 1767225592.564), repaired
  below. The anonymizer now adds in decimal; the raw captures are gone, so
  the shift itself cannot be redone (docs/gotchas.md).

What stays exact: every sample count, every delta between timestamps (so
the gaps' lengths too), and every other value, bit for bit. The shifted
series compress a little differently from a raw capture; both databases
get the same shifted values, so the comparison stays fair
(docs/gotchas.md). What remains in the files: the recording's length, the
exporter and Go versions (public), and that it ran on Linux on aarch64 (a
Podman VM).

What the files do not hide: the repository's commit history dates the
recording. The commit that added a file was made after its recording
ended, and the span and the gaps' offsets from the first sample are in the
file, so the wall-clock times of the gaps can be bounded from the history.
The files carry no identifier and no absolute time; the history carries a
date.

## Repaired

`process_start_time_seconds` was rounded back to three decimals in both
files, once, after anonymizing:

    uv run python -m bench corpus round IN OUT --metric process_start_time_seconds --decimals 3

Why: the binary float shift had put a seventeenth significant digit into
every one of its values (4,200 in `node-15s`, 4,496 in `node-1s`), digits
no exporter wrote, and the read-back then blamed VictoriaMetrics for
dropping them. Its raw value has at most two decimals (boot time plus
jiffies), the millisecond shift added a third, and every value was within
one ulp of a three-decimal number. `round` (`round_series` in
`bench/corpus_anonymize.py`) refuses any value more than 2 ulp from its
rounded decimal, so it can only undo a rounding error, never change real
data; it changed nothing else in either file (checked series by series)
and records itself in `meta.rounded`.

Measured after the repair: VictoriaMetrics gives every value of the
repaired series back bit for bit, 0 differences in either corpus, where
it changed every one of them before (4,200 and 4,496). What still
differs: 43,660 and 43,232 values outside the shifted series (1.62% and
1.50% of all samples), VictoriaMetrics' own, and 6,377 and 6,763 in
`node_time_seconds` and `go_memstats_last_gc_time_seconds`, which keep
the binary shift's bits and are counted apart
([reports](../../docs/bench/codec-corpus/2026-12-13/), ADR 0041
"Measurements").

## Digests

`corpus_digest` (`bench/corpus.py`) is the sha256 of a canonical byte
layout of the samples, `meta` left out. A reader in another language (the
Rust port) shows it read the same corpus by computing the same digest.

| file | `corpus_digest` |
|---|---|
| `node-15s.jsonl.zst` | `f0c402256023a650d3200222258f19814230c27885b15215e71c233d7211353e` |
| `node-1s.jsonl.zst` | `8064f4e652af555bf114a129614595fab0e0ee61dd0da4d5fb0729e8e2812dda` |

These are the anonymized and repaired files' digests; a raw capture of the
same run has another, and so had the files before the repair
(`9f058b5b…` and `b072feea…`).
