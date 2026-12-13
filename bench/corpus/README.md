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
| `node-15s.jsonl.zst` | 15 s | 641 | 2,692,200 | 4,200 each | 66,204 s (18 h 23 min) | 2 per series | 2,975,714 B |
| `node-1s.jsonl.zst` | 1 s | 641 | 2,881,936 | 4,496 each | 4,495 s (75 min) | none | 2,641,858 B |

Both: 0 duplicates, 0 NaN, 0 stale markers, every series from the first
scrape to the last (none starts late or ends early).

`node-15s` is the usual production interval. `node-1s` repeats the data
shape of ADR 0040's first measurement, for continuity. Each is one
separate recording, long enough for every series to pass 4,096 samples
(`MAX_BLOCK_SAMPLES`, one full `.col` block).

## How they were collected (`meta`)

On a Mac under Podman, then anonymized:

    uv run python -m bench corpus collect --interval 15 --duration 1050m --out node-15s.raw.jsonl.zst
    uv run python -m bench corpus collect --interval 1 --duration 75m --out node-1s.raw.jsonl.zst
    uv run python -m bench corpus anonymize node-15s.raw.jsonl.zst bench/corpus/node-15s.jsonl.zst
    uv run python -m bench corpus anonymize node-1s.raw.jsonl.zst bench/corpus/node-1s.jsonl.zst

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
  ]
}
```

(`gaps` shortened to its first entry; `node-1s` has `"interval_s": 1` and
`"gaps": []`.) `collected_at` is the anonymized epoch, not the real date.
These two were recorded before the collector wrote `duration_s` and
`ragged_edges` into `meta`; a corpus collected today has both.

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
that before the files were committed:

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
  as a binary float add. That gave `process_start_time_seconds` values
  such as 1767225592.5640001 where the raw value had three decimals; the
  anonymizer now adds in decimal, but these files were made before that
  and cannot be redone, since the raw captures are gone (docs/gotchas.md).

What stays exact: every sample count, every delta between timestamps (so
the gaps' lengths too), and every other value, bit for bit. The four
shifted series compress a little differently from a raw capture; both
databases get the same shifted values, so the comparison stays fair
(docs/gotchas.md). What remains: the recording's length, the exporter
and Go versions (public), and that it ran on Linux on aarch64 (a Podman
VM).

## Digests

`corpus_digest` (`bench/corpus.py`) is the sha256 of a canonical byte
layout of the samples, `meta` left out. A reader in another language (the
Rust port) shows it read the same corpus by computing the same digest.

| file | `corpus_digest` |
|---|---|
| `node-15s.jsonl.zst` | `9f058b5bcbee5dcc3fa67a924ff7c697e0fe1b9be75083fbe13e67709101bd31` |
| `node-1s.jsonl.zst` | `b072feea2ebc0e1a9e378248d36187dc2497026c4cbf47621b7d48bc63acda08` |

These are the anonymized files' digests; a raw capture of the same run
has another.
