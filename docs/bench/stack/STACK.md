# gregoreo vs VictoriaMetrics + vmalert: the whole stack

Preset `stack full`, gregoreo `0f338a6`, VictoriaMetrics v1.158.0, Python 3.14.4, AMD EPYC 7763 64-Core Processor, Linux 7.0.0-1024-azure. Mixed workload, one scrape every 10 s sent to both stacks as Prometheus remote write (snappy, at most 2,000 samples per request) to `/api/v1/write`, 30 scrapes with anomalies and a quiet tail; CPU and RSS read after a 30 s warm-up.

| stack | N | K | CPU (millicores) | processes | RSS (MiB) | processes | disk (MiB) | alerting CPU | alerting RSS (MiB) | detected | latency p50 | p99 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| gregoreo | 10,000 | 0 | 53 | ingest 21.7 + gateway 31.4 | 119.6 | ingest 70.2 + gateway 49.4 | 11.3 | - | - | - | - | - |
| VictoriaMetrics alone | 10,000 | 0 | 3.63 |  | 62.3 |  | 6.1 | - | - | - | - | - |
| gregoreo | 10,000 | 10 | 65.5 | ingest 34 + gateway 31.5 | 125.9 | ingest 77.9 + gateway 48 | 11.6 | 12.5 | 6.3 | 466/466 | 373 ms | 664 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 10 | 10.4 | vm 9.37 + vmalert 1.08 | 101.4 | vm 76.5 + vmalert 24.9 | 9.7 | 6.82 | 39.1 | 466/466 | 41.4 s | 46.4 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 10 | 5.74 | vm 5.29 + vmalert 0.45 | 96 | vm 72.5 + vmalert 23.5 | 9.8 | 2.11 | 33.7 | 303/466 | 77.3 s | 117 s |
| gregoreo | 10,000 | 100 | 74.4 | ingest 43.5 + gateway 31 | 131.2 | ingest 83.3 + gateway 47.9 | 12.1 | 21.4 | 11.6 | 466/466 | 425 ms | 761 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 100 | 20.5 | vm 16.2 + vmalert 4.29 | 116.4 | vm 90.9 + vmalert 25.5 | 9.8 | 16.8 | 54.1 | 466/466 | 43.9 s | 48.9 s |
| VictoriaMetrics + vmalert every 15 s, latency offset 1 s | 10,000 | 100 | 22.5 | vm 18 + vmalert 4.5 | 114.5 | vm 89 + vmalert 25.5 | 9.8 | 18.8 | 52.2 | 466/466 | 18.1 s | 23.1 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 100 | 7.94 | vm 6.76 + vmalert 1.18 | 101.8 | vm 76.9 + vmalert 24.9 | 9.8 | 4.31 | 39.5 | 328/466 | 100 s | 140 s |
| gregoreo | 100,000 | 0 | 529 | ingest 217 + gateway 312 | 563 | ingest 419.8 + gateway 143.2 | 116.0 | - | - | - | - | - |
| VictoriaMetrics alone | 100,000 | 0 | 17.5 |  | 94.8 |  | 42.7 | - | - | - | - | - |
| gregoreo | 100,000 | 100 | 827 | ingest 502 + gateway 325 | 701 | ingest 557.8 + gateway 143.2 | 132.9 | 298 | 138 | 4777/4777 | 7.84 s | 20.9 s |
| VictoriaMetrics + vmalert every 15 s | 100,000 | 100 | 133 | vm 121 + vmalert 12.4 | 220.6 | vm 186.4 + vmalert 34.2 | 50.9 | 116 | 126 | 4777/4777 | 48.3 s | 53.4 s |
| VictoriaMetrics + vmalert every 60 s | 100,000 | 100 | 39.8 | vm 37 + vmalert 2.82 | 191.5 | vm 165 + vmalert 26.5 | 50.9 | 22.3 | 96.7 | 3144/4777 | 91.7 s | 122 s |

*Alerting* = the same stack with checks / vmalert minus without (K=0): the part of the total that alerting adds. Values near zero, negative ones included, are within the noise of two separate runs.

## Caveats

- **Python against Go.** gregoreo is Python; VictoriaMetrics and vmalert are Go. Storage alone (K=0) is mostly that difference: decoding the requests and appending in Python against Go. A faster language would shrink gregoreo's side, not the other.
- **gregoreo holds the hot tail in memory** (the registry: the newest closed segment and the active one, plus each series' newest sample; ADR 0042), so the samples it holds are bounded by the segment size, not the TTL; VictoriaMetrics keeps samples on disk, compressed.
- **Disk** is measured after a clean shutdown: gregoreo's WAL is uncompressed, VictoriaMetrics' storage compressed.
- **vmalert defaults.** VictoriaMetrics hides samples newer than `-search.latencyOffset` (30 s) and vmalert queries `-rule.evalDelay` (30 s) in the past, to avoid incomplete data; `latency offset 1 s` sets both to 1 s.
- **One machine, loopback only.** A real deployment puts a network, and often more hops (vmselect, a load balancer), between vmalert and the data.
- **gregoreo's endpoint** answers after the checks have run (one request at a time); VictoriaMetrics answers once the samples are buffered.
- **gregoreo is two processes**, and every figure covers both: `ingest` writes the log and runs the checks, `gateway` takes the HTTP, decodes it and reports the samples to `ingest`. Two Python interpreters are two in memory. A run from before the gateway was one process, so the two do not compare.

## Charts

- `charts/stack-cpu.svg`: With N=100,000 series and K=100 checks, gregoreo uses 827 millicores of CPU; VictoriaMetrics + vmalert every 15 s use 133 millicores
- `charts/stack-memory.svg`: With N=100,000 and K=100, gregoreo holds 701 MiB in memory; VictoriaMetrics + vmalert every 15 s hold 221 MiB
- `charts/stack-latency.svg`: gregoreo alerts 425 ms after the anomalous sample is due; VictoriaMetrics + vmalert every 60 s alert 100 s after it (medians)
