# gregoreo vs VictoriaMetrics + vmalert: the whole stack

Preset `stack full`, gregoreo `49b58b5`, VictoriaMetrics v1.158.0, Python 3.14.4, AMD EPYC 9V74 80-Core Processor, Linux 7.0.0-1024-azure. Mixed workload, one scrape every 10 s sent to both stacks as Prometheus remote write (snappy, at most 2,000 samples per request) to `/api/v1/write`, 30 scrapes with anomalies and a quiet tail; CPU and RSS read after a 30 s warm-up.

| stack | N | K | CPU (millicores) | processes | RSS (MiB) | processes | disk (MiB) | alerting CPU | alerting RSS (MiB) | detected | latency p50 | p99 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| gregoreo | 10,000 | 0 | 40.8 | ingest 17.2 + gateway 23.6 | 119.7 | ingest 70.4 + gateway 49.3 | 11.3 | - | - | - | - | - |
| VictoriaMetrics alone | 10,000 | 0 | 3.11 |  | 58.3 |  | 6.2 | - | - | - | - | - |
| gregoreo | 10,000 | 10 | 50.7 | ingest 26.8 + gateway 23.8 | 122.4 | ingest 74.9 + gateway 47.5 | 11.6 | 9.84 | 2.7 | 466/466 | 293 ms | 534 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 10 | 7.92 | vm 7.08 + vmalert 0.84 | 102 | vm 77.1 + vmalert 24.9 | 9.8 | 4.81 | 43.7 | 466/466 | 44.3 s | 49.3 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 10 | 4.61 | vm 4.16 + vmalert 0.45 | 93.7 | vm 69.3 + vmalert 24.4 | 9.8 | 1.5 | 35.4 | 340/466 | 88 s | 118 s |
| gregoreo | 10,000 | 100 | 56.5 | ingest 33.2 + gateway 23.3 | 127.8 | ingest 80.2 + gateway 47.6 | 12.1 | 15.6 | 8.1 | 466/466 | 332 ms | 580 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 100 | 17.1 | vm 13.6 + vmalert 3.45 | 113.5 | vm 88.2 + vmalert 25.3 | 9.8 | 14 | 55.2 | 466/466 | 36.1 s | 41.1 s |
| VictoriaMetrics + vmalert every 15 s, latency offset 1 s | 10,000 | 100 | 17.1 | vm 13.7 + vmalert 3.34 | 107.2 | vm 81.7 + vmalert 25.5 | 9.8 | 14 | 48.9 | 466/466 | 23.4 s | 28.4 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 100 | 6.48 | vm 5.53 + vmalert 0.95 | 98.3 | vm 73.7 + vmalert 24.6 | 9.8 | 3.37 | 40 | 310/466 | 83.4 s | 113 s |
| gregoreo | 100,000 | 0 | 430 | ingest 191 + gateway 239 | 562.3 | ingest 419.5 + gateway 142.8 | 116.0 | - | - | - | - | - |
| VictoriaMetrics alone | 100,000 | 0 | 13.2 |  | 93.7 |  | 43.4 | - | - | - | - | - |
| gregoreo | 100,000 | 100 | 613 | ingest 373 + gateway 240 | 661.3 | ingest 518.4 + gateway 142.9 | 132.9 | 183 | 99 | 4777/4777 | 3.01 s | 6.28 s |
| VictoriaMetrics + vmalert every 15 s | 100,000 | 100 | 107 | vm 97.4 + vmalert 9.47 | 221.8 | vm 187.5 + vmalert 34.3 | 50.9 | 93.7 | 128 | 4777/4777 | 44.6 s | 49.7 s |
| VictoriaMetrics + vmalert every 60 s | 100,000 | 100 | 40 | vm 37.4 + vmalert 2.58 | 198.5 | vm 169.6 + vmalert 28.9 | 50.9 | 26.7 | 105 | 3277/4777 | 49.4 s | 89.4 s |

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

- `charts/stack-cpu.svg`: With N=100,000 series and K=100 checks, gregoreo uses 613 millicores of CPU; VictoriaMetrics + vmalert every 15 s use 107 millicores
- `charts/stack-memory.svg`: With N=100,000 and K=100, gregoreo holds 661 MiB in memory; VictoriaMetrics + vmalert every 15 s hold 222 MiB
- `charts/stack-latency.svg`: gregoreo alerts 332 ms after the anomalous sample is due; VictoriaMetrics + vmalert every 60 s alert 83.4 s after it (medians)
