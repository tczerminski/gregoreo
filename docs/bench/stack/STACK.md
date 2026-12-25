# gregoreo vs VictoriaMetrics + vmalert: the whole stack

Preset `stack full`, gregoreo `e6f3cb9`, VictoriaMetrics v1.158.0, Python 3.14.4, AMD EPYC 9V45 96-Core Processor, Linux 7.0.0-1024-azure. Mixed workload, one scrape every 10 s sent to both stacks as Prometheus remote write (snappy, at most 2,000 samples per request) to `/api/v1/write`, 30 scrapes with anomalies and a quiet tail; CPU and RSS read after a 30 s warm-up.

| stack | N | K | CPU (millicores) | processes | RSS (MiB) | processes | disk (MiB) | alerting CPU | alerting RSS (MiB) | detected | latency p50 | p99 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| gregoreo | 10,000 | 0 | 27.7 | ingest 11.8 + gateway 15.9 | 117.6 | ingest 69 + gateway 48.6 | 11.3 | - | - | - | - | - |
| VictoriaMetrics alone | 10,000 | 0 | 2.42 |  | 59.5 |  | 6.2 | - | - | - | - | - |
| gregoreo | 10,000 | 10 | 37.7 | ingest 20.4 + gateway 17.3 | 120.6 | ingest 73.6 + gateway 47 | 11.8 | 9.98 | 3 | 466/466 | 224 ms | 389 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 10 | 6.63 | vm 5.87 + vmalert 0.76 | 101.4 | vm 76.6 + vmalert 24.8 | 9.8 | 4.21 | 41.9 | 466/466 | 47.9 s | 52.9 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 10 | 3.98 | vm 3.61 + vmalert 0.37 | 94.2 | vm 70.2 + vmalert 24 | 9.8 | 1.56 | 34.7 | 340/466 | 54 s | 84 s |
| gregoreo | 10,000 | 100 | 43.6 | ingest 27 + gateway 16.7 | 125.1 | ingest 78.2 + gateway 46.9 | 12.2 | 15.9 | 7.5 | 466/466 | 261 ms | 468 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 100 | 12.3 | vm 9.63 + vmalert 2.63 | 111.6 | vm 86.1 + vmalert 25.5 | 9.8 | 9.84 | 52.1 | 466/466 | 47.9 s | 52.9 s |
| VictoriaMetrics + vmalert every 15 s, latency offset 1 s | 10,000 | 100 | 15 | vm 12.2 + vmalert 2.84 | 110 | vm 84.5 + vmalert 25.5 | 9.8 | 12.6 | 50.5 | 466/466 | 9.8 s | 14.8 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 100 | 4.6 | vm 3.89 + vmalert 0.71 | 94.2 | vm 69.5 + vmalert 24.7 | 9.8 | 2.18 | 34.7 | 310/466 | 105 s | 135 s |
| gregoreo | 100,000 | 0 | 302 | ingest 135 + gateway 167 | 551.3 | ingest 409 + gateway 142.3 | 116.0 | - | - | - | - | - |
| VictoriaMetrics alone | 100,000 | 0 | 10.8 |  | 83.1 |  | 42.7 | - | - | - | - | - |
| gregoreo | 100,000 | 100 | 476 | ingest 306 + gateway 170 | 638.2 | ingest 496.1 + gateway 142.1 | 133.1 | 174 | 86.9 | 4777/4777 | 2.39 s | 5.04 s |
| VictoriaMetrics + vmalert every 15 s | 100,000 | 100 | 87.6 | vm 79.5 + vmalert 8.16 | 225 | vm 191.6 + vmalert 33.4 | 50.9 | 76.8 | 142 | 4777/4777 | 49.8 s | 54.9 s |
| VictoriaMetrics + vmalert every 60 s | 100,000 | 100 | 27.7 | vm 25.9 + vmalert 1.84 | 190.5 | vm 162.6 + vmalert 27.9 | 50.9 | 16.9 | 107 | 3255/4777 | 61.2 s | 101 s |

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

- `charts/stack-cpu.svg`: With N=100,000 series and K=100 checks, gregoreo uses 476 millicores of CPU; VictoriaMetrics + vmalert every 15 s use 87.6 millicores
- `charts/stack-memory.svg`: With N=100,000 and K=100, gregoreo holds 638 MiB in memory; VictoriaMetrics + vmalert every 15 s hold 225 MiB
- `charts/stack-latency.svg`: gregoreo alerts 261 ms after the anomalous sample is due; VictoriaMetrics + vmalert every 60 s alert 105 s after it (medians)
