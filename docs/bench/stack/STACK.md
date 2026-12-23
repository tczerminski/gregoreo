# gregoreo vs VictoriaMetrics + vmalert: the whole stack

Preset `stack full`, gregoreo `61deff0`, VictoriaMetrics v1.158.0, Python 3.14.4, AMD EPYC 7763 64-Core Processor, Linux 7.0.0-1024-azure. Mixed workload, one scrape every 10 s sent to both stacks as Prometheus remote write (snappy, at most 2,000 samples per request) to `/api/v1/write`, 30 scrapes with anomalies and a quiet tail; CPU and RSS read after a 30 s warm-up.

| stack | N | K | CPU (millicores) | processes | RSS (MiB) | processes | disk (MiB) | alerting CPU | alerting RSS (MiB) | detected | latency p50 | p99 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| gregoreo | 10,000 | 0 | 57.3 |  | 78.7 |  | 11.3 | - | - | - | - | - |
| VictoriaMetrics alone | 10,000 | 0 | 4.11 |  | 61.5 |  | 6.2 | - | - | - | - | - |
| gregoreo | 10,000 | 10 | 71.5 |  | 83.3 |  | 11.6 | 14.2 | 4.6 | 466/466 | 412 ms | 1.04 s |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 10 | 11.1 | vm 9.95 + vmalert 1.18 | 104.7 | vm 79.8 + vmalert 24.9 | 9.8 | 7.02 | 43.2 | 466/466 | 50.4 s | 55.4 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 10 | 6.21 | vm 5.68 + vmalert 0.53 | 93.9 | vm 69.4 + vmalert 24.5 | 9.8 | 2.1 | 32.4 | 312/466 | 95.9 s | 126 s |
| gregoreo | 10,000 | 100 | 78 |  | 87.9 |  | 12.0 | 20.7 | 9.2 | 466/466 | 467 ms | 816 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 100 | 21 | vm 16.6 + vmalert 4.39 | 117.2 | vm 91.7 + vmalert 25.5 | 9.8 | 16.9 | 55.7 | 466/466 | 45.8 s | 50.8 s |
| VictoriaMetrics + vmalert every 15 s, latency offset 1 s | 10,000 | 100 | 25.4 | vm 20.4 + vmalert 4.97 | 120 | vm 94.6 + vmalert 25.4 | 9.8 | 21.3 | 58.5 | 466/466 | 16.3 s | 21.3 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 100 | 8.85 | vm 7.61 + vmalert 1.24 | 101.3 | vm 76.6 + vmalert 24.7 | 9.8 | 4.74 | 39.8 | 303/466 | 58.5 s | 98.5 s |
| gregoreo | 100,000 | 0 | 552 |  | 476.6 |  | 116.0 | - | - | - | - | - |
| VictoriaMetrics alone | 100,000 | 0 | 17.9 |  | 91.3 |  | 42.6 | - | - | - | - | - |
| gregoreo | 100,000 | 100 | 903 |  | 562.2 |  | 130.9 | 352 | 85.6 | 4777/4777 | 14.2 s | 21.3 s |
| VictoriaMetrics + vmalert every 15 s | 100,000 | 100 | 144 | vm 131 + vmalert 13 | 230.9 | vm 196.3 + vmalert 34.6 | 50.9 | 126 | 140 | 4777/4777 | 39.9 s | 45 s |
| VictoriaMetrics + vmalert every 60 s | 100,000 | 100 | 47.7 | vm 44.3 + vmalert 3.37 | 187.2 | vm 158.6 + vmalert 28.6 | 50.9 | 29.8 | 95.9 | 3277/4777 | 81 s | 121 s |

*Alerting* = the same stack with checks / vmalert minus without (K=0): the part of the total that alerting adds. Values near zero, negative ones included, are within the noise of two separate runs.

## Caveats

- **Python against Go.** gregoreo is Python; VictoriaMetrics and vmalert are Go. Storage alone (K=0) is mostly that difference: decoding the requests and appending in Python against Go. A faster language would shrink gregoreo's side, not the other.
- **gregoreo holds the hot tail in memory** (the registry: the newest closed segment and the active one, plus each series' newest sample; ADR 0042), so the samples it holds are bounded by the segment size, not the TTL; VictoriaMetrics keeps samples on disk, compressed.
- **Disk** is measured after a clean shutdown: gregoreo's WAL is uncompressed, VictoriaMetrics' storage compressed.
- **vmalert defaults.** VictoriaMetrics hides samples newer than `-search.latencyOffset` (30 s) and vmalert queries `-rule.evalDelay` (30 s) in the past, to avoid incomplete data; `latency offset 1 s` sets both to 1 s.
- **One machine, loopback only.** A real deployment puts a network, and often more hops (vmselect, a load balancer), between vmalert and the data.
- **gregoreo's endpoint** answers after the checks have run (one request at a time); VictoriaMetrics answers once the samples are buffered.

## Charts

- `charts/stack-cpu.svg`: With N=100,000 series and K=100 checks, gregoreo uses 903 millicores of CPU; VictoriaMetrics + vmalert every 15 s use 144 millicores
- `charts/stack-memory.svg`: With N=100,000 and K=100, gregoreo holds 562 MiB in memory; VictoriaMetrics + vmalert every 15 s hold 231 MiB
- `charts/stack-latency.svg`: gregoreo alerts 467 ms after the anomalous sample is due; VictoriaMetrics + vmalert every 60 s alert 58.5 s after it (medians)
