# gregoreo vs VictoriaMetrics + vmalert: the whole stack

Preset `stack full`, gregoreo `d63632a`, VictoriaMetrics v1.158.0, Python 3.14.4, AMD EPYC 9V45 96-Core Processor, Linux 7.0.0-1024-azure. Mixed workload, one scrape every 10 s sent to both stacks as Prometheus remote write (snappy, at most 2,000 samples per request) to `/api/v1/write`, 30 scrapes with anomalies and a quiet tail; CPU and RSS read after a 30 s warm-up.

| stack | N | K | CPU (millicores) | processes | RSS (MiB) | processes | disk (MiB) | alerting CPU | alerting RSS (MiB) | detected | latency p50 | p99 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| gregoreo | 10,000 | 0 | 36.7 |  | 78.4 |  | 11.3 | - | - | - | - | - |
| VictoriaMetrics alone | 10,000 | 0 | 3 |  | 59.3 |  | 6.1 | - | - | - | - | - |
| gregoreo | 10,000 | 10 | 42.7 |  | 83 |  | 11.6 | 6 | 4.6 | 466/466 | 257 ms | 498 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 10 | 7.29 | vm 6.5 + vmalert 0.79 | 101.7 | vm 76.8 + vmalert 24.9 | 9.8 | 4.29 | 42.4 | 466/466 | 44.7 s | 49.7 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 10 | 4.13 | vm 3.74 + vmalert 0.39 | 98.5 | vm 74 + vmalert 24.5 | 9.8 | 1.13 | 39.2 | 340/466 | 77.9 s | 108 s |
| gregoreo | 10,000 | 100 | 50.6 |  | 87.5 |  | 12.0 | 13.8 | 9.1 | 466/466 | 310 ms | 579 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 100 | 13.4 | vm 10.5 + vmalert 2.95 | 120.2 | vm 94.9 + vmalert 25.3 | 9.8 | 10.5 | 60.9 | 466/466 | 49.5 s | 54.5 s |
| VictoriaMetrics + vmalert every 15 s, latency offset 1 s | 10,000 | 100 | 18.4 | vm 15 + vmalert 3.42 | 112.2 | vm 86.8 + vmalert 25.4 | 9.8 | 15.4 | 52.9 | 466/466 | 11.9 s | 16.9 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 100 | 5.5 | vm 4.66 + vmalert 0.84 | 100.1 | vm 75.3 + vmalert 24.8 | 9.8 | 2.5 | 40.8 | 310/466 | 77.1 s | 107 s |
| gregoreo | 100,000 | 0 | 389 |  | 475.5 |  | 116.0 | - | - | - | - | - |
| VictoriaMetrics alone | 100,000 | 0 | 11.8 |  | 82.5 |  | 42.7 | - | - | - | - | - |
| gregoreo | 100,000 | 100 | 600 |  | 562.2 |  | 130.9 | 211 | 86.7 | 4777/4777 | 3.11 s | 6.33 s |
| VictoriaMetrics + vmalert every 15 s | 100,000 | 100 | 101 | vm 91.8 + vmalert 9.24 | 226 | vm 190.6 + vmalert 35.4 | 50.9 | 89.2 | 144 | 4777/4777 | 43.5 s | 48.7 s |
| VictoriaMetrics + vmalert every 60 s | 100,000 | 100 | 36.9 | vm 34.4 + vmalert 2.58 | 199.4 | vm 171.6 + vmalert 27.8 | 50.9 | 25.1 | 117 | 3255/4777 | 55.5 s | 95.5 s |

*Alerting* = the same stack with checks / vmalert minus without (K=0): the part of the total that alerting adds. Values near zero, negative ones included, are within the noise of two separate runs.

## Caveats

- **Python against Go.** gregoreo is Python; VictoriaMetrics and vmalert are Go. Storage alone (K=0) is mostly that difference: decoding the requests and appending in Python against Go. A faster language would shrink gregoreo's side, not the other.
- **gregoreo holds the hot tail in memory** (the registry: the newest closed segment and the active one, plus each series' newest sample; ADR 0042), so the samples it holds are bounded by the segment size, not the TTL; VictoriaMetrics keeps samples on disk, compressed.
- **Disk** is measured after a clean shutdown: gregoreo's WAL is uncompressed, VictoriaMetrics' storage compressed.
- **vmalert defaults.** VictoriaMetrics hides samples newer than `-search.latencyOffset` (30 s) and vmalert queries `-rule.evalDelay` (30 s) in the past, to avoid incomplete data; `latency offset 1 s` sets both to 1 s.
- **One machine, loopback only.** A real deployment puts a network, and often more hops (vmselect, a load balancer), between vmalert and the data.
- **gregoreo's endpoint** answers after the checks have run (one request at a time); VictoriaMetrics answers once the samples are buffered.

## Charts

- `charts/stack-cpu.svg`: With N=100,000 series and K=100 checks, gregoreo uses 600 millicores of CPU; VictoriaMetrics + vmalert every 15 s use 101 millicores
- `charts/stack-memory.svg`: With N=100,000 and K=100, gregoreo holds 562 MiB in memory; VictoriaMetrics + vmalert every 15 s hold 226 MiB
- `charts/stack-latency.svg`: gregoreo alerts 310 ms after the anomalous sample is due; VictoriaMetrics + vmalert every 60 s alert 77.1 s after it (medians)
