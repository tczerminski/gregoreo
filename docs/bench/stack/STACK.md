# gregoreo vs VictoriaMetrics + vmalert: the whole stack

Preset `stack full`, gregoreo `cdc2a52`, VictoriaMetrics v1.158.0, Python 3.14.4, AMD EPYC 7763 64-Core Processor, Linux 7.0.0-1024-azure. Mixed workload, one scrape every 10 s sent to both stacks as Prometheus remote write (snappy, at most 2,000 samples per request) to `/api/v1/write`, 30 scrapes with anomalies and a quiet tail; CPU and RSS read after a 30 s warm-up.

| stack | N | K | CPU (millicores) | processes | RSS (MiB) | processes | disk (MiB) | alerting CPU | alerting RSS (MiB) | detected | latency p50 | p99 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| gregoreo | 10,000 | 0 | 46.4 |  | 80.6 |  | 11.3 | - | - | - | - | - |
| VictoriaMetrics alone | 10,000 | 0 | 4 |  | 58.1 |  | 6.2 | - | - | - | - | - |
| gregoreo | 10,000 | 10 | 59.5 |  | 84.6 |  | 11.6 | 13.1 | 4 | 466/466 | 354 ms | 621 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 10 | 10.4 | vm 9.39 + vmalert 1.03 | 107.6 | vm 82.6 + vmalert 25 | 9.8 | 6.42 | 49.5 | 466/466 | 39.6 s | 44.6 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 10 | 5.97 | vm 5.5 + vmalert 0.47 | 92.9 | vm 68.4 + vmalert 24.5 | 9.8 | 1.97 | 34.8 | 310/466 | 72.4 s | 102 s |
| gregoreo | 10,000 | 100 | 71.1 |  | 89.2 |  | 12.0 | 24.7 | 8.6 | 466/466 | 425 ms | 762 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 100 | 21.8 | vm 17.3 + vmalert 4.5 | 119.8 | vm 94.4 + vmalert 25.4 | 9.8 | 17.8 | 61.7 | 466/466 | 39.8 s | 44.8 s |
| VictoriaMetrics + vmalert every 15 s, latency offset 1 s | 10,000 | 100 | 23 | vm 18.4 + vmalert 4.66 | 112.9 | vm 87.4 + vmalert 25.5 | 9.8 | 19 | 54.8 | 466/466 | 22 s | 27.1 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 100 | 7.37 | vm 6.29 + vmalert 1.08 | 98.3 | vm 73.6 + vmalert 24.7 | 9.8 | 3.37 | 40.2 | 305/466 | 91.1 s | 131 s |
| gregoreo | 100,000 | 0 | 466 |  | 479.1 |  | 116.0 | - | - | - | - | - |
| VictoriaMetrics alone | 100,000 | 0 | 17.5 |  | 85.3 |  | 42.7 | - | - | - | - | - |
| gregoreo | 100,000 | 100 | 793 |  | 579 |  | 130.9 | 327 | 99.9 | 4777/4777 | 5.42 s | 16.9 s |
| VictoriaMetrics + vmalert every 15 s | 100,000 | 100 | 136 | vm 124 + vmalert 12.1 | 224.9 | vm 190.1 + vmalert 34.8 | 50.9 | 118 | 140 | 4777/4777 | 42.3 s | 47.4 s |
| VictoriaMetrics + vmalert every 60 s | 100,000 | 100 | 45.9 | vm 42.8 + vmalert 3.11 | 192.8 | vm 163.7 + vmalert 29.1 | 50.9 | 28.4 | 107 | 3247/4777 | 67.2 s | 97.2 s |

*Alerting* = the same stack with checks / vmalert minus without (K=0): the part of the total that alerting adds. Values near zero, negative ones included, are within the noise of two separate runs.

## Caveats

- **Python against Go.** gregoreo is Python; VictoriaMetrics and vmalert are Go. Storage alone (K=0) is mostly that difference: decoding the requests and appending in Python against Go. A faster language would shrink gregoreo's side, not the other.
- **gregoreo holds the hot tail in memory** (the registry: the newest closed segment and the active one, plus each series' newest sample; ADR 0042), so the samples it holds are bounded by the segment size, not the TTL; VictoriaMetrics keeps samples on disk, compressed.
- **Disk** is measured after a clean shutdown: gregoreo's WAL is uncompressed, VictoriaMetrics' storage compressed.
- **vmalert defaults.** VictoriaMetrics hides samples newer than `-search.latencyOffset` (30 s) and vmalert queries `-rule.evalDelay` (30 s) in the past, to avoid incomplete data; `latency offset 1 s` sets both to 1 s.
- **One machine, loopback only.** A real deployment puts a network, and often more hops (vmselect, a load balancer), between vmalert and the data.
- **gregoreo's endpoint** answers after the checks have run (one request at a time); VictoriaMetrics answers once the samples are buffered.

## Charts

- `charts/stack-cpu.svg`: With N=100,000 series and K=100 checks, gregoreo uses 793 millicores of CPU; VictoriaMetrics + vmalert every 15 s use 136 millicores
- `charts/stack-memory.svg`: With N=100,000 and K=100, gregoreo holds 579 MiB in memory; VictoriaMetrics + vmalert every 15 s hold 225 MiB
- `charts/stack-latency.svg`: gregoreo alerts 425 ms after the anomalous sample is due; VictoriaMetrics + vmalert every 60 s alert 91.1 s after it (medians)
