# gregoreo vs VictoriaMetrics + vmalert: the whole stack

Preset `stack full`, gregoreo `091c479`, VictoriaMetrics v1.158.0, Python 3.14.4, AMD EPYC 9V74 80-Core Processor, Linux 7.0.0-1024-azure. Mixed workload, one scrape every 10 s sent to both stacks as Prometheus remote write (snappy, at most 2,000 samples per request) to `/api/v1/write`, 30 scrapes with anomalies and a quiet tail; CPU and RSS read after a 30 s warm-up.

| stack | N | K | CPU (millicores) | processes | RSS (MiB) | processes | disk (MiB) | alerting CPU | alerting RSS (MiB) | detected | latency p50 | p99 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| gregoreo | 10,000 | 0 | 39.6 |  | 78.5 |  | 11.3 | - | - | - | - | - |
| VictoriaMetrics alone | 10,000 | 0 | 3.16 |  | 58.7 |  | 6.1 | - | - | - | - | - |
| gregoreo | 10,000 | 10 | 51.2 |  | 83.1 |  | 11.6 | 11.5 | 4.6 | 466/466 | 386 ms | 1.15 s |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 10 | 7.87 | vm 7 + vmalert 0.87 | 117 | vm 92.2 + vmalert 24.8 | 9.8 | 4.71 | 58.3 | 466/466 | 54.3 s | 59.4 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 10 | 4.6 | vm 4.18 + vmalert 0.42 | 95.5 | vm 71.3 + vmalert 24.2 | 9.8 | 1.44 | 36.8 | 328/466 | 81.3 s | 121 s |
| gregoreo | 10,000 | 100 | 58.2 |  | 87.4 |  | 12.0 | 18.5 | 8.9 | 466/466 | 426 ms | 1.01 s |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 100 | 16.4 | vm 13.1 + vmalert 3.32 | 109.8 | vm 84.5 + vmalert 25.3 | 9.8 | 13.2 | 51.1 | 466/466 | 41.1 s | 46.1 s |
| VictoriaMetrics + vmalert every 15 s, latency offset 1 s | 10,000 | 100 | 19.5 | vm 15.9 + vmalert 3.61 | 113.7 | vm 88.1 + vmalert 25.6 | 9.8 | 16.3 | 55 | 466/466 | 14.2 s | 19.2 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 100 | 6.42 | vm 5.5 + vmalert 0.92 | 102.6 | vm 77.7 + vmalert 24.9 | 9.8 | 3.26 | 43.9 | 312/466 | 85.3 s | 115 s |
| gregoreo | 100,000 | 0 | 421 |  | 477.5 |  | 116.0 | - | - | - | - | - |
| VictoriaMetrics alone | 100,000 | 0 | 13.3 |  | 93.9 |  | 42.6 | - | - | - | - | - |
| gregoreo | 100,000 | 100 | 678 |  | 566 |  | 130.9 | 256 | 88.5 | 4777/4777 | 4.35 s | 10.8 s |
| VictoriaMetrics + vmalert every 15 s | 100,000 | 100 | 110 | vm 100 + vmalert 9.82 | 216.2 | vm 182.2 + vmalert 34 | 50.8 | 96.8 | 122 | 4777/4777 | 46.4 s | 51.6 s |
| VictoriaMetrics + vmalert every 60 s | 100,000 | 100 | 32.9 | vm 30.6 + vmalert 2.29 | 194.7 | vm 167.7 + vmalert 27 | 50.8 | 19.6 | 101 | 3120/4777 | 88.3 s | 118 s |

*Alerting* = the same stack with checks / vmalert minus without (K=0): the part of the total that alerting adds. Values near zero, negative ones included, are within the noise of two separate runs.

## Caveats

- **Python against Go.** gregoreo is Python; VictoriaMetrics and vmalert are Go. Storage alone (K=0) is mostly that difference: decoding the requests and appending in Python against Go. A faster language would shrink gregoreo's side, not the other.
- **gregoreo holds the hot tail in memory** (the registry: the newest closed segment and the active one, plus each series' newest sample; ADR 0042), so the samples it holds are bounded by the segment size, not the TTL; VictoriaMetrics keeps samples on disk, compressed.
- **Disk** is measured after a clean shutdown: gregoreo's WAL is uncompressed, VictoriaMetrics' storage compressed.
- **vmalert defaults.** VictoriaMetrics hides samples newer than `-search.latencyOffset` (30 s) and vmalert queries `-rule.evalDelay` (30 s) in the past, to avoid incomplete data; `latency offset 1 s` sets both to 1 s.
- **One machine, loopback only.** A real deployment puts a network, and often more hops (vmselect, a load balancer), between vmalert and the data.
- **gregoreo's endpoint** answers after the checks have run (one request at a time); VictoriaMetrics answers once the samples are buffered.

## Charts

- `charts/stack-cpu.svg`: With N=100,000 series and K=100 checks, gregoreo uses 678 millicores of CPU; VictoriaMetrics + vmalert every 15 s use 110 millicores
- `charts/stack-memory.svg`: With N=100,000 and K=100, gregoreo holds 566 MiB in memory; VictoriaMetrics + vmalert every 15 s hold 216 MiB
- `charts/stack-latency.svg`: gregoreo alerts 426 ms after the anomalous sample is due; VictoriaMetrics + vmalert every 60 s alert 85.3 s after it (medians)
