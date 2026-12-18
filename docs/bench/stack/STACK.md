# gregoreo vs VictoriaMetrics + vmalert: the whole stack

Preset `stack full`, gregoreo `91ddd18`, VictoriaMetrics v1.158.0, Python 3.14.4, AMD EPYC 9V74 80-Core Processor, Linux 7.0.0-1024-azure. Mixed workload, one scrape every 10 s sent to both stacks as Prometheus remote write (snappy, at most 2,000 samples per request) to `/api/v1/write`, 30 scrapes with anomalies and a quiet tail; CPU and RSS read after a 30 s warm-up.

| stack | N | K | CPU (millicores) | processes | RSS (MiB) | processes | disk (MiB) | alerting CPU | alerting RSS (MiB) | detected | latency p50 | p99 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| gregoreo | 10,000 | 0 | 35.2 |  | 81.3 |  | 11.3 | - | - | - | - | - |
| VictoriaMetrics alone | 10,000 | 0 | 2.95 |  | 61.2 |  | 6.1 | - | - | - | - | - |
| gregoreo | 10,000 | 10 | 45.7 |  | 85.7 |  | 11.6 | 10.4 | 4.4 | 466/466 | 273 ms | 769 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 10 | 7.87 | vm 7.05 + vmalert 0.82 | 101.8 | vm 76.8 + vmalert 25 | 9.8 | 4.92 | 40.6 | 466/466 | 46.3 s | 51.3 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 10 | 4.29 | vm 3.92 + vmalert 0.37 | 95.5 | vm 71.3 + vmalert 24.2 | 9.8 | 1.34 | 34.3 | 305/466 | 98.8 s | 139 s |
| gregoreo | 10,000 | 100 | 53.3 |  | 90.3 |  | 12.0 | 18 | 9 | 466/466 | 326 ms | 790 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 100 | 15.6 | vm 12.4 + vmalert 3.24 | 109.3 | vm 83.8 + vmalert 25.5 | 9.8 | 12.7 | 48.1 | 466/466 | 46.2 s | 51.2 s |
| VictoriaMetrics + vmalert every 15 s, latency offset 1 s | 10,000 | 100 | 18.8 | vm 15.3 + vmalert 3.53 | 114.8 | vm 89.5 + vmalert 25.3 | 9.8 | 15.9 | 53.6 | 466/466 | 15.6 s | 20.6 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 100 | 6.21 | vm 5.26 + vmalert 0.95 | 97.7 | vm 72.9 + vmalert 24.8 | 9.8 | 3.26 | 36.5 | 340/466 | 107 s | 137 s |
| gregoreo | 100,000 | 0 | 366 |  | 481 |  | 116.0 | - | - | - | - | - |
| VictoriaMetrics alone | 100,000 | 0 | 13.1 |  | 84.9 |  | 42.6 | - | - | - | - | - |
| gregoreo | 100,000 | 100 | 612 |  | 575.4 |  | 130.9 | 246 | 94.4 | 4777/4777 | 3.27 s | 7.5 s |
| VictoriaMetrics + vmalert every 15 s | 100,000 | 100 | 106 | vm 96.3 + vmalert 9.32 | 224.5 | vm 191 + vmalert 33.5 | 50.9 | 92.6 | 140 | 4777/4777 | 47.2 s | 52.3 s |
| VictoriaMetrics + vmalert every 60 s | 100,000 | 100 | 38.9 | vm 36.4 + vmalert 2.53 | 202 | vm 171.4 + vmalert 30.6 | 50.9 | 25.8 | 117 | 3144/4777 | 70.4 s | 100 s |

*Alerting* = the same stack with checks / vmalert minus without (K=0): the part of the total that alerting adds. Values near zero, negative ones included, are within the noise of two separate runs.

## Caveats

- **Python against Go.** gregoreo is Python; VictoriaMetrics and vmalert are Go. Storage alone (K=0) is mostly that difference: decoding the requests and appending in Python against Go. A faster language would shrink gregoreo's side, not the other.
- **gregoreo holds the hot tail in memory** (the registry: the newest closed segment and the active one, plus each series' newest sample; ADR 0042), so the samples it holds are bounded by the segment size, not the TTL; VictoriaMetrics keeps samples on disk, compressed.
- **Disk** is measured after a clean shutdown: gregoreo's WAL is uncompressed, VictoriaMetrics' storage compressed.
- **vmalert defaults.** VictoriaMetrics hides samples newer than `-search.latencyOffset` (30 s) and vmalert queries `-rule.evalDelay` (30 s) in the past, to avoid incomplete data; `latency offset 1 s` sets both to 1 s.
- **One machine, loopback only.** A real deployment puts a network, and often more hops (vmselect, a load balancer), between vmalert and the data.
- **gregoreo's endpoint** answers after the checks have run (one request at a time); VictoriaMetrics answers once the samples are buffered.

## Charts

- `charts/stack-cpu.svg`: With N=100,000 series and K=100 checks, gregoreo uses 612 millicores of CPU; VictoriaMetrics + vmalert every 15 s use 106 millicores
- `charts/stack-memory.svg`: With N=100,000 and K=100, gregoreo holds 575 MiB in memory; VictoriaMetrics + vmalert every 15 s hold 224 MiB
- `charts/stack-latency.svg`: gregoreo alerts 326 ms after the anomalous sample is due; VictoriaMetrics + vmalert every 60 s alert 107 s after it (medians)
