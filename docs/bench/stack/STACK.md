# gregoreo vs VictoriaMetrics + vmalert: the whole stack

Preset `stack full`, gregoreo `7e8e73a`, VictoriaMetrics v1.158.0, Python 3.13.13, AMD EPYC 9V74 80-Core Processor, Linux 7.0.0-1020-azure. Mixed workload, one scrape every 10 s sent over HTTP to both stacks, 30 scrapes with anomalies and a quiet tail; CPU and RSS read after a 30 s warm-up.

| stack | N | K | CPU (millicores) | processes | RSS (MiB) | processes | disk (MiB) | alerting CPU | alerting RSS (MiB) | detected | latency p50 | p99 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| gregoreo | 10,000 | 0 | 9.97 |  | 73.6 |  | 10.5 | - | - | - | - | - |
| VictoriaMetrics alone | 10,000 | 0 | 3.05 |  | 67.6 |  | 6.2 | - | - | - | - | - |
| gregoreo | 10,000 | 10 | 12.2 |  | 75.1 |  | 10.5 | 2.19 | 1.5 | 466/466 | 111 ms | 256 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 10 | 8.18 | vm 7.29 + vmalert 0.89 | 106.2 | vm 81.4 + vmalert 24.8 | 9.9 | 5.13 | 38.6 | 466/466 | 48.7 s | 53.9 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 10 | 4.89 | vm 4.47 + vmalert 0.42 | 92 | vm 67.6 + vmalert 24.4 | 9.8 | 1.84 | 24.4 | 340/466 | 67.7 s | 97.8 s |
| gregoreo | 10,000 | 100 | 14.6 |  | 77.5 |  | 10.5 | 4.66 | 3.9 | 466/466 | 138 ms | 301 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 100 | 17.7 | vm 14.2 + vmalert 3.5 | 107.4 | vm 82 + vmalert 25.4 | 9.8 | 14.7 | 39.8 | 466/466 | 38.5 s | 43.5 s |
| VictoriaMetrics + vmalert every 15 s, latency offset 1 s | 10,000 | 100 | 19.2 | vm 15.7 + vmalert 3.5 | 108.6 | vm 83 + vmalert 25.6 | 9.8 | 16.2 | 41 | 466/466 | 15.8 s | 20.8 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 100 | 7.14 | vm 6.11 + vmalert 1.03 | 99.3 | vm 74.6 + vmalert 24.7 | 9.8 | 4.09 | 31.7 | 303/466 | 70.8 s | 111 s |
| gregoreo | 100,000 | 0 | 180 |  | 553 |  | 105.0 | - | - | - | - | - |
| VictoriaMetrics alone | 100,000 | 0 | 14.6 |  | 87.8 |  | 43.6 | - | - | - | - | - |
| gregoreo | 100,000 | 100 | 255 |  | 586.7 |  | 105.0 | 75.9 | 33.7 | 4777/4777 | 2.72 s | 3.8 s |
| VictoriaMetrics + vmalert every 15 s | 100,000 | 100 | 112 | vm 102 + vmalert 9.42 | 229 | vm 193.6 + vmalert 35.4 | 51.8 | 97.4 | 141 | 4777/4777 | 40.5 s | 45.6 s |
| VictoriaMetrics + vmalert every 60 s | 100,000 | 100 | 36.3 | vm 33.9 + vmalert 2.42 | 199.9 | vm 171.2 + vmalert 28.7 | 52.5 | 21.8 | 112 | 3277/4777 | 68.1 s | 108 s |

*Alerting* = the same stack with checks / vmalert minus without (K=0): the part of the total that alerting adds. Values near zero, negative ones included, are within the noise of two separate runs.

## Caveats

- **Python against Go.** gregoreo is Python; VictoriaMetrics and vmalert are Go. Storage alone (K=0) is mostly that difference: parsing text and appending in Python against Go. A faster language would shrink gregoreo's side, not the other.
- **gregoreo keeps every sample in memory** (the registry; no eviction, no compression yet), so its RSS grows with the run; VictoriaMetrics keeps samples on disk, compressed. Longer runs would widen that gap.
- **Disk** is measured after a clean shutdown: gregoreo's WAL is uncompressed, VictoriaMetrics' storage compressed.
- **vmalert defaults.** VictoriaMetrics hides samples newer than `-search.latencyOffset` (30 s) and vmalert queries `-rule.evalDelay` (30 s) in the past, to avoid incomplete data; `latency offset 1 s` sets both to 1 s.
- **One machine, loopback only.** A real deployment puts a network, and often more hops (vmselect, a load balancer), between vmalert and the data.
- **gregoreo's endpoint** answers after the checks have run (one request at a time); VictoriaMetrics answers once the samples are buffered.

## Charts

- `charts/stack-cpu.svg`: With N=100,000 series and K=100 checks, gregoreo uses 255 millicores of CPU; VictoriaMetrics + vmalert every 15 s use 112 millicores
- `charts/stack-memory.svg`: With N=100,000 and K=100, gregoreo holds 587 MiB in memory; VictoriaMetrics + vmalert every 15 s hold 229 MiB
- `charts/stack-latency.svg`: gregoreo alerts 138 ms after the anomalous sample is due; VictoriaMetrics + vmalert every 60 s alert 70.8 s after it (medians)
