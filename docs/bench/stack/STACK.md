# gregoreo vs VictoriaMetrics + vmalert: the whole stack

Preset `stack full`, gregoreo `19c4078`, VictoriaMetrics v1.158.0, Python 3.13.13, AMD EPYC 9V74 80-Core Processor, Linux 7.0.0-1020-azure. Mixed workload, one scrape every 10 s sent over HTTP to both stacks, 30 scrapes with anomalies and a quiet tail; CPU and RSS read after a 30 s warm-up.

| stack | N | K | CPU (millicores) | processes | RSS (MiB) | processes | disk (MiB) | alerting CPU | alerting RSS (MiB) | detected | latency p50 | p99 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| gregoreo | 10,000 | 0 | 9.58 |  | 76.8 |  | 10.5 | - | - | - | - | - |
| VictoriaMetrics alone | 10,000 | 0 | 3.13 |  | 67.5 |  | 6.2 | - | - | - | - | - |
| gregoreo | 10,000 | 10 | 12 |  | 80.8 |  | 10.5 | 2.45 | 4 | 466/466 | 113 ms | 184 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 10 | 8.84 | vm 7.97 + vmalert 0.87 | 107.5 | vm 82.7 + vmalert 24.8 | 9.8 | 5.71 | 40 | 466/466 | 39.9 s | 44.9 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 10 | 4.87 | vm 4.45 + vmalert 0.42 | 96.8 | vm 72.3 + vmalert 24.5 | 9.8 | 1.74 | 29.3 | 312/466 | 68.3 s | 98.3 s |
| gregoreo | 10,000 | 100 | 15.2 |  | 85.3 |  | 10.5 | 5.6 | 8.5 | 466/466 | 139 ms | 210 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 100 | 17.2 | vm 13.9 + vmalert 3.34 | 111.3 | vm 85.8 + vmalert 25.5 | 9.8 | 14.1 | 43.8 | 466/466 | 36.9 s | 41.9 s |
| VictoriaMetrics + vmalert every 15 s, latency offset 1 s | 10,000 | 100 | 20.8 | vm 17.1 + vmalert 3.71 | 120.6 | vm 95.2 + vmalert 25.4 | 9.9 | 17.7 | 53.1 | 466/466 | 9.18 s | 14.2 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 100 | 7.05 | vm 6 + vmalert 1.05 | 96.3 | vm 71.7 + vmalert 24.6 | 9.8 | 3.92 | 28.8 | 303/466 | 79.1 s | 119 s |
| gregoreo | 100,000 | 0 | 155 |  | 558.6 |  | 105.0 | - | - | - | - | - |
| VictoriaMetrics alone | 100,000 | 0 | 14.8 |  | 85.2 |  | 43.5 | - | - | - | - | - |
| gregoreo | 100,000 | 100 | 239 |  | 651.4 |  | 105.0 | 84 | 92.8 | 4777/4777 | 2.51 s | 3 s |
| VictoriaMetrics + vmalert every 15 s | 100,000 | 100 | 110 | vm 100 + vmalert 9.76 | 219.9 | vm 186.1 + vmalert 33.8 | 51.7 | 95 | 135 | 4777/4777 | 48.2 s | 53.4 s |
| VictoriaMetrics + vmalert every 60 s | 100,000 | 100 | 37.8 | vm 35.4 + vmalert 2.45 | 194.3 | vm 166 + vmalert 28.3 | 51.7 | 23.1 | 109 | 3277/4777 | 56.8 s | 96.8 s |

*Alerting* = the same stack with checks / vmalert minus without (K=0): the part of the total that alerting adds. Values near zero, negative ones included, are within the noise of two separate runs.

## Caveats

- **Python against Go.** gregoreo is Python; VictoriaMetrics and vmalert are Go. Storage alone (K=0) is mostly that difference: parsing text and appending in Python against Go. A faster language would shrink gregoreo's side, not the other.
- **gregoreo keeps every sample in memory** (the registry; no eviction, no compression yet), so its RSS grows with the run; VictoriaMetrics keeps samples on disk, compressed. Longer runs would widen that gap.
- **Disk** is measured after a clean shutdown: gregoreo's WAL is uncompressed, VictoriaMetrics' storage compressed.
- **vmalert defaults.** VictoriaMetrics hides samples newer than `-search.latencyOffset` (30 s) and vmalert queries `-rule.evalDelay` (30 s) in the past, to avoid incomplete data; `latency offset 1 s` sets both to 1 s.
- **One machine, loopback only.** A real deployment puts a network, and often more hops (vmselect, a load balancer), between vmalert and the data.
- **gregoreo's endpoint** answers after the checks have run (one request at a time); VictoriaMetrics answers once the samples are buffered.

## Charts

- `charts/stack-cpu.svg`: With N=100,000 series and K=100 checks, gregoreo uses 239 millicores of CPU; VictoriaMetrics + vmalert every 15 s use 110 millicores
- `charts/stack-memory.svg`: With N=100,000 and K=100, gregoreo holds 651 MiB in memory; VictoriaMetrics + vmalert every 15 s hold 220 MiB
- `charts/stack-latency.svg`: gregoreo alerts 139 ms after the anomalous sample is due; VictoriaMetrics + vmalert every 60 s alert 79.1 s after it (medians)
