# gregoreo vs VictoriaMetrics + vmalert: the whole stack

Preset `stack full`, gregoreo `45b8fe8`, VictoriaMetrics v1.158.0, Python 3.13.13, Intel(R) Xeon(R) 6975P-C, Linux 7.0.0-1021-aws. Mixed workload, one scrape every 10 s sent over HTTP to both stacks, 30 scrapes with anomalies and a quiet tail; CPU and RSS read after a 30 s warm-up.

| stack | N | K | CPU (millicores) | processes | RSS (MiB) | processes | disk (MiB) | alerting CPU | alerting RSS (MiB) | detected | latency p50 | p99 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| gregoreo | 10,000 | 0 | 8.29 |  | 73.3 |  | 10.5 | - | - | - | - | - |
| VictoriaMetrics alone | 10,000 | 0 | 3.32 |  | 67.4 |  | 6.3 | - | - | - | - | - |
| gregoreo | 10,000 | 10 | 9.79 |  | 74.9 |  | 10.5 | 1.5 | 1.6 | 466/466 | 93 ms | 141 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 10 | 9.18 | vm 8.26 + vmalert 0.92 | 101 | vm 75.9 + vmalert 25.1 | 9.8 | 5.86 | 33.6 | 466/466 | 42.5 s | 47.5 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 10 | 5.27 | vm 4.82 + vmalert 0.45 | 93.4 | vm 69.2 + vmalert 24.2 | 9.9 | 1.95 | 26 | 328/466 | 87.1 s | 127 s |
| gregoreo | 10,000 | 100 | 12 |  | 77 |  | 10.5 | 3.68 | 3.7 | 466/466 | 111 ms | 167 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 100 | 16 | vm 12.8 + vmalert 3.18 | 116.4 | vm 91.4 + vmalert 25 | 9.8 | 12.7 | 49 | 466/466 | 49.2 s | 54.2 s |
| VictoriaMetrics + vmalert every 15 s, latency offset 1 s | 10,000 | 100 | 19.6 | vm 16.1 + vmalert 3.47 | 111.9 | vm 86.3 + vmalert 25.6 | 9.8 | 16.3 | 44.5 | 466/466 | 10.4 s | 15.4 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 100 | 6.92 | vm 5.92 + vmalert 1 | 101.4 | vm 77.1 + vmalert 24.3 | 9.9 | 3.6 | 34 | 312/466 | 101 s | 131 s |
| gregoreo | 100,000 | 0 | 149 |  | 545.6 |  | 105.0 | - | - | - | - | - |
| VictoriaMetrics alone | 100,000 | 0 | 15.8 |  | 87.9 |  | 43.5 | - | - | - | - | - |
| gregoreo | 100,000 | 100 | 203 |  | 581.5 |  | 105.0 | 53.8 | 35.9 | 4777/4777 | 2.02 s | 2.7 s |
| VictoriaMetrics + vmalert every 15 s | 100,000 | 100 | 110 | vm 100 + vmalert 9.61 | 216.9 | vm 183.1 + vmalert 33.8 | 51.8 | 94 | 129 | 4777/4777 | 48 s | 53.2 s |
| VictoriaMetrics + vmalert every 60 s | 100,000 | 100 | 41.3 | vm 38.9 + vmalert 2.39 | 215.3 | vm 188.3 + vmalert 27 | 51.7 | 25.5 | 127 | 3120/4777 | 72 s | 102 s |

*Alerting* = the same stack with checks / vmalert minus without (K=0): the part of the total that alerting adds. Values near zero, negative ones included, are within the noise of two separate runs.

## Caveats

- **Python against Go.** gregoreo is Python; VictoriaMetrics and vmalert are Go. Storage alone (K=0) is mostly that difference: parsing text and appending in Python against Go. A faster language would shrink gregoreo's side, not the other.
- **gregoreo keeps every sample in memory** (the registry; no eviction, no compression yet), so its RSS grows with the run; VictoriaMetrics keeps samples on disk, compressed. Longer runs would widen that gap.
- **Disk** is measured after a clean shutdown: gregoreo's WAL is uncompressed, VictoriaMetrics' storage compressed.
- **vmalert defaults.** VictoriaMetrics hides samples newer than `-search.latencyOffset` (30 s) and vmalert queries `-rule.evalDelay` (30 s) in the past, to avoid incomplete data; `latency offset 1 s` sets both to 1 s.
- **One machine, loopback only.** A real deployment puts a network, and often more hops (vmselect, a load balancer), between vmalert and the data.
- **gregoreo's endpoint** answers after the checks have run (one request at a time); VictoriaMetrics answers once the samples are buffered.

## Charts

- `charts/stack-cpu.svg`: With N=100,000 series and K=100 checks, gregoreo uses 203 millicores of CPU; VictoriaMetrics + vmalert every 15 s use 110 millicores
- `charts/stack-memory.svg`: With N=100,000 and K=100, gregoreo holds 582 MiB in memory; VictoriaMetrics + vmalert every 15 s hold 217 MiB
- `charts/stack-latency.svg`: gregoreo alerts 111 ms after the anomalous sample is due; VictoriaMetrics + vmalert every 60 s alert 101 s after it (medians)
