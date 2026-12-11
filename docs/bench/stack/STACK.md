# gregoreo vs VictoriaMetrics + vmalert: the whole stack

Preset `stack full`, gregoreo `28b99e2`, VictoriaMetrics v1.158.0, Python 3.13.13, AMD EPYC 7763 64-Core Processor, Linux 7.0.0-1020-azure. Mixed workload, one scrape every 10 s sent over HTTP to both stacks, 30 scrapes with anomalies and a quiet tail; CPU and RSS read after a 30 s warm-up.

| stack | N | K | CPU (millicores) | processes | RSS (MiB) | processes | disk (MiB) | alerting CPU | alerting RSS (MiB) | detected | latency p50 | p99 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| gregoreo | 10,000 | 0 | 11 |  | 77 |  | 10.5 | - | - | - | - | - |
| VictoriaMetrics alone | 10,000 | 0 | 3.87 |  | 68 |  | 6.2 | - | - | - | - | - |
| gregoreo | 10,000 | 10 | 14 |  | 81.2 |  | 10.5 | 3 | 4.2 | 466/466 | 134 ms | 183 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 10 | 11.1 | vm 10 + vmalert 1.11 | 100.8 | vm 76 + vmalert 24.8 | 9.9 | 7.24 | 32.8 | 466/466 | 40.5 s | 45.5 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 10 | 6.11 | vm 5.61 + vmalert 0.5 | 99.5 | vm 74.8 + vmalert 24.7 | 9.8 | 2.24 | 31.5 | 310/466 | 73.1 s | 103 s |
| gregoreo | 10,000 | 100 | 17 |  | 85.7 |  | 10.5 | 6.03 | 8.7 | 466/466 | 164 ms | 233 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 100 | 21.4 | vm 16.8 + vmalert 4.58 | 109.6 | vm 84.2 + vmalert 25.4 | 9.8 | 17.5 | 41.6 | 466/466 | 51.3 s | 56.3 s |
| VictoriaMetrics + vmalert every 15 s, latency offset 1 s | 10,000 | 100 | 23.9 | vm 19.2 + vmalert 4.74 | 108.6 | vm 82.9 + vmalert 25.7 | 9.8 | 20 | 40.6 | 466/466 | 25.2 s | 30.2 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 100 | 8.13 | vm 6.95 + vmalert 1.18 | 97.8 | vm 73.2 + vmalert 24.6 | 9.8 | 4.26 | 29.8 | 305/466 | 81.5 s | 122 s |
| gregoreo | 100,000 | 0 | 173 |  | 557.5 |  | 105.0 | - | - | - | - | - |
| VictoriaMetrics alone | 100,000 | 0 | 20.5 |  | 87.1 |  | 43.5 | - | - | - | - | - |
| gregoreo | 100,000 | 100 | 249 |  | 652.1 |  | 105.0 | 76.8 | 94.6 | 4777/4777 | 2.58 s | 3.09 s |
| VictoriaMetrics + vmalert every 15 s | 100,000 | 100 | 138 | vm 125 + vmalert 12.7 | 218.6 | vm 184.7 + vmalert 33.9 | 51.7 | 117 | 132 | 4777/4777 | 49.6 s | 54.7 s |
| VictoriaMetrics + vmalert every 60 s | 100,000 | 100 | 42.4 | vm 39.4 + vmalert 2.97 | 199.8 | vm 173.9 + vmalert 25.9 | 52.5 | 21.9 | 113 | 3247/4777 | 118 s | 148 s |

*Alerting* = the same stack with checks / vmalert minus without (K=0): the part of the total that alerting adds. Values near zero, negative ones included, are within the noise of two separate runs.

## Caveats

- **Python against Go.** gregoreo is Python; VictoriaMetrics and vmalert are Go. Storage alone (K=0) is mostly that difference: parsing text and appending in Python against Go. A faster language would shrink gregoreo's side, not the other.
- **gregoreo keeps every sample in memory** (the registry; no eviction, no compression yet), so its RSS grows with the run; VictoriaMetrics keeps samples on disk, compressed. Longer runs would widen that gap.
- **Disk** is measured after a clean shutdown: gregoreo's WAL is uncompressed, VictoriaMetrics' storage compressed.
- **vmalert defaults.** VictoriaMetrics hides samples newer than `-search.latencyOffset` (30 s) and vmalert queries `-rule.evalDelay` (30 s) in the past, to avoid incomplete data; `latency offset 1 s` sets both to 1 s.
- **One machine, loopback only.** A real deployment puts a network, and often more hops (vmselect, a load balancer), between vmalert and the data.
- **gregoreo's endpoint** answers after the checks have run (one request at a time); VictoriaMetrics answers once the samples are buffered.

## Charts

- `charts/stack-cpu.svg`: With N=100,000 series and K=100 checks, gregoreo uses 249 millicores of CPU; VictoriaMetrics + vmalert every 15 s use 138 millicores
- `charts/stack-memory.svg`: With N=100,000 and K=100, gregoreo holds 652 MiB in memory; VictoriaMetrics + vmalert every 15 s hold 219 MiB
- `charts/stack-latency.svg`: gregoreo alerts 164 ms after the anomalous sample is due; VictoriaMetrics + vmalert every 60 s alert 81.5 s after it (medians)
