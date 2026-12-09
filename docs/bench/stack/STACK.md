# gregoreo vs VictoriaMetrics + vmalert: the whole stack

Preset `stack full`, gregoreo `34534bf`, VictoriaMetrics v1.158.0, Python 3.13.3, Apple M3 Pro, Darwin 25.6.0. Mixed workload, one scrape every 10 s sent over HTTP to both stacks, 30 scrapes with anomalies and a quiet tail; CPU and RSS read after a 30 s warm-up.

| stack | N | K | CPU (millicores) | processes | RSS (MiB) | processes | disk (MiB) | alerting CPU | alerting RSS (MiB) | detected | latency p50 | p99 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| gregoreo | 10,000 | 0 | 7.15 |  | 85.2 |  | 10.5 | - | - | - | - | - |
| VictoriaMetrics alone | 10,000 | 0 | 7.51 |  | 111.1 |  | 5.4 | - | - | - | - | - |
| gregoreo | 10,000 | 10 | 9.54 |  | 81.9 |  | 10.5 | 2.39 | -3.3 | 466/466 | 126 ms | 230 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 10 | 15.5 | vm 14.4 + vmalert 1.13 | 195.2 | vm 169.3 + vmalert 25.9 | 8.9 | 8.01 | 84.1 | 466/466 | 53.2 s | 58.2 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 10 | 9.87 | vm 9.22 + vmalert 0.65 | 178.8 | vm 155.4 + vmalert 23.4 | 8.9 | 2.36 | 67.7 | 340/466 | 106 s | 136 s |
| gregoreo | 10,000 | 100 | 10.7 |  | 88.2 |  | 10.5 | 3.56 | 3 | 466/466 | 153 ms | 173 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 100 | 24.3 | vm 21 + vmalert 3.34 | 210.1 | vm 184.3 + vmalert 25.8 | 8.9 | 16.8 | 99 | 466/466 | 44.5 s | 49.5 s |
| VictoriaMetrics + vmalert every 15 s, latency offset 1 s | 10,000 | 100 | 25.4 | vm 22.6 + vmalert 2.83 | 225.7 | vm 197.4 + vmalert 28.3 | 8.9 | 17.9 | 115 | 466/466 | 16.4 s | 21.5 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 100 | 12.2 | vm 11.1 + vmalert 1.07 | 212.9 | vm 188.9 + vmalert 24 | 9.0 | 4.66 | 102 | 310/466 | 63.3 s | 93.3 s |
| gregoreo | 100,000 | 0 | 102 |  | 557.5 |  | 105.0 | - | - | - | - | - |
| VictoriaMetrics alone | 100,000 | 0 | 19.6 |  | 146.1 |  | 38.9 | - | - | - | - | - |
| gregoreo | 100,000 | 100 | 133 |  | 603.8 |  | 105.0 | 31.3 | 46.3 | 4777/4777 | 1.53 s | 1.97 s |
| VictoriaMetrics + vmalert every 15 s | 100,000 | 100 | 116 | vm 110 + vmalert 6.13 | 349.3 | vm 307.1 + vmalert 42.2 | 47.1 | 96.4 | 203 | 4777/4777 | 40.2 s | 45.4 s |
| VictoriaMetrics + vmalert every 60 s | 100,000 | 100 | 39.6 | vm 37.8 + vmalert 1.71 | 302.3 | vm 273.6 + vmalert 28.7 | 47.1 | 19.9 | 156 | 3255/4777 | 71.2 s | 111 s |

*Alerting* = the same stack with checks / vmalert minus without (K=0): the part of the total that alerting adds. Values near zero, negative ones included, are within the noise of two separate runs.

## Caveats

- **Python against Go.** gregoreo is Python; VictoriaMetrics and vmalert are Go. Storage alone (K=0) is mostly that difference: parsing text and appending in Python against Go. A faster language would shrink gregoreo's side, not the other.
- **gregoreo keeps every sample in memory** (the registry; no eviction, no compression yet), so its RSS grows with the run; VictoriaMetrics keeps samples on disk, compressed. Longer runs would widen that gap.
- **Disk** is measured after a clean shutdown: gregoreo's WAL is uncompressed, VictoriaMetrics' storage compressed.
- **vmalert defaults.** VictoriaMetrics hides samples newer than `-search.latencyOffset` (30 s) and vmalert queries `-rule.evalDelay` (30 s) in the past, to avoid incomplete data; `latency offset 1 s` sets both to 1 s.
- **One machine, loopback only.** A real deployment puts a network, and often more hops (vmselect, a load balancer), between vmalert and the data.
- **gregoreo's endpoint** answers after the checks have run (one request at a time); VictoriaMetrics answers once the samples are buffered.

## Charts

- `charts/stack-cpu.svg`: With N=100,000 series and K=100 checks, gregoreo uses 133 millicores of CPU; VictoriaMetrics + vmalert every 15 s use 116 millicores
- `charts/stack-memory.svg`: With N=100,000 and K=100, gregoreo holds 604 MiB in memory; VictoriaMetrics + vmalert every 15 s hold 349 MiB
- `charts/stack-latency.svg`: gregoreo alerts 153 ms after the anomalous sample is due; VictoriaMetrics + vmalert every 60 s alert 63.3 s after it (medians)
