# gregoreo vs VictoriaMetrics + vmalert: the whole stack

Preset `stack full`, gregoreo `b8cd80e`, VictoriaMetrics v1.158.0, Python 3.14.4, AMD EPYC 9V45 96-Core Processor, Linux 7.0.0-1020-azure. Mixed workload, one scrape every 10 s sent to both stacks as Prometheus remote write (snappy, at most 2,000 samples per request) to `/api/v1/write`, 30 scrapes with anomalies and a quiet tail; CPU and RSS read after a 30 s warm-up.

| stack | N | K | CPU (millicores) | processes | RSS (MiB) | processes | disk (MiB) | alerting CPU | alerting RSS (MiB) | detected | latency p50 | p99 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| gregoreo | 10,000 | 0 | 23.5 |  | 79.4 |  | 11.3 | - | - | - | - | - |
| VictoriaMetrics alone | 10,000 | 0 | 2.47 |  | 57.8 |  | 6.2 | - | - | - | - | - |
| gregoreo | 10,000 | 10 | 24.5 |  | 83.7 |  | 11.4 | 1.02 | 4.3 | 466/466 | 155 ms | 275 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 10 | 6.31 | vm 5.63 + vmalert 0.68 | 110.9 | vm 86.1 + vmalert 24.8 | 9.8 | 3.84 | 53.1 | 466/466 | 45 s | 50.1 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 10 | 3.29 | vm 3.03 + vmalert 0.26 | 93 | vm 68.4 + vmalert 24.6 | 9.8 | 0.82 | 35.2 | 310/466 | 84.2 s | 114 s |
| gregoreo | 10,000 | 100 | 28.4 |  | 88.2 |  | 11.5 | 4.86 | 8.8 | 466/466 | 164 ms | 302 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 100 | 12.6 | vm 9.82 + vmalert 2.74 | 111 | vm 85.6 + vmalert 25.4 | 9.8 | 10.1 | 53.2 | 466/466 | 39.6 s | 44.7 s |
| VictoriaMetrics + vmalert every 15 s, latency offset 1 s | 10,000 | 100 | 14.3 | vm 11.4 + vmalert 2.92 | 121.4 | vm 95.7 + vmalert 25.7 | 9.8 | 11.9 | 63.6 | 466/466 | 23.3 s | 28.3 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 100 | 4.61 | vm 3.87 + vmalert 0.74 | 96.3 | vm 71.6 + vmalert 24.7 | 9.8 | 2.14 | 38.5 | 305/466 | 81.9 s | 122 s |
| gregoreo | 100,000 | 0 | 251 |  | 473.1 |  | 114.4 | - | - | - | - | - |
| VictoriaMetrics alone | 100,000 | 0 | 11.2 |  | 89.8 |  | 42.7 | - | - | - | - | - |
| gregoreo | 100,000 | 100 | 315 |  | 567.7 |  | 123.5 | 64.7 | 94.6 | 4777/4777 | 1.5 s | 3.25 s |
| VictoriaMetrics + vmalert every 15 s | 100,000 | 100 | 90.8 | vm 83 + vmalert 7.76 | 223.8 | vm 189.4 + vmalert 34.4 | 50.8 | 79.7 | 134 | 4777/4777 | 39.4 s | 44.5 s |
| VictoriaMetrics + vmalert every 60 s | 100,000 | 100 | 29.7 | vm 27.7 + vmalert 2 | 199.6 | vm 170.5 + vmalert 29.1 | 50.9 | 18.5 | 110 | 3247/4777 | 70.4 s | 100 s |

*Alerting* = the same stack with checks / vmalert minus without (K=0): the part of the total that alerting adds. Values near zero, negative ones included, are within the noise of two separate runs.

## Caveats

- **Python against Go.** gregoreo is Python; VictoriaMetrics and vmalert are Go. Storage alone (K=0) is mostly that difference: decoding the requests and appending in Python against Go. A faster language would shrink gregoreo's side, not the other.
- **gregoreo keeps every sample in memory** (the registry; no eviction, no compression yet), so its RSS grows with the run; VictoriaMetrics keeps samples on disk, compressed. Longer runs would widen that gap.
- **Disk** is measured after a clean shutdown: gregoreo's WAL is uncompressed, VictoriaMetrics' storage compressed.
- **vmalert defaults.** VictoriaMetrics hides samples newer than `-search.latencyOffset` (30 s) and vmalert queries `-rule.evalDelay` (30 s) in the past, to avoid incomplete data; `latency offset 1 s` sets both to 1 s.
- **One machine, loopback only.** A real deployment puts a network, and often more hops (vmselect, a load balancer), between vmalert and the data.
- **gregoreo's endpoint** answers after the checks have run (one request at a time); VictoriaMetrics answers once the samples are buffered.

## Charts

- `charts/stack-cpu.svg`: With N=100,000 series and K=100 checks, gregoreo uses 315 millicores of CPU; VictoriaMetrics + vmalert every 15 s use 90.8 millicores
- `charts/stack-memory.svg`: With N=100,000 and K=100, gregoreo holds 568 MiB in memory; VictoriaMetrics + vmalert every 15 s hold 224 MiB
- `charts/stack-latency.svg`: gregoreo alerts 164 ms after the anomalous sample is due; VictoriaMetrics + vmalert every 60 s alert 81.9 s after it (medians)
