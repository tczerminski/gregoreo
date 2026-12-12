# gregoreo vs VictoriaMetrics + vmalert: the whole stack

Preset `stack full`, gregoreo `a9caf67`, VictoriaMetrics v1.158.0, Python 3.14.4, Intel(R) Xeon(R) 6975P-C, Linux 7.0.0-1018-aws. Mixed workload, one scrape every 10 s sent to both stacks as Prometheus remote write (snappy, at most 2,000 samples per request) to `/api/v1/write`, 30 scrapes with anomalies and a quiet tail; CPU and RSS read after a 30 s warm-up.

| stack | N | K | CPU (millicores) | processes | RSS (MiB) | processes | disk (MiB) | alerting CPU | alerting RSS (MiB) | detected | latency p50 | p99 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| gregoreo | 10,000 | 0 | 26.1 |  | 75.9 |  | 10.5 | - | - | - | - | - |
| VictoriaMetrics alone | 10,000 | 0 | 3.76 |  | 64.9 |  | 6.7 | - | - | - | - | - |
| gregoreo | 10,000 | 10 | 29.1 |  | 80.2 |  | 10.5 | 2.97 | 4.3 | 466/466 | 182 ms | 313 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 10 | 8.68 | vm 7.84 + vmalert 0.84 | 102.6 | vm 77.7 + vmalert 24.9 | 10.5 | 4.92 | 37.7 | 466/466 | 49.6 s | 54.6 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 10 | 4.81 | vm 4.39 + vmalert 0.42 | 92.4 | vm 68.1 + vmalert 24.3 | 9.8 | 1.05 | 27.5 | 305/466 | 86.3 s | 126 s |
| gregoreo | 10,000 | 100 | 30.3 |  | 84.7 |  | 10.5 | 4.21 | 8.8 | 466/466 | 180 ms | 327 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 100 | 15.6 | vm 12.4 + vmalert 3.11 | 105 | vm 79.7 + vmalert 25.3 | 9.8 | 11.8 | 40.1 | 466/466 | 46.8 s | 51.9 s |
| VictoriaMetrics + vmalert every 15 s, latency offset 1 s | 10,000 | 100 | 18.2 | vm 14.7 + vmalert 3.45 | 110.3 | vm 84.9 + vmalert 25.4 | 9.8 | 14.4 | 45.4 | 466/466 | 21.2 s | 26.2 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 100 | 6.31 | vm 5.39 + vmalert 0.92 | 94.9 | vm 70.3 + vmalert 24.6 | 9.8 | 2.55 | 30 | 340/466 | 101 s | 131 s |
| gregoreo | 100,000 | 0 | 258 |  | 463 |  | 105.0 | - | - | - | - | - |
| VictoriaMetrics alone | 100,000 | 0 | 14.4 |  | 81.2 |  | 42.7 | - | - | - | - | - |
| gregoreo | 100,000 | 100 | 336 |  | 556.7 |  | 105.0 | 77.9 | 93.7 | 4777/4777 | 1.75 s | 3.55 s |
| VictoriaMetrics + vmalert every 15 s | 100,000 | 100 | 105 | vm 95.5 + vmalert 8.97 | 221.4 | vm 187.3 + vmalert 34.1 | 50.8 | 90.1 | 140 | 4777/4777 | 43 s | 48.1 s |
| VictoriaMetrics + vmalert every 60 s | 100,000 | 100 | 32.8 | vm 30.7 + vmalert 2.16 | 195.1 | vm 167.8 + vmalert 27.3 | 50.8 | 18.5 | 114 | 3120/4777 | 104 s | 134 s |

*Alerting* = the same stack with checks / vmalert minus without (K=0): the part of the total that alerting adds. Values near zero, negative ones included, are within the noise of two separate runs.

## Caveats

- **Python against Go.** gregoreo is Python; VictoriaMetrics and vmalert are Go. Storage alone (K=0) is mostly that difference: decoding the requests and appending in Python against Go. A faster language would shrink gregoreo's side, not the other.
- **gregoreo keeps every sample in memory** (the registry; no eviction, no compression yet), so its RSS grows with the run; VictoriaMetrics keeps samples on disk, compressed. Longer runs would widen that gap.
- **Disk** is measured after a clean shutdown: gregoreo's WAL is uncompressed, VictoriaMetrics' storage compressed.
- **vmalert defaults.** VictoriaMetrics hides samples newer than `-search.latencyOffset` (30 s) and vmalert queries `-rule.evalDelay` (30 s) in the past, to avoid incomplete data; `latency offset 1 s` sets both to 1 s.
- **One machine, loopback only.** A real deployment puts a network, and often more hops (vmselect, a load balancer), between vmalert and the data.
- **gregoreo's endpoint** answers after the checks have run (one request at a time); VictoriaMetrics answers once the samples are buffered.

## Charts

- `charts/stack-cpu.svg`: With N=100,000 series and K=100 checks, gregoreo uses 336 millicores of CPU; VictoriaMetrics + vmalert every 15 s use 105 millicores
- `charts/stack-memory.svg`: With N=100,000 and K=100, gregoreo holds 557 MiB in memory; VictoriaMetrics + vmalert every 15 s hold 221 MiB
- `charts/stack-latency.svg`: gregoreo alerts 180 ms after the anomalous sample is due; VictoriaMetrics + vmalert every 60 s alert 101 s after it (medians)
