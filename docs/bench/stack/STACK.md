# gregoreo vs VictoriaMetrics + vmalert: the whole stack

Preset `stack full`, gregoreo `93a63c2`, VictoriaMetrics v1.158.0, Python 3.14.4, AMD EPYC 9V74 80-Core Processor, Linux 7.0.0-1020-azure. Mixed workload, one scrape every 10 s sent to both stacks as Prometheus remote write (snappy, at most 2,000 samples per request) to `/api/v1/write`, 30 scrapes with anomalies and a quiet tail; CPU and RSS read after a 30 s warm-up.

| stack | N | K | CPU (millicores) | processes | RSS (MiB) | processes | disk (MiB) | alerting CPU | alerting RSS (MiB) | detected | latency p50 | p99 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| gregoreo | 10,000 | 0 | 32.8 |  | 75.4 |  | 10.5 | - | - | - | - | - |
| VictoriaMetrics alone | 10,000 | 0 | 3.05 |  | 57.6 |  | 6.2 | - | - | - | - | - |
| gregoreo | 10,000 | 10 | 33.9 |  | 79.9 |  | 10.5 | 1.03 | 4.5 | 466/466 | 232 ms | 436 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 10 | 8.57 | vm 7.68 + vmalert 0.89 | 100.6 | vm 75.7 + vmalert 24.9 | 9.8 | 5.52 | 43 | 466/466 | 39.7 s | 44.7 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 10 | 4.87 | vm 4.45 + vmalert 0.42 | 96.2 | vm 71.8 + vmalert 24.4 | 9.8 | 1.82 | 38.6 | 328/466 | 42.9 s | 82.9 s |
| gregoreo | 10,000 | 100 | 39.4 |  | 84.1 |  | 10.5 | 6.55 | 8.7 | 466/466 | 247 ms | 802 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 100 | 17.6 | vm 14 + vmalert 3.55 | 111.5 | vm 86.1 + vmalert 25.4 | 9.8 | 14.5 | 53.9 | 466/466 | 39.2 s | 44.2 s |
| VictoriaMetrics + vmalert every 15 s, latency offset 1 s | 10,000 | 100 | 18.3 | vm 14.8 + vmalert 3.58 | 111.8 | vm 86.2 + vmalert 25.6 | 9.8 | 15.3 | 54.2 | 466/466 | 22.3 s | 27.3 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 100 | 6.66 | vm 5.66 + vmalert 1 | 97.1 | vm 72.6 + vmalert 24.5 | 9.8 | 3.61 | 39.5 | 312/466 | 95.7 s | 126 s |
| gregoreo | 100,000 | 0 | 344 |  | 462.6 |  | 105.0 | - | - | - | - | - |
| VictoriaMetrics alone | 100,000 | 0 | 13.5 |  | 86.5 |  | 42.6 | - | - | - | - | - |
| gregoreo | 100,000 | 100 | 409 |  | 556 |  | 105.0 | 65.6 | 93.4 | 4777/4777 | 2.12 s | 4.89 s |
| VictoriaMetrics + vmalert every 15 s | 100,000 | 100 | 110 | vm 99.7 + vmalert 9.95 | 227.5 | vm 192.6 + vmalert 34.9 | 50.8 | 96.2 | 141 | 4777/4777 | 45.2 s | 50.3 s |
| VictoriaMetrics + vmalert every 60 s | 100,000 | 100 | 32.8 | vm 30.5 + vmalert 2.26 | 189.9 | vm 162.7 + vmalert 27.2 | 50.9 | 19.3 | 103 | 3120/4777 | 88 s | 118 s |

*Alerting* = the same stack with checks / vmalert minus without (K=0): the part of the total that alerting adds. Values near zero, negative ones included, are within the noise of two separate runs.

## Caveats

- **Python against Go.** gregoreo is Python; VictoriaMetrics and vmalert are Go. Storage alone (K=0) is mostly that difference: decoding the requests and appending in Python against Go. A faster language would shrink gregoreo's side, not the other.
- **gregoreo keeps every sample in memory** (the registry; no eviction, no compression yet), so its RSS grows with the run; VictoriaMetrics keeps samples on disk, compressed. Longer runs would widen that gap.
- **Disk** is measured after a clean shutdown: gregoreo's WAL is uncompressed, VictoriaMetrics' storage compressed.
- **vmalert defaults.** VictoriaMetrics hides samples newer than `-search.latencyOffset` (30 s) and vmalert queries `-rule.evalDelay` (30 s) in the past, to avoid incomplete data; `latency offset 1 s` sets both to 1 s.
- **One machine, loopback only.** A real deployment puts a network, and often more hops (vmselect, a load balancer), between vmalert and the data.
- **gregoreo's endpoint** answers after the checks have run (one request at a time); VictoriaMetrics answers once the samples are buffered.

## Charts

- `charts/stack-cpu.svg`: With N=100,000 series and K=100 checks, gregoreo uses 409 millicores of CPU; VictoriaMetrics + vmalert every 15 s use 110 millicores
- `charts/stack-memory.svg`: With N=100,000 and K=100, gregoreo holds 556 MiB in memory; VictoriaMetrics + vmalert every 15 s hold 228 MiB
- `charts/stack-latency.svg`: gregoreo alerts 247 ms after the anomalous sample is due; VictoriaMetrics + vmalert every 60 s alert 95.7 s after it (medians)
