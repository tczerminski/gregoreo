# gregoreo vs VictoriaMetrics + vmalert: the whole stack

Preset `stack full`, gregoreo `1a743a7`, VictoriaMetrics v1.158.0, Python 3.14.4, AMD EPYC 9V74 80-Core Processor, Linux 7.0.0-1020-azure. Mixed workload, one scrape every 10 s sent to both stacks as Prometheus remote write (snappy, at most 2,000 samples per request) to `/api/v1/write`, 30 scrapes with anomalies and a quiet tail; CPU and RSS read after a 30 s warm-up.

| stack | N | K | CPU (millicores) | processes | RSS (MiB) | processes | disk (MiB) | alerting CPU | alerting RSS (MiB) | detected | latency p50 | p99 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| gregoreo | 10,000 | 0 | 35.6 |  | 77.1 |  | 11.3 | - | - | - | - | - |
| VictoriaMetrics alone | 10,000 | 0 | 3.13 |  | 59.3 |  | 6.2 | - | - | - | - | - |
| gregoreo | 10,000 | 10 | 37.1 |  | 80.9 |  | 11.4 | 1.48 | 3.8 | 466/466 | 302 ms | 602 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 10 | 8.1 | vm 7.21 + vmalert 0.89 | 102.6 | vm 77.6 + vmalert 25 | 9.8 | 4.97 | 43.3 | 466/466 | 50.7 s | 55.7 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 10 | 4.47 | vm 4.08 + vmalert 0.39 | 95.6 | vm 71.4 + vmalert 24.2 | 9.8 | 1.34 | 36.3 | 305/466 | 87.8 s | 128 s |
| gregoreo | 10,000 | 100 | 39.1 |  | 85.4 |  | 11.5 | 3.5 | 8.3 | 466/466 | 292 ms | 968 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 100 | 16 | vm 12.6 + vmalert 3.39 | 113 | vm 87.7 + vmalert 25.3 | 9.8 | 12.9 | 53.7 | 466/466 | 48.9 s | 53.9 s |
| VictoriaMetrics + vmalert every 15 s, latency offset 1 s | 10,000 | 100 | 19.4 | vm 15.8 + vmalert 3.63 | 112.3 | vm 86.8 + vmalert 25.5 | 9.8 | 16.3 | 53 | 466/466 | 16.6 s | 21.6 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 100 | 6.34 | vm 5.37 + vmalert 0.97 | 94.1 | vm 69.3 + vmalert 24.8 | 9.8 | 3.21 | 34.8 | 340/466 | 103 s | 133 s |
| gregoreo | 100,000 | 0 | 368 |  | 470.1 |  | 114.4 | - | - | - | - | - |
| VictoriaMetrics alone | 100,000 | 0 | 14.1 |  | 82 |  | 42.6 | - | - | - | - | - |
| gregoreo | 100,000 | 100 | 438 |  | 563.8 |  | 123.5 | 70.4 | 93.7 | 4777/4777 | 2.82 s | 7.69 s |
| VictoriaMetrics + vmalert every 15 s | 100,000 | 100 | 109 | vm 99.4 + vmalert 9.61 | 224.7 | vm 191.3 + vmalert 33.4 | 50.9 | 94.9 | 143 | 4777/4777 | 44.3 s | 49.4 s |
| VictoriaMetrics + vmalert every 60 s | 100,000 | 100 | 32.3 | vm 30.1 + vmalert 2.21 | 191.1 | vm 164.5 + vmalert 26.6 | 50.9 | 18.2 | 109 | 3144/4777 | 107 s | 137 s |

*Alerting* = the same stack with checks / vmalert minus without (K=0): the part of the total that alerting adds. Values near zero, negative ones included, are within the noise of two separate runs.

## Caveats

- **Python against Go.** gregoreo is Python; VictoriaMetrics and vmalert are Go. Storage alone (K=0) is mostly that difference: decoding the requests and appending in Python against Go. A faster language would shrink gregoreo's side, not the other.
- **gregoreo keeps every sample in memory** (the registry; no eviction, no compression yet), so its RSS grows with the run; VictoriaMetrics keeps samples on disk, compressed. Longer runs would widen that gap.
- **Disk** is measured after a clean shutdown: gregoreo's WAL is uncompressed, VictoriaMetrics' storage compressed.
- **vmalert defaults.** VictoriaMetrics hides samples newer than `-search.latencyOffset` (30 s) and vmalert queries `-rule.evalDelay` (30 s) in the past, to avoid incomplete data; `latency offset 1 s` sets both to 1 s.
- **One machine, loopback only.** A real deployment puts a network, and often more hops (vmselect, a load balancer), between vmalert and the data.
- **gregoreo's endpoint** answers after the checks have run (one request at a time); VictoriaMetrics answers once the samples are buffered.

## Charts

- `charts/stack-cpu.svg`: With N=100,000 series and K=100 checks, gregoreo uses 438 millicores of CPU; VictoriaMetrics + vmalert every 15 s use 109 millicores
- `charts/stack-memory.svg`: With N=100,000 and K=100, gregoreo holds 564 MiB in memory; VictoriaMetrics + vmalert every 15 s hold 225 MiB
- `charts/stack-latency.svg`: gregoreo alerts 292 ms after the anomalous sample is due; VictoriaMetrics + vmalert every 60 s alert 103 s after it (medians)
