# gregoreo vs VictoriaMetrics + vmalert: the whole stack

Preset `stack full`, gregoreo `ea8bdd9`, VictoriaMetrics v1.158.0, Python 3.14.4, AMD EPYC 7763 64-Core Processor, Linux 7.0.0-1020-azure. Mixed workload, one scrape every 10 s sent to both stacks as Prometheus remote write (snappy, at most 2,000 samples per request) to `/api/v1/write`, 30 scrapes with anomalies and a quiet tail; CPU and RSS read after a 30 s warm-up.

| stack | N | K | CPU (millicores) | processes | RSS (MiB) | processes | disk (MiB) | alerting CPU | alerting RSS (MiB) | detected | latency p50 | p99 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| gregoreo | 10,000 | 0 | 41.1 |  | 79.7 |  | 11.3 | - | - | - | - | - |
| VictoriaMetrics alone | 10,000 | 0 | 3.68 |  | 66.7 |  | 6.2 | - | - | - | - | - |
| gregoreo | 10,000 | 10 | 44.5 |  | 84 |  | 11.4 | 3.4 | 4.3 | 466/466 | 277 ms | 475 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 10 | 10.6 | vm 9.45 + vmalert 1.11 | 100.5 | vm 75.8 + vmalert 24.7 | 9.8 | 6.88 | 33.8 | 466/466 | 44.8 s | 49.9 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 10 | 5.84 | vm 5.37 + vmalert 0.47 | 93.4 | vm 69.1 + vmalert 24.3 | 9.8 | 2.16 | 26.7 | 310/466 | 89.1 s | 119 s |
| gregoreo | 10,000 | 100 | 49.6 |  | 88.2 |  | 11.5 | 8.5 | 8.5 | 466/466 | 312 ms | 541 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 100 | 20.3 | vm 15.9 + vmalert 4.39 | 105.3 | vm 80.1 + vmalert 25.2 | 9.8 | 16.7 | 38.6 | 466/466 | 47.6 s | 52.7 s |
| VictoriaMetrics + vmalert every 15 s, latency offset 1 s | 10,000 | 100 | 22.6 | vm 18.1 + vmalert 4.42 | 112.1 | vm 86.7 + vmalert 25.4 | 9.8 | 18.9 | 45.4 | 466/466 | 21.1 s | 26.1 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 100 | 7.47 | vm 6.39 + vmalert 1.08 | 93.5 | vm 68.8 + vmalert 24.7 | 9.8 | 3.79 | 26.8 | 305/466 | 77.8 s | 118 s |
| gregoreo | 100,000 | 0 | 413 |  | 478 |  | 116.0 | - | - | - | - | - |
| VictoriaMetrics alone | 100,000 | 0 | 17.1 |  | 86.2 |  | 42.6 | - | - | - | - | - |
| gregoreo | 100,000 | 100 | 494 |  | 571 |  | 126.0 | 81.5 | 93 | 4777/4777 | 2.47 s | 5.08 s |
| VictoriaMetrics + vmalert every 15 s | 100,000 | 100 | 127 | vm 115 + vmalert 12 | 219.2 | vm 184.4 + vmalert 34.8 | 51.6 | 110 | 133 | 4777/4777 | 52.1 s | 57.2 s |
| VictoriaMetrics + vmalert every 60 s | 100,000 | 100 | 47.3 | vm 44 + vmalert 3.32 | 201.2 | vm 171.8 + vmalert 29.4 | 50.8 | 30.2 | 115 | 3256/4777 | 80.7 s | 111 s |

*Alerting* = the same stack with checks / vmalert minus without (K=0): the part of the total that alerting adds. Values near zero, negative ones included, are within the noise of two separate runs.

## Caveats

- **Python against Go.** gregoreo is Python; VictoriaMetrics and vmalert are Go. Storage alone (K=0) is mostly that difference: decoding the requests and appending in Python against Go. A faster language would shrink gregoreo's side, not the other.
- **gregoreo holds the hot tail in memory** (the registry: the newest closed segment and the active one, plus each series' newest sample; ADR 0042), so the samples it holds are bounded by the segment size, not the TTL; VictoriaMetrics keeps samples on disk, compressed.
- **Disk** is measured after a clean shutdown: gregoreo's WAL is uncompressed, VictoriaMetrics' storage compressed.
- **vmalert defaults.** VictoriaMetrics hides samples newer than `-search.latencyOffset` (30 s) and vmalert queries `-rule.evalDelay` (30 s) in the past, to avoid incomplete data; `latency offset 1 s` sets both to 1 s.
- **One machine, loopback only.** A real deployment puts a network, and often more hops (vmselect, a load balancer), between vmalert and the data.
- **gregoreo's endpoint** answers after the checks have run (one request at a time); VictoriaMetrics answers once the samples are buffered.

## Charts

- `charts/stack-cpu.svg`: With N=100,000 series and K=100 checks, gregoreo uses 494 millicores of CPU; VictoriaMetrics + vmalert every 15 s use 127 millicores
- `charts/stack-memory.svg`: With N=100,000 and K=100, gregoreo holds 571 MiB in memory; VictoriaMetrics + vmalert every 15 s hold 219 MiB
- `charts/stack-latency.svg`: gregoreo alerts 312 ms after the anomalous sample is due; VictoriaMetrics + vmalert every 60 s alert 77.8 s after it (medians)
