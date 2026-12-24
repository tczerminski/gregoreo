# gregoreo vs VictoriaMetrics + vmalert: the whole stack

Preset `stack full`, gregoreo `9d3b8aa`, VictoriaMetrics v1.158.0, Python 3.14.4, AMD EPYC 7763 64-Core Processor, Linux 7.0.0-1024-azure. Mixed workload, one scrape every 10 s sent to both stacks as Prometheus remote write (snappy, at most 2,000 samples per request) to `/api/v1/write`, 30 scrapes with anomalies and a quiet tail; CPU and RSS read after a 30 s warm-up.

| stack | N | K | CPU (millicores) | processes | RSS (MiB) | processes | disk (MiB) | alerting CPU | alerting RSS (MiB) | detected | latency p50 | p99 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| gregoreo | 10,000 | 0 | 48.1 |  | 78.8 |  | 11.3 | - | - | - | - | - |
| VictoriaMetrics alone | 10,000 | 0 | 3.89 |  | 58 |  | 6.2 | - | - | - | - | - |
| gregoreo | 10,000 | 10 | 61.4 |  | 83.2 |  | 11.6 | 13.2 | 4.4 | 466/466 | 371 ms | 640 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 10 | 10.8 | vm 9.76 + vmalert 1.05 | 102.3 | vm 77.4 + vmalert 24.9 | 9.8 | 6.92 | 44.3 | 466/466 | 38.9 s | 43.9 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 10 | 6.13 | vm 5.66 + vmalert 0.47 | 93.4 | vm 69.7 + vmalert 23.7 | 9.8 | 2.24 | 35.4 | 303/466 | 79.1 s | 119 s |
| gregoreo | 10,000 | 100 | 72.2 |  | 87.8 |  | 12.0 | 24.1 | 9 | 466/466 | 435 ms | 760 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 100 | 20.8 | vm 16.5 + vmalert 4.29 | 112.8 | vm 87.3 + vmalert 25.5 | 9.8 | 16.9 | 54.8 | 466/466 | 40.9 s | 45.9 s |
| VictoriaMetrics + vmalert every 15 s, latency offset 1 s | 10,000 | 100 | 24.1 | vm 19.5 + vmalert 4.66 | 114.5 | vm 89.1 + vmalert 25.4 | 9.8 | 20.2 | 56.5 | 466/466 | 20.3 s | 25.4 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 100 | 7.95 | vm 6.87 + vmalert 1.08 | 99.5 | vm 74.9 + vmalert 24.6 | 9.8 | 4.06 | 41.5 | 328/466 | 85.7 s | 126 s |
| gregoreo | 100,000 | 0 | 497 |  | 475.8 |  | 116.0 | - | - | - | - | - |
| VictoriaMetrics alone | 100,000 | 0 | 17.9 |  | 83.2 |  | 42.6 | - | - | - | - | - |
| gregoreo | 100,000 | 100 | 811 |  | 572.8 |  | 130.9 | 314 | 97 | 4777/4777 | 6.28 s | 18.4 s |
| VictoriaMetrics + vmalert every 15 s | 100,000 | 100 | 142 | vm 129 + vmalert 12.5 | 220.3 | vm 185.7 + vmalert 34.6 | 50.8 | 124 | 137 | 4777/4777 | 41.8 s | 47 s |
| VictoriaMetrics + vmalert every 60 s | 100,000 | 100 | 52.4 | vm 49.3 + vmalert 3.11 | 213.5 | vm 183 + vmalert 30.5 | 50.9 | 34.5 | 130 | 3144/4777 | 51.9 s | 81.9 s |

*Alerting* = the same stack with checks / vmalert minus without (K=0): the part of the total that alerting adds. Values near zero, negative ones included, are within the noise of two separate runs.

## Caveats

- **Python against Go.** gregoreo is Python; VictoriaMetrics and vmalert are Go. Storage alone (K=0) is mostly that difference: decoding the requests and appending in Python against Go. A faster language would shrink gregoreo's side, not the other.
- **gregoreo holds the hot tail in memory** (the registry: the newest closed segment and the active one, plus each series' newest sample; ADR 0042), so the samples it holds are bounded by the segment size, not the TTL; VictoriaMetrics keeps samples on disk, compressed.
- **Disk** is measured after a clean shutdown: gregoreo's WAL is uncompressed, VictoriaMetrics' storage compressed.
- **vmalert defaults.** VictoriaMetrics hides samples newer than `-search.latencyOffset` (30 s) and vmalert queries `-rule.evalDelay` (30 s) in the past, to avoid incomplete data; `latency offset 1 s` sets both to 1 s.
- **One machine, loopback only.** A real deployment puts a network, and often more hops (vmselect, a load balancer), between vmalert and the data.
- **gregoreo's endpoint** answers after the checks have run (one request at a time); VictoriaMetrics answers once the samples are buffered.
- **gregoreo was one process at `9d3b8aa`.** Since then its HTTP can have a process of its own, `gateway`, and `bench stack` runs that one beside `ingest` and counts both, as it counts VictoriaMetrics and vmalert. Until a run on master replaces this report, its figures say nothing about the two.

## Charts

- `charts/stack-cpu.svg`: With N=100,000 series and K=100 checks, gregoreo uses 811 millicores of CPU; VictoriaMetrics + vmalert every 15 s use 142 millicores
- `charts/stack-memory.svg`: With N=100,000 and K=100, gregoreo holds 573 MiB in memory; VictoriaMetrics + vmalert every 15 s hold 220 MiB
- `charts/stack-latency.svg`: gregoreo alerts 435 ms after the anomalous sample is due; VictoriaMetrics + vmalert every 60 s alert 85.7 s after it (medians)
