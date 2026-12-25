# gregoreo vs VictoriaMetrics + vmalert: the whole stack

Preset `stack full`, gregoreo `505f47d`, VictoriaMetrics v1.158.0, Python 3.14.4, AMD EPYC 9V74 80-Core Processor, Linux 7.0.0-1024-azure. Mixed workload, one scrape every 10 s sent to both stacks as Prometheus remote write (snappy, at most 2,000 samples per request) to `/api/v1/write`, 30 scrapes with anomalies and a quiet tail; CPU and RSS read after a 30 s warm-up.

| stack | N | K | CPU (millicores) | processes | RSS (MiB) | processes | disk (MiB) | alerting CPU | alerting RSS (MiB) | detected | latency p50 | p99 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| gregoreo | 10,000 | 0 | 36.2 |  | 79 |  | 11.3 | - | - | - | - | - |
| VictoriaMetrics alone | 10,000 | 0 | 3.05 |  | 58.3 |  | 6.2 | - | - | - | - | - |
| gregoreo | 10,000 | 10 | 47.2 |  | 83.5 |  | 11.6 | 11 | 4.5 | 466/466 | 289 ms | 786 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 10 | 7.84 | vm 7 + vmalert 0.84 | 108.8 | vm 84 + vmalert 24.8 | 9.8 | 4.79 | 50.5 | 466/466 | 43.1 s | 48.1 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 10 | 4.24 | vm 3.87 + vmalert 0.37 | 92.7 | vm 69.2 + vmalert 23.5 | 9.8 | 1.19 | 34.4 | 303/466 | 83.8 s | 124 s |
| gregoreo | 10,000 | 100 | 53.1 |  | 88 |  | 12.0 | 16.9 | 9 | 466/466 | 340 ms | 748 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 100 | 15.6 | vm 12.3 + vmalert 3.32 | 109.3 | vm 83.9 + vmalert 25.4 | 9.8 | 12.6 | 51 | 466/466 | 48.1 s | 53.1 s |
| VictoriaMetrics + vmalert every 15 s, latency offset 1 s | 10,000 | 100 | 16.6 | vm 13.2 + vmalert 3.39 | 122.1 | vm 96.7 + vmalert 25.4 | 9.8 | 13.5 | 63.8 | 466/466 | 23.3 s | 28.4 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 100 | 5.95 | vm 5.11 + vmalert 0.84 | 96.2 | vm 71.5 + vmalert 24.7 | 9.8 | 2.9 | 37.9 | 328/466 | 79.7 s | 120 s |
| gregoreo | 100,000 | 0 | 401 |  | 476.1 |  | 116.0 | - | - | - | - | - |
| VictoriaMetrics alone | 100,000 | 0 | 13.3 |  | 90.4 |  | 42.6 | - | - | - | - | - |
| gregoreo | 100,000 | 100 | 562 |  | 565.7 |  | 130.9 | 161 | 89.6 | 4777/4777 | 3.01 s | 6.94 s |
| VictoriaMetrics + vmalert every 15 s | 100,000 | 100 | 99.5 | vm 90.5 + vmalert 9 | 214.8 | vm 181 + vmalert 33.8 | 50.8 | 86.3 | 124 | 4777/4777 | 48.8 s | 53.9 s |
| VictoriaMetrics + vmalert every 60 s | 100,000 | 100 | 30 | vm 27.9 + vmalert 2.16 | 190.5 | vm 164.3 + vmalert 26.2 | 50.9 | 16.8 | 100 | 3256/4777 | 103 s | 133 s |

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

- `charts/stack-cpu.svg`: With N=100,000 series and K=100 checks, gregoreo uses 562 millicores of CPU; VictoriaMetrics + vmalert every 15 s use 99.5 millicores
- `charts/stack-memory.svg`: With N=100,000 and K=100, gregoreo holds 566 MiB in memory; VictoriaMetrics + vmalert every 15 s hold 215 MiB
- `charts/stack-latency.svg`: gregoreo alerts 340 ms after the anomalous sample is due; VictoriaMetrics + vmalert every 60 s alert 79.7 s after it (medians)
