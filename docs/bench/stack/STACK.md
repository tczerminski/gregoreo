# gregoreo vs VictoriaMetrics + vmalert: the whole stack

Preset `stack full`, gregoreo `cd4597f`, VictoriaMetrics v1.158.0, Python 3.14.4, AMD EPYC 9V45 96-Core Processor, Linux 7.0.0-1024-azure. Mixed workload, one scrape every 10 s sent to both stacks as Prometheus remote write (snappy, at most 2,000 samples per request) to `/api/v1/write`, 30 scrapes with anomalies and a quiet tail; CPU and RSS read after a 30 s warm-up.

| stack | N | K | CPU (millicores) | processes | RSS (MiB) | processes | disk (MiB) | alerting CPU | alerting RSS (MiB) | detected | latency p50 | p99 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| gregoreo | 10,000 | 0 | 33.7 |  | 78.3 |  | 11.3 | - | - | - | - | - |
| VictoriaMetrics alone | 10,000 | 0 | 2.79 |  | 60.9 |  | 6.2 | - | - | - | - | - |
| gregoreo | 10,000 | 10 | 41.2 |  | 82.8 |  | 11.6 | 7.5 | 4.5 | 466/466 | 250 ms | 481 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 10 | 6.97 | vm 6.18 + vmalert 0.79 | 103.7 | vm 78.8 + vmalert 24.9 | 9.8 | 4.18 | 42.8 | 466/466 | 48.7 s | 53.7 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 10 | 3.48 | vm 3.16 + vmalert 0.32 | 101.2 | vm 77.5 + vmalert 23.7 | 9.8 | 0.69 | 40.3 | 303/466 | 103 s | 143 s |
| gregoreo | 10,000 | 100 | 51.8 |  | 87.5 |  | 12.0 | 18.1 | 9.2 | 466/466 | 308 ms | 571 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 100 | 13.4 | vm 10.5 + vmalert 2.95 | 114.1 | vm 89 + vmalert 25.1 | 9.8 | 10.6 | 53.2 | 466/466 | 52 s | 57 s |
| VictoriaMetrics + vmalert every 15 s, latency offset 1 s | 10,000 | 100 | 15.3 | vm 12.4 + vmalert 2.92 | 116.5 | vm 90.9 + vmalert 25.6 | 9.8 | 12.5 | 55.6 | 466/466 | 14.8 s | 19.8 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 100 | 7.31 | vm 6.26 + vmalert 1.05 | 100.6 | vm 75.9 + vmalert 24.7 | 9.8 | 4.52 | 39.7 | 328/466 | 50 s | 90 s |
| gregoreo | 100,000 | 0 | 355 |  | 475.6 |  | 116.0 | - | - | - | - | - |
| VictoriaMetrics alone | 100,000 | 0 | 11 |  | 85.6 |  | 42.6 | - | - | - | - | - |
| gregoreo | 100,000 | 100 | 537 |  | 562.2 |  | 130.9 | 182 | 86.6 | 4777/4777 | 2.63 s | 5.32 s |
| VictoriaMetrics + vmalert every 15 s | 100,000 | 100 | 85.5 | vm 77.7 + vmalert 7.84 | 218.1 | vm 184.2 + vmalert 33.9 | 50.8 | 74.6 | 132 | 4777/4777 | 50 s | 55 s |
| VictoriaMetrics + vmalert every 60 s | 100,000 | 100 | 31.1 | vm 28.9 + vmalert 2.16 | 193.7 | vm 164.7 + vmalert 29 | 50.9 | 20.1 | 108 | 3256/4777 | 81.1 s | 111 s |

*Alerting* = the same stack with checks / vmalert minus without (K=0): the part of the total that alerting adds. Values near zero, negative ones included, are within the noise of two separate runs.

## Caveats

- **Python against Go.** gregoreo is Python; VictoriaMetrics and vmalert are Go. Storage alone (K=0) is mostly that difference: decoding the requests and appending in Python against Go. A faster language would shrink gregoreo's side, not the other.
- **gregoreo holds the hot tail in memory** (the registry: the newest closed segment and the active one, plus each series' newest sample; ADR 0042), so the samples it holds are bounded by the segment size, not the TTL; VictoriaMetrics keeps samples on disk, compressed.
- **Disk** is measured after a clean shutdown: gregoreo's WAL is uncompressed, VictoriaMetrics' storage compressed.
- **vmalert defaults.** VictoriaMetrics hides samples newer than `-search.latencyOffset` (30 s) and vmalert queries `-rule.evalDelay` (30 s) in the past, to avoid incomplete data; `latency offset 1 s` sets both to 1 s.
- **One machine, loopback only.** A real deployment puts a network, and often more hops (vmselect, a load balancer), between vmalert and the data.
- **gregoreo's endpoint** answers after the checks have run (one request at a time); VictoriaMetrics answers once the samples are buffered.

## Charts

- `charts/stack-cpu.svg`: With N=100,000 series and K=100 checks, gregoreo uses 537 millicores of CPU; VictoriaMetrics + vmalert every 15 s use 85.5 millicores
- `charts/stack-memory.svg`: With N=100,000 and K=100, gregoreo holds 562 MiB in memory; VictoriaMetrics + vmalert every 15 s hold 218 MiB
- `charts/stack-latency.svg`: gregoreo alerts 308 ms after the anomalous sample is due; VictoriaMetrics + vmalert every 15 s alert 52 s after it (medians)
