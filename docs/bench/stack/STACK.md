# gregoreo vs VictoriaMetrics + vmalert: the whole stack

Preset `stack full`, gregoreo `a0a110d`, VictoriaMetrics v1.158.0, Python 3.14.4, AMD EPYC 9V74 80-Core Processor, Linux 7.0.0-1024-azure. Mixed workload, one scrape every 10 s sent to both stacks as Prometheus remote write (snappy, at most 2,000 samples per request) to `/api/v1/write`, 30 scrapes with anomalies and a quiet tail; CPU and RSS read after a 30 s warm-up.

| stack | N | K | CPU (millicores) | processes | RSS (MiB) | processes | disk (MiB) | alerting CPU | alerting RSS (MiB) | detected | latency p50 | p99 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| gregoreo | 10,000 | 0 | 42.5 |  | 78.7 |  | 11.3 | - | - | - | - | - |
| VictoriaMetrics alone | 10,000 | 0 | 3.08 |  | 59.7 |  | 6.2 | - | - | - | - | - |
| gregoreo | 10,000 | 10 | 50 |  | 83.2 |  | 11.6 | 7.55 | 4.5 | 466/466 | 293 ms | 686 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 10 | 7.76 | vm 6.89 + vmalert 0.87 | 103.9 | vm 79.1 + vmalert 24.8 | 9.8 | 4.68 | 44.2 | 466/466 | 52.5 s | 57.5 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 10 | 4.95 | vm 4.5 + vmalert 0.45 | 95.6 | vm 70.9 + vmalert 24.7 | 9.8 | 1.87 | 35.9 | 328/466 | 50.1 s | 90.1 s |
| gregoreo | 10,000 | 100 | 59.5 |  | 87.8 |  | 12.0 | 17.1 | 9.1 | 466/466 | 359 ms | 686 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 100 | 16.5 | vm 13 + vmalert 3.45 | 110.2 | vm 84.8 + vmalert 25.4 | 9.8 | 13.4 | 50.5 | 466/466 | 49.9 s | 54.9 s |
| VictoriaMetrics + vmalert every 15 s, latency offset 1 s | 10,000 | 100 | 18.7 | vm 15.1 + vmalert 3.63 | 110.7 | vm 85.2 + vmalert 25.5 | 9.8 | 15.6 | 51 | 466/466 | 21 s | 26 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 100 | 6.53 | vm 5.61 + vmalert 0.92 | 100.7 | vm 75.9 + vmalert 24.8 | 9.7 | 3.45 | 41 | 312/466 | 91.7 s | 122 s |
| gregoreo | 100,000 | 0 | 439 |  | 476.5 |  | 116.0 | - | - | - | - | - |
| VictoriaMetrics alone | 100,000 | 0 | 13.8 |  | 84 |  | 42.7 | - | - | - | - | - |
| gregoreo | 100,000 | 100 | 664 |  | 566.3 |  | 130.9 | 225 | 89.8 | 4777/4777 | 3.5 s | 7.51 s |
| VictoriaMetrics + vmalert every 15 s | 100,000 | 100 | 106 | vm 95.9 + vmalert 9.68 | 216 | vm 181.9 + vmalert 34.1 | 50.9 | 91.8 | 132 | 4777/4777 | 53.9 s | 59 s |
| VictoriaMetrics + vmalert every 60 s | 100,000 | 100 | 31.7 | vm 29.4 + vmalert 2.21 | 180.9 | vm 153.9 + vmalert 27 | 50.9 | 17.9 | 96.9 | 3120/4777 | 114 s | 145 s |

*Alerting* = the same stack with checks / vmalert minus without (K=0): the part of the total that alerting adds. Values near zero, negative ones included, are within the noise of two separate runs.

## Caveats

- **Python against Go.** gregoreo is Python; VictoriaMetrics and vmalert are Go. Storage alone (K=0) is mostly that difference: decoding the requests and appending in Python against Go. A faster language would shrink gregoreo's side, not the other.
- **gregoreo holds the hot tail in memory** (the registry: the newest closed segment and the active one, plus each series' newest sample; ADR 0042), so the samples it holds are bounded by the segment size, not the TTL; VictoriaMetrics keeps samples on disk, compressed.
- **Disk** is measured after a clean shutdown: gregoreo's WAL is uncompressed, VictoriaMetrics' storage compressed.
- **vmalert defaults.** VictoriaMetrics hides samples newer than `-search.latencyOffset` (30 s) and vmalert queries `-rule.evalDelay` (30 s) in the past, to avoid incomplete data; `latency offset 1 s` sets both to 1 s.
- **One machine, loopback only.** A real deployment puts a network, and often more hops (vmselect, a load balancer), between vmalert and the data.
- **gregoreo's endpoint** answers after the checks have run (one request at a time); VictoriaMetrics answers once the samples are buffered.

## Charts

- `charts/stack-cpu.svg`: With N=100,000 series and K=100 checks, gregoreo uses 664 millicores of CPU; VictoriaMetrics + vmalert every 15 s use 106 millicores
- `charts/stack-memory.svg`: With N=100,000 and K=100, gregoreo holds 566 MiB in memory; VictoriaMetrics + vmalert every 15 s hold 216 MiB
- `charts/stack-latency.svg`: gregoreo alerts 359 ms after the anomalous sample is due; VictoriaMetrics + vmalert every 60 s alert 91.7 s after it (medians)
