# gregoreo vs VictoriaMetrics + vmalert: the whole stack

Preset `stack full`, gregoreo `84463d6`, VictoriaMetrics v1.158.0, Python 3.14.4, AMD EPYC 7763 64-Core Processor, Linux 7.0.0-1020-azure. Mixed workload, one scrape every 10 s sent to both stacks as Prometheus remote write (snappy, at most 2,000 samples per request) to `/api/v1/write`, 30 scrapes with anomalies and a quiet tail; CPU and RSS read after a 30 s warm-up.

| stack | N | K | CPU (millicores) | processes | RSS (MiB) | processes | disk (MiB) | alerting CPU | alerting RSS (MiB) | detected | latency p50 | p99 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| gregoreo | 10,000 | 0 | 40.9 |  | 79.7 |  | 11.3 | - | - | - | - | - |
| VictoriaMetrics alone | 10,000 | 0 | 3.58 |  | 61.1 |  | 6.1 | - | - | - | - | - |
| gregoreo | 10,000 | 10 | 44 |  | 84 |  | 11.4 | 3.03 | 4.3 | 466/466 | 265 ms | 460 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 10 | 10 | vm 8.95 + vmalert 1.05 | 108.7 | vm 84 + vmalert 24.7 | 9.8 | 6.42 | 47.6 | 466/466 | 52.7 s | 57.7 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 10 | 5.9 | vm 5.45 + vmalert 0.45 | 93 | vm 68.5 + vmalert 24.5 | 9.8 | 2.32 | 31.9 | 312/466 | 60.5 s | 90.6 s |
| gregoreo | 10,000 | 100 | 49.5 |  | 88.5 |  | 11.5 | 8.63 | 8.8 | 466/466 | 308 ms | 537 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 100 | 20.4 | vm 16 + vmalert 4.42 | 110.4 | vm 85 + vmalert 25.4 | 9.8 | 16.8 | 49.3 | 466/466 | 44.8 s | 49.8 s |
| VictoriaMetrics + vmalert every 15 s, latency offset 1 s | 10,000 | 100 | 22.7 | vm 18.1 + vmalert 4.61 | 116.1 | vm 90.7 + vmalert 25.4 | 9.8 | 19.1 | 55 | 466/466 | 18.4 s | 23.5 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 100 | 8.52 | vm 7.26 + vmalert 1.26 | 109.7 | vm 85 + vmalert 24.7 | 9.8 | 4.94 | 48.6 | 303/466 | 63.6 s | 104 s |
| gregoreo | 100,000 | 0 | 440 |  | 479 |  | 116.0 | - | - | - | - | - |
| VictoriaMetrics alone | 100,000 | 0 | 18.1 |  | 85.5 |  | 42.6 | - | - | - | - | - |
| gregoreo | 100,000 | 100 | 519 |  | 576.4 |  | 125.1 | 78.5 | 97.4 | 4777/4777 | 2.64 s | 5.47 s |
| VictoriaMetrics + vmalert every 15 s | 100,000 | 100 | 129 | vm 117 + vmalert 12.1 | 218.2 | vm 183.3 + vmalert 34.9 | 50.9 | 111 | 133 | 4777/4777 | 48.7 s | 53.8 s |
| VictoriaMetrics + vmalert every 60 s | 100,000 | 100 | 49.2 | vm 45.9 + vmalert 3.37 | 199.3 | vm 170.6 + vmalert 28.7 | 51.7 | 31.2 | 114 | 3277/4777 | 59.8 s | 99.8 s |

*Alerting* = the same stack with checks / vmalert minus without (K=0): the part of the total that alerting adds. Values near zero, negative ones included, are within the noise of two separate runs.

## Caveats

- **Python against Go.** gregoreo is Python; VictoriaMetrics and vmalert are Go. Storage alone (K=0) is mostly that difference: decoding the requests and appending in Python against Go. A faster language would shrink gregoreo's side, not the other.
- **gregoreo holds the hot tail in memory** (the registry: the newest closed segment and the active one, plus each series' newest sample; ADR 0042), so the samples it holds are bounded by the segment size, not the TTL; VictoriaMetrics keeps samples on disk, compressed.
- **Disk** is measured after a clean shutdown: gregoreo's WAL is uncompressed, VictoriaMetrics' storage compressed.
- **vmalert defaults.** VictoriaMetrics hides samples newer than `-search.latencyOffset` (30 s) and vmalert queries `-rule.evalDelay` (30 s) in the past, to avoid incomplete data; `latency offset 1 s` sets both to 1 s.
- **One machine, loopback only.** A real deployment puts a network, and often more hops (vmselect, a load balancer), between vmalert and the data.
- **gregoreo's endpoint** answers after the checks have run (one request at a time); VictoriaMetrics answers once the samples are buffered.

## Charts

- `charts/stack-cpu.svg`: With N=100,000 series and K=100 checks, gregoreo uses 519 millicores of CPU; VictoriaMetrics + vmalert every 15 s use 129 millicores
- `charts/stack-memory.svg`: With N=100,000 and K=100, gregoreo holds 576 MiB in memory; VictoriaMetrics + vmalert every 15 s hold 218 MiB
- `charts/stack-latency.svg`: gregoreo alerts 308 ms after the anomalous sample is due; VictoriaMetrics + vmalert every 60 s alert 63.6 s after it (medians)
