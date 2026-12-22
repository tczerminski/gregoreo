# gregoreo vs VictoriaMetrics + vmalert: the whole stack

Preset `stack full`, gregoreo `f537d2a`, VictoriaMetrics v1.158.0, Python 3.14.4, AMD EPYC 9V74 80-Core Processor, Linux 7.0.0-1024-azure. Mixed workload, one scrape every 10 s sent to both stacks as Prometheus remote write (snappy, at most 2,000 samples per request) to `/api/v1/write`, 30 scrapes with anomalies and a quiet tail; CPU and RSS read after a 30 s warm-up.

| stack | N | K | CPU (millicores) | processes | RSS (MiB) | processes | disk (MiB) | alerting CPU | alerting RSS (MiB) | detected | latency p50 | p99 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| gregoreo | 10,000 | 0 | 40.5 |  | 80.7 |  | 11.3 | - | - | - | - | - |
| VictoriaMetrics alone | 10,000 | 0 | 3.11 |  | 58.5 |  | 6.2 | - | - | - | - | - |
| gregoreo | 10,000 | 10 | 49.7 |  | 84.8 |  | 11.6 | 9.13 | 4.1 | 466/466 | 331 ms | 932 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 10 | 8.1 | vm 7.26 + vmalert 0.84 | 108.9 | vm 84 + vmalert 24.9 | 9.8 | 4.99 | 50.4 | 466/466 | 47.9 s | 53 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 10 | 4.63 | vm 4.21 + vmalert 0.42 | 101.3 | vm 76.9 + vmalert 24.4 | 9.8 | 1.52 | 42.8 | 328/466 | 67.2 s | 107 s |
| gregoreo | 10,000 | 100 | 58.8 |  | 89.1 |  | 12.0 | 18.3 | 8.4 | 466/466 | 386 ms | 935 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 100 | 16.9 | vm 13.5 + vmalert 3.42 | 111.9 | vm 86.7 + vmalert 25.2 | 9.8 | 13.8 | 53.4 | 466/466 | 47.5 s | 52.5 s |
| VictoriaMetrics + vmalert every 15 s, latency offset 1 s | 10,000 | 100 | 19.2 | vm 15.6 + vmalert 3.58 | 119 | vm 93.6 + vmalert 25.4 | 9.8 | 16.1 | 60.5 | 466/466 | 16.4 s | 21.4 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 100 | 6.42 | vm 5.5 + vmalert 0.92 | 99.2 | vm 74.2 + vmalert 25 | 9.8 | 3.31 | 40.7 | 312/466 | 84.6 s | 115 s |
| gregoreo | 100,000 | 0 | 408 |  | 478.1 |  | 116.0 | - | - | - | - | - |
| VictoriaMetrics alone | 100,000 | 0 | 13.6 |  | 86 |  | 42.7 | - | - | - | - | - |
| gregoreo | 100,000 | 100 | 644 |  | 572.2 |  | 130.9 | 237 | 94.1 | 4777/4777 | 3.45 s | 7.43 s |
| VictoriaMetrics + vmalert every 15 s | 100,000 | 100 | 105 | vm 95.9 + vmalert 9.53 | 228 | vm 194.6 + vmalert 33.4 | 50.9 | 91.8 | 142 | 4777/4777 | 49.6 s | 54.7 s |
| VictoriaMetrics + vmalert every 60 s | 100,000 | 100 | 32.7 | vm 30.4 + vmalert 2.32 | 192.6 | vm 165.4 + vmalert 27.2 | 50.9 | 19.1 | 107 | 3120/4777 | 86.3 s | 116 s |

*Alerting* = the same stack with checks / vmalert minus without (K=0): the part of the total that alerting adds. Values near zero, negative ones included, are within the noise of two separate runs.

## Caveats

- **Python against Go.** gregoreo is Python; VictoriaMetrics and vmalert are Go. Storage alone (K=0) is mostly that difference: decoding the requests and appending in Python against Go. A faster language would shrink gregoreo's side, not the other.
- **gregoreo holds the hot tail in memory** (the registry: the newest closed segment and the active one, plus each series' newest sample; ADR 0042), so the samples it holds are bounded by the segment size, not the TTL; VictoriaMetrics keeps samples on disk, compressed.
- **Disk** is measured after a clean shutdown: gregoreo's WAL is uncompressed, VictoriaMetrics' storage compressed.
- **vmalert defaults.** VictoriaMetrics hides samples newer than `-search.latencyOffset` (30 s) and vmalert queries `-rule.evalDelay` (30 s) in the past, to avoid incomplete data; `latency offset 1 s` sets both to 1 s.
- **One machine, loopback only.** A real deployment puts a network, and often more hops (vmselect, a load balancer), between vmalert and the data.
- **gregoreo's endpoint** answers after the checks have run (one request at a time); VictoriaMetrics answers once the samples are buffered.

## Charts

- `charts/stack-cpu.svg`: With N=100,000 series and K=100 checks, gregoreo uses 644 millicores of CPU; VictoriaMetrics + vmalert every 15 s use 105 millicores
- `charts/stack-memory.svg`: With N=100,000 and K=100, gregoreo holds 572 MiB in memory; VictoriaMetrics + vmalert every 15 s hold 228 MiB
- `charts/stack-latency.svg`: gregoreo alerts 386 ms after the anomalous sample is due; VictoriaMetrics + vmalert every 60 s alert 84.6 s after it (medians)
