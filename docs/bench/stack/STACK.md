# gregoreo vs VictoriaMetrics + vmalert: the whole stack

Preset `stack full`, gregoreo `ef22173`, VictoriaMetrics v1.158.0, Python 3.14.4, AMD EPYC 9V74 80-Core Processor, Linux 7.0.0-1024-azure. Mixed workload, one scrape every 10 s sent to both stacks as Prometheus remote write (snappy, at most 2,000 samples per request) to `/api/v1/write`, 30 scrapes with anomalies and a quiet tail; CPU and RSS read after a 30 s warm-up.

| stack | N | K | CPU (millicores) | processes | RSS (MiB) | processes | disk (MiB) | alerting CPU | alerting RSS (MiB) | detected | latency p50 | p99 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| gregoreo | 10,000 | 0 | 35.4 |  | 80.8 |  | 11.3 | - | - | - | - | - |
| VictoriaMetrics alone | 10,000 | 0 | 2.95 |  | 59.4 |  | 6.1 | - | - | - | - | - |
| gregoreo | 10,000 | 10 | 35.6 |  | 85 |  | 11.4 | 0.24 | 4.2 | 466/466 | 211 ms | 440 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 10 | 8.08 | vm 7.21 + vmalert 0.87 | 101.1 | vm 76.3 + vmalert 24.8 | 9.8 | 5.13 | 41.7 | 466/466 | 51.5 s | 56.5 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 10 | 4.44 | vm 4.05 + vmalert 0.39 | 96.4 | vm 72.1 + vmalert 24.3 | 9.8 | 1.49 | 37 | 305/466 | 102 s | 142 s |
| gregoreo | 10,000 | 100 | 37.3 |  | 89.2 |  | 11.5 | 1.87 | 8.4 | 466/466 | 231 ms | 676 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 100 | 15.7 | vm 12.4 + vmalert 3.29 | 116.7 | vm 91.3 + vmalert 25.4 | 9.8 | 12.7 | 57.3 | 466/466 | 48.1 s | 53.1 s |
| VictoriaMetrics + vmalert every 15 s, latency offset 1 s | 10,000 | 100 | 18.3 | vm 14.9 + vmalert 3.47 | 115.3 | vm 89.8 + vmalert 25.5 | 9.8 | 15.4 | 55.9 | 466/466 | 11.9 s | 16.9 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 100 | 6.16 | vm 5.24 + vmalert 0.92 | 104.1 | vm 79.3 + vmalert 24.8 | 9.8 | 3.21 | 44.7 | 340/466 | 104 s | 134 s |
| gregoreo | 100,000 | 0 | 344 |  | 479.3 |  | 116.0 | - | - | - | - | - |
| VictoriaMetrics alone | 100,000 | 0 | 13.1 |  | 85 |  | 42.7 | - | - | - | - | - |
| gregoreo | 100,000 | 100 | 396 |  | 571.9 |  | 126.0 | 52.5 | 92.6 | 4777/4777 | 2.24 s | 5.83 s |
| VictoriaMetrics + vmalert every 15 s | 100,000 | 100 | 106 | vm 96.5 + vmalert 9.26 | 223.5 | vm 189.8 + vmalert 33.7 | 50.9 | 92.7 | 138 | 4777/4777 | 46 s | 51.1 s |
| VictoriaMetrics + vmalert every 60 s | 100,000 | 100 | 36.2 | vm 33.9 + vmalert 2.32 | 209.8 | vm 179.6 + vmalert 30.2 | 50.9 | 23.1 | 125 | 3144/4777 | 67.9 s | 97.9 s |

*Alerting* = the same stack with checks / vmalert minus without (K=0): the part of the total that alerting adds. Values near zero, negative ones included, are within the noise of two separate runs.

## Caveats

- **Python against Go.** gregoreo is Python; VictoriaMetrics and vmalert are Go. Storage alone (K=0) is mostly that difference: decoding the requests and appending in Python against Go. A faster language would shrink gregoreo's side, not the other.
- **gregoreo holds the hot tail in memory** (the registry: the newest closed segment and the active one, plus each series' newest sample; ADR 0042), so the samples it holds are bounded by the segment size, not the TTL; VictoriaMetrics keeps samples on disk, compressed.
- **Disk** is measured after a clean shutdown: gregoreo's WAL is uncompressed, VictoriaMetrics' storage compressed.
- **vmalert defaults.** VictoriaMetrics hides samples newer than `-search.latencyOffset` (30 s) and vmalert queries `-rule.evalDelay` (30 s) in the past, to avoid incomplete data; `latency offset 1 s` sets both to 1 s.
- **One machine, loopback only.** A real deployment puts a network, and often more hops (vmselect, a load balancer), between vmalert and the data.
- **gregoreo's endpoint** answers after the checks have run (one request at a time); VictoriaMetrics answers once the samples are buffered.

## Charts

- `charts/stack-cpu.svg`: With N=100,000 series and K=100 checks, gregoreo uses 396 millicores of CPU; VictoriaMetrics + vmalert every 15 s use 106 millicores
- `charts/stack-memory.svg`: With N=100,000 and K=100, gregoreo holds 572 MiB in memory; VictoriaMetrics + vmalert every 15 s hold 224 MiB
- `charts/stack-latency.svg`: gregoreo alerts 231 ms after the anomalous sample is due; VictoriaMetrics + vmalert every 60 s alert 104 s after it (medians)
