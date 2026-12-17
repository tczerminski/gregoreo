# gregoreo vs VictoriaMetrics + vmalert: the whole stack

Preset `stack full`, gregoreo `eda6cfe`, VictoriaMetrics v1.158.0, Python 3.14.4, Intel(R) Xeon(R) 6975P-C, Linux 7.0.0-1018-aws. Mixed workload, one scrape every 10 s sent to both stacks as Prometheus remote write (snappy, at most 2,000 samples per request) to `/api/v1/write`, 30 scrapes with anomalies and a quiet tail; CPU and RSS read after a 30 s warm-up.

| stack | N | K | CPU (millicores) | processes | RSS (MiB) | processes | disk (MiB) | alerting CPU | alerting RSS (MiB) | detected | latency p50 | p99 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| gregoreo | 10,000 | 0 | 26.8 |  | 81.2 |  | 11.3 | - | - | - | - | - |
| VictoriaMetrics alone | 10,000 | 0 | 3.08 |  | 58.4 |  | 6.2 | - | - | - | - | - |
| gregoreo | 10,000 | 10 | 28.7 |  | 85.5 |  | 11.4 | 1.9 | 4.3 | 466/466 | 175 ms | 304 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 10 | 8.78 | vm 7.89 + vmalert 0.89 | 100.2 | vm 75.4 + vmalert 24.8 | 9.8 | 5.7 | 41.8 | 466/466 | 36.7 s | 41.7 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 10 | 4.74 | vm 4.32 + vmalert 0.42 | 93.9 | vm 69.6 + vmalert 24.3 | 9.8 | 1.66 | 35.5 | 312/466 | 94.7 s | 125 s |
| gregoreo | 10,000 | 100 | 31.8 |  | 89.7 |  | 11.5 | 5 | 8.5 | 466/466 | 187 ms | 339 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 100 | 16.3 | vm 13.1 + vmalert 3.21 | 108 | vm 82.8 + vmalert 25.2 | 9.8 | 13.2 | 49.6 | 466/466 | 42.4 s | 47.4 s |
| VictoriaMetrics + vmalert every 15 s, latency offset 1 s | 10,000 | 100 | 18.8 | vm 15.3 + vmalert 3.45 | 114.9 | vm 89.3 + vmalert 25.6 | 9.8 | 15.7 | 56.5 | 466/466 | 15.9 s | 20.9 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 100 | 6.34 | vm 5.47 + vmalert 0.87 | 96.7 | vm 71.9 + vmalert 24.8 | 9.8 | 3.26 | 38.3 | 303/466 | 96.8 s | 137 s |
| gregoreo | 100,000 | 0 | 280 |  | 479 |  | 116.0 | - | - | - | - | - |
| VictoriaMetrics alone | 100,000 | 0 | 14.7 |  | 83.5 |  | 42.7 | - | - | - | - | - |
| gregoreo | 100,000 | 100 | 337 |  | 569.5 |  | 126.0 | 56.7 | 90.5 | 4777/4777 | 1.71 s | 3.46 s |
| VictoriaMetrics + vmalert every 15 s | 100,000 | 100 | 114 | vm 104 + vmalert 9.58 | 225.9 | vm 191.5 + vmalert 34.4 | 50.9 | 99.1 | 142 | 4777/4777 | 42 s | 47.1 s |
| VictoriaMetrics + vmalert every 60 s | 100,000 | 100 | 35.3 | vm 33.1 + vmalert 2.29 | 194.9 | vm 166 + vmalert 28.9 | 50.9 | 20.6 | 111 | 3277/4777 | 66.2 s | 106 s |

*Alerting* = the same stack with checks / vmalert minus without (K=0): the part of the total that alerting adds. Values near zero, negative ones included, are within the noise of two separate runs.

## Caveats

- **Python against Go.** gregoreo is Python; VictoriaMetrics and vmalert are Go. Storage alone (K=0) is mostly that difference: decoding the requests and appending in Python against Go. A faster language would shrink gregoreo's side, not the other.
- **gregoreo holds the hot tail in memory** (the registry: the newest closed segment and the active one, plus each series' newest sample; ADR 0042), so the samples it holds are bounded by the segment size, not the TTL; VictoriaMetrics keeps samples on disk, compressed.
- **Disk** is measured after a clean shutdown: gregoreo's WAL is uncompressed, VictoriaMetrics' storage compressed.
- **vmalert defaults.** VictoriaMetrics hides samples newer than `-search.latencyOffset` (30 s) and vmalert queries `-rule.evalDelay` (30 s) in the past, to avoid incomplete data; `latency offset 1 s` sets both to 1 s.
- **One machine, loopback only.** A real deployment puts a network, and often more hops (vmselect, a load balancer), between vmalert and the data.
- **gregoreo's endpoint** answers after the checks have run (one request at a time); VictoriaMetrics answers once the samples are buffered.

## Charts

- `charts/stack-cpu.svg`: With N=100,000 series and K=100 checks, gregoreo uses 337 millicores of CPU; VictoriaMetrics + vmalert every 15 s use 114 millicores
- `charts/stack-memory.svg`: With N=100,000 and K=100, gregoreo holds 570 MiB in memory; VictoriaMetrics + vmalert every 15 s hold 226 MiB
- `charts/stack-latency.svg`: gregoreo alerts 187 ms after the anomalous sample is due; VictoriaMetrics + vmalert every 60 s alert 96.8 s after it (medians)
