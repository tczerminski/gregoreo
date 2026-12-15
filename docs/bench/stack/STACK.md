# gregoreo vs VictoriaMetrics + vmalert: the whole stack

Preset `stack full`, gregoreo `fa16452`, VictoriaMetrics v1.158.0, Python 3.14.4, Intel(R) Xeon(R) 6975P-C, Linux 7.0.0-1018-aws. Mixed workload, one scrape every 10 s sent to both stacks as Prometheus remote write (snappy, at most 2,000 samples per request) to `/api/v1/write`, 30 scrapes with anomalies and a quiet tail; CPU and RSS read after a 30 s warm-up.

| stack | N | K | CPU (millicores) | processes | RSS (MiB) | processes | disk (MiB) | alerting CPU | alerting RSS (MiB) | detected | latency p50 | p99 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| gregoreo | 10,000 | 0 | 26.2 |  | 80.2 |  | 11.3 | - | - | - | - | - |
| VictoriaMetrics alone | 10,000 | 0 | 3.18 |  | 58.9 |  | 6.2 | - | - | - | - | - |
| gregoreo | 10,000 | 10 | 27.8 |  | 84.5 |  | 11.4 | 1.58 | 4.3 | 466/466 | 169 ms | 299 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 10 | 8.11 | vm 7.32 + vmalert 0.79 | 99.6 | vm 74.7 + vmalert 24.9 | 9.8 | 4.93 | 40.7 | 466/466 | 37.3 s | 42.3 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 10 | 4.29 | vm 3.95 + vmalert 0.34 | 94.4 | vm 70.1 + vmalert 24.3 | 9.9 | 1.11 | 35.5 | 310/466 | 72.1 s | 102 s |
| gregoreo | 10,000 | 100 | 29.9 |  | 88.7 |  | 11.5 | 3.71 | 8.5 | 466/466 | 190 ms | 313 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 100 | 14.9 | vm 11.9 + vmalert 3.03 | 109.3 | vm 83.8 + vmalert 25.5 | 9.8 | 11.7 | 50.4 | 466/466 | 51.2 s | 56.2 s |
| VictoriaMetrics + vmalert every 15 s, latency offset 1 s | 10,000 | 100 | 17.3 | vm 14.2 + vmalert 3.18 | 115.4 | vm 89.9 + vmalert 25.5 | 9.8 | 14.2 | 56.5 | 466/466 | 15.1 s | 20.1 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 100 | 6.92 | vm 6 + vmalert 0.92 | 101.6 | vm 76.8 + vmalert 24.8 | 9.8 | 3.74 | 42.7 | 328/466 | 47.2 s | 87.2 s |
| gregoreo | 100,000 | 0 | 270 |  | 478.1 |  | 116.0 | - | - | - | - | - |
| VictoriaMetrics alone | 100,000 | 0 | 14.2 |  | 83.8 |  | 42.7 | - | - | - | - | - |
| gregoreo | 100,000 | 100 | 324 |  | 568.5 |  | 126.0 | 53.4 | 90.4 | 4777/4777 | 1.66 s | 3.38 s |
| VictoriaMetrics + vmalert every 15 s | 100,000 | 100 | 106 | vm 96.4 + vmalert 9.26 | 223.2 | vm 189 + vmalert 34.2 | 50.9 | 91.5 | 139 | 4777/4777 | 45.1 s | 50.3 s |
| VictoriaMetrics + vmalert every 60 s | 100,000 | 100 | 36 | vm 33.8 + vmalert 2.26 | 196.2 | vm 166.9 + vmalert 29.3 | 50.9 | 21.8 | 112 | 3256/4777 | 84 s | 114 s |

*Alerting* = the same stack with checks / vmalert minus without (K=0): the part of the total that alerting adds. Values near zero, negative ones included, are within the noise of two separate runs.

## Caveats

- **Python against Go.** gregoreo is Python; VictoriaMetrics and vmalert are Go. Storage alone (K=0) is mostly that difference: decoding the requests and appending in Python against Go. A faster language would shrink gregoreo's side, not the other.
- **gregoreo holds the hot tail in memory** (the registry: the newest closed segment and the active one, plus each series' newest sample; ADR 0042), so the samples it holds are bounded by the segment size, not the TTL; VictoriaMetrics keeps samples on disk, compressed.
- **Disk** is measured after a clean shutdown: gregoreo's WAL is uncompressed, VictoriaMetrics' storage compressed.
- **vmalert defaults.** VictoriaMetrics hides samples newer than `-search.latencyOffset` (30 s) and vmalert queries `-rule.evalDelay` (30 s) in the past, to avoid incomplete data; `latency offset 1 s` sets both to 1 s.
- **One machine, loopback only.** A real deployment puts a network, and often more hops (vmselect, a load balancer), between vmalert and the data.
- **gregoreo's endpoint** answers after the checks have run (one request at a time); VictoriaMetrics answers once the samples are buffered.

## Charts

- `charts/stack-cpu.svg`: With N=100,000 series and K=100 checks, gregoreo uses 324 millicores of CPU; VictoriaMetrics + vmalert every 15 s use 106 millicores
- `charts/stack-memory.svg`: With N=100,000 and K=100, gregoreo holds 568 MiB in memory; VictoriaMetrics + vmalert every 15 s hold 223 MiB
- `charts/stack-latency.svg`: gregoreo alerts 190 ms after the anomalous sample is due; VictoriaMetrics + vmalert every 15 s alert 51.2 s after it (medians)
