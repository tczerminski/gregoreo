# gregoreo vs VictoriaMetrics + vmalert: the whole stack

Preset `stack full`, gregoreo `c836270`, VictoriaMetrics v1.158.0, Python 3.14.4, INTEL(R) XEON(R) PLATINUM 8573C, Linux 7.0.0-1020-azure. Mixed workload, one scrape every 10 s sent to both stacks as Prometheus remote write (snappy, at most 2,000 samples per request) to `/api/v1/write`, 30 scrapes with anomalies and a quiet tail; CPU and RSS read after a 30 s warm-up.

| stack | N | K | CPU (millicores) | processes | RSS (MiB) | processes | disk (MiB) | alerting CPU | alerting RSS (MiB) | detected | latency p50 | p99 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| gregoreo | 10,000 | 0 | 30.4 |  | 80.3 |  | 11.3 | - | - | - | - | - |
| VictoriaMetrics alone | 10,000 | 0 | 3.29 |  | 59.1 |  | 6.1 | - | - | - | - | - |
| gregoreo | 10,000 | 10 | 33.7 |  | 84.7 |  | 11.4 | 3.26 | 4.4 | 466/466 | 209 ms | 369 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 10 | 9.08 | vm 8.13 + vmalert 0.95 | 105.2 | vm 80.4 + vmalert 24.8 | 9.8 | 5.79 | 46.1 | 466/466 | 46.2 s | 51.2 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 10 | 5.28 | vm 4.89 + vmalert 0.39 | 95.1 | vm 70.4 + vmalert 24.7 | 9.8 | 1.99 | 36 | 310/466 | 70 s | 100 s |
| gregoreo | 10,000 | 100 | 36 |  | 88.8 |  | 11.5 | 5.55 | 8.5 | 466/466 | 219 ms | 387 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 100 | 19 | vm 14.9 + vmalert 4.11 | 109.5 | vm 84 + vmalert 25.5 | 9.8 | 15.7 | 50.4 | 466/466 | 46.1 s | 51.1 s |
| VictoriaMetrics + vmalert every 15 s, latency offset 1 s | 10,000 | 100 | 21.7 | vm 17.6 + vmalert 4.08 | 113 | vm 87.6 + vmalert 25.4 | 9.8 | 18.4 | 53.9 | 466/466 | 16 s | 21 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 100 | 8.34 | vm 7.16 + vmalert 1.18 | 99.9 | vm 75.1 + vmalert 24.8 | 9.8 | 5.05 | 40.8 | 328/466 | 42.3 s | 82.3 s |
| gregoreo | 100,000 | 0 | 318 |  | 478.2 |  | 116.0 | - | - | - | - | - |
| VictoriaMetrics alone | 100,000 | 0 | 16.7 |  | 84 |  | 42.7 | - | - | - | - | - |
| gregoreo | 100,000 | 100 | 393 |  | 572.7 |  | 125.1 | 75.1 | 94.5 | 4777/4777 | 2 s | 4.08 s |
| VictoriaMetrics + vmalert every 15 s | 100,000 | 100 | 130 | vm 119 + vmalert 11.1 | 226.8 | vm 192.2 + vmalert 34.6 | 50.9 | 113 | 143 | 4777/4777 | 35.5 s | 40.7 s |
| VictoriaMetrics + vmalert every 60 s | 100,000 | 100 | 42.1 | vm 39.3 + vmalert 2.76 | 189.4 | vm 159.6 + vmalert 29.8 | 50.9 | 25.4 | 105 | 3256/4777 | 82.1 s | 112 s |

*Alerting* = the same stack with checks / vmalert minus without (K=0): the part of the total that alerting adds. Values near zero, negative ones included, are within the noise of two separate runs.

## Caveats

- **Python against Go.** gregoreo is Python; VictoriaMetrics and vmalert are Go. Storage alone (K=0) is mostly that difference: decoding the requests and appending in Python against Go. A faster language would shrink gregoreo's side, not the other.
- **gregoreo holds the hot tail in memory** (the registry: the newest closed segment and the active one, plus each series' newest sample; ADR 0042), so the samples it holds are bounded by the segment size, not the TTL; VictoriaMetrics keeps samples on disk, compressed.
- **Disk** is measured after a clean shutdown: gregoreo's WAL is uncompressed, VictoriaMetrics' storage compressed.
- **vmalert defaults.** VictoriaMetrics hides samples newer than `-search.latencyOffset` (30 s) and vmalert queries `-rule.evalDelay` (30 s) in the past, to avoid incomplete data; `latency offset 1 s` sets both to 1 s.
- **One machine, loopback only.** A real deployment puts a network, and often more hops (vmselect, a load balancer), between vmalert and the data.
- **gregoreo's endpoint** answers after the checks have run (one request at a time); VictoriaMetrics answers once the samples are buffered.

## Charts

- `charts/stack-cpu.svg`: With N=100,000 series and K=100 checks, gregoreo uses 393 millicores of CPU; VictoriaMetrics + vmalert every 15 s use 130 millicores
- `charts/stack-memory.svg`: With N=100,000 and K=100, gregoreo holds 573 MiB in memory; VictoriaMetrics + vmalert every 15 s hold 227 MiB
- `charts/stack-latency.svg`: gregoreo alerts 219 ms after the anomalous sample is due; VictoriaMetrics + vmalert every 15 s alert 46.1 s after it (medians)
