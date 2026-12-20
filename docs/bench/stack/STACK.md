# gregoreo vs VictoriaMetrics + vmalert: the whole stack

Preset `stack full`, gregoreo `43cfd79`, VictoriaMetrics v1.158.0, Python 3.14.4, AMD EPYC 9V45 96-Core Processor, Linux 7.0.0-1024-azure. Mixed workload, one scrape every 10 s sent to both stacks as Prometheus remote write (snappy, at most 2,000 samples per request) to `/api/v1/write`, 30 scrapes with anomalies and a quiet tail; CPU and RSS read after a 30 s warm-up.

| stack | N | K | CPU (millicores) | processes | RSS (MiB) | processes | disk (MiB) | alerting CPU | alerting RSS (MiB) | detected | latency p50 | p99 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| gregoreo | 10,000 | 0 | 27.1 |  | 81.1 |  | 11.3 | - | - | - | - | - |
| VictoriaMetrics alone | 10,000 | 0 | 2.26 |  | 59.1 |  | 6.2 | - | - | - | - | - |
| gregoreo | 10,000 | 10 | 33.8 |  | 85.2 |  | 11.6 | 6.65 | 4.1 | 466/466 | 205 ms | 360 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 10 | 6.26 | vm 5.55 + vmalert 0.71 | 100.7 | vm 75.9 + vmalert 24.8 | 9.8 | 4 | 41.6 | 466/466 | 48 s | 53 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 10 | 3.45 | vm 3.13 + vmalert 0.32 | 95 | vm 71.2 + vmalert 23.8 | 9.8 | 1.19 | 35.9 | 312/466 | 99.9 s | 130 s |
| gregoreo | 10,000 | 100 | 40.3 |  | 89.3 |  | 12.0 | 13.2 | 8.2 | 466/466 | 239 ms | 436 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 100 | 12.4 | vm 9.63 + vmalert 2.76 | 111.7 | vm 86.4 + vmalert 25.3 | 9.8 | 10.1 | 52.6 | 466/466 | 48.4 s | 53.4 s |
| VictoriaMetrics + vmalert every 15 s, latency offset 1 s | 10,000 | 100 | 14.7 | vm 11.8 + vmalert 2.89 | 116.6 | vm 91 + vmalert 25.6 | 9.8 | 12.4 | 57.5 | 466/466 | 13.5 s | 18.5 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 100 | 5.19 | vm 4.45 + vmalert 0.74 | 103.6 | vm 78.8 + vmalert 24.8 | 9.8 | 2.93 | 44.5 | 303/466 | 50.1 s | 90.1 s |
| gregoreo | 100,000 | 0 | 285 |  | 478.1 |  | 116.0 | - | - | - | - | - |
| VictoriaMetrics alone | 100,000 | 0 | 10.9 |  | 83.4 |  | 42.7 | - | - | - | - | - |
| gregoreo | 100,000 | 100 | 445 |  | 567.1 |  | 130.9 | 161 | 89 | 4777/4777 | 2.24 s | 4.72 s |
| VictoriaMetrics + vmalert every 15 s | 100,000 | 100 | 91.4 | vm 83.3 + vmalert 8.05 | 224 | vm 190.3 + vmalert 33.7 | 50.9 | 80.5 | 141 | 4777/4777 | 40 s | 45.1 s |
| VictoriaMetrics + vmalert every 60 s | 100,000 | 100 | 28 | vm 26.1 + vmalert 1.95 | 188.3 | vm 158.6 + vmalert 29.7 | 50.8 | 17.1 | 105 | 3277/4777 | 81 s | 121 s |

*Alerting* = the same stack with checks / vmalert minus without (K=0): the part of the total that alerting adds. Values near zero, negative ones included, are within the noise of two separate runs.

## Caveats

- **Python against Go.** gregoreo is Python; VictoriaMetrics and vmalert are Go. Storage alone (K=0) is mostly that difference: decoding the requests and appending in Python against Go. A faster language would shrink gregoreo's side, not the other.
- **gregoreo holds the hot tail in memory** (the registry: the newest closed segment and the active one, plus each series' newest sample; ADR 0042), so the samples it holds are bounded by the segment size, not the TTL; VictoriaMetrics keeps samples on disk, compressed.
- **Disk** is measured after a clean shutdown: gregoreo's WAL is uncompressed, VictoriaMetrics' storage compressed.
- **vmalert defaults.** VictoriaMetrics hides samples newer than `-search.latencyOffset` (30 s) and vmalert queries `-rule.evalDelay` (30 s) in the past, to avoid incomplete data; `latency offset 1 s` sets both to 1 s.
- **One machine, loopback only.** A real deployment puts a network, and often more hops (vmselect, a load balancer), between vmalert and the data.
- **gregoreo's endpoint** answers after the checks have run (one request at a time); VictoriaMetrics answers once the samples are buffered.

## Charts

- `charts/stack-cpu.svg`: With N=100,000 series and K=100 checks, gregoreo uses 445 millicores of CPU; VictoriaMetrics + vmalert every 15 s use 91.4 millicores
- `charts/stack-memory.svg`: With N=100,000 and K=100, gregoreo holds 567 MiB in memory; VictoriaMetrics + vmalert every 15 s hold 224 MiB
- `charts/stack-latency.svg`: gregoreo alerts 239 ms after the anomalous sample is due; VictoriaMetrics + vmalert every 60 s alert 50.1 s after it (medians)
