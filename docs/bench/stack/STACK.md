# gregoreo vs VictoriaMetrics + vmalert: the whole stack

Preset `stack full`, gregoreo `c515193`, VictoriaMetrics v1.158.0, Python 3.14.4, AMD EPYC 9V45 96-Core Processor, Linux 7.0.0-1024-azure. Mixed workload, one scrape every 10 s sent to both stacks as Prometheus remote write (snappy, at most 2,000 samples per request) to `/api/v1/write`, 30 scrapes with anomalies and a quiet tail; CPU and RSS read after a 30 s warm-up.

| stack | N | K | CPU (millicores) | processes | RSS (MiB) | processes | disk (MiB) | alerting CPU | alerting RSS (MiB) | detected | latency p50 | p99 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| gregoreo | 10,000 | 0 | 26 | ingest 10.8 + gateway 15.2 | 119.4 | ingest 70.3 + gateway 49.1 | 11.3 | - | - | - | - | - |
| VictoriaMetrics alone | 10,000 | 0 | 1.95 |  | 58.2 |  | 6.1 | - | - | - | - | - |
| gregoreo | 10,000 | 10 | 31.6 | ingest 16.5 + gateway 15.1 | 122.4 | ingest 75 + gateway 47.4 | 11.6 | 5.63 | 3 | 466/466 | 187 ms | 335 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 10 | 5.34 | vm 4.71 + vmalert 0.63 | 104.5 | vm 79.6 + vmalert 24.9 | 9.8 | 3.39 | 46.3 | 466/466 | 52.3 s | 57.3 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 10 | 3.03 | vm 2.79 + vmalert 0.24 | 92.6 | vm 68.4 + vmalert 24.2 | 9.8 | 1.08 | 34.4 | 340/466 | 103 s | 133 s |
| gregoreo | 10,000 | 100 | 37.4 | ingest 22.3 + gateway 15.1 | 127.5 | ingest 80 + gateway 47.5 | 12.1 | 11.4 | 8.1 | 466/466 | 226 ms | 396 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 100 | 12 | vm 9.47 + vmalert 2.55 | 110.5 | vm 85.1 + vmalert 25.4 | 9.8 | 10.1 | 52.3 | 466/466 | 37.5 s | 42.5 s |
| VictoriaMetrics + vmalert every 15 s, latency offset 1 s | 10,000 | 100 | 12.7 | vm 10.1 + vmalert 2.58 | 114 | vm 88.4 + vmalert 25.6 | 9.8 | 10.7 | 55.8 | 466/466 | 18.8 s | 23.8 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 100 | 4.5 | vm 3.84 + vmalert 0.66 | 98.5 | vm 73.9 + vmalert 24.6 | 9.8 | 2.55 | 40.3 | 310/466 | 88.1 s | 118 s |
| gregoreo | 100,000 | 0 | 273 | ingest 121 + gateway 153 | 563 | ingest 420.3 + gateway 142.7 | 116.0 | - | - | - | - | - |
| VictoriaMetrics alone | 100,000 | 0 | 9.84 |  | 85.3 |  | 42.7 | - | - | - | - | - |
| gregoreo | 100,000 | 100 | 410 | ingest 255 + gateway 155 | 658 | ingest 515.4 + gateway 142.6 | 132.9 | 136 | 95 | 4777/4777 | 2.03 s | 4.25 s |
| VictoriaMetrics + vmalert every 15 s | 100,000 | 100 | 84.5 | vm 77.3 + vmalert 7.26 | 222.6 | vm 188.7 + vmalert 33.9 | 50.8 | 74.7 | 137 | 4777/4777 | 40.9 s | 45.9 s |
| VictoriaMetrics + vmalert every 60 s | 100,000 | 100 | 30.6 | vm 28.7 + vmalert 1.89 | 200.1 | vm 171.2 + vmalert 28.9 | 50.8 | 20.8 | 115 | 3277/4777 | 46.4 s | 86.4 s |

*Alerting* = the same stack with checks / vmalert minus without (K=0): the part of the total that alerting adds. Values near zero, negative ones included, are within the noise of two separate runs.

## Caveats

- **Python against Go.** gregoreo is Python; VictoriaMetrics and vmalert are Go. Storage alone (K=0) is mostly that difference: decoding the requests and appending in Python against Go. A faster language would shrink gregoreo's side, not the other.
- **gregoreo holds the hot tail in memory** (the registry: the newest closed segment and the active one, plus each series' newest sample; ADR 0042), so the samples it holds are bounded by the segment size, not the TTL; VictoriaMetrics keeps samples on disk, compressed.
- **Disk** is measured after a clean shutdown: gregoreo's WAL is uncompressed, VictoriaMetrics' storage compressed.
- **vmalert defaults.** VictoriaMetrics hides samples newer than `-search.latencyOffset` (30 s) and vmalert queries `-rule.evalDelay` (30 s) in the past, to avoid incomplete data; `latency offset 1 s` sets both to 1 s.
- **One machine, loopback only.** A real deployment puts a network, and often more hops (vmselect, a load balancer), between vmalert and the data.
- **gregoreo's endpoint** answers after the checks have run (one request at a time); VictoriaMetrics answers once the samples are buffered.
- **gregoreo is two processes**, and every figure covers both: `ingest` writes the log and runs the checks, `gateway` takes the HTTP, decodes it and reports the samples to `ingest`. Two Python interpreters are two in memory. A run from before the gateway was one process, so the two do not compare.

## Charts

- `charts/stack-cpu.svg`: With N=100,000 series and K=100 checks, gregoreo uses 410 millicores of CPU; VictoriaMetrics + vmalert every 15 s use 84.5 millicores
- `charts/stack-memory.svg`: With N=100,000 and K=100, gregoreo holds 658 MiB in memory; VictoriaMetrics + vmalert every 15 s hold 223 MiB
- `charts/stack-latency.svg`: gregoreo alerts 226 ms after the anomalous sample is due; VictoriaMetrics + vmalert every 60 s alert 88.1 s after it (medians)
