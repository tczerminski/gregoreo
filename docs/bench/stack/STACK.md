# gregoreo vs VictoriaMetrics + vmalert: the whole stack

Preset `stack full`, gregoreo `855223d`, VictoriaMetrics v1.158.0, Python 3.14.4, INTEL(R) XEON(R) PLATINUM 8573C, Linux 7.0.0-1024-azure. Mixed workload, one scrape every 10 s sent to both stacks as Prometheus remote write (snappy, at most 2,000 samples per request) to `/api/v1/write`, 30 scrapes with anomalies and a quiet tail; CPU and RSS read after a 30 s warm-up.

| stack | N | K | CPU (millicores) | processes | RSS (MiB) | processes | disk (MiB) | alerting CPU | alerting RSS (MiB) | detected | latency p50 | p99 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| gregoreo | 10,000 | 0 | 45.7 | ingest 19.9 + gateway 25.8 | 119.2 | ingest 70 + gateway 49.2 | 11.3 | - | - | - | - | - |
| VictoriaMetrics alone | 10,000 | 0 | 3.71 |  | 57.1 |  | 6.1 | - | - | - | - | - |
| gregoreo | 10,000 | 10 | 57.7 | ingest 31.9 + gateway 25.8 | 122.6 | ingest 75.1 + gateway 47.5 | 11.6 | 12 | 3.4 | 466/466 | 332 ms | 590 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 10 | 10.2 | vm 9.11 + vmalert 1.08 | 110.8 | vm 85.9 + vmalert 24.9 | 9.8 | 6.48 | 53.7 | 466/466 | 47.1 s | 52.1 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 10 | 6.03 | vm 5.53 + vmalert 0.5 | 95 | vm 70.6 + vmalert 24.4 | 9.7 | 2.32 | 37.9 | 340/466 | 58.6 s | 88.6 s |
| gregoreo | 10,000 | 100 | 68.7 | ingest 43 + gateway 25.7 | 127.4 | ingest 80 + gateway 47.4 | 12.1 | 23 | 8.2 | 466/466 | 399 ms | 706 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 100 | 20.1 | vm 15.8 + vmalert 4.32 | 112.3 | vm 87 + vmalert 25.3 | 9.8 | 16.4 | 55.2 | 466/466 | 49.9 s | 54.9 s |
| VictoriaMetrics + vmalert every 15 s, latency offset 1 s | 10,000 | 100 | 22.9 | vm 18.5 + vmalert 4.45 | 116.2 | vm 90.6 + vmalert 25.6 | 9.8 | 19.2 | 59.1 | 466/466 | 21.9 s | 26.9 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 100 | 8.29 | vm 7.13 + vmalert 1.16 | 106.9 | vm 82.2 + vmalert 24.7 | 9.8 | 4.58 | 49.8 | 310/466 | 57.3 s | 87.3 s |
| gregoreo | 100,000 | 0 | 470 | ingest 211 + gateway 259 | 562.1 | ingest 419.3 + gateway 142.8 | 116.0 | - | - | - | - | - |
| VictoriaMetrics alone | 100,000 | 0 | 18.6 |  | 85.8 |  | 43.5 | - | - | - | - | - |
| gregoreo | 100,000 | 100 | 738 | ingest 474 + gateway 264 | 663.7 | ingest 521 + gateway 142.7 | 132.9 | 268 | 102 | 4777/4777 | 4.13 s | 11.9 s |
| VictoriaMetrics + vmalert every 15 s | 100,000 | 100 | 133 | vm 121 + vmalert 12.1 | 224.4 | vm 190.9 + vmalert 33.5 | 50.9 | 114 | 139 | 4777/4777 | 46.3 s | 51.4 s |
| VictoriaMetrics + vmalert every 60 s | 100,000 | 100 | 43.6 | vm 40.5 + vmalert 3.05 | 189.6 | vm 161 + vmalert 28.6 | 50.9 | 25 | 104 | 3277/4777 | 92.5 s | 132 s |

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

- `charts/stack-cpu.svg`: With N=100,000 series and K=100 checks, gregoreo uses 738 millicores of CPU; VictoriaMetrics + vmalert every 15 s use 133 millicores
- `charts/stack-memory.svg`: With N=100,000 and K=100, gregoreo holds 664 MiB in memory; VictoriaMetrics + vmalert every 15 s hold 224 MiB
- `charts/stack-latency.svg`: gregoreo alerts 399 ms after the anomalous sample is due; VictoriaMetrics + vmalert every 60 s alert 57.3 s after it (medians)
