# gregoreo vs VictoriaMetrics + vmalert: the whole stack

Preset `stack full`, gregoreo `1a4914a`, VictoriaMetrics v1.158.0, Python 3.14.4, AMD EPYC 9V74 80-Core Processor, Linux 7.0.0-1024-azure. Mixed workload, one scrape every 10 s sent to both stacks as Prometheus remote write (snappy, at most 2,000 samples per request) to `/api/v1/write`, 30 scrapes with anomalies and a quiet tail; CPU and RSS read after a 30 s warm-up.

| stack | N | K | CPU (millicores) | processes | RSS (MiB) | processes | disk (MiB) | alerting CPU | alerting RSS (MiB) | detected | latency p50 | p99 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| gregoreo | 10,000 | 0 | 52.3 | ingest 21.4 + gateway 30.8 | 118.9 | ingest 70 + gateway 48.9 | 11.3 | - | - | - | - | - |
| VictoriaMetrics alone | 10,000 | 0 | 3.74 |  | 60.3 |  | 6.1 | - | - | - | - | - |
| gregoreo | 10,000 | 10 | 63 | ingest 32.6 + gateway 30.5 | 122 | ingest 74.8 + gateway 47.2 | 11.6 | 10.8 | 3.1 | 466/466 | 367 ms | 639 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 10 | 9.74 | vm 8.71 + vmalert 1.03 | 98.9 | vm 74 + vmalert 24.9 | 9.8 | 6 | 38.6 | 466/466 | 51.4 s | 56.4 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 10 | 5.34 | vm 4.87 + vmalert 0.47 | 95.6 | vm 71.3 + vmalert 24.3 | 9.8 | 1.6 | 35.3 | 305/466 | 97.4 s | 137 s |
| gregoreo | 10,000 | 100 | 73.6 | ingest 43.1 + gateway 30.5 | 126.8 | ingest 79.7 + gateway 47.1 | 12.0 | 21.3 | 7.9 | 466/466 | 430 ms | 749 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 100 | 20.4 | vm 16.1 + vmalert 4.26 | 108.1 | vm 82.7 + vmalert 25.4 | 9.8 | 16.6 | 47.8 | 466/466 | 45.4 s | 50.4 s |
| VictoriaMetrics + vmalert every 15 s, latency offset 1 s | 10,000 | 100 | 24.4 | vm 19.7 + vmalert 4.66 | 115.1 | vm 89.8 + vmalert 25.3 | 9.8 | 20.6 | 54.8 | 466/466 | 11.3 s | 16.3 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 100 | 7.84 | vm 6.68 + vmalert 1.16 | 100.5 | vm 76 + vmalert 24.5 | 9.8 | 4.1 | 40.2 | 340/466 | 77.6 s | 108 s |
| gregoreo | 100,000 | 0 | 525 | ingest 222 + gateway 303 | 561.7 | ingest 419.3 + gateway 142.4 | 116.0 | - | - | - | - | - |
| VictoriaMetrics alone | 100,000 | 0 | 16.8 |  | 89.5 |  | 42.6 | - | - | - | - | - |
| gregoreo | 100,000 | 100 | 821 | ingest 497 + gateway 324 | 664.7 | ingest 522.2 + gateway 142.5 | 132.9 | 295 | 103 | 4777/4777 | 6.02 s | 18.1 s |
| VictoriaMetrics + vmalert every 15 s | 100,000 | 100 | 151 | vm 137 + vmalert 14 | 228.9 | vm 194.1 + vmalert 34.8 | 50.9 | 135 | 139 | 4777/4777 | 40 s | 45.1 s |
| VictoriaMetrics + vmalert every 60 s | 100,000 | 100 | 40.7 | vm 37.8 + vmalert 2.89 | 195.3 | vm 168.2 + vmalert 27.1 | 50.8 | 23.9 | 106 | 3120/4777 | 106 s | 136 s |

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

- `charts/stack-cpu.svg`: With N=100,000 series and K=100 checks, gregoreo uses 821 millicores of CPU; VictoriaMetrics + vmalert every 15 s use 151 millicores
- `charts/stack-memory.svg`: With N=100,000 and K=100, gregoreo holds 665 MiB in memory; VictoriaMetrics + vmalert every 15 s hold 229 MiB
- `charts/stack-latency.svg`: gregoreo alerts 430 ms after the anomalous sample is due; VictoriaMetrics + vmalert every 60 s alert 77.6 s after it (medians)
