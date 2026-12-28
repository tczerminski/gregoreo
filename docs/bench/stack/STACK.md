# gregoreo vs VictoriaMetrics + vmalert: the whole stack

Preset `stack full`, gregoreo `1391158`, VictoriaMetrics v1.158.0, Python 3.14.4, Intel(R) Xeon(R) Platinum 8370C CPU @ 2.80GHz, Linux 7.0.0-1024-azure. Mixed workload, one scrape every 10 s sent to both stacks as Prometheus remote write (snappy, at most 2,000 samples per request) to `/api/v1/write`, 30 scrapes with anomalies and a quiet tail; CPU and RSS read after a 30 s warm-up.

| stack | N | K | CPU (millicores) | processes | RSS (MiB) | processes | disk (MiB) | alerting CPU | alerting RSS (MiB) | detected | latency p50 | p99 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| gregoreo | 10,000 | 0 | 48.2 | ingest 19.3 + gateway 28.8 | 119.5 | ingest 70.2 + gateway 49.3 | 11.3 | - | - | - | - | - |
| VictoriaMetrics alone | 10,000 | 0 | 3.71 |  | 60.5 |  | 6.1 | - | - | - | - | - |
| gregoreo | 10,000 | 10 | 60.3 | ingest 31.2 + gateway 29.1 | 125.9 | ingest 78.1 + gateway 47.8 | 11.6 | 12.1 | 6.4 | 466/466 | 345 ms | 620 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 10 | 10.3 | vm 9.34 + vmalert 0.95 | 104.7 | vm 80 + vmalert 24.7 | 9.8 | 6.58 | 44.2 | 466/466 | 42.5 s | 47.5 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 10 | 5.77 | vm 5.32 + vmalert 0.45 | 91.7 | vm 68 + vmalert 23.7 | 9.8 | 2.06 | 31.2 | 312/466 | 99.9 s | 130 s |
| gregoreo | 10,000 | 100 | 71.7 | ingest 42.6 + gateway 29.1 | 131.4 | ingest 83.5 + gateway 47.9 | 12.1 | 23.5 | 11.9 | 466/466 | 412 ms | 737 ms |
| VictoriaMetrics + vmalert every 15 s | 10,000 | 100 | 20 | vm 16.1 + vmalert 3.89 | 110.1 | vm 84.9 + vmalert 25.2 | 9.8 | 16.3 | 49.6 | 466/466 | 49.6 s | 54.6 s |
| VictoriaMetrics + vmalert every 15 s, latency offset 1 s | 10,000 | 100 | 22.8 | vm 18.8 + vmalert 4.08 | 116.3 | vm 90.7 + vmalert 25.6 | 9.8 | 19.1 | 55.8 | 466/466 | 20.3 s | 25.3 s |
| VictoriaMetrics + vmalert every 60 s | 10,000 | 100 | 8.08 | vm 7.03 + vmalert 1.05 | 101.4 | vm 76.6 + vmalert 24.8 | 9.8 | 4.37 | 40.9 | 303/466 | 54.8 s | 94.8 s |
| gregoreo | 100,000 | 0 | 511 | ingest 216 + gateway 295 | 562.8 | ingest 419.7 + gateway 143.1 | 116.0 | - | - | - | - | - |
| VictoriaMetrics alone | 100,000 | 0 | 17.4 |  | 82.1 |  | 42.6 | - | - | - | - | - |
| gregoreo | 100,000 | 100 | 786 | ingest 478 + gateway 308 | 700.8 | ingest 557.6 + gateway 143.2 | 132.9 | 276 | 138 | 4777/4777 | 5.28 s | 17 s |
| VictoriaMetrics + vmalert every 15 s | 100,000 | 100 | 133 | vm 121 + vmalert 11.9 | 219.3 | vm 185.8 + vmalert 33.5 | 50.8 | 116 | 137 | 4777/4777 | 47.8 s | 52.9 s |
| VictoriaMetrics + vmalert every 60 s | 100,000 | 100 | 45.3 | vm 42.2 + vmalert 3.05 | 191.8 | vm 162.9 + vmalert 28.9 | 50.9 | 27.8 | 110 | 3247/4777 | 96.9 s | 127 s |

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

- `charts/stack-cpu.svg`: With N=100,000 series and K=100 checks, gregoreo uses 786 millicores of CPU; VictoriaMetrics + vmalert every 15 s use 133 millicores
- `charts/stack-memory.svg`: With N=100,000 and K=100, gregoreo holds 701 MiB in memory; VictoriaMetrics + vmalert every 15 s hold 219 MiB
- `charts/stack-latency.svg`: gregoreo alerts 412 ms after the anomalous sample is due; VictoriaMetrics + vmalert every 60 s alert 54.8 s after it (medians)
