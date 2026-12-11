# 14. Measured against a real VictoriaMetrics + vmalert, stack against stack

- Status: Accepted
- Date: 2026-12-09
- Supersedes: the push-vs-poll cost comparison of ADR 0012

## Context

ADR 0012's poll runs in gregoreo's own process and asks the store with a
function call. That is the cheapest poll there could be. A real poller is
another process (vmalert, Prometheus' rule manager) with its own CPU and
memory. It sends every rule's query over HTTP, and the TSDB parses,
evaluates and serializes each one. Removing all of that is the point of
gregoreo, so it must be measured, not assumed. "Performance" here means the
whole stack's footprint (CPU and RAM), not microseconds per sample in one
process.

## Options

- Keep the in-process poll and add a cost model for HTTP and JSON. That
  means guessed constants, and it is still not vmalert.
- Our own poller as a separate process over localhost HTTP. It is more
  honest, but it is still our implementation, and the question "and real
  vmalert?" stays open.
- Real VictoriaMetrics single-node + vmalert:
  - natively, as pinned binaries with checked SHA-256;
  - or in Docker, which on macOS means a VM with another kernel and disk.
    That is a less fair comparison with gregoreo running natively.
- What to compare:
  - whole processes, which mostly measures Go's ingestion against Python's;
  - or only the alerting part, where each side subtracts its own run without
    alerting.

## Decision

- `python -m bench stack` runs native, pinned VictoriaMetrics and vmalert
  (bench/tools.py) next to gregoreo as its own process. Everything runs in
  real time on the mixed workload, with one scrape every 10 s.
- **The whole stack first.** gregoreo replaces both the TSDB and the rule
  engine. The headline numbers compare gregoreo's one process with
  VictoriaMetrics + vmalert together: CPU, RSS and disk.
- The first version compared only the alerting part (with minus without)
  and was corrected. Subtracting the TSDB hides what gregoreo is meant to
  save. The alerting part stays, but only as a breakdown in the table.
- **Same input path.** Both stacks receive identical POSTs of every scrape.
  Decoding is paid on both sides, and the generator lives in the harness,
  outside both. Until 2026-12-11 that was the Prometheus text format
  (ADR 0015); since then it is remote write, see "Remote write and HA
  pairs" below.
- Storage alone (K=0) is measured too, so a total can be read as storing
  plus alerting. That part is mostly Python against Go, and is labelled so.
- CPU (user + system) comes from the OS. RSS is sampled every second; the
  median is used. Every run lasts the same time, because a TSDB's RSS grows
  with its caches. Disk usage is measured after a clean shutdown.
- Detection latency is measured end to end:
  - vmalert: until its alert reaches a minimal Alertmanager stand-in;
  - gregoreo: until the notifier is called.
- vmalert runs with VictoriaMetrics' defaults (30 s latency offset and eval
  delay), plus one run tuned to 1 s.
- The in-process poll stays as a model of *when* a poller looks (latency,
  misses) and leaves the cost charts.

## Consequences

- The cost claim rests on the real competitor, not on our model of it.
- Python vs Go: a faster language would shrink gregoreo's side, not
  vmalert's. This is stated next to the numbers.
- gregoreo keeps every sample in memory and its WAL is uncompressed;
  VictoriaMetrics keeps compressed data on disk. The totals show the cost
  of that, and it grows with time.
- A full run takes about 1 h 40 min.
- Measured, fed the text format (run stack-20261209T141008Z, commit
  34534bf, M3 Pro; whole stack: CPU in millicores / median RSS in MiB /
  median detection latency):

  | | gregoreo | VM + vmalert every 15 s | VM + vmalert every 60 s |
  |---|---|---|---|
  | N=10,000, K=10 | 9.5 / 82 / 0.13 s | 15.5 / 195 / 53 s | 9.9 / 179 / 106 s (340/466 found) |
  | N=10,000, K=100 | 10.7 / 88 / 0.15 s | 24.3 / 210 / 44 s | 12.2 / 213 / 63 s (310/466) |
  | N=100,000, K=100 | 133 / 604 / 1.5 s | 116 / 349 / 40 s | 40 / 302 / 71 s (3255/4777) |

  Storage alone: N=10,000 gregoreo 7.2 / 85, VictoriaMetrics 7.5 / 111;
  N=100,000 gregoreo 102 / 558, VictoriaMetrics 20 / 146. Disk after
  ~7 minutes at N=100,000: WAL 105 MiB, VictoriaMetrics 47 MiB. vmalert with
  a 1 s latency offset: 16 s median.
- Reading: at 10,000 series the prototype wins on everything but disk.
  At 100,000 series it wins on latency and on finding every anomaly, but
  loses on CPU against vmalert every 60 s and on memory and disk against
  both. The causes are storage costs, not the design:
  - parsing and appending in Python;
  - every sample kept in RAM;
  - no compression.
  What alerting itself adds at N=100,000 favours gregoreo: 31 millicores,
  against 96 for vmalert every 15 s and 20 for vmalert every 60 s.

## Remote write and HA pairs (2026-12-11)

The text format was the only path into gregoreo when this was decided.
No scraper in front of a real VictoriaMetrics sends it, so it was the same
path into both stacks, but not the production one. With remote write in
(ADR 0033), the benchmark moves to it:

- **Remote write by default.** The harness is the sender: protobuf in one
  snappy block, Prometheus' headers, to `/api/v1/write` of both stacks
  (bench/remote_write_client.py; bench/ has its own copy of the tests'
  reference encoder, pinned to it byte for byte). Snappy, not zstd: what
  Prometheus sends and every receiver reads; vmagent v1.116+ would send
  zstd, which both stacks also read.
- **At most 2,000 samples per request**, Prometheus' default
  `max_samples_per_send`. Options were one request per scrape (what the
  text path did; the fewest requests flatter whichever stack pays more per
  request, and 100,000 series make a body no real sender sends) or
  vmagent's 10,000 rows per block. Each scrape's requests are encoded
  before the scrape is due, so encoding is in neither stack's latency.
- **One request at a time per sender**, as vmagent with
  `-remoteWrite.queues=1` and Prometheus with one shard send. vmagent's
  default of several queues can reorder a series after 503s and lose
  samples (ADR 0033, "What the real senders do"); the benchmark does not
  depend on that. Any answer but 2xx fails the run: no retries, so a run
  that lost samples is never reported as a slower one.
- **`--protocol text`** keeps the old path, to compare with earlier runs.
  Each row and `meta.json` say which path fed the run.
- **`--ha`: an HA pair.** Two replicas, `__replica__` r0 and r1 with the
  same `gregoreo_cluster`, each on its own thread, send every scrape with
  the same values and timestamps. gregoreo runs with HA pairs on (ADR
  0034) and drops the follower's samples before the WAL. VictoriaMetrics
  has no leader: its documented HA setup is used, the replica label
  dropped on ingestion (`-relabelConfig`) and one sample kept per series
  per scrape interval (`-dedup.minScrapeInterval=10s`). Options were
  sending VictoriaMetrics one copy (cheaper, but then it is not fed an HA
  pair) or this. Identical timestamps, not replicas scraping at an offset:
  with an offset, which copy VictoriaMetrics keeps, and so its alerts'
  start times, would depend on the offset; the cost measured, a second
  copy received and thrown away, is the same.

Measured on 2026-12-11 (commit 7697174 plus this change, M3 Pro), single
quick-preset runs at N=1,000, K=10, vmalert every 15 s; one run each, so
read the differences as large or small, not to the decimal. Whole stack,
CPU in millicores / median detection latency:

| input | gregoreo K=0 | gregoreo K=10 | VM alone | VM + vmalert |
|---|---|---|---|---|
| remote write | 5.1 | 5.35 / 64 ms | 5.45 | 7.99 / 44.9 s |
| text | 2.35 | 2.69 / 39 ms | 5.06 | 7.04 / 42.9 s |
| remote write, `--ha` | 8.9 | 9.1 / 102 ms | 5.5 | 7.7 / 46.0 s |

- **Remote write costs gregoreo about twice the CPU of the text format**;
  VictoriaMetrics' barely moves. Decoding snappy and protobuf by hand in
  Python costs more than the text parser, which caches parsed label sets.
  gregoreo's whole stack is still below VictoriaMetrics + vmalert at this
  N, by less than over text.
- **With `--ha` gregoreo is above VictoriaMetrics + vmalert** (9.1 against
  7.7). The follower's requests are decoded in full before the HA filter
  drops their samples. The WAL is the same size as without HA (0.6 MiB),
  so the follower's samples are not written: a cost, not a correctness
  problem.
- Per ADR 0022 these numbers are recorded, not chased: the Python
  prototype is not optimized. Where the cost would go: a decoder in Rust,
  or a pre-parse that reads only the labels and drops a follower's
  request before decoding its samples.
- **Open: N=100,000.** A scrape is then 50 sequential, synced requests per
  sender, 100 with `--ha`. Whether that fits in the 10 s scrape interval
  is unmeasured; `generator_late_p99_s` in each row will show it on the
  next full run.

