# 14. Measured against a real VictoriaMetrics + vmalert, stack against stack

- Status: Accepted; amended 2026-12-24: what the profile's samples cost
  through the ingest port, in counts, and the stack's gregoreo is `ingest` and `gateway`;
  amended 2026-12-20: the in-process poll's rows publish outcomes and data-time delay only; amended 2026-12-13: the mixed workload's 3-of-5 rules
  became `threshold` with `Samples(3)` ([0043](0043-one-check-type.md));
  amended 2026-12-25: gregoreo's latency ends at the decision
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
- The in-process poll stays as a model of *when* a poller looks (outcomes and
  data-time delay, no latency or processing time since 2026-12-20) and
  leaves the cost charts.

## Consequences

- The cost claim rests on the real competitor, not on our model of it.
- Python vs Go: a faster language would shrink gregoreo's side, not
  vmalert's. This is stated next to the numbers.
- gregoreo keeps every sample in memory and its WAL is uncompressed;
  VictoriaMetrics keeps compressed data on disk. The totals show the cost
  of that, and it grows with time. These stack numbers predate local
  recovery (ADR 0042, 2026-12-12): since then the registry holds only the
  hot tail (the newest closed segment and the active one) plus each
  series' newest sample, so its memory no longer grows with the TTL. The
  numbers below are not rerun here; the next stack run measures the
  bounded registry.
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


## Disk medium (2026-12-12)

ADR 0039 replaced the single WAL file under `bench/stack_node.py` with
the one write path `ingest` runs: `open_tenant_store` over a `DiskMedium`.
Each process now keeps `wal/*.seg` segments with a snapshot at each
segment's start, the series catalog and `audit.log`. It also makes the
directory syncs and the extra syncs ADR 0039 adds. The benchmark is rerun
because what it measures changed, not to optimize it (ADR 0022).

- **Two runs, same harness as 2026-12-11.** Remote write, quick preset,
  N=1,000, K=10, vmalert every 15 s, M3 Pro, one run per row:
  1. **The default config**, 64 MiB segments and a 15-day TTL, comparable
     with 2026-12-11. A quick run writes about 0.65 MB, so it never rolls.
     Run `stack-20261212T023949Z`, commit d7ffb59, clean.
  2. **Small segments and a short TTL, labelled so:** 64 KiB segments and a
     60 s TTL (`bench stack --segment-size 65536 --ttl-ms 60000`; only
     gregoreo's node gets them, and its rows are named
     `...-seg65536-ttl60000ms`). Run `stack-20261212T025622Z`. The bench
     code it ran is committed in 7e79b51; the run is recorded as
     `7e79b51-dirty` because this ADR's docs were not yet committed, no code.
     The harness deletes its data directory, so the layout comes from an
     offline probe of the same workload and config through
     `open_tenant_store` (23 scrapes). Unrolled, it wrote one 648 KB
     segment, about 28 KB per scrape with the series definitions. At 64 KiB
     it rolled about every second scrape. Each segment starts with a
     snapshot of about 60 to 75 KB, larger than a scrape's records. The
     store wrote about 1.0 MB in all, against 0.65 MB unrolled, and
     retention deleted the older segments as it went. The run's own disk
     figure (0.3 to 0.4 MiB, below) confirms the deletions.

Whole stack: CPU in millicores / median RSS in MiB / disk in MiB after a
clean shutdown / median detection latency.

| | gregoreo K=0 | gregoreo K=10 | VM alone | VM + vmalert every 15 s |
|---|---|---|---|---|
| 2026-12-11, single file | 5.09 / 36.9 / 0.6 | 5.35 / 28.6 / 0.6 / 64 ms | 5.45 / 130 / 1.6 | 7.99 / 165 / 4.3 / 44.9 s |
| 2026-12-12, disk medium, defaults | 5.54 / 37.3 / 0.7 | 5.73 / 37.9 / 0.7 / 77 ms | 5.42 / 120 / 1.6 | 7.97 / 183 / 4.3 / 45.7 s |
| 2026-12-12, 64 KiB segments, 60 s TTL | 5.81 / 36.7 / 0.3 | 6.05 / 37.5 / 0.4 / 72 ms | 5.39 / 131 / 1.6 | 8.33 / 188 / 4.2 / 40.7 s |

The VictoriaMetrics side is the same binary (v1.158.0) with the same
flags in all three rows; nothing on its side changed. Its spread is the
noise floor: 7.97 against 8.33 millicores between today's two runs, about
5 %. That comes from one pair of runs, so it is a rough floor, not a
confidence bound. VictoriaMetrics' own median RSS moves as much (120, 131
and 130 MiB alone), so RSS differences of about 10 MiB mean nothing here.

- **The default config costs gregoreo about 7 to 9 % more CPU than the
  single file** (5.09 → 5.54 at K=0, 5.35 → 5.73 at K=10). That is just
  above the rough noise floor, so read it as small. The likely sources,
  what the disk medium adds (not decomposed):
  - the audit log, one synced append for each audited fact before the
    caller hears (the `ConfigApplied`, transitions, `Delivered`);
  - the catalog, a second synced append for each batch that defines new
    series (all 1,000 in the first scrape);
  - the directory syncs at each create, and the first segment's header
    and snapshot;
  - the `recover()` sync of each non-strict file at start.
- **Disk: 0.6 → 0.7 MiB.** Series definitions are now written twice, in the
  segment and in the catalog (79 KB at N=1,000, ADR 0025), and the audit
  adds about 4 KB.
- **Latency: 64 → 77 ms at the median.** Most likely the audit sync
  before `deliver()`: the decision's transition is audited, one more
  synced append (`F_FULLFSYNC`), before the notifier is called. The
  ordering is in `store.py` (`append_batch`); its share of the 13 ms is
  not measured. One run each.
- **RSS is unchanged.** 2026-12-11's 28.6 MiB at K=10 was the low outlier
  (its max was 37.0); both runs now sit at 37 to 38 MiB with and without
  checks.
- **Small segments and a short TTL: rolls, snapshots and retention cost
  about 5 % more CPU** (5.54 → 5.81 at K=0, 5.73 → 6.05 at K=10). That is
  indistinguishable from noise at this N: below what one quick run
  resolves, although the store writes about 50 % more bytes (a
  snapshot per segment). Disk falls to 0.3 to 0.4 MiB, because retention
  keeps only the last minute. Latency doesn't move (72 ms).
- **The whole stack, against the whole stack** (ADR 0014's rule), is
  where it was. gregoreo with K=10 is below VictoriaMetrics + vmalert on
  CPU (5.73 against 7.97 millicores), memory (38 against 183 MiB), disk
  (0.7 against 4.3 MiB) and latency (77 ms against 46 s). Small segments
  don't change that order.
- **Push vs poll (`bench run --preset quick`, run 20261212T031203Z),**
  for the syncs. Compared with run 20261211T153315Z:
  - One sync per sample (mode `wal`, N=100) is unchanged: 2.86 → 2.84
    ms per sample, almost all of it `F_FULLFSYNC`.
  - Group commit (`wal-batch`) is slower: 13.5 → 19.3 µs per sample at
    N=1,000 (sync time 182 → 291 ms), and 54 → 73 µs at N=100.
  - Three things changed that plausibly explain it; they are not
    separated, and no second run was made. First, `_timed_sync` in
    `bench/runner.py` now also counts the catalog's and the audit's
    syncs. Second, starting a log makes five syncs per pass (segment,
    catalog, audit and directory entries), plus the `recover()` sync.
    Third, at a sync per scrape these fixed syncs are a visible share.
  - The runner's clock is pinned at 0 (its workloads' timestamps are data
    seconds from 0), so retention there never deletes anything, and the
    default TTL never refuses a sample.
- **Not run:** N=10,000 and 100,000 (the full preset, 1 h 40 min), `--ha`
  and `--protocol text` on the disk medium. Nothing here suggests that their
  order changes; the next full CI run on master will show it.

## Compacted segments (2026-12-12)

ADR 0040 compacts every closed segment but the newest into a columnar
`.col`. Disk is one of the four columns above, and the one compaction
exists for, so its effect is recorded here; the full method and the
per-segment rows are in ADR 0040, "Measurements".

- **Bytes per sample, real data.** Prometheus v3.17.0 scraping a real
  node_exporter (641 series) every second, remote writing to gregoreo
  with compaction on (`tests/containers/test_compacted_size.py`, Podman,
  M3 Pro). Each `.col` against the `.seg` it replaced, whole files:

  | segment_size | samples per series per segment | `.seg` | `.col` | ratio |
  |---|---|---|---|---|
  | 1 MiB | 62 to 66 | 26.00 B/sample | 2.43 B/sample | 10.7 |
  | 8 MiB | 519 to 523 | 25.11 B/sample | 1.135 B/sample | 22.1 |

  The ratio grows with samples per series per block; the 64 MiB default
  (about 4,000) was not measured (about 70 minutes a segment at this rate).
- **The writer's cost per roll**, `python -m bench compaction` over the
  8 MiB segments: 13 to 14 synced `.col` records, 33 to 41 ms of
  `F_FULLFSYNC` per segment at the 64 KiB record target, spread over
  slices of at most four records between batches. 16 KiB doubles it, 4 KiB
  makes it about eight times, so 64 KiB stays.
- **The stack node compacts, as `ingest` does.**
  `bench/stack_node.py` passes `disk_compactor` to `serve`, as `python -m
  gregoreo ingest` does, so the benchmarked gregoreo is the one shipped:
  its spawned builder, the writer's `.col` syncs, and the disk they save.
  And the meter (`bench/stack.py`, `_Meter`) now counts each measured
  process's whole tree, CPU and RSS, so the builder child (and
  multiprocessing's resource tracker) is in gregoreo's columns, not
  missing from them. Live children by their own times; reaped ones by the
  parent's children times, which psutil reports as 0 on macOS, so there a
  child that exits inside the window undercounts. The quick preset writes
  only about 0.65 MB, which never rolls at the default 64 MiB, so its
  disk column stays all `.seg` until a run long enough to fill three
  default segments. The CI run on master at `b8cd80e` (STACK.md as
  published by `b1f7113`) is the first with the compactor; it wrote at
  most 123.5 MiB per configuration, so no run closed more than one 64 MiB
  segment, the hot tail kept it as WAL, and nothing was compacted: its
  disk and CPU columns hold the compactor's cost when idle, not a
  compaction's.

## Where ingest's CPU goes (2026-12-13)

The stack run at `b8cd80e` (STACK.md as published by `b1f7113`) splits
gregoreo's CPU in two. At N=100,000 series and K=100 checks, alerting adds
64.7 millicores to gregoreo against vmalert's 79.7 on VictoriaMetrics: the
checks in the write path cost less than a poller. The gap between the
stacks is ingest: gregoreo stores the same input at 251 millicores with no
checks (K=0), VictoriaMetrics at 11.2. So the question was where ingest's
CPU goes.

**How it was measured.** `python -m bench.ingest_profile` (defaults: 20,000
series of 4 labels, 10 scrapes, 2,000 series per request, so 100 remote
write requests and 200,000 samples). It encodes the bodies as Prometheus
does (protobuf in snappy, `bench/remote_write_client.py`), then under
cProfile does what `ingest`'s handler does with each, minus HTTP:
`decode_write_request`, then `append_batch` on a store over a `DiskMedium`
in a temporary directory, with no checks. The store's clock is set past
every scrape: with the wall clock the samples, stamped in 2027, would be
refused as from the future, and a refusal is cheaper than a write (that
mistake makes decoding look like 91% and protobuf like 85%). Apple M3 Pro,
36 GiB, macOS, Python 3.14.5; 12.8 s wall under the profiler.

| part (cumulative, so they overlap) | share of profiled time |
|---|---|
| `decode_write_request`, whole | 67.4% |
| of it, the protobuf decoded by hand (`remote_write.decode`) | 62.4% |
| of it, snappy (`snappy.decompress`) | 2.7% |
| of it, label normalization (`to_samples`) | 2.3% |
| `append_batch` (series, WAL encoding, sync, registry) | 35.3% |

The top of the profile by own time is the protobuf decoder's small
functions: `varint` (6.2 million calls), `_label`, `_time_series`,
`length_delimited`, `_take`, `field`, `at_end`.

**cProfile's caveat.** It adds a fixed cost to every Python call, so code
made of many small calls looks heavier than it is, and the hand-written
decoder is exactly that. Its attribution is not exact either: decode and
`append_batch`, which never call each other, sum to 103%. The shares are a
map of where the calls go, within a few percent, not a stopwatch.

**Conclusion.** Alerting is not where gregoreo loses to the Go stack;
ingest is, and about two thirds of ingest is decoding remote write, nearly
all of it the protobuf decoded by hand in Python. Snappy and the label
rules are small. Options, none taken here (ADR 0022: the Python version is
the readable reference, not the fast one):

- **A label cache keyed by the raw label bytes.** A series resent every
  scrape has the same bytes each time, so its labels would be decoded once
  and looked up after, as the text parser's cache already does for its
  lines.
- **Remote write 2.0's symbol table.** Each label string is sent once per
  request and referenced by number, so far fewer strings are decoded.
  gregoreo answers 2.0 with 415 today (ADR 0033).
- **A decoder in Rust** (ADR 0036), where a varint is a few instructions,
  not a Python call.

**The same samples through the ingest port (2026-12-24).** The module now sends them
through the port as well (ADR [0079](0079-the-ingest-port-is-a-stream-of-facts.md)) and
prints counts, no times. In frames of 2,000 samples, the first scrape, with labels, is
88.53 bytes per sample into `ingest`, and the others, by series id, 12.01, with two
receives, one send and one sync per frame. There is no protobuf and no snappy on that
way. The whole table is in ADR 0079, "Measured through the port".

## The mixed workload's rules change (2026-12-13)

`n_of_m` is gone (ADR [0043](0043-one-check-type.md)), so the 15% of the
mixed workload's rules that were 3-of-5 checks (`bench/rules.py`) are
now `threshold` checks with `debounce=Samples(3)`: they fire on the
third sample in a row above the threshold and resolve on the first one
at or below it. On the vmalert side they were MetricsQL's
`count_gt_over_time` over 5 scrapes; they are now `expr > t` with `for`
of 2 scrapes (`(n - 1) * scrape`, since gregoreo counts the sample that
opens the wait, `bench/stack.py`). Both sides evaluate a different rule
than before, and the plain instant selector is cheaper for
VictoriaMetrics than the `count_gt_over_time` range function was. So
stack charts and numbers from before and after this change are not
directly comparable; the numbers in this ADR were all measured before
it.

## The gateway in the benchmarks (2026-12-24)

HTTP moves out of `ingest` into the `gateway` (ADR [0080](0080-the-gateway.md)). What this ADR
calls "gregoreo's one process" is then two.

- **`bench stack` starts both and counts both.** `ingest` is `bench/stack_node.py`, which
  listens on a Unix socket, and the gateway is `python -m gregoreo gateway` itself. CPU and
  memory are each process' tree, in `ingest_*` and `gateway_*` columns, and the report's totals
  are their sums, as for VictoriaMetrics + vmalert. Options were counting `ingest` alone (the
  process that is compared with a TSDB, but then the decoding of the requests, a large part
  of the CPU, is paid by nobody) or both (this): what is replaced is a whole stack, so a whole stack
  is counted. Cost: runs from before and after do not compare. A run from before, with its
  `gregoreo_*` columns, can still be rendered.
- **`bench.ingest_profile` follows a request through both**, in one process and without the
  socket: the gateway's decoder and frames, then `ingest`'s. The shares of the table above
  are of the way before the gateway, and of label rules applied to every sample; now most
  samples come by id. Like all shares of time they are internal (ADR
  [0046](0046-measure-what-transfers.md)), so no new table is published.

## Amended 2026-12-25: gregoreo's latency ends at the decision

`ingest` sends nothing (ADR [0032](0032-serve-and-query-are-separate-processes.md)), so there is no
notifier whose call ends the wait. `bench stack` now ends it when a projection beside the checks sees the
decision's record, synced in the WAL. That is before the audit's sync, which came before the
notifier's call, so the wait is shorter by one synced append. Options were a reporting client in
the benchmark (the end of the wait would then hold the client's own time) or this. Cost: latencies
from before and after do not compare.
