# 41. The codec corpus: `.col` against VictoriaMetrics on the same real samples

- Status: Accepted
- Date: 2026-12-13
- Refines: [0040](0040-compacted-segments.md) (its Measurements: the
  comparison with VictoriaMetrics is now on the same samples, not against
  published figures)

## Context

ADR 0040 measured 1.135 bytes a sample for a `.col`, on a node_exporter
scraped every second, and set that beside the 1 to 2 bytes a sample that
Prometheus and VictoriaMetrics publish. Two things kept that from
answering "is the codec good?":

- **Different samples.** A published figure comes from another workload.
  Bytes per sample depend on the data (round counters compress to almost
  nothing, full-precision gauges do not), so two numbers from two
  workloads compare nothing.
- **One data shape.** A 1 s scrape is the easy case: regular timestamps
  and slowly moving values. The usual production interval is 15 s.

The question decides what comes next: whether to work on the codec below
about a byte a sample (a format version 2 with a per-block exception list,
or ALP or Chimp for floats) before cold storage. The figure that counts is
the `.col`'s size, the format cold storage will keep for years; the whole
footprint on disk (the hot tail kept as `.seg`) is a different question,
answered by `bench stack`.

## Decision

### A corpus and a replay (approach B)

Real samples are recorded once, kept in the repo, and replayed into both
databases through the same input path (Prometheus remote write 1.0, ADR
0033). Both sides get exactly the same samples, every time.

| option | for | against |
|---|---|---|
| **A. Live side by side**: one Prometheus remote-writes to gregoreo and VictoriaMetrics at once | no file to keep; the real sending path, retries included | the two can see different windows (one starts later, one refuses a request); every run needs hours of wall clock (17 h for 4,096 samples a series at 15 s); a codec change can't be measured on yesterday's input |
| **B. A corpus and a replay** (this) | the same samples on both sides by construction; repeatable in minutes; a codec change shows as a changed number; the Rust port gets the same input | a file to keep and document (about 3 MB each); a replay is not Prometheus' own sending (its batching and retries happen once, at collection) |
| C. Published figures (ADR 0040 before this) | free | different samples: compares workloads, not codecs |

Costs of B, accepted: the collection takes as long as the data it holds
(75 minutes at 1 s, 17.5 hours at 15 s), once. The replay re-batches the
samples (one scrape per request, not Prometheus' queue), which does not
change what a `.col` holds: the builder groups samples by series whatever
requests they came in.

### Two corpora, committed to the repo

Decided: **the corpora live in the repo**, under
[`bench/corpus/`](../../bench/corpus/README.md). They need no network and
no extra tools, every clone and every CI run has them, and the Rust port
reads the same files. Each is about 3 MB (zstd), far below the 15 to 40
MB first estimated.

- `node-15s.jsonl.zst`: node_exporter scraped every 15 s, 641 series,
  4,200 samples each.
- `node-1s.jsonl.zst`: the same exporter every 1 s, 641 series, 4,496
  samples each: ADR 0040's data shape, for continuity.

Both recorded long enough for every series to pass 4,096 samples
(`MAX_BLOCK_SAMPLES`, one full block). Pinned images (by version and
digest): Prometheus v3.17.0, node_exporter v1.13.1, VictoriaMetrics
v1.158.0; the digests are in each file's `meta` and in
[`bench/corpus/README.md`](../../bench/corpus/README.md).

**The 15 s corpus has two gaps in every series.** The recording machine
slept twice: every series has one step of 2,294.5 s and one of 954.5 s
(1,282 entries in `meta.gaps`). The count is still complete, 4,200 a
series, because the collector times its duration on a monotonic clock that
stops while the machine sleeps. The gaps are kept: a gap is real data (a
restarted Prometheus leaves one), both databases get the same gaps, and
each costs a codec two irregular delta-of-delta steps per series among
4,200 regular ones. Checked after the recording: 0 duplicates, no series
starting late or ending early, the same two gap lengths in all 641 series,
0 NaN and 0 stale markers in either corpus.

**Anonymized before commit.** A capture from a personal machine tells its
hardware and when it ran: host name, kernel build, firmware and vendor
strings, MAC addresses, an ephemeral port in `instance`, and, through the
timestamps and the sleep gaps' positions, when the machine was awake.
`python -m bench corpus anonymize` (`bench/corpus_anonymize.py`) replaced
those labels with constants (`redacted`, `node`, `node-exporter:9100`, a
locally administered MAC), moved every timestamp by one constant so the
first sample is at 2026-01-01T00:00:00Z, and moved the values of the four
wall-clock series (`node_time_seconds`, `node_boot_time_seconds`,
`process_start_time_seconds`, `go_memstats_last_gc_time_seconds`) by the
same offset in seconds. The committed corpora got that offset as a binary
float add, which gave `process_start_time_seconds` digits its raw values
never had ("Measurements"); the anonymizer now adds in decimal, so a value
keeps its number of decimals, and the committed corpora are kept as they
are (the raw captures are gone).

- Options were keeping the raw capture (it identifies the machine and its
  owner's hours), hashing the labels (a MAC or a kernel string is guessed
  from a short list, so a hash hides nothing) or constants (this, which
  carry no information; `anonymize` refuses to merge two series that
  differed only in such a label).
- What stays exact: every sample count, every timestamp delta (the gaps'
  lengths too) and every other value, bit for bit.
- The cost: the four shifted series' float bits differ from a raw capture,
  so they compress a little differently. Both databases get the same
  shifted values, so the comparison is unaffected; an absolute figure can
  differ slightly from a raw capture of the same machine.

### The format: JSON lines in one zstd frame, values as bit patterns

One zstd frame of UTF-8 JSON lines: a header `{"corpus": 1, "meta": {...}}`,
then one line per series with its sorted labels, its timestamps (int64
milliseconds, strictly increasing) and its values as float64 bit patterns
in 16 lowercase hex digits. The full rules a reader must enforce, and the
digest's byte layout, are in `bench/corpus.py`'s docstring. One series
line, pretty-printed:

```json
{
  "labels": {
    "__name__": "up",
    "instance": "node-exporter:9100",
    "job": "node"
  },
  "t": [
    1767225600000,
    1767225615000
  ],
  "v": [
    "3ff0000000000000",
    "3ff0000000000000"
  ]
}
```

- **Bit patterns, not JSON numbers:** Prometheus' stale marker is a NaN
  with one exact payload, JSON has no NaN, and a decimal float can lose a
  NaN payload or the sign of -0.0. A comparison that quietly rewrote its
  input would measure the wrong thing.
- **Options for the container:** JSON lines in zstd (this: readable with
  the standard library alone, by the Rust port with two common crates, and
  by a human with `zstd -dc | head`; hex doubles the value bytes before
  zstd, which takes most of it back); a binary layout (smaller and faster,
  but a second format to specify, port and fuzz); gregoreo's WAL or `.col`
  (rejected: the codec under test would read its own output format, and a
  codec bug could hide in the corpus).
- **`corpus_digest`:** a sha256 over a canonical byte layout of the
  samples, `meta` left out. Two readers in two languages show they read
  the same corpus by computing the same digest; `bench/corpus/README.md`
  records each corpus' digest.
- The reader refuses every deviation (`CorpusError`), the writer refuses
  what the reader would, and the reader is fuzzed, as every decoder
  (ADR 0024).

### The replay shift

Replayed at their recorded times, the samples would be as old as the
collection (and the committed ones are dated 2026-01-01): gregoreo's TTL
counts from the wall clock and would refuse them, and VictoriaMetrics'
retention would drop them. So `corpus_compare.shift` moves every timestamp
by **one constant**, so the newest sample lands a minute before `now`.

- One constant keeps every delta and delta-of-delta exactly; values are not
  touched. Rejected: re-stamping each scrape at replay time (the deltas
  would become the replay's jitter, another input).
- **`now` is the wall clock floored to the hour**, the same value for both
  databases, recorded in the report with where the newest sample landed.
  Options were the corpus' own end plus a minute (byte-repeatable, but
  gregoreo's TTL runs on the wall clock and refused those samples with
  400s, reproduced), the exact clock at each call (the two sides would be
  shifted by different constants and nothing would repeat), or the hour
  (this). Runs within one hour are byte-repeatable; between hours the
  `.col` total can drift by a few bytes, because absolute timestamps sit in
  headers and varints.
- **The month rule:** VictoriaMetrics partitions by UTC month, and a window
  across a month's start would be stored as two partitions merged
  separately, another number. Such a window moves back to end a minute
  before that month's start; a corpus too long for one month is refused.

### The denominator: the samples sent, on both sides

Both headlines are storage bytes divided by the **corpus' sample count**,
what it costs to keep this input.

- gregoreo must hold every corpus sample: the run fails unless the `.col`
  indexes count exactly the corpus' samples, since a sample lost on the way
  in (TTL, strict order, a lost request) would make the bytes per sample
  look better.
- VictoriaMetrics' own `vm_rows` is printed beside it (`VM rows vs sent`),
  not used as the divisor: a row dropped or merged would otherwise make it
  look cheaper. Its sizing guide divides by `vm_rows`; on these corpora
  the two are equal, so the choice changes no figure today.
- Stale markers and NaNs are samples too, in every count, and the report
  counts them separately so a reader can see whether they flatter a codec.
  Both committed corpora have none.

### gregoreo's two figures, and the sweep over samples per series per segment

- **blocks:** the `COL_BLOCK` records' payloads, the codec's output alone.
- **`.col`:** the whole files, codec plus head, streams, index and every
  record's header: per-segment overhead included.

A block holds one series' samples within one segment, at most
`MAX_BLOCK_SAMPLES` (4,096). How many it gets depends on how many series
share a segment: 641 series in a 64 MiB segment get about 4,000 each, a
tenant with 100,000 series about 26. VictoriaMetrics' blocks are not
bounded by a segment (it merges parts over time), so comparing at 641
series alone would flatter gregoreo. Decided: **the sweep is kept**. Each
corpus is replayed into gregoreo at four segment sizes (`segment_size_for`:
target × series × 25 bytes, a `.seg` sample entry's fixed size), aiming at
**26, 64, 512 and 4,096** samples per series per segment, the default 64
MiB at roughly 100k, 40k, 5k and 641 series. The sweep varies the segment
size only: duplicating series to reach 100k would be invented data. The
report shows the **measured** average (samples over the (segment, series)
pairs that hold any), never the target as if it were measured.
VictoriaMetrics gets the whole corpus once: its size does not depend on
gregoreo's segment size.

**The headline is the full segments.** Every segment but the last is cut
by the segment size; the last is cut by the corpus' end, and holds fewer
samples a series (at the 4,096 target, 112 or 408 of a corpus' 4,200 or
4,496). Its small blocks would pass for the target's, so the report heads
with the full segments, each figure over its own samples, and gives the
all-segments figures beside them; gregoreo must still hold every corpus
sample over all segments. Options were cutting each corpus to a multiple
of each target (four corpora from one) or dropping the last segment's
samples (the denominator check would no longer hold); the cut at
measurement (this) needs neither. With a single segment the row says
there is no full one, rather than present a remainder as one.

### How each side is measured

- **gregoreo, in process:** a fresh store on a `DiskMedium` with no checks
  and the compactor off, served by the production HTTP ingest (`serve`);
  every request POSTed in time order; then a `.col` built for every segment
  on disk, the active one included, by `compacted.build_from_path`, the
  function the Compactor's child calls. The hot-tail rule (the newest
  closed segment stays a `.seg`) does not apply: the question is the
  codec. The TTL is twice the corpus' span plus a day, so retention
  deletes nothing during the replay. The replay runs **with the normal
  syncs**: they cost about 10% of the replay's time (measured: 134 to 146 s
  per target on a 4.08 M-sample synthetic corpus), so a seam to turn
  fsync off was not worth adding; what is measured is bytes, not speed.
- **VictoriaMetrics, in a container:** single node v1.158.0, pinned by
  digest, flags `-retentionPeriod=100y` and nothing else. Its default
  retention (one month) could drop samples of a window the month rule
  moved back; retention is not what is measured, so it is made not to
  apply. No deduplication (`-dedup.minScrapeInterval` unset, the default).
  The same request bodies, then `/internal/force_flush` (and a wait for
  `vm_pending_rows` 0), `/internal/force_merge` (and a wait until a merge
  was seen or 10 s passed with none, `vm_active_merges` is 0, and the size
  held for 5 s), then `/metrics`. The headline is
  `sum(vm_data_size_bytes{type=~"storage/.*"})` over the samples sent;
  `indexdb` (the series index) is a separate column, the counterpart of a
  `.col`'s definitions stream rather than of its blocks.
- **VictoriaMetrics, read back:** after its size is read, every sample is
  exported again (`/api/v1/export`, JSON lines, the whole replayed
  window), matched to its corpus series by the full label set and to its
  sample by exact timestamp (the replay's shift undone for the report),
  and compared as float64 bits. gregoreo's `.col` needs no such check: its
  builder decodes what it wrote and refuses a block that does not give back
  every bit (ADR 0040). The export is exact for every finite value: its
  template writes a float with Go's `strconv.AppendFloat(f, 'f', -1, 64)`,
  the shortest decimal that parses back to the same float64 (an integral
  value as an integer). Two things it cannot show are counted apart as
  unchecked: a NaN's payload (every NaN is written `null`, so a stale
  marker and a plain NaN look the same) and the sign of -0.0 (written
  `0`). The committed corpora hold neither. Options were the native
  export (bit-exact, but VictoriaMetrics' own block format, which its docs
  say may change between releases: a decoder of ours to keep in step) or
  `query_range` (resamples to a step: not a read-back). Bitwise, not with
  a tolerance: the question is lossless or not, and the largest absolute
  and relative differences are reported for the size of any loss. It adds
  about 2.5 s per corpus.
- **Not asserted:** no ratio between the two, and no bit-exactness of
  VictoriaMetrics. Its numbers depend on its version, and this measures,
  it does not gate. The nightly test asserts only that every sample sent
  comes back, compared or counted missing.

### Where it runs, and how to regenerate a corpus

- By hand: `uv run python -m bench corpus compare bench/corpus/node-15s.jsonl.zst`
  (Podman or Docker for VictoriaMetrics). It writes `CORPUS.md` and
  `corpus.json` under `bench/results/<UTC time>/`.
- Nightly (`.github/workflows/nightly.yml`, job `codec-corpus`):
  `tests/containers/test_codec_corpus.py` runs the full four-target sweep
  on both corpora and asserts only that both sides hold every sample; the
  reports are kept as a CI artifact. Timeout 90 minutes: about 20 minutes
  of replay plus VictoriaMetrics' waits on a Mac, a CI runner perhaps
  twice as slow. Where CI requires a runtime, a missing corpus fails the
  job rather than skipping it.
- **Regenerate** (only when the data shape should change, since a new
  corpus resets every comparison made on the old one):

      uv run python -m bench corpus collect --interval 15 --duration 1050m --out raw-15s.jsonl.zst
      uv run python -m bench corpus anonymize raw-15s.jsonl.zst bench/corpus/node-15s.jsonl.zst

  `collect` runs the pinned Prometheus and node_exporter in containers and
  records Prometheus' remote write with a decoder of its own (protobuf and
  cramjam, not gregoreo's: what is measured must not be decoded by the
  hands that encode it). It fails on a dead exporter, a killed flush or a
  refused request, and writes `duplicates`, `gaps` and `ragged_edges` into
  `meta`. Then record the new digest in `bench/corpus/README.md`, and check
  the counts (every series past 4,096 samples) before committing. Keep the
  raw capture out of the repo.

## Measurements

`python -m bench corpus compare` on both committed corpora, 2026-12-13,
Podman 5.5.2 on an Apple M3 Pro, macOS 26.6.2, `now` 2026-12-13T16:00:00Z
for both. Both sides held every sample sent (`vm_rows` equals the corpus'
count, and so do the `.col` indexes). B/sample is bytes over the samples
sent; the full-segment figures divide by the full segments' own samples.

**node-15s** (641 series, 2,692,200 samples, 15 s):

| target | full segments: samples/series | blocks B/sample | `.col` B/sample | all segments: samples/series | blocks | `.col` |
|---|---|---|---|---|---|---|
| 26 | 26.0 (161 of 162) | 3.030 | 5.254 | 25.9 | 3.033 | 5.265 |
| 64 | 63.9 (65 of 66) | 2.075 | 2.867 | 63.6 | 2.079 | 2.877 |
| 512 | 511.5 (8 of 9) | 1.219 | 1.307 | 466.7 | 1.232 | 1.329 |
| 4096 | 4,088.0 (1 of 2) | 1.043 | **1.050** | 2,100.0 | 1.061 | 1.079 |
| **VictoriaMetrics** | | | storage **0.459**, with indexdb 0.498 | | | |

**node-1s** (641 series, 2,881,936 samples, 1 s):

| target | full segments: samples/series | blocks B/sample | `.col` B/sample | all segments: samples/series | blocks | `.col` |
|---|---|---|---|---|---|---|
| 26 | 26.0 (173 of 174) | 2.937 | 5.194 | 25.8 | 2.943 | 5.216 |
| 64 | 63.9 (70 of 71) | 2.012 | 2.810 | 63.3 | 2.019 | 2.825 |
| 512 | 511.5 (8 of 9) | 1.142 | 1.229 | 499.6 | 1.152 | 1.242 |
| 4096 | 4,088.0 (1 of 2) | 0.940 | **0.947** | 2,248.0 | 0.969 | 0.986 |
| **VictoriaMetrics** | | | storage **0.407**, with indexdb 0.425 | | | |

**Read back from VictoriaMetrics:**

| corpus | compared | values that differ: all | outside the shifted series | in the shifted series (of which `process_start_time_seconds`) | largest difference, absolute / relative | missing, extra, moved timestamps | read-back time |
|---|---|---|---|---|---|---|---|
| node-15s | 2,692,200 | 54,237 (2.01%) | **43,660 (1.62%)** | 10,577 (4,200) | 2.38e-06 / 9.98e-13 | 0, 0, 0 | 2.4 s |
| node-1s | 2,881,936 | 54,491 (1.89%) | **43,232 (1.50%)** | 11,259 (4,496) | 2.38e-06 / 9.97e-13 | 0, 0, 0 | 2.6 s |

"The shifted series" are the wall-clock series whose values the
anonymization moved (`WALL_CLOCK_SECONDS` in `bench/corpus_anonymize.py`,
the one list both modules use): `node_time_seconds`,
`node_boot_time_seconds`, `process_start_time_seconds` and
`go_memstats_last_gc_time_seconds`. The report counts their differences
apart, because a shift can put digits into a value that the database is
then blamed for dropping.

Examples (node-1s; corpus value, then what VictoriaMetrics gave back):

| series | corpus bits | VictoriaMetrics bits | corpus value | VictoriaMetrics value |
|---|---|---|---|---|
| `go_memstats_last_gc_time_seconds` | `41da556e404106f5` | `41da556e404106f7` | 1767225601.0160496 | 1767225601.01605 |
| `go_memstats_last_gc_time_seconds` | `41da556e40c074ec` | `41da556e40c074eb` | 1767225603.0071363 | 1767225603.007136 |
| `go_memstats_last_gc_time_seconds` | `41da556e4100fa88` | `41da556e4100fa83` | 1767225604.0152912 | 1767225604.01529 |

Outside the shifted series, the values that differ are in series whose
values carry many significant digits: accumulated seconds counters
(`node_schedstat_*_seconds_total`, 31,583 and 31,801 of the differences;
`node_pressure_*`, `node_disk_*_time_seconds_total`) and every sample of
`node_timex_frequency_adjustment_ratio`. Each comes back as the nearest
value with fewer decimal digits (17 significant digits become 15 or 16 in
the examples). Timestamps all came back exactly; no sample is missing or
extra.

Of the shifted series, `node_boot_time_seconds` comes back bit for bit.
`node_time_seconds` and `go_memstats_last_gc_time_seconds` differ in about
three quarters of their samples (6,377 and 6,763 differences
together); their raw values carry nanoseconds, so a raw capture has the
same long values and these differences are most likely VictoriaMetrics'
own. `process_start_time_seconds` differs in **every** sample, and that is
most likely the committed corpora's doing: its raw value has at most three
decimals (the boot time in milliseconds plus jiffies), and the
anonymization added the offset in binary float, which gave values such as
1767225592.5640001; the exact decimal sum, 1767225592.564, would very
likely have been stored exactly. The anonymizer now shifts in decimal
(`_shift_value`), so a future corpus keeps short decimals short; the
committed corpora are not re-anonymized, since the raw captures are gone
and the error cannot be undone exactly.

- **gregoreo stores about 2.3 times VictoriaMetrics' bytes on the same
  samples, but the two are not the same kind of storage.** At full blocks
  the `.col` is 1.050 against 0.459 at 15 s and 0.947 against 0.407 at 1 s
  (2.1 and 2.2 times VictoriaMetrics with indexdb). gregoreo's `.col` gives
  back every bit; VictoriaMetrics gave back 43,660 (1.62%) and 43,232
  (1.50%) of the samples outside the shifted series changed, at most about
  one part in 10^12, and most likely about 6,400 to 6,800 more in the
  shifted series. So the figure compares **lossless storage with lossy
  storage**, and holds with that qualifier only: how much of
  VictoriaMetrics' advantage the rounding buys is not measured. The
  verdict stands on the series no anonymization touched.
- **Why VictoriaMetrics' codec is smaller is not measured.** The split that
  would tell is timestamp bytes against value bytes on each side: gregoreo
  could report its block streams apart, VictoriaMetrics reports neither
  (its parts keep timestamps and values in separate files, which a later
  measurement could size). Rounding, timestamp encoding and value encoding
  are all candidates; none is shown.
- **ADR 0040's target of 1 to 2 bytes a sample** (taken from published
  figures) holds for gregoreo; VictoriaMetrics on the same input stores
  under half a byte, with the loss above.
- **Where per-block overhead dominates: below a few hundred samples per
  series per segment.** Full-segment blocks-only bytes per sample nearly
  triple from full blocks to 26 a series (1.043 to 3.030 at 15 s): each
  block pays the first, undeltaed timestamp and value, its 12-byte head and
  a zstd frame over few samples. At 512 the blocks cost 17% (15 s) and 21%
  (1 s) more than full ones, at 64 twice, at 26 three times. The whole
  `.col` adds the per-segment head, streams and index: 0.01 B/sample at a
  full segment, 0.09 at 512, 0.8 at 64 and 2.2 at 26. A tenant with 40,000
  to 100,000 series in a 64 MiB segment pays 2.7 to 5 times the `.col`
  bytes per sample of a small one, while VictoriaMetrics, which merges
  parts across time, does not.
- **15 s costs more than 1 s**, by about 11% (1.043 against 0.940
  blocks), likely because a counter moves further, and less regularly,
  between two scrapes 15 s apart, so its value deltas are larger (not
  measured per series). Not the timestamps: both corpora have millisecond
  jitter, with 77% (15 s) and 78% (1 s) of timestamp delta-of-deltas
  non-zero, and the 15 s corpus' two gaps are two irregular steps per
  series among 4,088.
- **What this decides, and what it does not.** Two levers are measured:
  the codec (2.3 times VictoriaMetrics at full blocks, lossless against
  lossy) and the block length (up to 3 times more at small tenants'
  segment shares). Merging `.col` files across segments into longer blocks
  addresses the second, a format version 2 codec the first; which comes
  first is decided on these numbers, outside this ADR. One run of each
  corpus, one host; VictoriaMetrics' figures are for v1.158.0.

## Consequences

- **Every codec change has a fixed benchmark**: two committed corpora and
  one command, on the same samples as VictoriaMetrics.
- **The Rust port reads the same files**, as its codec's input and as the
  shared input of the Rust-against-Python differential tests, and proves
  it read them with `corpus_digest`.
- **About 5.6 MB of binary in the repo**, replaced only by a new
  recording.
- **A nightly job of up to 90 minutes** with a container runtime.
- **The comparison is lossless against lossy**: every report reads
  VictoriaMetrics' samples back and says how many came back changed, and
  a size figure is quoted with that qualifier.
- **The figures are for node_exporter only**: one exporter's mix of
  counters and gauges. Another workload may compress differently.
