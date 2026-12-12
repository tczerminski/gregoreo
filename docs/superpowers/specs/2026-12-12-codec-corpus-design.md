# Codec corpus: `.col` against VictoriaMetrics on the same samples

Status: approved by the user (2026-12-12). Corpus committed to the repo; the sweep is kept.

## Intent

ADR 0040 measured 1.135 bytes a sample for a `.col`. The data came from a
node_exporter scraped every second, which is easy data, and the comparison
used numbers VictoriaMetrics and Prometheus publish, not the same samples.
The user wants to know whether gregoreo's codec is good. **The `.col`
size is what counts** (user, 2026-12-12). The whole footprint on disk is
not the question here: the hot tail (the active segment and the newest
closed one, kept as `.seg`) is a different topic. The answer decides
whether to work on the codec below about 1 byte a sample (a v2 format with
a per-block exception list, ALP or Chimp for floats) before cold storage.

The user chose **approach B: a corpus and a replay**. Real data is
collected once, long enough, and kept. The test feeds exactly those
samples to gregoreo and to VictoriaMetrics, and compares bytes per sample.
The corpus then serves every later codec change as a fixed benchmark.

## Goals

- **The same samples on both sides**, through the same input path:
  Prometheus remote write 1.0 (ADR 0014, and the user's rule that
  performance means the total footprint over the same input path).
- **Two real data shapes:** node_exporter scraped every **15 s** (the usual
  production interval) and every **1 s** (ADR 0040's run, for continuity).
- **gregoreo's number** is the `.col` files' bytes per sample. Each file is
  built by the production builder (`compacted.build_from_path`) from
  segments that gregoreo's own ingest path wrote. Two figures: blocks only
  (the codec), and the whole `.col` (codec plus head, streams and index).
- **VictoriaMetrics' number:** its storage bytes per sample, after
  `/internal/force_flush` and `/internal/force_merge`. That is
  `sum(vm_data_size_bytes{type=~"storage/.*"}) / sum(vm_rows{type=~"storage/.*"})`,
  the formula VictoriaMetrics' own sizing guide uses. `indexdb` is reported
  beside it, not in the headline: the counterpart of a `.col`'s definitions
  stream, not of its blocks.
- **Repeatable in minutes, and deterministic.** The corpus is fixed and the
  images are pinned by digest, so a codec change shows up as a changed
  number.

## The sweep over samples per series per block (proposal, see "For the user")

A `.col` compresses each series within one segment. A block holds at most
`MAX_BLOCK_SAMPLES` = 4096 samples, and at most as many as the series has in
that segment. How many it has depends on the number of series sharing the
segment. With node_exporter's 641 series, a 64 MiB segment gives each
series about 4,000 samples. A tenant with 100,000 series gets about 26 per
segment. ADR 0040's own 1 MiB run (62 to 66 samples per series) was
already 2.4 bytes a sample against 1.1 at 8 MiB.

VictoriaMetrics merges parts over time, so its blocks are not bounded by a
segment. Comparing only at 641 series would flatter gregoreo.

The comparison therefore varies **samples per series per segment**. From
the same corpus, gregoreo's ingest runs at several segment sizes, chosen so
that a series gets about **26, 64, 512 and 4096** samples per segment. That
is the same as running the default 64 MiB segment with roughly 100k,
40k, 5k and 641 series. VictoriaMetrics gets the whole corpus once.

The report shows where the per-block overhead (the first, undeltaed
timestamp and value, the zstd frame) starts to dominate. That is the input
for a later decision, outside this work: merging `.col` files across
segments into longer blocks (as Prometheus' compaction levels do), perhaps
together with cold storage.

## Non-goals

- The whole footprint, including the hot tail, and RSS or CPU. `bench
  stack` covers those.
- Changing the codec. This work measures. A v2 is decided afterwards, on
  these numbers.
- Asserting a ratio against VictoriaMetrics. Its number depends on its
  version.

## Anti-goals

- **Comparing different sample sets**, for example a live run where the
  two systems saw different windows.
- **Losing bits.** The corpus must be bit-exact, including NaN payloads.
  Prometheus' stale marker is a specific NaN, and a stale marker that
  turned into a plain NaN would change what is measured.
- **A corpus that only gregoreo can read.** It must not depend on the
  `.col` or WAL formats. It is input for any codec, the future Rust
  version included.

## Design

1. **Collection** happens once, by hand, as `python -m bench corpus
   collect`.
   - It runs pinned Prometheus and node_exporter containers (the images
     `tests/containers/conftest.py` already pins).
   - Prometheus remote-writes to a small recorder in `bench/`. The
     recorder decodes with the official `protobuf` package and cramjam, not
     with gregoreo's decoder: what is measured must not be decoded by the
     same hands that encode it (bench/remote_write_client.py's rule).
   - It runs long enough for every series to reach at least 4096 samples:
     about 70 minutes at 1 s and about 17 hours at 15 s.
   - Prometheus' own sending and retries happen during collection only.
     After that, the corpus is the fixed truth.
2. **The corpus format** is neutral and documented. One file per interval,
   zstd-compressed, one record per series: the labels, the timestamps as
   int64 milliseconds, and the values as IEEE-754 bit patterns. The
   builder picks the exact layout (for example JSON lines with hex values,
   or a small binary). Requirements: bit-exact values, readable with
   nothing but the stdlib, and a version field.
3. **Replay** for each interval:
   - Encode the corpus into remote write requests with
     `bench/remote_write_client.py`, in time order.
   - Send them to a fresh gregoreo `serve`, once per swept segment size.
     After the last request, force a roll so that every corpus sample sits
     in a closed segment, and build each closed segment's `.col` with
     `compacted.build_from_path`, the Compactor's own function. The hot
     tail rule does not apply here, because the question is the codec.
   - Send the same requests to a fresh, pinned VictoriaMetrics single node,
     then call force_flush and force_merge, and read `/metrics`.
   - Check that both sides hold every sample:
     - **gregoreo:** the samples counted in the `.col` indexes equal the
       corpus's count.
     - **VictoriaMetrics:** `vm_rows` for storage equals the corpus's count.
       If they differ, that is reported, not hidden. For example,
       VictoriaMetrics deduplicates nothing by default, but stale markers
       may be stored differently.
4. **Report**: a table per interval, printed and written to
   `bench/results/`. Rows are samples per series per segment, plus
   VictoriaMetrics' row. Columns are bytes per sample for blocks and for
   the whole `.col`, plus VictoriaMetrics' storage and its storage with
   indexdb.
5. **Where it runs**:
   - `python -m bench corpus compare` runs it by hand.
   - A `containers`-marked test runs the same replay nightly. It asserts
     only that both sides hold every sample.
   - gregoreo's half needs no container. A default-suite test could later
     pin gregoreo's bytes per sample on the corpus as a ratchet (fail if
     worse). That is the builder's call and depends on where the corpus
     lives.
6. **Docs**:
   - The results go into ADR 0040's Measurements section, replacing
     "published figures" with same-sample figures.
   - A short ADR records the corpus: why a corpus and a replay, its
     format, where it lives, and how to regenerate it.
   - The glossary gets "corpus" and "samples per series per segment".
   - gotchas.md gets anything surprising found along the way.

## Constraints

- **Dependencies:** `bench` and `dev` groups only (protobuf, cramjam,
  zstd from the stdlib). gregoreo itself keeps no runtime dependencies.
- **Images:** pinned by version and digest, as in
  tests/containers/conftest.py. VictoriaMetrics single node at the newest
  release, pinned the same way.
- **Testing bar:** the user's SQLite-style bar applies to the new code:
  100% branch coverage of `bench/` code is not gated today, but the corpus
  reader and writer get round-trip and refusal tests, with a fuzz test of
  the reader.
- **The corpus file is not gregoreo state.** It is test and benchmark
  input, so the one-WAL rule doesn't apply.

## Calls made in writing this up (Claude's, correctable)

1. **What a sample is, and the denominator.** The corpus keeps exactly
   what Prometheus sent: stale markers, `up` and the scrape-health series
   included. That is real data. The report counts the corpus' NaNs and
   stale markers separately, so readers can see whether they flatter or
   punish the codec.
   - **Both sides divide by the corpus' sample count**: the bytes it costs
     to store this input. VictoriaMetrics' own `vm_rows` is printed beside
     it.
   - **gregoreo must hold every corpus sample**, or the run fails. The
     `.col` index counts must equal the corpus count. Prometheus sends each
     series in time order, so strict order refuses nothing.
2. **Series that never reach 4096 samples stay in.** Examples are series
   that start late and short-lived mounts. That is real data, and the
   sweep's figures are measured averages, so nothing in it depends on
   every series being full.
   - The two intervals are two separate collections. A gap during
     collection (a Prometheus restart) is kept as real data and noted in
     the corpus metadata.
3. **The sweep varies the segment size only.** There is no synthetic
   series multiplier, since duplicated series would be invented data. At
   about 641 series and 25 bytes a sample in a `.seg`, 26 samples a series
   needs a segment of about 420 KB. `TenantLog` accepts any positive
   size, so nothing blocks it.
   - The report gives the **measured** average of samples per series per
     segment, not the target.
   - Only the blocks-only figure is fully comparable across the sweep. The
     whole `.col` figure also carries per-segment head and stream overhead,
     which scales differently with real series counts. The report says
     this.
4. **Replay shifts every timestamp by one constant**, so the corpus ends
   just before the replay starts.
   - Without the shift, replayed samples are as old as the collection.
     gregoreo's TTL (`clock() - ttl`) would drop them, and so would
     VictoriaMetrics' retention, which is one month by default.
   - A constant shift keeps every delta, and so every delta-of-delta,
     exactly. Values aren't touched.
   - If the shifted window would cross a month boundary, it is moved back
     into one month, because VictoriaMetrics partitions by month and two
     partitions would change its number.
5. **VictoriaMetrics flags are its defaults.** There is no dedup
   (`-dedup.minScrapeInterval` unset), and `-retentionPeriod` is long
   enough to hold the shifted window. The headline uses
   VictoriaMetrics' own sizing formula, part metadata included, just as
   the whole `.col` includes its head.
6. **VictoriaMetrics single node is pinned at v1.158.0**, the same
   release as the vmagent `tests/containers/conftest.py` already pins, by
   version and digest. That ties the results to the versions already
   tested.
7. **The corpus on CI.** The corpus is in the repo, so the nightly test
   always has it. The default suite's round-trip, refusal and fuzz tests
   of the corpus reader and writer use a few-KB synthetic fixture built in
   the test. Whether the default suite also pins gregoreo's bytes per
   sample on the real corpus as a ratchet (fail if worse) is the builder's
   call, weighed against suite time.
8. **Collection runs on this Mac**, in the background: about 70 minutes
   at 1 s and about 17 hours at 15 s. GitHub's hosted runners stop a job
   after 6 hours.

## Left to the builder

The corpus layout, the recorder's shape, how a roll is forced at the end
of a replay, the exact segment sizes that give the four
samples-per-series targets, and the report's chart.

## Decided by the user (2026-12-12)

1. **The corpus is committed to the repo**, under `bench/corpus/`, about
   15 to 40 MB. It needs no network and no extra tools, and every clone
   carries it. The nightly test therefore always has it.
2. **The sweep over samples per series per segment is kept**: 26, 64,
   512 and 4096.
3. **The final whole-branch review before the PR runs on the strongest
   available model.**
4. **The Rust version will use these corpora**, both as input to its codec
   and as the shared input for Rust-vs-Python differential tests. The format
   must therefore be readable from Rust. JSON lines with zstd is (serde_json
   and the zstd crate). The reader also offers `corpus_digest`, a sha256 over
   a canonical byte layout documented in the module, and
   `bench/corpus/README.md` records each corpus' digest. Two readers in two
   languages agree when their digests agree.
