# Codec Corpus Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Measure gregoreo's `.col` bytes per sample against VictoriaMetrics on exactly the same real samples. Sweep samples per series per segment over 26, 64, 512 and 4096, from corpora of real node_exporter data committed in the repo.

**Architecture:**
- A neutral corpus file format lives in `bench/corpus.py`: zstd JSON lines with bit-exact values.
- A one-time collector records Prometheus' remote write into a corpus, in `bench/corpus_collect.py`.
- A replay sends a time-shifted corpus through remote write to gregoreo, once per swept segment size, and to VictoriaMetrics. The gregoreo side builds `.col` files with the production builder. The VictoriaMetrics side is force-flushed and force-merged. Both are then reported as bytes per corpus sample (`bench/corpus_compare.py`).

**Tech Stack:** Python 3.14, the stdlib `compression.zstd` and `json`, the `protobuf` and `cramjam` packages (bench and dev groups), and testcontainers on Podman or Docker.

**Spec:** docs/superpowers/specs/2026-12-12-codec-corpus-design.md

## Global Constraints

- **Dependencies:** gregoreo keeps no runtime dependencies. New packages go only in the `bench` and `dev` dependency groups of `pyproject.toml`.
- **bench/ never imports tests/:** state this as a rule, and give the reason the existing modules give (bench/remote_write_client.py). Where both need the same constant, such as an image pin, keep two copies plus a test that fails when they drift.
- **Corpus format version is `1`:**
  - Values are stored as IEEE-754 bit patterns, so they are bit-exact. NaN payloads are kept, including the Prometheus stale marker `0x7ff0000000000002`.
  - Timestamps are int64 milliseconds.
  - Readable with nothing but the stdlib.
- **Corpora are committed in the repo under `bench/corpus/`:** `node-1s.jsonl.zst` and `node-15s.jsonl.zst`.
- **Sweep targets:** 26, 64, 512 and 4096 samples per series per segment. The report gives the **measured** average beside each target.
- **Denominator:** both sides divide by the corpus' sample count. VictoriaMetrics' `vm_rows` is printed beside it.
- **gregoreo must hold every corpus sample:** the `.col` index counts must equal the corpus count, or the run fails.
- **VictoriaMetrics' headline formula:** `sum(vm_data_size_bytes{type=~"storage/.*"}) / corpus samples`. `indexdb` is reported beside it, not in the headline.
- **VictoriaMetrics single node:** `docker.io/victoriametrics/victoria-metrics:v1.158.0`, pinned by the multi-arch index digest. Look the digest up when implementing; never invent it. It runs with default flags (no `-dedup.minScrapeInterval`) and with `-retentionPeriod=100y`.
- **Replay shift:** every timestamp moves by one constant, so the corpus ends 1 minute before the replay starts. If the shifted window would cross a UTC month boundary, it moves back so that it ends 1 minute before that month's start instead.
- **Code standard (the user's bar):**
  - Why-comments give the options and trade-offs.
  - Every decoder gets round-trip, refusal and fuzz (Hypothesis) tests.
  - Each new decision goes in an ADR, each surprising behaviour in docs/gotchas.md, each new term in docs/glossary.md.
- **Commits:** every commit ends with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. Stage files by name; never run `git commit -a`.
- **Default suite stays green:** `uv run pytest` must pass at 100% branch coverage of `gregoreo/` (`bench/` is outside the gate). `ruff check` and `ruff format` must be clean.

## Review Focus

1. **Stale markers survive end to end.** A `0x7ff0000000000002` value goes through corpus, remote write and `.col`, and is counted. Pinned in Task 1 (round trip) and Task 3 (replay count).
2. **Prometheus retries a batch after a timeout, so the recorder sees the same samples twice.** An exact duplicate (same series, timestamp and bits) is dropped and counted in the metadata. A conflicting one (same series and timestamp, different bits) is refused. Pinned in Task 2.
3. **A series that appears late or goes stale mid-corpus.** Requests are grouped by scrape timestamp, and a series absent from a scrape is simply absent from that request. No sample is invented or lost. Pinned in Task 3.
4. **The shifted window crosses a month boundary.** It is moved into one month, and every delta is kept. Pinned in Task 3.
5. **VictoriaMetrics stores fewer rows than were sent**, for example by dropping stale markers. That is reported, not hidden, and the headline still divides by the corpus count. Pinned in Task 4.

---

### Task 1: The corpus format

**Files:**
- Create: `bench/corpus.py`
- Test: `tests/test_corpus.py`

**Interfaces:**
- Produces:
  - `CORPUS_VERSION = 1`
  - `class CorpusError(ValueError)`
  - `@dataclass(frozen=True) class CorpusSeries: labels: tuple[tuple[str, str], ...]` (sorted by name), plus `timestamps: tuple[int, ...]` and `bits: tuple[int, ...]` (u64 each)
  - `@dataclass(frozen=True) class Corpus: meta: dict[str, object]; series: tuple[CorpusSeries, ...]`, with `samples(self) -> int`
  - `write_corpus(path: Path, corpus: Corpus) -> None`
  - `read_corpus(path: Path) -> Corpus`
  - `value_of(bits: int) -> float` and `bits_of(value: float) -> int`
- File layout:
  - The file is one zstd frame of UTF-8 JSON lines.
  - Line 1 is `{"corpus": 1, "meta": {...}}`.
  - Each following line is `{"labels": {...}, "t": [int, ...], "v": ["16 lowercase hex digits", ...]}`.
  - Series are sorted by labels.

- [ ] **Step 1: Write the failing tests**

```python
def test_a_corpus_round_trips_bit_for_bit(tmp_path):
    stale, neg_zero, inf = 0x7FF0000000000002, bits_of(-0.0), bits_of(float("inf"))
    corpus = Corpus(meta={"interval_s": 15}, series=(
        CorpusSeries((("__name__", "up"), ("job", "n")), (1000, 16000, 31000), (bits_of(1.0), stale, neg_zero)),
        CorpusSeries((("__name__", "x"),), (1000,), (inf,)),
    ))
    write_corpus(tmp_path / "c.jsonl.zst", corpus)
    assert read_corpus(tmp_path / "c.jsonl.zst") == corpus
    assert corpus.samples() == 4

@pytest.mark.parametrize("damage, message", [
    ("version 2", "version"), ("not zstd", "zstd"), ("truncated line", "JSON"),
    ("hex of 15 digits", "value"), ("timestamps not increasing", "increase"),
    ("t and v of different lengths", "length"), ("series out of order", "order"),
    ("duplicate series", "order"), ("empty series", "empty"),
])
def test_a_damaged_corpus_is_refused(tmp_path, damage, message): ...
    # each case writes the damaged bytes directly; read_corpus raises CorpusError matching message

@given(st.binary(max_size=4096))
def test_the_reader_refuses_garbage_with_corpus_error_only(tmp_path_factory, data): ...
    # any bytes -> a Corpus or CorpusError, never another exception (wrap as zstd too, half the time)
```

Hypothesis also round-trips drawn corpora: label maps, strictly increasing int64 timestamps, and any u64 bits.

- [ ] **Step 2: Run them and see them fail.** `uv run pytest tests/test_corpus.py -q` fails with an ImportError.

- [ ] **Step 3: Implement `bench/corpus.py`.**
  - `write_corpus` refuses with `CorpusError` what `read_corpus` would refuse, so a bad corpus is never written.
  - The module docstring explains the format choice and the options considered (JSON lines vs a binary layout vs the WAL format). The reasons: neutral, readable with the stdlib, readable by the future Rust port, and bit-exact through hex.

- [ ] **Step 4: Run them and see them pass.**

- [ ] **Step 5: Commit** `bench/corpus.py tests/test_corpus.py` with the message "Adds a neutral, bit-exact corpus format for codec comparisons".

### Task 2: The recorder and `python -m bench corpus collect`

**Files:**
- Create: `bench/corpus_collect.py`, `bench/images.py`
- Modify: `bench/__main__.py` (add a `corpus` subcommand with `collect` and `compare` actions; `compare` is wired in Task 5), `pyproject.toml` (add `testcontainers` to the `bench` group if it is missing)
- Test: `tests/test_corpus_collect.py`

**Interfaces:**
- Consumes: Task 1's `Corpus`, `CorpusSeries`, `write_corpus` and `bits_of`; `bench.remote_write_client.encode_write_request` (in tests only, to drive the recorder).
- Produces:
  - `class Recording` with these members:
    - `add(body: bytes, headers: Mapping[str, str]) -> None`: decodes a snappy remote write 1.0 body with the official protobuf classes.
    - `corpus(meta: dict) -> Corpus`
    - `duplicates: int`
    - `gaps: list[tuple[str, int, int]]`: (series key, from ms, to ms) where the step is more than 2× the interval.
  - `serve_recorder(recording: Recording, port: int = 0) -> tuple[ThreadingHTTPServer, int]`
  - `collect(out: Path, interval_s: int, duration_s: float) -> Corpus`
  - `bench/images.py` holds `PROMETHEUS_IMAGE`, `NODE_EXPORTER_IMAGE` and `VICTORIA_METRICS_IMAGE`.

- [ ] **Step 1: Write the failing tests.**
  - `test_recording_keeps_every_sample_in_order`: encode three requests with `encode_write_request`, two series, one of them absent from the second request, and `add` them. Then `corpus(...).series` equals the expected `CorpusSeries`.
  - `test_an_exact_resend_is_dropped_and_counted`: the same request added twice gives `duplicates == n` and no change in the corpus.
  - `test_a_conflicting_resend_is_refused`: the same series and timestamp with different bits raises `CorpusError("conflict")`.
  - `test_a_step_over_twice_the_interval_is_recorded_as_a_gap`.
  - `test_the_recorder_answers_204_and_records`: drive `serve_recorder` with a real HTTP POST of an encoded body.
  - `test_bench_image_pins_match_the_containers_tests`: `bench.images.PROMETHEUS_IMAGE` and `NODE_EXPORTER_IMAGE` equal the constants in `tests/containers/conftest.py`.

- [ ] **Step 2: Run them and see them fail.**

- [ ] **Step 3: Implement.**
  - `collect` starts node_exporter and Prometheus with testcontainers. Scrape interval = `interval_s`; remote write goes to the recorder on the host (reuse the host-alias approach from tests/containers/conftest.py, copied and not imported).
  - It waits `duration_s`, stops Prometheus first so that it flushes its queue, and writes the corpus.
  - The corpus `meta` holds: `interval_s`, `collected_at` (UTC ISO), the three image pins, `duplicates` and `gaps`.
  - CLI: `python -m bench corpus collect --interval 15 --duration 17h --out bench/corpus/node-15s.jsonl.zst`. The duration accepts `s`, `m` and `h` suffixes.
  - The VictoriaMetrics digest is looked up and recorded with its lookup date in a comment.

- [ ] **Step 4: Run the tests and see them pass.** Then run a 3-minute smoke collection by hand at `--interval 1` and check that `read_corpus` reads the result.

- [ ] **Step 5: Commit** with the message "Records Prometheus' remote write into a corpus".

**Controller note (not an implementer step):** once Task 2 is merged, the controller starts both real collections in the background on this machine. 1 s runs for 75 minutes. 15 s runs for 17.5 hours, so that series reach 4096 samples. Tasks 3–5 proceed meanwhile, and Task 6 waits for the files.

### Task 3: Replay into gregoreo and measure the `.col` files

**Files:**
- Create: `bench/corpus_compare.py`
- Test: `tests/test_corpus_compare.py`

**Interfaces:**
- Consumes: Task 1's types; `bench.remote_write_client.encode_write_request`; `gregoreo.infrastructure.compacted.build_from_path` and `read_index`.
- Produces:
  - `shift(corpus: Corpus, now_ms: int) -> Corpus`: the constant shift with the month rule from Global Constraints.
  - `requests(corpus: Corpus, max_samples: int = 2000) -> Iterator[bytes]`: snappy bodies in time order, grouped by timestamp.
  - `segment_size_for(corpus: Corpus, samples_per_series: int) -> int`
  - `@dataclass class GregoreoRow` with fields `target`, `segment_size`, `measured_samples_per_series`, `segments`, `samples`, `block_bytes`, `col_bytes`, and properties `block_b_per_sample` and `col_b_per_sample`.
  - `measure_gregoreo(corpus: Corpus, samples_per_series: int, work: Path) -> GregoreoRow`

- [ ] **Step 1: Write the failing tests.**
  - `test_shift_keeps_every_delta_and_every_bit`: the timestamp differences are equal before and after the shift, and the bits are identical.
  - `test_shift_moves_a_window_that_would_cross_a_month_into_one_month`: a corpus 2 hours long, with `now_ms` 30 minutes after a month start, ends 1 minute before that month start.
  - `test_requests_carry_every_sample_once_in_time_order`: decode with the protobuf classes. A series absent from one scrape stays absent there. Stale-marker bits are carried.
  - `test_measure_gregoreo_holds_every_corpus_sample`: on a synthetic corpus of 20 series × 600 samples, at target 64, `row.samples == corpus.samples()` and `row.segments >= 2`. `measured_samples_per_series` is within 25% of the target.
  - `test_measure_gregoreo_fails_when_a_sample_is_missing`: monkeypatch the replay to skip one request. The run raises `AssertionError` naming the counts.

- [ ] **Step 2: Run them and see them fail.**

- [ ] **Step 3: Implement.**
  - Replay into an in-process gregoreo on a `DiskMedium` in `work/`, through `POST /api/v1/write` (`http_ingest.serve`, as tests/containers/conftest.py's `Gregoreo` does), with the TTL above the corpus span and no checks.
  - Close it, then build a `.col` with `build_from_path` for **every** segment on disk, the last one included, so that every corpus sample is counted.
  - Sum `block_bytes` (the COL_BLOCK record payloads), `col_bytes` (the file sizes) and the index sample counts.
  - `segment_size_for` = target × number of series × the corpus' measured `.seg` bytes per sample. Calibrate this from one replay at the default size, or use 25 with a comment; it is the implementer's call. The why-comment explains that the target is approximate and the report shows the measured value.

- [ ] **Step 4: Run them and see them pass.**

- [ ] **Step 5: Commit** with the message "Replays a corpus into gregoreo and measures its .col files".

### Task 4: Replay into VictoriaMetrics

**Files:**
- Modify: `bench/corpus_compare.py`
- Test: `tests/test_corpus_compare.py` (unit), `tests/containers/test_codec_corpus.py` (containers)

**Interfaces:**
- Consumes: Task 3's `shift` and `requests`; `bench.images.VICTORIA_METRICS_IMAGE`.
- Produces:
  - `@dataclass class VmRow` with fields `samples_sent`, `rows`, `storage_bytes`, `indexdb_bytes`, and properties `b_per_sample` (storage ÷ samples sent) and `b_per_sample_with_index`.
  - `parse_vm_metrics(text: str) -> tuple[int, int, int]` returns (rows, storage bytes, indexdb bytes).
  - `measure_vm(corpus: Corpus) -> VmRow`

- [ ] **Step 1: Write the failing tests.**
  - `test_parse_vm_metrics_sums_storage_types_and_keeps_indexdb_apart`: run on a fixture `/metrics` text with `storage/small`, `storage/big`, `indexdb/file` and `indexdb/inmemory` lines.
  - In the containers file, `test_victoria_metrics_stores_the_corpus`: on a synthetic corpus of 50 series × 300 samples, `rows` is reported and `storage_bytes > 0`. If `rows != samples_sent`, the test prints the difference and does not fail. This is the spec's "reported, not hidden".

- [ ] **Step 2: Run them and see them fail.**

- [ ] **Step 3: Implement `measure_vm`.**
  - Start the pinned single node with `-retentionPeriod=100y`.
  - POST every body to `/api/v1/write` with `bench.remote_write_client.HEADERS`.
  - Call `POST /internal/force_flush`.
  - Wait until `vm_rows{type=~"storage/.*"}` stops growing for 3 s.
  - Call `POST /internal/force_merge` and wait until `vm_data_size_bytes` is stable for 5 s.
  - Parse `/metrics`. Each wait gets a why-comment, and each has a timeout that fails with the last metrics attached.

- [ ] **Step 4: Run them and see them pass.** Unit tests run in the default suite. Containers: `uv run pytest -m containers --no-cov tests/containers/test_codec_corpus.py`.

- [ ] **Step 5: Commit** with the message "Replays a corpus into VictoriaMetrics and reads its storage size".

### Task 5: The report, `python -m bench corpus compare`, and the nightly run

**Files:**
- Modify: `bench/corpus_compare.py`, `bench/__main__.py`, `.github/workflows/nightly.yml`, `tests/containers/test_codec_corpus.py`
- Test: `tests/test_corpus_compare.py`

**Interfaces:**
- Consumes: Tasks 3 and 4.
- Produces:
  - `compare(corpus_path: Path, targets: tuple[int, ...] = (26, 64, 512, 4096), work: Path | None = None) -> dict`
  - `render(result: dict) -> str`, which renders Markdown.
  - The CLI is `python -m bench corpus compare bench/corpus/node-15s.jsonl.zst [--target N ...]`. It writes `bench/results/<UTC timestamp>/CORPUS.md` and `corpus.json`.

- [ ] **Step 1: Write the failing tests.**
  - `test_render_has_one_row_per_target_and_one_for_victoria_metrics`: the columns are target, measured samples/series, segments, blocks B/sample, `.col` B/sample, VM storage B/sample, VM with indexdb B/sample, and VM rows vs sent.
  - `test_render_states_the_corpus_nan_and_stale_marker_counts`.
  - `test_render_says_the_whole_col_figure_carries_per_segment_overhead`: this checks the spec's caveat text is present.
  - In the containers file, `test_the_committed_corpora_replay_completely`, marked containers: for each committed corpus, `compare` runs with the default targets, and gregoreo holds every sample. The test skips with a reason while `bench/corpus/` has no files yet (until Task 6).

- [ ] **Step 2: Run them and see them fail.**

- [ ] **Step 3: Implement.** Add a `codec-corpus` job to `nightly.yml` next to `timelapse`. It runs `uv run --locked pytest -m containers --no-cov tests/containers/test_codec_corpus.py -s` on ubuntu-latest (Docker), with `GREGOREO_IT_REQUIRE_RUNTIME=1` and `timeout-minutes: 90`. Add a why-comment for the timeout.

- [ ] **Step 4: Run them and see them pass.**

- [ ] **Step 5: Commit** with the message "Reports .col against VictoriaMetrics per samples-per-series target".

### Task 6: The real corpora, the measurement, and the docs

Starts once the controller's collections have finished.

**Files:**
- Create: `bench/corpus/node-1s.jsonl.zst`, `bench/corpus/node-15s.jsonl.zst`, `bench/corpus/README.md`, `docs/adr/0041-codec-corpus.md`
- Modify:
  - `docs/adr/0040-compacted-segments.md` (Measurements)
  - `docs/adr/README.md`
  - `docs/glossary.md` (corpus; samples per series per segment; replay shift)
  - `docs/gotchas.md` (whatever surprised you, at least the replay shift and the denominator)
  - `README.md` (one line pointing to the corpus comparison)

- [ ] **Step 1: Check the corpora.** `read_corpus` succeeds on both. Print the series count, the sample count, how many series reach 4096 samples, `duplicates`, `gaps`, and the NaN and stale-marker counts.

- [ ] **Step 2: Run `python -m bench corpus compare` on both corpora** and keep `CORPUS.md`.

- [ ] **Step 3: Write the docs.**
  - **ADR 0041** records why a corpus and a replay (approach B) rather than live side by side, with costs. It also covers:
    - the format;
    - that the corpus lives in the repo (the user's decision);
    - the shift;
    - the denominator;
    - the VictoriaMetrics flags;
    - how to regenerate a corpus.
  - **ADR 0040 Measurements:** replace the "published figures" comparison with the same-sample table for both intervals, and state the sweep's finding: where per-block overhead dominates.
  - **`bench/corpus/README.md`:** what each file is, how it was collected (meta), and its size.

- [ ] **Step 4: Run both full suites and ruff.** `uv run pytest` must pass at 100%, and so must the run without `tests/test_fuzz_decoders.py`. Also run `ruff check` and `ruff format --check`.

- [ ] **Step 5: Commit** the corpora, the docs and the results, with the message "Commits the node_exporter corpora and the same-sample comparison with VictoriaMetrics".

After Task 6 comes the final whole-branch review on the strongest available model (fable), then the PR.
