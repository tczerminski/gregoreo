# Remote write ingestion with HA pairs: implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task by task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Prometheus and vmagent, including HA pairs, write to gregoreo through `POST /api/v1/write` without changing anything on their side. Each HA cluster's checks see one coherent stream, and every decision that shapes what gets written is recorded in the log.

**Architecture:**
- **Decoding.** Hand-written decoders for snappy and protobuf turn a request into samples.
- **Writing.** HTTP threads hand requests to one writer thread, which merges whatever is waiting into one `append_batch`.
- **Inside the store.** In the decide step, an HA policy in the domain picks one leader per cluster and removes the replica label. The registry accepts exact duplicates idempotently. Leader changes and the HA configuration are WAL facts, held in snapshots and in the audit.

**Tech Stack:** Python 3.14 (from Task 5; it was 3.13), standard library only at runtime. Dev only: `hypothesis`, `pytest`, `pytest-cov`, `ruff`, plus new `cramjam` and `protobuf`. Bench only: the same two.

**Spec:** `docs/superpowers/specs/2026-12-11-remote-write-design.md`. Read it, and ADRs 0034 and 0035, which are already written.

## Global Constraints

- Python 3.14 from Task 5 on: the latest stable release (the user's choice), with zstd in the standard library. Runtime dependencies stay `[]` (`pyproject.toml`). `cramjam` and `protobuf` go only in the `dev` and `bench` groups.
- Tested like SQLite (ADR 0024, "an absolute necessity", the user):
  - 100% branch coverage, with and without `tests/test_fuzz_decoders.py`;
  - `for_each_failure` sweeps for every durable scenario;
  - a Hypothesis fuzz test for every decoder;
  - a refusal test for every new recovery check, through `_refuses`, so the medium stays unchanged;
  - equivalence state machines.
- Every decision gets a why-comment that names the options and the trade-offs, and an ADR in `docs/adr`.
- Labels (ADR 0035):
  - labels gregoreo defines that stay in the data are prefixed `gregoreo_`;
  - labels that are never stored are `__x__`;
  - the defaults are `cluster_label = "gregoreo_cluster"` and `replica_label = "__replica__"`, with `failover_timeout = "30s"`.
- Endpoint:
  - path `POST /api/v1/write`;
  - `Content-Encoding: snappy`, in the block format;
  - `Content-Type: application/x-protobuf`, with no `proto=` or with `proto=prometheus.WriteRequest`. Any other `proto=` gets 415.
- Status codes:
  - 204: everything accepted, including duplicates and non-leader drops;
  - 400: an undecodable body, or some samples rejected; the valid samples are still written;
  - 413: over the size limits;
  - 503: the queue is full, or the log failed.
- Fail-stop. After a log failure, every waiting request gets 503 and the process exits with a non-zero status.
- HA rule: time comes from sample timestamps, never the wall clock.
  - A takeover needs `t > last_seen + failover_timeout`.
  - A sample with only one of the two labels is rejected: "replica label without a cluster label", "cluster label without a replica label".
  - Only samples the registry accepts count.
- Order in every write: decide, make durable, apply, audit, then answer. The store is called from one thread only.
- Real senders: testcontainers tests against pinned Prometheus and vmagent images (Task 9). They are marked `containers`, run in their own CI job, and stay outside the 100% coverage gate, like the fuzz file.
- No legacy-format compatibility. Commit trailer: `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Docs and Miro are updated with every model or architecture change, unasked (`docs/event-storming.md` + the board).

## Review Focus

1. **A label with an empty value**, e.g. `__replica__=""`. In Prometheus that is the same as the label being absent. The endpoint drops empty-valued labels before HA and before the registry (Task 4 test `test_empty_label_values_are_absent`).
2. **A series that repeats a label name, or has none called `__name__`.** That series alone is rejected in the 400 body; the rest are written (Task 4 test `test_duplicate_label_name_rejects_only_that_series`).
3. **A client that disconnects while waiting for the writer.** The batch is still written. Failing to send the reply neither kills the writer nor fails other requests (Task 6 test `test_a_vanished_client_does_not_stop_the_writer`).
4. **One merged batch with two clusters, where one cluster fails over halfway.** The other cluster is unaffected, and the samples after the takeover come from the new leader (Task 8 test `test_failover_in_one_cluster_leaves_the_other_alone`).
5. **An empty `WriteRequest`, or a series with no samples.** The answer is 204, and no record is written (Task 4 test `test_empty_request_writes_nothing`).

---

### Task 1: Snappy block decoder

**Files:**
- Create: `gregoreo/infrastructure/snappy.py`
- Test: `tests/test_snappy.py`, plus a fuzz case in `tests/test_fuzz_decoders.py`
- Modify: `pyproject.toml` (dev group: `cramjam`); `uv.lock`

**Interfaces:**
- Produces:
  - `decompress(data: bytes, limit: int) -> bytes`;
  - `SnappyError(ValueError)`;
  - `TooLarge(SnappyError)`, carrying the declared length.

- [ ] **Step 1: Write the failing tests.**
  - `test_round_trips_against_cramjam`: Hypothesis `binary(max_size=200_000)`, then `decompress(cramjam.snappy.compress_raw(b), limit=len(b))` must equal `b`. Also add `test_round_trips_repetitive_input` with highly repetitive input, so copies with all three offset sizes occur.
  - `test_refuses_a_declared_length_over_the_limit_before_allocating`: a preamble varint of `2**40`, then `pytest.raises(TooLarge)`. `tracemalloc` must stay under 1 MiB.
  - One refusal test per error, each `pytest.raises(SnappyError)`:
    - `zero_offset`, `offset_before_start`, `copy_past_end`;
    - `literal_past_input`, `truncated_varint`, `varint_over_32_bits`;
    - `trailing_bytes`, `output_shorter_than_declared`.
  - A fuzz case in `test_fuzz_decoders.py`: any `binary()` gives bytes or `SnappyError`, nothing else.
- [ ] **Step 2: Run them and watch them fail.** `uv run pytest tests/test_snappy.py -v --no-cov` should fail with ModuleNotFoundError.
- [ ] **Step 3: Implement `decompress` in `snappy.py`.**
  - Read the preamble varint first and check it against `limit`. Then decode literal and copy tags (1-, 2- and 4-byte offsets) into a `bytearray` preallocated to the declared length.
  - Copies may overlap, byte by byte when `offset < length`.
  - The module docstring says why it is hand-written (no runtime dependency, ADR 0033) and why only the block format (it is what remote write sends).
- [ ] **Step 4: Run them and watch them pass**, then the full suite both ways (`uv run pytest`, then `uv run pytest --ignore=tests/test_fuzz_decoders.py`) and `uv run ruff check && uv run ruff format --check`.
- [ ] **Step 5: Commit.** "Decodes snappy's block format without a dependency (ADR 0033)".

### Task 2: Remote write 1.0 protobuf decoder

**Files:**
- Create: `gregoreo/infrastructure/remote_write.py`
- Test: `tests/test_remote_write.py`, plus a fuzz case in `tests/test_fuzz_decoders.py`
- Create: `tests/rw_reference.py`, a test-only reference encoder that Tasks 4, 6, 8 and 9 reuse
- Modify: `pyproject.toml` (dev: `protobuf`); `uv.lock`

**Interfaces:**
- Produces:
  - `@dataclass(frozen=True) class TimeSeries: labels: tuple[tuple[str, str], ...]; samples: tuple[tuple[int, float], ...]; histograms: int`. The labels are as sent, in order. `histograms` is a count of native histograms, which are not decoded.
  - `decode(data: bytes) -> list[TimeSeries]`;
  - `ProtobufError(ValueError)`;
  - in `tests/rw_reference.py`: `encode_write_request(series: list[TimeSeries], *, snappy: bool = True) -> bytes`. It is built on `descriptor_pb2` plus `message_factory`, and compressed with `cramjam.snappy.compress_raw`.
- Field numbers:
  - `WriteRequest.timeseries=1`, with `metadata=3` skipped;
  - `TimeSeries.labels=1`, `samples=2`, `exemplars=3` (skipped), `histograms=4` (counted);
  - `Label.name=1`, `value=2`;
  - `Sample.value=1` (fixed64 double), `timestamp=2` (varint int64, two's complement).

- [ ] **Step 1: Write the failing tests.**
  - `test_matches_the_official_protobuf_decoder`:
    - build `WriteRequest` with `google.protobuf`'s `descriptor_pb2` plus `message_factory`, using the field numbers above. No protoc, and no generated file in the repo.
    - Hypothesis generates the series, labels, samples and negative timestamps.
    - Assert that `decode(msg.SerializeToString())` equals the same data.
  - `test_skips_unknown_fields_of_every_wire_type`: insert unknown fields of wire types 0, 1, 2 and 5 at every level, then decode the same as without them.
  - `test_accepts_fields_in_any_order`: samples before labels, and `value` after `timestamp`.
  - One `ProtobufError` test each for:
    - `wrong_wire_type_for_known_field`, `truncated_varint`, `length_past_end`;
    - `non_utf8_label`, `group_wire_types_3_and_4`, `varint_over_10_bytes`.
  - A fuzz case: any `binary()` gives a list or `ProtobufError`, nothing else.
- [ ] **Step 2: Run them and watch them fail.**
- [ ] **Step 3: Implement** a small `_Reader` over `memoryview`: `varint`, `fixed64`, `length_delimited` and `skip(wire_type)`. Add a docstring that lists the fields read and says why everything else is skipped.
- [ ] **Step 4: Run** the tests, both suites and ruff.
- [ ] **Step 5: Commit.** "Decodes remote write 1.0 by hand (ADR 0033)".

### Task 3: Exact duplicates are idempotent

**Files:**
- Modify:
  - `gregoreo/domain/registry.py` (`RecordBatch.record`);
  - `gregoreo/domain/series.py` (a lookup by timestamp);
  - `gregoreo/application/store.py` (`BatchResult`);
  - `docs/adr/0013-group-commit-one-record-per-batch.md` (a note).
- Test: `tests/test_batch.py` (the unit tests) and `tests/test_store.py` (the `for_each_failure` resend sweep)

**Interfaces:**
- Produces:
  - `class SampleConflict(ValueError)`. Its message names the series, the timestamp and both values.
  - `RecordBatch.record` returns `[]` for an exact duplicate. An exact duplicate is a retained sample, or a sample earlier in this batch, with the same timestamp and the same value bit for bit (`struct.pack("<d")` equal).
  - `BatchResult` gains `duplicates: tuple[int, ...]`, the indices of samples accepted as duplicates. Their `lsns[i]` is None, and they are not in `rejected`.
  - `Series.value_at(timestamp: int) -> float | None` (bisect).

- [ ] **Step 1: Write the failing tests.**
  - `test_a_resent_batch_is_all_duplicates`: write a batch of 3 scrapes × 2 series, then send the same batch again. Then `result.rejected == ()`, `len(result.duplicates) == 6`, and the log has no new record (compare the `_files` bytes).
  - `test_a_duplicate_inside_one_batch_is_idempotent`.
  - `test_same_timestamp_other_value_is_a_conflict`: `SampleConflict` is in `rejected`, and it leaves no trace.
  - `test_nan_duplicate_is_bitwise`: a staleness NaN `0x7ff0000000000002` resent is a duplicate, but a different NaN payload is a conflict.
  - `test_a_gap_timestamp_is_still_out_of_order`.
  - `test_an_evicted_timestamp_is_out_of_order`.
  - `test_resend_after_crash_writes_each_sample_once`: `for_each_failure` over write-then-resend. After recovery, every sample is in the WAL exactly once, and the resend's result has no rejections.
  - `test_checks_do_not_see_duplicates`: a `debounce: 3` check fed one scrape plus two resends stays PENDING.
- [ ] **Step 2: Run them and watch them fail.**
- [ ] **Step 3: Implement.**
  - In `record`, when `timestamp <= last`, look it up in the batch's own samples, then in `Series.value_at`. Same bits: return `[]`. Different bits: raise `SampleConflict`. Not present: raise `OutOfOrderSample` as today.
  - `undo` stays correct, because a duplicate changes nothing.
  - Why-comment: a resent batch covers several scrapes (`max_samples_per_send` 2000), so checking only the last timestamp would 400 a retry.
- [ ] **Step 4: Run** the tests, both suites and ruff.
- [ ] **Step 5: Commit.** "Accepts an exact duplicate as written, so a retry is idempotent (ADR 0033)".

### Task 4: `POST /api/v1/write` and ADR 0033

**Files:**
- Modify: `gregoreo/infrastructure/http_ingest.py`
- Create: `docs/adr/0033-remote-write-ingestion.md`
- Modify:
  - `docs/adr/README.md` (the 0033 row; 0015's status: "refined by 0033");
  - `docs/adr/0015-http-ingestion-prometheus-text.md` (its status line);
  - `README.md` (Status, and how to point Prometheus and vmagent at gregoreo).
- Test: `tests/test_http_ingest.py`

**Interfaces:**
- Consumes:
  - `snappy.decompress`, `TooLarge`, `SnappyError` (Task 1);
  - `remote_write.decode`, `ProtobufError` (Task 2);
  - `BatchResult.duplicates` (Task 3).
- Produces:
  - `WRITE_PATH = "/api/v1/write"`;
  - `MAX_BODY = 32 * 1024 * 1024` and `MAX_DECOMPRESSED = 64 * 1024 * 1024`, constants with why-comments;
  - `to_samples(series: list[TimeSeries]) -> tuple[list[tuple[dict[str, str], int, float]], list[str]]`. It returns samples and a reason per rejected series or histogram. It drops empty-valued labels, and it rejects a duplicate label name or a missing `__name__` per series.

- [ ] **Step 1: Write the failing tests.** Each goes through a real server on port 0, with bodies built by the Task 2 reference encoder and `cramjam`.
  - `test_remote_write_is_written_and_answered_204`.
  - `test_v2_proto_is_415`.
  - `test_missing_snappy_encoding_is_400`, `test_bad_snappy_is_400`, `test_bad_protobuf_is_400`.
  - `test_body_over_limit_is_413`, and `test_declared_length_over_limit_is_413`.
  - `test_rejected_samples_are_400_and_the_rest_written`.
  - `test_native_histograms_are_rejected_and_counted`.
  - `test_exemplars_and_metadata_are_ignored`.
  - `test_a_resent_request_is_204`.
  - The Review Focus tests: `test_empty_label_values_are_absent`, `test_duplicate_label_name_rejects_only_that_series`, `test_empty_request_writes_nothing`.
  - `test_vmagent_protocol_probe_falls_back`. First check vmagent's source for how it probes (`?get_vm_proto_version=1`) and which answer makes it fall back to plain remote write. Pin that answer, and cite the source in a comment.
- [ ] **Step 2: Run them and watch them fail.**
- [ ] **Step 3: Implement** the `do_POST` branch for `WRITE_PATH`. Keep `/api/v1/import/prometheus` and `/health` as they are. Write ADR 0033, with these sections:
  - why remote write now;
  - the decoders written by hand;
  - the status code table and why 400 versus 503;
  - idempotent retries;
  - what is not supported (v2, native histograms, vmagent's protocol, auth).
- [ ] **Step 4: Run** the tests, both suites and ruff.
- [ ] **Step 5: Commit.** "Accepts Prometheus remote write at /api/v1/write (ADR 0033)".

### Task 5: Python 3.14 and vmagent's zstd protocol

**Files:**
- Modify:
  - `pyproject.toml`: `requires-python = ">=3.14"`;
  - `.python-version`: `3.14`;
  - `uv.lock` (`uv lock`);
  - `README.md`: "Requires Python 3.14";
  - `gregoreo/infrastructure/http_ingest.py`: `Content-Encoding: zstd`, and the probe's answer;
  - `docs/adr/0033-remote-write-ingestion.md`: vmagent's protocol moves from Non-goals to the Decision;
  - `docs/adr/0022-python-prototype-correctness-first-rust-later.md`: a note on the version bump and why.
- Test: `tests/test_http_ingest.py`, `tests/test_fuzz_decoders.py`.
- Dev group: `zstandard`, as the second implementation for the differential tests.

**Why.** The user asked for it on 2026-12-11. vmagent's own protocol is the same `WriteRequest` protobuf, compressed with zstd instead of snappy; per VictoriaMetrics this cuts the traffic by up to about 4×. Python 3.14 has zstd in the standard library (`compression.zstd`, PEP 784), so runtime dependencies stay `[]`. The user chose to move the project to the latest stable Python, which is 3.14 (3.15 is still in beta). A hand-written zstd decoder was rejected: it is an order of magnitude more code than snappy, and it would be slow in pure Python.

**Interfaces:**
- Consumes: `decode_write_request` and `to_samples` (Task 4); `remote_write.decode` (Task 2).
- Produces: in `decode_write_request`, `Content-Encoding: zstd` is decoded with `compression.zstd`, under the same `MAX_DECOMPRESSED` limit. The probe `?get_vm_proto_version=1` is answered `200` with body `1`, so a vmagent from v1.115 or earlier switches to zstd. A v1.116+ vmagent simply keeps zstd.

**Rules:**
- **The limit is enforced while decoding, never after it.**
  - If the frame header declares a content size above the limit, the request is refused before decoding, with 413.
  - A frame without a declared size goes through a streaming `ZstdDecompressor` with `max_length = limit + 1` per call, and anything over the limit is 413. This is the zstd counterpart of the snappy bomb rule.
- **Errors:**
  - A damaged frame is **400**, never a 5xx: vmagent drops the block on a 400, and would retry a 5xx forever.
  - A dictionary-ID frame (no dictionaries here) is also 400.
  - So are trailing garbage and a second frame. Decide which of the two the code does, and pin that with a test.

- [ ] **Step 1: Write the failing tests.**
  - **`test_zstd_body_is_written_and_answered_204`.** Build the body with `zstandard` (dev), so the encoding comes from an implementation other than the decoder's.
  - **`test_zstd_matches_snappy_for_the_same_request`.** Send the same `WriteRequest` once with snappy and once with zstd. Both writes must leave identical WAL contents.
  - **`test_vm_proto_probe_answers_1`.** The probe gets `200` with body `1`.
  - **`test_zstd_bomb_with_declared_size_is_413_before_decoding`** (checked with `tracemalloc`).
  - **`test_zstd_bomb_without_declared_size_is_413`** (a streamed frame).
  - Refusal tests, all **400**, each with its own message text:
    - `test_damaged_zstd_frame_is_400`;
    - `test_zstd_with_a_dictionary_is_400`;
    - `test_zstd_trailing_bytes_is_400`.
  - **The fuzz case.** Any bytes sent as zstd give a 204, a 400 or a 413, never a 5xx and never an exception escaping the handler. Write it at the decode-function level.
  - **The existing vmagent tests from Task 4** change to match:
    - **v1.116+:** a zstd body is now accepted, where it used to get 415.
    - **v1.115 and earlier:** the probe now gets 200 with `1`.

    Keep the version notes in the comments, citing `client.go` and the releases.
- [ ] **Step 2: Bump the Python version.** Bump `requires-python` and `.python-version`, run `uv lock`, then check that the whole suite passes on 3.14 *before* any zstd code. Commit that separately: "Moves to Python 3.14, the latest stable (ADR 0022)".
- [ ] **Step 3: Run the tests from Step 1 and watch them fail.**
- [ ] **Step 4: Implement.**
- [ ] **Step 5: Run everything.** Run the tests, both suites and ruff. Also check that CI's `setup-uv` picks 3.14 from `.python-version`/`requires-python`, and fix `ci.yml` and `bench.yml` if they pin a version.
- [ ] **Step 6: Commit.** "Accepts vmagent's zstd protocol through the standard library (ADR 0033)".

### Task 6: One writer thread that merges requests

**Files:**
- Modify: `gregoreo/infrastructure/http_ingest.py` (or create `gregoreo/infrastructure/writer.py` if the file passes about 400 lines)
- Modify: `docs/adr/0033-remote-write-ingestion.md` (a "Writer thread" section)
- Test: `tests/test_writer.py`

**Interfaces:**
- Produces:
  - `class Writer` with `__init__(store: TimeSeriesStore, max_queue: int = 64, max_batch_samples: int = 50_000)`, `submit(samples) -> Future[BatchResult]` (raises `QueueFull`), `start()`, and `stop()` (drain: 503 to whatever waits, then close).
  - `class QueueFull(Exception)`.
  - `class LogFailed(Exception)`. Every pending future gets it, and then the writer calls `on_fatal` (default `os._exit(70)`), injected for tests.
  - `serve(...)` uses `ThreadingHTTPServer` and one `Writer`. Both endpoints submit through it.
- The constants get why-comments:
  - `max_batch_samples` bounds latency and the number of 64 KiB records per merged batch (about 2,600 samples per record, each synced);
  - `max_queue` bounds memory.

- [ ] **Step 1: Write the failing tests.**
  - `test_merged_requests_equal_sequential_requests`. This is a Hypothesis `RuleBasedStateMachine` that drives two stores, A and B:
    - A gets each request alone;
    - B gets the same requests, in Hypothesis-chosen consecutive groups, as one merged `append_batch` per group, through `Writer` with a manual pump hook (`Writer.pump_once()` for tests).
    - Invariants: equal sequences of data events (`SeriesDefined`, `SampleAppended`), equal check transitions with their causing samples, equal per-request `BatchResult` (rebased indices), and an equal set of delivered transitions by the end.
    - Explicitly not compared: `Delivered` records, record boundaries, rolls and snapshot placement. Say why in a comment.
  - `test_many_concurrent_clients_each_answered_once`: 16 threads × 50 requests against a real server. Each response arrives once, and when it arrives its samples are recoverable from the WAL. Use a medium hook that records the sync points.
  - `test_full_queue_is_503`.
  - `test_log_failure_answers_503_to_all_waiting_and_exits`: a `MemoryMedium` that fails a write gives 503 to every waiting request and calls `on_fatal`. Then recovery plus a resend gives each sample once.
  - `test_a_vanished_client_does_not_stop_the_writer` (Review Focus).
  - `test_stop_drains_with_503`.
  - `test_no_store_call_off_the_writer_thread`: wrap the store, and assert `threading.current_thread()` on every call.
- [ ] **Step 2: Run them and watch them fail.**
- [ ] **Step 3: Implement.**
  - A bounded `queue.Queue`. The writer takes one item, blocking, then drains without blocking up to `max_batch_samples`, concatenates, calls `append_batch` once, and splits `BatchResult` by offsets.
  - `deliver()` and retention keep running inside `append_batch`, so they run on the writer thread.
  - A why-comment says why this and not a lock or asyncio (`fsync` and socket reads release the GIL).
- [ ] **Step 4: Run** the tests, both suites and ruff.
- [ ] **Step 5: Commit.** "Merges concurrent writes into one batch on one writer thread (ADR 0033)".

### Task 7: HA in the domain: policy, events, configuration, encoding

**Files:**
- Create: `gregoreo/domain/ha.py`
- Modify:
  - `gregoreo/domain/events.py` (the two events);
  - `gregoreo/domain/snapshot.py` (fields);
  - `gregoreo/infrastructure/event_log.py` (`EntryType.HA_LEADER_CHANGED = 2`, `RecordType.HA_CONFIG_APPLIED = 17`, encode and decode);
  - `gregoreo/infrastructure/snapshot_codec.py` (an HA section);
  - `gregoreo/config.py` (the `ha` key);
  - `gregoreo/infrastructure/audit_log.py` (`AuditKind.HA_LEADER_CHANGED = 7`, `HA_CONFIG_APPLIED = 8`, encoders, `AUDITED`);
  - `gregoreo/domain/audit.py` (the entry types).
- Test: `tests/test_ha.py`, `tests/test_config.py`, `tests/test_snapshot_codec.py`, `tests/test_event_log.py`, `tests/test_audit_log.py`, `tests/test_fuzz_decoders.py`

**Interfaces:**
- Produces, in `domain/ha.py`:
  - `@dataclass(frozen=True, slots=True) class HaConfig: cluster_label: str = "gregoreo_cluster"; replica_label: str = "__replica__"; failover_timeout_ms: int = 30_000`.
  - `class MissingClusterLabel(ValueError)` and `class MissingReplicaLabel(ValueError)`, with the exact texts from the Global Constraints.
  - `class HaLeaders`:
    - `__init__(config: HaConfig | None)`;
    - `batch() -> HaBatch`;
    - `apply(event: HaLeaderChanged | HaConfigApplied) -> None`;
    - `observe(labels: Labels, timestamp: int) -> None`, which moves `last_seen` for the label's cluster;
    - `table() -> dict[str, tuple[str, int]]`, the cluster mapped to `(leader, last_seen)`;
    - `restore(table, config) -> None`.
  - `class HaBatch`:
    - `decide(labels: Mapping[str, str], timestamp: int) -> tuple[dict[str, str] | None, HaLeaderChanged | None]`. It returns `(stripped labels, change)` to accept, or `(None, None)` for a non-leader drop, and raises the two errors;
    - `undo() -> None`, which takes back the last `decide`, as `RecordBatch.undo` does.
- In `events.py`:
  - `@dataclass(frozen=True, slots=True) class HaLeaderChanged: cluster: str; previous: str | None; leader: str; at: int`, where `at` is the sample timestamp;
  - `@dataclass(frozen=True, slots=True) class HaConfigApplied: config: HaConfig | None; at: int`, where `at` is wall-clock ms, like `ConfigApplied.at`.
- `Snapshot` gains `ha_config: HaConfig | None` and `ha_leaders: dict[str, tuple[str, int]]`.
- `config.Config` gains `ha: HaConfig | None`. `tenant.json` gets `"ha": {"cluster_label", "replica_label", "failover_timeout"}`, strict, with defaults per key. The two names must differ and must not be `__name__`.

- [ ] **Step 1: Write the failing tests.**
  - `test_ha.py`, one test per rule:
    - `elects_first_replica`, `accepts_leader_and_moves_last_seen`, `drops_non_leader_within_timeout`;
    - `takes_over_strictly_after_timeout`, and `does_not_take_over_at_exactly_timeout`;
    - `passes_samples_without_either_label`;
    - `rejects_replica_without_cluster`, `rejects_cluster_without_replica`;
    - `strips_only_the_replica_label`;
    - `undo_restores_leader_and_last_seen`;
    - `two_clusters_are_independent`;
    - `config_none_passes_everything`.
  - `test_config.py`: the defaults, each strict refusal (an unknown key, equal names, a bad duration), and `ha` absent meaning None.
  - Codec tests: round trips of `HaLeaderChanged` inside an `EVENTS` record next to samples, of `HaConfigApplied` (both with a config and with None), of a snapshot with an HA section, and of both audit entries. Each decoder gets a fuzz case: "exact re-encode or `WalCorrupted`".
- [ ] **Step 2: Run them and watch them fail.**
- [ ] **Step 3: Implement.**
  - The policy is pure domain code, with no I/O and no clock.
  - Encoders and decoders follow the existing layout comments (`# FIELD|FIELD` above each struct).
  - A why-comment cites ADR 0034 for time from samples, and ADR 0035 for the defaults.
- [ ] **Step 4: Run** the tests, both suites and ruff.
- [ ] **Step 5: Commit.** "Decides a leader per HA cluster, recorded as events (ADR 0034)".

### Task 8: HA in the store: decide, replay, recover, audit

**Files:**
- Modify:
  - `gregoreo/application/store.py` (`__init__` gets `ha: HaConfig | None = None`; `append_batch`'s decide step; replay; snapshots; the audit facts for the batch);
  - `gregoreo/__init__.py` and the serve wiring, which pass `config.ha`;
  - `gregoreo/application/store.py` `EventLog` port (`first_snapshot() -> Snapshot | None`, valid after `recover()`);
  - `gregoreo/infrastructure/tenant_log.py` (implements it, plus the new recovery checks);
  - `gregoreo/infrastructure/event_log.py` (`WalEventLog.first_snapshot` returns None);
  - `bench/memlog.py` (the port).
- Modify, for docs:
  - `docs/adr/0034-ha-pairs-a-leader-per-cluster.md` (any change found while building);
  - `README.md` (HA setup: `external_labels` for both replicas);
  - `docs/event-storming.md` (an Ingest process with an HA policy, and `HaLeaderChanged` and `HaConfigApplied` in the Audit process);
  - the Miro board, regenerated with `~/.claude/projects/-Users-tomasz-czerminski-PycharmProjects-gregoreo/miro-from-mermaid.py`, keeping the existing miro-ids.
- Test: `tests/test_ha_store.py`, `tests/test_snapshots.py` (machines), `tests/test_retention.py`, `tests/test_audit_log.py`, `tests/test_writer.py` (extend the Task 6 machine with HA labels)

**Interfaces:**
- Consumes everything from Task 7, plus `BatchResult.duplicates` (Task 3).
- Produces:
  - `BatchResult` gains `not_leader: tuple[int, ...]`, which are dropped samples answered as accepted;
  - `TimeSeriesStore(..., ha: HaConfig | None = None)`. It records `HaConfigApplied` on open when the configuration differs from the log's last one, and audits it.

- [ ] **Step 1: Write the failing tests.**
  - `test_ha_pair_gives_one_series_and_one_stream`: two replicas 3 s apart give one series, and `debounce: 3` fires after 3 of the leader's scrapes, not 3 samples.
  - `test_change_and_its_samples_share_one_record`.
  - `test_rejected_sample_elects_no_leader`: the sample is out of order, so the leader is unchanged and there is no event.
  - `test_failover_in_one_cluster_leaves_the_other_alone` (Review Focus).
  - `test_recovery_gives_the_same_leaders_from_any_crash_point`: `for_each_failure` over a failover scenario, compared with the uncrashed run's `table()`.
  - `test_snapshot_and_full_replay_agree_on_leaders`: extend `SnapshotEquivalence` with HA rules (replicas, silences, offsets).
  - `test_retention_keeps_leaders_after_their_records_age_out`: extend `RetentionEquivalence`.
  - `test_ha_config_change_is_recorded_and_replay_uses_the_old_one`: open with one cluster label, write, then reopen with another. Replay before the change must use the old label to rebuild `last_seen`.
  - Refusals through `_refuses`:
    - `previous_is_not_the_leader`;
    - `change_to_the_same_leader`;
    - `snapshot_leaders_disagree_with_replay`;
    - `snapshot_ha_config_disagrees_with_replay`.
  - `test_leader_change_reads_on_its_own_in_the_audit`.
  - The merged-equals-sequential machine from Task 6, now with HA-labeled requests. Leader changes must be equal too.
- [ ] **Step 2: Run them and watch them fail.**
- [ ] **Step 3: Implement.**
  - In `append_batch`, per sample: first `HaBatch.decide`, then `RecordBatch.record`. If the registry rejects the sample, call `HaBatch.undo()`.
  - A change goes before its sample in the batch's events, so it shares the record.
  - Replay applies `HaLeaderChanged` and `HaConfigApplied`, and calls `observe` for every `SampleAppended` whose series carries the current config's cluster label.
  - Recovery seeds from `first_snapshot()`, and checks each later snapshot's HA section against the replay.
  - The batch's audit call now passes the HA facts.
- [ ] **Step 4: Run** the tests, both suites and ruff. Validate the changed Mermaid with the Mermaid Chart validator.
- [ ] **Step 5: Commit.** "Keeps one stream per HA cluster through writes, restarts and retention (ADR 0034)".

### Task 9: Real senders in containers (testcontainers)

**Files:**
- Create: `tests/containers/` with `conftest.py`, `test_prometheus.py`, `test_vmagent.py`, `test_ha_pair.py` and `targets.py`. `targets.py` is a tiny `/metrics` server in the test process whose values the test controls.
- Modify:
  - `pyproject.toml`: the dev group gets `testcontainers`; the pytest config gets a `containers` marker, deselected by default (`-m "not containers"` in `addopts`);
  - `.github/workflows/ci.yml`: a `containers` job on `ubuntu-latest` running `uv run --locked pytest -m containers --no-cov`;
  - `docs/adr/0024-tested-like-sqlite.md`: a "Real senders" section;
  - `README.md`: the Testing section.

**Interfaces:**
- Consumes:
  - `serve` and `Writer` (Tasks 4 and 6);
  - `store.audit()`;
  - `BatchResult.duplicates` and `not_leader` (Tasks 3 and 8);
  - `HaConfig` (Task 7).
- Produces fixtures in `tests/containers/conftest.py`:
  - `gregoreo_server`: a real store on a temp directory, served on `0.0.0.0` on a free port, in a thread;
  - `metrics_target`: the controllable `/metrics` server;
  - `prometheus(config)` and `vmagent(args)`: containers started with `extra_hosts={"host.docker.internal": "host-gateway"}` so they reach both servers on the host;
  - `eventually(predicate, timeout_s=30)`: polls with a deadline and no fixed sleeps.
  - `read_back(directory) -> WalContents`: reads what is actually on disk. Stop the server and close the store first, then open a **fresh** store on the same directory, as a new process would after a restart, and collect every recovered `Recorded` event in LSN order.
    - Recovery must succeed, which checks the CRCs, the hash chain and the catalog.
    - `WalContents` holds the samples per series, as `{labels: [(timestamp, value)]}`, plus the list of non-sample events and `store.audit()`.
    - Every container test asserts on `read_back`, never only on the in-memory state of the running store.
  - `prometheus_raw_samples(container, metric, window) -> {labels: [(timestamp, value)]}`: Prometheus' own copy of what it scraped. It is a range-vector instant query (`metric[window]`) through Prometheus' HTTP API, which returns raw samples with their exact timestamps. Prometheus wrote these samples to its own TSDB *and* sent them to gregoreo, so it is the oracle for what must be in gregoreo's WAL.
  - The `metrics_target` serves a **counter that grows by exactly 1 per scrape** (`gregoreo_it_scrapes_total`), plus a gauge the test sets. A second oracle that needs no Prometheus API (used for vmagent): the WAL's values of the counter must be consecutive integers, with no gap and no repeat, at strictly increasing timestamps.

Why this task exists:
- The unit tests prove that gregoreo agrees with the remote write *spec* and with reference libraries.
- These tests prove that it agrees with the *real senders*:
  - their retry behaviour;
  - their queue resharding;
  - vmagent's protocol probe and fallback;
  - Prometheus' answer to a 415.
- These are the places where a spec and an implementation drift.

Rules for these tests:
- **Pinned images.** Pin by version *and* digest: `prom/prometheus:v3.<x>@sha256:…` and `victoriametrics/vmagent:v1.<x>@sha256:…`. Use the current releases, and write the date in a comment. This is the same practice as the pinned actions in `ci.yml`.
- **Fast settings.** `scrape_interval: 1s`, plus a remote write `queue_config` with `batch_send_deadline: 1s` and `min_backoff: 100ms`.
- **Outside the 100% coverage gate**, like the fuzz file is: the gate must hold without them. They run only when Docker is there, and are skipped with a reason when it isn't (macOS CI).

- [ ] **Step 1: Write the failing tests.**
  - **The WAL is correct and complete (the central assertions).** Every test below ends with `read_back`, and these hold:
    - `test_wal_equals_what_prometheus_scraped`: over a window of steady writing (the first and last scrape excluded, since they may sit outside the window), gregoreo's samples for each series equal `prometheus_raw_samples` **exactly**: the same timestamps, values equal bit for bit, the same series and labels (Prometheus' target labels plus `external_labels`, minus `__replica__`). Nothing is missing, nothing is extra, nothing is duplicated.
    - `test_wal_counter_has_no_gap_and_no_repeat`: for both Prometheus and vmagent, the counter's values in the WAL are consecutive integers at strictly increasing timestamps.
    - `test_wal_holds_exactly_the_expected_events`: the non-sample events are exactly the expected multiset for the scenario. That is one `SeriesDefined` per series (never two for the same labels), one `ConfigApplied` at the start, one `HaConfigApplied` when HA is on, the `HaLeaderChanged` events the scenario implies (an election, then one per failover, with `previous` and `leader` named), and the check's transitions with their deliveries. Nothing else may appear, and nothing may be missing.
    - `test_audit_agrees_with_the_wal`: every audited fact and decision in `read_back(...).audit` has its source event in the WAL at the same LSN, and every non-sample event in the WAL is in the audit (ADR 0031).
    - `test_restart_mid_stream_loses_and_duplicates_nothing`:
      1. Stop gregoreo while Prometheus is writing, and start it again on the same directory.
      2. Prometheus retries.
      3. `read_back` still equals `prometheus_raw_samples` exactly, across the restart.
  - `test_prometheus_remote_write_lands_with_its_labels`:
    1. The target exposes `up_test{job="t"} 1`.
    2. Prometheus scrapes it and writes to gregoreo.
    3. `eventually` the series exists in gregoreo, with Prometheus' target labels and `external_labels`.
    4. Prometheus' own `prometheus_remote_storage_samples_failed_total` is 0, read through its HTTP API.
  - `test_a_check_fires_from_prometheus_samples`: a threshold check in the tenant config. When the target value crosses it, the notifier receives FIRING.
  - `test_prometheus_retries_are_idempotent`:
    1. Make gregoreo answer 503 for N seconds, through a test hook on the writer.
    2. Prometheus retries.
    3. Afterwards every scraped timestamp is in the WAL exactly once, and Prometheus counts no failed samples.
  - `test_prometheus_v2_message_gets_415`:
    1. Prometheus is configured with `protobuf_message: io.prometheus.write.v2.Request`.
    2. gregoreo answers 415.
    3. Assert and *document* what this Prometheus version then does (falls back or drops), and pin it in ADR 0033.
  - `test_vmagent_falls_back_to_remote_write`: vmagent with `-remoteWrite.url=http://host.docker.internal:<port>/api/v1/write`. Its samples land, and its probe got the answer pinned in Task 4. This is the real check of that pin.
  - `test_vmagent_retries_are_idempotent`: the same as the Prometheus case.
  - `test_vmagent_stays_on_zstd` (Task 5). A current vmagent sends zstd and gets 204, and keeps sending zstd: assert the `Content-Encoding` header of the requests gregoreo receives, through a request-log hook in the test server. Its WAL must pass the counter oracle with no gap and no repeat. If the pinned vmagent image is v1.115 or earlier, the probe must switch it to zstd as well.
  - `test_ha_pair_of_prometheus_gives_one_stream`:
    1. Two Prometheus containers, with `external_labels` `gregoreo_cluster: it` and `__replica__: p0` / `p1`.
    2. There is one series, without `__replica__`.
    3. The audit has one `HaLeaderChanged` (the election).
    4. The non-leader's requests are answered 204: its failed-samples counter is 0.
  - `test_ha_failover_when_the_leader_container_stops`:
    1. Stop the leader container.
    2. After `failover_timeout` (set to 3 s for the test) the other replica takes over.
    3. The audit's `HaLeaderChanged` names both replicas.
    4. The series continues, with a gap no longer than the timeout plus one scrape.
  - `test_ha_misconfigured_replica_without_cluster_is_rejected_loudly`: one Prometheus with only `__replica__`. Its failed-samples counter grows, and gregoreo stores nothing from it.
- [ ] **Step 2: Run them and watch them fail.** Run `uv run pytest -m containers --no-cov -v` with Docker running.
- [ ] **Step 3: Implement** the fixtures and the 503 test hook. A test hook in production code needs a why-comment: it is an injected callable, and it defaults to no-op. If a test shows that a sender behaves differently from what Task 4 or Task 6 assumed, fix the code in this task, add a unit test that pins the real behaviour, and note it in ADR 0033.
- [ ] **Step 4: Run them.**
  - The container tests (green).
  - Both default suites, so that coverage is still 100% without containers and without fuzz.
  - Ruff.
  - Push the branch to check the new CI job, but only once the user has agreed to pushes for this branch.
- [ ] **Step 5: Commit.** "Tests against real Prometheus and vmagent in containers (ADR 0024, 0033)".

### Task 10: Benchmark through remote write, with an HA run

**Files:**
- Modify:
  - `bench/stack.py`, `bench/stack_node.py`, `bench/workload.py` as needed;
  - `pyproject.toml` (the bench group: `cramjam`, `protobuf`);
  - `docs/adr/0014-alerting-cost-against-a-real-stack.md` (a note: the input path is now remote write);
  - `README.md` (the Benchmarks section).
- Test: `tests/test_stack.py`, `tests/test_bench.py`

**Interfaces:**
- Consumes: the Task 2 reference encoder approach (bench-only `protobuf` plus `cramjam`). Bench code can't import `tests/`, so copy `encode_write_request` into `bench/remote_write_client.py`, and add a test asserting that both produce identical bytes.
- Produces: `bench stack --protocol remote_write|text`, with `remote_write` as the default. Adds `--ha`, which sends from two replicas with different `__replica__` and the same `gregoreo_cluster`. On VictoriaMetrics it sets `-dedup.minScrapeInterval` to the scrape interval, the way an HA pair would be set up there. A comment says why.

- [ ] **Step 1: Write the failing tests.**
  - `test_stack_drives_both_through_api_v1_write`, which checks the URL and the headers.
  - `test_ha_run_sends_two_replicas`.
  - `test_text_protocol_still_available`.
  - Use the existing stack test fakes.
- [ ] **Step 2: Run them and watch them fail.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** the tests, both suites, ruff, and `uv run python -m bench run --preset quick`.
- [ ] **Step 5: Commit.** "Benchmarks both stacks through remote write, and an HA pair (ADR 0014, 0033)".
