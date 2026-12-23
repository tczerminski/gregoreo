# 36. The production rewrite is in Rust, with a synchronous core and the Python prototype as its oracle

- Status: Accepted; amended 2026-12-12 (each version's role; data-oriented design in Rust) and 2026-12-13 (two goals; byte-identical files per batch sequence; a deterministic core); amended by [0065](0065-one-directory-per-process.md) (the Rust implementation is bound only by correctness against the Python oracle and by performance); noted 2026-12-22: the Python version has no writer thread ([0072](0072-ingest-has-one-thread.md))
- Date: 2026-12-11
- Refines: 0022 (which named Rust without weighing the alternatives)

## Context

ADR 0022 says that once the feature set is good, gregoreo is rewritten in
Rust. That was a direction, not a decision. Remote write, HA pairs and the
audit have since shown what the language has to carry:

1. **Decoders of untrusted network input.** Protobuf, snappy, zstd and the
   text format today. The PromQL parser later.
2. **A deterministic core.** The WAL, replay, projections, the hash chain
   and snapshots. It is tested the SQLite way (ADR 0024): crash sweeps,
   refusal tests, equivalence machines, fuzzing.
3. **Plain but real concurrency.** HTTP request threads and one writer
   thread (ADR 0033). A separate query process (ADR 0032).
4. **An ecosystem for the roadmap.** Object storage for cold segments.
   zstd, and possibly OpenZL, for compressed segments. An MCP server
   (agents explain alerts and, later, act). A PromQL parser. HTTP.

## Options

- **Rust.**
  - Memory safety where an error is most likely and most costly: in the
    decoders.
  - `Send` and `Sync` check the single-writer design at compile time.
  - Its ecosystem covers the roadmap:
    - `object_store` for S3, GCS and Azure;
    - `prost` and `zstd`;
    - `axum` and `hyper`;
    - `promql-parser`, the parser GreptimeDB uses;
    - the official MCP SDK.
  - Its testing tools match ours:
    - `proptest` for properties, as Hypothesis does here;
    - `cargo-fuzz`;
    - `loom` to model-check the concurrency;
    - `cargo llvm-cov` for branch coverage.
  - Prior art: InfluxDB 3, GreptimeDB, Vector.
  - Cost: the learning curve, and async, which can make a simple system
    complicated.
- **Zig.** It is the closest in philosophy. TigerBeetle has a WAL, a hash
  chain, static allocation, and deterministic simulation as its main test
  method. Against it:
  - The language is still before 1.0, and each release breaks code.
  - The ecosystem has no mature S3 client, protobuf or MCP, so we would
    write all of it.
  - Bounds are checked, but use-after-free is not prevented.
- **C.** SQLite shows it can be done, with a test suite hundreds of times
  larger than the code, and still CVEs. Decoders of network input in C
  breed vulnerabilities. There is no ecosystem for HTTP, S3 or MCP.
- **Jai.** It is not publicly released. A showcase that nobody can build
  is disqualified.
- **Go.** The language of Prometheus, VictoriaMetrics and Mimir, and of
  the author's earlier remote write relay. Against it:
  - less control over memory and data layout;
  - garbage-collector pauses on the alerting path;
  - nothing to set gregoreo apart in its own ecosystem.

## Decision

**Rust**, decided on 2026-12-11, built on three rules.

1. **A synchronous core; async only at the edges.**
   - The store, the WAL, the projections and retention are plain,
     single-threaded, deterministic code with no `async`, as they are
     today.
   - `tokio` serves HTTP and object storage.
   - The two meet through a channel to the writer thread.
   - The current Python architecture already has this shape (ADR 0033).
     (Until 2026-12-22. Python's `ingest` has one thread now, ADR
     [0072](0072-ingest-has-one-thread.md); the writer thread, and merging the
     requests that wait, are Rust's.)
     Async inside the core would make its order of events depend on a
     scheduler, which would break replay determinism and the equivalence
     tests.
2. **Deterministic simulation, borrowed from TigerBeetle.** The clock, the
   medium and the network are injected, and a seed replays any run.
   `for_each_failure` and `MemoryMedium` are its seed in the Python code.
3. **The Python prototype stays, as the oracle.**
   - The log format is versioned bytes. The Rust and Python
     implementations must each open the other's logs.
   - Differential tests feed both the same inputs and files, and compare
     events, decisions, refusals and the audit. Two independent
     implementations of one specification is a differential test in the
     full sense (ADR 0024).
   - The Python code is not deleted when Rust catches up. It becomes an
     executable specification.

The rewrite still waits for the feature set (ADR 0022). This ADR decides
the language and the rules. It does not set the date.

## Consequences

- **Format changes need care.** Every format change must be made in both
  implementations, or the oracle stops being one. Format versions (the
  WAL, snapshots, the audit) become a contract between them, not only
  between versions of one program.
- **The ADRs stay the specification.** The Rust code cites them as the
  Python code does.
- **Performance comparisons change their subject.** The stack benchmark
  (ADR 0014) stays, but with Rust it measures the design, not the
  interpreter. Python numbers stay recorded, not chased (ADR 0022).
- **Some Python dependencies are temporary.** The test-only ones (`cramjam`,
  `protobuf`, `zstandard`, Hypothesis) are reference implementations. In
  Rust their roles go to independent crates, or to the Python
  implementation itself.

## Amendment (2026-12-12): what each version is for

Decided on 2026-12-12, during segment compaction (ADR
[0040](0040-compacted-segments.md)).

- **The Python version is written for human readers.** Above all it is
  very well tested (ADR 0024) and very well commented: a why-comment at
  every decision, with the options and what each would cost. Clarity,
  comments and tests are never traded for speed or brevity there. It is
  the reference: the specification that runs.
- **The Rust version is the fast one.** It is built for mechanical
  sympathy: data laid out for the cache and the CPU, not for the reader's
  first glance. **Data-oriented design** is the approach, with an
  entity-component-system (ECS) layout as the candidate for the parts
  with many similar things: the series registry and check state become
  struct-of-arrays (one array per field, indexed by series or check), not
  a map of objects per series. ADR 0040 notes where its layouts will
  differ.
- **Rust is tested against Python as its oracle**, as the Decision above
  says: the same inputs and files, the same events, decisions, refusals
  and audit. That is what makes it safe for the two to look nothing alike
  inside.

Why the split: one codebase can't be both the clearest statement of the
design and the fastest implementation of it, and trying makes it neither.
Options were optimizing Python where it hurts (ADR 0022 rules that out) or
one Rust codebase serving both (its readers would pay for its speed, and
there would be no independent oracle).


## Amendment (2026-12-13): two goals, and where compatibility is drawn

The Rust version has two goals: maximum performance and full
compatibility with the Python oracle. To reach the first, any technique and
any ready-made crate is allowed: its own data layout, SIMD, `mmap`,
`io_uring`, a custom allocator, existing protobuf, snappy and zstd
libraries. The Python rule that the core takes no runtime dependencies does
not apply to Rust. The second goal limits only what can be observed from
outside, never how it is built:

| layer | in Rust | why |
|---|---|---|
| structures in memory, algorithms, threads, allocators, crates | free | the oracle never sees them; results are compared, not means |
| formats on disk and on the wire: WAL, snapshot, `.col`, audit, HTTP answers | a shared contract | a new format version goes into Python first, then into Rust; a better codec is welcome, as a new version in both |
| facts and decisions | identical | the definition of compatible |

Decided:

1. **Byte-identical files for the same sequence of batches.** Fed the same
   `append_batch` calls in the same order, Rust and Python write the same
   bytes, and a differential test compares the files with `cmp`. For HTTP
   traffic the comparison is facts and decisions, not bytes. Which requests
   merge into one batch depends on timing, not only on the data, so a
   differential test over HTTP compares what was decided, and one over
   batches compares everything. Options were facts only (weaker: an
   encoding drift would pass unseen) or bytes for any traffic (impossible:
   batch boundaries are not deterministic).
2. **The core stays deterministic.** Batches are applied and decisions
   made sequentially, which keeps deterministic simulation in TigerBeetle's
   style possible. Every failure replays, and a run can be compared with
   the oracle step by step. Parallelism is allowed wherever the result does
   not depend on order: decoding requests (about two thirds of ingest's
   CPU, ADR 0014, "Where ingest's CPU goes"), compressing `.col`, `query`,
   `downsample`. Options were a parallel core (faster at the margin, but a
   failure would depend on the interleaving and could not be replayed) or
   this.
