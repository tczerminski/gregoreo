# 46. Measure what transfers: published numbers are ones the Rust version keeps

- Status: Accepted
- Date: 2026-12-14
- Partly supersedes: [0016](0016-benchmarks-in-ci-charts-in-the-readme.md)
  (the README no longer shows the latency, CPU and memory charts; the CI
  benchmark job keeps running)
- Refines: [0022](0022-python-prototype-correctness-first-rust-later.md)
  (a Python number that loses is recorded, not chased: now it is also not
  published), [0014](0014-alerting-cost-against-a-real-stack.md) (the
  stack benchmark stays, for internal tracking)

## Context

The Python version is the reference: written for a human reader, the
best-tested and best-commented version, and deliberately not optimized
(ADR 0022, ADR 0036's amendment of 2026-12-12). The production version is
planned in Rust, tested against the Python one as its oracle.

The README still published Python wall-clock and footprint numbers next
to VictoriaMetrics + vmalert's: detection latency in milliseconds,
whole-stack CPU in millicores and RSS in MiB, WAL append time in
microseconds per sample, start time in seconds. Those numbers measure the
interpreter as much as the design. Two thirds of ingest's CPU is decoding
remote write by hand in Python (ADR 0014, "Where ingest's CPU goes"): a
cost the Rust version will not have. A reader compares them as if they
were the product's, and an argument built on them (gregoreo costs more
CPU) is about the language, not about write-path alerting.

Some measurements do carry over unchanged, whatever the language: how many
bytes a sample takes on disk, how many bytes a start reads, how many syncs
a scrape costs, how many anomalies are alerted or missed, and how a cost
grows with history. Measuring still matters in Python because it finds
bad asymptotics, and those carry over to Rust unchanged.

## Options

1. **Publish everything, with a caveat.** Keeps every number in view, but
   a caveat is read after the number, if at all, and a comparison with
   another engine invites the wrong conclusion.
2. **Publish nothing until Rust.** Honest, but loses the evidence that
   does not depend on the language: storage size, I/O, outcome counts,
   scaling.
3. **Publish only what transfers (chosen).** The published numbers are
   the ones the Rust version will keep or must match. Python timings stay
   internal, as evidence of a complexity class and as regression guards.

## Decision

**Published** (README, blog posts, PR descriptions) are only quantities
that do not depend on the language or the interpreter:

- bytes: on disk per sample, read at a start, written per segment;
- I/O and operation counts: syncs per scrape, reads per query, files
  touched;
- outcome counts: anomalies alerted or missed, decisions made;
- scaling curves: how a cost grows with history, series or checks
  ("flat while history grows 100 times");
- memory per series or per segment, as a quantity of the data layout.

**Internal only** are Python wall-clock times, CPU and RSS. They stay in
the benchmark reports under `docs/bench/` and in ADR measurements, where
they show a complexity class or guard against a regression. They are never
published as performance claims and never compared with VictoriaMetrics,
vmalert or another engine.

**Latency and footprint return with Rust.** Absolute timings and
whole-stack CPU and memory are measured on the Rust version, with the
Python version as the oracle baseline: the same answers, and how much
faster. A footprint comparison is then the whole stack against the whole
stack, fed over the same input path (ADR 0014).

**Tests prefer counts to clocks.** An assertion on an operation or I/O
count is deterministic and machine-independent; an assertion on a time is
neither. A test that guards a complexity class counts the operations.

The README changes with this ADR:

- removed: detection latency, whole-stack CPU and RSS, WAL append time
  per sample, start time and peak RSS, and the latency, CPU, memory,
  push-latency and group-commit charts;
- kept: bytes per sample (against VictoriaMetrics too, since bytes on disk
  transfer), bytes read at a start, syncs per scrape, anomalies alerted
  and missed, and the chart of anomalies a poller never fires for.

## Consequences

- The README makes fewer claims, and each one holds for the Rust version
  too.
- The CI benchmark job (ADR 0016) keeps running and keeps publishing its
  reports and charts into `docs/bench/`, for internal tracking. The README
  embeds only the chart that counts outcomes.
- The strongest claim the Python version cannot make, "faster than
  vmalert's poll", waits for Rust. The claim it can make, "misses none of
  the anomalies a poller misses", is a count, and stays.
- Benchmark plans and reviews ask for scaling evidence (a cost measured at
  growing history or series counts), not only milliseconds.
- What would change this: a published number in Python that is needed and
  does not transfer gets its own ADR saying why.
