# 22. The Python prototype aims at correct features; performance waits for a Rust rewrite

- Status: Accepted; refined by 0036 (the language and its rules; amended
  2026-12-12: Python is written for human readers, Rust for speed, tested
  against Python)
- Date: 2026-12-10

## Context

The stack benchmark (ADR 0014) shows gregoreo losing the whole-stack
comparison on storage: every sample in RAM, no compression, parsing in
Python. Closing that gap in Python would mean compressed chunks, a faster
parser, maybe C extensions, all of it work that a production version
would do again. Meanwhile most of the product is still missing: storage
and retention, routing of new series, acknowledgements, on-call schedules,
escalations.

## Decision

- **Python builds the features and gets them right.** Each feature is
  correct, tested, and recorded in an ADR. Plain data structures are fine
  where they are simpler than fast ones.
- **No optimization for its own sake.** Performance work is done only when
  something is wrong without it: an algorithm that is asymptotically broken
  (like the O(N) ID assignment per new series), or a benchmark that would
  otherwise measure something unfair.
- **Once the feature set is good, gregoreo is rewritten in Rust.** The
  design, the log format's ideas, the ADRs and the tests' scenarios carry
  over; the Python storage cost does not.
- **Benchmarks stay.** They still run in CI and say where the design
  stands, but a Python number that loses is recorded, not chased.

## Options

- **Optimize Python now.** Better numbers for the blog sooner, but effort
  spent twice and features delayed.
- **Rewrite in Rust now.** Real numbers early, but every design change
  would cost more while the design is still moving.
- **Features in Python, then Rust (chosen).** The cheapest place to change
  the design is where it is built first.

## Consequences

- Whole-stack CPU and memory numbers will stay behind VictoriaMetrics
  until the rewrite; posts say so instead of explaining it away.
- Code favours clarity and verifiable behaviour over speed.
- Tests should describe behaviour, not Python internals, so they can serve
  as the specification for the Rust version.

## Update 2026-12-11: Python 3.14

The prototype moves from 3.13 to 3.14, the latest stable release (3.15 is
still in beta). The reason is `compression.zstd` (PEP 784): vmagent's
protocol needs a zstd decoder (ADR 0033), and the standard library now has
one, so runtime dependencies stay at zero. The alternatives were a
third-party wheel (a runtime dependency for one codec) or a hand-written
decoder (an order of magnitude more code than snappy, and slow in pure
Python). The whole suite passed on 3.14 unchanged, at 100% branch coverage.
