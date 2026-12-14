# 16. Benchmarks run in CI; the README shows the latest master's charts

- Status: Accepted; partly superseded by [0046](0046-measure-what-transfers.md)
  (the README shows only the charts that transfer to the Rust version)
- Date: 2026-12-09

## Context

Both benchmarks (ADR 0012, ADR 0014) ran only on a laptop, by hand. Their
results stayed in the git-ignored `bench/results/`. Nobody could check a
number without rerunning it, and nothing noticed when a change to the store
moved one. The benchmarks are there to confirm or refute what we think the
design does, so they have to keep running as the design changes.

## Decision

- **On every push to master** that touches `gregoreo/`, `bench/` or the
  dependencies, `.github/workflows/bench.yml` runs both full presets on
  `ubuntu-latest`. The two run as parallel jobs. A newer push cancels an
  older run.
- **On pull requests**, `ci.yml` runs only the quick push-vs-poll preset,
  about a minute. That's enough to catch a broken benchmark. The full
  presets take hours, and the stack benchmark runs in real time.
- **A publish job** runs `python -m bench publish` for each run. It copies
  the SVG charts and the report (`SUMMARY.md`, `STACK.md`, `meta.json`) into
  `docs/bench/push-poll/` and `docs/bench/stack/`, replacing what was there.
  It then commits them to master as `github-actions[bot]`. The README embeds
  the charts from those fixed paths.
- **VictoriaMetrics binaries for linux-amd64** are pinned by SHA-256 next to
  the darwin-arm64 ones (`bench/tools.py`). The checksums were checked
  against the release's published sums.

## Options

- **Commit the charts by hand after a local run.** The numbers would come
  from a known, quiet machine, but they go stale as soon as someone forgets.
- **Publish to GitHub Pages or a separate branch.** That keeps bot commits
  off master, but the README would link outside the repository's own files,
  and the charts would not be versioned with the code that produced them.
- **CI commits them to master (chosen).** The charts always show the latest
  master, and the history records which commit produced which numbers.

## Consequences

- **The README's numbers come from a shared CI runner,** not from a laptop.
  - Shared runners are noisier and slower.
  - On Linux, durability uses `fdatasync`, not `F_FULLFSYNC`.
  - The numbers will differ from the ones quoted in blog posts. Every chart's
    footer names the commit, CPU, OS and sync method it was measured with.
    Compare runs on the same machine only.
- **One bot commit per benchmark run on master.** A push with
  `GITHUB_TOKEN` starts no workflows, so the bot's commit doesn't trigger
  another run. If master is ever protected against direct pushes, the
  publish job needs a token that is allowed to push, or a PR instead.
- **The first CI run is also the first run of the stack benchmark on
  Linux.** Until then, `docs/bench/` holds the last laptop runs: push vs
  poll from `20261209T122708Z` (commit 4d7ab4f) and the stack from
  `stack-20261209T141008Z` (commit 34534bf), both on an Apple M3 Pro.
- **A CI run costs about 2 hours of runner time per change to master.** That
  is free for a public repository. Bursts of pushes cost less, because a
  newer push cancels the older run.
