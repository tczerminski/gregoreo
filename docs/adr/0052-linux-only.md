# 52. Linux only: gregoreo supports Linux, and the gates run in a Linux container

- Status: Accepted; amended 2026-12-17 (the refusal off Linux, the `dev`
  service, CI's gates in the image), 2026-12-24 by
  [0079](0079-the-ingest-port-is-a-stream-of-facts.md) (no `SOCK_SEQPACKET`)
- Date: 2026-12-15

## Context

gregoreo is meant to run on Linux only: nothing is deployed on any other
system. Development still happens on macOS laptops, and until now the code
and the tests carried the cost of both systems:
- durable writes differ: `fdatasync` on Linux, `F_FULLFSYNC` on macOS, each
  with a `# pragma: no cover` for the other one's branch;
- CI ran the tests on Linux and macOS;
- facilities that fit the design (a `SOCK_SEQPACKET` socket for local IPC,
  `SO_PEERCRED` to identify a peer, `eventfd` as a doorbell, `memfd` for a
  shared buffer) exist on Linux only, or behave differently elsewhere;
- a test that passes on macOS can fail on the Linux kernel that runs the
  product, because the page cache, the file system and the socket semantics
  differ. A gate that runs on the wrong system proves less than it appears to.

## Options

1. **Keep macOS supported.** Every Linux facility needs a fallback or a
   second code path, and each path needs its own tests to hold the 100%
   branch gate. Cost: code and tests for a system where nothing is deployed,
   and a gate that still does not run where the product runs.
2. **Linux only.** One code path per mechanism. Developers on macOS run the
   gates in a Linux container, which is also the system of the product.
   Cost: a container runtime is needed to develop, and a run is slower than
   native (the tree is copied in, the first build downloads the dependencies).

## Decision

Decided: option 2.

- gregoreo supports Linux only. Linux-only facilities are allowed where they
  simplify the code: `SOCK_SEQPACKET` now; `SO_PEERCRED`, `eventfd` and
  `memfd` later, and only when a change needs them. (Since 2026-12-24 nothing
  uses `SOCK_SEQPACKET`: the ingest port is a `SOCK_STREAM` socket, as a
  message would have to fit the send buffer, ADR 0079.)
- The macOS-specific branches (`F_FULLFSYNC` and its `pragma: no cover`
  partner) are removed. Off Linux, every `python -m gregoreo` command
  refuses to start before it opens anything: one line on stderr naming the
  container, exit code 2. The test run stops the same way, before
  collection (`tests/conftest.py`). The composition root's check is the only
  place `gregoreo/` reads the platform.
- The gates run in a Linux container: `docker compose --profile dev run --rm
  gates`. The image (`Dockerfile`, stage `dev`) has Python 3.14, uv and the
  project's dependencies, and runs as a non-root user. The service mounts the
  worktree read-only and runs the gates on a copy of it, so no `.hypothesis`,
  `__pycache__` or `.coverage` reaches the host tree. A second service,
  `dev`, runs any other command on such a copy (`docker compose --profile dev
  run --rm dev uv run pytest -m process --no-cov`). Both rebuild the image on
  every run, so a changed Dockerfile is never gated on the image built before
  it.
- CI's test job and the nightly `deep` and `timelapse` jobs run in the same
  image, so they and a laptop run on one CPython. The other jobs run on the
  runner's CPython, each for a reason: `lint` (ruff does not depend on
  CPython's patch, and runs in the image too, as a gate), `js` (node and
  Chrome, which the image lacks), `containers`, `lazyfs`, `corpus-replay`
  and the nightly `codec-corpus` (a container runtime, beside which the
  tests run gregoreo in the test process), and `bench-smoke` (it runs where
  the benchmarks are measured).
- The plain commands of `AGENTS.md` stay documented, for running inside a
  Linux environment (the container, CI).

## Consequences

- A difference between macOS and Linux is no longer a latent risk: the gate
  already runs on the product's system. A test that fails or is skipped only
  there is a real finding and gets its own fix.
- New code may use Linux system calls directly and drops fallbacks it would
  otherwise need.
- Developing needs Docker. The uv cache is a named volume, so a rebuild after
  a changed lock file downloads only what changed.
- CI has no macOS entry, and `wal.py` syncs a file with `os.fdatasync` and a
  directory with `os.fsync`, with no platform branch. The benchmark tooling
  under `bench/` keeps its platform branches until it moves into a
  container; since it writes through `DiskMedium`, those branches no longer
  run on macOS either.
- Nothing of gregoreo runs on a macOS host: not the tests, not `ingest`.
  Both run in the container. The suites that need node, Chrome or a
  container runtime run in CI, or on a Linux host that has them.
- The image's base is pinned to a patch tag and the digest of its
  multi-platform index (`python:3.14.11-slim@sha256:…`), and uv by digest,
  so every gate run sees the same CPython and the same uv. A floating tag
  let `http.server` change between 3.14.5 and 3.14.11 under three tests.
  Cost: a base bump is manual, and each one goes in its own commit.
