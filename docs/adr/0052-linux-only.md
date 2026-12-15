# 52. Linux only: gregoreo supports Linux, and the gates run in a Linux container

- Status: Accepted
- Date: 2026-12-15

## Context

gregoreo is distributed as a Docker image: one image, a role chosen by the
command, a container per process. The only place it runs is a Linux kernel.
Development still happens on macOS laptops, and until now the code and the
tests carried the cost of both systems:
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
  `memfd` later, and only when a change needs them.
- macOS-specific branches (`F_FULLFSYNC` and its `pragma: no cover` partner)
  are removed in their own change, not in this one.
- The gates run in a Linux container: `docker compose --profile dev run --rm
  gates`. The image (`Dockerfile`, stage `dev`) has Python 3.14, uv and the
  project's dependencies, and runs as a non-root user. The service mounts the
  worktree read-only and runs the gates on a copy of it, so no `.hypothesis`,
  `__pycache__` or `.coverage` reaches the host tree.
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
- The macOS entry in CI and the macOS-only sync code were removed by their
  own changes: `wal.py` syncs with `os.fdatasync` and a directory with
  `os.fsync`, with no platform branch. The benchmark tooling under `bench/`
  keeps its platform branches until it moves into a container.
- The image's base is pinned to a patch tag (`python:3.14.11-slim`), so every
  gate run sees the same CPython. A floating tag let `http.server` change
  between 3.14.5 and 3.14.11 under three tests. Cost: a base bump is manual,
  and each one goes in its own commit.
