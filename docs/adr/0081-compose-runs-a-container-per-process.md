# 81. Compose runs a container per process, from one image

- Status: Accepted
- Date: 2026-12-25
- Builds on: [0032](0032-serve-and-query-are-separate-processes.md) (`ingest` is the only
  writer), [0052](0052-linux-only.md) (Linux only),
  [0065](0065-one-directory-per-process.md) (one directory per process),
  [0079](0079-the-ingest-port-is-a-stream-of-facts.md) (the socket has mode 0600),
  [0080](0080-the-gateway.md) (the gateway takes HTTP)

## Context

Since `ingest` has no HTTP, nobody can try gregoreo with one process: the smallest setup
is `ingest` and `gateway`, with a socket between them. Off Linux that is two processes in a
container, and the `dev` service runs one command on a copy that goes with the container.
Until now compose held development services only.

## Options

1. **One container that runs all processes** under a supervisor. One thing to start, and no
   volume for the socket. But the supervisor is one more dependency, the exit codes of
   `ingest` reach it and not whoever runs the container, and nothing separates a reader from
   the log.
2. **An image per process.** Each holds only its package. But the core is one package with no
   dependencies, so the images would differ in a few hundred KB of source, and could be of
   different versions, while the formats they share are versioned together.
3. **One image, and a container per process, told apart by its command (chosen).**

## Decision

`docker compose up` runs `ingest`, `gateway`, `query` and `deliver` from the `runtime` stage
of the `Dockerfile`: the pinned Python image, the package, and nothing else, as the core is
the standard library only. It is for trying gregoreo on one host, not for production.

- **The socket is on a volume** (`port`) that `ingest` and `gateway` share. Every process
  runs as the same user, not root, as the socket's mode lets only that user connect.
- **The data is on a volume** (`data`), which only `ingest` mounts writable. For `query` and
  `deliver` the kernel now holds what the code promises. The journal has a volume of its own.
- **The config is `./config`**, a bind mount, as it is a directory a person edits.
- **Published on the host's loopback only:** 8428 of the gateway and 9091 of `query`. Neither
  has authentication. `ingest` and `deliver` publish nothing.
- **No order of starting.** `gateway` finds `ingest` when it is there, and the readers start
  before `ingest` ever wrote.
- **No `restart`.** Compose cannot restart on 70 and leave 65 alone, and a corrupted log would
  be tried for ever. The cost: after a log failure someone starts it again.

## Consequences

- The first try off Linux is one command, and the data outlives the containers.
- The services have no profile, so a bare `docker compose up` means gregoreo. The gates keep
  the profile `dev`.
- Not decided here: a tag for a published image, traffic for a demo, and a health check.
- No test starts this stack. It was tried by hand on 2026-12-25: a sample sent to the gateway
  was in `query`'s answer and in `deliver`'s journal, before and after a restart of `ingest`.
