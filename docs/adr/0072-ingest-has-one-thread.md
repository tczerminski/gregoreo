# 72. `ingest` has one thread

- Status: Accepted; amended 2026-12-24 by
  [0079](0079-the-ingest-port-is-a-stream-of-facts.md): the ingest port is a
  second listener in the same loop; amended 2026-12-25 by
  [0080](0080-the-gateway.md): HTTP is gone, and the loop lives with the port
- Date: 2026-12-22
- Supersedes: "Writer thread" and "Amended 2026-12-22: the writer is
  crash-only" in [0033](0033-remote-write-ingestion.md)
- Amends: [0024](0024-tested-like-sqlite.md) (the container tests' hooks),
  [0032](0032-serve-and-query-are-separate-processes.md) (requests in
  flight, in its table of `ingest`'s memory),
  [0036](0036-target-language-rust.md) (where the shape with a writer
  thread is found now), [0038](0038-problems-are-facts.md) (`/status`),
  [0039](0039-the-disk-medium.md) (the stop and the fail-stop),
  [0040](0040-compacted-segments.md) (how a compaction is driven),
  [0065](0065-one-directory-per-process.md) (a plain child builds; a third
  module that may import the `.col` codec)
- Builds on: [0022](0022-python-prototype-correctness-first-rust-later.md)
  (the Python version is correct and readable, not fast)

## Context

`ingest` had a thread per HTTP request and one writer thread. The writer
merged the requests that waited in its queue into one batch, so they shared
a sync.

That thread existed only for speed, and speed is no reason in the Python
version (ADR 0022). It cost:

- a bounded queue, and a 503 when it was full;
- a future per request, to carry each answer back;
- an order of steps at the start, so that nothing reached a writer that did
  not run yet;
- a state in which the writer had failed and refused what came;
- a second path for `/status`: a view published after every batch, and an
  LSN published on its own;
- a rule for each way the thread could end, as a thread that dies quietly
  leaves a server that accepts what nobody writes.

Compaction added more threads: a process pool runs its own in the parent,
its timeout was a timer thread, and a thread in the child watched for the
parent's death. A signal needed one too, since `serve_forever` cannot be
stopped from the thread it runs on.

Reviews kept finding races in these parts, not in the store.

## Options

1. **Keep the writer thread.** The fewest syncs with many senders. All of
   the above stays, in the version written to be read.
2. **A thread per request and a lock around the store.** No queue and no
   future. But a lock needs a bounded wait and an answer when the wait ends,
   `/status` and the compaction need the lock too, and every shared object
   (the parser's cache) still has to be safe between threads. It pays one
   sync per request, as option 4 does, so the threads buy only the overlap
   of decoding with a sync.
3. **uvicorn, one event loop.** A slow sender holds up nobody while its body
   arrives. The cost is a dependency every deployment needs, an event loop
   with its own signal handling, and an asynchronous compaction, for four
   routes. HTTP is planned to leave `ingest` for a gateway process, and the
   work would go with it.
4. **One loop on one thread, over the standard library's `HTTPServer`
   (chosen).** One request at a time, from the socket to the answer, in one
   straight function. The cost is below: every request waits for the one
   before it.

## Decision

Decided: `ingest` in the Python version has one thread. This is an
invariant, not a default to tune. No `async` either. It is held twice:

- on the source: nothing under `gregoreo/ingest/` imports a module that
  starts threads (`tests/test_architecture.py`);
- on the running process: the kernel reports one thread under load, during a
  compaction and at the stop (`tests/test_one_thread.py`). This catches a
  thread a library starts, which the first check cannot see.

`query` keeps its threads, and `deliver` is unchanged.

### The loop

`serve` repeats four steps:

1. wait for a connection, or for the output of a build that runs, at most
   half a second;
2. serve one request, if one waits: read, decode, `append_batch`, answer;
3. take one step of the compaction;
4. end, if a signal asked for it.

One request is one `append_batch`, so at least one record and one sync.
Senders that wait do so in the kernel's listen backlog (128 connections).
There is no queue in the process and no 503 for a full one: a busy `ingest`
answers late. A sender that gives up resends, and what was written already
is a duplicate.

The body limits of ADR 0033 stay. One request is in memory at a time. A
connection may be silent for 5 s (`REQUEST_TIMEOUT`), down from 30 s, as its
silence now holds up everyone.

**Where the loop lives.** In the HTTP adapter (`http_ingest.py`), beside the
handler. The only thing the process listens on is that adapter's socket, and
only composition roots may import an adapter, so a loop of its own would be
a module that takes the server, the handler and the fail-stop as parameters
and has one caller. The cost: an adapter holds the process's loop and its
fail-stop. The planned ingest port over Unix sockets is a second listener,
and the loop moves out then.

Amended 2026-12-24: the port exists (ADR
[0079](0079-the-ingest-port-is-a-stream-of-facts.md)) and is served in this loop.
Between steps 2 and 3 it takes one frame of each client of the port that has sent
one, and never waits for the rest of a frame. The loop did not move: `serve` takes the
port as a parameter with a type of its own (`IngestPort`), and HTTP is to leave
`ingest`, so moving the loop now would mean moving it twice.

Amended 2026-12-25: HTTP is gone, and the loop moved (see the end).

### A log failure

What `append_batch` or a compaction step raises means the log failed.
`ingest` logs one critical line and calls `os._exit(70)` at once. No answer,
no `close()`.

The option was a tidy exit, as before: a 503 to everyone who waits, then the
close. Each of those steps can hang on the disk that just failed, and a
process that hangs in its exit looks alive to its supervisor. The cost: a
sender's log shows a dropped connection and no reason. It resends, so
nothing is lost.

An error while decoding is not a log failure, as it cannot have touched the
store. It is a traceback and a dropped connection, and `ingest` goes on.

### A body cut short

A body that ends before its `Content-Length` is a client gone: no answer,
nothing written, one log line. It is not decoded, because a text body cut
anywhere may still parse. `m 1 1000` cut to `m 1 10` is a sample nobody sent.

The option was a 400. Prometheus drops a batch on a 400 and resends it after
a dropped connection, so a 400 could lose samples over a network fault.

### The stop

SIGTERM and SIGINT set a flag. The request in hand is finished, a build in
flight is killed, the store closes, and the exit code is 0. The handlers are
installed before the line that says `ingest` listens, so a signal sent as
soon as that line is read is a graceful stop.

### Compaction

The build stays in a child process. That is a matter of architecture, not of
speed: seconds of CPU work on the one thread would make every alert late,
and compaction is planned to be a process of its own (ADR 0065).

What drives it is an explicit state machine, `Compactor`, with the states
`IDLE`, `BUILDING` and `WRITING` and one table of transitions. The loop calls
`step()` between two requests, and a step takes one transition at most. So a
request waits behind one slice of at most 256 KiB, never a whole `.col`.

- **A plain child, not a pool.** `subprocess.Popen` starts it, and the build
  comes back on its standard output as plain framed bytes. A process pool
  runs threads in its parent and answers with a pickle, which ties the
  boundary to Python.
- **The child dies with its parent** through `PR_SET_PDEATHSIG`, a request to
  the kernel, in place of a watching thread. The child then checks that its
  parent is still there, as it may have died before the request.
- **The child's standard error is a temporary file**, read once it ended, so
  a child that writes a lot there never blocks on a full pipe. The cost:
  without a writable temporary directory no build starts, a WARNING per try,
  and the segments stay `.seg`. The option was `os.memfd_create`, a file with
  no directory, which holds in memory whatever the child writes.
- **The timeout is a deadline** that `step()` checks. No timer.
- **A failed build is tried again after its delay in an idle store too**, as
  the loop turns without traffic.

### `/status`

The handler asks the store between two writes, so the view is never old.
`as_of_lsn` is gone: it showed how far the view was behind while a writer
thread was stuck, and there is no such thread. `durable_lsn` stays.

## Costs

### One sync per request

Requests of different senders no longer share a sync. `bench/ingest_syncs.py`
counts syncs and WAL bytes where the store makes them, with no clock, so the
figures hold on any machine. "Merged" is the best case of the old design:
every sender's request of a round in one batch.

| Senders | Samples per request | Syncs, one by one | Syncs, merged | WAL bytes per sample, one by one | WAL bytes per sample, merged |
|---|---|---|---|---|---|
| 1 | 10 | 1 | 1 | 26.7 | 26.7 |
| 1 | 100 | 1 | 1 | 25.17 | 25.17 |
| 1 | 2000 | 1 | 1 | 25.01 | 25.01 |
| 4 | 10 | 4 | 1 | 26.7 | 25.43 |
| 4 | 100 | 4 | 1 | 25.17 | 25.04 |
| 4 | 2000 | 4 | 4 | 25.01 | 25.01 |
| 16 | 10 | 16 | 1 | 26.7 | 25.11 |
| 16 | 100 | 16 | 1 | 25.17 | 25.01 |
| 16 | 2000 | 16 | 13 | 25.01 | 25.01 |
| 64 | 10 | 64 | 1 | 26.7 | 25.03 |
| 64 | 100 | 64 | 3 | 25.17 | 25.01 |
| 64 | 2000 | 64 | 49 | 25.01 | 25.01 |

- Many senders of small requests pay the most: 64 syncs against 1 for 64
  senders of 10 samples.
- Requests of 2000 samples, the most Prometheus sends by default, gain
  little from merging, as each nearly fills a 64 KiB record: 4 syncs against
  4 for 4 senders, 64 against 49 for 64.
- In bytes the cost is one record header, 17 bytes, per sync.

### One request holds up everyone

`REQUEST_TIMEOUT` bounds a silence, not a request.

- A connection that says nothing costs everyone 5 s. Several add up: ten in
  a row cost 50 s.
- A slow transfer costs as long as it lasts, a byte at a time included.
  `/health` does not answer meanwhile, no alert is decided, and a SIGTERM
  waits. In a probe that sent a byte every 2 s for 16 s, `/health` gave no
  answer for the whole 16 s. In another a SIGTERM waited 13 s, longer than
  the 10 s Docker gives before it kills. Recovery handles the kill.

Decided: this is documented, and there is no deadline for a whole request.
The option was one, about a dozen lines and no thread. It must leave time for
the largest body on the slowest link: 32 MiB in 30 s needs more than 1 MiB/s,
so a shorter limit refuses honest senders and a longer one protects little.
`ingest` listens on localhost by default and has no authentication, so
keeping such clients away is already the job of what stands in front of it.

Nothing is shed either. The 503 of a full queue was the only answer that
turned load away, and it is gone. A request whose sender gave up is still in
the backlog and is written when its turn comes: in a probe, 60 requests sent
whole and closed before the answer were all written. So under an overload
that outlasts the senders' timeout (30 s in Prometheus), `ingest` works
through up to 128 requests nobody waits for, while the same senders resend
them. The resends are duplicates, so nothing is wrong in the log, but the
backlog drains more slowly than its length suggests.

### `/health` is silent while a request is written

An internal run in a container gave 20 to 35 µs a sample. These are orders of
magnitude from one machine, not for comparison with anything (ADR 0046).

| Request | `/health` is silent for |
|---|---|
| 2000 samples | well under 0.1 s |
| a 32 MiB text body, 405,000 samples | about 8 s |
| remote write, 1.4 million samples | about half a minute |

A probe's timeout must allow for the longest request the senders make. With
Prometheus' defaults a second is plenty.

A disk that hangs shows as a `/health` that does not answer, which a probe
treats as a failure. The writer thread hid it: `/health` had a thread of its
own and answered.

### Known limit: memory of a request near the limits

A remote write of 3.25 million samples, a 30 MB body within both limits,
needed over 3 GB, and the kernel killed `ingest` on a machine of 3.7 GB. A
sender that resends the request kills it again. The limits are older than
this decision and stay as they are. It was not measured before the change,
so whether the old design needed less is not known.

A text body of 17 MiB that is one label value also ended `ingest` by SIGKILL,
in a VM of 3.7 GB. The cause was not established; memory in the text parser is
likely. This decision does not change the parser.

### Compaction under a sustained overload

The oldest segment is always compacted first. When segments fill faster than
builds start, the backlog grows to the TTL, and retention deletes each
segment before its build opens it. Then nothing is compacted.

Accepted: those samples were due for deletion, so none is lost that was
wanted. The cost is disk, a `.seg`'s size in place of a `.col`'s, bounded by
the TTL. The option was to choose another segment next, a younger one, which
leaves a `.seg` among the `.col`s (ADR 0040, head-of-line blocking).

### The end of a build

Between the end of a build's output and the child's exit the loop asks again
without a pause. Accepted: for a build child that is the interpreter's
shutdown, some milliseconds, and requests are served meanwhile. A child that
closed its output and stayed would keep one core busy until its timeout.
Waiting for the exit would hold every request behind such a child. A
descriptor that is readable at the exit (`pidfd_open`) would remove the
spinning, at the price of one more descriptor to manage for a case no child
of ours reaches.

## What would change this

- **The gateway.** Once a process in front takes HTTP over, slow and silent
  clients are its problem, and `ingest` reads complete requests from a local
  socket.
- **Rust.** Merging the requests that wait belongs there. The Python version
  is what it is tested against: the same samples cut into batches in any way
  must give the same decisions (`tests/test_batch_cuts.py`).

Slow ingestion in Python does not change it.

## Amended 2026-12-25: the loop without HTTP

The gateway (ADR [0080](0080-the-gateway.md)) takes HTTP, and `ingest` has none. The one
thread and its reasons stand. What changed:

- **Where the loop lives:** `serve` in `gregoreo/ingest/adapters/port/serving.py`, beside
  `PortServer`, with `exit_process` and `log_failure_exits`. The options were a module of
  the process's own, outside the adapters, which would need a type of its own for the port,
  as only composition roots import an adapter, and would have one caller, or this. The cost
  is the same as before: an adapter holds the process's loop. A second thing that `ingest`
  listens on would change it.
- **A round** is one frame of each client that has sent one, then one step of the
  compaction. A frame is one `append_batch`.
- **One request holds up everyone, `/health` is silent, and the memory of a request near
  the limits** are now the gateway's. A slow or silent client of the port holds up nobody.
- **A log failure** still ends the process at once. The gateway sees its stream end and
  answers its sender 503, so the sender hears that instead of a dropped connection.
- **An error while decoding** a frame ends that client's stream with a code.
- **The stop** finishes the round in hand, then closes the port, the compactor and the
  store.
- **`durable_lsn`** went with `/status`. The port does not tell it, so nothing read it.
