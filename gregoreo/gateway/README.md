# gateway

The process that takes HTTP from the senders of samples and reports to `ingest`
through its port ([port.md](../facts/docs/port.md)); `ingest` has no HTTP of its own
([ADR 0080](../../docs/adr/0080-the-gateway.md)). The samples of one request become frames
of the port, are settled on one stream to `ingest`, and the sender hears what became of
them.

## Running it

```sh
uv run python -m gregoreo ingest --config config --data data --socket run/port
uv run python -m gregoreo gateway --socket run/port   # [--host 127.0.0.1] [--port 8428]
```

Either may start first. `run/` has to exist, and only the user both run as should be able to
write there. The gateway prints one line on stderr once bound, `gregoreo listening on
HOST:PORT`.

| Endpoint | Takes or says |
|---|---|
| `POST /api/v1/write` | Prometheus remote write 1.0, in snappy or in zstd (vmagent) |
| `POST /api/v1/import/prometheus` | the text format as Prometheus reads it, but for the differences [ADR 0080](../../docs/adr/0080-the-gateway.md) lists |
| `GET /health` | 200 when `ingest` can be written to, else 503 with the reason |
| `GET /status` | 200 `"ok"`; 503 `"degraded"` with the open problems of `ingest`, each with its `kind` (`check_quarantined`, `delivery_failed` or `unknown`), or when [the oldest notification owed does not go out](#what-a-503-of-status-means); 503 `"unknown"` with the reason when it does not answer |

### What a 503 of `/status` means

| `status` | `problems` | `owed` | What it means |
|---|---|---|---|
| `degraded` | rows | any | each row says what is broken and how to fix it |
| `degraded` | empty | `waited_seconds` of 60 or more | the oldest notification owed has not gone out for that long: [what to do](#when-something-is-overdue) |
| `unknown` | empty | absent | `ingest` did not answer; `reason` says why |

`owed` is in every other answer too: `count`, and with a count above 0 `oldest_lsn`, the fact
of the oldest one, and `waited_seconds`. An answer with something overdue:

```json
{
  "status": "degraded",
  "problems": [],
  "owed": {
    "count": 3,
    "oldest_lsn": 1234,
    "waited_seconds": 75
  }
}
```

While `deliver` runs ([its README](../deliver/README.md)), a notification is owed for well under a
second as a rule, so an answer like this one says that it does not run, or that it cannot send or report.

#### When something is overdue

1. **Is `deliver` running?** If not, start it. Nothing is lost: what is owed stays owed. If it ends
   again, its last line on stderr says why. If it runs, check that its `--socket` is the path that
   `ingest` listens on, and that it may write to it: the socket has mode 0600, so both have to run
   as one user. `deliver` does not say that it cannot connect.
2. **Were very many decided at one LSN,** for example by a drop of thousands of hosts? Then
   `count` falls, and the 503 passes when the last of them is out.
3. **`deliver` runs, and `oldest_lsn` stays the same:** that one notification cannot go out, though
   others may. Look up the fact with that LSN in the audit. It names the check, unless one sample
   made several checks decide: they share the LSN, and the one that is stuck is among them. If the
   entry was lost from the audit, nothing there names it, and `deliver` does not know of it either.
   Remove the check from the config and restart `ingest`: the closing of the old version
   supersedes all that is owed of it, and goes out in its place
   ([owed.md](../facts/docs/owed.md)). A change of the check does the same, and
   if its series is still over the threshold, a new alert opens at a later sample, as a new
   notification. But if the name is too large for a
   record, a change that keeps the grouping gets stuck again: group by fewer labels.

Exit codes: 0 after SIGTERM or SIGINT, once the request in hand is answered; 2 for unusable
arguments or an address it cannot have, with one line on stderr; 1 with a traceback for
anything else.

A client that sends a byte now and then keeps its request in hand, and so holds up a stop as
well as everyone else. The supervisor's SIGKILL ends that, and nothing settled is lost: the
gateway holds no sample, and what is not settled is still with its sender.

## What it holds

```mermaid
flowchart LR
  subgraph core["gregoreo/gateway"]
    D["domain: pack()"]
    A["application: IngestStream<br/>(IngestStream.Stream)"]
    P(["port Connection, Connect"])
    A --> D
    A --> P
  end
  W["facts' domain: OwedWatch"]
  A --> W
  C["facts' infrastructure: PortConnection<br/>(a Unix domain socket)"] -. implements .-> P
  C --> I[ingest]
  S([senders, monitors]) --> H["adapters/http: GatewayServer, serve"]
  H --> A
```

- `domain/packing.py`: `pack` turns the samples of a request into frames, and refuses
  what no frame can carry.
- `application/ingest_stream.py`: `IngestStream`, the use case. `settle` reports a
  request, `state` asks how `ingest` is. What holds only as long as one connection does
  (the ids, the count of facts, the state told) is in the inner `Stream`. The `OwedWatch`
  (`facts/domain/owed_watch.py`), which knows for how long the oldest notification owed has
  been the same ([below](#how-long-something-has-been-owed)), is outside it, as a restart of
  `ingest` delivers nothing.
- `application/ports.py`: `Connection` and `Connect`, the port the application owns. The socket
  behind it is `PortConnection` in `facts/infrastructure/port_connection.py`, which `deliver`
  uses too.
- `adapters/http/`: `http_gateway.py`, the server, its loop, the limits and the answer to
  an outcome; `remote_write.py` and `snappy.py`, the decoders;
  `text_format.py`; `status.py`, the body of `/status`.
- `compose.py`: the composition root, which the `gateway` command calls.
- `docs/`: the [gotchas](docs/gotchas.md).

Terms are defined in the [glossary](../../docs/glossary.md), decisions in the
[ADRs](../../docs/adr/README.md).

### How long something has been owed

`OwedWatch` is told what `ingest` owes at each acknowledgement, those of samples and of
`/health` included. Its states and every transition:

```mermaid
stateDiagram-v2
  [*] --> NOTHING_OWED
  NOTHING_OWED --> NOTHING_OWED : count 0
  NOTHING_OWED --> WAITING : count above 0, the wait starts
  WAITING --> WAITING : the same oldest, below 60 s
  WAITING --> WAITING : another oldest, the wait starts again
  WAITING --> OVERDUE : the same oldest, 60 s or more
  WAITING --> NOTHING_OWED : count 0
  OVERDUE --> OVERDUE : the same oldest
  OVERDUE --> WAITING : another oldest, the wait starts again
  OVERDUE --> NOTHING_OWED : count 0
```

The count matters only when it is 0. When it goes down, something was delivered or superseded,
which need not be the oldest. A time before the last one is refused.

`query` keeps a watch of its own by the same rule, for its status page, and
[the two can differ](../query/docs/gotchas.md#the-status-page-and-status-can-call-a-delivery-overdue-at-different-moments).

## Reads and writes

It opens no file and reads no log. It holds nothing that must survive a restart: a
request that is not settled is still with its sender, and how long something has been owed is
its own observation, which [starts again with it](docs/gotchas.md#the-60-seconds-of-status-start-again-with-the-gateway).

## Ports and adapters

- In: `IngestStream.settle` and `IngestStream.state`, called by the HTTP adapter.
- Out: `Connection`, implemented by facts' `PortConnection`.

What becomes of a request, and its HTTP status:

| Outcome | Meaning | Status |
|---|---|---|
| `Accepted` | every sample is settled, none refused | 204 |
| `SomeRefused` | every sample is settled; these were refused, and always will be | 400 |
| `Unsettled` | some samples may not be written; the sender sends the request again | 503 |
| `Blamed` | a frame of the request ended the stream, and would again | 400 |

A line or a native histogram that is not read makes a 204 a 400, and leaves a 503 a 503. A
request that cannot be read at all is 400 (also one with no `Content-Length`, with two
that differ or with a `Transfer-Encoding`, or with
[a header line that is none](docs/gotchas.md#one-bad-header-line-refuses-the-whole-request): where
its body ends is then anyone's guess), 413 (a
body over 32 MiB, or over 64 MiB decompressed) or 415, and nothing of it is written. The whole table is in
[ADR 0033](../../docs/adr/0033-remote-write-ingestion.md), "The gateway's answers".

## SLA and failure behaviour

- **A good sample is lost in two cases only.** The sender is told `Accepted` or
  `SomeRefused` only when every sample is settled, or could not be put in a frame. No
  `ingest`, an end, a reset, silence and bytes that do not follow the page are `Unsettled`,
  and the sender's repeat writes nothing twice. The two cases, both a 400:
  - **`Blamed`.** `ingest` ended the stream because of a frame (codes 2 to 4). The good
    samples of that frame, those of the frames after it, and those that got code 14 before
    it are not written, and the sender does not repeat them. It takes a bug in the gateway,
    as it judges itself what a frame can carry.
  - **[A series under two spellings](docs/gotchas.md#a-good-sample-is-refused-after-its-series-was-dropped-under-two-spellings)**
    that was dropped between two requests.

  A 400 on a repeat is not always a loss: the sample may be in the log already (code 7), or
  be [one that a failover left out](docs/gotchas.md#a-repeated-request-is-refused-for-a-sample-that-was-accepted-before).
- **One request at a time, one frame in flight.** The gateway has one thread, as `ingest`
  has. A slow request holds up every other one, `/health` and `/status` included. A client
  silent for 5 seconds is dropped; 128 connections can wait.
- **A frame has 10 seconds** (`ACKNOWLEDGEMENT_TIMEOUT` in `compose.py`). They cover its send and its
  acknowledgement, and are the only wait: a connect succeeds or fails at once. Then the
  stream is closed. The deadline
  bounds the silence of `ingest`, not a request: one of several frames may take longer.
  Three consequences:
  - With an `ingest` that hangs, each request waits its own 10 seconds, one after the
    other. The k-th sender in the queue hears after k times 10 seconds. Each of these requests
    leaves a connection that nobody accepted. Once there is no room for more of them (129
    were counted on Linux), a connect fails, and every further sender gets its 503 at once.
  - While `ingest` recovers its log, its socket listens already. A write then waits 10
    seconds for its 503. It is not refused at once, as it is with no `ingest`.
  - A frame given up may still be written, once `ingest` goes on. The sender's repeat is
    then a duplicate.
- **A notification that does not go out is seen after 60 seconds** (`LIMIT_SECONDS`
  in `facts/domain/owed_watch.py`), as a 503 of `/status`. `/health` stays 200: samples can be written, and restarting the
  gateway would deliver nothing.
- **`ingest` may restart between two requests** and nobody notices: a stream that is over
  is found before the next request, and a new one opened.
- **Memory.** The table of ids takes some 1.5 KB for a series of 8 labels, so 1.5 GB at
  its limit of 1,000,000 entries. It is then cleared. On top of it comes one request at a
  time. Its peak, per byte of the decoded body: 12 for text lines of about 100
  bytes with a name, four labels and a timestamp, 76 for lines `m 1`, 82 for empty samples in
  remote write, 123 for lines `x` that are all refused.
  (Measured 2026-12-24 in the project's container: the peak of a process that decodes 4 MiB and
  builds the answer, less what it had with the body alone.)
- **Senders are trusted.** A body may be 64 MiB decoded, and compresses well: 415 bytes with 2
  million empty samples kept the gateway busy for 19 seconds, and by proportion (not run) a
  few KB that decode to 64 MiB hold it for minutes and take gigabytes. Such senders have to be
  kept away by what stands in front.
- **No authentication and no TLS.** It listens on loopback unless told otherwise. What
  stands in front of it does both.

## Testing

The tests run in the gates (AGENTS.md, "Gates"):

- `tests/test_packing.py`: samples to frames;
- `tests/test_owed_watch.py`, `tests/test_owed_watch_machine.py`: how long something has been
  owed, edge by edge and against a model;
- `tests/test_ingest_stream.py`: the stream against an `ingest` that says what the test
  wrote;
- `tests/test_ingest_stream_served.py`, `tests/test_ingest_stream_machine.py`: against a
  real store and `PortServer`, on the test's own thread;
- `tests/test_port_connection_client.py`: the socket;
- `tests/test_ingest_stream_process.py` (`-m process`): against a real `ingest` that is
  killed;
- `tests/test_gateway_http.py`, `tests/test_gateway_server.py`: requests over HTTP, against
  a real store and port, and against an `ingest` that says what the test wrote;
- `tests/test_gateway_transfer_encoding.py`: a request with a `Transfer-Encoding` is refused;
- `tests/test_gateway_header_lines.py`: so is one with a header line that is none;
- `tests/test_text_format.py`, `tests/test_gateway_status.py`, `tests/test_gateway_owed.py`: the
  text format, `/status` and `/health`, and what `/status` says of what is owed;
- `tests/test_gateway_main.py`: the command;
- `tests/test_gateway_process.py` (`-m process`): the gateway and an `ingest` as real
  processes.

```sh
docker compose --profile dev run --rm dev uv run pytest --no-cov tests/test_gateway_http.py
```
