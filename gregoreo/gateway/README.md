# gateway

The process that will take HTTP from the senders of samples and report to `ingest`
through its port ([port.md](../facts/docs/port.md)), so that `ingest` needs no HTTP
([ADR 0080](../../docs/adr/0080-the-gateway.md)).

**HTTP is not there yet.** What exists is the core: the samples of one request go in,
become frames of the port, are settled on one stream to `ingest`, and an outcome comes
out. No command starts it. Senders still use the HTTP of `ingest`.

## What it holds

```mermaid
flowchart LR
  subgraph core["gregoreo/gateway (core)"]
    D["domain: pack()"]
    A["application: IngestStream<br/>(IngestStream.Stream)"]
    P(["port Connection, Connect"])
    A --> D
    A --> P
  end
  C["adapters/port: PortConnection<br/>(a Unix domain socket)"] -. implements .-> P
  C --> I[ingest]
  H["adapters for HTTP (planned)"] -.-> A
```

- `domain/packing.py`: `pack` turns the samples of a request into frames, and refuses
  what no frame can carry.
- `application/ingest_stream.py`: `IngestStream`, the use case. `settle` reports a
  request, `state` asks how `ingest` is. What holds only as long as one connection does
  (the ids, the count of facts, the state told) is in the inner `Stream`.
- `application/ports.py`: `Connection` and `Connect`, the port the application owns.
- `adapters/port/port_connection.py`: `PortConnection`, the socket.
- `docs/`: the [gotchas](docs/gotchas.md).

Terms are defined in the [glossary](../../docs/glossary.md), decisions in the
[ADRs](../../docs/adr/README.md).

## Reads and writes

It opens no file and reads no log. It holds nothing that must survive a restart: a
request that is not settled is still with its sender.

## Ports and adapters

- In: `IngestStream.settle` and `IngestStream.state`. Their caller will be the HTTP
  adapter.
- Out: `Connection`, implemented by `PortConnection`.

What becomes of a request, and the HTTP status it is meant for:

| Outcome | Meaning | Planned status |
|---|---|---|
| `Accepted` | every sample is settled, none refused | 204 |
| `SomeRefused` | every sample is settled; these were refused, and always will be | 400 |
| `Unsettled` | some samples may not be written; the sender sends the request again | 503 |
| `Blamed` | a frame of the request ended the stream, and would again | 400 |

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
  has.
- **A frame has 10 seconds** (decided; the timeout is an argument of `connect`, and
  the process that will pass it is not there yet). They cover its send and its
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
- **`ingest` may restart between two requests** and nobody notices: a stream that is over
  is found before the next request, and a new one opened.
- **Memory.** The table of ids takes some 1.5 KB for a series of 8 labels, so 1.5 GB at
  its limit of 1,000,000 entries. It is then cleared.

## Running and testing

There is nothing to run yet. The tests run in the gates (AGENTS.md, "Gates"):

- `tests/test_packing.py`: samples to frames;
- `tests/test_ingest_stream.py`: the stream against an `ingest` that says what the test
  wrote;
- `tests/test_ingest_stream_served.py`, `tests/test_ingest_stream_machine.py`: against a
  real store and `PortServer`, on the test's own thread;
- `tests/test_port_connection_client.py`: the socket;
- `tests/test_ingest_stream_process.py` (`-m process`): against a real `ingest` that is
  killed.

```sh
docker compose --profile dev run --rm dev uv run pytest --no-cov tests/test_ingest_stream.py
```
