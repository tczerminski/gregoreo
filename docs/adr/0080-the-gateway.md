# 80. The gateway: a request settled on one stream to `ingest`

- Status: Accepted; the core exists, HTTP in the gateway is planned
- Date: 2026-12-24
- Amends: [0065](0065-one-directory-per-process.md) (a fifth process, `gateway`),
  [0079](0079-the-ingest-port-is-a-stream-of-facts.md) (its page: the order a gateway
  keeps, and what it looks labels up by)
- Builds on: [0022](0022-python-prototype-correctness-first-rust-later.md) (the reference is
  written to be read), [0072](0072-ingest-has-one-thread.md) (`ingest` has one thread),
  [0037](0037-labels-normalized-at-ingest.md) (the label rules are `ingest`'s),
  [0033](0033-remote-write-ingestion.md) (a repeated sample is a duplicate)

## Context

`ingest` takes samples in two ways: over HTTP, and through its port, a stream of facts on
a Unix domain socket. HTTP is to leave it, so that slow senders, large bodies and formats
are no longer the concern of the one process that writes the log. Something then has to
stand between the senders and the port. That is the gateway.

The two sides do not fit by themselves. A sender makes a request, gets one answer for all
of it, and either forgets the samples or sends them again. The port knows no requests: it
has frames, numbers, ids that hold as long as the connection, and refusals one by one. The
gateway has to make one of the other without losing a sample, and without having a sender
repeat what can never succeed.

## Decision

Decided: a process `gateway`, in `gregoreo/gateway/`, which imports only `facts` and
itself, and speaks to `ingest` by the port's page like any other client. It has one
thread, takes one request at a time and keeps one stream to `ingest`. This record is about
its core, which has no HTTP.

### One frame in flight

The gateway sends a frame, reads to its acknowledgement and sends the next.

- **A window of frames**, which the page allows, saves a round trip per frame and lets
  `ingest` write several under one sync. But both sides can then wait on full sockets
  unless the client reads while it sends, and the client has to find the frame that an end
  blames.
- **One (chosen)** has neither problem: the frame in hand is always the one meant.

Cost: a round trip per frame. Python is the reference; a gateway made for speed uses a
window.

### The sender's order is kept whole

If every series of a request has an id, all its samples go by id. If one has none, all go
with labels, in the sender's order.

- **A frame of each kind** has the fewest bytes. But the request loses its order, and one
  series can be spelled in two ways: another order of the labels, a label with an empty
  value, two replicas of a scraping cluster. With only the second spelling known,
  `m{b="2",a="1"} 2 2000` and `m{a="1",b="2"} 3 3000` would arrive as 3000, then 2000, and
  the good sample at 2000 would be refused as late.
- **Both kinds of frames, changed as the samples come**, keep the order. But a request that
  alternates makes a frame per sample, and a frame is a sync at least.
- **One kind per request (chosen).**

Cost: label bytes for known series whenever a request brings a new one, and in every request
of a sender that keeps sending a series `ingest` refuses. By the figures of ADR 0079 that is
178 bytes a sample instead of 12, for series of 8 labels. What binds another implementation
is the order, not this way to keep it.

Frames are filled to the limit, and a block or a series is cut where the frame is full. A
series cut there has its labels sent twice. Starting it in a new frame would save those
bytes and send more frames.

### The table of ids

The key is the label pairs as the sender gave them, in their order.

- **Normalized labels** would make one entry of two spellings. But the rules for that are
  `ingest`'s (ADR 0037), and a second copy could disagree.
- **The bytes of the request** save the decoding of a known series. But each format then
  needs a table of its own. It is the way for a gateway made for speed.
- **Pairs as sent (chosen).** Cost: a tuple hashed per sample, and an entry per spelling.

The latest id told for a key holds, and an id of 0 takes the entry away. The table goes with
its stream, as `ingest` may have restarted with another scrapers' config.

It holds at most 1,000,000 series and is cleared when it is full. Without a limit, a sender
whose labels never repeat would fill the memory. Dropping the entry used longest ago would
need a note of every use. Cost of clearing: with more live series than the limit, the table
never settles.

What an entry costs, for a series of 8 labels with 158 bytes of labels (the series of
`bench/port_layouts.py`):

| Series | Bytes per series | The same, with label names shared |
|---|---|---|
| 100,000 | 1,509 | 1,138 |
| 1,000,000 | 1,500 | 1,129 |

So a full table is 1.5 GB. Counted 2026-12-24 with `tracemalloc` in the project's container
(CPython 3.14.11, 64-bit): an `IngestStream` settles requests of 5,000 new series each
against a `Connection` that gives every series an id, and what is still allocated at the end
is divided by the series. In the first column every string is an object of its own, as a
decoder makes them. In the second, equal label names are one object, which a decoder could
do. The figures are CPython's objects, so they hold for this implementation only.

What would change the limit: gateways with less memory than that, or with more live series.

### What the gateway refuses itself

Only what no frame can carry: a label name or value over 65,535 bytes, labels that leave no
room for one sample, a time outside 64 bits. Everything else is for `ingest` to judge,
labels included, so that a sample has one code whichever way it came. A request with nothing
left to send is answered without `ingest`.

### What becomes of a request

| What happened | Outcome | Planned status |
|---|---|---|
| all settled, none refused | `Accepted` | 204 |
| all settled, some refused | `SomeRefused`, each with its index in the request | 400 |
| a series was dropped (code 14) | `Unsettled` | 503 |
| the stream ended, or no answer in time | `Unsettled` | 503 |
| codes 2 to 4 of an end: this frame is to blame | `Blamed` | 400 |

- **An end outweighs refusals already known.** With a 400 the sender would drop the samples
  nobody has judged yet.
- **Blame outweighs everything.** The frame would end every stream it is sent on, for ever,
  and the stream is shared by all senders. The frames after it are not sent, so samples in
  them are lost with the 400. It takes a bug in the gateway.
- **After code 14 the rest of the request is still sent**, and only then are the ids
  forgotten, under every spelling and replica. So one repeat is enough, however many series
  were dropped. Stopping at the first would cost a 503 for each frame with a dropped series.
- **The gateway repeats nothing.** Reporting the dropped samples again itself would save the
  sender a round, but needs an order between them and later samples of the same series. The
  sender has the request and repeats it anyway.

An acknowledgement that does not fit is a bug on one side, and the frame is then not
acknowledged. It does not fit if its number, its count of series or a place is not the
frame's, if the frame never went out whole, or if it is the stream's first and OWED was not
told before it. In the last case the gateway would otherwise have to make up what is owed.

### What belongs to a stream lives and goes with it

The connection, the ids, the count of facts and the state told are one inner object, made at
the connect and dropped at the end. Fields of the gateway, each reset at an end, would work
until one is added and its reset forgotten; an id kept so could write a sample to another
series. There is no state machine: there is a stream or there is none, and no call returns
between a frame and its acknowledgement with the stream left open.

Any exception between the two, an interrupt included, closes the stream. The
acknowledgement left over would otherwise be read as the next frame's.

### A stream that ended between two requests

With one frame in flight, nothing may come between requests. So anything to read there means
that the stream is over. The gateway looks before each request and opens a new stream if so.
Finding out by the failed send would cost one sender a 503 after every restart of `ingest`.
Inside a request it does not reconnect: the ids of the frames to come belong to the old
stream.

### One deadline per frame, of 10 seconds

The deadline runs from the start of a frame's send to its acknowledgement. It is the only
wait: on Linux a connect to a Unix socket succeeds or fails at once. When it has passed, the stream is closed with nothing more read. A send that fails
because `ingest` is gone does read to the end, within the same deadline, as the reason may
still be there.

- **A timeout per call on the socket** never ends with an `ingest` that sends a byte now and
  then.
- **A deadline per request** would give a request that needs longer a 503 each time it is
  sent, for ever.
- **A deadline per frame (chosen).**

Consequences: with an `ingest` that hangs, requests wait one after another, so the k-th sender
hears after k times 10 seconds. That holds while the listener's backlog has room for the
connections given up (129 were counted on Linux). After that a connect fails, and the 503
comes at once. While `ingest` recovers its log, its socket listens already,
and a write waits 10 seconds for its 503.

### The state of `ingest` is asked for

`state` sends a frame of no facts, and answers from what was told up to its acknowledgement.
What the last request brought would be free, but as old as that request. A timer that asks
would be one more thing for the one thread to do. Cost: a round trip per question, and up to
the deadline with an `ingest` that hangs.

## Consequences

- `gateway` is the fifth process of ADR 0065. Its composition root will be
  `gregoreo/gateway/compose.py`.
- The limit of a frame's BODY, `MAX_LENGTH`, is in `facts/domain/port.py`, as a domain
  cuts by it and may not import the codec.
- **A good sample can still be lost with a 400**, in two cases. One is a frame that is
  blamed, as said above: it takes a bug in the gateway. In the other a sender spells one series in
  two ways, retention drops the series, and one spelling gets the new id while the other
  keeps the old one. A request with both by id writes the later sample, the earlier one
  gets code 14, and on the repeat it is late. The gateway cannot tell that the two are one
  series. Accepted: it takes such a sender and a drop at once, and the other way is a
  second copy of the label rules.
- The page of the port says that a request with both known and new series keeps the
  sender's order, and leaves open what a gateway looks labels up by.

## How it is held

`tests/test_packing.py` counts frames to the byte. `tests/test_ingest_stream.py` gives the
stream every answer and every end the page allows, and some it does not.
`tests/test_ingest_stream_machine.py` draws requests, restarts, drops and cut connections,
and compares the log with one written by `append_batch`.
`tests/test_port_connection_client.py` is the socket against a scripted peer, on the test's
clock. `tests/test_ingest_stream_process.py` kills a real `ingest`. `tests/test_architecture.py`
holds what the gateway may import, and that it has one thread.
