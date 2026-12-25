# 80. The gateway: a request settled on one stream to `ingest`

- Status: Accepted; amended 2026-12-25: HTTP is gone from `ingest`, and the gateway is the
  only way in for the senders; amended 2026-12-25: `/status` says what is owed, and a
  `Transfer-Encoding` and a header line that is none are refused
- Date: 2026-12-24
- Amends: [0065](0065-one-directory-per-process.md) (a fifth process, `gateway`),
  [0079](0079-the-ingest-port-is-a-stream-of-facts.md) (its page: the order a gateway
  keeps, and what it looks labels up by), [0033](0033-remote-write-ingestion.md) (a write can
  be answered 503), [0038](0038-problems-are-facts.md) (`/status` and `/health` through the
  gateway)
- Builds on: [0022](0022-python-prototype-correctness-first-rust-later.md) (the reference is
  written to be read), [0072](0072-ingest-has-one-thread.md) (`ingest` has one thread),
  [0037](0037-labels-normalized-at-ingest.md) (the label rules are `ingest`'s),
  [0033](0033-remote-write-ingestion.md) (a repeated sample is a duplicate),
  [0015](0015-http-ingestion-prometheus-text.md) (the text format)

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
thread, takes one request at a time and keeps one stream to `ingest`. The sections up to
"The state of `ingest` is asked for" are about its core, which knows no HTTP; those after it
are about HTTP.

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

| What happened | Outcome | Status |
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

### HTTP: one thread, one request at a time

- **A thread per connection** lets a slow sender hold up nobody. But there is one stream to
  `ingest`, so the threads need a lock or a queue before it and a hand-over of each answer
  after it.
- **An event loop** needs the same by other means, and an HTTP server that the standard
  library does not have.
- **One loop (chosen):** a request is read, settled and answered, then the next connection
  is accepted. The reasons of ADR 0072 for `ingest` hold here: this is the reference, one
  path from the socket to the answer.

Cost: a slow request holds up every other one, `/health` included. A client may be silent
for 5 seconds, and is then dropped. Nothing is lost by that, as it sends again. A gateway
made for speed takes many connections at once.

### Who is told what

The table above, with what could not be read of a request beside it. An unread line and a
native histogram are lines of the 400, next to the refused samples. A 503 has none of them,
only its reason: the request comes again, and is told them then.

- `sample {i}` is the i-th sample decoded from the request, from 0, whichever frame it went
  in. `ingest`'s own HTTP does not count the samples of a series whose labels it refuses, and
  names that series once. Here labels are judged by `ingest` with each sample, so each sample
  is told.
- `ingest` sends no text from the 101st refusal of a frame on. The name of the code stands
  for it.
- A series with bad labels and no samples is not refused: there is no fact to refuse. 204,
  where `ingest`'s HTTP says 400.

### The text format is Prometheus', but for a list of differences

The gateway reads what Prometheus' lexer and parser read
(`model/textparse/promlex.l`, `promparse.go`), a line at a time, but for the differences
listed below.

- **Python's own idea of blanks and numbers**, as `ingest`'s parser has it, is less code. But
  it makes samples of lines Prometheus refuses, and nobody is told.
- **Refusing the whole request at the first bad line**, as Prometheus does with a scrape,
  would lose the good lines, since a 400 is not sent again.
- **Prometheus' rules, line by line (chosen).** Cost: a line that `ingest` took is refused
  now. It is told by its number, and the others are written.

Accepted by `ingest`'s parser, and refused by the gateway's:

| What | Example | What it became |
|---|---|---|
| `_` in a number | `m 1_0` | 10 |
| digits that are not ASCII | `m ٣` | 3 |
| a NaN with a sign | `m -nan`, `m +nan` | NaN |
| a value too large for a double | `m 1e400` | infinity |
| a timestamp with a sign | `m 1 +5`, `m 1 -5` | 5, -5 |
| a timestamp past 64 bits | `m 1 9223372036854775808` | a sample no log can hold |
| a blank other than space and tab, between two parts or at the line's end | U+00A0, U+0085, U+2028, `\v`, `\f`, a `\r` inside the line | a blank |
| bytes that are not UTF-8 | `m{a="\xff"} 1` | U+FFFD, so two series could become one |
| a metric name Prometheus does not have | `1m 1`, `a-b 1`, `é 1` | a series of that name |

Prometheus refuses each of these too.

Where the gateway is stricter than Prometheus. Each is a refused line, so a 400 that names
it, and its sample is not written:

| What | Prometheus | What it means for a sender |
|---|---|---|
| a label name in quotes, `m{"a"="1"} 1` | a label `a` | it writes plain names. Names outside `[A-Za-z_][A-Za-z0-9_]*` cannot come as text, only by remote write |
| a metric name in quotes, `{"m"} 1` | the metric `m` | the same: `m 1`, or `{__name__="m"} 1` |
| a value right after the name, `m+1`, `m.5` | `m` at 1, `m` at 0.5 | a blank goes between them. More likely the name is one that is not allowed, and a sample of `m` would be wrong without a word |

Where it is laxer. The line is taken, or skipped, and nobody is told:

| What | Prometheus | What it means for a sender |
|---|---|---|
| the name as a label, `{__name__="m"} 1` | refused, no metric name | a series of `m`, as in remote write |
| lines that end in `\r\n` | refused | a file written on Windows can be sent as it is |
| a HELP or TYPE that is none, `# TYPE m nonsense`, or a HELP text that is not UTF-8 | refused | the comment is skipped. gregoreo keeps no metadata, so there is nothing to get wrong |

And where it reads something else:

- **A real newline inside a label value ends the line.** The format asks for `\n` there, two
  characters. Prometheus reads on to the closing quote. Here both parts are lines of their
  own, mostly refused, but a value can hold what looks like a sample, and that is then
  written as one. Reading on would let one missing quote swallow all lines up to the next
  one. For a sender: escape newlines, as the format says.
- **A blank before the name is no part of it.** `m 1` with a blank in front is `m`, where
  Prometheus keeps the blank in the name.
- **`le` and `quantile` stay as they were written.** After `# TYPE m histogram` Prometheus reads
  `le="1"` as `le="1.0"`, and `quantile` of a summary likewise. The gateway skips the TYPE line,
  so it cannot know. For a sender: the same bucket sent as text and scraped by Prometheus can be
  two series, `le="1"` and `le="1.0"`.
- **A NaN has Python's bits**, `0x7ff8000000000000`. Prometheus gives every NaN of a text its
  own, `0x7ff8000000000001`. `ingest` compares bits, so for a sender: the same NaN sample sent
  as text and then by remote write is refused the second time (400), not a duplicate.
- **A NUL byte ends nothing.** At the start of a line, or in a comment, Prometheus takes it for
  the end of the body and drops the rest without a word. The gateway refuses that line, or skips
  that comment, and reads on. For a sender: the good lines after it are written.

### No cap on the lines of a 400

Every refused line, series and sample has a line in the answer. A body made for it gives an
answer of many MB: 415 bytes of zstd with 2 million empty samples made one of 50 MB, and
kept the gateway busy for 19 seconds.

- **A cap**, as `ingest` sends 100 texts a frame, would bound the answer and the memory of the
  errors. But the samples of such a body still have to be decoded and settled, which is most
  of the time, and a real sender with many bad lines would not be told of all.
- **None (chosen).** Senders are trusted: there is no authentication, and one that sends a
  byte at a time holds the gateway anyway.

What would change it: a sender that is not trusted, or a real one whose 400 is so large that
it is cut off by the timeout of the send.

### `/health` and `/status` ask `ingest`

Both send the frame of no facts. `/health` is 200 when it was acknowledged, also with a
problem open: it says that samples can be written. `/status` is 200 with no open problem and
503 with one. Without an answer both are 503 with the reason, and `/status` says
`"status": "unknown"` with no problems.

```json
{
  "status": "unknown",
  "reason": "no acknowledgement from ingest: [Errno 2] No such file or directory",
  "problems": []
}
```

- **`/health` about the gateway alone** would be 200 with nobody to write the samples.
- **The last known problems with "unknown"** would be read as today's.
- `durable_lsn` is not in the body, as the port does not tell it.
- A problem of a kind the gateway does not know, from a newer `ingest`, is still
  "degraded". Its `impact` and `remedy` say that the gateway does not know it.

Cost: a liveness probe on the gateway's `/health` restarts the gateway for a fault of
`ingest`.

### It starts without `ingest`

The two start in any order. A start refused without `ingest` would show a wrong `--socket`
at once, but a restart of both could then fail by its order. Cost: a wrong path shows as a
503 with the reason, at the first request.

### The decoders are there twice

`remote_write.py` and `snappy.py` are copies of `ingest`'s, as a process imports no other's
modules. In `facts` they would be one, but they are not part of the shared language, and
`ingest` loses its own with its HTTP. Until then the same tests hold both.

## Consequences

- `gateway` is the fifth process of ADR 0065. Its composition root is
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

HTTP: `tests/test_gateway_http.py` holds each row of the table of answers, with a real port
and store. `tests/test_gateway_server.py` holds each outcome with and without an unread line,
and an `ingest` that restarts, dies and hangs. `tests/test_text_format.py` has the table
above, `tests/test_gateway_status.py` the bodies of `/status`. `tests/test_gateway_process.py`
(`-m process`) runs both processes. The fuzzer sends good and damaged requests, and compares
what the good ones left in the log with a store written by `append_batch`.

## Amended 2026-12-25: `ingest` has no HTTP

`ingest`'s own HTTP is deleted, with its decoders, its text parser and its `/status`. The
context above describes the time before, and so do the comparisons with what `ingest`'s HTTP
said or its parser took: they say what changed for a sender that moved.

- **A sender changes nothing but the process it reaches.** The paths and the default port,
  8428, are the gateway's.
- **"The decoders are there twice" no longer holds.** The gateway's are the only ones.
- **There is no way back to one process.** The option was to keep HTTP in `ingest` as a second
  way in for small setups. It would keep two sets of answers, two parsers and a slow sender
  that holds up the log. Cost: two processes to run, also for a first try (ADR
  [0081](0081-compose-runs-a-container-per-process.md)).

## Amended 2026-12-25: `/status` says what is owed

`/status` is also 503 once the oldest notification owed has been the same for 60 seconds,
and each known answer has `owed`. The rule, its options and why it is no problem are in ADR
[0038](0038-problems-are-facts.md). What it means for the gateway:

- **It keeps something about `ingest` between two streams,** for the first time: the
  `OwedWatch`, held by `IngestStream` outside its `Stream`. The ids cannot outlive a stream, as
  another `ingest` may give them to other series. The LSN of the oldest means the same on the next one.
- **Every acknowledgement counts,** those of samples and of `/health` too. Options were the
  questions of `/status` alone: a monitor that asks once an hour would then start the wait with
  its question, and hear of a dead `deliver` an hour late.
- **`IngestStream` is given a clock,** `time.monotonic` by default. A wall clock can be set, and
  then nothing would have waited an hour.

## Amended 2026-12-25: a `Transfer-Encoding` is refused

A `POST` with a `Transfer-Encoding` is a 400, whatever its value and its `Content-Length`, before
its path is looked at, and the connection ends. Before, one with a length beside it was read by
that length. For example, a chunked body `13`, `cpu{host="a"} 1 10`, `0` was read as three lines
of text, and the sample was written beside two refused lines. A plain body with the header was
a 204.

- **Decode chunked:** code for a form no remote write sender uses.
- **Go by the length:** HTTP has `Transfer-Encoding` win (RFC 9112, section 6.3), so a proxy in
  front may have ended the request elsewhere, and what follows would be read as another one.
- **Refuse (chosen),** as that RFC allows. Cost: a client that sends `identity`, which
  changes nothing, is refused too.

A `GET` is answered as before: its body is never read, and the connection ends with the answer.

## Amended 2026-12-25: a header line that is none is refused

`http.server` reads a header with Python's parser for mail, which drops what it cannot read and
goes on. What it drops can be the very line that says where the body ends:

| Sent after `Content-Length: 19` | The parser | Before |
|---|---|---|
| `Transfer-Encoding : chunked` | drops it and every line after it, for the blank before the colon | 204 |
| `junk`, then `Transfer-Encoding: chunked` | drops both | 204 |
| `X-A: 1`, a bare CR, `X-B: 2` | reads two lines, where HTTP has one | 204 |

Decided: every line of the header has to be a name, a colon at once, and a value without a CR or a
NUL. Any other makes the request a 400 that names the line by its number, whatever the method and the
path, with nothing sent to `ingest`, and the connection ends. A line may end with LF alone. The
limits stay `http.server`'s: 431 for over 100 lines or one over 65,536 bytes.

- **Only the lines about the length and the coding.** Which ones they are is what cannot be known
  of a line that is not read.
- **The parser's own list of defects.** One line of code, but it has none for a bare CR, a folded
  line or the `From ` of a mailbox.
- **Read the header in the gateway,** and give `http.server` the bytes. It would need the limits,
  and their 431, a second time.
- **Keep the lines as `http.server` reads them, and judge them after it (chosen).**
  `parse_request` is wrapped, and `rfile` stands in for the header's time only. Cost: a method that
  the library calls internal, though its name is public; a new Python that reads the header
  in another way would fail the tests, not pass in silence.

A folded line, one that continues the value of the line before, is allowed by old HTTP. It is
refused too (RFC 9112, section 5.2, allows a 400): no sender folds, and whoever cuts the blanks off
reads a header there.
