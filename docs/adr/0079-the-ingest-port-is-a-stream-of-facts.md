# 79. The ingest port is a stream of reported facts

- Status: Accepted; amended
  2026-12-24 by [0080](0080-the-gateway.md): the order a gateway keeps, and what it looks
  labels up by; amended 2026-12-25: HTTP is gone from `ingest`, and the port is the only way in;
  amended 2026-12-25: `ingest` takes DELIVERED and DELIVERY_FAILED; amended 2026-12-27 by
  [0088](0088-the-port-takes-bundles-and-no-fact-is-accepted-twice.md): a bundle is one frame that
  passes whole or not at all, and has two acknowledgements of its own
- Date: 2026-12-24
- Amends: [0037](0037-labels-normalized-at-ingest.md) (where the label rules
  live), [0044](0044-the-check-language-and-the-config-compiler.md)
  ("Decision 7": what the port is, and "reported fact" in place of
  "submission"), [0052](0052-linux-only.md) (`SOCK_SEQPACKET` is not used),
  [0065](0065-one-directory-per-process.md) (the port exists),
  [0067](0067-facts-form-a-causal-dag.md) (wording),
  [0072](0072-ingest-has-one-thread.md) (a second listener in the same loop)
- Builds on: [0032](0032-serve-and-query-are-separate-processes.md) (`ingest`
  is the only writer), [0036](0036-target-language-rust.md) (Python is the
  reference, Rust the fast one), [0004](0004-series-definitions-and-ids.md)
  (series ids), [0038](0038-problems-are-facts.md) (problems)

## Context

`ingest` is the only process that writes the WAL. Whatever another process
learns has to reach it: samples from the gateway that will take HTTP over,
deliveries from `deliver`, later check definitions, ticks and drops. ADR 0044
decided that there is one port for all of them, and left open what goes over it.

Until now the only way in for another process was HTTP. That is made for senders
elsewhere, and has three faults between two processes of one host:

- **The labels come with every sample.** A scrape names the same series each
  time, and `ingest` looks each one up by its labels again.
- **One answer per request, after it.** A sender that wants the next request on
  its way has to open more connections, and their order is then lost.
- **`ingest` can only answer.** It cannot tell a client that a check was
  quarantined, or, one day, that this node is no longer the leader.

The clients are few, local and trusted. One is to be written in Rust. So the
bytes are a contract, and have to suit a reader that works on arrays.

## Decision

Decided: a client opens a connection to a Unix domain socket and reports facts,
one after another. `ingest` writes or refuses each, and acknowledges how far it
has got. The bytes and every rule about them are in
[port.md](../../gregoreo/facts/docs/port.md), which is enough to write a client.
This record says why they are so.

`ingest --socket PATH` serves the port beside HTTP. HTTP leaves `ingest` when the
gateway takes it, and the port is then the only way in.

### A stream, not requests

A connection is a stream. Its facts are numbered 1, 2, 3, ... by both sides, and
the numbers are not sent. A frame carries many facts of one kind. `ingest` settles
the frames in order, and sends one acknowledgement for each: "every fact up to
number N is settled". The client may send the next frames meanwhile.

*Settled* means that the client never has to send the fact again: it is synced in
the WAL with the checks' decisions, or it needed no write, or it was refused. The
refused ones are listed, each with its place in the frame, a code and a text.

After a lost connection the client opens a new stream and reports again whatever
was not acknowledged, in the same order. That writes nothing twice, as a sample
with the same series, time and value is a duplicate (ADR 0033).

Options:

- **HTTP over the socket.** Every language has a client. But it brings the last two
  faults above along, and a parser of headers for a peer on the same host.
- **A number chosen by the client for each frame.** An acknowledgement could then
  come in any order. But nothing here settles out of order, so the numbers would
  carry no news, and `ingest` would have to judge a number given twice or one left
  out. Counting (chosen) has no such case.
- **An acknowledgement per fact.** For samples it is as many messages as facts.
- **An acknowledgement now and then**, for several frames. It saves a few small
  sends. But the client could not tell which frame a refusal is about without
  one more number, and an idle one could not ask "are you alive?" with a frame of
  no facts. One per frame (chosen) answers both.

### Samples by id, in columns

The first time, a series goes with its labels (LABELLED_SAMPLES). The
acknowledgement gives its id, the one the WAL uses. From then on its samples go by
id (SAMPLES), in blocks: one time and one scraper replica, then a column of values
and a column of ids. The samples of a scrape share their time, so a block is long.

Bytes per sample, for one scrape of 2,000 series with 8 labels each (158 bytes of
labels per series on average), one sample per series:

| Layout | Bytes per sample |
|---|---|
| labels with every sample (LABELLED_SAMPLES) | 178 |
| rows of id, time and value (computed: 4 + 8 + 8) | 20 |
| blocks, 1 time in the frame | 12.0 |
| blocks, 20 times | 12.2 |
| blocks, 200 times | 13.6 |
| blocks, a time of its own for every sample | 32.0 |

Counted 2026-12-24 on frames made by `port_codec.encode`, their heads included, and
divided by the samples. They are sizes, so they hold on any machine.
`python -m bench.port_layouts` prints them again, with the sizes in protobuf and after
compression given below.

Options:

- **Labels with every sample.** Nothing to remember on either side. But almost 15 times
  the bytes, and a lookup by labels per sample, for ever.
- **Protobuf**, as in remote write. The same scrape is 190.5 bytes per sample in it, or
  18 after snappy, as every series carries its labels. It also needs a library, or a
  decoder by hand: the one for remote write took 62% of the time in the profile of ADR
  0014.
- **Rows.** Simplest to write. But 20 bytes, and a reader has to pick the values out
  one by one.
- **Columns (chosen).** Every column starts at a multiple of its field's size, so a
  reader can use it where it lies. The cost is the last row of the table: a sender that
  gives each series a time of its own is worse off than with rows.

**The id is `ingest`'s own**, not a number the client chooses. A chosen number would
need a table from it to the id, in `ingest`, for every client.

**What was told holds until the stream ends.** A new stream starts with labels again.
Ids themselves are never reused, so keeping them would nearly work. But `ingest` may
have restarted with another scrapers' config, under which the same labels name another
series, and nothing in an id would show it. The cost: after a reconnect every series
goes with its labels once.

**A dropped series.** Retention can drop a series whose id a client still uses, also
while that client's frame is on its way. Its samples get a code of their own (14), and
the rest of the frame is written. The client forgets the id and goes back to labels.
Ending the stream instead would punish a client that did nothing wrong.

**A scraper replica has a number too**, told with the id. Two replicas of a cluster
share a series and its id, so by the id alone nobody could say whose sample it is, and
the choice of a leader (ADR 0034) would stop working.

### State before the acknowledgement

`ingest` tells its clients what is wrong with it, in the same stream: problems that
opened, problems that closed, and how many notifications it owes. Before the first
acknowledgement it tells all of it, and before each later one what has changed. So a
client that has read an acknowledgement knows the state as of that frame, including a
problem this very frame caused.

Options were a request for the state (a question, and the port takes facts only), a
message at every change (sent also to a client that does not read, so either memory
grows or messages are dropped) or this. The cost: an idle client hears nothing. It
sends a frame of no facts when it wants to know.

### A refusal is about a fact, an end about the stream

- A fact that `ingest` will not take is **refused**, and the stream goes on. The code
  comes from the type of the error, never from its text. No code means "something
  else": a client drops what is refused, so an unknown error reported as a refusal
  would lose a sample in silence.
- Bytes that do not follow the page **end the stream**, with a code, and nothing of
  that frame is written. After a frame that cannot be read, nobody knows where the
  next one starts. The client must not send it again.

So the rules on labels (ADR 0037) are judged by `ingest`, not by the client. The client
sends labels as it got them, a name given twice included.

The page also fixes the order of the rules, so that a sample with two faults has one code
in every implementation. HTTP shares that order, and there it changed the words of some
400s, not their status. An example is a sample that would elect a scraping leader, with a
label too long and a time below 0. The answer named the time before, and names the label
now, as it did for a sample that elects nobody.

### 256 KiB to a frame

The BODY of a frame has at most 262,144 bytes, which is 21,844 samples by id. The limit
bounds the buffer of a connection, and how long one frame keeps the only thread from
the other clients.

A larger frame would save nothing. The WAL syncs each record of up to 64 KiB, so a
full frame is already 9 records and 9 syncs (546,253 bytes of WAL; counted at the
medium, for series already defined). Small frames are what costs: the same samples in
219 frames of 100 are 219 syncs.

An acknowledgement has to fit a frame as well. Texts are therefore cut to 256 bytes, on
the first 100 refusals of a frame. With every sample of a full frame refused, that is
at most 200,368 bytes. Clients act on the code only.

What would change the limit: a WAL that syncs more than 64 KiB at once.

### The Python `ingest` writes one frame per sync

The page allows several waiting frames, of one client or of many, to be written under
one sync. That is what makes small frames cheap under load, and it is meant for an
implementation made for speed. The Python `ingest` does not do it: each frame is one
`append_batch`. It is the reference that the fast one is compared with, and a frame
alone is the simplest thing to compare. Which frames share a sync depends on timing, so
the two are compared by facts and decisions, not by bytes.

The Python `ingest` also turns blocks back into samples with labels and sends them
through the same admission as HTTP. A second way in by id would have saved a lookup,
and would have had the rules on order and leaders written twice.

### Unix socket, stream, no checksum, no compression

- **`SOCK_SEQPACKET`** keeps the boundaries of messages, so no LENGTH would be needed.
  But a message has to fit the socket's send buffer. With Linux's default of 212,992
  bytes the largest that went through was 212,960, and a full frame was refused
  (`EMSGSIZE`). The frame's limit would then depend on a setting of the host.
  `SOCK_STREAM` (chosen) does not have that limit.
- **Shared memory** would save the copy through the kernel. But a client that dies while
  it writes leaves half a frame behind, both sides still need something to wake each
  other with, and `ingest` has to copy the bytes before it judges them, as the client
  could change them meanwhile.
- **Compression.** With zstd the frame of 2,000 samples above is 3.8 bytes per sample
  instead of 12 (its ids follow one another and its values are regular, so real ones
  gain less). The bytes never leave the host's memory, so there is no network to save,
  and `ingest`'s one thread would have to unpack them.
- **A checksum** would guard against damage on a path that has none. The WAL's records
  have theirs.

### Who is served, and when

- **One frame per client per round** of the loop, beside one HTTP request and one step
  of the compaction. Taking all that has arrived would let one busy client hold up the
  others. The cost is a round per frame.
- **No call on a connection waits.** Half a frame stays with its connection until the
  rest is there. A client that does not read its acknowledgement is not read either, so
  it fills its own socket and stops, and memory stays bounded.
- **64 connections at once.** One more is accepted and closed at once, without a word.
  Without a limit, a client that leaks connections takes every descriptor, and then the
  log cannot open its next segment and the process ends. The log holds a descriptor per
  retained segment, so under the usual limit of 1,024 these 64 leave it some 950, and more
  segments need a higher limit anyway. 64 frames not whole yet are 16 MiB at most. More
  streams would not write faster, as `ingest` has one thread. Left waiting in the
  backlog instead, a client that leaks would see nothing wrong. The cost: such a client
  keeps the others out until it ends.

The loop stays where it was, in the HTTP adapter, and is given the port as a type of its
own (`IngestPort`), as no adapter imports another. It moves out when HTTP goes.

### The socket's file

- **Mode 0600.** Only the user `ingest` runs as, and root, can connect, in a directory
  nobody else can write (the socket is made and replaced by its name). That is all
  the access control there is, and why a client is trusted, for instance with the
  number of replica names it reports.
- **It stays after a stop**, as after a crash, and the next start replaces it. A stop
  that removed it by name could remove the file of another `ingest` started there since,
  and a start has to cope with a crash's file anyway.
- **A stale file is told by connecting to it.** If someone answers, the start is refused
  (exit 2). Only a refused connection means stale. A file with the owner's process id
  could name another process by then, and a lock file is one more file to keep. The
  cost: two `ingest`s started at the same moment on one stale file can both find it
  stale, and the later one takes the name. It takes a wrong config, and the lock on the
  data directory still guards the log.
- **Anything else than a socket, a symlink included, is refused**, never replaced.
- The socket is made before the log is opened, since opening the log writes. A path that
  cannot be used leaves the data directory as it was.

### What ends the process

Whatever a client does wrong ends its own connection only: bad bytes, a reset, silence.
Whatever the store raises ends `ingest` (exit 70), with no acknowledgement to anyone, as
over HTTP (ADR 0072). Memory may be half applied then, and only recovery from the WAL
makes it whole.

That includes an error the table of codes does not know. Then the samples `ingest` did
accept are durable and nobody was told. The client reports the frame again, which writes
nothing twice, and `ingest` ends again: loud, and nothing is lost. A code sent instead
would make the client drop a sample nobody judged.

## Measured through the port

`python -m bench.ingest_profile` sends the samples it profiles for ADR 0014 through the
port too: 20,000 series of 4 labels, 10 scrapes, one client, each frame acknowledged
before the next is sent. The first scrape goes with labels, the other nine by id. The
calls are counted at `ingest`'s own socket, and the writes and syncs of the WAL at the
medium.

| Samples per frame | Scrapes | Samples | Frames | Bytes in, per sample | Bytes out, per sample | Receives | Sends | WAL writes | WAL syncs |
|---|---|---|---|---|---|---|---|---|---|
| 100 | the first, with labels | 20,000 | 200 | 88.61 | 8.241 | 401 | 200 | 200 | 200 |
| 100 | the others, by id | 180,000 | 1,800 | 12.24 | 0.24 | 3,600 | 1,800 | 1,800 | 1,800 |
| 2,000 | the first, with labels | 20,000 | 10 | 88.53 | 8.013 | 21 | 10 | 30 | 30 |
| 2,000 | the others, by id | 180,000 | 90 | 12.01 | 0.012 | 180 | 90 | 90 | 90 |

- **The size of a frame hardly changes the bytes, but decides the calls.** From 100
  samples to 2,000 the bytes by id fall by 2%, and receives, sends and syncs by 20 times.
  That is why a client should fill its frames.
- **A frame costs two receives and one send**, whatever its size, and the opening of the
  stream one receive more. A frame larger than the kernel's buffer for the socket would
  take more. The waits of the loop (`select`) are not counted.
- **A known series brings no labels.** The first scrape is 89 bytes per sample here and
  not 178 as in the table above, as these series have 4 labels, and shorter ones. By id
  the two agree: 12.0, whatever the labels.
- **The first scrape writes more**, as the series' definitions go to the WAL with it: 3
  records per frame of 2,000, against 1.

Run 2026-12-24 in the project's container. No clock is read for these figures.

## Consequences

- **A client holds state**: ids and replica numbers per stream, the count of facts, and
  what it has not had acknowledged. A client that only knows how to send a request is no
  longer enough.
- **A frame is not atomic.** After a crash a first part of it can be in the WAL. The
  client reports the whole frame again. (Amended below: a BUNDLE is.)
- **"Out of order" can mean "already written".** `ingest` holds only the newest samples
  in memory, so a resend of an older one gets code 7. It is in the log. A client that
  repeats after a lost connection does not count that as a loss.
- **Two ways in, for now.** Until HTTP leaves `ingest`, a slow HTTP sender holds up the
  port's clients too, as ADR 0072 says of every request.
- **A sample by id costs the same work as one with labels** in the Python `ingest`. The
  columns pay off in Rust.
- The protocol has a version, in the opening of a stream. A new kind of frame or a new
  code does not change it, a change of the bytes described does. While nothing is
  deployed, `ingest` knows one version (ADR 0042).
- Replication (ADR 0032, amended 2026-12-22) needs no other bytes: a node that is not
  the leader ends the stream with a new code.

## How it is held

The vectors in `tests/vectors/port/` are written from the page, not from a program's
output, and any implementation can be held to them. `tests/test_port_codec.py` reads
them. `tests/test_stream_machine.py` draws whole streams and holds the log to one written
by `append_batch`, byte for byte. `tests/test_port_connection.py` takes each step of a
connection's life. `tests/test_port_ends.py` ends streams in every way, a death before any
acknowledgement among them, and reports again what was not settled.
`tests/test_port_process.py` does it with a real `ingest` that is killed.

## Amended 2026-12-25: the port is the only way in

HTTP is gone from `ingest`; the gateway takes it (ADR [0080](0080-the-gateway.md)). In this
record that changes:

- `--socket` is required, and `ingest` has no `--host` and no `--port`. A default path was the
  option. It would let a sender's setup from before start an `ingest` that nobody reaches,
  without a word.
- A round of the loop is one frame per client and one step of the compaction. The loop is in
  `gregoreo/ingest/adapters/port/serving.py`, beside `PortServer`, and takes it by its own
  type: `IngestPort` is gone.
- "Two ways in, for now" no longer holds: no slow HTTP sender holds up the port's clients.

## Amended 2026-12-25: deliveries go through the port

`ingest` takes the kinds DELIVERED and DELIVERY_FAILED. A frame of either is one call of the
store's `report_delivered` or `report_delivery_failed`
(ADR [0082](0082-delivered-names-its-notifications.md)), so 500 notifications sent together
are one record and not 500. What is refused, and why, is in that record.

The labels of a notification's group are held to their order, unlike those of a sample. They
are a copy of what the audit says, so one that differs is a bug of the client, and ends the
stream. Sorting them instead would hide it.

## Amended 2026-12-27: what a client sends is a report

A fact is only what is in the WAL already. Where this record says "reported fact", or "fact", of what a
client sends and `ingest` has not written, read **report**: a stream is of reports, and numbers,
acknowledgements and refusals are of them. `ingest` writes a fact for a report, or refuses it, or
answers that it is so already. The title stays, as other records name it.

## Amended 2026-12-27: decisions come in bundles

ADR [0088](0088-the-port-takes-bundles-and-no-fact-is-accepted-twice.md) adds a kind of frame for
decisions, BUNDLE, at first a check's definition and its removal. In this record that changes:

- "A frame carries many facts of one kind": a bundle may mix reports of several kinds of fact. The frame's kind
  says that it is a bundle.
- "One acknowledgement for each" stays. For a BUNDLE it is ACCEPTED or REFUSED in place of
  ACKNOWLEDGED.
- *Settled* holds for a refused bundle as a whole: nothing of it is written, those of its reports
  without a fault included.
- "A refusal is about a fact, and the stream goes on" stays, but one refusal refuses the whole bundle.
- "A frame is not atomic" holds for samples and deliveries. A bundle is one record of the log.
- "That writes nothing twice" had two reasons, a duplicate sample and a delivery no longer owed. A
  bundle has a third: each report names the fact it replaces, and the bundle how far its client had
  read.
