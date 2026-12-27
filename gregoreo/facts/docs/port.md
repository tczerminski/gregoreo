# The port: a stream of reported facts

> Version 1. The Python side reads and writes its frames with
> `facts/infrastructure/port_codec.py`; any other implementation is written from
> this page and its vectors. `ingest` listens when it is started with
> `--socket`.

The port is the one way into `ingest`. A client (the gateway, `deliver`) opens
a connection and reports facts, one after another. `ingest` decides which of
them it writes, and acknowledges how far it has got.

Why the protocol is as it is: ADR
[0079](../../../docs/adr/0079-the-ingest-port-is-a-stream-of-facts.md).

The port is not HTTP and does not imitate it. It has no requests, no
responses and no statuses. A client that serves HTTP translates on its own
side (see "The gateway", below).

This page is enough to write a client. The test vectors (`tests/vectors/port/`)
are written from this page, never from the output of a program.

## Terms

- **Reported fact**: a fact a client reports through the port (ADR 0067). `ingest`
  writes it or refuses it.
- **Stream**: the facts of one connection, in the order sent. It ends with the
  connection and is never resumed. What `ingest` has settled of a stream is
  always a prefix of it. There is no order between two streams.
- **Number**: a fact's place in its stream. The first fact is number 1.
  Numbers are not sent with the facts: both sides count.
- **Frame**: consecutive facts of one kind, sent together.
- **Acknowledgement**: `ingest`'s word that every fact up to a number is
  settled.
- **Settled**: durable in the WAL, or needing no write, or refused. A settled
  fact never has to be sent again.
- **Refusal**: a fact `ingest` does not accept as sent. It has a place in
  its frame, a code and a text.
- **Series id**: the number `ingest` gave a series, the same as in the WAL. The
  client sends it in place of the labels.
- **Block**: samples of one time, from one scraper replica, in columns.

## Connection

- A Unix domain socket, `SOCK_STREAM`, mode 0600, in a directory of its own,
  so that a client needs no access to the data directory. Only `ingest`'s user may be
  able to write that directory: whoever else can could put another file at the path.
- The socket's file stays when `ingest` stops, as it does after a crash, and the
  next start replaces it. So the file does not say that `ingest` runs: a connect
  does, and it is refused when nobody listens.
- `ingest` serves several connections in one thread. It takes one whole frame
  from each connection that has one, in turn. One sync may cover several turns.
  A client that sends half a frame and stops delays nobody else.
- `ingest` serves 64 connections at once. It closes one more at once, without a
  word: to the client that is a stream that ended before its first frame. So a
  client keeps its connections open and few, and waits before it tries again.
- `ingest` reads no further frame from a connection whose acknowledgement it
  could not yet send in full. The client is then held back by a full socket,
  so a client must read while it sends.
- When the client closes its sending side, `ingest` settles the whole frames
  it has received, acknowledges them and closes. Part of a frame is dropped.
- An acknowledgement that cannot be sent, as the client is gone, changes
  nothing: the facts stay settled.

## Encoding

- Integers are little-endian: `u8`, `u16`, `u32`, `u64`, and `i64` in two's
  complement. `f64` is IEEE 754, and its bits are kept as sent: a NaN's payload
  and the sign of zero matter.
- `str`: LENGTH `u16`, then that many bytes of UTF-8. Invalid UTF-8 is a body
  that does not follow this page (STREAM_ENDED, code 4), wherever it stands.
- A count is checked against the bytes that are left, never trusted to reserve
  memory. One that cannot fit is code 4 too.
- `labels`: COUNT `u32`, then COUNT pairs of NAME `str`, VALUE `str`, as the
  sender gave them: in any order, with empty values and repeated names
  included. `ingest` judges them, so the client must not tidy them up.
- Times are milliseconds since the Unix epoch, `i64`.
- There is no checksum: the bytes never leave the host's memory. The WAL
  protects what is written.

## Opening

The client sends eight bytes, then may send frames at once:

| Field | Type | Value |
|---|---|---|
| MAGIC | 4 bytes | `GREG` |
| VERSION | `u8` | 1 |
| | 3 bytes | 0 |

`ingest` sends nothing for a version it knows. For any other it ends the
stream (code 1) and reads none of the frames sent after it. Three bytes that are
not 0 are code 1 too. The opening, the first 8 bytes of a frame and STREAM_ENDED
are the same in every version, so that a
client can always read why it was turned away.

## Frames

Both directions use the same frame:

| Field | Type | Meaning |
|---|---|---|
| LENGTH | `u32` | bytes of BODY: 0 to 262,144 |
| KIND | `u8` | what BODY holds |
| | 3 bytes | 0 |
| BODY | LENGTH bytes | must be used up exactly |
| | 0 to 7 bytes | 0, up to the next multiple of 8 |

So every BODY starts at a multiple of 8 in the stream, and the columns in it can
be read where they lie.

`ingest` checks a frame in this order: LENGTH (code 3), then KIND (code 2: any
kind it does not take, its own kinds included), then the three bytes after KIND,
BODY and the padding (code 4). It may end the stream after the first 8 bytes,
without reading the rest. Nothing of a frame that ends the stream is written.

A client checks the frames of `ingest` in the same way, but skips the BODY and
padding of a kind it does not know. On a frame that does not follow this page, a
TEXT over its bound included, it closes the connection and forgets what it was
told of problems in that stream. Its facts that are not settled are reported
again on a new stream (see "When the stream ends") or left to their source.

| Kind | Name | From |
|---|---|---|
| 1 | SAMPLES | client |
| 2 | DELIVERED | client |
| 3 | DELIVERY_FAILED | client |
| 4 | LABELLED_SAMPLES | client |
| 128 | ACKNOWLEDGED | `ingest` |
| 129 | STREAM_ENDED | `ingest` |
| 130 | PROBLEM_OPEN | `ingest` |
| 131 | PROBLEM_CLOSED | `ingest` |
| 132 | OWED | `ingest` |

A client may send frames without waiting for acknowledgements. `ingest`
settles the frames of a stream in order.

A frame is not one atomic write. After a crash, a first part of it may be in the
WAL and the rest not.

`ingest` may write several waiting frames, of one stream or of many, with one
sync, and then acknowledge each. The samples written, their order and the checks'
decisions are the same as if it had taken the frames one by one, but for this:

- where a segment ends may differ, and with it what a client is told of a sample
  at a time already written: accepted, or code 7 or 8;
- where retention runs may differ, and with it which series it drops. Then those
  series' ids and alerts differ too, and so does which samples by id get code 14.

`ingest` never waits for more frames to come. So under load small frames share
syncs, and an idle `ingest` answers at once.

A frame may hold no facts: LENGTH 0 for the two kinds of samples, a COUNT of 0
for the two of delivery. It is acknowledged like any other and takes no number. A client sends one when it has nothing to report and wants
to know that `ingest` is alive.

The limit on LENGTH keeps `ingest` available to its other clients, as it works on
one frame at a time, and bounds the buffer each connection needs. A client should fill its frames, and send the next
ones without waiting.

### SAMPLES (1)

Samples of series whose id the client knows. BODY is blocks, one after another,
to its end. A block:

| Field | Type | Meaning |
|---|---|---|
| TIME | `i64` | of every sample in the block |
| COUNT | `u32` | samples in the block, at least 1 |
| REPLICA | `u32` | the scraper replica, as acknowledged with the series; 0 for none |
| VALUES | COUNT times `f64` | |
| SERIES | COUNT times `u32` | series ids, in the order of VALUES |
| | 0 or 4 bytes | 0, up to a multiple of 8 |

A sample costs 12 bytes, and a block 16 more. The samples of a scrape share
their time, so blocks are long. An id is a place in `ingest`'s own arrays, so
nothing has to be looked up by labels.

Each sample is one fact, numbered in the order it stands. A series may stand in
a block more than once.

A sample goes to the series of its id or nowhere. These are code 4:

- an id `ingest` never gave to a series;
- a REPLICA it did not give in this stream;
- a REPLICA that does not fit the series: its cluster is not the series' cluster
  label, or only one of the two has a cluster;
- with scrapers configured, a series whose own labels hold the replica label.

Two of the rules here can apply to one sample. A REPLICA not given in this stream
is code 4 whatever the id, that of a dropped series included. With any other
REPLICA, the id of a dropped series is refusal 14, and the last two rules are not
asked.

A client that uses only what it was told in this stream meets none of the four. It
must not use an id or a REPLICA learnt in another stream. `ingest` cannot always tell:
ids are never reused, so such an id is taken for the series it always was, though the
client's labels may name another one by now.

### LABELLED_SAMPLES (4)

Samples of series whose id the client does not know. BODY is series, one after
another, to its end:

| Field | Type | Meaning |
|---|---|---|
| LABELS | `labels` | |
| COUNT | `u32` | samples of this series, at least 1 |
| samples | COUNT times | TIME `i64`, VALUE `f64` |

The acknowledgement gives each series its id. Until it comes, the client may go
on sending the series with its labels. A series is defined by its first accepted
sample, so labels alone define nothing.

Each sample is one fact, numbered series by series. The same labels may stand in
a frame more than once.

### DELIVERED (2)

COUNT `u32`, then COUNT facts. Each says that one notification went out:

| Field | Type | Meaning |
|---|---|---|
| NOTIFICATION | see below | which one |
| AT | `i64` | when it was accepted, wall clock |
| RECEIPT_COUNT | `u32` | 0 when nobody was to be told |
| receipts | | RECIPIENT, CHANNEL, TARGET, REFERENCE, each a `str` |

NOTIFICATION:

| Field | Type | Meaning |
|---|---|---|
| ABOUT | `u8` | 0: an alert, 1: a check's closing |
| FACT | `u64` | the fact it tells of, as the audit names it |
| CHECK | `str` | the check's name |
| CHECK_VERSION | `str` | the version of its definition |
| GROUP | `labels` | only when ABOUT is 0; otherwise no bytes at all |

Any other ABOUT is code 4. FACT is copied from the audit and never interpreted
by the client. It is an LSN today, and `ingest` relies on its order. Several
notifications can share it, so only all the fields together name one.

GROUP is copied from the audit too: in the order of its names' bytes, no name twice, and
empty for a check that groups by nothing. Unlike the labels of a sample, which `ingest`
judges as their sender gave them, one out of order or with a repeated name is code 4: only a
bug makes it.

The state the alert reached is not sent. `ingest` knows it from what it owes
and writes it into the fact.

RECIPIENT, CHANNEL, TARGET and REFERENCE are at most 1,024 bytes each, CHECK and
CHECK_VERSION at most 255, and RECEIPT_COUNT at most 16; more is code 4. `ingest`
does not start with a check of a longer name.

GROUP has no bound of its own, so a delivery may fit no frame. A check has one label in
GROUP for each that it groups by, empty where the series has none, and an alert that a new definition
finds firing is in the audit alone, where no record of the log bounds it. Such a delivery cannot be
reported, and `ingest` would refuse it with code 12 if it could. The client sends no frame for it
and goes on with the next; the notification stays owed. The same goes for a DELIVERY_FAILED.

A sink shortens the fields of its receipt to that limit itself, before it returns the
receipt. A receipt is evidence of who was told. A field that is cut still says so, while a report
that is refused for its length means that the notification is told again.

`ingest` writes a large delivery across several records, cut between receipts. One is too
large all the same when its name leaves no room in a record for its largest receipt, which
takes a GROUP of about 60 KiB. It is refused with code 12, the facts beside it are taken, and
the notification stays owed. Reported with smaller receipts it is accepted, unless the name
alone fills a record: then every DELIVERED of it gets code 12, one with no receipts included.

### DELIVERY_FAILED (3)

COUNT `u32`, then COUNT facts. Each says that sending one notification failed:

| Field | Type |
|---|---|
| NOTIFICATION | as above |
| AT | `i64` |
| ERROR_TYPE | `str`, at most 128 characters |
| ERROR_MESSAGE | `str`, at most 512 characters |

The client cuts the two texts. A longer one is code 4.

**The delivery problem.** A DELIVERY_FAILED that is written opens it (PROBLEM_OPEN with ABOUT 1 and
SUBJECT `deliver`), and any accepted DELIVERED closes it, whichever notification that names. So a client
reports what went out first and the failure last, and sends no DELIVERED of a later
notification until its sink works again. A client that reports the failure of the fifth of ten first, and then
the four that went out, closes the problem it has just opened: `/status` is 200 while its receiver is
down, until something has been owed for 60 seconds. An exchange in
`tests/vectors/port/exchanges/` shows a failure that opens the problem and a delivery that closes it.

`ingest` writes only the first failure while the problem is open. The others are settled
without a write. So only one that would be written can be too large for the log (code 12);
the next one that is owed then takes its place.

### ACKNOWLEDGED (128)

`ingest` sends exactly one per client frame, in order, once every fact of the
frame is settled: written and synced, with the checks' decisions made.

| Field | Type | Meaning |
|---|---|---|
| UP_TO | `u64` | every fact up to this number is settled; 0 before the first |
| SERIES_COUNT | `u32` | the series of a LABELLED_SAMPLES frame; otherwise 0 |
| REFUSED_COUNT | `u32` | refusals among the facts of this frame |
| series | SERIES_COUNT times | ID `u32`, REPLICA `u32`, in the order of the frame |
| refusals | REFUSED_COUNT times | PLACE `u32`, CODE `u16`, TEXT `str`, by rising place |

PLACE is the fact's place in the frame, from 1.

ID is the series the labels name once the frame is settled, whether or not this
frame defined it. It is 0 when there is no such series, or when its id does not
fit a `u32`; the client then goes on sending labels. Labels refused with code 5
or 6 name no series, so their ID is 0 too, even if a series with just those labels
was written before there were scrapers configured. When the same labels are
acknowledged more than once, the latest id holds.

An ID may be of a series that was dropped while the frame was being settled.
Samples sent by it get code 14, as for any dropped series.

REPLICA stands for the scraping cluster and the scraper replica the labels named.
It is 0 when they named none, and when ID is 0. The replicas of a cluster share a
series and its id, so the id alone would not say whose sample it is.

**Ids and REPLICAs hold until the stream ends.** A new stream starts with labels.
`ingest` may have restarted with another scrapers' config, under which the same
labels are another series.

The client counts too. If UP_TO is not the number of the frame's last fact,
SERIES_COUNT is not the number of series in its LABELLED_SAMPLES frame (0 for any
other kind), or a refusal's place is not in the frame, one side has a bug: the
client closes the connection and treats the frame as not acknowledged.

A fact up to UP_TO that is not listed was accepted. That includes a fact that
needed no write: a sample already written, or one from a scraper that is not
its cluster's leader.

TEXT is for people and is at most 256 bytes, cut between characters. It is
empty from the 101st refusal of a frame on. An acknowledgement therefore always
fits a frame: a refusal without a text takes 8 bytes and no fact takes fewer than
12, and a series takes 8 bytes here and at least 24 in its frame. Clients act on CODE only.

| Code | Refusal | Kinds |
|---|---|---|
| 1 | no metric name | LABELLED_SAMPLES |
| 2 | a label name given twice | LABELLED_SAMPLES |
| 3 | a label name or value too long | LABELLED_SAMPLES |
| 4 | too many labels | LABELLED_SAMPLES |
| 5 | a replica label without a cluster label | LABELLED_SAMPLES |
| 6 | a cluster label without a replica label | LABELLED_SAMPLES |
| 7 | out of order | both kinds of samples |
| 8 | another value already written at that time | both kinds of samples |
| 9 | too old | both kinds of samples |
| 10 | too far in the future | both kinds of samples |
| 11 | a time the log cannot hold | both kinds of samples |
| 12 | too large for the log | both kinds of samples, DELIVERED, DELIVERY_FAILED |
| 13 | the notification is not owed | DELIVERED, DELIVERY_FAILED |
| 14 | the series was dropped, its id is no longer in use | SAMPLES |

A refusal is permanent, also with a code the client does not know, with two exceptions:
code 14, and code 12 of a DELIVERY_FAILED. The latter is about the state of `ingest` as well
as the bytes: with a delivery problem open the same failure is accepted, as nothing is
written of it. The client does nothing about it. It does not repeat the failure for its own
sake, and reports the next one as any other.

Whether a notification is owed (13) is judged before the size (12). Code 13 is
what a repeated `Delivered` gets: `ingest` cannot tell "already delivered" from
"never owed", as it does not keep every delivery for ever. `deliver` treats the
notification as done.

Code 14 is about the id and not the sample. The client forgets the id. Then it
either reports the refused samples again with their labels, as new facts, in the
order they stood and before any later sample of that series, or leaves the
repeat to its own source.

### How `ingest` judges a sample

In this order. The first rule that applies gives the code. Rules 1 to 3 and 7 are
about labels, so a known series has passed them. A rule about the labels refuses
every sample of the series in the frame. An id of a dropped series is 14 before
any rule of this list (see SAMPLES for what ends the stream first).

1. A label name given twice, even with an empty value: 2. A name may be empty.
2. Labels with an empty value are dropped. An empty value means no label.
3. No `__name__` is left: 1.
4. With scrapers configured: a replica label alone is 5, a cluster label alone
   is 6. A sample from a scraper that is not its cluster's leader is accepted
   and not written. The replica label is removed from the others, so rule 7 does
   not judge it.
5. With retention configured: older than the retention time is 9, further ahead
   than the allowed margin is 10.
6. Not after the newest sample of its series: accepted without a write if the
   same value, bit for bit, is held for that time; 8 if another value is held;
   7 if none is. Held are the samples of the newest closed segment and the active
   one, and each series' newest
   (ADR [0042](../../../docs/adr/0042-local-recovery.md), "Memory is the hot tail").
7. More than 255 labels: 4. A name or value over 255 bytes: 3.
8. A time below 0: 11.
9. The sample, with its series' labels and the decisions it causes, does not
   fit where the log keeps them: 12.

### STREAM_ENDED (129)

The last frame before `ingest` closes a connection on purpose. It may come at
any moment, also on an idle stream or before the client has sent a frame:

| Field | Type |
|---|---|
| CODE | `u16` |
| TEXT | `str` |

| Code | Reason |
|---|---|
| 1 | the opening is not as above, or the version is unknown |
| 2 | unknown kind |
| 3 | LENGTH is over the limit |
| 4 | the body does not follow this page |

TEXT is for people, unless the row of a code gives it a form for programs.

Codes 2 to 4 are about one frame: the first that is not acknowledged. Every
frame before it has been acknowledged, and nothing of it is written. Sent again,
it would end the next stream in the same way, so **the client must not send it
again**. Code 1, and any code not in this table, is about no frame.

## The state of `ingest`

`ingest` tells its clients what is wrong with it, in the same stream. A client
that has no use for it skips these three kinds.

Before the first acknowledgement of a stream, `ingest` sends one PROBLEM_OPEN per
open problem and one OWED. After that, before any acknowledgement, it sends the
difference between its state and what it last told this client. A problem that
opened and closed in between is not mentioned. So the state is complete at the
first acknowledgement and current at every one. A client that wants to stay
current while idle sends frames with no facts.

The order is fixed: every PROBLEM_OPEN, then every PROBLEM_CLOSED, then OWED, then
the acknowledgement. So a client that takes the frames one by one never sees a
moment without a problem while one replaces another.

### PROBLEM_OPEN (130)

| Field | Type | Meaning |
|---|---|---|
| FACT | `u64` | the fact that opened the problem; names it |
| ABOUT | `u8` | 0: a quarantined check, 1: delivery |
| AT | `i64` | when, wall clock |
| SUBJECT | `str` | the check's identity (`name@version`), or `deliver` |
| ERROR_TYPE | `str`, at most 128 characters | |
| ERROR_MESSAGE | `str`, at most 512 characters | |
| OPEN_ALERTS | `u32` | alerts held open by the quarantine; 0 for delivery |
| CAUSE_COUNT | `u8` | 0 or 1: is there a sample the check failed on |
| cause | | FACT `u64`, TIME `i64`, VALUE `f64`, SERIES `labels` |

Sent again with the same FACT, it replaces what was told before. An ABOUT the
client does not know is still an open problem. A character is a Unicode code
point. The labels of the cause's SERIES are in the order of their names' bytes,
and no name comes twice.

### PROBLEM_CLOSED (131)

FACT `u64`: the problem named so is over.

### OWED (132)

| Field | Type | Meaning |
|---|---|---|
| COUNT | `u64` | notifications decided and not yet delivered |
| OLDEST | `u64` | the oldest one's fact; 0 when COUNT is 0 |

## When the stream ends

It can also end without a word: `ingest` crashed, stopped, or could not write
its log. The client sees the end of the stream or a reset connection, which
mean the same.

**A send that fails does not mean that `ingest` said nothing.** When a frame ends the
stream, `ingest` sends STREAM_ENDED and closes, with the client's later frames unread.
The client's next send then fails, while the acknowledgements of earlier frames and
STREAM_ENDED are still there to be read. So after a failed send the client reads what is
left, to the end of the stream or a reset, before it decides what to report again. A
client that gives up at the failed send never learns which frame was to blame. It
reports that frame again on every new stream, and each ends in the same way, for ever.

A fact without an acknowledgement then has an unknown fate: it may be written
or not. The client opens a new connection, whose numbers start at 1 again, and
reports those facts again in the same order, except a frame that codes 2 to 4
blame. It sends every series with its labels again, as the old ids no longer
hold. That is safe:

- a sample already written is accepted again, or, once `ingest` no longer
  holds it, refused as out of order (code 7). Either way it is in the log;
- a `Delivered` already written gets code 13.

A new reason to end a stream needs no new client: whatever the code, the
stream has ended and the unacknowledged facts are open.

## What a frame cannot carry

A client must not send a string over 65,535 bytes or a fact that does not fit
one frame. It refuses such a fact itself, towards its own source. It splits
everything else into as many frames as needed.

## The gateway

This is the gateway's side, not part of the protocol. It holds the only
mention of HTTP.

- A request becomes facts in one or more frames. The sender is answered once all
  of them are settled.
- A frame holds facts of one request only.
- All accepted: 204. Any refused: 400 with the texts.
- Any code 14: 503, whatever the other refusals. The gateway forgets the id, the
  sender repeats, and the series goes with its labels. A 400 would make the
  sender drop a good sample.
- The stream ended first: 503, also when some refusals were already known, so
  that the sender repeats and no good sample is lost.
- The one exception is the request whose frame codes 2 to 4 blame: 400 with the
  text. A 503 would make its sender repeat it for ever, and end the shared
  stream for everyone each time. The gateway judges what it can itself, such as
  UTF-8, so that a sender cannot bring this about: code 4 then means a bug in the
  gateway.
- `/health`: a frame with no facts was acknowledged in time.
- `/status`: 200 when no problem is open, 503 when one is, and 503 when there is
  no stream or its state is not complete yet. 503 also when COUNT has been above 0 and
  OLDEST the same for 60 seconds: that notification does not go out. The gateway measures that itself, over all its streams.
- What the gateway looks labels up by is its own choice. The sender's bytes are the
  fastest: a series known to the stream is then neither decoded nor compared label by
  label. The reference uses the decoded pairs, in the sender's order.
- A sample joins the current block if it has its time and replica. Otherwise it
  starts a new one. So the samples keep the sender's order. When a request has
  series with and without an id, all its samples keep the sender's order across
  the two kinds of frames, as one series can be spelled in two ways and the
  gateway cannot tell. The reference then sends the whole request with labels.
- The gateway keeps no queue on disk and repeats nothing: the sender does.

## Changing the protocol

- A new kind or a new code does not change VERSION. An `ingest` that does not
  know a kind ends the stream with code 2. A client skips a kind it does not
  know.
- Any change to the bytes described here is a new VERSION. While nothing is
  deployed, `ingest` knows exactly one version (ADR 0042).
- Replication with Raft changes no bytes: an acknowledgement then waits for a
  majority, FACT holds the global id, and a node that is not the leader ends
  the stream with a new code, at once and unprompted, so `deliver` learns it
  before it sends anything. That code's row will give TEXT the form of the
  leader's address. Nodes do not talk to each other here.

## Example

The client opens the stream and reports two samples of `up{job="api"}`: 1.0
at time 1000 and 0.0 at time 500. The second is out of order. Nothing is wrong
with `ingest`. It is a new log, so the series gets the id 1. Times this small need an
`ingest` without a retention time: with one, both samples would be too old (code 9).

Opening:

```text
47 52 45 47                  GREG
01                           version 1
00 00 00                     zeros
```

LABELLED_SAMPLES, 72 bytes:

```text
40 00 00 00                  length 64
04                           LABELLED_SAMPLES
00 00 00                     zeros
02 00 00 00                  2 labels
08 00 5f 5f 6e 61 6d 65 5f 5f   "__name__"
02 00 75 70                  "up"
03 00 6a 6f 62               "job"
03 00 61 70 69               "api"
02 00 00 00                  2 samples
e8 03 00 00 00 00 00 00      time 1000
00 00 00 00 00 00 f0 3f      1.0
f4 01 00 00 00 00 00 00      time 500
00 00 00 00 00 00 00 00      0.0
```

`ingest` answers with OWED, as this is the first acknowledgement, and then
ACKNOWLEDGED, once the first sample is synced:

```text
10 00 00 00                  length 16
84                           OWED
00 00 00                     zeros
00 00 00 00 00 00 00 00      none owed
00 00 00 00 00 00 00 00      no oldest

49 00 00 00                  length 73
80                           ACKNOWLEDGED
00 00 00                     zeros
02 00 00 00 00 00 00 00      settled up to number 2
01 00 00 00                  1 series
01 00 00 00                  1 refusal
01 00 00 00                  id 1
00 00 00 00                  no replica
02 00 00 00                  place 2
07 00                        out of order
29 00                        a text of 41 bytes
73 65 72 69 65 73 20 31 3a 20   "series 1: "
73 61 6d 70 6c 65 20 61 74 20 35 30 30 20   "sample at 500 "
69 73 20 6e 6f 74 20 61 66 74 65 72 20 31 30 30 30   "is not after 1000"
00 00 00 00 00 00 00         padding
```

The next sample of the series, 1.0 at time 2000, goes by its id, in SAMPLES:

```text
20 00 00 00                  length 32
01                           SAMPLES
00 00 00                     zeros
d0 07 00 00 00 00 00 00      time 2000
01 00 00 00                  1 sample
00 00 00 00                  no replica
00 00 00 00 00 00 f0 3f      1.0
01 00 00 00                  id 1
00 00 00 00                  zeros
```
