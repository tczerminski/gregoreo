# The port: a stream of reports

> Version 1. The Python side reads and writes its frames with
> `facts/infrastructure/port_codec.py`; any other implementation is written from
> this page and its vectors. `ingest` listens when it is started with
> `--socket`.

The port is the one way into `ingest`. A client (the gateway, `deliver`, `gregoreo checks`) opens
a connection and sends reports, one after another. `ingest` decides for which of
them it writes a fact, and acknowledges how far it has got.

Why the protocol is as it is: ADR
[0079](../../../docs/adr/0079-the-ingest-port-is-a-stream-of-facts.md), and for bundles ADR
[0088](../../../docs/adr/0088-the-port-takes-bundles-and-no-fact-is-accepted-twice.md).

**Observations come in a stream and each is judged alone; decisions come in a bundle and pass
together.** A sample or a delivery has happened, and one that is refused takes nothing from the
others in its frame. A check's definition or removal is somebody's decision. A client sends
those that belong together in one BUNDLE, and `ingest` writes all of them or none.

The port is not HTTP and does not imitate it. It has no requests, no
responses and no statuses. A client that serves HTTP translates on its own
side (see "The gateway", below).

This page is enough to write a client. The test vectors (`tests/vectors/port/`)
are written from this page, never from the output of a program.

## Terms

- **Report**: what a client sends through the port. It is no fact yet: `ingest` writes a fact for it,
  or refuses it, or answers that it is so already.
- **Fact**: what is in the WAL, and nothing else. It has an LSN, a report has a number.
- **Stream**: the reports of one connection, in the order sent. It ends with the
  connection and is never resumed. What `ingest` has settled of a stream is
  always a prefix of it. There is no order between two streams.
- **Number**: a report's place in its stream. The first report is number 1.
  Numbers are not sent with the reports: both sides count.
- **Frame**: consecutive reports, sent together. Its KIND says what they are: samples, deliveries,
  failed deliveries, or a bundle.
- **Acknowledgement**: `ingest`'s answer to one frame, its word that every report up to a number is
  settled. For a BUNDLE it is ACCEPTED or REFUSED, for any other frame ACKNOWLEDGED. What this page
  says of acknowledgements holds for all three.
- **Settled**: `ingest` is done with the report: it is durable in the WAL, or needed no write, or is
  refused. So its fate is known, and it never has to be sent again to learn it. With a refused bundle
  every report of it is settled, those without a fault too: none is written. One without a fault may
  stand in the next bundle, where it is a new report with a new number.
- **Refusal**: a report `ingest` does not accept as sent. It has a place in
  its frame, a code and a text.
- **Bundle**: reports of one BUNDLE frame, accepted or refused as a whole.
- **Entity**: what a report of a bundle, and the fact written for it, is about: a check, by its name.
- **In force**: the fact that holds for an entity now. For a check it is its latest definition; a
  check that was never defined, or was removed, has none.
- **LSN**: a fact's place in the WAL, and its identity there. A later fact has a greater one, and none
  has 0. Not its *number*, which is its place in the stream.
- **Newest end**: the LSN of the latest fact that ended an entity, today the latest removal of a
  check, whichever check it was; 0 before the first. The log has one.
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
  nothing: the reports stay settled.

## Encoding

- Integers are little-endian: `u8`, `u16`, `u32`, `u64`, and `i64` in two's
  complement. `f64` is IEEE 754, and its bits are kept as sent: a NaN's payload
  and the sign of zero matter.
- `str`: LENGTH `u16`, then that many bytes of UTF-8. Invalid UTF-8 is a body
  that does not follow this page (STREAM_ENDED, code 4), wherever it stands.
- A *character* is a Unicode code point, in every limit that counts characters.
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
BODY and the padding (code 4, but 2 for a FACT_KIND it does not know in a BUNDLE). It may end the stream after the first 8 bytes,
without reading the rest. Nothing of a frame that ends the stream is written.

A client checks the frames of `ingest` in the same way, but skips the BODY and
padding of a kind it does not know, and of a kind that only clients send. On a frame that does not follow this page, a
TEXT over its bound included, it closes the connection and forgets what it was
told of problems in that stream. Its reports that are not settled are reported
again on a new stream (see "When the stream ends") or left to their source.

| Kind | Name | From |
|---|---|---|
| 1 | SAMPLES | client |
| 2 | DELIVERED | client |
| 3 | DELIVERY_FAILED | client |
| 4 | LABELLED_SAMPLES | client |
| 5 | BUNDLE | client |
| 128 | ACKNOWLEDGED | `ingest` |
| 129 | STREAM_ENDED | `ingest` |
| 130 | PROBLEM_OPEN | `ingest` |
| 131 | PROBLEM_CLOSED | `ingest` |
| 132 | OWED | `ingest` |
| 133 | ACCEPTED | `ingest` |
| 134 | REFUSED | `ingest` |

A client may send frames without waiting for acknowledgements. `ingest`
settles the frames of a stream in order.

A frame is not one atomic write, unless it is a BUNDLE. After a crash, a first part of a frame of
samples or deliveries may be in the WAL and the rest not. A bundle is there whole or not at all.

`ingest` may write several waiting frames, of one stream or of many, with one
sync, and then acknowledge each. The samples written, their order and the checks'
decisions are the same as if it had taken the frames one by one, but for this:

- where a segment ends may differ, and with it what a client is told of a sample
  at a time already written: accepted, or code 7 or 8;
- where retention runs may differ, and with it which series it drops. Then those
  series' ids and alerts differ too, and so does which samples by id get code 14.

`ingest` never waits for more frames to come. So under load small frames share
syncs, and an idle `ingest` answers at once.

A frame may hold no reports: LENGTH 0 for the two kinds of samples, a COUNT of 0 for the two of
delivery and for BUNDLE. It is acknowledged like any other and takes no number. A client sends one
when it has nothing to report and wants to know that `ingest` is alive.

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

Each sample is one report, numbered in the order it stands. A series may stand in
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

Each sample is one report, numbered series by series. The same labels may stand in
a frame more than once.

### DELIVERED (2)

COUNT `u32`, then COUNT reports. Each says that one notification went out:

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
takes a GROUP of about 60 KiB. It is refused with code 12, the reports beside it are taken, and
the notification stays owed. Reported with smaller receipts it is accepted, unless the name
alone fills a record: then every DELIVERED of it gets code 12, one with no receipts included.

### DELIVERY_FAILED (3)

COUNT `u32`, then COUNT reports. Each says that sending one notification failed:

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

### BUNDLE (5)

Decisions that pass together or not at all: checks defined and checks removed.

| Field | Type | Meaning |
|---|---|---|
| LOG_ID | 16 bytes | the id of the log the client read |
| READ_UP_TO | `u64` | the LSN up to which it had read that log when it decided; 0 for nothing |
| COUNT | `u32` | 0 to 4,096 |
| reports | COUNT times | as below |

Each report:

| Field | Type | Meaning |
|---|---|---|
| FACT_KIND | `u8` | the kind of fact the report is to become, 1: a check is defined, 2: a check is removed |
| REPLACES | `u64` | the LSN of the fact in force that this one replaces or ends, as the client read it; 0 when it read of none |
| content | `str` | by FACT_KIND |

| FACT_KIND | Name | Content | At most |
|---|---|---|---|
| 1 | CHECK_DEFINED | DEFINITION, the check's canonical definition | 16,384 bytes |
| 2 | CHECK_REMOVED | CHECK, the check's name | 255 bytes |

The fields are judged in the order they stand, each as soon as it is read, and the first fault gives
the code. A COUNT over 4,096 is code 4 before any report is read. Any other FACT_KIND is code 2, as an
unknown kind of frame is, before REPLACES is read. It is not skipped: a bundle without one of its
reports is another bundle. A content over its bound, or not UTF-8, is code 4.

Whether the content is valid is not judged here but with the bundle. `{}` is a good DEFINITION for
this section and is refused with code 16. How a canonical definition is written, to the byte, is
in [formats.md](formats.md#the-stored-definition). Two definitions are the same if their bytes are.

**Where a client reads LOG_ID, READ_UP_TO and REPLACES.** From the audit, the file `audit.log` in the
data directory. Its bytes are in [formats.md](formats.md#the-audit-log), which is all a client needs to
read it:

- LOG_ID is in its first record. A log keeps its id for as long as it lives, and one made in an
  emptied directory has another.
- READ_UP_TO is the SOURCE_LSN of the last entry, of any kind, of one unbroken read from the first
  entry on, and 0 when there is none: a place in the WAL, not an offset in `audit.log`. **It is never
  taken from ACCEPTED**: the LSN of a client's own fact does not say that the client has seen what
  others ended before it.
- REPLACES is the LSN of the check's definition in force after that same read, 0 when it has none.
  An entry of kind 14 is a [definition](formats.md#a-definition-in-the-audit-and-in-a-snapshot), and
  its SOURCE_LSN is that LSN. One of kind 1 is a [removed
  check](formats.md#a-removed-check-in-the-audit), and ends it, unless a definition of the same name
  has the same SOURCE_LSN: then that one is in force.

All three are of one read. The audit is written after the WAL, so a read may be behind. That is safe:
what was decided on too little is refused with 15 or 19. The entries of a bundle are one write of the
audit, so a read has all of them or none.

`up` defined for the first time, by a client that read an audit with no entries. LOG_ID is `00` to
`0f` in all the examples:

```text
b8 00 00 00                  length 184
05                           BUNDLE
00 00 00                     zeros
00 01 02 03 04 05 06 07      LOG_ID
08 09 0a 0b 0c 0d 0e 0f
00 00 00 00 00 00 00 00      read up to 0
01 00 00 00                  1 report
01                           CHECK_DEFINED
00 00 00 00 00 00 00 00      replaces none
91 00                        a definition of 145 bytes
7b 22 64 65 62 6f 75 6e 63 65 22 3a 6e 75 6c 6c 2c   {"debounce":null,
22 6d 61 74 63 68 65 72 22 3a   "matcher":
7b 22 5f 5f 6e 61 6d 65 5f 5f 22 3a 22 75 70 22 7d 2c   {"__name__":"up"},
22 6d 61 78 5f 67 61 70 22 3a 6e 75 6c 6c 2c   "max_gap":null,
22 6e 61 6d 65 22 3a 22 75 70 22 2c   "name":"up",
22 72 65 73 6f 6c 76 65 5f   "resolve_
64 65 62 6f 75 6e 63 65 22 3a 6e 75 6c 6c 2c   debounce":null,
22 73 65 6d 61 6e 74 69 63 73 22 3a 31 2c   "semantics":1,
22 74 68 72 65 73 68 6f 6c 64 22 3a 30 2e 35 2c   "threshold":0.5,
22 74 79 70 65 22 3a 22 74 68 72 65 73 68 6f 6c 64 22 7d   "type":"threshold"}
```

`up` removed, by a client that read up to 900 and found it defined at 500:

```text
29 00 00 00                  length 41
05                           BUNDLE
00 00 00                     zeros
00 01 02 03 04 05 06 07      LOG_ID
08 09 0a 0b 0c 0d 0e 0f
84 03 00 00 00 00 00 00      read up to 900
01 00 00 00                  1 report
02                           CHECK_REMOVED
f4 01 00 00 00 00 00 00      ends the fact at 500
02 00 75 70                  "up"
00 00 00 00 00 00 00         padding
```

### ACKNOWLEDGED (128)

`ingest` answers each client frame with exactly one acknowledgement, in order, once every report of
the frame is settled: written and synced, with the checks' decisions made. This is the one for every
kind but BUNDLE.

| Field | Type | Meaning |
|---|---|---|
| UP_TO | `u64` | every report up to this number is settled; 0 before the first |
| SERIES_COUNT | `u32` | the series of a LABELLED_SAMPLES frame; otherwise 0 |
| REFUSED_COUNT | `u32` | refusals among the reports of this frame |
| series | SERIES_COUNT times | ID `u32`, REPLICA `u32`, in the order of the frame |
| refusals | REFUSED_COUNT times | PLACE `u32`, CODE `u16`, TEXT `str` |

PLACE is the report's place in the frame, from 1. The places rise, none twice; anything else does
not follow this page.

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

The client counts too. If UP_TO is not the number of the frame's last report,
SERIES_COUNT is not the number of series in its LABELLED_SAMPLES frame (0 for any
other kind), or a refusal's place is not in the frame, one side has a bug: the
client closes the connection and treats the frame as not acknowledged.

A report up to UP_TO that is not listed was accepted. That includes a report that
needed no write: a sample already written, or one from a scraper that is not
its cluster's leader.

TEXT is for people and is at most 256 bytes, cut between characters. It is
empty from the 101st refusal of a frame on. An acknowledgement therefore always
fits a frame: a refusal without a text takes 8 bytes and no report takes fewer than
12, and a series takes 8 bytes here and at least 24 in its frame. Clients act on CODE only, together with
the kind of the frame that it refuses: 12 is final for a sample, and may pass later for a bundle.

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

A refusal of this table is permanent, also with a code the client does not know, with two exceptions:
code 14, and code 12 of a DELIVERY_FAILED. The latter is about the state of `ingest` as well
as the bytes: with a delivery problem open the same failure is accepted, as nothing is
written of it. The client does nothing about it. It does not repeat the failure for its own
sake, and reports the next one as any other.

Whether a notification is owed (13) is judged before the size (12). Code 13 is
what a repeated `Delivered` gets: `ingest` cannot tell "already delivered" from
"never owed", as it does not keep every delivery for ever. `deliver` treats the
notification as done.

Code 14 is about the id and not the sample. The client forgets the id. Then it
either reports the refused samples again with their labels, as new reports, in the
order they stood and before any later sample of that series, or leaves the
repeat to its own source.

### ACCEPTED (133)

The acknowledgement of a BUNDLE that passed. All of it is in force: written and synced as one record
of the WAL, with the checks' decisions made and the audit written, but for what needed no write.

| Field | Type | Meaning |
|---|---|---|
| UP_TO | `u64` | every report up to this number is settled |
| COUNT | `u32` | the reports of the bundle |
| | 4 bytes | 0 |
| LSNS | COUNT times `u64` | the fact of each report, in the order of the bundle |

COUNT has no bound but LENGTH. A client compares it with the bytes left divided by 8, or works out
the size in 64 bits: in 32 bits 2^29 times 8 is 0. Then it compares it with the number of reports it
sent, and closes the connection if they differ.

An LSN is that of the fact written now, or of an earlier one when the same was in force already. It
is 0 for the removal of a check that had nothing in force, so also for a removal reported again. A
client may use the LSN of a definition as the REPLACES of its next report about that check: if
somebody changed the check since, that report is refused.

A check that raises as it is told of the series it takes is quarantined, and its bundle stays accepted. The
client is told by PROBLEM_OPEN, before ACCEPTED like any news of the state. On its first bundle of a
stream it is told every open problem, those of other checks too. Its own are those whose SUBJECT is the
identity of a check that it defined: the name, `@`, and the first 16 hex digits of the SHA-256 of the
definition's bytes.

A definition written at 900, the first report of its stream:

```text
18 00 00 00                  length 24
85                           ACCEPTED
00 00 00                     zeros
01 00 00 00 00 00 00 00      settled up to number 1
01 00 00 00                  1 report
00 00 00 00                  zeros
84 03 00 00 00 00 00 00      its LSN, 900
```

A bundle of no reports, before any report of the stream:

```text
10 00 00 00                  length 16
85                           ACCEPTED
00 00 00                     zeros
00 00 00 00 00 00 00 00      settled up to number 0
00 00 00 00                  no reports
00 00 00 00                  zeros
```

### REFUSED (134)

The acknowledgement of a BUNDLE of which at least one report is refused. Nothing of the bundle is
written.

| Field | Type | Meaning |
|---|---|---|
| UP_TO | `u64` | every report up to this number is settled, those of this bundle included |
| COUNT | `u32` | refusals, at least 1 |
| refusals | COUNT times | PLACE `u32`, CODE `u16`, LSN `u64`, TEXT `str` |

PLACE is the report's place in the bundle, from 1. The places rise, none twice; anything else does
not follow this page. A report that is not listed had no fault of its own, was refused with its
bundle, and may stand in the next one. LSN is explained with codes 15 and 19. With any other
`ingest` sends 0, and a client ignores it.

TEXT is as in ACKNOWLEDGED: for people, at most 256 bytes, empty from the 101st refusal on. So with
every one of 4,096 reports refused the body has 91,148 bytes, and fits a frame.

| Code | Refusal | Reported again unchanged |
|---|---|---|
| 12 | the bundle does not fit one record of the log; PLACE is of the first report that does not | may fit once some of it is in force |
| 15 | another fact is in force than the one REPLACES names; LSN is that fact's, or 0 when none is in force | refused again |
| 16 | the content is not valid, or is of semantics that `ingest` does not implement, or is another definition of the version in force, or a removal has REPLACES 0 | refused again |
| 17 | a second report about one entity in the bundle; PLACE is of the second | refused again |
| 18 | too many checks, too many bytes of definitions, or too many pairs of a check and a series; PLACE is of the first report with no room | may fit once there is room; if a removal made it, a first definition then gets 19. Too many pairs: may fit once some of it is in force, or fewer series are there |
| 19 | something ended after READ_UP_TO; LSN is the newest end | refused again |
| 20 | this is not the log that the client read: LOG_ID is another log's, or READ_UP_TO is beyond the end of this one; PLACE is 1 | refused again |

"Refused again" holds for as long as the same is true of the log. If somebody else has meanwhile
put into force just what the bundle asks for, it is accepted without a write (rules 1 and 2 below).
A client treats a code that it does not know as refused again.

The client counts here too. If UP_TO is not the number of the bundle's last report, the COUNT of
ACCEPTED is not that of the bundle, or a PLACE is not in it, one side has a bug: the client closes
the connection and treats the bundle as not acknowledged. The same goes for ACKNOWLEDGED in answer
to a BUNDLE, and for ACCEPTED or REFUSED in answer to any other frame.

An example: a report with REPLACES 500, when the one in force is at 1200:

```text
1f 00 00 00                  length 31
86                           REFUSED
00 00 00                     zeros
01 00 00 00 00 00 00 00      settled up to number 1
01 00 00 00                  1 refusal
01 00 00 00                  place 1
0f 00                        another in force
b0 04 00 00 00 00 00 00      the one at 1200
03 00 6f 6c 64               "old"
00                           padding
```

### How `ingest` judges a bundle

All reports are judged before anything is written. If any is refused, the bundle is. Every report is
judged against the log as it was before the bundle, never against what an earlier report of the same
bundle would change. Below, the *end of the log* is the LSN where its next record will begin.
An LSN is *beyond* it only if it is greater: one equal to the end passes, as READ_UP_TO and as
REPLACES.

**First the bundle.** One of no reports is accepted, whatever its LOG_ID and READ_UP_TO. Otherwise, in
this order, and nothing else is judged once one applies:

1. LOG_ID is not the id of this log: 20 at place 1.
2. READ_UP_TO is beyond the end of the log: 20 at place 1, too. What the client read is not in this
   log. A client that sends LOG_ID and READ_UP_TO
   of one read meets it only where a data directory was put back from a copy, and only until that
   log has grown past READ_UP_TO
   ([gotchas](gotchas.md#a-data-directory-put-back-from-a-copy-can-take-an-old-bundle)).

**Then each report by itself.** The first of these that applies gives the code:

1. It is not valid: 16, whatever REPLACES says. Such a report is about no check, so no other report of
   the bundle gets 17 because of it. Not valid are:
   - a definition that is not canonical, by every rule of the semantics that `ingest` implements. So
     one of other semantics is refused, also where an earlier release has put just those bytes into
     force: the check does not run, and an answer that it is so already would say that it does;
   - a definition with other bytes than the one in force and the same version, the first 16 hex digits
     of their SHA-256: the log tells definitions apart by name and version;
   - a removal with REPLACES 0. Its name is asked for nothing: the empty name is judged like any
     other, though no check has it, and a definition with an empty name is 16.
2. An earlier report of the bundle is about the same check: 17. A definition and a removal of one
   check are two reports about it.

**Then each report by what is in force.** The first of these five rules that applies decides:

1. The same is in force already, a definition of the same bytes, and REPLACES is not beyond the end
   of the log: accepted and not written, whatever else REPLACES says. Its LSN is that of the fact in
   force.
2. A removal of a check that has nothing in force, with a REPLACES not beyond the end of the log:
   accepted and not written. Its LSN is 0. What it asks for is so already.
3. REPLACES is the LSN of the fact in force: it fits.
4. A definition with REPLACES 0, nothing is in force, and READ_UP_TO is not below the newest end:
   it fits.
5. Anything else is refused. If only READ_UP_TO kept it from rule 4, the code is 19 and LSN the newest
   end. Otherwise the code is 15 and LSN that of the fact in force, 0 when there is none.

So a REPLACES beyond the end of the log fits nothing: no fact stands there yet, and one that comes
to stand there later is not the one the client meant.

What the rules hold to: a client changes a check only if its report names the fact in force, or it had
read past the newest end. It need not have written that fact, nor have read of it. Say a client defines
`hot` and loses the answer, another removes it, and a third defines the same bytes at 1300. The first
client's repeat is accepted with 1300 (rule 1), and with REPLACES 1300 it may then change `hot`. It
replaces just what it had asked for.

**Last, the room**, asked only when no report was refused, in this order; the first that applies is the only one told:

- 18: at most 100,000 checks may be defined, and all definitions in force together may have
  33,554,432 bytes. Both are counted in the state that the bundle would leave, so with 100,000
  checks a bundle that removes one and defines another passes, in either order. Each refuses only a
  bundle that leaves more of what it counts than there was. So a definition can be replaced by a
  shorter one even where the limit is already exceeded.

  Each limit is counted by itself. What makes room, a removal or a shorter definition, is counted
  first, wherever it stands, and is never the one refused. The others are then counted in their
  order, and PLACE is of the first that goes past the limit, or past what there was if that is more.
  If both limits are passed, PLACE is the earlier of the two. So with 100,000 checks a bundle that
  defines `a`, defines `b` and removes `c` is refused at place 2.
- 12: what is written has to fit one record, 65,536 bytes. A bundle takes 12, and in it a first
  definition of d bytes d + 4, one that replaces another d + 12, and a removal of a name of n bytes
  n + 30. Reports that need no write take nothing. So 257 first definitions of 250 bytes fit, or 3 of
  the greatest. The sizes are here to plan by. Whether a bundle fits a client does not work out from
  them, as it cannot know which reports need a write: it reports the bundle, and reads 12.
- 18 again, for the pairs: the definitions to be written may bring at most 1,000,000 pairs of a
  check and a series that its matcher takes, by the series there are as the bundle is judged. A definition that is so
  already brings none. A removal brings none, and makes no room here; nor does the definition that is replaced.
  PLACE is of the first report with which the sum passes the bound. A bundle has one refusal of 18 at
  most.

**A lost answer.** `hot` is in force from 500. A client reports another threshold for it, with
REPLACES 500. It is written at 900, the answer is lost, and the client reports the same bundle again:

- nothing changed since: rule 1. The answer is 900, and nothing is written;
- somebody defined it differently at 1200: rule 5, code 15 with 1200. Accepted, the repeat would
  undo that change in silence;
- somebody removed `hot` at 1200: rule 5, code 15 with 0.

**What READ_UP_TO is for.** `new` is defined for the first time, by a client that read up to 800:
REPLACES 0, written at 900. The answer is lost, and somebody removes `new` at 1200. The repeat says
again that it replaces nothing, and nothing is in force. By REPLACES alone it would bring the
removed check back. But the newest end is 1200, above 800: rule 5, code 19 with 1200.

The price of keeping one newest end: a first definition gets 19 also when what ended was another
check. The client reads again.

### What a client does after a refused bundle, or none

- **15 or 19: read the audit again, from its first entry**, and look for
  definitions and removals above the old READ_UP_TO of any check of the bundle, not only of the
  refused ones. A fact whose LSN the client was given in ACCEPTED is its own, and no news to it.
  - There is none: the client may by itself report the same decisions as a new bundle, with the
    LOG_ID, READ_UP_TO and REPLACES of the new reading. Three times at most, then a person looks.
    It need not wait for the audit: `ingest` writes that before it answers anybody, so a reading begun
    after the refusal has the fact that the refusal is about.
  - There is one: somebody else decided about that check since. A person decides what holds. A
    client that took over the new LSN by itself would undo that decision, which is what the
    rules are there to prevent. It is not enough that the same is in force as before: `new` above
    was defined and removed in between, and nothing is in force, as at first.
- **20:** everything the client has read, every REPLACES included, is about another log, or about more
  than this one holds, as after a copy was put back. It does not report again by itself: it reads the
  audit anew, and what it wanted is decided anew.
- **16, 17:** the bundle has to be mended. One 16 depends on what is in force, and not on the report
  alone: a definition with other bytes than the one in force and the same version.
- **12, 18:** the client says so to whoever asked. It never divides a bundle by itself: that would
  give up "as a whole". Whoever asked may: fewer checks to a bundle pass where 12, or 18 for
  the pairs, refused them together. A single check that takes more than 1,000,000 series passes in no
  bundle, and needs a narrower matcher.
- **No answer, and STREAM_ENDED blames this frame** (codes 2 to 4): the client does not report it
  again. It would end every stream in the same way.
- **No answer otherwise**, as the stream ended without one: the client reports **the identical
  bundle** again on a new stream, byte for byte, never one made from a new reading. The bundle may have been
  written, and others may have changed its checks since. A new reading would take over the LSNs of
  those changes, and the repeat would then fit and undo them. The identical one is accepted without
  a write, written for the first time, or refused.

A client does not have to wait for the answer to one bundle before it sends the next, but a bundle
that builds on another one waits for the other's answer. And a bundle with a removal moves the
newest end: a client reads the audit again after it, before it reports a first definition. A
definition that replaces another needs no new reading: the LSN from ACCEPTED is its REPLACES.

A refusal speaks of this report and not of an earlier one. A bundle that was written, and one of whose
checks somebody changed since, is refused when it is repeated, unless it was changed back. What became
of it is in the audit.

**One log, two shards.** A data directory that is copied and started beside the first gives two logs with one
LOG_ID for ever, and neither `ingest` can tell a bundle that was meant for the other: a second shard
starts in a new directory, never in a copy.

### The easiest mistakes of a client

- **A repeat built from a new reading.** After a lost answer it takes over the LSNs of what others
  did since, passes, and undoes it. The repeat is the identical bundle, byte for byte.
- **READ_UP_TO taken from ACCEPTED.** It says that the client saw what ended before its own fact. It did
  not, so a check that somebody removed comes back. READ_UP_TO comes from the audit alone.
- **A first definition after the client's own removal, with the READ_UP_TO from before it.** The
  removal moved the newest end, so the answer is 19. Read the audit again first.
- **Not reading while sending.** `ingest` stops reading from a client whose answers it cannot send,
  and each then waits for the other.

### How long an answer takes

No limit is set on it. `ingest` has one thread, and a bundle holds it until each new check has taken every
series it matches. That is one step for each pair of a check and a series, of which one bundle brings at most
1,000,000 ("Last, the room"). That bounds the pairs and not the whole time: the matching costs time too, also
where a check takes no series. On a shard of 100,000 series 440 checks that brought 1,000,000 pairs took 17.2 s, and
362 that brought none 21.7 s, on one laptop. The counts and times measured are in
[checks-cost.md](../../../docs/bench/checks-cost.md#a-bundle-that-defines-checks). All other clients wait
as long, those that report samples too.

A client that waits for ten seconds sees nothing in that time: no frame, and no end of the stream. A new
connection is not served before the bundle is done either.
A client may give up waiting, and closes the connection. That does not call the bundle back: it may be
written all the same. So the client reports the identical bundle again, as after any lost answer, and that is
safe. If the first was written and nobody changed its checks since, nothing is written again: each definition
gets the LSN it got then, and each removal 0.

Before it connects again a client waits. One that never gives up waits longer after each failure in a
row. One that gives up soon may wait the same short time after each: `gregoreo checks` waits 0.1 s, for 10 s
in all (ADR [0090](../../../docs/adr/0090-checks-are-defined-with-a-command.md)). So a client waits after a
connection that was closed without a word, too, which is also what it sees while `ingest` has no room
for one more (see "Connection"). The gateway has no such delay, as it repeats nothing: it connects when its next
request comes.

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
   not judge it. As this comes before rule 9, a sample of a series whose labels are too large is accepted
   from such a scraper, without a write, while the same one from the leader gets 12.
5. With retention configured: older than the retention time is 9, further ahead
   than the allowed margin is 10.
6. Not after the newest sample of its series: accepted without a write if the
   same value, bit for bit, is held for that time; 8 if another value is held;
   7 if none is. Held are the samples of the newest closed segment and the active
   one, and each series' newest
   (ADR [0042](../../../docs/adr/0042-local-recovery.md), "Memory is the hot tail").
7. More than 255 labels: 4. A name or value over 255 bytes: 3.
8. A time below 0: 11.
9. Too large for the log: 12. Either the labels of a series that the sample would define take more than
   61,440 bytes: 4, and for each label 4 and the bytes of its name and its value, as `labels` above has
   them, without the replica label. Or the sample, with its series' labels and the decisions it causes,
   does not fit one record of 65,536 bytes. That is so of a sample that opens the alerts of several
   hundred checks at once, about 640 with names of 10 bytes, and stays so for each later sample that would
   open them.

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
| 2 | unknown kind of frame, or FACT_KIND in a BUNDLE |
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
current while idle sends frames with no reports.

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
client does not know is still an open problem. The labels of the cause's SERIES are in the order of their names' bytes,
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

A report without an acknowledgement then has an unknown fate: it may be written
or not. The client opens a new connection, whose numbers start at 1 again, and
reports those reports again in the same order, except a frame that codes 2 to 4
blame. It sends every series with its labels again, as the old ids no longer
hold. That is safe:

- a sample already written is accepted again, or, once `ingest` no longer
  holds it, refused as out of order (code 7). Either way it is in the log;
- a `Delivered` already written gets code 13;
- a bundle is in the log whole or not at all. One that is there, reported again unchanged, is never
  written a second time: it is accepted without a write if what it asks for is so, also when it was
  changed and changed back, and else refused with 15 or 19. One that is not there is judged as new.
  It too can get 19, because some other check ended meanwhile (see "What a client does after a
  refused bundle, or none").

A new reason to end a stream needs no new client: whatever the code, the
stream has ended and the unacknowledged reports are open.

## What a frame cannot carry

A client must not send a string over 65,535 bytes or a report that does not fit one frame. It refuses
such a report itself, towards its own source. It splits everything else into as many frames as needed,
but never a bundle: one that is over LENGTH, or over 4,096 reports, it refuses itself.

## The gateway

This is the gateway's side, not part of the protocol. It holds the only
mention of HTTP.

- A request becomes reports in one or more frames. The sender is answered once all
  of them are settled.
- A frame holds reports of one request only.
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
- `/health`: a frame with no reports was acknowledged in time.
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

- A new kind, of a frame or of a fact in a BUNDLE, or a new code does not change VERSION. An `ingest`
  that does not know a kind ends the stream with code 2. A client skips a kind it does not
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

## Example of a bundle

The stream of the example above goes on. `ingest` acknowledges the last frame, settled up to number 3.
This time nothing changed in what is owed, so there is no OWED before it:

```text
10 00 00 00                  length 16
80                           ACKNOWLEDGED
00 00 00                     zeros
03 00 00 00 00 00 00 00      settled up to number 3
00 00 00 00                  no series
00 00 00 00                  no refusals
```

Now the client defines a check of that series, `up` above 0.5. It reads the audit first. There is
no entry in it, as samples are not audited: it has read up to 0, and no check is in force. The frame is the
first one [under BUNDLE](#bundle-5), with the log's own id in place of `00` to `0f`. It is the
fourth report of the stream.

The definition is written, as the fact at LSN 312, and `ingest` answers:

```text
18 00 00 00                  length 24
85                           ACCEPTED
00 00 00                     zeros
04 00 00 00 00 00 00 00      settled up to number 4
01 00 00 00                  1 report
00 00 00 00                  zeros
38 01 00 00 00 00 00 00      its LSN, 312
```

No alert opens. The sample at time 2000 is over the threshold, but it was written before the definition,
and a check judges from its definition on. The next sample above 0.5 opens one.
