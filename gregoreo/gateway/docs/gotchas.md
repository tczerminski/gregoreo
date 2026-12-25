# Gotchas: gateway

Behaviour of the gateway that is correct, deliberate, and still likely to
surprise you. Each entry says what you might expect, what happens instead,
why, and where the decision is recorded. A gotcha that spans packages stays
in the root [gotchas](../../../docs/gotchas.md).

## Samples and series

### A good sample is refused after its series was dropped under two spellings

- **You might expect:** after a 503 the sender repeats its request, and every good sample
  is then written.
- **What happens:** not when a sender names one series in two ways (another order of the
  labels, or a label with an empty value), and retention drops the series between two
  requests. For example:
  1. Both spellings, `m{a="1",b="2"}` and `m{b="2",a="1"}`, have the id 7. Retention drops
     the series.
  2. A request brings the second spelling and a new series, so it goes with labels. The
     series is defined again, and the second spelling now has the id 9. The first still
     has 7.
  3. A request brings the first spelling at time 1000 and the second at time 2000. Both
     have an id, so both go by id. The sample at 2000 is written. The one at 1000 gets
     code 14, as 7 is no longer in use, and the sender gets a 503.
  4. The sender repeats the request. The sample at 1000 is now older than the newest of
     its series and is refused as late (code 7): a 400, and the sample is not in the log.
- **Why:** the gateway cannot tell that the two are one series. Which labels make a series
  is for `ingest` to say, and a second copy of its rules here could disagree with it. It
  takes a sender that spells one series in two ways, a drop, and one spelling coming back
  before the other.
- **Where:** `IngestStream.settle` and `Stream.forget` in
  `gregoreo/gateway/application/ingest_stream.py`, ADR
  [0080](../../../docs/adr/0080-the-gateway.md).

### A repeated request is refused for a sample that was accepted before

- **You might expect:** a request sent again after a lost acknowledgement gets the answer the
  first one would have had.
- **What happens:** not if it brought a failover of a scraping cluster. For example, replica
  `x` leads, and one request brings `x` at time 11, `y` at 12 and `y` at 20, by when `x` has
  been silent too long. The sample of `y` at 12 is left out, as `y` does not lead yet; `y`
  takes over with the one at 20. The acknowledgement is lost and the request comes again.
  Now `y` leads, so its sample at 12 is judged as the leader's, is older than the one at 20
  and is refused as late (code 7): a 400 in place of a 204.
- **What it costs:** nothing is written twice and nothing is lost that was to be written. The
  sender counts a refused sample.
- **Why:** who leads is part of what `ingest` knows when a sample comes, and the first
  request changed it. The rule is `ingest`'s own, and the gateway
  passes the answer on.
- **Where:** `ScrapingLeaders`, ADR
  [0034](../../../docs/adr/0034-ha-pairs-a-leader-per-cluster.md).

### A 400 after a 503 can name samples that are in the log

- **You might expect:** a sample named in a 400 is not written.
- **What happens:** a request of two frames is written in part and answered 503, as `ingest`
  went away between them. The sender repeats it. What was written is a duplicate, and
  accepted, as long as `ingest` still holds it in memory. A sample that it holds no longer
  is refused as late (code 7): the 400 names it, and it is in the log. The
  [failover](#a-repeated-request-is-refused-for-a-sample-that-was-accepted-before) is another
  way to the same.
- **What it costs:** the sender counts a refused sample that is not lost.
- **Why:** older samples than the hot tail are not looked up in the log at each write (ADR
  [0042](../../../docs/adr/0042-local-recovery.md)), so `ingest` cannot tell late from
  repeated.
- **Where:** `answer` in `gregoreo/gateway/adapters/http/http_gateway.py`, ADR
  [0080](../../../docs/adr/0080-the-gateway.md).

### A text line without a timestamp, sent again, is a second sample

- **You might expect:** a request that was answered 503 and is sent again writes nothing
  twice.
- **What happens:** `up 1` gets the time at which the gateway read the request. If the first
  one was written and only its acknowledgement was lost, the repeat has a later time and is
  another sample.
- **Why:** a repeat is known by its series, time and value, and the time is new. Keeping
  requests to compare them would be a store of its own. A sender that repeats has to send
  timestamps. Remote write always does.
- **Where:** `parse` in `gregoreo/gateway/adapters/http/text_format.py`, ADR
  [0033](../../../docs/adr/0033-remote-write-ingestion.md) ("Idempotent retries").

### Only `\n` ends a line of the text format

- **You might expect:** a text body may end its lines in any way an editor
  knows, a bare `\r` included.
- **What happens:** a line ends at `\n` only (`\r\n` works, its `\r` is
  stripped as whitespace). Samples separated by a bare `\r` are one line, and
  that line is refused: `a 1 5\rb 2 5` is a 400 naming line 1, and neither
  sample is written. With labels on the last sample only, `a 1 5\rb{x="1"} 2 5`,
  it is refused for the blank inside the metric name. If such a body starts
  with `#`, all of it is one comment: 204, and nothing is written.
- **Why:** the format ends a line at `\n`, and a label value may hold any other
  line separator as it is. Python's `str.splitlines()` also cuts at a lone
  `\r`, `\v`, `\f`, U+001C to U+001E, U+0085, U+2028 and U+2029, so
  `m{a="x<U+2028>y"} 1 5` was cut in two: an error for the first half, and for
  the second a sample of a series named `y"}` that nobody sent.
- **Where:** `parse` in `gregoreo/gateway/adapters/http/text_format.py`.

### A newline inside a label value makes two lines

- **You might expect:** the text `m{a="x`, a real newline, `ghost 7 5`, a real newline,
  `"} 1 5` is one sample of `m`, as Prometheus reads it.
- **What happens:** it is three lines. The first and the last are refused, and the middle one
  is written as a sample of `ghost` that nobody meant.
- **Why:** each line is read by itself, so that one bad line costs no other. Reading on to the
  closing quote would let a missing quote swallow the good lines after it. The format asks for
  `\n`, a backslash and an `n`, inside a value.
- **Where:** `parse` in `gregoreo/gateway/adapters/http/text_format.py`, ADR
  [0080](../../../docs/adr/0080-the-gateway.md).

### One new series sends the whole request with labels

- **You might expect:** a series that has its id always goes by id.
- **What happens:** if one series of a request has no id, every sample of that request goes
  with its labels. A sender that repeats a series `ingest` refuses in every request never
  has one that goes by id.
- **Why:** in two kinds of frames, first the one and then the other, the request would lose
  its order, and with two spellings of a series a good sample would come too late.
- **Where:** `pack` in `gregoreo/gateway/domain/packing.py`, ADR
  [0080](../../../docs/adr/0080-the-gateway.md).

### Some requests are answered while `ingest` is down

- **You might expect:** with no `ingest` every request is unsettled.
- **What happens:** a request of no samples is accepted, and one of which no frame can carry
  a sample (a time outside 64 bits, a label over 65,535 bytes) is refused, without a
  connection.
- **Why:** neither has anything for `ingest`, and a 503 would make the sender repeat what
  can never succeed.
- **Where:** `IngestStream.settle` in `gregoreo/gateway/application/ingest_stream.py`.

### `/health` is 503 while the gateway is well

- **You might expect:** `/health` says whether the process that answers it is up.
- **What happens:** it says whether `ingest` can be written to. It is 503 when `ingest` is
  down, and after 10 seconds when `ingest` hangs or recovers its log. A liveness probe on it
  restarts the gateway, which is the wrong process: the gateway finds `ingest` again by
  itself, and a restart helps nobody.
- **Rule:** use it as a readiness probe, with a timeout over 10 seconds. For liveness, probe
  the TCP port.
- **Why:** a 200 with nobody to write the samples would be of no use to a sender.
- **Where:** `do_GET` in `gregoreo/gateway/adapters/http/http_gateway.py`, ADR
  [0080](../../../docs/adr/0080-the-gateway.md).

### A request within the limits can need more memory than the machine has

- **You might expect:** a body under `MAX_BODY` and `MAX_DECOMPRESSED` is safe
  to accept.
- **What happens:** the limits bound bytes, not samples. While `ingest` still took HTTP
  itself, a remote write of 3.25 million samples in a 30 MB body needed over 3 GB, and the
  kernel killed it on a machine of 3.7 GB. The decoders are the same. The sender sends the
  request again after the restart, and it happens again. What each kind of body takes per
  byte is in the [README](../README.md#sla-and-failure-behaviour).
- **What to do:** keep the senders' batches small. Prometheus' default, 2000
  samples, is far below this.
- **Where:** `MAX_BODY` and `MAX_DECOMPRESSED` in
  `gregoreo/gateway/adapters/http/http_gateway.py`, ADR
  [0072](../../../docs/adr/0072-ingest-has-one-thread.md) ("Known limit").

### One bad header line refuses the whole request

- **You might expect:** a header line that the gateway has no use for, or cannot read, is passed
  over.
- **What happens:** a 400 that gives the line's number, for a `GET /health` too, and nothing is
  written. Refused are a blank or a tab before the colon (`X-A : 1`), a line with no colon or no
  name, a name with a blank or a byte that HTTP has no place for there, a folded line (one
  that begins with a blank and continues the one before), a NUL, and a CR anywhere but in the
  line's CR LF. LF alone at the end of a line is taken, and so are the other control characters
  and the bytes over 7F in a value.
- **Why:** Python's parser drops such a line, and mostly all that follow it. A `Content-Length` or a
  `Transfer-Encoding` among them would be gone without a word: `Transfer-Encoding : chunked`
  used to be a 204 for a body read by the wrong length.
- **Where:** `parse_request` in `gregoreo/gateway/adapters/http/http_gateway.py`, ADR
  [0080](../../../docs/adr/0080-the-gateway.md) ("a header line that is none is refused").

### A client still sending a large refused request gets a broken pipe

- **You might expect:** a refusal reaches its client like any other answer.
- **What happens:** the body of a request refused by its header is not read (a bad header line, a
  `Transfer-Encoding`, a length that is none, and the 413 of one over `MAX_BODY`). A client that
  is still sending it gets a broken pipe or a reset, with the answer there to be read; one that does
  not look for it sees only the broken connection, and may send again.
- **Why:** where the body ends is not known, and for the 413 reading it would spend what the limit
  saves.
- **Where:** `parse_request` and `read_body` in
  `gregoreo/gateway/adapters/http/http_gateway.py`.

## Time

### One sender holds up every other

- **You might expect:** a sender that is slow, or connects and says nothing,
  costs only itself.
- **What happens:** the gateway serves one HTTP request at a time. A silent
  connection is dropped after 5 s (`REQUEST_TIMEOUT`), and nobody else is
  served until then; ten in a row cost 50 s. A sender that keeps sending,
  however slowly, is not dropped: every other request, their alerts and `/health` wait
  until it is done. `ingest` is not held up, nor are its other clients.
- **A sender that gave up is still served.** Its request waits in the backlog
  and is written like any other, and its resend is a duplicate. No request is
  turned away because of a queue, so an overloaded gateway spends time on requests
  nobody waits for.
- **A stop waits too.** SIGTERM lets the request in hand finish. If that
  takes longer than the supervisor's grace period (10 s in Docker), the stop
  becomes a kill, and the sender repeats what was not settled.
- **What to do:** keep the gateway on localhost, its default, or put something in
  front of it that reads whole requests before it passes them on.
- **Why:** the timeout bounds a silence, not a request. A limit on a whole
  request would have to admit 32 MiB on the slowest link.
- **Where:** `REQUEST_TIMEOUT` in
  `gregoreo/gateway/adapters/http/http_gateway.py`, ADR
  [0080](../../../docs/adr/0080-the-gateway.md), ADR
  [0072](../../../docs/adr/0072-ingest-has-one-thread.md) ("One request holds
  up everyone").

### `/health` does not answer while a request is served

- **You might expect:** `/health` answers at once as long as `ingest` can be written to.
- **What happens:** it waits for the request in hand like any other. With the
  2000 samples Prometheus sends at most by default that is well under 0.1 s. A request near
  the limits takes many seconds: when `ingest` still took HTTP itself, a 32 MiB text body
  took about 8 s, a remote write of 1.4 million samples about half a minute (one internal
  run, orders of magnitude only).
- **What to do:** give a probe a timeout longer than the longest request your
  senders make.
- **Where:** ADR [0072](../../../docs/adr/0072-ingest-has-one-thread.md)
  ("`/health` is silent while a request is written").

### A write waits 10 seconds although `ingest` is only starting

- **You might expect:** while `ingest` recovers its log, a write fails at once, as with no
  `ingest` at all.
- **What happens:** the write waits until the frame's deadline and is then unsettled.
  Requests go one at a time, so those behind it wait as well: the k-th hears after k
  times the timeout. That ends when the connections given up have filled the listener's
  backlog (129 were counted on Linux). From then on a connect fails at once, and so does
  the write.
- **Why:** `ingest` makes its socket before it opens the log, so that a path it cannot use
  leaves the log untouched. A connect does not wait for `ingest` to accept it, and the
  kernel takes the frame, so nothing tells the gateway that nobody reads yet.
- **Where:** `PortConnection` in
  `gregoreo/facts/infrastructure/port_connection.py`, ADR
  [0080](../../../docs/adr/0080-the-gateway.md), ADR
  [0079](../../../docs/adr/0079-the-ingest-port-is-a-stream-of-facts.md) ("The socket's
  file").

### A request that was given up is written all the same

- **You might expect:** an unsettled request left nothing in the log.
- **What happens:** `ingest` may take up the frame later, from a connection that the gateway
  closed long ago, and write it. The sender's repeat is then a duplicate, or late (code 7)
  once `ingest` no longer holds the samples in memory. Either way they are in the log.
- **Why:** a frame without an acknowledgement has an unknown fate
  ([port.md](../../facts/docs/port.md), "When the stream ends").
- **Where:** `IngestStream` in `gregoreo/gateway/application/ingest_stream.py`.

### The 60 seconds of `/status` start again with the gateway

- **You might expect:** an alert that nobody has delivered for an hour is a 503 of `/status`,
  whatever was restarted meanwhile.
- **What happens:** after a restart of the gateway `waited_seconds` starts at 0, and
  `/status` is 200 for another 60 seconds. A restart of `ingest` changes nothing: the wait goes
  on if the oldest is the same.
- **Why:** no fact says that a notification does not go out. The gateway sees it, by watching what `ingest` tells
  it, and keeps no file. The port tells which fact is the oldest owed, not when it was written.
- **Watch out:** a gateway that is restarted more often than once a minute never says it. Its
  restarts are what to look at then.
- **Where:** `IngestStream` in `gregoreo/gateway/application/ingest_stream.py`, ADR
  [0038](../../../docs/adr/0038-problems-are-facts.md) ("what is owed, and for how long").

### `waited_seconds` is not the age of the oldest notification

- **You might expect:** with 500 notifications owed and the oldest an hour old,
  `waited_seconds` is 3600.
- **What happens:** it is the time for which the oldest has been the same one. While `deliver`
  works through a long backlog, oldest first, each new oldest starts it again, and `/status` is
  200 with alerts an hour old.
- **Why:** the question is whether the oldest gets out, not how far behind `deliver` is. A
  backlog that moves needs nobody to be woken.
- **Where:** `OwedWatch.told` in `gregoreo/gateway/domain/owed_watch.py`.

### `/status` is 503 for what is owed although notifications go out

- **You might expect:** a `count` that goes down says that `deliver` works, so `/status` is 200.
- **What happens:** only another `oldest_lsn` starts the 60 seconds again. There are two cases:
  - **One notification cannot go out, and others do.** The 503 stays. An example is
    [a delivery too large for a record](../../ingest/docs/gotchas.md#a-delivery-that-is-owed-can-be-refused-and-stays-owed).
  - **One LSN has more notifications than go out in 60 seconds,** as when a TTL drops
    thousands of hosts with an alert each. The 503 ends by itself, with the last of them.
- **What to do:** see whether `deliver` runs. If it does and `oldest_lsn` stays the same, remove or
  change the check of that fact in the config and restart `ingest`: the closing of the old
  version supersedes what is owed of it. Three things can stand in the way:
  - one sample can make several checks decide, all at that one LSN, and any of them may be the
    one that is stuck;
  - an entry lost from the audit names no check;
  - with a name too large for a record, a changed check that keeps its grouping gets stuck
    again. Group it by fewer labels.
- **Watch out:** if the one that is stuck is itself the closing of a removed check, only a later
  closing supersedes it: put the check back as it was, restart, then
  remove it again and restart.
- **Why:** a lower count says that something was delivered, not that the oldest was. If it
  started the wait again, the first case would stay hidden for as long as anything else is
  delivered once a minute.
- **Where:** `OwedWatch.told` in `gregoreo/gateway/domain/owed_watch.py`, ADR
  [0038](../../../docs/adr/0038-problems-are-facts.md) ("what is owed, and for how long").

### The wait is measured between acknowledgements

- **You might expect:** `waited_seconds` counts from the moment an alert is decided.
- **What happens:** it counts from the first acknowledgement that tells of it. That is usually
  the one of the request that brought the sample. An alert decided by another client of the port
  is seen at the gateway's next frame, so the wait may start late, never early.
- **Why:** the gateway has no timer. It asks `ingest` when somebody asks it.
- **Where:** `IngestStream.Stream.report` in
  `gregoreo/gateway/application/ingest_stream.py`.
