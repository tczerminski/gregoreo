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

## Time

### A write waits 10 seconds although `ingest` is only starting

- **You might expect:** while `ingest` recovers its log, a write fails at once, as with no
  `ingest` at all.
- **What happens:** the write waits until the frame's deadline and is then unsettled.
  Requests go one at a time, so those behind it wait as well: the k-th hears after k
  times the timeout.
- **Why:** `ingest` makes its socket before it opens the log, so that a path it cannot use
  leaves the log untouched. The kernel accepts the connection and the frame, and nothing
  tells the gateway that nobody reads yet.
- **Where:** `PortConnection` in
  `gregoreo/gateway/adapters/port/port_connection.py`, ADR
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
