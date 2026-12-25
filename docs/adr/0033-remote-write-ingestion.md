# 33. Remote write ingestion: Prometheus remote write 1.0, decoded by hand

- Status: Accepted; amended 2026-12-20: the decoder reads seven fields;
  amended 2026-12-22: the writer is crash-only; "Writer thread" and that
  amendment superseded 2026-12-22 by [0072](0072-ingest-has-one-thread.md);
  amended 2026-12-24 by [0080](0080-the-gateway.md): the gateway's answers;
  amended 2026-12-25: they are the only ones, as `ingest` has no HTTP;
  amended 2026-12-25 by [0080](0080-the-gateway.md): a `Transfer-Encoding` and a
  header line that is none are refused
- Date: 2026-12-11
- Refines: [0015](0015-http-ingestion-prometheus-text.md) (which rejected
  remote write over its two libraries; this keeps zero runtime dependencies
  and adds it), [0013](0013-group-commit-one-record-per-batch.md) (a resent
  batch is idempotent at the sample level)

## Context

**Why remote write now.** gregoreo replaces the VictoriaMetrics + vmalert
stack, and the scrapers already in front of that stack, Prometheus and
vmagent, send only remote write. Neither sends the text format that
`/api/v1/import/prometheus` takes (ADR 0015). Without remote write, gregoreo
cannot take the place of anything: the scrapers in front of it would have to
change. The benchmark has the same need from the other side (ADR 0014): the
same client must send the same request to both stacks, and that request is
remote write.

ADR 0015 turned remote write down because it needs protobuf and snappy, two
libraries, and gregoreo has no runtime dependency. That reason still holds.
What changed is that we found both formats small enough to read by hand.

**What a sender expects.**

- Prometheus never resends after a 4xx. It resends after a 5xx, with backoff,
  for as long as its queue holds the batch. It also resends after a timeout,
  so a batch that was written may arrive again.
- vmagent first tries its own protocol (zstd, VictoriaMetrics' proto). It
  is the same `WriteRequest` protobuf compressed with zstd instead of snappy,
  which VictoriaMetrics says cuts the traffic by up to about 4x.

**Prior art.** The author's own earlier remote write relay for vmagent,
in Go (<https://czerminski.me/posts/protobuf/>), took the same approach:
a hand-written `WriteRequest` decoder instead of the generated one. It
also confirmed that vmagent's zstd body is a plain zstd frame of the same
`WriteRequest`, nothing more, which is what gregoreo decodes. And it
answered 502 to a body it could not decode, which makes a sender retry
that body for ever, since it fails the same way every time. That is why
gregoreo answers 400 to an undecodable body (below).

## Options

**The decoders.**

1. **Libraries** (`protobuf`, and `python-snappy` or `cramjam`). They are
   well tested, but they are runtime dependencies: compiled extensions with
   wheels to build or ship (`python-snappy` wraps the C++ library, `cramjam`
   is Rust). `protobuf` also reads every field of every message, to use six
   of them. With a library, whether the snappy length is checked before the
   output is allocated depends on the library's API and version.
2. **By hand (chosen).**
   - Snappy's block format has three element types.
   - Remote write 1.0 uses four protobuf messages and three wire types.
   - The decoders are a few hundred lines, and they refuse damage with a
     `ValueError` subclass, never an `IndexError` or a wrong result.
   - The protobuf reader reads only the fields remote write 1.0 uses, but
     keeps protobuf's rules for the rest: an unknown field is skipped by
     its wire type, and fields may come in any order. A sender's newer
     `.proto` then reads the same, as long as the fields read keep their
     numbers.
   - The libraries stay as dev-only oracles: the tests round-trip against
     `cramjam` and the official `protobuf` package, and the decoders are
     fuzzed (ADR 0024).

**The status code for a request that can't be decoded.**

1. **503**, "try later". The sender would resend a body that fails the same
   way every time, until it gives up, and hold back every batch behind it.
2. **400 / 413 / 415 (chosen).** The sender drops the batch and moves on.
   The body is what is wrong, and resending it can't help.

**A resent batch.** Today a sample at the same time as the series' last one
is out of order, a 400, and Prometheus counts the batch as failed.

1. **Refuse it, as today.** A timeout then turns into a failure.
2. **Accept it as a duplicate (chosen).** It is accepted when it has the same
   series, time and value, bit for bit, as a retained sample. It is not
   written again.

## Decision

**`POST /api/v1/write`** takes Prometheus remote write 1.0. The decoders are
`gregoreo/infrastructure/snappy.py` (the block format, not the framed one)
and `gregoreo/infrastructure/remote_write.py`. The endpoint is in
`gregoreo/infrastructure/http_ingest.py`.

- **Content-Type:** `application/x-protobuf`, with no `proto=` or with
  `proto=prometheus.WriteRequest`. No Content-Type at all is read as
  `application/x-protobuf` with no `proto=`, i.e. 1.0, as Prometheus' own
  receiver does. A 2.0 sender always names its message in `proto=`, so an
  absent header can only mean 1.0.
- **Content-Encoding:** `snappy`, or `zstd` (vmagent's own protocol,
  below).
- **Content-Length:** required, on both endpoints. Without it the end of
  the body is unknown (one that runs to the close), and
  reading none would answer 204 for samples never read. A
  `Transfer-Encoding` is a 400 whatever the length says (ADR
  [0080](0080-the-gateway.md), amended 2026-12-25). Two headers with
  different values are refused (the options were taking the first, or
  this): a proxy on the way may have read the other one, and a body cut
  short may still parse, as a sample nobody sent. The same value twice is
  taken.
- **The query string** is read for one thing: `get_vm_proto_version` on a
  request with an empty body is vmagent's probe (below). A request with a
  body is a write whatever its query says: it is decoded, and written or
  refused.

A request is first decoded into samples, then appended as one `append_batch`
(group commit, ADR 0013). It is answered once its samples are durable and the
checks have run, as for the text endpoint (ADR 0015).

| Case | Status | Body |
|---|---|---|
| Every sample written, or a duplicate of one already written (with or without a Content-Type: none is 1.0) | 204 | — |
| A body that is only a zstd skippable frame: it holds no content, so it is an empty `WriteRequest`, as an empty snappy block is | 204 | —; nothing written |
| Some series or samples refused: out of order, a conflicting value at the same time, a native histogram, a label name sent twice, no `__name__`, a label the log can't encode. Every valid sample is written first. | 400 | one line per reason, as on the text endpoint (indices below) |
| The body can't be decoded (bad snappy, bad protobuf, a damaged or cut-short zstd frame, one that needs a dictionary or a window over `MAX_DECOMPRESSED`, or bytes or a second frame after it), no `Content-Encoding`, or a `Content-Length` that is missing, not a size, or given with two different values, a `Transfer-Encoding`, or a header line that is none (ADR [0080](0080-the-gateway.md)) | 400 | the reason |
| Remote write 2.0 (another `proto=`), a `Content-Type` other than `application/x-protobuf` (an absent or empty one is not refused: both are read as 1.0), a `Content-Encoding` other than snappy and zstd | 415 | the reason, naming the header as sent |
| `Content-Length` over `MAX_BODY` (32 MiB) | 413 | the reason; the body is not read |
| The snappy preamble or the zstd frame header declares more than `MAX_DECOMPRESSED` (64 MiB) | 413 | the reason; nothing is allocated |
| A zstd frame that declares no size decodes to more than `MAX_DECOMPRESSED` | 413 | the reason; decoding stopped at the limit + 1 |
| `POST /api/v1/write?get_vm_proto_version=1` with an empty body (vmagent's probe) | 200 | `1`; nothing written |
| The writer's queue is full, the log failed, the server is stopping, or a test hook holds the request (`before_submit`, `after_write`) | 503 | the reason ("When 503 is answered", below) |

The text endpoint (`/api/v1/import/prometheus`, ADR 0015) reads its body
the same way: `Content-Length` missing, not a size or given with two
different values, or a `Transfer-Encoding`, is a 400, over `MAX_BODY` a 413 with
the body unread.
Without that bound the writer's queue (`MAX_QUEUE` requests) would bound nothing.

**What the indices in a 400 count.**

- `series {i}`: the i-th series of the `WriteRequest` as sent, from 0 (a
  refusal before the store: a label name twice, no `__name__`, native
  histograms).
- `sample {i}`: a sample the store refused. It is the i-th, from 0, of the
  samples the request was decoded into, in order: every float sample of
  every series not refused already, series by series. It is not a series'
  index. On the text endpoint it counts one sample per line that parsed,
  and `line {n}` (from 1) names a line that did not.
- Why not translate `sample {i}` back to a series: the store sees one flat
  batch, and a map back per sample is code and memory for a message no
  sender acts on (a 400 is never resent). It only helps a reader of the
  log, and the line says which index it is.

**Why 400 and not 503.**

- A 4xx means "this will never succeed, don't resend". The valid samples are
  already in, the same rule as ADR 0015.
- A 503 means "nothing is wrong with the request, resend later". That is
  safe only because a resend is idempotent (below).
- 415 rather than 400 when the form is wrong but another form may work. The
  remote write 2.0 spec defines 415 for an unsupported message or encoding,
  so a sender can fall back: vmagent does, Prometheus 3.17 does not ("What
  the real senders do", below).
- A missing `Content-Encoding` is a 400, not a 415. The body isn't in some
  other encoding the sender could switch to, so the request is malformed.
- A log failure (the store raising: an I/O error) answers 503 to every
  request waiting for the writer, and the process exits (fail-stop, "Writer
  thread" below).

**Per series, before the store** (the label rules are `normalize_labels`,
shared with the text endpoint since [0037](0037-labels-normalized-at-ingest.md)):

- a label with an empty value is dropped: in Prometheus' data model an empty
  value is no label, so `m{a="1",b=""}` is `m{a="1"}`;
- a label name sent twice refuses the series, empty values included: which
  value is meant would be a guess;
- a series with no `__name__` (absent, or empty) is refused;
- native histograms are refused and counted ("2 native histograms
  dropped"). gregoreo stores floats only. The series' float samples, if it
  has any, are still written.

**The limits are per request in flight.**

- `MAX_BODY` (32 MiB) is VictoriaMetrics' own `-maxInsertRequestSize`
  default. So anything a sender can push into the stack gregoreo replaces,
  it can push here too.
- `MAX_DECOMPRESSED` (64 MiB) is checked against the snappy preamble before
  the output is allocated. So a 5-byte body can't make gregoreo allocate
  gigabytes.
- Neither is a total. A body that declares exactly `MAX_DECOMPRESSED` is
  allocated in full, so decoding memory is bounded by a small multiple of
  `MAX_DECOMPRESSED` (zstd, below) times the number of requests being
  decoded at once: requests are threaded, one HTTP thread each. On top of
  that, each request waiting for the writer holds its decoded samples, up
  to `MAX_QUEUE` (64) requests ("Writer thread", below).

**Idempotent retries** (refining ADR 0013).

- A sample whose series already has a retained sample at that time, or an
  earlier one in the same batch, with the same value bit for bit, is accepted
  as a duplicate.
  - It writes no record and no event, and no check sees it.
  - Its LSN is None, and `BatchResult.duplicates` lists it.
  - A NaN equals only a NaN with the same bits, so a staleness marker
    resends cleanly.
- With another value it is refused as `SampleConflict`, which names both
  values.
- Any retained time counts, not only the newest. A queue that is behind
  sends up to 2000 samples spanning several scrapes, so a resent batch holds
  several times of one series. Checking only the newest would refuse all but
  one, with a 400.
- A time that retention evicted is out of order, as before.
- Since ADR 0042 "retained" means held in memory: the hot tail and each
  series' newest sample. A resend older than the hot tail's start, other
  than its series' newest, is refused as late. ADR 0032's amendment of
  2026-12-13 plans a writer that holds only each series' newest sample;
  whether a resent batch of several scrapes stays idempotent there, and
  how, is open.

**vmagent's protocol is zstd.** In VictoriaMetrics'
`app/vmagent/remotewrite/client.go`:

- **Up to v1.115.0** (read at v1.110.0, with
  `lib/protoparser/common/vmproto_handshake.go`): before the first write,
  vmagent POSTs an empty body to `<url>?get_vm_proto_version=1`. It uses its
  own protocol only on a 200 whose body is an integer of 1 or more.
  gregoreo answers `200` with `1`, so vmagent switches to zstd. Only a
  request with an empty body is the probe: it is answered without decoding,
  and writes nothing. A request that carries the parameter and a body is a
  write like any other, decoded and written or refused; a 200 for it would
  be a 2xx for samples never written.
- **From v1.116.0** (read at v1.116.0 and v1.158.0, the newest on
  2026-12-11): there is no probe. vmagent sends its first block with
  `Content-Encoding: zstd`, and keeps sending it as long as the answer is
  not a 415 or a 400 (on those it repacks as snappy and downgrades for good,
  which is what gregoreo's earlier answer, 415, caused).
- `-remoteWrite.forcePromProto` makes vmagent send snappy; that still works.

**zstd is decoded by the standard library, within the same limit.**

- Python 3.14 has `compression.zstd` (PEP 784), so runtime dependencies stay
  at zero (ADR 0022 records the move to 3.14). A hand-written decoder was
  rejected: an order of magnitude more code than snappy, and slow in pure
  Python. A third-party wheel was rejected: a runtime dependency for one codec.
- The limit holds while decoding, not after. A frame header that declares
  more than `MAX_DECOMPRESSED` is refused with 413 before any decoding. A
  frame that declares nothing (a streamed one), or lies, is decoded with
  `max_length = limit + 1`, so decoding stops one byte past the limit
  however well the body compresses; over it is 413.
- What one request holds at its peak is not the limit but a few times it:
  the output about twice (the standard library collects it in blocks and
  joins them into one `bytes`), plus libzstd's window. The window is capped
  at the limit (`window_log_max` = 26 for 64 MiB; libzstd's default cap is
  2^27, 128 MiB): a window never needs to be larger than the content, and
  content over the limit is refused anyway. A frame that asks for a larger
  window is refused with 400 before a block is decoded. Real frames are far
  below the cap: zstd's levels up to 19 use a window of at most 2^23, and a
  one-shot frame, as vmagent sends, one no larger than its content. Options
  were libzstd's default (up to 128 MiB more per request, for nothing) or a
  smaller cap (it would refuse a valid one-shot frame between the cap and
  the limit, whose window is its size).
- Every failure is a 400, never a 5xx, which vmagent would retry for ever:
  a header that isn't one, a damaged block, a frame cut short, a frame
  that needs a dictionary (gregoreo has none) or a window over the cap,
  and anything after the frame. The answer carries libzstd's own reason
  for a frame it can't decode, so a log line tells damage from a window
  too large.
- A body that is only a skippable frame (a frame of metadata that holds no
  content) decodes to no bytes: an empty `WriteRequest`, answered 204 with
  nothing written, as an empty snappy block is. Refusing it was the other
  option; but it is a valid zstd stream with nothing in it, and nothing is
  lost by accepting it.
  One frame per request: trailing bytes and a second frame are refused alike,
  although the standard library's one-shot call would accept concatenated
  frames. No sender produces them, and bytes after the frame are more likely
  damage than intent.
- Tests build frames with `zstandard` (a dev dependency only), an
  implementation independent of the decoder. A differential test sends one
  request as snappy and as zstd and compares the WAL bytes.

**Not supported:**

- **Remote write 2.0** (`io.prometheus.write.v2.Request`): 415, the answer
  the 2.0 spec gives a sender to fall back on. Prometheus 3.17 does not fall
  back: it drops every batch and counts its samples failed (below, "What
  the real senders do"). A Prometheus configured for 2.0 must be set back
  to 1.0 to write to gregoreo.
- **Native histograms:** refused per series and counted (above). Classic
  histograms (`_bucket` series) are plain floats and work.
- **Exemplars and metadata:** skipped, as unknown protobuf fields are.
- **zstd dictionaries:** 400. vmagent does not use them.
- **Auth, TLS, and tenants in the URL** (`/insert/<tenant>/…`): one process
  serves one store, as today.

## Consequences

- Prometheus and vmagent can point `remote_write` at gregoreo unchanged, and
  there is still no runtime dependency.
- gregoreo owns two decoders of network input. They are held to ADR 0024:
  100% branch coverage, a refusal test per refusal, differential tests
  against the official libraries, and fuzzing.
- A timeout followed by a resend costs one decode and one registry lookup
  per sample. Nothing is written twice, and no check decides twice.
- The duplicate check needs the retained samples in memory, or an index of
  (time, value), in the `ingest` process (ADR 0032).
- Requests that arrive while a sync runs share the next one (the writer
  thread, below), so a slow sync no longer holds back every request behind
  it by a sync each.
- A body over `MAX_BODY` is refused on its header and never read. The
  sender may then see a connection reset instead of the 413. No known sender
  sends a body near that size.
- The stack benchmark feeds gregoreo and VictoriaMetrics through
  `/api/v1/write` (ADR 0014, "Remote write and HA pairs"), so what it
  measures is the production input path, decoding included.

## Writer thread

> Superseded 2026-12-22 by [0072](0072-ingest-has-one-thread.md): `ingest` has one thread
> and writes one request at a time. The section stays as history.

`gregoreo.infrastructure.writer`. The server is a `ThreadingHTTPServer`: each
request is read and decoded on a thread of its own, and its samples go to
one writer thread through a bounded queue. The writer thread is the only
thread that calls the store.

**Options** (B was picked):

- **A. Threads and a lock around the store.** Each request is its own
  `append_batch`. The simplest, but every request pays a sync of its own,
  and a sync is most of what an append costs.
- **B. One writer thread that merges what waits (chosen).** Requests that
  arrive while a sync runs share the next one. Decoding overlaps the sync,
  because `fsync` and socket reads release the GIL.
- **C. asyncio in one thread.** The sync blocks the loop. Moving it to an
  executor turns this into B with an event loop around it.

**How a batch is formed.** The writer waits for one request, then takes
without waiting whatever else is queued, until the batch has
`MAX_BATCH_SAMPLES` (50,000) samples. It concatenates them in queue order,
calls `append_batch` once, and splits the `BatchResult` back by offsets, so
each request hears about its own samples with its own indices. A request is
never cut, so a batch passes the cap by less than one request.

- Why a cap: a batch is cut into records of at most 64 KiB (about 2,600
  samples each), each synced before the next, and every request in it is
  answered only when all of it is durable and checked. 50,000 samples is
  about 20 syncs before the first answer. Higher shares more syncs; lower
  answers sooner.
- Why grouping is safe: the store is deterministic for any batch it is
  given, and only the grouping depends on timing. A state machine sends
  the same requests one by one to one store and merged, in any consecutive
  groups, to another, and finds the same data events in order, the same
  transitions with the samples that caused them, the same answer to every
  request, and the same transitions delivered by the end
  (`tests/test_writer.py`). Not compared, because grouping legitimately
  changes them: `Delivered` records (one per delivery round), record
  boundaries, LSNs, rolls and where snapshots fall.

**When 503 is answered** (resend later; a resent sample is a duplicate, so
safe):

- **The queue is full** (`MAX_QUEUE`, 64 requests): at once, without
  waiting. The queue bounds memory, since each waiting request holds its
  decoded samples. 64 lets every shard of a Prometheus with the default
  `max_shards` (50) wait at once.
- **The log failed** (fail-stop, below).
- **The server is stopping.**
- **A test holds it** (`before_submit`, an injected callable, by default
  doing nothing): the container tests make gregoreo answer 503 for a few
  seconds and watch the real senders retry (ADR 0024, "Real senders").
  Options were stopping the server (a refused connection: another path in
  the sender, a network error rather than a 503), a proxy container in
  front of gregoreo (one more image to pin, and the 503 not gregoreo's
  own), or this hook; its cost is one call of an empty function per request.
- **A test drops the answer after the write** (`after_write`, the same
  kind of hook, in `serve`): the batch is durable, the answer is a 503, so
  the sender resends what gregoreo already has, which a timeout causes in
  production. It shows that a real resend is a duplicate.

**Fail-stop.** `append_batch` never raises for a bad sample (it rejects them
one by one), so when it raises, the log failed. A merged batch spans several
records, each synced before the next, so part of it may be durable and
applied while the rest is not: memory is half applied, and only recovery
from the WAL makes it consistent again. Any other error on the writer
thread (a bug in splitting the result, say) is treated the same way: the
store may have applied part of the batch, and a writer thread that died
quietly would leave every later request waiting for ever. So the writer
answers 503 to the batch and to everything queued, refuses whatever comes
after, and calls `on_fatal`. `ingest` then stops accepting, joins the handler
threads so the 503s reach their senders, and exits with status 70.

The exit is bounded. Every handler has a socket timeout (`REQUEST_TIMEOUT`,
30 s, Prometheus' default `remote_timeout`), so a client that sends half a
body and stops (a slowloris, or a network partition) costs at most that
long, and the join of the handlers has the same deadline in all, so the exit
follows even if a handler is stuck where no socket timeout reaches. The
options were daemon handler threads alone (no wait, but 503s still being
written are cut off and the senders see resets), no timeout (one stalled
connection holds the exit off for ever, and every idle connection keeps a
thread), or a timeout and a deadline (this). The timeout bounds a silence,
not a request: a slow sender that keeps sending is not cut off. The
supervisor
(Kubernetes, ADR 0020) restarts the process, recovery replays the WAL, and
senders resend. Carrying on was rejected: a store answering from
half-applied memory could decide alerts on data the WAL doesn't have. A test
fails a write in the middle of a merged batch, and checks the 503s, the
exit, and that a restart plus a resend leaves each sample in the WAL once.

**Shutdown.** `ingest` stops the writer before it closes the server. The
writer answers 503 to whatever is still queued, lets the batch being written
finish, and closes the store on its own thread. The server then joins its
handler threads, within the same deadline: they are not daemons, so no
answer is cut off, and the deadline keeps a SIGTERM from hanging. `ingest`
takes the store over: the caller does not close it.

**What the HTTP threads share.** The text parser's label cache is shared by
every thread, without a lock. A cache per thread would start empty for every
request, since `ThreadingHTTPServer` starts a thread per request. Each dict
operation is atomic, and the one race (two threads parsing the same new
label set) stores one of two equal dicts. A cached dict goes to the store as
is, so nothing downstream may change it; the store copies labels into an
immutable `Labels`, and a test pins that.

**A vanished client** (one that disconnects while it waits for the writer):
its batch is still written, and failing to send its answer happens on its
own HTTP thread, so it stops neither the writer nor anyone else's request.
A client gone (a reset, a broken pipe) is one log line,
not a traceback: it happens every day and is not gregoreo's error. Any other
error in a handler keeps the traceback. (Corrected 2026-12-24: a client that
went silent leaves no line. `http.server` catches the request timeout itself.)

## What the real senders do

Checked on 2026-12-11 against Prometheus v3.17.0 and vmagent v1.158.0 (and
v1.115.0 for the probe) in containers (`tests/containers`, ADR 0024 "Real
senders"). Where it confirms what was read from their source above, it is
said so; where it differs, what changed.

- **Prometheus, 503s and restarts: confirmed.** While gregoreo answers 503,
  or is down (connection refused), Prometheus retries with backoff and
  then resends. Afterwards gregoreo's WAL equals Prometheus' own TSDB
  sample for sample, and Prometheus counts no failed sample.
- **Prometheus resending what is written: confirmed.** When the answer to
  a written batch is lost (`after_write` answers 503 after the batch is
  durable, as a timeout would), Prometheus resends it; gregoreo answers
  the resend 204 with its samples counted as duplicates, writes nothing
  twice, and the WAL still equals Prometheus' TSDB with no repeat.
- **Prometheus and remote write 2.0: no fallback.** Configured with
  `protobuf_message: io.prometheus.write.v2.Request`, Prometheus 3.17 sends
  every batch as 2.0, logs the 415 as a "non-recoverable error", drops the
  batch, counts its samples in
  `prometheus_remote_storage_samples_failed_total`, and sends the next
  batch as 2.0 again. Nothing is retried and nothing is written. The 415
  stays the right answer (it says why, and a sender that does fall back
  can), but it rescues no data; "so the sender can fall back" above is
  corrected.
- **vmagent v1.158: confirmed.** No probe; its first write is zstd, and on
  204 it stays on zstd. To a 415 it resends the block as snappy and stays
  on snappy, losing nothing.
- **vmagent v1.115's probe: confirmed.** `POST
  /api/v1/write?get_vm_proto_version=1` with an empty body (and a
  `Content-Encoding: snappy` header); gregoreo's `200` with `1` makes every
  later write zstd.
- **vmagent with several queues reorders a series: new.** vmagent sends
  from several queues at once (`-remoteWrite.queues`, by default two per
  CPU). After a spell of 503s, the blocks held back are retried by several
  workers at once, and a newer block of a series lands before an older
  one. gregoreo keeps each series in time order (checks measure time
  from samples; `Series` in `domain/series.py`), so it refuses the older
  samples as out of order, with 400; vmagent then drops the block
  ("rejected (skipping the block)"). The test saw three scrapes lost in a
  row. A 400 also makes vmagent give
  up zstd for good (as read from its source: it takes a 400 as "the
  protocol may be wrong"), so after that it sends snappy. Prometheus does
  not reorder: it sends each series through one shard, in order.

  What changes: the README tells vmagent users to set
  `-remoteWrite.queues=1`, and the container test of vmagent's retries
  runs with it: then nothing is lost and vmagent stays on zstd. The loss
  with the default queues is kept as a non-strict expected failure
  (`test_vmagent_with_its_default_queues_loses_nothing_after_503s`), so a
  change that fixes it shows. Answering an out-of-order sample 204 was
  rejected outright: no 400, so no fall back to snappy, but the sample
  is lost all the same, and silently. The cost of one queue: one request
  in flight per vmagent, which gregoreo's writer would merge with the
  others anyway.

  **Decided on 2026-12-11: option (a), strict order, for
  now.** Each series stays in strict time order, and vmagent must run
  with `-remoteWrite.queues=1`. With its default queues, retries after a spell
  of 503s reorder a series; gregoreo answers the older samples 400;
  vmagent drops the block (the samples are lost) and downgrades to snappy
  for good. The loss stays a decided, known limitation, documented in the
  README and kept as the non-strict expected failure above, so a later
  fix shows as XPASS.

  - **(b), the candidate for later:** late samples within a window are
    stored but not evaluated by the checks, and each is recorded as a
    fact, so an alert never decides on time that has already passed, and
    the audit shows what came late. It changes the series model and needs
    a decision of its own.
  - **(c), rejected:** full out-of-order ingestion, with the checks
    evaluating again over the reordered samples. A decision already
    delivered could change after the fact: a notification sent for a
    state the data no longer shows, and a decision whose causing sample
    is no longer the one that decides it.

## Amended 2026-12-20: seven fields, not six

Option 1 above says `protobuf` reads every field of every message "to use
six of them". The decoder reads seven: `timeseries` (1) of
`WriteRequest`; `labels` (1) and `samples` (2) of `TimeSeries`; `name` (1)
and `value` (2) of `Label`; `value` (1) and `timestamp` (2) of `Sample`.
It also counts an eighth, `histograms` (4) of `TimeSeries`, without
decoding it. The argument stands: a few fields out of every message's.

## Amended 2026-12-22: the writer is crash-only

> Superseded the same day by [0072](0072-ingest-has-one-thread.md): there is no writer
> thread.

Two rules for the writer thread ("Writer thread", above):

- **The first view comes before the thread.** `Writer.start()` computes
  the first view of `/status` on its caller's thread, before the writer
  thread exists, with no handler around it. What it raises, of any kind,
  propagates unchanged, and no thread is started; `ingest`'s own `finally`
  stops the writer, which closes the store once. Nothing needs refusing:
  no request can reach the writer before the server serves. From the
  thread's start on, the store is the writer thread's alone.
- **The writer thread ending ends the process.** Ending any other way than
  by `stop()` (a `SystemExit` in a batch or a posted item, an error raised
  inside the failure path itself) calls `on_fatal`, once, from a `finally`
  around the thread's loop. A log failure still answers every waiting
  request with a 503 first and calls `on_fatal` itself; the `finally` is
  the guarantee behind it.

Why: crash-only. One way out (the process ends) and one way back
(recovery from the WAL), as after a power cut. The options were handing a
failed first view from the thread to `start()` (a future and two broad
handlers, one of them on the thread, to report an error the caller could
compute itself), and a thread that could die quietly while the server kept
accepting requests nobody would write. No thread, timer or watchdog was
added: the `finally` is on the thread that already exists.

## Amended 2026-12-22: one request at a time

ADR [0072](0072-ingest-has-one-thread.md) removes the writer thread. In this ADR that
changes, besides the two sections marked above:

- **No 503 for a write.** The row of the table and "A log failure answers
  503" no longer hold. A busy `ingest` answers late. A log failure ends the
  process with no answer, and the sender resends after the dropped
  connection.
- **A body shorter than its `Content-Length`** is a client gone: no answer,
  nothing written, one log line.
- **The limits are per request, and one request is in memory at a time**, not
  one per HTTP thread and 64 more in a queue.
- **`REQUEST_TIMEOUT` is 5 s**, not 30 s, as one silent client holds up all.
- **Requests that arrive while a sync runs do not share the next one.** Each
  has a record and a sync of its own.

The status codes for what a request holds (204, 400, 413, 415), the
decoders, the idempotent retries and what the real senders do are unchanged.

## Amended 2026-12-24: the gateway's answers

The gateway (ADR [0080](0080-the-gateway.md)) takes remote write and the text format at the
same paths and settles the samples with `ingest`. `ingest`'s own HTTP is unchanged beside it,
until it goes. The rows of the table about a body that cannot be read (400, 413, 415), an
empty one and vmagent's probe hold for the gateway word for word. What differs:

| Case | Status | Body |
|---|---|---|
| Every sample settled, none refused | 204 | — |
| Every sample settled, some refused, or a line or a histogram not read | 400 | one line per reason |
| Some samples not settled: no `ingest`, its stream ended, no acknowledgement of a frame within 10 seconds, or a series dropped while its id was in use | 503 | the reason, and nothing about what is known to be refused |
| A frame of the request made `ingest` end the stream (a bug in the gateway) | 400 | what `ingest` said, and that the rest was not sent |

- **A write can be answered 503 now.** `ingest` drops the connection when its log fails, and
  the gateway is still there to say so. The sender sends again, as after a dropped
  connection, and what was written is a duplicate. Not so a text line without a timestamp:
  sent again it has a new time, and is a second sample.
- **A 503 outweighs a 400.** With a 400 the sender would drop the samples nobody has judged.
- **Labels are refused per sample** (`sample {i}`), not per series, as `ingest` judges them
  with each sample. `series {i}` is left for native histograms. A series with bad labels and
  no samples is not refused.
- **A client gone is one log line only if it closed its connection.** One that went silent is
  dropped after `REQUEST_TIMEOUT` with no line, in the gateway as in `ingest`.
- **A request to an unknown path** is read before its 404, as it is before a 415. Unread, a
  large one would reach its sender as a broken connection, to be sent again and again.

## Amended 2026-12-25: the gateway's answers are the only ones

`ingest`'s own HTTP is gone. The decoders, their limits and the retries of this ADR are the
gateway's (`gregoreo/gateway/adapters/http/`), and a sender hears what the section above says.
"What the real senders do" holds for the gateway: the container tests run Prometheus and
vmagent against it.
