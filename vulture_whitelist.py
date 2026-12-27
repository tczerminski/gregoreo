"""Names vulture reports that are kept on purpose, each with its reason.

The format is pinned by tests/test_vulture_gate.py: one `name  # reason` line
per entry.

vulture reads this file as code: a name written here counts as used, by
name only, anywhere in gregoreo/. So an entry also hides any other dead name
spelled the same; the gate's test takes every entry out at once and fails for
each name vulture then does not report, so an entry goes when its use goes.
ADR 0069 says what qualifies and why.
"""

# Names the standard library reads by name: http.server and socketserver
# look them up on the handler or the server, never through gregoreo's code.
do_HEAD  # http.server dispatches a HEAD request to do_HEAD by name
do_POST  # http.server dispatches a POST request to do_POST by name
daemon_threads  # socketserver.ThreadingMixIn reads it when it starts a handler thread
request_queue_size  # socketserver.TCPServer passes it to listen()
close_connection  # BaseHTTPRequestHandler.handle reads it to end a keep-alive connection
request_version  # BaseHTTPRequestHandler.send_response reads it to choose the status line

# Keys of TypedDict answers: typing reads the class body as the dict's keys,
# and the code writes and reads them as string keys, which vulture does not
# see. Each is part of a versioned answer (ADR 0036).
decision_lsn  # EpisodeDelivery's and DeliveredReceipt's key: the decision delivered
audit_problem  # Reader's key: why following audit.log stopped
series_problem  # Reader's key: why following the series stopped
poller_failure  # Reader's key: why the poller stopped
audit_doubt  # Reader's key: a doubt about audit.log, not yet a problem
series_doubt  # Reader's key: a doubt about the series, not yet a problem
owed_case  # BoardModel's key: what the page says of the notifications owed
overdue_since  # BoardModel's key: since when the oldest notification owed is overdue

# Test seams: documented public hooks a test needs to drive or observe
# behaviour deterministically, which no expectation held in the test can
# stand for. The crash model's (ADR 0023, ADR 0024) are driven by the crash
# sweeps and the fault tests; nothing in gregoreo calls any of them. Each is
# documented where it is defined.
crash  # MemoryMedium.crash: what a restart sees after a crash
tear  # MemoryMedium.tear: a torn record, as a power cut mid-write leaves
fail_after  # MemoryMedium.fail_after: the n-th next write crashes, clean or torn
failure_pending  # MemoryMedium.failure_pending: whether an armed failure has not fired
followers  # LiveShard.followers: streams connected; the stream tests wait on it, never sleep
parked  # LiveShard.parked: streams waiting for a change; the stream tests write only then
hot_bytes  # SeriesCache.hot_bytes: the hot tail's memory (ADR 0045); tests observe its bound
open_memory_store  # ingest: a store over a MemoryMedium, for tests that need only the store
open_series_log  # query: the shard's series read fresh, the oracle of the cache's tests

# Codec halves fuzzed on their own: gregoreo reaches the same bytes through
# another path, and the decoder fuzz and the codec tests call these.
decode_timestamps  # column_codec: the timestamps stream alone, against encode_timestamps
read_index  # compacted: a whole .col's index; the size benches read it too
encode_series_dropped  # event_log: SERIES_DROPPED payloads, against decode_series_dropped
decode_manifest  # snapshot_codec: the manifest alone, against encode_manifest
encode_catalog  # catalog: a DEFINITIONS payload, against decode_catalog

# Write paths with no entry point yet: the ingest port, which takes neither
# so far, and checks arriving as facts in the WAL, settle them.
drop_series  # an operator's drop: the ingest port will call it once it takes one
subscribe  # a check added at runtime: checks as facts in the WAL settle whether it stays

# Codes of the ingest port that nothing in gregoreo names yet: the page has them, so a client
# reads each by its name, and `ingest` gives them once it judges a bundle (ADR 0088).
ANOTHER_IN_FORCE  # RefusalCode 15: another fact is in force than the client knew
INVALID_CONTENT  # RefusalCode 16: the content of a bundle's fact is not valid
ENTITY_TWICE  # RefusalCode 17: a second fact about one entity in a bundle
NO_ROOM  # RefusalCode 18: too many checks, or too many bytes of definitions
ENDED_SINCE_READ  # RefusalCode 19: something ended since the client read
ANOTHER_LOG  # RefusalCode 20: the bundle names the log of another data directory

# Records: provenance kept beside the files it describes, and a value a
# benchmark run records. The vendoring record (where a static file came from,
# its hash and licence) is read by tests, which check the files against it;
# it is the record itself, not a test's expected value parked in gregoreo.
# SYNC_METHOD is read by bench/run.py. A name kept only so a test can read
# its expected value is dead code instead: the test holds it.
COPIED  # the logo files' sources and sha256; tests hold the copies and docs/assets to them
license  # Vendored.license: each vendored file's licence; tests hold it permissive
SYNC_METHOD  # the WAL's sync call, named in each benchmark run's metadata (bench/run.py)
