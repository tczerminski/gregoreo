"""Names vulture reports that are kept on purpose, each with its reason.

The format is pinned by tests/test_vulture_gate.py: one `name  # reason` line
per entry.

vulture reads this file as code: a name written here counts as used, by
name only, anywhere in gregoreo/. So an entry also hides any other dead name
spelled the same; the gate's test takes each line out in turn and fails when
vulture no longer reports the name, so an entry goes when its use goes.
ADR 0069 says what qualifies and why.
"""

# Names the standard library reads by name: http.server and socketserver
# look them up on the handler or the server, never through gregoreo's code.
do_HEAD  # http.server dispatches a HEAD request to do_HEAD by name
do_POST  # http.server dispatches a POST request to do_POST by name
daemon_threads  # socketserver.ThreadingMixIn reads it when it starts a handler thread
block_on_close  # socketserver.ThreadingMixIn reads it in server_close
request_queue_size  # socketserver.TCPServer passes it to listen()
server_name  # HTTPServer's attribute, set in server_bind as HTTPServer.server_bind does
server_port  # HTTPServer's attribute, set in server_bind; tests read it for the bound port
close_connection  # BaseHTTPRequestHandler.handle reads it to end a keep-alive connection
request_version  # BaseHTTPRequestHandler.send_response reads it to choose the status line
__cause__  # the exception machinery reads it: the chained cause a traceback prints

# Keys of TypedDict answers: typing reads the class body as the dict's keys,
# and the code writes and reads them as string keys, which vulture does not
# see. Each is part of a versioned answer (ADR 0036).
semantics  # Check.Definition's key: the evaluation-semantics number in a definition
beyond_retention  # ChartAnswer's key: the chart reaches below the retention floor
decision_lsn  # EpisodeDelivery's and RoundDelivery's key: the decision delivered
dead  # Sections' key: the dead checks of the shard answer
audit_problem  # Reader's key: why following audit.log stopped
series_problem  # Reader's key: why following the series stopped
poller_failure  # Reader's key: why the poller stopped
audit_doubt  # Reader's key: a doubt about audit.log, not yet a problem
series_doubt  # Reader's key: a doubt about the series, not yet a problem

# Test seams of the crash model (ADR 0023, ADR 0024): the crash sweeps and
# the fault tests drive them; nothing in gregoreo does. Each is documented
# where it is defined.
crash  # MemoryMedium.crash: what a restart sees after a crash
tear  # MemoryMedium.tear: a torn record, as a power cut mid-write leaves
fail_after  # MemoryMedium.fail_after: the n-th next write crashes, clean or torn
failure_pending  # MemoryMedium.failure_pending: whether an armed failure has not fired
pump_once  # Writer.pump_once: one batch on the calling thread, to step a writer
followers  # LiveShard.followers: streams connected; the stream tests wait on it, never sleep

# Codec halves fuzzed on their own: gregoreo reaches the same bytes through
# another path, and the decoder fuzz and the codec tests call these.
decode_timestamps  # column_codec: the timestamps stream alone, against encode_timestamps
read_index  # compacted: a whole .col's index; the size benches read it too
encode_series_dropped  # event_log: SERIES_DROPPED payloads, against decode_series_dropped
decode_manifest  # snapshot_codec: the manifest alone, against encode_manifest
encode_catalog  # tenant_log: a DEFINITIONS payload, against decode_catalog

# Write paths with no entry point yet: the planned ingest port over Unix
# domain sockets, and checks arriving as facts in the WAL, settle them.
drop_series  # an operator's drop: the ingest port over Unix domain sockets will call it
subscribe  # a check added at runtime: checks as facts in the WAL settle whether it stays

# Public names nothing in gregoreo reads but a test or a bench holds as a
# contract: the record a rule is checked against.
CAUSES  # the one vocabulary of every decision's cause; tests hold cause_of to it
LINK  # palette token, shard.css's --link; tests/test_palette.py holds the two equal
PROBLEM_GROUND  # palette token, shard.css's --problem-ground; the palette test holds it
PROBLEM_BORDER  # palette token, shard.css's --problem-border; the palette test holds it
QUARANTINED_GROUND  # palette token, shard.css's --quarantined-ground; held by the palette test
QUARANTINED_BORDER  # palette token, shard.css's --quarantined-border; held by the palette test
COPIED  # the logo files' sources and sha256; tests hold the copies and docs/assets to them
license  # Vendored.license: each vendored file's licence; tests hold it permissive
icons  # Assets.icons: the sprite's versioned URL; tests hold the pages' icons to it
SYNC_METHOD  # the WAL's sync call, named in each benchmark run's metadata (bench/run.py)
hot_bytes  # SeriesCache.hot_bytes: the hot tail's memory, outside the budget (ADR 0045)
time_text  # nothing in gregoreo calls it, only its test; it goes with that test
