# Gotchas: ingest

Behaviour of `ingest` that is correct, deliberate, and still likely to
surprise you: admission, configuration, what is owed and the reports
that settle it, and compaction, which `ingest` schedules and commits. Each entry says
what you might expect, what happens instead, why, and where the decision is
recorded. A gotcha that spans packages stays in the root
[gotchas](../../../docs/gotchas.md).

## Ingestion

### An older sample of a series is refused, and vmagent then drops it

- **You might expect:** samples that arrive late are stored in their place.
- **What happens:** each series is kept in time order. A sample older than the
  series' last one is refused (400 at the gateway). vmagent does not retry a
  400, so those samples are lost.
- **What to do:** run vmagent with `-remoteWrite.queues=1`. With several queues,
  blocks held back by a dropped connection or a slow write are sent by several
  workers at once, and a newer block can overtake an older one.
- **Why:** checks replay deterministically only over ordered input. Late
  samples are planned through a watermark, a fact in the log saying how far
  a shard's data time has reached, with its own ADR and benchmark (ADR
  [0044](../../../docs/adr/0044-the-check-language-and-the-config-compiler.md), "Decision
  4: the watermark").
- **Where:** [docs/features.md](../../../docs/features.md#pointing-prometheus-and-vmagent-at-gregoreo), ADR [0033](../../../docs/adr/0033-remote-write-ingestion.md).

### A resend older than the hot tail is refused as late

- **You might expect:** a sample sent again (a sender's retry) is accepted as a
  duplicate as long as it is retained, as it was before.
- **What happens:** a resend is a duplicate (204, nothing written) only if
  the registry still holds that sample: the hot tail (the newest closed
  segment and the active one) and each series' newest sample. A resend of an
  older sample is refused as out of order (`OutOfOrderSample`, a 400 at
  the gateway), live and after a restart alike. The sample is still in the
  log and readable (`read_series`); only the resend is refused.
- **Why:** memory is bounded by the hot tail, not the TTL, and a restart
  replays only the hot tail; holding every retained sample to recognize
  old resends would make memory grow with the TTL again and make live and
  restart decide differently. Prometheus and vmagent resend within minutes,
  and the hot tail at 64 MiB covers hours.
- **Where:** `SeriesRegistry.roll`, `RecordScratchpad.record`'s `_is_duplicate` and `Series.value_at`,
  ADR [0042](../../../docs/adr/0042-local-recovery.md) ("The behaviour that changes for
  users"), [0029](../../../docs/adr/0029-retention-ttl-per-tenant.md) (amendment, local
  recovery).

### `held` shows a sample past the TTL that `latest` leaves out

- **You might expect:** `TimeSeriesStore.held` and `latest` agree on each
  series' newest sample.
- **What happens:** once a sample is older than the TTL, `latest` leaves it
  out at once, and `held` still gives it until the next roll. A restart
  evicts by the clock as it starts, so there `held` lacks it already: to
  compare a live store with a restart, compare what is within the TTL.
- **Why:** `latest` is bounded by the clock when it is read; memory is freed
  at a roll. `held` says what memory holds, or it could not show that an
  eviction happened. A resend of such a sample is refused as too old either
  way, held or not.
- **Where:** `TimeSeriesStore.held`, `SeriesRegistry.evict_before`, ADR
  [0042](../../../docs/adr/0042-local-recovery.md) ("Memory is the hot tail"),
  [0029](../../../docs/adr/0029-retention-ttl-per-tenant.md).

### One bad sample does not fail its batch

- **You might expect:** a batch (a scrape, a remote-write request) is accepted or
  refused as a whole.
- **What happens:** bad samples (out of order, an empty label value, labels the
  log can't encode) are refused one by one and reported in the result. The
  rest of the batch is written.
- **Where:** [docs/features.md](../../../docs/features.md#group-commit), ADR [0013](../../../docs/adr/0013-group-commit-one-record-per-batch.md),
  [0037](../../../docs/adr/0037-labels-normalized-at-ingest.md).

### An integer threshold of `2**53 + 1` is refused, `2**53 + 2` loads

- **You might expect:** any integer threshold up to the largest float loads.
- **What happens:** the config refuses an integer threshold a float cannot
  hold exactly, naming the nearest float: `9007199254740993` is refused
  ("not exact as a float, the nearest is 9007199254740992.0"), while
  `9007199254740994` loads. Above `2**53` only some integers have a float
  of their own, so `10**308` is refused too, and is written `1e308`. A number
  with a fraction or an exponent says it is a float and is not refused.
- **Why:** the check holds its threshold as a float, the one value it
  compares and its version hashes. Rounding silently would decide on a
  number the file does not say.
- **Where:** `load_config` (`_build_check`), `Check.__init__`, ADR
  [0026](../../../docs/adr/0026-config-from-the-repo-identity-and-config-applied.md)
  (amendment 2026-12-20).

### A log failure ends the process with no answer to anyone

- **You might expect:** the client whose frame failed is told so, and
  `ingest` closes its store before it exits.
- **What happens:** what a frame or a compaction step raises is one
  critical line, then `os._exit(70)`. Every client sees a dropped connection, and
  nothing is closed. They report again what was not acknowledged; what was
  durable already is a duplicate. The gateway answers its sender 503.
- **Why:** an answer and a `close()` can each hang on the disk that failed,
  and a process that hangs in its exit looks alive to its supervisor.
- **A frame that does not follow the page is not one:** it cannot have touched the
  store. It ends its client's stream, and `ingest` goes on.
- **Where:** `log_failure_exits` in
  `gregoreo/ingest/adapters/port/serving.py`;
  ADR [0072](../../../docs/adr/0072-ingest-has-one-thread.md);
  `tests/test_ingest_loop.py`, `tests/test_one_thread.py`.

### An acknowledgement on the port does not say that anything was written

- **You might expect:** a sample `ingest` will not take, such as one older than
  the retention time, ends the stream or gets some error, as a 400 does at the gateway.
- **What happens:** its frame is acknowledged like any other. The refusal is a
  line inside the acknowledgement, and a frame whose every sample is refused is
  acknowledged with nothing written. A client that only counts acknowledgements
  loses those samples in silence.
- **What to do:** read the refusals of every acknowledgement.
- **Why:** acknowledged means settled: the client never has to send the report
  again. A refusal is permanent, so it is settled too, and the other reports of the
  stream are not held back by it.
- **Where:** [port.md](../../facts/docs/port.md) ("ACKNOWLEDGED"),
  `Stream.take` in `gregoreo/ingest/application/stream.py`.

### Part of a frame can be in the log

- **You might expect:** a frame of the port is written whole or not at all, as it is
  acknowledged as a whole.
- **What happens:** a frame is written as records of up to 64 KiB, each synced before
  the next, and a full frame is 9 of them. If `ingest` is killed in between, the
  first samples of the frame are in the log and the rest are not. Checks have
  decided on the first ones, and an alert may have fired. No acknowledgement was sent.
- **What to do:** report the whole frame again on a new stream. The samples already
  written are not written twice.
- **Why:** a request at the gateway is not atomic either. A frame that is would need a
  mark in the WAL where it ends, and a recovery that takes back what comes before a
  missing one.
- **Where:** [port.md](../../facts/docs/port.md) ("Frames"), ADR
  [0079](../../../docs/adr/0079-the-ingest-port-is-a-stream-of-facts.md).

### Code 7, out of order, can mean "already written"

- **You might expect:** a refused sample is not in the log.
- **What happens:** a client reports its samples again after a lost connection. Those
  `ingest` still holds in memory are accepted as duplicates. An older one gets code 7,
  though it was written the first time. It cannot be told from a sample that is
  really late.
- **Example:** a frame has samples of one series at 1000 and at 2000, and both are
  written, but the acknowledgement is lost. Two segments roll before the client is back. Reported again,
  2000 is accepted, as each series' newest sample is always held, and 1000 is refused
  with code 7.
- **What to do:** do not count code 7 as a loss for samples that are reported again.
- **Why:** `ingest` holds the hot tail and each series' newest sample, not all it ever
  wrote
  ([above](#a-resend-older-than-the-hot-tail-is-refused-as-late)).
- **Where:** [port.md](../../facts/docs/port.md) ("When the stream ends"),
  `SeriesRegistry`.

### A send on the port fails, and the reason is still there to be read

- **You might expect:** once a send fails (a broken pipe, a reset), the connection has
  nothing more to say.
- **What happens:** a frame that does not follow the page ends the stream. `ingest` sends
  the last acknowledgements and STREAM_ENDED, then closes with the client's later frames
  unread. A client that had more frames on their way sees its send fail first. What
  `ingest` said can still be read, up to the end or a reset.
- **What to do:** after a failed send, read to the end before you open a new stream.
- **What goes wrong otherwise:** the client does not learn which frame ended the stream. It
  reports all that is not acknowledged again, that frame first, and so ends every new
  stream too, for ever. In a gateway that is the stream of every request.
- **Where:** [port.md](../../facts/docs/port.md) ("When the stream ends"),
  `Connection.send` in `gregoreo/ingest/adapters/port/port_server.py`.

### The socket's file is there, and nobody listens

- **You might expect:** the file given to `--socket` exists only while `ingest`
  runs.
- **What happens:** it stays after a stop, as after a crash. A connect to it is
  refused, and the next start replaces it.
- **Why:** a stop that removed it by its name could remove the socket of another
  `ingest` started there since, and a start has to cope with a crash's file
  anyway.
- **Where:** `listen` in `gregoreo/ingest/adapters/port/port_server.py`.

### Two `ingest`s started at one moment can share a stale socket's path

- **You might expect:** the second `ingest` given the same `--socket` always
  exits with 2, as it does when the first one is serving.
- **What happens:** if a stale file is there and both start at the same moment,
  both can find it stale. The later one takes the name. The first one goes on,
  serving a socket nobody can reach.
- **Why:** a start tells a stale socket by connecting to it, and between that
  and its own `listen` another start can do the same. It takes a wrong config:
  with one data directory, its lock lets only one of them get that far. The log
  is safe either way. A lock file beside the socket would close the gap, at the
  cost of one more file.
- **Where:** `listen` in `gregoreo/ingest/adapters/port/port_server.py`.

## Configuration

### A leftover `tenant.json`, or a config that can't be read, stops every command

- **You might expect:** a file `ingest` doesn't use to be ignored, and settings
  it can't open to mean the defaults, as a missing `shard.json` does.
- **What happens:** `ingest` and `verify` exit 2 when the
  directory given to `--config` holds the name `tenant.json`: an empty file, a
  directory or a symlink to nothing, and also beside a good `shard.json`. They
  exit 2 as well when `shard.json` is a symlink to nothing, or when the
  directory has no search permission; the error may then name `tenant.json`,
  the first name looked for, though no such file is there.
- **Why:** every key is optional, so the start would succeed on the defaults,
  and the default TTL of 15 days would delete, at the next roll, what a longer
  one kept.
- **What is not refused:** a missing `shard.json` (the defaults), and any other
  name, `Tenant.json` and `tenant.json.bak` among them.
- **Watch out:** the rule covers the settings only. A `checks` directory that
  can't be listed still loads as no checks.
- **What to do:** rename `tenant.json` to `shard.json`; the keys are the same.
- **Where:** `load_config` in `gregoreo/ingest/application/config.py`, ADR
  [0074](../../../docs/adr/0074-shard-not-tenant.md).

## Delivery

### A notification can arrive twice

- **What happens:** delivery is at least once. A sender that crashes after
  sending and before its report is durable sends again. What the log names as delivered
  is not owed, even if it shares its LSN with one that failed.
- **What to do:** deduplicate on `(check, version, group, lsn)`.
- **Where:** ADR [0006](../../../docs/adr/0006-at-least-once-delivery.md),
  [0082](../../../docs/adr/0082-delivered-names-its-notifications.md).

### What is owed grows while nobody reports

- **You might expect:** alerts nobody reports delivered, because `deliver` does not run, to cost
  their records in the log, once.
- **What happens:** each stays owed, and every segment begins with a snapshot that holds all
  that is owed. That is 109 bytes a notification for a check grouped by one short label, in every
  snapshot: 1,000 owed take 109,000 bytes of each. Nothing bounds it. A resolved alert owes two
  notifications, its FIRING and its OK.
- **What does not happen:** more rolls. A roll counts the segment's events and not its snapshot,
  so with 1,000 owed and segments of 8 KiB, 100 batches still roll 3 times, as with nothing owed.
- **What gives first:** memory. What is owed is held in it, at some 20 times its bytes in a
  snapshot. A start and a batch that rolls get slower too. One internal measurement in a
  container, with 200 series flipping and nobody reporting. The times and the memory are the
  Python reference's: they show how it grows, and are not to be compared with anything else
  (ADR [0046](../../../docs/adr/0046-measure-what-transfers.md)):

  | Owed | Start | A batch that rolls | Newest segment | Memory added | Peak |
  |---|---|---|---|---|---|
  | 20,000 | 1.0 s | 0.07 s | 2.2 MB | 36 MiB | not noted |
  | 100,000 | 4.6 s | 0.33 s | 10.9 MB | 223 MiB | 345 MiB |
  | 600,000 | 27.1 s | 2.14 s | 65.4 MB | 1,385 MiB | 2,100 MiB |

- **And with a disk limit:** it counts whole files. Once the snapshots alone are over
  `max_disk_bytes`, every roll deletes every closed segment. With a limit of 100,000 bytes, after
  those 100 batches, a restart and 100 more, 1 segment was kept with 1,000 owed and 7 with none.
- **What to do:** run `deliver`, which reports what it sent. Where it may be down for long, leave
  room for this in memory and in the disk limit. What a check owes is
  superseded when it is removed or changed: one `CheckClosing` is left of it.
- **Why:** the snapshot is what lets retention delete old segments whatever is owed (ADR
  [0027](../../../docs/adr/0027-snapshot-at-the-start-of-each-segment.md)). Bounding it would
  mean dropping an alert that nobody was told of.
- **Where:** `TimeSeriesStore.snapshot` in `gregoreo/ingest/application/store.py`,
  `LogWriter.roll` and `size` in `gregoreo/ingest/infrastructure/log_writer.py`,
  `tests/test_nobody_reports.py`.

### Every segment repeats the definitions in force, and a roll syncs them in pieces

- **You might expect:** a check's definition to cost its record, once.
- **What happens:** every segment begins with a snapshot that holds the definition of each check
  in force. The snapshot is written in payloads of 64 KiB, each synced by itself, on the one
  thread. Definitions of 145 bytes cost nothing to speak of: 10,000 of them take 1.9 MB and 33
  syncs. 10,000 of 16,384 bytes, the most one may have, take 164 MB and 2,512 syncs at each roll.
  A shard has at most 100,000 (`MAX_CHECKS`): of 250 bytes each, that is about 27 MB and some 420
  syncs. A bundle that a client reports may not take them past 33,554,432 bytes together
  (`MAX_DEFINITIONS_BYTES`). A start's config is not held to that.
- **And with a disk limit:** it counts whole files, so these repeats count against
  `max_disk_bytes`, as what is owed does.
- **What to do:** nothing, for ordinary checks. With matchers of thousands of labels, leave room
  for the snapshots in the disk limit.
- **Why:** retention deletes the segment a definition was written in, and past that only the
  snapshot says what the check was (ADR
  [0085](../../../docs/adr/0085-a-checks-definition-is-a-fact.md)). One sync before the
  snapshot's last record and one after it would be enough; that is not built.
- **Where:** `LogWriter.roll` in `gregoreo/ingest/infrastructure/log_writer.py`,
  `DefinedChecks.snapshot` in `gregoreo/ingest/domain/defined_checks.py`,
  `tests/test_definitions_recorded.py`.

### A config with too many checks is refused whole

- **You might expect:** any number of check files to load, or the ones past a limit to be left out.
- **What happens:** with more than 100,000 checks the start is refused (exit 2, `100000 checks may be
  defined, 100001 are wanted`), and the log and the audit stay byte for byte as they were. The
  very first start may leave a log that is empty: one is made before the checks are counted. The
  checks that the config drops make room for the ones it brings.
- **What to do:** a second shard.
- **Why:** each segment begins with every definition in force (ADR
  [0086](../../../docs/adr/0086-a-checks-removal-is-a-fact-that-cites-its-definition.md), "At most
  100,000 checks"). A log with more, written under a higher limit, is still read.
- **Where:** `DefinedChecks.changes` in `gregoreo/ingest/domain/defined_checks.py`, asked in
  `TimeSeriesStore.__init__`.

### Many checks that open at one sample can refuse every sample of its series

- **You might expect:** any number of checks to follow one series, up to the limit of the config.
- **What happens:** when too many of them open at one sample, the sample is refused with
  `TooLargeForTheLog`. What they decided is undone, so the next sample above their thresholds is refused
  too. The series takes no sample until one comes at which fewer of them open. Other series go on.
- **The number:** a sample and its decisions are one record of at most 65,535 bytes. For a check's name of n
  bytes a phase change takes 45 + n and an alert change 33 + n + 4. With names of 7 bytes, 682 checks
  fit and 683 do not. Longer names, or labels that `independent_by` names, lower it.
- **When:** a series crosses all their thresholds at once. Also after the checks are defined, or defined anew by a
  release with a new `EVALUATION_SEMANTICS`, if the series stands above already.
- **Why:** a unit never spans records, so that a crash leaves no sample without its decisions (ADR
  [0049](../../../docs/adr/0049-decisions-are-facts-in-the-wal.md)).
- **Where:** `gregoreo/facts/infrastructure/event_log.py`.

### A quarantine too large for a record stops every start until its check leaves the config

- **You might expect:** a start that fails to leave the log as it was, or the next one to pass.
- **What happens:** a check raises on a sample in the replay that it had passed live. The start is to
  write its quarantine, which holds the labels of that sample's series, the check's identity and the
  error. Labels that just fit a record of 64 KiB leave no room for the other two, and the start fails
  with `quarantine exceeds a record`. Each later start meets the same sample, writes nothing and
  fails in the same way.
- **What to do:** take the check out of the config. The next start writes its removal and runs.
- **Why:** without its fact the check would be out and nobody told. A series with labels of nearly
  64 KiB is rare enough for the shard to stop and say so.
- **Where:** `TimeSeriesStore.__init__` in `gregoreo/ingest/application/store.py`,
  `tests/test_too_many_checks.py`.

### A start that is cut can leave a part of the config's checks in force

- **You might expect:** a start to bring all that the config changes, or nothing.
- **What happens:** the changes are written as records of 64 KiB, the removals by name, then the
  definitions by name. A kill or a power cut leaves the first records, each whole. With 600 new checks
  of 250 bytes that is 0, 257, 514 or 600 of them, never another number.
- **What to do:** start again. With the same config the start writes what is missing. With another it
  goes on from what is in force, and removes what that config does not have.
- **Why:** one record cannot hold every config, and each beginning of the changes is a state that the
  facts describe (ADR [0087](../../../docs/adr/0087-a-bundle-of-reported-facts-is-one-record.md), "A
  start writes what its config changes as bundles").
- **Where:** `TimeSeriesStore.__init__` in `gregoreo/ingest/application/store.py`,
  `tests/test_a_start_in_bundles.py`.

### A bundle is accepted though one of its checks does not run

- **You might expect:** an accepted bundle to mean that each check it defines judges samples.
- **What happens:** a check can raise as it begins, when it is told of its series. The bundle is
  accepted all the same, with an LSN for each report. That check is quarantined at its definition, the
  others run. The same bundle sent again is answered with the same LSNs, and changes nothing of it.
- **What to do:** look at the open problems after a bundle. Another version of the check, or its
  removal, ends the problem.
- **Why:** the check is built once its definition is durable, and by then the bundle cannot be refused
  (ADR [0089](../../../docs/adr/0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md),
  "A bundle at run time").
- **Where:** `report_bundle` in `gregoreo/ingest/application/store.py`,
  `tests/test_report_bundle.py`.

### A start ends what was defined through the port

- **You might expect:** a check that a client defined, and `ingest` accepted, to stay until a client
  removes it.
- **What happens:** the next start removes it, if the config does not have it, and closes its alerts.
  One that a client replaced or removed comes back as the config has it.
- **What to do:** put the change into the config too, before the next start.
- **Why:** a start still brings the log to what its config says, and the log does not say whether a
  client or a start wrote a definition. Planned: checks leave the config, and come through the port alone (ADR
  [0089](../../../docs/adr/0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md)).
- **Where:** `DefinedChecks.changes` in `gregoreo/ingest/domain/defined_checks.py`.

### Bundles do not roll the log

- **You might expect:** a segment that bundles filled to be closed, as one that samples filled is.
- **What happens:** only a batch of samples, or a drop of series, rolls. Until then each bundle makes
  the active segment longer. A shard that gets no samples meanwhile runs no retention either, and a
  start replays all of that segment.
- **What to do:** nothing. The next batch rolls it.
- **Why:** a report of deliveries does the same (ADR
  [0089](../../../docs/adr/0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md),
  "A bundle at run time").
- **Where:** `report_bundle` and `roll_and_retain` in `gregoreo/ingest/application/store.py`,
  `tests/test_report_bundle.py`.

### A bundle of checks that take every series holds up the shard

- **You might expect:** a bundle to cost what its size says: at most one record of 64 KiB.
- **What happens:** each new check is told of each live series that it takes, on the one thread, and
  no sample is taken in until all are. 257 checks that each took all of 10,000 series held it for
  7.9 seconds (an internal number of one laptop), and a client waits for ten. One check that took all
  of 100,000 needed 0.44.
- **And afterwards:** each pair of a check and a series it takes is 35 bytes in every later snapshot,
  also with no sample seen, and some 270 bytes of memory (internal too). Those 257 checks make it
  90.3 MB at the start of every segment.
- **What to do:** give a check the matcher it needs. Send many checks that take everything in several
  bundles: samples are taken in between.
- **Why:** a check judges from its definition on, so it has to follow its series before the next sample
  (ADR [0089](../../../docs/adr/0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md)).
- **Where:** `Lives.run` in `gregoreo/ingest/application/lives.py`,
  [docs/bench/checks-cost.md](../../../docs/bench/checks-cost.md).

### A check that comes back is defined again, with the same bytes

- **You might expect:** one `CheckDefined` for each identity, ever.
- **What happens:** a check that was removed, or given another version, is not in force. The start
  that has it again writes its definition again, so the log and the audit can hold it twice, at two
  LSNs. A removal says which of them it ends.
- **Why:** a definition says from when a rule was in force, not only what it was (ADR
  [0086](../../../docs/adr/0086-a-checks-removal-is-a-fact-that-cites-its-definition.md)).
- **Where:** `DefinedChecks` in `gregoreo/ingest/domain/defined_checks.py`,
  `tests/test_definitions_recorded.py`.

### A delivery that is owed can be refused, and stays owed

- **You might expect:** a delivery the port's page allows to be recorded, or the notification
  to be done with once `ingest` has answered.
- **What happens:** the name of an alert with a group of about 60 KiB can leave no room in a
  record for a large receipt. `ingest` refuses that delivery with code 12, takes the rest of the
  frame, and still owes the notification. A failure with such a name and a long error is refused
  as well, but only while no delivery problem is open: once one is, the same failure is accepted,
  as nothing is written of it.
- **What to do:** report the delivery with smaller receipts, or group the check by fewer labels.
  Only fewer labels help when the name alone fills a record: a delivery with no receipts is
  refused then too.
- **Why:** nothing in the log says that it went out, so "not owed" would be untrue, and an error
  that ends `ingest` would end it again each time the frame is repeated.
- **Where:** `report_delivered` and `report_delivery_failed` in
  `gregoreo/ingest/application/store.py`, `LogWriter.check_fits`, ADR
  [0082](../../../docs/adr/0082-delivered-names-its-notifications.md).

### A delivery and a failure after it open a new problem

- **You might expect:** one more failure during an outage to change nothing about
  the delivery problem.
- **What happens:** if a delivery was accepted just before it, the log gains a `Delivered`, a
  `DeliveryRestored` and a `DeliveryFailed`, and the problem has a new LSN and a new `since`.
- **Why:** any accepted delivery closes the problem, and the next failure opens another. Waiting
  for the notification that failed would keep a problem open for ever if a closing superseded
  it.
- **Where:** `report_delivered` and `report_delivery_failed` in `gregoreo/ingest/application/store.py`,
  ADR [0038](../../../docs/adr/0038-problems-are-facts.md).

### A check that cannot run is a problem, not a silence

- **You might expect:** a definition in the log that this release does not know to stop the start, or
  to be left out.
- **What happens:** the check is quarantined at its definition (`InvalidDefinition`), and the others
  run. The start writes one `CheckQuarantined`, later starts write none, and `/status` is not healthy
  until the check is removed or defined anew.
- **Why:** such bytes come from another release, which could run them, so the log is not damaged. A
  definition in the config is judged before anything is written, and is refused there.
- **Where:** `_begin` in `gregoreo/ingest/application/store.py`, ADR
  [0089](../../../docs/adr/0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md),
  `tests/test_checks_from_the_log.py`.

### A snapshot without the section of a check in force refuses the log

- **You might expect:** such a check to begin anew at that snapshot.
- **What happens:** the start is refused as for any damage, naming the check and the snapshot, unless the
  snapshot's own problems hold the quarantine that says that the check was out. Nothing is written.
- **Why:** the store writes a section for every check that runs. Begun anew, a check that held an alert
  open would close it without a word.
- **Watch out (tests):** a snapshot written by hand needs a section for each definition it holds in
  force. For a check that follows no series it is four zero bytes.
- **Where:** `_resume` in `gregoreo/ingest/application/store.py`,
  `tests/test_a_snapshot_that_forgot_a_check.py`.

### A `Delivered` in the log can change nothing

- **You might expect:** a `Delivered` that says FIRING to leave that alert open in the next start.
- **What happens:** it counts only if its check is in force and the decision it names is not below
  the LSN of that check's definition. One of a life that is over opens nothing and closes nothing, also
  when the same bytes are in force again under the same identity.
- **Why:** an alert is open only under a definition in force, and that definition's LSN is all that
  tells one life from the next. Nothing is kept of a check that ended.
- **When:** in no log that `ingest` wrote: a report that comes after the closing is refused, as what it
  names is owed no more. A start reads such a log all the same and takes it for no damage.
- **Watch out (tests):** a snapshot written by hand is refused if it has an alert of a check that is
  not in force, or one from before its definition.
- **Where:** `OpenAlerts` in `gregoreo/facts/domain/open_alerts.py`, `check_definitions` in
  `gregoreo/facts/infrastructure/bundle_codec.py`, `tests/test_open_alerts.py`, ADR
  [0089](../../../docs/adr/0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md).

## Replay

### Renaming `DecisionMismatch` would change how an old log replays

- **You might expect:** an exception's class name to be code only, free
  to rename like any other identifier.
- **What happens:** a quarantine's fact (`CheckQuarantined`) records its
  error as a value, `ErrorValue`, whose `type` is the exception's class
  name. Replay matches that string once: a recorded decision at the
  quarantine's own sample stays live only when the quarantine's error is
  not `DecisionMismatch.__name__` (`inert`). Rename the class, and a log
  written before the rename holds the old name, so its mismatch
  quarantines replay as if they were apply failures.
- **Why:** a fact holds values, never exception objects (they are read
  back by other processes); the class name is the error's value. ADR
  [0066](../../../docs/adr/0066-names-in-the-code-are-the-glossarys-terms.md)
  renames classes and keeps `DecisionMismatch` as it is.
- **Where:** [`application/deciding.py`](../application/deciding.py)
  (`inert`), `ErrorValue` in
  [`facts/domain/events.py`](../../facts/domain/events.py).

## Compaction

### A damaged `.seg` older than the hot tail holds up compaction, not the start

- **What happens:** the start doesn't read it, so it starts. The compactor's
  child reads it and fails on every retry, a WARNING per retry delay naming
  the segment; every newer segment waits behind it (head-of-line) until
  retention deletes it. The same for a `.seg` replaced by another of the
  same size whose records all read: the build succeeds, the seal refuses
  its `.col` (its chain hash is not the manifest's), and the job is aborted.
- **What to do:** a WARNING that names the same segment again and again is a
  reason to run `gregoreo verify`.
- **Where:** ADR [0042](../../../docs/adr/0042-local-recovery.md), [0040](../../../docs/adr/0040-compacted-segments.md)
  ("Who builds, who writes, who commits").

### A compaction cancelled by retention answers False, not an error

- **You might expect:** retention waits for a segment's compaction to finish, or
  the compaction fails loudly when its segment disappears.
- **What happens:** retention deletes the segment anyway, with the `.col` being
  written. The store's next `compaction_write` or `compaction_commit` for that
  segment returns False, and the caller drops the job. The store raises
  nothing; `ingest`'s Compactor logs the dropped job as a WARNING, as it logs
  every job it gives up, and starts the next segment at once (see "A failed
  compaction is retried quietly" below).
- **Why:** a disk limit exists for when the disk is filling up; a slow builder
  must not hold it back. Retention may run between any two steps of a job, so
  a cancellation is ordinary, not an error.
- **Where:** `TimeSeriesStore._delete_segment` and the compaction methods in
  `gregoreo/ingest/application/store.py`, `gregoreo/ingest/infrastructure/compactor.py`,
  ADR [0040](../../../docs/adr/0040-compacted-segments.md) ("Who builds, who writes, who
  commits").

### A failed compaction is retried quietly

- **You might expect:** a compaction that fails stops `ingest` or shows on
  `/status`.
- **What happens:** a build that raises, a child that dies or cannot start, a
  build past the 10-minute timeout (its child is killed), or a job cancelled by
  retention: each logs one WARNING (logger
  `gregoreo.ingest.infrastructure.compactor`) and nothing else. No fact in the log,
  no `/status` problem, no fail-stop. The `.seg` stays, valid, and is tried
  again once 60 s have passed, in an idle shard too. If retention deleted the
  segment meanwhile, there is nothing to retry: the next segment starts at
  once, with no delay.
- **The WARNING is one line:** of what a failed child wrote on its standard
  error it quotes the last line that is not blank, and the end of that line
  when it is longer than 512 bytes. A traceback's last line is the error
  itself; the rest of the traceback is not kept. With `PYTHONVERBOSE` set the
  last line is the interpreter's clean-up, not the reason: unset it to see why.
- **A segment that fails every time holds up all the others:** compaction
  goes oldest first, so every newer segment waits behind it and stays a
  `.seg`. The cost is the whole backlog's disk, not one segment's, until
  retention deletes the stuck segment; with no TTL and no disk limit, that
  is never. Each WARNING (one per retry delay) names the stuck segment and
  the backlog it holds up (`N segments (B bytes) not compacted`): a count
  that keeps growing there means a builder bug or a damaged `.seg` to look
  at. Skipping it was rejected: every closed segment but the newest is a
  `.col`, and a `.seg` left among them would break that rule (ADR [0040](../../../docs/adr/0040-compacted-segments.md),
  head-of-line blocking).
- **Why:** the `.seg` is whole, so a failed compaction loses nothing; a
  fail-stop would turn a disk-saving chore into an outage. The delay keeps a
  segment that fails every time from a hot loop of children. A failure of
  `ingest`'s own appends or sync to the `.col` is different: that is the log's
  disk failing, and it is fail-stop (exit 70) like any other.
- **Where:** `gregoreo/ingest/infrastructure/compactor.py` (`TIMEOUT_S`,
  `RETRY_AFTER_S`, `step` and its `_given_up`), ADR [0040](../../../docs/adr/0040-compacted-segments.md) ("Who builds, who
  writes, who commits");
  `test_a_segment_that_always_fails_holds_back_the_backlog_with_a_warning_per_delay`.

### Compaction can make no progress on an overloaded machine

- **You might expect:** a slow machine compacts late, but compacts.
- **What happens:** the oldest closed segment is always the next one. When
  children start more slowly than segments fill, the backlog grows to the
  TTL, and retention then deletes each segment before its child opens it: a
  WARNING per build, and no `.col` at all.
- **Measured** with 1 KiB segments, a 2 s TTL and 6 CPUs under 12 busy loops:
  1 run of 3 gave up 56 builds in a row and made no `.col` in 30 s; with the
  sender paused, 0 of 4. Few runs, so only an indication, and far from real
  sizes: a 64 MiB segment under a TTL of days leaves a child's start, a
  fraction of a second, no part to play.
- **Why it is accepted:** a segment lost this way was due for deletion, so no
  sample anyone wanted is lost. The cost is disk, a `.seg`'s size instead of
  a `.col`'s, bounded by the TTL. Choosing a younger segment would leave a
  `.seg` among the `.col`s.
- **Testing lesson:** a test that needs a `.col` pauses its sender, as
  retention runs with a batch. The last batch before the pause may still have
  deleted all there was to compact, and then no wait is long enough: the test
  sends more and pauses again.
- **Where:** `LogWriter.compactable`, `Compactor.step`; `tests/test_kill9.py`
  and `tests/test_processes_killed.py` pause their senders for this reason; ADR
  [0072](../../../docs/adr/0072-ingest-has-one-thread.md) ("Compaction under a
  sustained overload").

### `ingest` runs a second Python process while it compacts

- **What happens:** each build is a child process
  (`python -m gregoreo.ingest.infrastructure.build_child ...`), one at a time.
  It reads one closed segment, writes its `.col` to its standard output, and
  exits; it writes nothing on disk. It ends with `ingest`: killed on SIGTERM
  and past its timeout, and by the kernel after a fail-stop or a `kill -9`.
  It ignores Ctrl-C (SIGINT reaches the whole foreground process group), so
  a build in flight never looks like a failed one while `ingest` stops.
- **Why:** building a `.col` is CPU work in Python; on `ingest`'s one thread
  it would hold up every client, which would make alerts late.
- **Where:** `gregoreo/ingest/infrastructure/build_child.py`, `child_build` in
  `gregoreo/ingest/infrastructure/compactor.py`, ADR
  [0040](../../../docs/adr/0040-compacted-segments.md) ("Who builds, who writes, who commits").

### Where `prctl` is forbidden, nothing is ever compacted

- **You might expect:** a sandbox that forbids `prctl` (a seccomp profile)
  costs only the child's tie to its parent.
- **What happens:** the child asks the kernel to die with its parent
  (`PR_SET_PDEATHSIG`) before it builds. If that fails, so does the build,
  every time: a WARNING per retry delay that names `prctl`, and every closed
  segment stays a `.seg` until retention deletes it.
- **Why:** the `.seg` is whole, so nothing is lost and the WARNING says why. A
  child without the tie could be left behind by a `kill -9`, one per restart,
  with nothing to show for it.
- **The tie is to a thread, not to the process:** the kernel sends the signal
  when the parent's *thread* that started the child ends. `ingest` has one
  thread, so it is the same moment. A program that starts a build from a
  short-lived thread loses the child when that thread ends.
- **Where:** `main` in `gregoreo/ingest/infrastructure/build_child.py`.

### Without a writable temporary directory, nothing is ever compacted

- **You might expect:** `ingest` needs to write only in `--data`.
- **What happens:** each build's standard error goes to a temporary file. In a
  container with a read-only root and no `/tmp` no build starts: a WARNING
  every 60 s, `compaction of segment N could not start its build
  (FileNotFoundError(2, "No usable temporary directory found in [...]"))`, and
  every closed segment stays a `.seg`. No data is at risk; the cost is disk.
- **When the directory is full** a failing build cannot write its reason: the
  WARNING says the child exited with 120, and gives none.
- **What to do:** mount a small writable `/tmp`, or set `TMPDIR`.
- **Where:** `child_build` in `gregoreo/ingest/infrastructure/compactor.py`,
  ADR [0072](../../../docs/adr/0072-ingest-has-one-thread.md) ("Compaction").

### The newest closed segment is never compacted

- **What happens:** every closed segment except the newest becomes `.col`. The
  newest stays a plain `.seg`, because it is the hot tail checks read.
- **Where:** ADR [0040](../../../docs/adr/0040-compacted-segments.md) ("What is compacted, and when").

## Testing

### A failed write to standard output fails again at the interpreter's exit

- **What happened:** the build child wrote its frame to `sys.stdout.buffer`,
  flushed it, and reported a failed flush with one line and status 1. For a
  frame that fits in the buffer it ended with 120 and three lines: the bytes
  stay in the buffer after the failed flush, and the interpreter flushes
  `sys.stdout` once more at its exit. A large frame bypasses the buffer, so
  a test with a large frame alone passed.
- **Rule:** a process whose exit status is a contract writes its output
  through a file object of its own on the same descriptor. A test of a write
  that fails (`/dev/full`) covers a size below the buffer's and one above.
- **Where:** `gregoreo/ingest/infrastructure/build_child.py` (`main`),
  `tests/test_build_child.py` (`test_a_build_that_cannot_be_written_is_a_failed_build`).

### A compaction's child stopped before its exec stops `ingest` too

- **What happened:** a process test sent SIGSTOP to the build child as soon as
  it saw it, and now and then `ingest` ignored SIGTERM until the test's timeout.
- **Why:** `subprocess` starts the child with `vfork`, which holds the parent in
  the kernel until the child runs its own program. For that moment `ingest`
  serves nothing, and a signal waits. It is not lost: once the child went on,
  `ingest` exited 0 every time. The moment is short, and only a stop aimed at
  the new child makes it long. `fork` has no such wait, and copies `ingest`'s
  page tables at every compaction instead.
- **Rule:** a test that stops or counts the child takes it for the child only
  once `/proc/<pid>/cmdline` names `build_child`; until then it shows `ingest`'s.
- **Where:** `child_build` in `gregoreo/ingest/infrastructure/compactor.py`,
  `tests/test_one_thread.py` (`_held_compaction`).

### Two samples of one series can fall in one millisecond

- **What happened:** a process test stamped each request with the time now, and
  now and then `ingest` answered 400 instead of 204.
- **Why:** a request over loopback takes about a fifth of a millisecond, and a
  timestamp counts whole ones. The second sample is not later than the first,
  so it is refused, as it should be.
- **Rule:** a test's timestamps rise by construction (one start plus a counter),
  never by the clock.
- **Where:** `tests/test_one_thread.py` (`_send`).
