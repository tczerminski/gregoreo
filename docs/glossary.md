# Glossary

gregoreo's ubiquitous language: one name for each domain term, the same in
code, docs, ADRs, HTTP answers, the page and commits, with no synonyms
([ADR 0048](adr/0048-domain-driven-design.md)). Each term is said in plain
words, with where it is decided or lives. Names in `code` are the names
the code uses, so you can grep for them. The ADRs carry the reasoning;
this page only says what a word means here, and what it doesn't.

New terms are added in the same change that introduces them, as for
[docs/gotchas.md](gotchas.md). A reviewer who meets a term of ours missing
here treats it as a finding.

---

**Abort (`compaction_abort`).** Cancelling a compaction job: its partial
`.col` is deleted and the `.seg` stays as it was. Refused (`ValueError`)
once the job's `SegmentCompacted` is durable, because from then on the
`.col` is the segment. → [ADR 0040](adr/0040-compacted-segments.md)

**Acknowledgement (`port.Acknowledged`; of a *bundle* `bundle.Accepted`, `bundle.Refused`).**
`ingest`'s answer to one *frame* on the *ingest port*: its word that every *report* of the *stream*
up to a number is *settled*, with the *refusals* among the reports of the frame. A bundle is
accepted, with the *LSN* of the fact of each of its reports, or refused, and nothing of it is
written. Not a person's acknowledgement of an alert (*escalation policy*).
→ [`port.md`](../gregoreo/facts/docs/port.md),
[ADR 0088](adr/0088-the-port-takes-bundles-and-no-fact-is-accepted-twice.md)

**Active segment.** The newest segment, the only one still written to. When
it is full, it rolls. Never deleted by retention, never compacted. Not the
same as the *hot tail*, which also includes the newest closed segment.
→ [ADR 0025](adr/0025-segments-and-series-catalog.md)

**Admission (`admit`, `Admitted`).** What becomes of each sample of a batch
before anything is written: refused (an empty label value, the cluster or
the replica label alone, an *out-of-order sample*, *too old*, a *sample conflict*,
unencodable, its unit too big for a record), dropped as a non-leader's, a
duplicate, or accepted with its events encoded, its *tentative decisions*
(*deciding*) after it in its unit. It writes and applies nothing, undoing
what a refused sample decided; `Admitted` is what `append_batch` then
makes durable. It also says which series each sample's labels name
(`series_ids`), whatever became of the sample.
→ [`ingest/application/admission.py`](../gregoreo/ingest/application/admission.py)

**ADR (`docs/adr/NNNN-kebab-title.md`).** An architecture decision record:
one decision, with its context, the options, what was decided, the
consequences, its status and date. Self-contained, numbered in order and
listed in `docs/adr/README.md`. A decision changed later is an amendment
with its date, or a new ADR that marks the old one "Superseded by NNNN";
none is deleted. The only design record gregoreo keeps.
→ [ADR 0000](adr/0000-record-decisions.md)

**Aggregating shard (planned).** A full shard whose input is facts that
other shards report: each written to its own WAL with its *provenance*,
duplicates dropped by it, and global checks (*`all_firing`*,
*`any_firing`*) run over them. The global half of the local/global split
of checks. Not a query over other shards: it reads only its own log.
See *leaf shard*. → [ADR 0020](adr/0020-sharding-kubernetes-native-operator.md)

**Alert (`Alert`).** What a check tells the world about: one per check, or one per
group with `independent_by`. It is `firing` while at least one series of
its group fires, `ok` otherwise (its *alert state*). Not a series' state:
a series can be `pending`, an alert never is. `Alert` holds one group's
alert: its state and a series of the group that shows it, as the check
itself answers (`DecidingProjection.alerts()`).
→ [ADR 0028](adr/0028-a-check-is-one-alert.md),
[`checks/base.py`](../gregoreo/facts/domain/checks/base.py)

**Alert state (`Alert.State`; ok, firing).** The state an *alert* is
in, as the pages show it: `ok` or `firing`, never `pending` (ADR 0028), by
its type: pending is a *series phase*, and an alert state has no member
for it. Stored as explicit codes, `ok` 0 and `firing` 2 (`STATE_CODE`); a
stored 1 is refused as an unknown code. An
open *episode* shows its alert's state; a closed one shows `closed`. One
of the three axes a page's state word is on (with the *series phase* and
the *check state*): filled in its colour, `ok` green and `firing` red.
→ `facts/domain/checks/base.py`, [ADR 0061](adr/0061-one-word-per-state-one-colour-per-word.md)

**Alert change (`AlertChanged`).** A *decision*: the alert of one group
went ok → firing or back, as the log records it. It holds the check, its
version, the group, the series whose sample moved the alert, and the two
states; no LSN and no sample, so the same decision made again on replay
compares equal. The *alert transition* is the same decision as delivered,
built from it; the audit holds a sample's as the `TransitionEntry` made
from the recorded one, not from the decision made again. A drop's alert
closing has none: it stays a derived `AlertTransition`. → [`checks/decisions.py`](../gregoreo/facts/domain/checks/decisions.py)

**Alert transition (`AlertTransition`).** A decision: an alert went ok →
firing or back, at the LSN of the record that caused it (a sample, a
definition, a drop: its `cause`). Derived from the log, never written to it;
replay makes the same ones again. One kind of *notification*.
→ [ADR 0028](adr/0028-a-check-is-one-alert.md),
[`checks/base.py`](../gregoreo/facts/domain/checks/base.py)

**`all_firing` (planned).** An *operator* of the check language over two
or more named checks: `1` while every one's alert is firing, else `0`,
per key. Its arguments are check references (a name and a version),
never streams, in order and with no two equal, so the check's identity
does not depend on the order an author wrote them in. A named check is
ok for a key from the first sample it evaluated for it; one that has
never evaluated the key gives *no value*. A check over it
has one condition, `above 0.5`. See *`any_firing`*.
→ [gregoreo/facts/docs/check-language.md](../gregoreo/facts/docs/check-language.md), Section 9.14;
[ADR 0057](adr/0057-the-check-language-standard.md)

**Anchoring (audit, planned).** Keeping the newest audit chunk's hash
where the process that writes the audit cannot change it: in the WAL as a
fact recorded through `ingest`, in cold storage under object lock, or
published outside. A hash chain proves the chunks belong together, not
that nobody rewrote all of them; an anchor does. Which of these is open.
→ [ADR 0031](adr/0031-audit-log.md#amendment-2026-12-13-the-audit-log-is-chunks-linked-by-hashes-planned)

**At-least-once delivery.** Every notification is delivered, possibly more
than once (after a crash between the sending and its report), never lost. Receivers
deduplicate on `(check, version, group, lsn)`. Not exactly-once.
→ [ADR 0006](adr/0006-at-least-once-delivery.md)

**`any_firing` (planned).** As *`all_firing`*, with `1` while at least
one named check's alert is firing. It fires with the first side that
fires, once every named check has evaluated a sample for the key; until
then it gives *no value*. Nesting ("a and (b or
c)") goes through a named check; that check writes its own
`AlertChanged`, and what it notifies is its *severity*, declared outside
its identity (`silent` for none), never inferred from being read.
→ [gregoreo/facts/docs/check-language.md](../gregoreo/facts/docs/check-language.md), Section 9.14 and
Appendix A.19; [ADR 0057](adr/0057-the-check-language-standard.md)

**Audit chunk (planned).** A closed, immutable piece of the audit log whose
header carries the hash of the chunk before it, as a segment carries
`PREV_HASH`. Lets cold storage ship the audit, a start read only the open
chunk and the closed ones' headers, and each piece be checked on its own.
Where a chunk closes (with each segment roll, or by size or time) is open.
Today `audit.log` is one file with a CRC per record and no hashes.
→ [ADR 0031](adr/0031-audit-log.md#amendment-2026-12-13-the-audit-log-is-chunks-linked-by-hashes-planned)

**Audit follower (`AuditFollower`).** The reader of `audit.log` from a
process that never writes it (`query`, `gregoreo explain`): read-only,
by offset, returning the entries of whole audit writes only (a write cut
by `ingest`'s next start would be entries the audit never held). Damage or
an `OSError` is believed on the second poll that meets it at the same
place, then `problem`, sticky. → `facts/infrastructure/audit_follower.py`,
[ADR 0045](adr/0045-query-process-and-explain.md)

**Audit format version (`AUDIT_FORMAT_VERSION`).** The number the
audit's header begins with (`FORMAT_VERSION u8 | LOG_ID`), 6: the
format whose definitions say which one they replaced (`CheckDefinedEntry.context`). An unknown number, or a header of the log id
alone, is refused by number, never as damage: by a start, `gregoreo
verify` and the *audit follower*. → [ADR 0031](adr/0031-audit-log.md),
[`audit_codec.py`](../gregoreo/facts/infrastructure/audit_codec.py)

**Audit log (`audit.log`).** A second file beside the segments, holding
every domain fact except raw data (samples, series' definitions), each decision
with the sample that caused it. Written after the WAL, never deleted by
retention, so the history outlives the TTL. Derived from the WAL, not a
second source of truth: recovery appends what it lacks. Written by `ingest`
today; planned: hash-linked *audit chunks* built by the *audit process*
from decisions recorded in the WAL.
→ [ADR 0031](adr/0031-audit-log.md)

**Audit damaged (`AuditDamaged`).** What `deliver`'s `Deliverer` raises
once its *audit source* has a `problem`: the audit cannot be followed past
a point. Raised once every notification before that point was handed
on and acknowledged; the `Deliverer` is then FAILED. A restart does not repair it.
→ [`deliver/application/deliverer.py`](../gregoreo/deliver/application/deliverer.py), [ADR 0065](adr/0065-one-directory-per-process.md)

**Audit position (`AuditPosition`).** Where an audit entry is in
`audit.log`: the pair of the audit LSN of the write it came in (its byte
offset, `AuditFollower.last_offsets`) and its index within that write,
compared as pairs. Stable, because the audit is only appended to and a
write is handed out only once it is whole. Each *journal* line carries
one (`audit_offset`, `audit_index`), as evidence; no start goes on from it.
`ShardView.position` is the same pair on the read side.
→ [`deliver/domain/audit_position.py`](../gregoreo/deliver/domain/audit_position.py), [ADR 0065](adr/0065-one-directory-per-process.md)

**Audit source (`AuditSource`).** `deliver`'s inbound port: the audit's
entries as whole writes arrive, read piece by piece, each with its *audit position*, a
`problem` once damage is believed, and a *doubt* while the last poll did not read to the end: then
nothing new is told. Implemented by `FollowedAudit` over the
*audit follower*. `query`'s explorer has a port of the same name over the
same follower, without positions (it counts them in `ShardView`).
→ [`deliver/application/ports.py`](../gregoreo/deliver/application/ports.py), [ADR 0065](adr/0065-one-directory-per-process.md)

**Audited notification (`AuditedNotification`).** A *notification* as the
audit holds it: a `TransitionEntry` or a `CheckRemovedEntry`. What
`deliver` hands to its *notification sink*. Not `Notification`, the facts'
`AlertTransition | CheckClosing` that `ingest` owes.
→ [`facts/domain/owed.py`](../gregoreo/facts/domain/owed.py)

**Audit scanner (`AuditScanner`).** The one definition of a valid
`audit.log`: reads its records in file order into whole writes' entries
and refuses an order the store never writes. SOURCE_LSN never goes down;
at one LSN, at most one fact, first, then only the decisions it caused,
in delivery order; a sample's alert transition right after its series'
phase entry. Used by recovery (which cuts an unfinished write) and by the
*audit follower* (which never cuts).
→ `facts/infrastructure/audit_scanner.py`, [ADR 0031](adr/0031-audit-log.md),
[ADR 0049](adr/0049-decisions-are-facts-in-the-wal.md)

**Audit process (`audit`, planned).** A process of its own that builds the
audit log from closed WAL segments: it copies every event but the samples
into *audit chunks*, and resolves each decision's reference to its deciding
sample into labels, value and time, so entries still read on their own.
Its progress comes back to `ingest` as a fact, and retention waits for it.
Today `ingest` writes `audit.log` itself; a sample's decisions are already
in the WAL ([ADR 0049](adr/0049-decisions-are-facts-in-the-wal.md)).
→ [ADR 0031](adr/0031-audit-log.md#amendment-2026-12-13-every-event-goes-into-the-wal-the-audit-is-built-by-its-own-process-planned)

**Axis tick (`chart_text.axis_ticks`, `g.x-tick`).** A label on an
alert chart's time axis: at the chart's start, at its end, and under each
decision's dot. It says one time on the chart's clock (HH:MM:SS; the last
tick's ends in "data"), at that time's place, with its date on the first
tick and on a tick where the day changes; its title lists every time it
stands for (ISO, `data-times` in ms). Ticks whose labels would overprint
each other merge into one, which says its earliest decision, else the
start, else the end. → [ADR 0045](adr/0045-query-process-and-explain.md#the-pages-layout)

**`BACK`.** The field of a *decision entry* that says how many bytes
back its sample's entry starts: the decision's cause is its own LSN minus
`BACK` (`Recorded.cause`). An offset, not the sample's LSN, so the entry
stays small (u16) and still names its sample when read alone, as a `.col`
reads it. Never 0; the record decoder refuses one that does not land on
the nearest sample before it. The *trigger* of a decision's *cause*, the
one-cause case of ADR 0067, unchanged; context roles, where a kind has
them, follow it. → [`decision_codec.py`](../gregoreo/facts/infrastructure/decision_codec.py),
[ADR 0067](adr/0067-facts-form-a-causal-dag.md)

**Backlog (compaction).** The closed segments, older than the newest closed
one, that are still `.seg`: waiting to be compacted, oldest first. Normal
for a moment after a roll; growing means a build keeps failing (see
*head-of-line blocking*). `TimeSeriesStore.compaction_backlog`.
→ [ADR 0040](adr/0040-compacted-segments.md)

**Backtest (planned).** Replaying the WAL with a proposed config and
diffing its decisions against the recorded ones ("this change would have
added 12 alerts and removed 3 over the last 7 days"), with evidence for
each differing alert. Possible because replay is deterministic. Run by the
analyzer's data-aware level, a process that only reads the logs.
→ [ADR 0044](adr/0044-the-check-language-and-the-config-compiler.md)

**Bad frame (`port.BadFrame`, `port.EndCode`).** Bytes on the *ingest port* that do not follow its
page. They end the *stream*, with a code that says why, and nothing of the frame is written. Not a
*refusal*, which is about one *report*.
→ [`port.md`](../gregoreo/facts/docs/port.md)

**Blamed (`ingest_stream.Blamed`, `deliver`'s `ports.Blamed`).** Of a *frame* of a client: it
ended the *stream* by a bug on one side, and would again. `deliver` ends with 70. Of a request at
the *gateway*: one of its frames made `ingest` end the *stream* as a *bad frame*, and would again, so the request must not
be repeated. The one end of a stream that does not leave a request *unsettled*.
→ [ADR 0080](adr/0080-the-gateway.md)

**Block (of a `.col`, `COL_BLOCK`).** One series' samples, at most `MAX_BLOCK_SAMPLES`, as
two columns (timestamps, values) encoded by the column codec. Blocks are
packed into `COL_BLOCK` records, so a record holds many blocks; a block
read decodes only its own bytes. Its times strictly increase, which every
reader of a block checks (`read_block`). Not a record.
→ [ADR 0040](adr/0040-compacted-segments.md)

**Block (of the port, `port.Block`).** Samples of one time, from one *scraper
replica*, in columns: values, then *series ids*. Not a `COL_BLOCK`, which
holds one series over many times.
→ [`port.md`](../gregoreo/facts/docs/port.md)

**Board watch (`BoardWatch`).** `query`'s own `OwedWatch`, for its status page: besides
whether the oldest notification owed is *overdue*, it knows since when by the wall clock (the
*overdue word*) and how often a wait turned overdue (`crossings`). In memory, gone with the
process. → `query/application/board_watch.py`

**Bucketed strip (`row_strips.columns`, `COLUMNS`).** A row strip cut into at
most 63 columns of whole LSNs, each drawn in the worst state of its LSNs
(`SEVERITY`: quarantined, firing, ok, removed), neighbours of one state joined: a
row is at most 64 segments however long its history.

**Build (compaction).** Making a `.col`'s records from a closed `.seg`, and
proving them lossless by expanding them back and comparing byte for byte.
Done by a child process of `ingest` (`compacted.build_from_path`), never on
`ingest`'s own thread; it only reads.
→ [ADR 0040](adr/0040-compacted-segments.md),
[`compacted.py`](../gregoreo/facts/infrastructure/compacted.py)

**Build child (`build_child.py`).** A plain child process that builds one
segment's `.col` and writes it to its standard output as a *build frame*.
The `Compactor` starts one per build. It dies with its parent and writes
nothing on disk.
→ [`build_child.py`](../gregoreo/ingest/infrastructure/build_child.py)

**Build frame (`build_child.encode`, `decode`).** A whole build as bytes, on
the pipe between a *build child* and `ingest`: the record count, each
record's type, length and payload, and the `.col`'s physical hash. Anything
that is not one whole frame is refused (`BadBuild`). It is never on disk:
not a record's own framing in a `.col` (a header with a CRC), nor
`COL_FRAME`, a record inside the `.col`.
→ [`build_child.py`](../gregoreo/ingest/infrastructure/build_child.py)

**Builder.** What builds a `.col`: `compacted.build`, run by `ingest`'s
child process over a closed `.seg` read by path (`build_from_path`); in
tests, in the test's own process (`compact_inline`). See *Build*.
→ [ADR 0040](adr/0040-compacted-segments.md)

**Bundle (`BUNDLE`, `bundle.Bundle`, `append_bundle`).** *Reports* of decisions about *entities* that a
client sends together through the *ingest port*, and that pass together or not at all. With them it
says the *log id*, how far it had *read up to*, and what each report *replaces* (`bundle.Bundle`). A
running store takes a bundle whole or refuses it (`report_bundle`), and never divides it. In the log it
is one record of at most 64 KiB, with the *facts* written for the reports and one time for all, so a
crash leaves all of them or none. Each fact has an LSN of its own in it, and no two are about one
entity. Not a batch, which is of samples: each is judged alone, and a batch may be cut into several
records.
→ `facts/domain/bundle.py`, `facts/infrastructure/bundle_codec.py`, `ingest/application/bundles.py`,
[ADR 0087](adr/0087-a-bundle-of-reported-facts-is-one-record.md),
[ADR 0088](adr/0088-the-port-takes-bundles-and-no-fact-is-accepted-twice.md)

**Bundle fact (`Bundle.Fact`, `Bundle.FactKind`).** A *fact* that the log holds in the record of a
*bundle*: a check's definition (`CheckDefined`) or its removal (`CheckRemoved`). `ingest` writes it for a
*report* (`Bundle.Report`), which is what a client sends. `Bundle.FactKind` is the number of its kind in the record, and in the
*frame* of the kind a report is to become. `BUNDLE_FACTS` has a row for each kind
(`Bundle.FactTraits`): the kind of *entity* it is about, whether it ends that entity, and how large
its content may be in a frame. It is a *reported fact*. Samples and deliveries are too, and have records
of their own.
→ `facts/domain/bundle.py`, [ADR 0087](adr/0087-a-bundle-of-reported-facts-is-one-record.md)

**Canonical order (of a unit's decisions, `CanonicalOrder`).** The one
order a sample's decisions are written in: right after the sample, by
check identity as one string, `check@version`, strictly ascending
(code-point order; the audit's order too), and for one identity the phase change, then its alert change if the alert
moved. It starts again at each sample. The encoder (`encode_events`)
refuses a list out of it with `ValueError`, the decoder (`decode_record`)
refuses a record out of it as `WALCorrupted`: the same decisions are
always the same bytes. → [`decision_codec.py`](../gregoreo/facts/infrastructure/decision_codec.py)

**Canonical definition (`canonical`, `check_of`).** A check's definition as
bytes, in its one spelling: JSON with sorted keys, no spaces, all ASCII. They
are what the version hashes (*check identity*) and what the log holds
(*stored definition*).
`canonical` writes them, `check_of` builds the check back or raises
`InvalidDefinition`. → `facts/domain/checks/definition.py`,
[ADR 0085](adr/0085-a-checks-definition-is-a-fact.md)

**Canonical validator (`check_of`).** What takes bytes
claiming to be the canonical form of a check definition and accepts or
refuses them, changing nothing in them: bytes that are a second spelling
of a valid definition are refused. Planned: the *diagnostic* codes of its refusals, and
definitions as expression trees. One of the two conformance targets
for definitions; the other is the compiler (planned), which starts from the
*source form*. Their agreement: every output of the compiler is accepted
by the validator, and the compiler refuses, with the same code, what the
validator would refuse for its value.
→ [gregoreo/facts/docs/check-language.md](../gregoreo/facts/docs/check-language.md), Sections 7.5 and 7.6;
[ADR 0057](adr/0057-the-check-language-standard.md)

**Catalog (series catalog).** The files `series.<lsn>.catalog` that hold
every series definition (and drop) the log still needs, so a series
outlives the segment it was defined in. Written in generations; a new one
leaves out series whose drop's segment is gone. `ingest` changes it through
a `CatalogWriter`. Not a cache: recovery
checks it against the segments. → [ADR 0025](adr/0025-segments-and-series-catalog.md),
[ADR 0030](adr/0030-dropping-series.md)

**Chain hash (`PREV_HASH`).** The SHA-256 of a segment's records, which the
next segment's header carries as `PREV_HASH`; recovery recomputes it, so a
segment changed, lost or reordered breaks the chain. A `.col` carries its
`.seg`'s chain hash in `COL_HEADER`, and `expand` must rebuild records that
hash to it. Integrity, not authentication (unkeyed). Not the physical hash.
→ [ADR 0027](adr/0027-snapshot-at-the-start-of-each-segment.md), [ADR 0040](adr/0040-compacted-segments.md)

**Change of a check (`change`; `Change`).** What a definition did to the version
that ran before it: `from` and `to`, the keys of the definition that differ,
and a note where one of the two is not recorded. On a `check_defined` row. It is null
where no version ran, for a check's first definition and for one *defined
again*. → `query/application/facts.py`, `query/application/evidence.py`
(`check_fact`)

**Check (`Check`).** A projection that decides (a *deciding
projection*): it follows the series its matcher selects, keeps a *series
state* per series and emits alert transitions. It judges each sample in
the write path, as soon as the sample is durable. The one kind of check,
with no type name. The aggregate over its series: it runs the *series
phase machine* over each of them, and reads its threshold, debounces and
`max_gap` through it (read-only: a built check's guards cannot be
assigned).
→ [ADR 0001](adr/0001-wal-is-the-source-of-truth.md),
[ADR 0066](adr/0066-names-in-the-code-are-the-glossarys-terms.md),
[`checks/check.py`](../gregoreo/facts/domain/checks/check.py),
[`checks/series_phase_machine.py`](../gregoreo/facts/domain/checks/series_phase_machine.py)

**Check closing (`CheckClosing`).** The *notification* that closes every
alert of an identity that ended, at the LSN of the fact that ended it: of a
check that was removed (*check removed*), and of the old version of one that
was redefined (*check defined*). A receiver closes whatever it holds open for it. A check
added back later is a new check. The audit holds it as a `CheckRemovedEntry`, with that
fact's time. The pages tell the two apart by what stands at its LSN: beside
the definition of another version it is what that definition did, and no row
of its own. Not the fact *check removed*.
→ [`checks/base.py`](../gregoreo/facts/domain/checks/base.py),
[ADR 0026](adr/0026-config-from-the-repo-identity-and-config-applied.md)

**Check contract.** What every check is: a pure in-memory function
`(state, event) -> (new state, decisions)`, with no I/O, no clock, no
randomness and no threads. Its time comes only from facts; its whole
input is in the log, its whole output its state and decisions. Held by
an import allowlist that `tests/test_check_purity.py` enforces; binds
future Wasm plugins and the Rust port too. →
[ADR 0044](adr/0044-the-check-language-and-the-config-compiler.md),
"Decision 8: the check contract",
[`tests/test_check_purity.py`](../tests/test_check_purity.py)

**Check defined (`CheckDefined`).** The fact that a check was defined: its
name, its version, its whole *canonical definition*, and the writer's clock
(`at`, evidence only). A name's first definition is a *root fact*, *signature* `reported`: no
earlier fact makes somebody define a check. One that takes the place of another has the signature
`replacing` and cites it, in the *role* `replaced`. Written in a *bundle*,
audited whole (`CheckDefinedEntry`). The pages, the
answers and `explain` show it as a *fact row*, `check_defined`, with the
*change of a check* it made. It begins the *life* of a check, and closes the alerts of the version
before, if there was one (*closed by* `defined check`); it decides nothing else, and opens no alert. Not the same as in force: see *definition in force*. `ingest`
writes one for a client that reports it, and none at a start.
→ `facts/domain/checks/definition.py`, `facts/infrastructure/bundle_codec.py`,
`ingest/domain/defined_checks.py`,
[ADR 0085](adr/0085-a-checks-definition-is-a-fact.md),
[ADR 0087](adr/0087-a-bundle-of-reported-facts-is-one-record.md)

**Check file (`compile_check`).** What a person writes to define a check: a JSON object with the
check's keys, times as `"10s"`, and what it does not need left out. `gregoreo checks define` makes the
*canonical definition* of it, or refuses it. It is not in the log, and nothing reads it again.
→ `define/source.py`, [define's README](../gregoreo/define/README.md#a-checks-file)

**Check identity (`name@version`).** What a running check is known by: its
name, at most 255 bytes of UTF-8 (`MAX_NAME_BYTES`), and a 16-hex-char hash of
its definition (`Check.identity`). Change any parameter and it is a new
identity, which starts fresh; what the old one was stays in the audit
(*check defined*). Not the name alone: two versions of `cpu_high`
are two identities. The threshold is held as a float (`Check.threshold`), the
one value the version hashes and `evaluate` compares.
→ [ADR 0026](adr/0026-config-from-the-repo-identity-and-config-applied.md)

**Check language (planned).** gregoreo's own rule language, not PromQL
(PromQL lives only in the `query` process). A check is a pipeline of
operators over log events (samples and other facts, such as other checks'
decisions or deliveries) ending in the series phase machine with its
debounce. Written as a JSON expression tree first; a text syntax later
compiles to the same tree. Specified by the *check language standard*.
→ [ADR 0044](adr/0044-the-check-language-and-the-config-compiler.md),
[gregoreo/facts/docs/check-language.md](../gregoreo/facts/docs/check-language.md)

**Check language standard.** The normative specification of the check
language, [gregoreo/facts/docs/check-language.md](../gregoreo/facts/docs/check-language.md): the canonical form,
every operator, the series phase machine, limits, diagnostics and floating-point
rules. It binds the Python reference and the Rust port, and its diagrams,
trees, refusals and step tables are the *conformance cases* both must
pass. A draft: its open issues are its Appendix A.
→ [ADR 0057](adr/0057-the-check-language-standard.md)

**Check removed (`CheckRemoved`).** The fact that a check was removed: its name and
version, and the writer's clock (`at`, evidence only). Its cause has one *signature*,
`reported`, with one *role*, `defined`: the `CheckDefined` it ends. Written in a *bundle*, audited as a `CheckRemovedEntry` and shown as a *fact row*,
`check_removed`. `ingest` writes one for a client that reports it; at its LSN the check gets its
*check closing*.
→ `facts/domain/checks/definition.py`, `facts/infrastructure/bundle_codec.py`,
[ADR 0086](adr/0086-a-checks-removal-is-a-fact-that-cites-its-definition.md)

**Check state (`Check.State`; `live`, `quarantined`, `removed`).** The
state of a check as the pages show it: `live` (a version of it runs),
`quarantined` (a *quarantine* holds its identity: nothing decides for it) and
`removed` (a *removed check*). A version is in no state: another one took over,
which is a *change of a check*. An open alert of a `quarantined` check stays `firing`,
with a `quarantined` marker beside its check's name, never beside the
alert's state: the quarantine is the check's state, not the alert's. `quarantined` is filled yellow, the palette's
quarantine-only colour; `removed` is muted. The check page's
badge says `quarantined`, `removed`, `firing` with its count, or `ok`.
→ `facts/domain/checks/check.py` (`Check.State`), [ADR 0061](adr/0061-one-word-per-state-one-colour-per-word.md)

**Check type.** The rule a check follows, the `"type"` of a check's JSON
file. There is one: `threshold` (`Check`). A type defines its
initial state, how one sample moves it, and a codec for its snapshot
section. New expressiveness is planned as operators feeding this type, not
as new types. → [ADR 0043](adr/0043-one-check-type.md),
[`ingest/application/config.py`](../gregoreo/ingest/application/config.py)

**Checks command (`gregoreo checks`, `gregoreo/define/`).** The tool with which a person defines, removes
and lists checks. A client of the *ingest port*: it reads what is *in force* from the audit, reports
one *bundle*, and ends. Not a process.
→ [gregoreo/define/README.md](../gregoreo/define/README.md),
[ADR 0090](adr/0090-checks-are-defined-with-a-command.md)

**Cause (today none; planned: the `cause` object in answers).** What
caused a *fact*: one *signature* tag from the closed list its kind
declares, and one ordered tuple of 0..n LSNs of earlier facts, its
*roles*: the *trigger* first, where the fact is derived (decided while
another fact was applied), then the *context*; a *reported fact*
has context only. In answers it is
the `cause` object, `signature` and `roles` (each a `role` and an
`lsn`), from when those answers next change. Exactly one per fact, the
one that obtained, never alternatives; an empty signature makes a *root
fact*. Every cause LSN is smaller than the fact's and names a fact of
the kind its role requires, or the fact is refused; below the retention
floor it is "beyond retention", not corruption. Not a cause: evidence
(the debounce window), the definition in force (`check@version`),
actors. A non-occurrence has no LSN: it is a *derived claim* over the
interval between the trigger and a context fact. Today's names are parts
of one cause, their code names kept: the `Cause` enum, `closed_by` and
the answers' string `cause` key are *signature* tags; `Recorded.cause`
and `BACK` are the *trigger*; `QuarantineCause`, *`DecidingSample`* and
*`DropCause`* are the audit's readable copies of a cited fact. The audit
copies, one hop, each cited fact whose kind it does not hold (a sample,
a `WallClockTicked`). → [ADR 0067](adr/0067-facts-form-a-causal-dag.md)

**Clock (of a stream, planned; `"clock"` in evidence).** Which time a
*stream* of the check language runs on: `data` (sample timestamps and the
watermark) or `wall` (`WallClockTicked` facts). Both are made of facts; no check
reads a clock. An operator never mixes the two. → [gregoreo/facts/docs/check-language.md](../gregoreo/facts/docs/check-language.md), Section 5

**Closed by (`closed_by`; today the answers' string `cause`, planned
`cause.signature`).** The *signature* tag of an
episode's closing ([ADR 0067](adr/0067-facts-form-a-causal-dag.md); the
code name stays). What closed an episode:
the sample that moved its last firing series back to ok (`sample`), the
drop of that series (`drop`), a definition that gave the check another version
(`defined`), or the
removal of the check (`removed`). The answers carry it in the one cause
vocabulary (`facts.cause_of_closing`): `sample`, `dropped series`,
`defined check` and `removed check`. So `explain` reads "closed by dropped series",
the same "<fact> by <what caused it>" form as "acknowledged by
hana". Decided: the cause reads as a noun phrase, what did the closing,
and is one text in the answers and on the page. → `query/domain/episodes.py`, `query/application/facts.py`

**Closed episode (`closed`, `closed_by`).** An *episode* that ended: its
badge says `closed` and its cause, `closed · <cause>`, the cause in the
words a transition's cause already uses (`facts.cause_of_closing`):
`closed_by` `sample` reads `sample`, `drop` reads `dropped series`,
`defined` reads `defined check` and `removed` reads `removed check`. A muted outline, no fill: it is past, no state
that lasts, and green would say "all is well", which a closing by a
definition, a removal or a dropped series is not. The chart's word at a decision back
to ok is `closed` too. Not "resolved", which was the pages' word alone.
→ `alert_cards.episode_badges`, [ADR 0061](adr/0061-one-word-per-state-one-colour-per-word.md)

**Closed segment.** Any segment but the active one: complete, synced and
never written again. Only closed segments are deleted by retention or
compacted. → [ADR 0025](adr/0025-segments-and-series-catalog.md)

**Cluster view (planned).** The *aggregating shard*'s own explorer, a
read model of its WAL: each *leaf shard* as a source (its last LSN and
time, reporting or silent, as facts), the global alerts, and links to
each leaf's explorer. Not an application polling every shard's
`/status`, which could not be replayed. → [ADR 0020](adr/0020-sharding-kubernetes-native-operator.md)

**`.col` (compacted segment).** A closed segment in its columnar form,
`wal/<start:020d>.col`: each series' samples together in blocks, an index,
and every other record kept. It expands back to the segment's records
byte for byte, at the same LSNs. A record file like a `.seg`, but its
offsets are its own, from 0. Not a copy beside the `.seg`: once committed
it replaces it. → [ADR 0040](adr/0040-compacted-segments.md)

**`COL_RECORD_TARGET`.** How large a `.col` record gets (64 KiB): blocks are
packed into records, and streams cut into records, up to it. Every record
is one fsync on `ingest`'s one thread, so this sets how many fsyncs a
compaction costs. Not the block size (`MAX_BLOCK_SAMPLES`).
→ [ADR 0040](adr/0040-compacted-segments.md), "Packed records"

**Cold-storage adapter (optional, planned).** A plugin that moves closed
segments (and later audit chunks) to remote storage, S3 first, with its own
dependencies kept out of the core. Optional: without one every segment
stays local, and only retention deletes. With one, the local disk holds
only the hot tail, and a segment leaves it only once its upload is a fact
in the WAL. `query` and `downsample` read it back through the same port as
local files. Not an archive plugin: it holds data within the TTL.
→ [ADR 0019](adr/0019-retention-wal-truth-within-retention-history-to-plugins.md#amendment-2026-12-13-downsampling-is-derived-data-on-the-read-side)

**Column codec (`column_codec`).** The encoding of one block: timestamps
and values as delta-of-delta, one decimal exponent per block (a raw float
fallback when a value has none), zigzag varints, then zstd. Lossless,
NaN payloads included, and canonical (checked by re-encoding). Pure
encoding: no records, no medium. → [ADR 0040](adr/0040-compacted-segments.md), "The codec"

**Commit (`compaction_commit`).** The step that makes a `.col` the segment:
seal, then the `SegmentCompacted` fact (synced, audited), then retire the
`.seg`. If the seal or the builder's hash disagrees, the job is aborted
instead and the `.seg` stays. → [ADR 0040](adr/0040-compacted-segments.md)

**Compact process (`compact`, planned).** Compaction as a process of its
own, reading closed `.seg` files and writing `.col`s; `ingest` stays the
only WAL writer and records each `SegmentCompacted`. Today compaction runs
in a child of `ingest`, driven by its `Compactor`.
→ [ADR 0032](adr/0032-serve-and-query-are-separate-processes.md#amendment-2026-12-13-serve-is-now-ingest-and-the-split-goes-down-to-the-data-structures), [ADR 0040](adr/0040-compacted-segments.md)

**`compactable`.** The oldest segment that may be compacted now: closed,
older than the newest closed one (the hot tail), not compacted yet, within
`MAX_COL_SPAN`; `None` while a job is open (one at a time). → [ADR 0040](adr/0040-compacted-segments.md)

**Compaction (segment compaction).** Rewriting every closed segment but the
newest as a `.col`, oldest first, one at a time: build in a child, write in
slices, seal, commit with `SegmentCompacted`, retire the `.seg`. Lossless.
The `.col` being written is a `Compaction`, one object per job.
Not the catalog's compaction (new catalog generations, ADR 0030), and not
downsampling. → [ADR 0040](adr/0040-compacted-segments.md)

**`CompactionFailed`.** The builder's own check failed: the `.col` does not
expand to the segment, or does not seal. A bug in the builder or the
slices, never damage on disk (that is `WALCorrupted`). The job is cancelled
and the `.seg` stays. → [ADR 0040](adr/0040-compacted-segments.md)

**`Compactor`.** What drives compaction in `ingest`: a finite state machine
(`Compactor.State`: `IDLE`, `BUILDING`, `WRITING`) that the *serve loop*
moves by `step()` between two frames. It asks the store for a
`compactable` segment, starts a *build child* for it, and has the store
write the slices and commit. Enforces `TIMEOUT_S` and `RETRY_AFTER_S`. A
job is *given up* (`Compactor.Event.GIVEN_UP`) when its build cannot start,
fails or runs past its timeout, or when it is cancelled: a WARNING says
which, and when the next try comes. Not the builder.
→ [compaction.md](../gregoreo/compact/docs/compaction.md), [ADR 0040](adr/0040-compacted-segments.md), [ADR 0072](adr/0072-ingest-has-one-thread.md), [`compactor.py`](../gregoreo/ingest/infrastructure/compactor.py)

**Composition root (`gregoreo/__main__.py`, `gregoreo/deliver/compose.py`, `gregoreo/gateway/compose.py`).**
The one module of a process that builds its adapters and hands them to
its core through the ports; the only modules that import a process's
adapters. `__main__.py` wires `ingest`, `query`, `verify` and `explain`,
and calls the `compose.run` of `deliver` and of `gateway`. Not a port and not an adapter.
→ [ADR 0065](adr/0065-one-directory-per-process.md)

**Config compiler, analyzer (planned).** The library that checks a config
and its checks and returns every diagnostic at once, compiler-style, in
place of the first error alone, as `compile_check` gives it for a *check file*. Static (syntax, types,
cycles, the state budget; fast enough for CI) and data-aware (matchers
that match nothing, cost estimates, the backtest; its own process reading
the logs). `ingest` refuses an invalid config through the same library.
→ [ADR 0044](adr/0044-the-check-language-and-the-config-compiler.md)

**Conformance case (planned).** One block of the check language standard
that is a test: a marble diagram, a step table, a canonical tree with its
identity, a refusal with its diagnostic code, a warning, or a source for
the compiler with the canonical bytes or the diagnostic it must give.
Each has a stable id in a comment line above it; an extractor reads them
from the document, and an implementation reports pass or fail per id.
Definitions have two targets: the *canonical validator* and the
compiler. A case is required once
every operator it names is implemented. → [gregoreo/facts/docs/check-language.md](../gregoreo/facts/docs/check-language.md), Section 18;
[ADR 0057](adr/0057-the-check-language-standard.md)

**Context (of a cause).** The *roles* of a *cause* after its *trigger*,
or all of them for a *reported fact*: earlier facts, known when the effect
was decided or reported, that put the aggregate in the state from which
the effect could happen (the notification an escalation awaited, an
override in force, the notification a `Delivered` reports, the definition a
`CheckRemoved` ends, or a `CheckDefined` replaces). In code `Recorded.context`, the LSNs in the roles' order. Each further
back than the trigger, or before the fact's own record where there is no
trigger; a fixed u64 distance back on the wire. Not the *relation*
`"context"` of an episode's fact (planned `"during"`). → [ADR 0067](adr/0067-facts-form-a-causal-dag.md)

**Contribution (planned).** In continuous aggregation, one series' latest
value inside an aggregate, with its timestamp. A new sample replaces it;
it stops counting when it goes stale, and is forgotten when its series is
dropped. → [gregoreo/facts/docs/check-language.md](../gregoreo/facts/docs/check-language.md), Section 9.3

**Corpus (`Corpus`, `read_corpus`, `corpus_digest`; `bench/corpus/`).**
Real samples kept in a neutral file, so the same input can be replayed into
gregoreo and into VictoriaMetrics and their stored bytes per sample
compared. One zstd frame of JSON lines: a header with `meta`, then one line
per series with its labels, int64 millisecond timestamps and float64 bit
patterns as hex, bit-exact (stale markers included). Benchmark input, not
gregoreo state: no WAL, no `.col`. `corpus_digest` is a sha256 over a
canonical byte layout, so two readers (Python, later Rust) can show they
read the same samples. The two committed corpora are anonymized captures of
a node_exporter, with one series repaired after anonymizing
(`round_series`, `python -m bench corpus round`: rounded back to the
decimals its exporter wrote, refused beyond 2 ulp, recorded in
`meta.rounded`). → [ADR 0041](adr/0041-codec-corpus.md),
[`bench/corpus/README.md`](../bench/corpus/README.md)

**Crash sweep.** A test that cuts a scenario at every write (or every
system call) it makes, one cut per run, and checks what recovery makes of
each cut: that it starts, keeps everything acknowledged, and reaches only
the states allowed at that point. `for_each_failure` over a
`MemoryMedium`; `for_each_syscall_failure` over the real files and a model
of the page cache. → [ADR 0024](adr/0024-tested-like-sqlite.md),
[`tests/faults.py`](../tests/faults.py), [`tests/disk_faults.py`](../tests/disk_faults.py)

**Data time.** Time as the samples' timestamps say, not the wall clock.
Checks measure every duration in data time, so a replay decides exactly as
live did. Retention is the exception: it compares data time with the wall
clock. → [ADR 0005](adr/0005-data-time-in-checks.md)

**Data-oriented design (ECS).** The direction for the Rust rewrite: data
laid out for the CPU, e.g. the series registry and check state as
struct-of-arrays in an entity-component-system style, not a map of objects
per series. Not how the Python version is written: that one is for human
readers. → [ADR 0036](adr/0036-target-language-rust.md), amendment

**Dead-code whitelist (`vulture_whitelist.py`).** The names the dead-code
gate (vulture over `gregoreo/`, in the gates) reports with no caller in
`gregoreo/` but keeps on purpose, one `name  # reason` line each: names the
standard library reads by name, `TypedDict` keys, *test seams*, codec
halves fuzzed on their own, write paths waiting for their entry point, and
records. A name that lives only so a test can read it is not one of them:
it is removed. An entry leaves with its use: a test fails when vulture no
longer needs it. → [ADR 0069](adr/0069-dead-code-is-a-gate.md),
[`tests/test_vulture_gate.py`](../tests/test_vulture_gate.py)

**Debounce (`debounce`, `resolve_debounce`; `Samples`, `Duration`).** How
long a `threshold` check's condition must hold before the series fires
(`debounce`) or resolves (`resolve_debounce`). Meanwhile the series is
pending (or resolving, still firing to the outside), with a window: its
first sample's time and its count of samples. Each debounce is `None` (no
wait), `Samples(n)` (the n-th sample in a row on the same side, the one
that opened the window counted as the first, so `Samples(1)` is the same
as no debounce) or `Duration(ms)` (a sample at least `ms` of data time
after the window's first). In a check file, an integer is a count and a
string like `"30s"` a duration: the check files' grammar, read by
`parse_debounce` (a count or a duration) and `parse_duration` (a duration
string, as `max_gap` and a debounce's duration are written), which the
marble diagrams read too. Counted **per series**: each series has
its own window, so `debounce: 3` means three samples of that series. A
NaN neither counts nor breaks a window; a gap past `max_gap` restarts it
at 1. A window counts at most `MAX_SAMPLES` (2^32 - 1, a u32 in the
snapshot state), so `Samples(n)` and the config refuse a larger n, and a
`Duration` window's count stops there. → [ADR 0043](adr/0043-one-check-type.md),
[ADR 0005](adr/0005-data-time-in-checks.md),
[`checks/debounce.py`](../gregoreo/facts/domain/checks/debounce.py),
[`checks/check.py`](../gregoreo/facts/domain/checks/check.py),
[`ingest/application/config.py`](../gregoreo/ingest/application/config.py)

**Deciding (`Deciding`).** The write path's tentative side: per batch,
each applied check's *scratchpad*, asked for a sample's decisions before
the sample is written, so they go into its unit (`decide`), and taken
back with a unit the log refuses (`undo`). A known series goes to the
checks of its route, one defined in the batch to those that observe it.
Decisions come out in the *canonical order*. A check whose `decide` raises
is silent for the rest of the batch and quarantined at that sample once it
is durable (`raised`); a refused sample quarantines nothing and silences
nothing.
→ [ADR 0049](adr/0049-decisions-are-facts-in-the-wal.md),
[`ingest/application/deciding.py`](../gregoreo/ingest/application/deciding.py)

**Deciding projection (`DecidingProjection`).** The protocol a store
tells checks from other projections by (`isinstance(p,
DecidingProjection)`): a projection with a name, a version and an
identity, which records decisions in outboxes (`drain`, `decided`),
decides a batch before it is durable (`batch`) and says where its alerts
stand (`alerts`). Every *check* is one; test doubles that decide without
being a `Check` are one too. Not a term of its own beside *check*:
the protocol's name, kept apart from `Check`, the one kind of check.
→ [`checks/base.py`](../gregoreo/facts/domain/checks/base.py)

**Deciding sample (`DecidingSample`).** The audit's readable copy of the
sample that decided a transition: its series' labels and its value, its
time the transition's own. A readable copy of a cited fact (the
*trigger*) in the one *cause* vocabulary. → `facts/domain/audit.py`,
[ADR 0067](adr/0067-facts-form-a-causal-dag.md)

**Decision (`Decision`, `Check.decided()`).** What a check decided,
as a domain event: a *series phase change* or an *alert change*
(`type Decision = SeriesPhaseChanged | AlertChanged`). `decided()` drains
them in the order they were made (per sample, the phase change and then
the alert change it caused; per drop, one closing per series in ID order).
It is an outbox of its own, apart from `drain()`, which hands the
store the *alert transitions* it owes. → [`checks/decisions.py`](../gregoreo/facts/domain/checks/decisions.py), [`checks/base.py`](../gregoreo/facts/domain/checks/base.py)

**Decision ledger (`DecisionLedger`, `Mismatch`).** Holds a sample's
recorded *decisions* to the ones `apply` just decided again, live and on
replay: `applied` opens a sample with its LSN and what each identity that
applied it decided, `recorded` takes each decision entry after it, and `ended` ends
the comparison at the first entry that is not one of them (`close` at the
end of a batch or of the log), saying what was left unmatched. Compared
in order, by `==`. A `Mismatch` is one difference: recorded but not
decided again, decided again but not recorded, or both and unequal.
Only identities whose history is continuous with the record's are held to
it (applied, and past the last fact that ended them). A
mismatch quarantines its check (`mismatched`, a *decision mismatch*).
→ [`ingest/application/deciding.py`](../gregoreo/ingest/application/deciding.py)

**Decision mismatch (`DecisionMismatch`).** The error a check is
quarantined with when it does not reproduce its recorded decisions: at the
sample's LSN, that sample its cause, live at once and on replay after
recovery, one fact per check. Its message is `recorded <decision or
"nothing"> / recomputed <decision or "nothing">`, the first difference at
that sample in canonical order. The check's recorded decisions at that
sample stay audited; later ones are *inert*. `gregoreo verify` reports it.
Only decisions from the newest snapshot on are compared. There is no
re-arm: the way back is removing the check, a restart, adding it, a
restart.
→ [ADR 0049](adr/0049-decisions-are-facts-in-the-wal.md),
[`ingest/application/deciding.py`](../gregoreo/ingest/application/deciding.py)

**Decision entry (`EntryType.SERIES_PHASE_CHANGED` = 3,
`EntryType.ALERT_CHANGED` = 4).** A *decision* a sample caused, written
as an entry of that sample's EVENTS record, after the sample, so the two
are durable together or not at all. It holds `BACK`, the series, the
moved phases or alert states (explicit codes), the window for a phase
change, the check's name and version, and the group for an alert change.
A drop's closings are not entries.
→ [`decision_codec.py`](../gregoreo/facts/infrastructure/decision_codec.py)

**`decode_entry`.** Reads one non-sample entry alone, its TYPE byte
included, at the entry's own LSN: what a `.col` keeps outside its sample
blocks. Only the entry-level checks apply (the transition table, the
window, the alert pair, the strings, no trailing bytes); the place in a
record is checked by `decode_record`. A sample, no entry, two entries,
or a decision whose cause would be before the log's start (LSN 0) are
refused. A `.col`'s non-sample items are read through it, by `skim` and
`expand` alike. → [`event_log.py`](../gregoreo/facts/infrastructure/event_log.py)

**Decision word (`svg.DECISION_WORDS`).** The word beside a decision's
dot on an alert's chart, since a dot is an event: fired, closed,
pending entered or resolving entered, in lowercase as every state word
on the page. It is looked up by the state the decision enters, so it
names the edge in the past tense for every edge recorded today: ok to
firing reads fired, firing back to ok reads closed (the episode it
ends). A resolving to firing dot would read fired. A state word (firing, ok) names what lasts, a strip's
segment. → [ADR 0045](adr/0045-query-process-and-explain.md#the-pages-are-a-status-board-one-question-each)

**Defined again (`again`).** Said of a `CheckDefined` that gives a
removed check a definition it had before. The check is the same one, by name, with a gap in its life,
and the definition changes nothing: no version ran. → `query/domain/check_lives.py`,
[ADR 0086](adr/0086-a-checks-removal-is-a-fact-that-cites-its-definition.md)

**Defined checks (`DefinedChecks`; `UNDEFINED`, `DEFINED`).** The aggregate that holds which
definition of each check's name is in force, and the name's lifecycle. A `CheckDefined`
makes a name `DEFINED` or replaces its definition, a `CheckRemoved` makes it `UNDEFINED`
again. *Entities* asks it, as the `Lifecycle` of a check, what is *in force*, which event a
*bundle fact* becomes (`event`) and whether there is *room* (`room`), and gives it every definition
and removal, live and on replay. It refuses a fact of a log that `ingest` never writes
(`IllegalFact`). A *quarantined* check is `DEFINED`.
→ `ingest/domain/defined_checks.py`,
[ADR 0086](adr/0086-a-checks-removal-is-a-fact-that-cites-its-definition.md),
[ADR 0088](adr/0088-the-port-takes-bundles-and-no-fact-is-accepted-twice.md)

**Definition in force.** The *canonical definition* of a check that runs at
an LSN: that of the last `CheckDefined` of its name, unless a `CheckRemoved` ended it since.
Not every definition in the log: one stays there after its check was
changed or removed. What *defined checks* hold, each with the one it replaced. A snapshot holds
those in force at its LSN, by name. A removal cites the one it ends (its role `defined`), a definition the one it replaces (its
role `replaced`); of any other fact it is payload and never a *cause*.
→ `ingest/domain/defined_checks.py` (`DefinedChecks`), `facts/infrastructure/log_checks.py`
(`Succession`), [ADR 0085](adr/0085-a-checks-definition-is-a-fact.md),
[ADR 0086](adr/0086-a-checks-removal-is-a-fact-that-cites-its-definition.md)

**Definition of other semantics (`OtherSemantics`).** A *stored definition* whose *evaluation
semantics number* is not the one implemented. It is shown as it is stored, with
a note, and never run or interpreted: no rule, threshold, chart line or diagram
comes from it (`interpreted` gives None, `why_not_interpreted` the note).
→ `query/application/definitions.py`, [ADR 0085](adr/0085-a-checks-definition-is-a-fact.md)

**Deliver (`gregoreo/deliver`).** The process that follows `audit.log`
read-only and hands each *audited notification* to its *notification
sink*, today the *journal*, and reports it through the *ingest port*.
→ [gregoreo/deliver](../gregoreo/deliver/README.md), [ADR 0065](adr/0065-one-directory-per-process.md), [ADR 0083](adr/0083-deliver-goes-on-from-what-is-owed.md)

**Deliverer (`Deliverer`).** `deliver`'s use case: each `poll` reads its
*audit source* once and folds all of it into `Owed`. Then it hands the next *portion* to
its *notification sink*, in order, and reports it (`Reports`), or reports again the one in
flight. Fail-stop: a sink error is reported and propagates.
→ [`deliver/application/deliverer.py`](../gregoreo/deliver/application/deliverer.py)

**Deliverer state (`Deliverer.State`; `STARTING`, `FOLLOWING`, `REPORTING`, `STOPPED`, `FAILED`).**
The `Deliverer`'s lifecycle: STARTING until a poll has read the whole audit, FOLLOWING while nothing is in
flight, REPORTING while a *portion* went out and is not acknowledged, STOPPED when asked,
FAILED on a sink error, a *blamed* frame or *audit damaged*;
the last two are final. Its events are `Deliverer.Event` (`POLLED`, `TOLD`, `ACKNOWLEDGED`,
`STOP_ASKED`, `FAILED`) and its table `Deliverer.TRANSITIONS`.
→ [gregoreo/deliver/docs/lifecycle.md](../gregoreo/deliver/docs/lifecycle.md)

**`Delivered`.** The domain fact that notifications went out: a `Delivery` for
each. A restart owes what was decided and no `Delivered` names.
→ [ADR 0017](adr/0017-delivered-is-a-domain-event.md), [ADR 0082](adr/0082-delivered-names-its-notifications.md)

**Delivery (`Delivery`).** One notification told, as a `Delivered` holds it: the
*notification name*, the state it told of, when, and 0..n *receipts* (none: told
to nobody). A delivery too big for a record is cut by its receipts into parts, and
only the final one (`last`) delivers the notification.
→ [`delivery.py`](../gregoreo/facts/domain/delivery.py)

**Delivery overdue (`data-overdue`).** The status page's banner while what is owed is
*overdue* and no *delivery problem* is open: how many notifications are owed, since when the
oldest has been the oldest for this `query`, and which one it is, with a link to its alert's
page, or to its check's when it has none. No fact opened it, so it is not a *problem*, and
`/api/shard` lists none; the header counts it all the same, since the header counts what the
page shows as wrong.
→ `query/application/banners.py`, [ADR 0045](adr/0045-query-process-and-explain.md)

**Delivery problem (`DeliveryFailed`, `DeliveryRestored`).** Facts written
when a delivery of something *owed* fails and no such problem is open, and
when any delivery is accepted while one is (or a start owes nothing); only the
transitions, not every failure. Shown at `/status`.
→ [ADR 0038](adr/0038-problems-are-facts.md)

**Derived claim.** A claim in an evidence answer computed from facts
rather than read from one: an object with `"derived": true` and `"fact"`,
the LSN of the fact it rests on, so a reader can check it. Two exist:
`quarantined_since` (a quarantine of the episode's identity: nothing evaluates
it from the failed LSN on) and `blocked_by` (why its decisions that are *owed*
wait: an open delivery problem; null without one). → `query/application/evidence.py`, [ADR 0045](adr/0045-query-process-and-explain.md)

**Diagnostic (planned).** One finding of the config analyzer: a stable
code (for example `GRG0102`), a severity (error, warning, info), a
location (the file and a JSON pointer), a message, a hint and a link to
the ADR behind the rule. Also written as SARIF for pull-request
annotations. → [ADR 0044](adr/0044-the-check-language-and-the-config-compiler.md)

**Disk limit (`max_disk_bytes`).** An optional cap on a shard's bytes on
disk. Over it, the oldest closed segment is deleted even within its TTL,
recorded first as a `RetentionForced`. A target, not a quota: the active
segment is never deleted. Off by default.
→ [ADR 0029](adr/0029-retention-ttl-per-tenant.md)

**Doubt (`SecondLook`, `doubt`).** A failure a follower's poll stopped
short on and does not believe: the *second look*'s DOUBTING state, with
its verdict (damage, an OSError) and the place it was met. A poll returns
what is whole before the verdict, and a clean poll clears it. Damage met
again at the same place becomes the follower's sticky `problem`
(`audit_problem`, `series_problem`); an OSError never does. A failure is
a doubt or a problem, never both. `doubt` is a member of the follower
port (`LogFeed`); the reader says each one (`audit_doubt`,
`series_doubt`: the header's "retrying" and a banner). While the series
follower doubts, a chart whose selection finds no series says `the series
log could not be read on the last poll (<the error>); it is read again on
the next one` (`LogInDoubt`), not "no series", and a series held answers
its points with the note `…; the chart may end short`.
→ `facts/infrastructure/second_look.py`, `query/application/series_cache.py`,
[ADR 0045](adr/0045-query-process-and-explain.md)

**Downsampling (`downsample`, planned).** Aggregating raw samples into
tiers (for example 5 min and 1 h) of min, max, sum, count and last per
window, for long-range dashboards. A process of its own reads closed
segments' `.col` files and writes the tiers as derived files, which `query`
reads. `ingest` never sees them, and checks never read them. It never
deletes raw data: that is retention's job. See *tier*. → [ADR 0019](adr/0019-retention-wal-truth-within-retention-history-to-plugins.md)

**Drop cause (`DropCause`).** The audit's readable copy of the drop that
closed an alert: its reason, the operator's note (empty for a TTL) and
the dropped series' labels, kept because a TTL drop's own entry holds
only a count and an ID range. A readable copy of a cited fact in the
one *cause* vocabulary. → `facts/domain/audit.py`, [ADR 0067](adr/0067-facts-form-a-causal-dag.md)

**Dropped series (`SeriesDropped`, `drop_series`).** A series forgotten for
good: by an operator (`store.drop_series(matcher, note)`) or by retention
once it has had no sample within the TTL. It leaves the registry, every
check and every read at the drop's LSN; alerts it held open close with
cause `dropped series`. Its samples stay in their segments until those are
deleted. Its ID is never reused. → [ADR 0030](adr/0030-dropping-series.md)

**Entities (`Entities`).** The aggregate that every *bundle fact* passes, live and on replay. It
*judges* a bundle that a client reports, hands each fact written to the lifecycle of its *entity*
(`Lifecycle`, today *defined checks* alone) and moves the *newest end*. It refuses an end that is not
after the newest one (`IllegalFact`).
→ `ingest/domain/entities.py`, [ADR 0087](adr/0087-a-bundle-of-reported-facts-is-one-record.md),
[ADR 0088](adr/0088-the-port-takes-bundles-and-no-fact-is-accepted-twice.md)

**Entity (`Bundle.FactTraits.entity`).** What a decision in a *bundle*, as a *report* and as a fact,
is about, and what has a lifecycle: a check, by its name; planned, a schedule by its name and an
alert. At most one fact is *in force* for an entity. Not the `subject` of an open problem.
→ `facts/domain/bundle.py`, [ADR 0087](adr/0087-a-bundle-of-reported-facts-is-one-record.md)

**Episode (`Episode`).** One alert of a check, (check name, group), from
the firing that opens it to the transition or removal that closes it
(`closed_by`: `sample`, `drop`, `defined` or `removed`), addressed by (check,
`group_key`, opening LSN). It has one definition, the one in force where it opened, kept by the LSN of
its *check defined* (`Episode.definition`): a definition of another version closes it.
`group_key` is the first 16 hex digits of the sha256 of the group's labels. It
carries its `opening`, the firing that opened it, from the moment it is made.
→ `query/domain/episodes.py`, `query/domain/shard_view.py`, [ADR 0045](adr/0045-query-process-and-explain.md)

**Episode timeline (`alert_cards.episode_timeline`).** An alert page's list of
its episode's facts in audit order (`#episode-timeline`), each row with
its id (a decision's `d-<lsn>`, any other fact's `f-<lsn>-<index>`, the
Fact id), beside the
definition the episode opened under. What the shard
timeline is to the status page, this is to one episode. Headed "timeline"
on the alert page, where "episode" says nothing the page does not. →
`query/application/alert_cards.py`, [ADR 0045](adr/0045-query-process-and-explain.md)

**Equivalence machine.** A Hypothesis state machine (`RuleBasedStateMachine`)
that runs random sequences of operations on two things that must agree,
and checks they do after every step: a store and the same store
recovered (`LiveAndRecovered`), a store with snapshots and one replaying
the whole log (`SnapshotEquivalence`, `RetentionEquivalence`), merged and
sequential batches (`MergedEqualsSequential`), a local start, a full-read
start and the live store (`LocalEqualsFullRead`).
→ [ADR 0024](adr/0024-tested-like-sqlite.md), [ADR 0042](adr/0042-local-recovery.md)

**Escalation policy (planned).** Levels, each with its targets and a
timeout: an alert nobody acknowledges within a level's timeout goes to
the next level; acknowledge and resolve end it. An explicit finite state
machine whose every transition is a fact, and whose timeouts are decided
by *`WallClockTicked`* facts, never by a timer. → [ADR 0059](adr/0059-notification-adapters-on-call-and-escalations.md)

**Evaluation semantics number (`EVALUATION_SEMANTICS`).** The number of
what the *series phase machine* (`SeriesPhaseMachine.evaluate`) decides, 1 today. It
is the second key of every check's definition (`"semantics"`,
after `"type"`), so it is hashed into every version. Bumped by a change
that decides differently for some input: the release then runs no check of the
number before, until a client defines it anew, under a new identity, and none meets a
`DecisionMismatch`. Kept by one that decides the
same. Bumped too if `check_of` is to refuse a definition it accepted
([ADR 0085](adr/0085-a-checks-definition-is-a-fact.md)). Not a config key. → [ADR 0056](adr/0056-evaluation-semantics-number.md),
[`check.py`](../gregoreo/facts/domain/checks/check.py)

**Evidence (the evidence contract).** An episode explained from its facts,
as JSON: what opened and closed it (each decision with its `cause` and
`inputs`), every fact joined to it with its *relation* and position, its
deliveries, the `definition` it opened under, with the LSN of its fact, and its
*derived claims*. The one shape `gregoreo explain`, `query`'s API and page,
and the planned MCP server all show, and the shape every future check
operator's facts must read as. Typed as `EvidenceAnswer`, a `TypedDict`
with exactly the answer's keys; its facts are *fact rows*.
→ `query/application/evidence.py`, [ADR 0045](adr/0045-query-process-and-explain.md),
[ADR 0068](adr/0068-types-are-checked-at-the-strictest-level.md)

**Evidence line (`alert_cards._evidence`).** The last line of an alert page's
card that states a fact (why, status once closed, who knows): `LSN n`, the
fact's LSN, linked to its row in the episode timeline; a delivery, which
has no row there, to the time strip; a fact older than the episode to the
status page's shard timeline. The same in every card.
→ `query/application/alert_cards.py`

**Eviction by position (`SeriesRegistry.roll`).** What keeps memory at the
hot tail: at every roll each series drops its samples older than the new
hot tail's start, keeping its newest sample. Four ints per series say
where (`Series.tail`, `active`, `lsn`, `old_lsn`), and the registry keeps
the hot tail's start and the active segment's (`_hot`, `_active`, H and
A). A deletion fact trims by LSN instead (`Series.forget`). Not eviction
by time (`evict_before`, the TTL), which still runs too.
→ [ADR 0042](adr/0042-local-recovery.md), "Memory is the hot tail"

**`expand`.** Rebuilds a segment's records from its `.col`, byte for byte,
checking everything on the way: CRCs, physical hash, chain hash, format
bounds, the index against the blocks, the canonical packing. Used by the
builder to prove its output and by the full read (`gregoreo verify`); a
local start expands no `.col`. Strict: any deviation is
`WALCorrupted`. → [ADR 0040](adr/0040-compacted-segments.md), "Lossless, proven by the builder"

**Explain (`gregoreo explain`).** `python -m gregoreo explain CHECK --data
DIR [--group GROUP [--opened LSN]] [--json]`: a check's
episodes, or one episode's evidence, from the audit, read-only, beside
`ingest`; as text, or with `--json` the answer `query`'s API serves. GROUP
is a group key or the group's labels. → `gregoreo/query/adapters/cli/explain_cli.py`, [ADR 0045](adr/0045-query-process-and-explain.md)

**Explorer (`Explorer`).** The shard as a reader holds it: an *audit
follower* folded into a `ShardView`, plus the definitions it holds
(`definition(identity)`). `gregoreo explain` and `query` each hold one;
`gregoreo.query.open_explorer` builds it over a read-only medium.
→ `query/application/explorer.py`

**Expression tree (planned).** The operators of one check as nested JSON
objects: the canonical form of a definition, and what is hashed into the
check's identity. A text syntax, if one comes, compiles to it.
→ [gregoreo/facts/docs/check-language.md](../gregoreo/facts/docs/check-language.md), Section 7

**Fact (domain fact).** A domain event written to the WAL. Nothing is a fact before it is there:
what a client sends is a *report*. A fact is something that happened and stays true, which replay
must find, such as a sample, a *decision entry*, `RetentionForced`, `SegmentCompacted`,
`CheckQuarantined`, `CheckDefined`, `CheckRemoved`. Everything in the WAL is a fact, and its
identity is its LSN, never reused and kept by a `.col`. A fact names what caused it (its *cause*),
so facts form a causal graph. Not an alert transition: those are derived, not written. Every fact
but raw data is also audited.
→ [ADR 0001](adr/0001-wal-is-the-source-of-truth.md),
[ADR 0038](adr/0038-problems-are-facts.md),
[ADR 0067](adr/0067-facts-form-a-causal-dag.md)

**Fact id (`page_parts.fact_id`).** A fact row's id on every page:
`f-<lsn>-<index>`, its record's LSN and its place in that record (the
audit's `position.index`). One record may hold several facts (a definition,
and the alerts that go on under it). A problem banner links to its fact's real place
(`board.board_model`'s `_fact_place`: a quarantine may be index 1 or more); an alert
card's link to the shard timeline targets index 0; the live timeline's
trim deletes by the full id. On an alert page a decision's row is `d-<lsn>`. →
[ADR 0045](adr/0045-query-process-and-explain.md)

**Fact row (`FactRow`).** One fact as an answer shows it: the head every row
has (`lsn`, `at`, `clock`, `position`, and `role` on an episode's facts),
then `kind` and the kind's own keys, one `TypedDict` per kind
(`TransitionRow`, `CheckDefinedRow`, `CheckRemovedRow`, …), `@final`,
in one flat union so a reader narrows a row by its keys. Built by
`fact`, from decoded facts of the same release only. A
series' lifecycle edge gives none (`NOT_FACT_ROWS`).
→ `query/application/facts.py`, [ADR 0068](adr/0068-types-are-checked-at-the-strictest-level.md)

**Fail-stop.** What `ingest` does when the log fails at runtime (a failed
write or sync): it logs one critical line and exits 70 at once, with no
answer and no close, so a supervisor restarts it and recovery replays the
log. Not retried in place: a failed fsync can't be trusted (fsyncgate). Not used for a
failed compaction build, which loses nothing. → [ADR 0039](adr/0039-the-disk-medium.md), [ADR 0072](adr/0072-ingest-has-one-thread.md)

**`finish_recovery`.** The step after every recovered event was read: the
repairs (torn tails cut, superseded catalog generations and a settled
compaction's other form deleted) happen here, so a refused start leaves
the medium exactly as found. The log takes writes only after it.
→ [ADR 0024](adr/0024-tested-like-sqlite.md), [ADR 0040](adr/0040-compacted-segments.md), "Recovery"

**Flapping run (`timeline_html.blocks`, `TIMELINE_RUN`).** On the shard timeline, four
or more rows alternating `delivery_failed` and `delivery_restored`,
collapsed into one line (`delivery failed ↔ restored ×N`, N the failures,
from when to when) that opens to every one of its facts. On a check's
page, three or more closed episodes of one series next to each other
in the newest-first list are collapsed the same way (`pages.EPISODE_RUN`), saying how long each lasted (`each 15s`). A delta that would group the live timeline
otherwise than a fresh render re-sends the whole list.
→ [ADR 0045](adr/0045-query-process-and-explain.md#the-pages-are-a-status-board-one-question-each)

**Form (of a segment).** Which file holds a closed segment: a `.seg` (WAL
records) or the `.col` it was compacted into; the same records either way.
The manifest records it (`ManifestEntry.compacted`, FORM 0 or 1).
→ [ADR 0040](adr/0040-compacted-segments.md), [ADR 0042](adr/0042-local-recovery.md)

**`FORMAT_VERSION`.** The `.col` format's version (1), the first byte of
`COL_HEADER`. A reader refuses any other. Changing the format (a
constant like `COL_RECORD_TARGET` included) means a new version or a
migration. → [ADR 0040](adr/0040-compacted-segments.md)

**Frame (of the port, `port.Frame`).** Consecutive *reports* sent together through the *ingest
port*, of one kind or a *bundle*, or one message of `ingest` back. Not one atomic write, unless it
is a bundle: after a crash, a first part of it may be in the WAL. Not a *build frame*, nor
`COL_FRAME`.
→ [`port.md`](../gregoreo/facts/docs/port.md),
[`port_codec.py`](../gregoreo/facts/infrastructure/port_codec.py)

**Framing (of a `COL_BLOCK` record, `framed_blocks`).** Reading a block
record as blocks head to head that fill it exactly, by their 12-byte heads,
without decoding them. `expand` frames every record; a range read frames
each record it decodes from, and refuses an index entry that is not one
of its blocks. → [ADR 0040](adr/0040-compacted-segments.md), amendment

**Full read (`LogReader(full_read=True)`).** Recovery that reads every
retained segment, oldest first, checking the chain, every `.col`'s
physical hash and every snapshot against the replay: what every start did
before local recovery. Kept as the tests' oracle (`open_full_read_store`)
and as `gregoreo verify`'s read. Not an oracle for how a plain projection
warms up. Its opposite is a *local start*. → [ADR 0042](adr/0042-local-recovery.md)

**Gateway (`gregoreo/gateway/`, `IngestStream`, `GatewayServer`).** The process that stands between the
senders of samples and `ingest`: a client of the *ingest port* that makes *frames* of a
request, settles them on its one *stream* and turns the answers into one *outcome*, an HTTP
status. The only way in for HTTP. It writes no file.
→ [gregoreo/gateway/README.md](../gregoreo/gateway/README.md), [ADR 0080](adr/0080-the-gateway.md)

**Group commit.** Writing a whole batch (a scrape, a remote-write request)
as one WAL record with one sync; a batch over 64 KiB is cut into several
records. Each sample still has its own LSN. Not across requests: each is a
batch of its own.
→ [ADR 0013](adr/0013-group-commit-one-record-per-batch.md), [ADR 0072](adr/0072-ingest-has-one-thread.md)

**History strip (`row_strips.row_strip`, `row_strips.shared_axis`, `strips.history_spans`).** A check's
state by LSN (audit order, no clock): quarantined where a quarantine held
it, firing where an alert was open, ok where a version of it ran, else removed. The
status page draws one per check row, a check's page one per series row;
every row strip of a page shares one axis (`data-from`, `data-to`; the
status page's to just past the checks' newest fact, so an entry of no
check moves nothing) and is a bucketed strip ending in a now cap; a
column's title counts the row's transitions inside it. A row's badge is
its strip's last segment.

**Head-of-line blocking (compaction).** Compaction goes oldest first, so a
segment whose build fails every time holds back every newer one until
retention deletes it. Accepted and made visible: each WARNING names the
stuck segment and the backlog. → [ADR 0040](adr/0040-compacted-segments.md)

**Held samples (`TimeSeriesStore.held(matcher)`,
`SeriesRegistry.held_samples`).** The samples the registry holds in memory,
all series summed: what eviction by position bounds, at most the hot tail's
samples plus one per series.
→ [ADR 0042](adr/0042-local-recovery.md)

**Hot tail.** The active segment and the newest closed one, always plain
`.seg` (`hot_tail_start()` is the newest closed segment's start). Plain
projections warm up from it, a local start reads only it, and
memory holds only its samples (plus each series' newest). Defined by
position (which segments), not by time.
→ [ADR 0040](adr/0040-compacted-segments.md), "The hot tail"; [ADR 0042](adr/0042-local-recovery.md)

**Idle source (planned).** A *leaf shard* that has stopped reporting to
an *aggregating shard*, written there as a fact, so that the
aggregating shard's *watermark* is not held back for ever and "shard N
is silent" is an ordinary check. → [ADR 0020](adr/0020-sharding-kubernetes-native-operator.md)

**Illegal transition (`IllegalTransition`).** A state/event pair a
machine's table has no row for. It is refused, never ignored, and is a
`ValueError`. Two uses: in facts, a move of a series between phases that
the *transition table* has no row for (ok → resolving, pending →
resolving, firing → pending, resolving → pending, staying in ok or firing,
or any move a definition causes): `edge_of` raises it, and so does a check's
`evaluate` if its match ever produced such a move, which quarantines the
check. In `deliver`, its two machines (`Deliverer.TRANSITIONS`,
`Journal.TRANSITIONS`): `step` raises it, and the object changes nothing.
→ [`checks/phases.py`](../gregoreo/facts/domain/checks/phases.py), [`deliver/domain/lifecycle.py`](../gregoreo/deliver/domain/lifecycle.py)

**In flight (`Deliverer.State.REPORTING`).** Of a *portion*: *told*, and not yet acknowledged by
`ingest`. `deliver` reports it again at each poll and tells nothing more. A crash now means that the
next start tells it again.
→ [gregoreo/deliver/docs/lifecycle.md](../gregoreo/deliver/docs/lifecycle.md)

**In force (`DefinedChecks.in_force`).** Of a fact: the one that holds for its *entity* now, its
latest definition, until another replaces it or a fact ends it. An entity that ended has none. For
a check see *definition in force*.
→ `ingest/domain/defined_checks.py`,
[ADR 0087](adr/0087-a-bundle-of-reported-facts-is-one-record.md)

**Index (`COL_INDEX`).** The `.col`'s table of blocks: per block its series,
record offset, place within the record, count, time and value ranges. A
range read finds its blocks here, from `COL_END`, without reading the
others. `expand` checks it against the blocks. → [ADR 0040](adr/0040-compacted-segments.md), "The read API"

**Inert decision (`inert`).** A decision recorded in the WAL for a
sample after the LSN its check was quarantined at, or at that LSN unless
the quarantine is a *decision mismatch*. It happens when `apply` raises
at an earlier sample of the same batch, or at that sample itself, after
the batch's decisions were written. It stays in the WAL and is nothing
else: not compared by the *decision ledger*, not audited, given to no
projection, a subscribed one's warm-up included. A mismatch is told from
a raise by the error's class name, `"DecisionMismatch"`, which the
quarantine fact stores too: the name is a wire constant, and a check
whose own `apply` raised a class of that name would count as a
mismatch. → [ADR 0049](adr/0049-decisions-are-facts-in-the-wal.md),
[`ingest/application/deciding.py`](../gregoreo/ingest/application/deciding.py)

**Ingest port (`PortServer`, `listen`).** `ingest`'s one inbound port and the only way in, on a Unix
domain socket (`--socket`): clients send *reports*, and `ingest` writes a fact for each, or refuses
it, or answers that it is so already. A connection is a *stream* of *frames*, and each frame becomes
one call of the store. It takes samples, *reported deliveries* and *bundles* of checks' definitions and removals today. Planned: the other kinds
(wall-clock ticks, TTL drops), each validated its own way. Its client for the
senders' HTTP is the *gateway*, and for a person's checks the *checks command*.
→ [`port.md`](../gregoreo/facts/docs/port.md),
[`port_server.py`](../gregoreo/ingest/adapters/port/port_server.py),
[ADR 0044](adr/0044-the-check-language-and-the-config-compiler.md),
"Decision 7: one ingest port", [ADR 0079](adr/0079-the-ingest-port-is-a-stream-of-facts.md)

**Ingest (`python -m gregoreo ingest`; code name `_ingest` in `__main__.py`).** The process that ingests, writes,
runs checks and compacts, for one shard, and records what `deliver` reports as
delivered. The *write* side of ADR 0032; the query process is the other. Called `serve` before 2026-12-13
(ADR 0032's amendment); `serve` is still the name of its loop (*serve loop*).
Its memory is meant to be O(series + checks) with no samples: check
states, the registry, routing and each series' newest sample. The hot
tail's samples it holds today serve one thing, the duplicate check of a
resent batch (`read_series` reads the log on disk): with only the newest
sample held, a resend older than it would be refused as late. Whether a
resent batch of several scrapes stays idempotent there is open (ADR 0032's
amendment, "What `ingest` keeps in memory"). The hot tail itself stays on
disk.
→ [ADR 0039](adr/0039-the-disk-medium.md)

**Injected option.** An argument of a constructor or an opener through
which a test gives its own part, to place events without a real clock,
thread or process: `LiveShard`'s `coalescing_wait`, a store's `clock`, the
Compactor's `start_build`, the series cache's `feed`, the *log writer*'s
`new_reader` and `new_compaction`. gregoreo runs
with the default or, where there is none (`feed`), with what its
composition root passes. Not a *test seam*, which nothing in `gregoreo/`
calls. → [ADR 0070](adr/0070-tests-use-public-api-only.md)

**Journal (`Journal`).** `deliver`'s *notification sink* today: a local
file with one compact JSON line per notification, each synced, carrying
its *audit position*. Output only: no start reads it back, so a deleted one is not
written again, and any file is appended to.
→ [gregoreo/deliver/docs/journal.md](../gregoreo/deliver/docs/journal.md)

**Journal tail (`Journal.Tail`; `EMPTY`, `COMPLETE`, `TORN`, `UNSYNCED`).**
The state of the journal's last bytes: no bytes, a last line ended by
`\n`, a torn last line (sealed at open), or a line written and not yet
synced (a failed sync leaves it there, and the next `notify` is refused
until a reopen). Its events are `Journal.Event` (`SEALED`, `APPENDED`,
`SYNCED`) and its table `Journal.TRANSITIONS`.
→ [gregoreo/deliver/docs/lifecycle.md](../gregoreo/deliver/docs/lifecycle.md)

**Key (of a stream, planned).** What tells the parts of a *stream* apart:
a series (all its labels), or the values of a list of label names after
an aggregation. The series phase machine runs once per key of a check's final
stream. → [gregoreo/facts/docs/check-language.md](../gregoreo/facts/docs/check-language.md), Section 4.5

**Judged (`Entities.judge`, `bundles.judge`, `Judged`).** Of a *bundle* that a client reports: every *report* was
held to the rules of the *ingest port*, against the log as it was before the bundle. One that passes
says what is to be written, with what each fact will cite, and which reports are so already
(`known`); any other gets its *refusals*. Last, and by the store alone, whether one record has room
for what is to be written (`TOO_LARGE`). Judging writes nothing and changes nothing.
→ `ingest/domain/entities.py`, `ingest/application/bundles.py`, [`port.md`](../gregoreo/facts/docs/port.md),
[ADR 0088](adr/0088-the-port-takes-bundles-and-no-fact-is-accepted-twice.md)

**Judged samples (`judged_samples`, `JudgedSamples`).** On an alert's page, the samples of the
series drawn that its check judged by the alert's definition: written from that definition on, before
the first fact that ended its judging (another definition, the removal, or the fact it raised on), in
the life of the series that opened the alert. The chart shows the others too, a *marble diagram* none
of them. → `query/application/judged_samples.py`,
[ADR 0045](adr/0045-query-process-and-explain.md#the-pages-are-a-status-board-one-question-each)

**Label normalization (`normalize_labels`).** The one rule every ingest
path applies to turn labels into a series: an empty value is no label; a
name sent twice (`DuplicateLabelName`), or no `__name__` (`NoMetricName`), is
refused.
→ [ADR 0037](adr/0037-labels-normalized-at-ingest.md),
[`ingest/domain/label_rules.py`](../gregoreo/ingest/domain/label_rules.py)

**Labels (`Labels`).** A series' name/value pairs, `__name__` included,
kept canonical (sorted). Ours that stay in the data are `gregoreo_*`;
ones never stored are `__x__` (such as `__replica__`).
→ [ADR 0004](adr/0004-series-definitions-and-ids.md),
[ADR 0035](adr/0035-label-names-gregoreo-prefix-and-dunder.md)

**`latest`.** The newest sample of every live series matching some labels,
read from memory, with the TTL applied as a restart would. Read-only and
off the write path: checks don't use it (they run on write); the polling
baseline does. Not a range read (`read_series`).
→ [ADR 0010](adr/0010-inverted-label-index-for-reads.md),
[ADR 0029](adr/0029-retention-ttl-per-tenant.md)

**Leaf shard (planned).** A shard whose input is samples, and whose
`deliver` reports chosen events to an *aggregating shard* through the
`gregoreo` *notification adapter*. Every shard today is a leaf with
nowhere to report. → [ADR 0020](adr/0020-sharding-kubernetes-native-operator.md)

**Leftover (segment).** A closed segment still on the medium although a
durable `RetentionForced` deleted it: a crash between the fact and the
unlink. Accepted at start only when the fact is in the active segment;
the start completes the deletion (`TimeSeriesStore.__init__`'s
`_delete_up_to`), unread. Anything else
on the medium that the manifest doesn't list is corruption.
→ [ADR 0042](adr/0042-local-recovery.md), "Every deletion is a fact"

**Life (of a check) (`Lives`).** The time from a `CheckDefined` to the fact that ends that definition:
a `CheckRemoved`, or the `CheckDefined` of another version. A check judges the samples written in its life
and no other. The same bytes defined again are a second life of the same *identity*, which knows
nothing of the first. Not the life of a check's *name*, which `query` folds (`CheckLives`): that goes
on through the versions of the name, until a removal.
→ [`ingest/application/lives.py`](../gregoreo/ingest/application/lives.py),
[ADR 0089](adr/0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md)

**Lineage (`Lineage`).** The rule of a series' life, held as the log is
read: defined once, under an ID never handed out before, then its samples,
then at most one drop, and nothing after it. An event that breaks it is
corruption. → [ADR 0030](adr/0030-dropping-series.md)

**Live equals restart.** The rule that whatever the running store answers
is what a store restarted at that moment would answer, because the WAL is
the only truth: `latest`, `read_series`, check states, problems, `owed`
and whether a resend is a duplicate or late. Why a start
never rolls. Tested at every checkpoint of the time-lapse tests and at
every step of `LocalEqualsFullRead`.
→ [ADR 0029](adr/0029-retention-ttl-per-tenant.md), amendment

**Live shard (`LiveShard`).** `query`'s state: one `Explorer` and one
`SeriesCache`, polled by one thread (`tick`: read the audit, poll the
series, apply the audit read) and read by many; it keeps the live deltas
the stream resumes from and the *reader state*.
→ `query/application/live_shard.py`, [ADR 0045](adr/0045-query-process-and-explain.md)

**Local start.** How a start reads the log by default: the catalog, the
hot tail and its snapshots, and every older segment checked against the
manifest by name, form and size without being read (they are *unread
segments*). It never rolls. Its opposite is the *full read*, which
`gregoreo verify` runs. → [ADR 0042](adr/0042-local-recovery.md), "The local start, step by step"

**`LogKeptMoving`.** What `verify_log` raises when the log moved under every
one of its passes (a busy `ingest`), so none could finish: not a
`WALCorrupted`, nothing was found damaged. Its message says to run it
again and names the last pass's refusal; `gregoreo verify` exits 75
(`EX_TEMPFAIL`). → [ADR 0042](adr/0042-local-recovery.md), "`gregoreo verify`"

**`LogNotCreated` (`facts/infrastructure/open_log.py`).** What a `LogReader` raises for a log that is not there
yet, or whose creation a crash cut short (a start's *log writer* then creates
it, `take_begun`; any other reader reports it): no segment with nothing
cataloged, an *unfinished segment* 0, a partial first catalog
generation; and what `verify_log` raises for a medium with none of the
log's files. Nothing was acknowledged there, so `gregoreo verify` exits 2
("no log"), not 65. A catalog of definitions with every segment gone is
`WALCorrupted` (65), not this, and so is a catalog generation other than 0
beside no whole segment, even one that holds nothing: a creation writes
generation 0 only.
→ [ADR 0042](adr/0042-local-recovery.md), "`gregoreo verify`";
[ADR 0078](adr/0078-a-log-that-lost-data-is-refused.md)

**Log id (`log_id`, LOG_ID).** 16 random bytes that a log gets when it is made, in the header of
every segment, of the catalog and of the audit. A *bundle* carries the id of the log its client
read, as an *LSN* means nothing in another log. One with another id is refused (`ANOTHER_LOG`), and so is
one whose client had *read up to* beyond the end of this log: both say that this is not the log it read. A
copy of a data directory keeps the id.
→ [`port.md`](../gregoreo/facts/docs/port.md),
[ADR 0088](adr/0088-the-port-takes-bundles-and-no-fact-is-accepted-twice.md)

**Log port (`EventLog[Encoded]`, `Log`, `ReadableLog`).** What the store holds
of its log, in `ingest/application/ports.py`. `ReadableLog` recovers and
answers (a `LogReader` is one); `Log` adds the writes; `EventLog[Encoded]` is
`Log` with its encoding, what a log that writes implements (`LogWriter`
does), generic in the opaque token `encode` returns and `append_encoded`
takes back. The store keeps it as `Log` once its constructor has
bound `encode` to `append_encoded`, so only a log's own encoding ever goes
back to it. A store given a log that is only a `ReadableLog` takes no writes.
→ [ADR 0075](adr/0075-a-log-reader-and-a-log-writer.md), [ADR 0068](adr/0068-types-are-checked-at-the-strictest-level.md),
[`ingest/README.md`](../gregoreo/ingest/README.md)

**Log reader (`LogReader`).** The log read and checked by a class with no
method that writes (`facts/infrastructure/log_reader.py`): `recover`, a
local start or a full read, then what it answers. It makes one read: a second
`recover` is refused. `query` and `verify` open it as it
is; the *log writer* is composed over it and takes what a
whole read found (`take_over`, `LogReader.Found`), or what a start cut
short left (`take_begun`, `LogReader.Begun`), the open files with it: a
file has one owner, who closes it. `locked` says the caller holds the
directory's lock, so a file gone is a file lost. The files it opened are
its *open log* until they are taken. Its last step, once every record was
read, is `FilesCheck` (`facts/infrastructure/files_check.py`): which form holds
each compacted segment, and whether the files are what the *manifest* says.
→ [ADR 0075](adr/0075-a-log-reader-and-a-log-writer.md),
[ADR 0042](adr/0042-local-recovery.md), [`facts/README.md`](../gregoreo/facts/README.md)

**Log writer (`LogWriter`).** The only class that writes a shard's log
(`ingest/infrastructure/log_writer.py`), importable by `ingest` and the
launcher alone. It reads the log through a *log reader* and takes over what
that found, creates a log that is not there, makes recovery's repairs
(`finish_recovery`), then appends, rolls, audits, compacts and deletes. It
takes no write before `finish_recovery`. The `.col` being written
(`Compaction`) and the series catalog (`CatalogWriter`) are its two parts.
Not the *single writer*, which is the process.
→ [ADR 0075](adr/0075-a-log-reader-and-a-log-writer.md), [`ingest/README.md`](../gregoreo/ingest/README.md)

**LSN.** A record's log sequence number: its byte offset in the log
(`.seg` files are named by their first LSN). Each sample in a group-committed
record has its own LSN, its entry's offset. In a `.col` the LSNs are
stored inside; its own offsets are not LSNs.
→ [ADR 0002](adr/0002-wal-record-format.md)

**Manifest (`Snapshot.manifest`, `ManifestEntry`, `LogReader.manifest()`,
`LogWriter.manifest()`).**
The closed segments retained at a snapshot's LSN, oldest first, each a
`ManifestEntry`: `start`, `end`, `chain_hash`, `compacted` (its form),
`physical_hash` (a `.col`'s), `newest_timestamp` (what TTL retention
deletes by) and `size` (its file's bytes). A section of the snapshot,
98 bytes per entry. At any LSN it is the snapshot's manifest advanced by
the facts after it (`advance`: `SegmentCompacted` changes a form,
`RetentionForced` removes the oldest); a fact that can't follow it is
refused (`manifest_refusal`). A local start checks the older segments'
files against it. → [ADR 0042](adr/0042-local-recovery.md), "The manifest"

**Marble diagram (`marble` block).** A picture of the series phase machine
in a Markdown file: a fenced block with the language `marble`, one row per
line (`check:`, `series:`, `t:`, `value:`, then the expected `count:`,
`phase:`, `notify:`; `●` the alert fired, `○` it resolved), one column
per sample. A test feeds the `value:` row
to a real `Check` and fails, naming file, line and column, when
the diagram claims something the check does not do. →
[checks.md](../gregoreo/facts/docs/checks.md#the-series-phase-machine-drawn),
[ADR 0043](adr/0043-one-check-type.md),
[`tests/marble.py`](../tests/marble.py),
[`tests/test_marble_docs.py`](../tests/test_marble_docs.py).
The same rows are drawn on an alert's page around each edge (its opening,
and its resolving when a sample closed it), folded from the `evaluate` of the
check's version that made the decision, over the *judged samples* alone
(`query/application/marbles.py`);
`✗` there
is a decision not sent. Each edge's diagram comes in two layouts: the wide
one (at most 12 columns, `MAX_COLUMNS`) and the **phone diagram**
(`data-phone`, at most 5, `PHONE_COLUMNS`), whose text is 11 px on a
phone. → [ADR 0045](adr/0045-query-process-and-explain.md#the-pages-are-a-status-board-one-question-each)

**`MAX_BLOCK_SAMPLES`.** At most 4096 samples per block; a block that would
still be over `COL_RECORD_TARGET` is halved until it fits. A format bound,
which also bounds what a `.col` block may inflate to (about 82 KiB,
`column_codec.max_block_streams`), checked before its samples are decoded.
→ [ADR 0040](adr/0040-compacted-segments.md), "Format bounds"

**`MAX_BLOCK_STREAMS`.** At most 16 MiB of a block's uncompressed streams,
checked before zstd inflates them: the codec's guard against a few bytes
asking for gigabytes. → [ADR 0040](adr/0040-compacted-segments.md), "Format bounds"

**`MAX_COL_SPAN`.** The longest segment a `.col` may hold, 2 GiB: a constant
of the format that bounds what a `.col` can make recovery decompress. A
longer segment stays a `.seg`. → [ADR 0040](adr/0040-compacted-segments.md),
"Format bounds"

**Medium (`Medium`, `MemoryMedium`, `DiskMedium`).** Where a log's files
live: a protocol of named record files. `MemoryMedium` is for tests (it
can simulate crashes and torn writes); `DiskMedium` is files under the data
directory, every append synced. The core sees only the protocol.
→ [ADR 0023](adr/0023-core-first-over-a-storage-medium.md),
[ADR 0039](adr/0039-the-disk-medium.md)

**Newer facts indicator (`#newer-facts`, `alert_page.episode_page`).** On an
open episode's alert page, a hidden link in the header, "newer facts ·
reload", to the page itself, a polite live region (`role="status"`). The
page listens to the status page's stream (`/events`) from the position it
was rendered at, by `hx-trigger="sse:delta"`, which swaps nothing;
`static/shard.js` shows the link once a `delta` names a fact of the
page's episode: its check (`data-fact-check`, beside the indicator's
`data-check`) and its group key (`data-fact-group`, beside `data-group`),
or no group key for a fact of every episode of the check (a removal, a
quarantine; `fragments.delta_fragments`'s `_fact_marker`). Nothing else is swapped: the page
stays the evidence as of the LSN its header names. A closed episode's
page opens no stream. → `query/application/alert_page.py`,
[ADR 0045](adr/0045-query-process-and-explain.md)

**Newest end (`Entities.newest_end`, `Snapshot.newest_end`).** The LSN of the last fact that ended an
*entity*, today the last *check removed*; 0 if none ever did. A redefinition ends no entity. In every
snapshot, as nothing else says that something ended once retention deleted the fact. A first
definition in a *bundle* is refused if its client had *read up to* less (`ENDED_SINCE_READ`):
the entity may have been defined and ended since. One number for all entities, so an end of another
one refuses it too.
→ `ingest/domain/entities.py`, [ADR 0087](adr/0087-a-bundle-of-reported-facts-is-one-record.md),
[ADR 0088](adr/0088-the-port-takes-bundles-and-no-fact-is-accepted-twice.md)

**Newest sample (`Snapshot.newest_samples`).** Each series' newest held
sample and the LSN it was written at, in every snapshot (since codec
version 4, about 17 bytes per series), so `latest` answers after a start
that read only the hot tail. A replay seeds the registry with it at its first
segment (`SeriesRegistry.restore_newest`); live, a snapshot takes it from
`SeriesRegistry.newest_samples()`. A series can have a newest time and no
newest sample, once all its samples left. → [ADR 0042](adr/0042-local-recovery.md)

**No value (`none`, planned).** An update of a *stream* saying a key has
no value now: a missing side of a join, an aggregate with no live
contribution, a window with too few points, a NaN result. Not zero and
not an alert: it changes no phase. Not silence either, which emits
nothing; `absent` is what turns silence into a value.
→ [gregoreo/facts/docs/check-language.md](../gregoreo/facts/docs/check-language.md), Section 4.6

**Node.** One host of a replicated gregoreo: it runs its own `ingest`,
which writes its own WAL, and never writes another node's log. Not a
*scraper replica*, which is a member of a *scraping cluster*.
→ [ADR 0032](adr/0032-serve-and-query-are-separate-processes.md#amendment-2026-12-22-the-single-writer-is-a-permanent-invariant)

**Not sent (`ShardView.unsent`).** What `query` says of an *episode* when a
decision of it is *owed*, or when its latest one has no whole `Delivered`: a
quarantine takes an alert off what is owed, and nobody was told of it. *Sent*
otherwise, whether delivery fails or not. An earlier decision that a closing
superseded does not count. `ShardView.unsent` answers with the LSNs of the
decisions, which a marble diagram marks `✗`; a page says "not sent ✗", and the
status page "sent ✓" of an open alert that is, and "n of m sent" of a check's. The status
page alone says "owed" in place of "not sent ✗" while the *owed case* is `waiting` and a
decision of the alert is *owed*.
→ [`query/domain/shard_view.py`](../gregoreo/query/domain/shard_view.py), [ADR 0045](adr/0045-query-process-and-explain.md)

**Notification (`Notification`).** What `ingest` owes until it is reported delivered: an
`AlertTransition` or a `CheckClosing`. Not the delivery itself, which is
recorded as `Delivered`. → [`checks/base.py`](../gregoreo/facts/domain/checks/base.py)

**Notification adapter (planned).** An output adapter behind the
delivery port that `deliver` owns: email over SMTP, a generic webhook,
Slack, PagerDuty, Opsgenie, and `gregoreo` (to an *aggregating shard*).
Each lives in `gregoreo/deliver/adapters/<name>/`, is an optional extra
and is imported only when the config names it. Not the *notification*,
which is what it sends. → [ADR 0059](adr/0059-notification-adapters-on-call-and-escalations.md)

**Notification name (`NotificationName`).** What tells one *notification*
from every other: the check, its version, the group and the LSN of the fact
that decided it. The group is None for a *check closing*, never the
empty group, which is a real one. The state and the time are what the
notification says, not part of its name. `order` sorts names for sending: by
LSN, closings first, then by identity and group.
→ [`delivery.py`](../gregoreo/facts/domain/delivery.py)

**Notification sink (`NotificationSink`).** `deliver`'s outbound port:
`notify` hands on one *audited notification* at its *audit position* and
returns a *receipt* for each message sent, or raises when it could not. Implemented by the
*journal*.
→ [`deliver/application/ports.py`](../gregoreo/deliver/application/ports.py)

**Now cap (`row_strips.NOW_CAP`).** A row strip's last segment, 12 units wide,
in the state now: always visible after any length of history, and the
same state as the row's badge.
→ [ADR 0045](adr/0045-query-process-and-explain.md#the-pages-are-a-status-board-one-question-each)

**Number (of a *report*).** Its place in its *stream*, from 1. Not sent: both sides count, and an
*acknowledgement* names the last one *settled* (`Acknowledged.up_to`). Not its LSN, nor its place in
the *frame*, which a *refusal* gives.
→ [`port.md`](../gregoreo/facts/docs/port.md)

**Out-of-order sample (`OutOfOrderSample`).** A sample not after its
series' newest time (an earlier one of the same batch included) and at no
time the series holds a sample at: refused, never written. At a time it
holds, the sample is a duplicate (the same value) or a *sample conflict*.
A resent sample no longer held (past the hot tail, past the TTL) is out of
order too: it can no longer be told from a late one.
→ [ADR 0033](adr/0033-remote-write-ingestion.md),
[`ingest/domain/registry.py`](../gregoreo/ingest/domain/registry.py)

**Outage (`ShardView.outage`).** The `DeliveryFailed` that opened the
open *delivery problem*, as `query`'s view holds it; None while delivery
works. A second `DeliveryFailed` inside one outage leaves it the first's,
as the problem stays the first's: the problem's id, and what `blocked_by`
names as `fact`, is that first one's LSN. `DeliveryRestored` ends it.
→ `query/domain/shard_view.py`, [ADR 0038](adr/0038-problems-are-facts.md)

**Owed (`Owed`).** A *notification* is owed from the moment it is decided until
it is delivered or superseded. A closing supersedes all that is owed of its
identity when it is decided, earlier closings included. A quarantine supersedes
the alerts owed of its identity from the failed LSN on, that LSN included, and
no closing. `Owed` is the machine that holds what is owed, by *notification
name* in the order of arrival; it forgets what is delivered or superseded, and
refuses a delivery of what it does not hold (`NotOwed`). `Owed.Summary` is the count and
the LSN of the oldest one's fact: what OWED tells a client of the *ingest port*.
`audited` applies the audit's entries to it. `ingest` keeps what it owes in it
(`store.owed`, in the order of sending, and `Snapshot.owed`, so a restart still
owes them). `query` folds it from the audit, and so does `deliver`.
In `query` it is the count the status page shows (`ShardView.owed`;
`N notifications owed`, `data-owed`), and an episode with a decision owed
(`ShardView.owed_decisions`) is *not sent*. The oldest owed is the first decided
(`ShardView.oldest_owed`; `OldestOwed` on the page). While it runs, `deliver` also takes out what `ingest` acknowledged or refused, before the audit
shows it or without its ever doing so.
→ [`facts/domain/owed.py`](../gregoreo/facts/domain/owed.py), [gregoreo/facts/docs/owed.md](../gregoreo/facts/docs/owed.md), [ADR 0082](adr/0082-delivered-names-its-notifications.md)

**On-call schedule (planned).** Who is on call when: layers, each a
rotation of people with its hand-off times, combined into the final
timeline, which answers who is on call now. *Overrides* lie on top.
Each change is a fact, so who was on call at a past instant is a fold
over the log stopped at that LSN. → [ADR 0059](adr/0059-notification-adapters-on-call-and-escalations.md)

**One alert per check (`independent_by`).** A check evaluates each series on
its own, but reports one alert: firing when its first series fires,
ok again when its last stops. `independent_by: ["cluster"]` makes one
alert per value of the listed labels (a *group*).
→ [ADR 0028](adr/0028-a-check-is-one-alert.md), [gregoreo/facts/docs/checks.md](../gregoreo/facts/docs/checks.md)

**Open alerts (`OpenAlerts`).** What `ingest` holds of each alert: the state
it was last decided to be in, and that decision's LSN. An alert is open while that state is
not `ok`, and only under a definition in force: what was decided or delivered below that
definition's LSN, or of an identity not in force, does not count, and nothing is held of a
check that ended. A snapshot has it whole (`OpenAlertsState`), the alerts that are `ok` included. It says
how many alerts a quarantined check holds open.
→ [`open_alerts.py`](../gregoreo/facts/domain/open_alerts.py), [ADR 0089](adr/0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md)

**Open log (`OpenLog`).** A log's files held open: the catalog, the audit
and the *retained segments*, found on the medium by `OpenLog.open` (which
raises `LogNotCreated` for a log not there yet), or those a start has just
created. It holds each file from the moment it is opened, so its owner, the
*log reader*, closes them all whatever failed.
→ `facts/infrastructure/open_log.py`

**Operator (planned).** One step of a check's expression in the check
language, for example `increase`/`rate`, `ratio` by a key, or `absent`.
Each declares its data-time semantics, its state bound per key (so a
check's cost is known at load, and one over budget is refused) and the
evidence it contributes to an explanation. → [ADR 0044](adr/0044-the-check-language-and-the-config-compiler.md),
[gregoreo/facts/docs/check-language.md](../gregoreo/facts/docs/check-language.md), Section 9

**Operator registry (planned).** The table in the check language standard
of what a definition may name: each operator with its version and its
status, `planned` or `implemented`. An operator enters the language only
through it. → [gregoreo/facts/docs/check-language.md](../gregoreo/facts/docs/check-language.md), Section 17

**Outcome (`ingest_stream.Outcome`).** What became of a request at the *gateway*, one of
four: `Accepted` (every sample *settled*, none refused), `SomeRefused` (every sample
settled, these refused, each named by its index in the request), *unsettled* or *blamed*.
→ [ADR 0080](adr/0080-the-gateway.md)

**Override (planned).** "This person instead, from then until then",
laid on top of an *on-call schedule*. A fact in the WAL, never an edit of
the schedule. → [ADR 0059](adr/0059-notification-adapters-on-call-and-escalations.md)

**Overdue (`OwedWatch.State.OVERDUE`, `LIMIT_SECONDS`).** The oldest notification
*owed* has been the same one for 60 seconds or more, whether others went out or not. Two
processes judge it by the one rule, each with its own watch and its own clock: the *gateway*,
whose `/status` is then 503, with `owed.waited_seconds`, and `query`, for its status page
(the *board watch*). Not a *problem*, as no fact opened it. `OwedWatch` is the machine that
knows (`NOTHING_OWED`, `WAITING`, `OVERDUE`). Each wait starts when its
own process first sees the oldest, and again when that process restarts, so the two can differ
by as much as those moments do.
→ [gateway/README.md](../gregoreo/gateway/README.md#how-long-something-has-been-owed),
[ADR 0038](adr/0038-problems-are-facts.md)

**Overdue event (`Event.kind` `overdue`, `LiveShard.overdue_at`).** A stream event saying that the
oldest notification owed is *overdue*: how many are owed, which is the oldest, and since when.
A stream gets one each time a wait turns overdue, unless the oldest has changed by the time the
stream looks, and one on connect while it is overdue, after its catch-up and its *reader event*.
It is named by the position the client is at, and moves nothing. There is none for the end, which a
delta or a reset carries, but for a restart of `query`, which an open page does not hear of.
→ `query/application/live_shard.py`,
[ADR 0084](adr/0084-query-judges-what-is-owed-by-its-own-watch.md)

**Overdue word (`BoardWatch.Overdue`, `still_overdue`).** What the *board watch* says while the
oldest notification owed is *overdue*: the LSN of the one it judged (`oldest`) and the wall time
at which this `query` first saw it as the oldest (`since`), which is not when it was decided.
It holds only while the `ShardView`'s oldest is that same one; `still_overdue` drops it
otherwise. → `query/application/board_watch.py`

**Owed case (`board.OwedCase`).** What the status page says of the notifications *owed*, one of
three; none when nothing is owed. `failed`: a *delivery problem* is open, and its banner counts
them. `waiting`: a quiet line counts them. `overdue`: the *delivery overdue* banner does.
`board_model` decides it. → [ADR 0045](adr/0045-query-process-and-explain.md)

**Pager (`page_parts.pager`, `nav.pager`).** Under each of a check
page's lists that grow with history, its series, its episodes and its
facts (not its definitions): a link to the previous
page, `page P of Q`, the rows shown (`1–50 of 51`, or `0 rows`) and a
link to the next one, each link ending with its list's section
(`#series`, `#episodes`, `#audit`). Always shown, `page 1 of 1`
included; an end with nowhere to go is a `<span aria-disabled="true">`. A page holds
`PAGE_ROWS` rows; the page is in the URL (`series_page`,
`episodes_page`, `facts_page`, from 1). → [ADR 0045](adr/0045-query-process-and-explain.md)

**Pair (of a check and a series; `MAX_NEW_PAIRS`).** A check and a live series that its matcher takes.
What a check costs as it begins, in steps and in memory, is counted in pairs. The definitions that a *bundle*
writes may bring at most 1,000,000. Not a label pair, which is a name and its value.
→ `ingest/application/bundles.py`,
[ADR 0089](adr/0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md)

**Palette (`svg_parts`; `--background`, `--panel`, `--grid`, `--muted`,
`--text`, `--green`, `--red`, `--yellow`, `--problem`, `--info`, `--link`,
`--problem-ground`, `--problem-border`, `--quarantined-ground`,
`--quarantined-border`).**
The explorer's colours, one token per meaning, held in shard.css's `:root`;
each one Python draws with is in `svg_parts.py` too, name for name (`TEXT`
is `--text`), and `--link` and the banners' tints are the stylesheet's
alone.
Derived in OKLCH: the neutrals one hue on a rising lightness ramp, the six
semantic hues one lightness and one chroma, a banner's ground and border tints of its
state's hue at a neutral's lightness; every pair used meets WCAG AA, and
no colour is written in the stylesheet outside `:root`. A state is
filled where settled, hatched where on its way, a muted outline where past.
→ `query/application/svg_parts.py`, [ADR 0061](adr/0061-one-word-per-state-one-colour-per-word.md)

**Path (`page_parts.path`, `.crumbs`).** The heading of every page:
`status › <check> › <group> › <opening> <state>` on an alert's page (no
group crumb for a check that groups nothing), `status › <check>` on a
check's, and `status` alone on the status page. 16 px on a phone up to
22 px from about 1440 px; it wraps between crumbs, never inside one.
Each crumb above the page is muted, a link where there is a page to go to
(`status` to `/`, the check to its page); the last crumb is the page
itself (`aria-current="page"`) and its one h1. "status" is lowercase, as
the rest of the path is. Its markup is ARIA's breadcrumb navigation
(`nav aria-label="breadcrumb"`). → `query/application/page_parts.py`

**Pending.** A *series phase* only: a series waiting out its `debounce`. A
notification still to go out is *owed*.

**Phase edge (`PhaseEdge`).** The name of one allowed move of a series in
the series phase machine: `PENDING_ENTERED`, `PENDING_CANCELLED`, `FIRED`,
`RESOLVING_ENTERED`, `RESOLVING_CANCELLED`, `RESOLVED`, `WINDOW_RESTARTED`
(a sample past `max_gap` restarts the running *window* and keeps the
phase) and `DROPPED` (the series was dropped). Named for what happened, not
for the pair of phases: ok → firing and pending → firing are both `FIRED`.
`SeriesPhaseMachine.edge(before, after)` names the edge one sample took, or
None when the phase is the same and no window restarted (a count going up).
→ [`checks/phases.py`](../gregoreo/facts/domain/checks/phases.py)

**Phase entry (`PhaseEntry`, audit kind 13).** The audit's entry for one
*series phase change*: the check and version, the series by its labels,
the two phases, the time (the sample's, or the drop's `at`), the *window*
(None only for a drop out of firing) and its cause, the sample (labels and
value) or the drop (reason, note). Checked as `SeriesPhaseChanged` checks
itself. At one SOURCE_LSN, per check identity, its phase entries (by
series) come before its alert's transitions, as in the WAL. A recorded
*alert change* audits as the `TransitionEntry` (kind 0) its *alert
transition* makes, byte for byte. A lifecycle edge is no fact row: `NOT_FACT_ROWS`
(`query/application/facts.py`) names the audit kinds that have no row, and it holds
this one alone. → [`facts/domain/audit.py`](../gregoreo/facts/domain/audit.py),
[`facts/infrastructure/phase_entry_codec.py`](../gregoreo/facts/infrastructure/phase_entry_codec.py)

**Physical hash.** The sha256 over a `.col`'s records as written, carried
in `COL_END` and named by its `SegmentCompacted`. Integrity of the file,
not authentication, and not reproducible by another writer. Not the chain
hash, which is over the logical records and stays the same through
compaction. → [ADR 0040](adr/0040-compacted-segments.md)

**Placed (wall-clock fact).** A fact without data time (a definition, a removal,
a drop, a delivery) drawn on a data-time axis, with a dashed tick, and
"placed …" in its title next to its own time and clock. What closed the alert,
or a quarantine on no sample, is placed at its group's last sample before it in
the log and from the alert's opening on, or at the data-time fact before it when that is later; a delivery, at its decision; any
other, at the data-time fact before it. A quarantine on a sample is placed at
that sample's time, or at the place before it when that is later (never back
along the axis), and its title names the sample.
→ `query/application/placing.py`

**Point readout (`static/chart.js`, `[data-readout-dot]`,
`[data-readout-label]`).** What the alert page's chart shows at the point
pointed at or picked by the arrow keys: a dot on it in its series' colour
and a label beside it on a backing (`[data-readout-backing]`), inside the
plot and off the dot, saying its series
(`data-series`), value and moment in the zone chosen, and at a decision's
sample its transition, cause and LSN (the marker's `data-decision`).
→ [ADR 0045](adr/0045-query-process-and-explain.md), "The chart's point readout"

**Portion (`Deliverer.poll`, `PORTION`).** The *notifications* `deliver` hands on together and reports in one
*frame*: the oldest *owed* first, at most 100, and no more than fit the frame with their
*receipts*. The first goes out whatever its size. Nothing further goes out until `ingest` has acknowledged it, so it is what a crash can
tell twice.
→ [`deliver/application/deliverer.py`](../gregoreo/deliver/application/deliverer.py), [ADR 0083](adr/0083-deliver-goes-on-from-what-is-owed.md)

**Predecessor check (`_predecessor`).** The first replayed segment's
`PREV_HASH` must equal the chain hash its own snapshot's manifest lists
last (no hash for the log's first segment): the oldest link of the chain,
anchored though the segment before it is gone or not read.
→ [ADR 0027](adr/0027-snapshot-at-the-start-of-each-segment.md), amendment

**Problem banner (`banners.problems_section`).** The status page's first
section, under its path: one banner per open problem, with its impact
(`data-owed`: how many notifications are *owed* while delivery fails;
`data-quarantined`: the open alerts a quarantine holds, counted from the rows
the page lists below it),
its age with its clock, its error, and a link that lands on its fact. A
log the reader can't read is a banner too (`fragments.log_banner`,
`data-problem="log_unreadable"`), after them, carried by the `reader`
event. The *delivery overdue* banner stands last in the section and is not one of these.
→ [ADR 0045](adr/0045-query-process-and-explain.md#the-pages-are-a-status-board-one-question-each)

**Problem (`/status`).** Something that keeps gregoreo from doing its job,
recorded as a fact: a quarantined check (`check_quarantined`) or a
delivery that keeps failing (`delivery_failed`). `/status` answers 503
while one is open. A client of the *ingest port* reads one of a kind it does not
know as `unknown`: still a problem. The *gateway*'s `/status` says `"unknown"` in place of
`"ok"` or `"degraded"` when `ingest` does not answer, and `"degraded"` with no problem when
what is owed is *overdue*. Not a log line. → [ADR 0038](adr/0038-problems-are-facts.md)

**Projection (`Projection`).** A view derived from the log, such as a check's
state: feeding it the log from the start always rebuilds the same state,
so its `apply` is deterministic and has no side effects. Not stored as
truth; snapshots only save replay. → [ADR 0001](adr/0001-wal-is-the-source-of-truth.md)

**Provenance (planned).** What a fact reported by another shard carries
on an *aggregating shard*: the source shard id and the source LSN. The
key that drops a duplicate (delivery is at least once), and the pointer
that explain and the MCP server follow back to the source shard, with a
permalink to its explorer. → [ADR 0020](adr/0020-sharding-kubernetes-native-operator.md)

**Quarantine (`CheckQuarantined`).** A check whose `apply` raised is taken
out of dispatch at that LSN, by a fact, so a restart quarantines it at the
same place; its open alerts stay open and `firing`, quarantined (the
*check state*). Other checks and ingestion
carry on. → [ADR 0007](adr/0007-quarantine.md), [ADR 0038](adr/0038-problems-are-facts.md)

**Query process (`gregoreo query`).** `python -m gregoreo query --data DIR
[--host 127.0.0.1] [--port 9091] [--cache-bytes N]`: the
shard explorer's API, its page and its live stream, read-only over the
audit and the segments, without a lock, with a looser SLA than `ingest`
(`LiveShard`, `query_http.py`). The Prometheus query API is planned there
too. → [ADR 0032](adr/0032-serve-and-query-are-separate-processes.md), [ADR 0045](adr/0045-query-process-and-explain.md)

**Range read.** Reading the samples of some series within a time range,
`start_ts <= timestamp < end_ts`: what `read_series` does. From a `.col`
it reads only the index and the blocks the index picks. Not a replay
(`RetainedSegments.replay`, every event from a segment's start in log order).
→ [ADR 0040](adr/0040-compacted-segments.md), "The read API"

**Read up to (`Bundle.read_up_to`, READ_UP_TO).** The LSN of the last audit entry a client had
read when it decided the *bundle* it reports, 0 for none. A first definition is refused if the
*newest end* is after it (`ENDED_SINCE_READ`), and any bundle of reports if it is beyond the end of the
log (`ANOTHER_LOG`). Never taken from the answer to a bundle.
→ [`port.md`](../gregoreo/facts/docs/port.md),
[ADR 0088](adr/0088-the-port-takes-bundles-and-no-fact-is-accepted-twice.md)

**Read-only (`DiskMedium`, `WriteAheadLog`, `read_only=True`).** The mode every
process but `ingest` opens its files in: the
medium takes no lock, syncs nothing, creates nothing and refuses
`delete`; a WAL file opens `O_RDONLY` and refuses every append, cut and
truncate. The log and the store have no such flag: a *log reader* has no
method that writes and raises `LogNotCreated` rather than create a log, and a
store given one (`verify`'s) never calls `finish_recovery` and refuses
every write. So `gregoreo verify` writes nothing on any medium and runs beside `ingest`.
→ [ADR 0042](adr/0042-local-recovery.md), "`gregoreo verify`"; [ADR 0075](adr/0075-a-log-reader-and-a-log-writer.md)

**Read-back (`corpus_compare.read_back`, `ReadBack`).** In the corpus
comparison, every sample exported again from VictoriaMetrics after its
size was measured, matched to the corpus by labels and timestamp, and
compared as float64 bits: how many differ, by how much, in which metrics,
and how many are missing, extra or at a timestamp the export repeated.
Examples are one per metric that differs, unshifted series first. It
says whether a size figure is lossless or lossy storage. NaN payloads and
the sign of -0.0 are unchecked (the export writes `null` and `0`).
→ [ADR 0041](adr/0041-codec-corpus.md)

**Reader event.** A stream event holding the reader state (caught up, and
why following stopped). Every stream gets one on connect, after its
catch-up, and one at each change of the state after that. A browser's own
reconnect carries only the last event's id, so the state can't be named in
the URL: it is re-sent on every connect. → `query/application/live_shard.py`
(`follow`)

**Reader state (`reader`).** How `query` follows the shard, in
`/api/shard` and in every *reader event*: `caught_up` (the audit read to
its end), `audit_problem` and `series_problem` (the followers' sticky
problems), `audit_doubt` and `series_doubt` (their *doubts*: "retrying"),
`poller_failure` (a bug in a tick; the answers stay those of
the last good fold). → `query/application/live_shard.py`, [ADR 0045](adr/0045-query-process-and-explain.md)

**`read_series`.** The range read: samples of some series within a time
range. `RetainedSegments.read_series` takes series ids and is lazy (not held
across a write); `TimeSeriesStore.read_series` takes labels, returns a
list and applies the TTL. Reads `.col` blocks through the index, `.seg`
by scanning. Not `latest`. → [ADR 0040](adr/0040-compacted-segments.md), "The read API"

**Record.** The WAL's unit: a header (`CHECKSUM | LEN | LSN | TYPE`, the CRC
seeded with the LSN and type) and a payload of at most 64 KiB. Every file of a shard (`.seg`,
`.col`, catalog, audit) is a sequence of records.
→ [ADR 0002](adr/0002-wal-record-format.md)

**Receipt (`Receipt`).** What a sender reports for one message it sent: the
recipient, the channel, the target and the receiving system's reference. Each is at
most 1,024 bytes. A *delivery* holds 0..n of them.
→ [`delivery.py`](../gregoreo/facts/domain/delivery.py)

**Recorded cause (`Recorded.cause`).** For a recorded *decision*: the LSN
of the sample that decided it; None for every other entry. The decision
itself holds no LSN, so the place and the cause's place live on the
`Recorded` around it. The *trigger* of the decision's *cause*: the
one-cause case of ADR 0067, under its kept code name.
→ [`events.py`](../gregoreo/facts/domain/events.py),
[ADR 0067](adr/0067-facts-form-a-causal-dag.md)

**Refused with its bundle.** Of a *report* without a fault of its own, in a *bundle* that another
one refuses. It is *settled* and not written, and may be sent again in another bundle. The
*refusals* do not name it: they name each report with a fault, or, if none has one, the first with
no *room*.
→ [`port.md`](../gregoreo/facts/docs/port.md),
[ADR 0088](adr/0088-the-port-takes-bundles-and-no-fact-is-accepted-twice.md)

**Refusal (`port.Refusal`, `port.RefusalCode`; of a *bundle* `BundleRefusal`).** What a client of
the *ingest port* is told of a *report* that `ingest` will not accept as sent: its place in the
*frame*, a code and a text. Clients act on the code only. Permanent for a sample or a delivery,
except for a dropped series' id, and for a failed delivery too large for the log, which is accepted
while a *delivery problem* is open; a client does not repeat it. One refusal in a *bundle* refuses
the whole bundle, and may name the LSN of the fact *in force* or of the *newest end*; the bundle's
reports without a fault are *refused with it*. Not a *bad frame*. Inside `ingest` a refused report
is an error with a type of its own, and `refusal_code` gives the code of each: what the log cannot
hold is `LabelTooLong`, `TooManyLabels`, `TimeOutOfRange` or `TooLargeForTheLog` (also the labels of a
series over 61,440 bytes, `MAX_LABELS_BYTES`), and a delivery of
what is not *owed* is `NotOwed`.
→ [`port.md`](../gregoreo/facts/docs/port.md),
[`ingest/application/admission.py`](../gregoreo/ingest/application/admission.py)

**Rejected (`BatchResult.rejected`, `Admitted.rejected`).** The refused samples of
one batch as *admission* leaves them: each sample's index in the batch, from 0, and
the error. Only the name of that list: the act is "refuse", and a sample is
"refused". The *ingest port* makes a *refusal* of each.
A sample whose labels fail *label normalization*, or sent by the id of a dropped
series, is refused before there is a batch, so it is never in this list.
→ [`ingest/application/admission.py`](../gregoreo/ingest/application/admission.py)

**Relation (`"role"`: `"cause"`, `"context"` in today's answers; planned
`"relation"`: `"about"`, `"during"`).** Why an episode's fact is in its
evidence: `"about"` (today `"cause"`), it is about this alert (it names
it, or ends a problem that named it); `"during"` (today `"context"`), it
happened while the alert was open and is about none of them (a scraping
leader change joins every open episode). A property of the pair (fact,
episode), not of the fact: it exists only in an episode's fact list, the
read model the timeline, the debugger and the lanes render, never in the
WAL or the audit. The field and its values are renamed together when
those answers next change, because a *role* is a position of a *cause*
and the old values collide with *cause* and *context*. Not the
decision's `cause` key (`sample`, `defined check`, `dropped series`,
`removed check`), which says what decided, and not a cause's *context*.
→ `query/application/evidence.py`,
[ADR 0045](adr/0045-query-process-and-explain.md),
[ADR 0067](adr/0067-facts-form-a-causal-dag.md)

**Remote write (`remote_write.decode`, `WRITE_PATH`).** Prometheus' protocol
for pushing samples: a protobuf `WriteRequest` in one snappy block (or, as
vmagent may send it, one zstd frame) POSTed to `/api/v1/write`, version
1.0. One of the two ways samples enter the *gateway* over HTTP, beside the
*text format*; Prometheus and vmagent send it unchanged. Decoded by hand, with the
standard library only.
→ [`gateway/adapters/http/`](../gregoreo/gateway/adapters/http/),
[ADR 0033](adr/0033-remote-write-ingestion.md)

**Removed check (`Check.State`'s `removed`).** A check name no version of which
runs. It stays listed, in the
`removed` section, with its whole history, since the audit outlives
retention, and one *defined again* is live again. Not a version that another one
replaced: that is a *change of a check*. The word for it as a cause is
`removed check`. → `query/domain/check_lives.py`, `query/domain/shard_view.py`,
[ADR 0064](adr/0064-a-check-has-no-type-and-a-removed-check-is-removed.md)

**Replay (marble diagram, `static/chart.js`).** On an alert's page, the
button under a marble diagram that reveals its columns (`data-step`) one
at a time, the count, phase and notify rows with their value; a second
click starts again, and under `prefers-reduced-motion` nothing hides.
Not the log's replay (below).

**Replay (`LogReader.replay(start)`, `replay_starts()`, `replayed_to()`).**
The catalog's definitions and drops below `start`, then every event from
`start`, a segment's start. `replay_starts()` lists the starts a start's
replay crosses: H and A locally, every retained one in a full read; the
store replays from the first, and the registry rolls at the others.
`replayed_to()` is where the valid records end (a torn tail not counted),
what `verify` reports. The *log writer* answers the first two as well.
→ [ADR 0042](adr/0042-local-recovery.md)

**Replay demo (planned).** gregoreo's core run under Pyodide in a
reader's browser, from GitHub Pages: it replays a recorded WAL record by
record and renders the explorer with `query`'s renderers, with no
server. Its own entry point beside `main`. Faithful because decisions
read no clock. → [ADR 0060](adr/0060-browser-replay-demo-on-github-pages.md)

**Replay shift (`corpus_compare.shift`).** Moving every timestamp of a
corpus by one constant before it is replayed, so its newest sample lands a
minute before `now`: unshifted, the samples are as old as the collection
and the TTL (and VictoriaMetrics' retention) would drop them. One constant
keeps every delta and delta-of-delta. `now` is the wall clock floored to
the hour, the same for both databases and recorded in the report; a window
that would cross a UTC month's start moves back before it. Not the
anonymization's shift, which moved the committed corpora to a fixed epoch
once. → [ADR 0041](adr/0041-codec-corpus.md)

**Replaces (`Bundle.Report.replaces`, REPLACES).** Of a *report* in a *bundle*: the LSN of the fact
*in force* that it replaces or ends, 0 for none. If another one is in force the report is refused
(`ANOTHER_IN_FORCE`), so a report sent twice undoes nothing. In the log it is the *role* `replaced`
or `defined`.
→ [`port.md`](../gregoreo/facts/docs/port.md),
[ADR 0088](adr/0088-the-port-takes-bundles-and-no-fact-is-accepted-twice.md)

**Reported delivery (`ReportedDelivery`, `ReportedFailure`).** What a sender tells the
store of one *notification*: that it went out, with the *receipts*, or that sending it
failed. `report_delivered` and `report_delivery_failed` take them, write the facts and
return the place and the error of each refused: one that names nothing *owed*, or that no
record can hold. It names no state: `ingest` has it. On the *ingest port* a frame of them is
DELIVERED (`ReportedDelivered`) or DELIVERY_FAILED (`ReportedDeliveryFailed`). `deliver`
reports them, through its port `Reports` (`PortReports`); `ingest` sends nothing itself.
→ [`delivery.py`](../gregoreo/facts/domain/delivery.py), [ADR 0082](adr/0082-delivered-names-its-notifications.md)

**Report (`Bundle.Report`, `ReportedDelivery`, `ReportedFailure`).** What a client sends through the
*ingest port*. It is no *fact* yet: `ingest` writes a fact for it, or refuses it (a *refusal*), or
answers that it is so already. A report has a *number* and a place in its *frame*, a fact has an
*LSN*. The fact written for one is a *reported fact*.
→ [`port.md`](../gregoreo/facts/docs/port.md), `facts/domain/bundle.py`,
[ADR 0088](adr/0088-the-port-takes-bundles-and-no-fact-is-accepted-twice.md)

**Reports (`Reports`, `PortReports`).** `deliver`'s outbound port to `ingest`: `settle` reports
one *frame* of *reported deliveries* or failures in one try, and says whether `ingest` has
*settled* it, whatever it refused. Implemented by `PortReports`, a *stream* on the *ingest port*.
→ [`deliver/application/ports.py`](../gregoreo/deliver/application/ports.py), [ADR 0083](adr/0083-deliver-goes-on-from-what-is-owed.md)

**Reported fact.** A *fact* in the WAL that a client reported, as against one `ingest` derived while
it applied another. Before it is written it is a *report*. It has no *trigger*, only *context*, and
cites nothing of its own record. Samples, deliveries and *bundle facts* come that way today. Planned:
ticks, drops, acknowledgements of alerts.
→ `facts/domain/bundle.py`, [ADR 0087](adr/0087-a-bundle-of-reported-facts-is-one-record.md),
[ADR 0067](adr/0067-facts-form-a-causal-dag.md), [ADR 0079](adr/0079-the-ingest-port-is-a-stream-of-facts.md)

**Retained segments (`RetainedSegments`).** The segments a log holds, oldest
first, the active one last: each one's open file, the form that holds it,
its newest sample time and whether it was read yet, and the reads over
them (`replay`, `read_series`). One object with one owner: the
*log reader* builds it, the writer takes it over and tells it of every
roll, compaction and deletion. Not the *manifest*, which is what the facts
say is retained; a start holds one against the other.
→ `facts/infrastructure/segments.py`

**Retention.** Deleting old data at each roll: closed segments whose newest
sample is past the TTL, oldest first (never the newest closed one), and
over a disk limit the oldest ones regardless. `.col` and `.seg` alike,
each deletion a `RetentionForced` fact before its file goes
(`TimeSeriesStore._forget`). → [ADR 0029](adr/0029-retention-ttl-per-tenant.md), [ADR 0042](adr/0042-local-recovery.md)

**`RetentionForced`.** The fact written before retention deletes a segment,
for every deletion: `reason` `"ttl"` (its newest sample passed the TTL) or
`"max_disk_bytes"` (a disk limit forced it within the TTL). Each names
exactly one segment, the oldest in the manifest, and is audited. Its
dispatch trims the registry's samples written below the segment's end.
The name is older than the TTL reason: once it was written only for forced
deletions. → [ADR 0029](adr/0029-retention-ttl-per-tenant.md), [ADR 0042](adr/0042-local-recovery.md)

**Retire (`retire_segment`).** The last step of a compaction: once its
`SegmentCompacted` is durable, reads switch to the `.col` and the `.seg` is
deleted. → [ADR 0040](adr/0040-compacted-segments.md)

**`RETRY_AFTER_S`.** How long (60 s) after a failed build the same segment
may be tried again, traffic or not. Compaction goes oldest
first, so newer segments wait behind it (head-of-line blocking).
→ [ADR 0040](adr/0040-compacted-segments.md)

**Role (of a cause; `Role`; planned `cause.roles[].role` in answers).** One
position of a *cause*'s tuple, named by its kind's *signature* table,
`(tag, [(role name, required kind)])`: the *trigger* or one *context*
role, such as `defined` (the definition a `CheckRemoved` ends), `replaced` (the one a
`CheckDefined` takes the place of), `tick` or
`awaited_since`. On the wire a role is its
position; answers use its name, never an index. A role is named after
the fact in it, not after a conclusion. In answers a role item may carry
`"beyond_retention": true`, only when true: added by the reader
resolving the LSN, never part of the cause recorded in the WAL. Not the
answers' `"role"` field, which is the *relation*, and not a process's
role (`ingest`, `query`, …).
→ [ADR 0067](adr/0067-facts-form-a-causal-dag.md)

**Roll.** Closing the active segment when it is full and starting a new
one, whose first records are a header and a snapshot. Retention and
compaction run after a roll. → [ADR 0027](adr/0027-snapshot-at-the-start-of-each-segment.md)

**Room (`DefinedChecks.room`, `NO_ROOM`).** What the limits of a shard leave for more: at most
100,000 checks (`MAX_CHECKS`), and 33,554,432 bytes of all their definitions (`MAX_DEFINITIONS_BYTES`).
Asked of the state that a *bundle* would leave, and never on replay. `NO_ROOM` also refuses a bundle that
brings too many *pairs*, which is a limit of the bundle and not of the shard. Not whether the bundle fits one
record of the log (`Log.fits`).
→ `ingest/domain/defined_checks.py`,
[ADR 0086](adr/0086-a-checks-removal-is-a-fact-that-cites-its-definition.md),
[ADR 0088](adr/0088-the-port-takes-bundles-and-no-fact-is-accepted-twice.md),
[ADR 0089](adr/0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md)

**Root fact.** A *fact* whose *signature* is empty: it names no cause. A
sample is one. Which kinds are roots is not a closed list; each kind
declares its signatures, empty ones included.
→ [ADR 0067](adr/0067-facts-form-a-causal-dag.md)

**Sample conflict (`SampleConflict`).** A sample at a time its series
holds a sample at, with another value: refused, naming both, never
written. The same time and the same value (bit for bit) is a duplicate
instead, accepted and written nowhere.
→ [ADR 0033](adr/0033-remote-write-ingestion.md),
[`facts/domain/series.py`](../gregoreo/facts/domain/series.py)

**Samples per series per segment (`samples_per_series`, `measured_samples_per_series`, `full_measured_samples_per_series`).**
How many samples one series has in one segment, and so the most one of its
`.col` blocks can hold (at most `MAX_BLOCK_SAMPLES`). It is what decides a
block's per-block overhead: the first, undeltaed timestamp and value and
the zstd frame are paid once per block. It depends on how many series share
a segment: 641 series in a 64 MiB segment get about 4,000 each, 100,000
series about 26. The corpus comparison sweeps it by segment size (targets
26, 64, 512, 4096; `segment_size_for`) and reports the measured average,
never the target, as the figure: over the full segments (every one but the
last, which the corpus' end cuts short) and over all of them. → [ADR 0041](adr/0041-codec-corpus.md),
[ADR 0040](adr/0040-compacted-segments.md)

**Scraper replica.** One member of a *scraping cluster*, named by the
replica label (`__replica__` by default), which gregoreo strips before
storing. "Replica" where the context is clear. Not a *node* of gregoreo.
→ [ADR 0034](adr/0034-ha-pairs-a-leader-per-cluster.md), [ADR 0073](adr/0073-scraping-clusters-not-ha-pairs.md)

**Scrapers' config (`ScrapersConfig`, `ScrapersConfigApplied`; the `scrapers`
key of `shard.json`).** Which labels name the *scraping cluster* and the
*scraper replica*, and how long a *scraping leader* may be silent before
another replica takes over. Every change of it is a fact. With none, every
sample passes as it is. → [ADR 0034](adr/0034-ha-pairs-a-leader-per-cluster.md), [ADR 0073](adr/0073-scraping-clusters-not-ha-pairs.md)

**Scraping cluster.** Two or more scrapers sending the same targets, named by
the cluster label (`gregoreo_cluster` by default), which stays on the series.
gregoreo keeps the samples of one *scraper replica*, the *scraping leader*,
and drops the others' (answered 204). Not gregoreo's own high availability:
"HA" alone is left for that, and it does not exist yet.
→ [ADR 0034](adr/0034-ha-pairs-a-leader-per-cluster.md), [ADR 0073](adr/0073-scraping-clusters-not-ha-pairs.md)

**Scraping leader (`ScrapingLeaders`, `ScrapingLeaderChanged`).** The one
*scraper replica* of a *scraping cluster* whose samples are kept now. State,
not a label; every change is a `ScrapingLeaderChanged` fact, decided from
sample timestamps (another replica takes over after the leader is silent for
`failover_timeout_ms`). → [ADR 0034](adr/0034-ha-pairs-a-leader-per-cluster.md), [ADR 0073](adr/0073-scraping-clusters-not-ha-pairs.md)

**Scratchpad (`CheckScratchpad`, `RecordScratchpad`, `ScrapingScratchpad`).**
Tentative decisions for the record about to be written, kept on the side
and dropped after it: the aggregate it was made from is left as it was,
and changes only in `apply`, once the record is durable. A scratchpad
lives for one batch of samples and keeps an overlay of only what the
batch touched; reads fall through to its aggregate, and discarding the
scratchpad discards the overlay. Each one's `undo` takes back the last
unit, once, for a sample the log then refuses. A check's
(`CheckScratchpad`, made by `Check.scratchpad()`) holds its phase and
alert decisions: the states of the series it sampled, their groups'
firing counts and the series it defined; `decide` returns the
*tentative decisions* of one sample, `define` adds a series defined
earlier in the batch, and it decides through the check's one pure step
(`Check._decide`), the same step `apply` uses. The registry's
(`RecordScratchpad`, made by `SeriesRegistry.scratchpad()`) holds
definitions and duplicates (`record`), the check's precedent. The
scraping leader's (`ScrapingScratchpad`, made by `ScrapingLeaders.scratchpad()`)
holds the leaders' elections and `last_seen` moves (`decide`). "Batch"
stays the word for the samples one request carries.
→ [ADR 0066](adr/0066-names-in-the-code-are-the-glossarys-terms.md),
[`checks/scratchpad.py`](../gregoreo/facts/domain/checks/scratchpad.py),
[`ingest/domain/registry.py`](../gregoreo/ingest/domain/registry.py),
[`facts/domain/scraping.py`](../gregoreo/facts/domain/scraping.py)

**Second look (`SecondLook`, `judge`, `TRANSITIONS`).** The machine both
`query` followers judge each poll with: FOLLOWING, DOUBTING (a *doubt*)
and STOPPED (a `problem`), its edges in one table, a look from STOPPED
refused (`IllegalLook`). Damage is believed on the second look at the
same place; an OSError is never believed; another log, rewritten bytes
or a shorter file is believed at once.
→ `facts/infrastructure/second_look.py`, [ADR 0045](adr/0045-query-process-and-explain.md)

**Seal (`seal_compaction`).** A check before a compaction commits: the `.col`
ends in `COL_END`, the hash it carries matches what the log wrote and
what the builder computed, and the chain hash in its header is the one the
manifest lists for the segment (ADR 0042: the builder may be the first
reader of a segment a start never read). A check only; the records were
already synced as they were appended. → [ADR 0040](adr/0040-compacted-segments.md)

**`.seg`.** A segment as WAL records, `wal/<start:020d>.seg`. The hot tail
is always `.seg`; older segments become `.col`.
→ [ADR 0025](adr/0025-segments-and-series-catalog.md)

**Settled (`Acknowledged.up_to`, `Accepted.up_to`, `Refused.up_to`).** Of a *report*: durable in the
WAL, or needing no write, or *refused*, alone or *with its bundle*. It never has to be sent again.
What is settled of a *stream* is always a prefix of it. A request at the *gateway* is settled when
all its samples are (*unsettled*).
→ [`port.md`](../gregoreo/facts/docs/port.md)

**Severity (of a check, planned).** What a check's alert does beyond
being recorded, declared for every check with no default: one of
`critical` > `warning` > `info` > `silent`. A `silent` check writes
`AlertChanged` and never notifies: the severity of a check that exists
only to be read by another (*`all_firing`*, *`any_firing`*). It is
outside the check's identity (not in the hashed definition), loaded from
the config as a fact of the log, and never inferred from references. Its
design, with routing, has its own ADR to come; the check language
standard covers detection only.
→ [gregoreo/facts/docs/check-language.md](../gregoreo/facts/docs/check-language.md), Appendix A.19;
[ADR 0057](adr/0057-the-check-language-standard.md)

**Segment.** A piece of the log, from a start LSN to the next segment's start,
deleted whole. Stored as a `.seg` or, once compacted, a `.col`; the same
records either way. → [ADR 0025](adr/0025-segments-and-series-catalog.md)

**`SegmentCompacted`.** The fact that commits a compaction: segment
`[start, end)` now lives as the `.col` with this physical hash and `size`
(its bytes, which the manifest records). Synced and
audited (audit kind 12) before the `.seg` is deleted; at recovery it
decides which form holds. → [ADR 0040](adr/0040-compacted-segments.md)

**Series cache (`SeriesCache`, `LogFollower`).** `query`'s long-lived
copy of the WAL's series for charts: the hot tail always in memory
(`hot_bytes`, outside the budget), older segments in an LRU bounded by
`--cache-bytes` (`cold_bytes`), followed by a `LogFollower` at O(new
records) per poll. Answers exactly what a fresh read (`LogSeries`) of the
same files answers. The fold of the log's changes into the state it
holds is `query/application/series_state.py`. → `query/application/series_cache.py`,
`query/infrastructure/series_follower.py`, [ADR 0045](adr/0045-query-process-and-explain.md)

**Series id (`SeriesId`).** A series' number, given once by its definition
(`SeriesDefined`); samples carry it instead of their labels. Never reused,
not even after a drop. → [ADR 0004](adr/0004-series-definitions-and-ids.md)

**Series phase change (`SeriesPhaseChanged`).** A *decision*: one series
of a check took one *phase edge* of its lifecycle, from `from_phase` to
`to_phase`, with the *window* the edge records and its `cause` (a sample,
or a dropped series). Its `edge` is looked up in the *transition table*,
and a pair the table lacks, or a window the edge cannot have, is refused.
One class for every edge, so the phase between two of them is constant.
→ [`checks/decisions.py`](../gregoreo/facts/domain/checks/decisions.py)

**`SeriesRegistry`.** The aggregate of all series and their in-memory
samples, the hot tail's and each series' newest (eviction by position):
`record` decides which events a command produces, `apply` is the only
place state changes, live and at recovery alike.
→ [ADR 0004](adr/0004-series-definitions-and-ids.md), [ADR 0042](adr/0042-local-recovery.md)

**Series phase (`SeriesPhase`; `ok`, `pending`, `firing`, `resolving`).**
Where one series of a check stands in the *series phase machine*:
`ok`, `pending` (above the threshold, waiting out its debounce), `firing`,
`resolving` (back under it, waiting out its resolve debounce). The strips
draw it: `ok` green and `firing` red, filled; `pending` and `resolving`
hatched in their destination's hue (on its way to `firing`, to `ok`).
Spelled lowercase everywhere a reader reads it; the marble notation's
codes (`OK`, `PEND`, `FIRE`, `RESOLV`) are shown only in a diagram's
legend, beside their words. The finite state of the series phase machine; its
moves are the *transition table*'s (`TRANSITIONS`). Outward, as its
alert sees it, a series only fires or does not: `SeriesState.firing` is
true in `firing` and `resolving`, false in `ok` and `pending`; anything
else about a series is asked of its phase.
→ [`checks/series_phase_machine.py`](../gregoreo/facts/domain/checks/series_phase_machine.py), [ADR 0061](adr/0061-one-word-per-state-one-colour-per-word.md),
[`checks/phases.py`](../gregoreo/facts/domain/checks/phases.py)

**Series phase machine (`SeriesPhaseMachine`).** The extended finite
state machine (eFSM) one series of a check runs: the *series phase* is its
finite state, the *series state*'s window and last seen time its extended
variables, the threshold, the debounces and `max_gap` its guards, and the
*transition table* (`TRANSITIONS`) the one place its transitions live. A
value of its four guards: `evaluate(state, sample)` moves a series state
by one sample and asks the table for the move, `edge(before, after)` names
the *phase edge* a sample took, `window(edge, before, after, now)` gives
the *window* the edge records. A *check* runs one over each of its series;
it holds no series of its own.
→ [ADR 0066](adr/0066-names-in-the-code-are-the-glossarys-terms.md),
[`checks/series_phase_machine.py`](../gregoreo/facts/domain/checks/series_phase_machine.py)

**Series state (`SeriesState`, one of `SeriesState.Variant`).** One
series' place in the *series phase machine*, one variant per *series phase*, each
holding only what its phase has: `SeriesState.OK` (`last_seen`, none before
the first sample), `SeriesState.Pending` and `SeriesState.Resolving` (the
phase's `window`, `since` and `count`, and `last_seen`), `SeriesState.Firing`
(`last_seen`). `last_seen` is the time of the series' last sample, for
`max_gap`. Each variant names its `phase` and whether it is `firing`. What a
check's snapshot section holds per series, in its own 23-byte codec
(`SeriesState.encode`, `SeriesState.decode`).
→ [`checks/series_state.py`](../gregoreo/facts/domain/checks/series_state.py)

**Serve loop (`serve`).** The whole of `ingest` once it has
started, on its one thread: one *frame* of each client that has sent one, read,
written, checked and acknowledged, then one step of the *Compactor*, and again.
A signal ends it after the round in hand; a log failure ends the process there
(*fail-stop*).
→ [ADR 0072](adr/0072-ingest-has-one-thread.md), [`serving.py`](../gregoreo/ingest/adapters/port/serving.py)

**Shard.** One WAL and its one writer, `ingest`: the unit that orders
facts. It has one config, one TTL and one clock: a data directory and the
config repo that goes with it. One `ingest` per shard; two retention
policies mean two shards. It is also the namespace of check names: a
check's name is unique within its shard. Every page of the shard explorer
is one shard's. → [ADR 0074](adr/0074-shard-not-tenant.md),
[ADR 0032](adr/0032-serve-and-query-are-separate-processes.md),
[ADR 0026](adr/0026-config-from-the-repo-identity-and-config-applied.md),
[ADR 0029](adr/0029-retention-ttl-per-tenant.md)

**Shard id (planned).** A shard's number in a cluster: its StatefulSet
ordinal. Resolved to an address through the StatefulSet's headless
Service, with no central index. Part of every fact's *provenance* on an
*aggregating shard*. → [ADR 0020](adr/0020-sharding-kubernetes-native-operator.md)

**Shard time (planned).** How far a shard's clock has reached, by facts
only: data time moves with a *watermark*, wall time with a *wall-clock
tick*; a sample moves neither. Its rise (time advance) is how an operator
learns that time passed with no data. → [gregoreo/facts/docs/check-language.md](../gregoreo/facts/docs/check-language.md), Section 5.3

**Shard timeline.** The status page's list of facts that belong to no one
check or alert: scraping leader changes, delivery failed and restored, drops,
retention, compaction, and changes of the scrapers' config. A check's facts
are on its own page; an episode's in its *episode timeline*. The newest
page of it is on the status page; `/timeline?before=LSN`, its own page,
lists it from below an LSN down (`timeline_html.timeline_from`), where a
failing delivery's banner links once its row left the status page
(`page_parts.timeline_place`), and an alert's who knows card always (a
permalink: the log below an LSN never changes).
→ `query/application/fragments.py`

**`ShardView`.** The shard as its audit tells it: checks by name (live,
quarantined, removed; their lives are folded by `CheckLives`), alert *episodes*, deliveries, problems (through
`Problems` itself) and the shard timeline, each entry with its position in
`audit.log`. A pure fold of the audit entries applied so far: no clock, no
file, no store, so a view followed live and one folded at a restart are
equal. Derived and rebuilt at every start of `query`.
→ `query/domain/shard_view.py`, [ADR 0045](adr/0045-query-process-and-explain.md)

**Stale older page.** An older page of the shard timeline
(`/fragments/timeline?before=N`) whose `before` (carried as `data-before`)
is no longer what the page's "older facts" button asks for: new rows
trimmed the live list while it was in flight. The page drops it.
→ `query/application/fragments.py` (`timeline_page`), `query/adapters/http/static/shard.js`

**Signature (of a cause; `Signature` for checks' definitions and removals;
elsewhere today `Cause`, `closed_by`, the answers' string
`cause` key; planned `cause.signature`).** One shape a fact kind's
*cause* may take: a tag with an explicit code and a fixed list of
*roles*, each with the kind of fact it requires. A kind declares a
closed list of them in one table, which sits on its state machine's
transition rows; a fact carries exactly one tag, and the tag fixes the
count, and whether the first role is a *trigger*. The `Cause` enum
(`Cause.SAMPLE`, `Cause.SERIES_DROPPED`) and `closed_by` are today's
signature tags, under their kept code names; the answers' string
`cause` key carries the tag until those answers next change, when it
becomes `cause.signature`. The page reads "closed by <signature>" from
it either way.
→ [ADR 0067](adr/0067-facts-form-a-causal-dag.md)

**Single writer.** `ingest` is the only process that writes the WAL (through
its *log writer*), a permanent invariant: no second writer is ever added, and under replication
each node's `ingest` writes its own WAL
([amendment of 2026-12-22](adr/0032-serve-and-query-are-separate-processes.md#amendment-2026-12-22-the-single-writer-is-a-permanent-invariant)). The
others (`compact`, `deliver`, `audit`, a cold-storage adapter; planned) report
what has already happened to them as events. `ingest` accepts each as a fact
or refuses it, checked against the log, as it does with samples. Events
are idempotent by key. → [ADR 0032](adr/0032-serve-and-query-are-separate-processes.md#amendment-2026-12-13-ingest-is-the-single-writer-and-the-other-processes-report-events-to-it-planned)

**Skim (`compacted.skim`).** Reading a `.col` for what deleting its segment
needs, without decoding a block: the definitions and drops from
`COL_RECORDS` and `COL_FRAME`, for the catalog check, on a `.col` this
process read (one a local start skipped is deleted unread). It
checks the file (the physical hash included) but not the blocks, so not
the chain hash. Not `expand`, which rebuilds every record.
→ [ADR 0040](adr/0040-compacted-segments.md), "Retention deletes a `.col`
without decoding a block"

**Slice (compaction).** One step's share of a `.col`'s records (at most
256 KiB), appended between two frames, so none waits behind a whole
segment's writes. → [ADR 0040](adr/0040-compacted-segments.md)

**Snapshot.** The store's derived state, written at the start of every
segment: check states, the notifications *owed*, each
series' newest time and newest sample, the *scrapers' config*, the scraping leaders, open
problems, the manifest of closed segments, the *newest end* and the *definitions in force*
(codec version 11).
`TimeSeriesStore.snapshot(lsn)` takes one, for a roll to write. A restart
restores checks from the newest one and replays the hot tail; no other
sample is in it. → [ADR 0027](adr/0027-snapshot-at-the-start-of-each-segment.md),
[ADR 0042](adr/0042-local-recovery.md)

**Snapshot section.** One check identity's part of a snapshot: the bytes of
its state, from its type's codec. A check with a section is restored from
it. One in force without a section, and with no quarantine that says why, is damage.
→ [ADR 0027](adr/0027-snapshot-at-the-start-of-each-segment.md),
[`snapshot.py`](../gregoreo/facts/domain/snapshot.py)

**Source form (of a check definition, planned).** What the config
compiler's front end hands on: a JSON text whose value is a definition,
with nothing left out, in any spelling. The compiler changes spelling
only (whitespace, the order of members, the token of a float, string
escapes) to make the canonical bytes; it never repairs a value.
→ [gregoreo/facts/docs/check-language.md](../gregoreo/facts/docs/check-language.md), Section 7.6;
[ADR 0057](adr/0057-the-check-language-standard.md)

**Staleness (`stale_after`, planned).** In continuous aggregation across
series, the data-time silence after which a series drops out of an
aggregate: when the shard's data time minus the series' last sample
exceeds it. A parameter each check states, not an implicit lookback; the
drop is processed as shard time advances, so it replays the same, and the
evidence names it. → [ADR 0044](adr/0044-the-check-language-and-the-config-compiler.md)

**State of `ingest` (`StateOfIngest`; `Known`, `Unknown`).** What the *gateway* can say of
`ingest` when asked: its open *problems*, what is *owed*, for how long the oldest has
been the same (`Known.waited`) and whether it is *overdue* (`Known.overdue`), as told up to the
*acknowledgement* of a frame sent for the question, or the reason why it is not known. Not
kept from an earlier frame. → [ADR 0080](adr/0080-the-gateway.md)

**Status board.** What the explorer's pages are: each answers one question
at first glance (the status page: is anything wrong, and does anyone know?;
a check's: how is it behaving?; an alert's: why, and who knows?), problems
first with their impact, every state a colour, an icon and a word, every
time with its clock. → `query/application/fragments.py`, `query/application/pages.py`,
`query/application/alert_page.py`,
[ADR 0045](adr/0045-query-process-and-explain.md)

**Status card (`alert_cards.status`, `data-card="status"`).** The alert page's
card of the episode's state, as the h1's badges say it, one of its three
cards (why, status, who knows). Headed "current status" while the episode
is open (how long it has fired so far), and "status" once it is closed
(when, how long it lasted, and the closing's evidence line): its state
will not change again.
→ `query/application/alert_cards.py`

**Status page (`fragments.status_page`).** (named Shard page until
2026-12-15) The explorer's page: open alerts, problems, checks by section,
the timeline. Server-rendered HTML; its
sections carry stable ids, and a `delta` event re-sends only the sections
its entries can change (`delta_fragments`), swapped by htmx out of band,
new timeline rows prepended (the first ones bring the whole section, in the place of
"no facts"). The live timeline holds the newest
`PAGE_ROWS` (50) rows; a delta deletes, by id (`f-<lsn>-<index>`), the rows it pushes
out. Rendered at a position its stream starts from (`/events?after=`); its
own script (`static/shard.js`) moves that URL to each event's id. The
header counts the open problems, and a *delivery overdue* as one more.
→ `query/application/fragments.py`

**Stored definition (`CheckDefined.definition`).** The definition that a `CheckDefined` holds,
in the WAL, a snapshot or the audit: bytes in their canonical spelling, of whatever *evaluation
semantics number*. Of the number implemented it is a *canonical definition*, which `check_of`
accepts; of another it is a *definition of other semantics*. `query` keeps its keys and values,
parsed (`ParsedDefinition`), and not the bytes.
→ [`facts/docs/formats.md`](../gregoreo/facts/docs/formats.md#the-stored-definition),
`query/application/definitions.py`, [ADR 0085](adr/0085-a-checks-definition-is-a-fact.md)

**Stored form (`encode_stored`, `decode_stored`).** A `CheckDefined` as the audit and a snapshot hold
it: its *signature*, its time, the LSN of the definition it replaced, if any, and its *stored
definition*. In the log the fact is in the record of a *bundle*, and cites by a distance.
→ [`facts/docs/formats.md`](../gregoreo/facts/docs/formats.md#a-definition-in-the-audit-and-in-a-snapshot),
`facts/infrastructure/bundle_codec.py`, [ADR 0087](adr/0087-a-bundle-of-reported-facts-is-one-record.md)

**Stream (of the check language, planned).** What an operator produces:
updates `(key, time, value or none)`, with a key schema and a *clock*.
Not the `.col` *stream* below, which is a storage term.
→ [gregoreo/facts/docs/check-language.md](../gregoreo/facts/docs/check-language.md), Section 4.5

**Stream (`COL_RECORDS`, `COL_FRAME`).** The `.col`'s non-sample parts, each
one zstd frame cut into `COL_RECORD_TARGET`-sized records: RECORDS holds
every record that isn't samples, FRAME says how to interleave them with
samples to rebuild the segment. → [ADR 0040](adr/0040-compacted-segments.md)

**Stream (of the port, `Stream`; `port.StreamEnded` ends one).** The *reports* of one connection to
the *ingest port*, in the order sent. It ends with the connection and is never resumed; *series ids*
and replica numbers told in it hold until it ends. No order holds between two streams. The
*gateway*'s side of one is `IngestStream.Stream`.
→ [`port.md`](../gregoreo/facts/docs/port.md),
[`ingest/application/stream.py`](../gregoreo/ingest/application/stream.py),
[`ingest_stream.py`](../gregoreo/gateway/application/ingest_stream.py)

**Stretched plot (`svg_parts.stretched`, `svg_parts.share`).** The inner SVG
of a chart or a time strip: the layout's viewBox drawn across the whole
picture, `preserveAspectRatio="none"`, its strokes non-scaling. It holds
what lies on the data's axes (rects, lines, the series); every word, icon
and dot, and whatever is hatched, is in the outer SVG, at the page's size,
its x a share (%) of the width (an icon's plus an offset in px, so its
centre stays on its fact). A wider screen draws the picture wider, never
taller. → `query/application/svg_parts.py`,
[gotcha](../gregoreo/query/docs/gotchas.md#an-svg-with-a-viewbox-scales-its-text-with-the-screen)

**Succession (`Succession`).** The rule that each new *scraping leader*
names its true predecessor, and that each snapshot says what the log before
it came to. Every reading of the log holds it to that: a
`ScrapingLeaderChanged` whose `previous` was not leading at that LSN, one to
the replica that leads already, or a later snapshot with other leaders
or other *definitions in force* or another *newest end* than the log gives, is
corruption. Whether a fact of a check was allowed is not its question, but that of
*defined checks*. → [ADR 0034](adr/0034-ha-pairs-a-leader-per-cluster.md),
[ADR 0085](adr/0085-a-checks-definition-is-a-fact.md)

**Table of ids (`IngestStream.Stream.ids`, `MAX_KNOWN`).** The *gateway*'s map from a series'
labels, as the sender gave them, to the *series id* and replica number `ingest` told. One
series spelled in two ways has two entries. It ends with the *stream*, holds at most
`MAX_KNOWN` entries and is cleared when full. → [ADR 0080](adr/0080-the-gateway.md)

**Tentative decision.** A *decision* a check's *scratchpad* returns for a sample
not yet durable, so it can be written in the same record as its sample.
After the record is durable, `apply` decides the same one again and
changes the check, and the *decision ledger* holds the two to each other;
a refused sample's tentative decisions are taken back with `undo`, and a
discarded scratchpad leaves nothing behind. *Deciding* asks each check for them.
→ [`checks/scratchpad.py`](../gregoreo/facts/domain/checks/scratchpad.py)

**Test seam.** A documented public hook nothing in `gregoreo/` calls, which
a test needs to drive or observe behaviour deterministically, since tests
use public names only:
`MemoryMedium.crash`, `tear`, `fail_after`, `failure_pending`, `content`
and `replace` (with `TORN`, a torn record; the crash model's), `LiveShard.followers`, `LiveShard.parked`,
`SeriesCache.hot_bytes`, `TimeSeriesStore.held`, and `LogReader`'s
`keeps_segs`, a flag only tests set. Documented where it is
defined, and kept by an entry in the *dead-code whitelist* unless
`gregoreo/` uses the same name elsewhere. Not a value a test reads as its
expectation, which the test holds itself. Not an *injected option* either,
which gregoreo itself runs through. →
[ADR 0070](adr/0070-tests-use-public-api-only.md),
[ADR 0069](adr/0069-dead-code-is-a-gate.md),
[ADR 0024](adr/0024-tested-like-sqlite.md)

**Text format (`text_format.parse`).** Prometheus' lines of
`name{label="value"} value [timestamp]`, POSTed to `/api/v1/import/prometheus`. The
*gateway* reads it as Prometheus does, but for the differences ADR 0080 lists, and refuses a
bad line by its number.
→ [ADR 0080](adr/0080-the-gateway.md), [ADR 0015](adr/0015-http-ingestion-prometheus-text.md)

**Tier, tiered retention (planned).** A tier is one resolution of
aggregates (for example 5 min or 1 h) that `downsample` writes and `query`
reads: derived files, rebuilt from the raw segments while those exist.
Tiered retention is a per-shard option, not the default: raw data kept
for a replay window of N days, the tiers longer. Past the window what is
lost is replaying old samples through other rules; the audit log still
holds every past decision. → [ADR 0019](adr/0019-retention-wal-truth-within-retention-history-to-plugins.md#amendment-2026-12-13-downsampling-is-derived-data-on-the-read-side)

**Time strip (`strips.episode_strip`).** An episode's lanes
under its chart, on the chart's data-time axis: state (ok green, firing red,
quarantined yellow; pending and resolving hatched once their facts exist), and
events, each the sprite's icon for its kind (*placed* ones over a dashed
tick). No legend: each segment and each event icon is an image of its own
(`role="img"`) whose title names its state or its fact. A check's
*history strip* is by LSN instead. Never colour alone: every segment carries a title with
its state, its LSN and its clock, and a word or a glyph where one fits; a
narrower segment, and every row strip's column, says its state in its title
(a row strip's also in its height). → `query/application/strips.py`,
`query/application/row_strips.py`

**Time-lapse (test).** A scenario test that drives a store through
simulated days on a fake clock (scrapes, rolls, compactions, retention,
drops, restarts), checking it at every simulated hour against a trivially
simple model and against a twin that keeps every `.seg`. `TimeLapse`, with
fixed scripts and drawn ones; `_CompactorLapse` runs the same with its
compactions stepped by a `Compactor`. Every restart is a local start, compared at
once with a full-read start on a copy of the medium, and the held samples are
checked against their bound every hour; `verify_log` runs at the end.
→ [ADR 0024](adr/0024-tested-like-sqlite.md), [ADR 0042](adr/0042-local-recovery.md),
[`tests/test_compaction_store.py`](../tests/test_compaction_store.py)

**`TIMEOUT_S`.** How long (600 s) a build may run before its process is
killed and the job given up; the segment stays a `.seg` and is retried
after `RETRY_AFTER_S`. → [ADR 0040](adr/0040-compacted-segments.md)

**Too old (`TooOld`).** A sample older than its shard's TTL: refused at
admission, since retention would delete it right away.
→ [ADR 0029](adr/0029-retention-ttl-per-tenant.md),
[`facts/domain/series.py`](../gregoreo/facts/domain/series.py)

**Told (`Deliverer.Event.TOLD`).** Of a *notification*: the *notification sink* took it. Not yet
*delivered*, which is a fact that `ingest` writes once `deliver` has reported it.
→ [`deliver/application/deliverer.py`](../gregoreo/deliver/application/deliverer.py)

**Torn tail vs corruption.** A torn tail is a last record cut short by a
crash mid-write: recovery cuts it off, since it was never acknowledged.
Anything else that doesn't read as valid records is corruption: recovery
refuses (`WALCorrupted`, exit 65) and changes nothing.
→ [ADR 0003](adr/0003-sync-every-record-and-torn-tail-recovery.md)

**Transition table (`phases.TRANSITIONS`, `edge_of`).** The one place the
series phase machine's rule lives: 13 rows keyed (before, after, cause),
10 caused by a sample and 3 by a dropped series, each naming its *phase
edge*. `edge_of(before, after, cause)` looks a move up and raises an
*illegal transition* for anything else. `SampleEdge` is the type of the
seven edges of the sample rows (every edge but `DROPPED`), what `edge_of`
returns for the default cause. Not the *second look*'s
`TRANSITIONS`, the follower machine's own table in `query`.
→ [`checks/phases.py`](../gregoreo/facts/domain/checks/phases.py)

**Trigger (of a cause).** The first *role* of a derived fact's *cause*:
the fact whose application produced the effect, always in the same
record as it. A *reported fact* has
none: it is itself the fact applied. Its encoding is `BACK` (u16), and
`Recorded.cause` is its LSN, both under their kept names. Not
compaction's trigger (a batch's end, a job's end or `ingest`'s start,
when the compactor looks for a segment to build). → [ADR 0067](adr/0067-facts-form-a-causal-dag.md)

**TTL (`Retention.ttl_ms`).** How long a shard keeps its data, 15 days by
default (`"retention"` in `shard.json`). Samples older than the wall clock
minus the TTL are refused at ingestion, skipped by reads, and deleted with
their segments at a roll. → [ADR 0029](adr/0029-retention-ttl-per-tenant.md)

**Unfinished segment (`OpenLog.unfinished`).** The newest segment when its
snapshot has no end (`SNAPSHOT_END`): a roll, or the log's creation, was cut
short in it, so it holds no event. A reader sets it aside, and a start deletes
it. Its name still says where the segment before it must end; one that ends
elsewhere is a log that lost data, and is refused. Not a *torn tail*, which is
one record cut short. → [ADR 0027](adr/0027-snapshot-at-the-start-of-each-segment.md),
[ADR 0078](adr/0078-a-log-that-lost-data-is-refused.md)

**Unread segment (`RetainedSegments.is_unread`, `file`).** A retained segment a
local start opened but didn't read (older than the hot tail). Its first
reader (`read_series`, `replay` below the hot tail) recovers it strictly
and checks its frames, CRCs and header; its physical hash and chain are
`verify`'s. Retention deletes one unread. → [ADR 0042](adr/0042-local-recovery.md)

**Unsettled (`ingest_stream.Unsettled`).** Of a request at the *gateway*: some of its samples
may not be written, as the *stream* ended or was silent before all were *settled*, or a
series in use was dropped. The sender sends the whole request again, which writes nothing
twice. Not *refused*, and not *blamed*. → [ADR 0080](adr/0080-the-gateway.md)

**Verify (`gregoreo verify`, `verify_log`, `VerifyReport`).** The full check
a local start skips: `python -m gregoreo verify --data DIR`
reads every retained segment as a full read, then the hot tail as a *local start* does, read-only,
beside `ingest`.
Its code is the read-only tool `gregoreo/verify/`.
`verify_log(medium)` returns `VerifyReport(segments, start, end, …)` or raises `WALCorrupted` naming the segment and the
check. A segment that goes after the pass opened it (`LogReader.gone`) is
accepted when the manifest, read again, says a fact deleted or retired
it, without reading again; a pass the log moved under in another way is
read again (at most 3), and `LogKeptMoving` after that. The checks'
*snapshot sections* are restored too, by the definitions in the log. Exits 0, 65 (a mismatch), 75 (the
log kept changing under it: run it again), 2 (bad arguments, an
unreadable segment, no log), 70 (another disk error), 1 (a bug). → [ADR 0042](adr/0042-local-recovery.md), "`gregoreo verify`"

**WAL (write-ahead log).** The log of every record, synced before anything
is acknowledged: the single source of truth. Everything else (checks,
snapshots, the catalog, the audit, `.col` files) is derived from it or is
it in another form. Today the segments in `wal/`.
→ [ADR 0001](adr/0001-wal-is-the-source-of-truth.md)

**Warm-up.** What a *plain projection* is given as it comes to a store: the events of the *hot
tail*. Of plain projections only. A check has none: it judges from its definition on (see *life*).
→ [ADR 0042](adr/0042-local-recovery.md),
[ADR 0089](adr/0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md)

**Wall-clock tick (`WallClockTicked`, planned).** A fact in the log that says "the wall clock
read T", reported to `ingest` by `deliver`, for example every 10 s per
shard. The wall clock may decide only which facts are written to the
log (a sample admitted at the gate, a TTL `SeriesDropped`, a tick); no
decision computed from the log reads a clock, and a check sees wall time
only as a fact's content. Today `ingest` still decides TTL drops itself
at a roll, and such a drop can resolve a firing alert
(`Cause.SERIES_DROPPED`): a temporary exception. The target is `compact`
deciding them and reporting them, so the wall clock lives only in the
edge processes. Escalation ("nobody
acknowledged in 15 min") is a check over delivery facts timed by these
ticks, never by a timer, so it replays and backtests like any decision.
Not the *watermark*: a tick measures how much time has passed for people,
the watermark how much data has arrived; a silent shard still gets
ticks. A tick is a data event (`DATA_EVENTS`), not audited: an effect
it triggers carries its time T in its own audit entry.
→ [ADR 0044](adr/0044-the-check-language-and-the-config-compiler.md), "Decision 5: wall-clock ticks";
[ADR 0067](adr/0067-facts-form-a-causal-dag.md)

**Watermark (planned).** A fact in the log that says a shard's data time
has reached T, so no samples older than T minus the allowed lateness are
expected. It is how gregoreo can tell that data time passed with no
samples arriving, which `absent` and late samples depend on. It decides
that a series is absent while the shard's data time moves on; a wholly
silent shard moves no data time, so noticing it needs *wall-clock ticks*.
Deterministic, because it is in the WAL: a replay sees time advance at
the same records live did. Not the *wall-clock tick*: the watermark
measures how much data has arrived, a tick how much time has passed for
people (escalation). Today there is none: samples must arrive in strict
order per series (vmagent with `-remoteWrite.queues=1`). Its own ADR is
planned. → [ADR 0044](adr/0044-the-check-language-and-the-config-compiler.md), "Decision 4: the watermark"

**Window (`Window`).** A running debounce window of a pending or resolving
series: `since`, the data time of its first sample, and `count`, the samples
in it, at least 1 (a window opens with its first sample, so an empty one is
refused). ok and firing have none. See *debounce*.
→ [`checks/phases.py`](../gregoreo/facts/domain/checks/phases.py)

**Window (of an operator, planned).** The points an operator keeps per
key: the last `n` samples, or the points of the last `d` of data time
(at most `max_samples` of them, so the state bound is known at load). The
same two forms as a debounce, whose window is `Window` in the code.
→ [gregoreo/facts/docs/check-language.md](../gregoreo/facts/docs/check-language.md), Section 5.5

**Window rule (`phases.check_window`).** Which *window* a *phase edge*
records: none only for a `DROPPED` out of firing, every other edge one;
an edge that opens a window (`PENDING_ENTERED`, `RESOLVING_ENTERED`,
`WINDOW_RESTARTED`) with a count of 1. Next to `edge_of`, the other half
of what makes a phase change possible; `SeriesPhaseChanged` and
`PhaseEntry` both call it, so the rule lives in one place. The side that
produces a sample edge's window is `SeriesPhaseMachine.window`.
→ [`checks/phases.py`](../gregoreo/facts/domain/checks/phases.py)

**Wire primitives (`wire`).** The log's one string format (u16 length,
UTF-8: `encode_str`, `decode_str`), its one labels format (`encode_labels`,
`decode_labels`) and the codes of the entries in an EVENTS record
(`EntryType`). A leaf module every codec imports, so the log's codec and the
decision codec do not import each other; every codec imports them from
here.
→ [`facts/infrastructure/wire.py`](../gregoreo/facts/infrastructure/wire.py)

**Zone toggle (`page_parts.ZONE_TOGGLE`, `static/zone.js`).** The `local |
UTC` pair of buttons at the end of every page's header bar: which zone the
page's times are said in. The server renders every time in UTC, labelled
(`10:40:00 UTC data`), and the toggle `hidden`; `zone.js` shows it and says
each time again in the zone chosen, local by default, a local time labelled
by its offset at that moment (`UTC+01:00`), the other zone in its tooltip.
The choice is kept in localStorage (`gregoreo.zone`; only `utc` means UTC).
The chart's axis ticks (`data-said`), its zone line (`data-zone-at`) and
its point readout follow it. → [ADR 0055](adr/0055-times-in-the-readers-zone.md)
