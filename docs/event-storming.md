# Event storming: gregoreo

The domain model of gregoreo as an event storm: who does what, which
facts that leaves in the log, and which rules react to those facts. One
diagram per process, read left to right. The names are the code's names:
events from `gregoreo/facts/domain/events.py` and `gregoreo/facts/domain/checks/base.py`,
commands from `TimeSeriesStore`.

| Colour | Sticky | Here |
|---|---|---|
| 🟧 orange | domain event: a fact in the log, past tense | `SampleAppended`, `CheckDefined`, … |
| 🩷 pink | notification: decided from the facts, never in the log, owed to the receivers | `AlertTransition`, `CheckClosing` |
| 🟦 blue | command: someone asks for something | `append_batch`, `drop_series`, … |
| 🟪 lilac | policy: "whenever …, then …" | "last firing series gone → resolve" |
| 🟨 yellow | aggregate: decides, holds the rules | `SeriesRegistry`, a check, `LogWriter` |
| 🟩 green | read model: what you can ask | `latest`, `owed`, `audit` |
| 🧍 pale yellow | actor | Prometheus / vmagent, operator, receiver |

A dashed border means planned, not built yet: escalations, cold storage,
the `compact`, `downsample` and `audit` processes, `deliver` reporting more than
deliveries to `ingest`, hash-linked
audit chunks, the query side's PromQL (ADR 0032, ADR 0019 and ADR 0031,
amendments of 2026-12-13), the check language
with its watermark and config compiler (ADR 0044), notification adapters,
on-call schedules, overrides and escalation policies (ADR 0059), and
aggregating shards (ADR 0020's amendment of 2026-12-17).

Behind the arrows, the facts form a causal graph (ADR 0067): every fact
names the earlier facts that caused it. A derived fact (decided while
another fact was applied) cites a trigger in the same record (today
`BACK`, a decision's sample) and, for kinds that need them, context roles
further back (an escalation's `awaited_since`); a reported fact
(reported by a client of the ingest port, such as a `Delivered`) has no
trigger, only context roles (the notification it delivered). A sample is
a root. Evidence (a debounce window), the definition in force and actors
are not edges. Today only a decision's edge to its sample is recorded;
a drop's closings are no entries, and the delivery, escalation and
on-call facts carry their causes from the start.

The big picture, every process on one page, is in the [README](../README.md#architecture).

```mermaid
flowchart LR
  E[domain event]:::event --- N[notification]:::notification --- C[command]:::command --- P[policy]:::policy --- A[aggregate]:::aggregate --- R[read model]:::read --- U[actor]:::actor --- X[planned]:::planned
  classDef event fill:#ff9f43,stroke:#b35900,color:#000
  classDef notification fill:#ffb3d9,stroke:#a83279,color:#000
  classDef command fill:#54a0ff,stroke:#1e5fa8,color:#000
  classDef policy fill:#c8a2ff,stroke:#6a3fb0,color:#000
  classDef aggregate fill:#feca57,stroke:#a07800,color:#000
  classDef read fill:#7bed9f,stroke:#2e8b57,color:#000
  classDef actor fill:#fff7c2,stroke:#a09000,color:#000
  classDef planned fill:#ffffff,stroke:#666,stroke-dasharray:5 5,color:#000
```

## 1. Ingest and decide

A batch is one WAL record and one sync when it fits in 64 KiB. A larger
one, as a request of more than some 2,600 samples is, is cut between
samples into records of at most 64 KiB, each synced before the next (ADR
0013). Checks judge every sample in the write path, so a
decision has the LSN of the sample that caused it. There is one check
type, `threshold` (ADR 0043): each series waits out its own debounce, a
count of its samples or a duration in data time, before it fires or
resolves.

`ingest` has one thread, and `serve` is its loop (ADR 0072): one frame of each client
of the ingest port that has sent one is read, written by one `append_batch` and
acknowledged, then the compaction moves a step, and again.
When the log fails, it fails stop: the process exits with status 70 at once,
with no acknowledgement to anyone, so recovery from the WAL rebuilds memory that may
be half applied.

A resent sample (ADR 0033, "Idempotent retries"): the same series, time
and value, bit for bit, as a sample the registry still holds is accepted
as a duplicate. It writes nothing and makes no event, and no check sees
it. Another value at that time is refused as `SampleConflict`, naming
both. The registry holds the hot tail (the newest closed segment and the
active one) and each series' newest sample (ADR 0042), so a resend of an
older sample is refused as late (`OutOfOrderSample`), live and after a
restart alike.

The ingest port, on a Unix domain socket (`--socket`), is the only way in: a client
reports samples in frames, or deliveries (section 2). `PortServer` reads them, and a
`Stream`, one per connection, makes each frame of samples one `append_batch`
([port.md](../gregoreo/facts/docs/port.md), ADR 0079). Before it acknowledges a
frame, the `Stream` tells its client what changed in the open problems and in what
is owed (section 8).

The gateway (ADR 0080) is a client of that port. Its `IngestStream` settles a request:
`pack` makes frames of its samples, all by id or all with labels, and each is acknowledged
before the next is sent. An end, silence or a dropped series leaves the request unsettled,
and its sender repeats it. Senders reach it over HTTP, with remote write or the text format:
accepted is 204, refused or blamed 400, unsettled 503.

Scraping clusters (ADR 0034, ADR 0073): before the registry sees a sample, `ScrapingLeaders`
decides whether it is its cluster's leader's. A non-leader's is dropped and
answered as accepted; the first replica of a cluster is elected, and one
whose sample comes more than `failover_timeout` after the leader's last
takes over, each change a `ScrapingLeaderChanged` in the same record as the sample
it lets in. Only a sample the registry takes elects: a refused one or a
duplicate undoes its decision. The scrapers' config the store is opened with
is a `ScrapersConfigApplied` whenever it differs from the log's last one, so replay
decides with the one in force then.

Decisions are recorded facts (ADR 0049). Before a batch is written, each
applied check decides its samples on the side (`Deciding`, through each
check's `CheckScratchpad`), leaving the check as it was. A sample's decisions,
`SeriesPhaseChanged` and `AlertChanged`, are written right after it, in
the same record, in the canonical order, so the two are durable together
or not at all, with no second sync. Once the record is durable, `apply`
decides the same again and changes the check, and the `DecisionLedger`
holds the two to each other; replay does the same with what the log
recorded. Only decisions a sample causes are recorded: a drop's closings
stay derived at the drop's LSN. A
decision whose check `apply` quarantined at an earlier sample of the batch,
or at that sample itself, is inert: kept in the WAL, and nothing else. A
check that decides other than its record, live or on replay, is
quarantined at that sample with a `DecisionMismatch`; its recorded
decisions there stay audited.

```mermaid
flowchart LR
  scraper([Prometheus / vmagent, alone or a scraping cluster]):::actor --> gatewayhttp[remote_write or text, to the gateway]:::command
  client([HTTP client, text format]):::actor --> gatewayhttp
  reporter([client of the ingest port]):::actor --> portserver{{"serve, PortServer: one whole frame per client in turn; a client with an unsent acknowledgement is not read; the log fails → exit 70 at once, no acknowledgement"}}:::policy
  gatewayhttp --> gateway{{"IngestStream (gateway): a request → frames, one in flight; all settled → accepted or some refused; an end, silence or a dropped series → unsettled, the sender repeats; a blamed frame → never sent again"}}:::policy
  gateway --> portserver
  portserver --> stream{{"Stream: each frame of samples one append_batch; samples by id get their labels back; a frame that does not follow the page → the stream ends, nothing written"}}:::policy
  stream --> append[append_batch]:::command
  append --> scraping{{"scraping cluster: the leader's sample → accept, replica label removed; no leader, or the leader silent past failover_timeout → elect the sender; another replica's → drop, acknowledged as settled"}}:::policy
  scraping --> leaders[ScrapingLeaders]:::aggregate
  leaders --> changed[ScrapingLeaderChanged]:::event
  operator([operator, shard.json scrapers]):::actor --> open[open the store]:::command
  open --> scrapersconfig[ScrapersConfigApplied]:::event
  scrapersconfig --> leaders
  scraping --> registry[SeriesRegistry]:::aggregate
  registry --> resend{{"same series, time and value, bit for bit, as a held sample (hot tail, or the series' newest) → duplicate: accepted, nothing written, no event; another value → SampleConflict; older than the hot tail → late (OutOfOrderSample)"}}:::policy
  registry --> defined[SeriesDefined]:::event
  registry --> appended[SampleAppended]:::event
  appended --> route{{"route the sample to the checks that observe its series"}}:::policy
  registry --> deciding{{"before the write: each applied check decides the sample on the side (Deciding, CheckScratchpad); a unit too big for a record refuses the sample"}}:::policy
  deciding --> recorded[SeriesPhaseChanged · AlertChanged, in the sample's record]:::event
  route --> check[check: per series, the series phase machine: threshold, debounce as a count of samples or a duration]:::aggregate
  check --> group{{"first series of a group FIRING → trigger; last one leaves → resolve"}}:::policy
  group --> transition[AlertTransition, cause = sample]:::notification
  recorded --> ledger{{"after the write, and on replay: what apply decides again = what was recorded (DecisionLedger); the first difference → quarantine the check at that sample, DecisionMismatch"}}:::policy
  ledger --> mismatch[CheckQuarantined, DecisionMismatch]:::event
  recorded --> inert{{"its check quarantined before the sample, or at it but not by a DecisionMismatch (apply raised at it or earlier in the batch) → inert: kept in the WAL, not compared, not audited, to no projection"}}:::policy
  check --> ledger
  check -. raised .-> quarantine{{"a projection that raises is quarantined, the store goes on; a check also gets a CheckQuarantined fact (section 7)"}}:::policy
  transition --> owed[Owed: decided, neither delivered nor superseded]:::aggregate
  appended --> latest[latest]:::read
  classDef event fill:#ff9f43,stroke:#b35900,color:#000
  classDef notification fill:#ffb3d9,stroke:#a83279,color:#000
  classDef command fill:#54a0ff,stroke:#1e5fa8,color:#000
  classDef policy fill:#c8a2ff,stroke:#6a3fb0,color:#000
  classDef aggregate fill:#feca57,stroke:#a07800,color:#000
  classDef read fill:#7bed9f,stroke:#2e8b57,color:#000
  classDef actor fill:#fff7c2,stroke:#a09000,color:#000
  classDef planned fill:#ffffff,stroke:#666,stroke-dasharray:5 5,color:#000
```

## 2. Deliver

At least once (ADR 0006). Who was told, how, where and when is a domain
fact (ADR 0017), so delivery progress lives in the log, not in a file.

Which notifications still have to go out is one machine, `Owed`, by the
notification's name ([owed.md](../gregoreo/facts/docs/owed.md), ADR 0082). `ingest`
feeds it with the WAL's facts, `query` and `deliver` with the audit's. A delivery
enters by two commands of the store only, `report_delivered` and
`report_delivery_failed`. A `Stream` of the ingest port calls them for a client's frame.
`ingest` sends nothing itself.

`deliver` (ADR 0065, ADR 0083): its `Deliverer` follows `audit.log`
read-only, through its `AuditSource` port, folds it into `Owed`, and
hands a portion of what is owed to its
`NotificationSink` port, today the `Journal` (one synced line each). It reports the portion
through its `Reports` port, today `PortReports`, to `ingest`, the single writer, which
records `Delivered` or `DeliveryFailed`. The audit brings the `Delivered` back to `deliver`, so
a start goes on from what is owed.
Sending outside `ingest` keeps every wall-clock timer (retries) out of `ingest`,
whose checks run on data time (ADR 0032's amendment of 2026-12-13);
later escalations are checks timed by the wall-clock ticks `deliver`
reports (ADR 0044).

Planned (ADR 0059): `deliver` sends through notification adapters behind
its delivery port (email over SMTP, a webhook, Slack, PagerDuty,
Opsgenie, and `gregoreo` to an aggregating shard, section 12), and it
holds on-call schedules, overrides and escalation policies, each an
explicit finite state machine whose every transition is a fact. Who was
paged, and who was on call at any past LSN, is a fold over the log.

```mermaid
flowchart LR
  decided[AlertTransition · CheckClosing]:::notification --> owed[Owed: decided, neither delivered nor superseded]:::aggregate
  decided --> supersede{{"a check's closing → supersedes all that is owed of that check in that version"}}:::policy
  supersede --> owed
  quarantined[CheckQuarantined]:::event --> supersedealerts{{"a check's quarantine → supersedes the alerts owed of it from its failed LSN on; a closing stays"}}:::policy
  supersedealerts --> owed
  delivered --> owed
  reportdelivered[report_delivered]:::command --> delivered[Delivered, by name]:::event
  delivered --> open[OpenAlerts]:::aggregate
  reportfailed[report_delivery_failed]:::command --> stays{{"not delivered → stays owed; while no delivery problem is open, also writes DeliveryFailed (section 8)"}}:::policy
  stays --> owed
  client([client of the ingest port]):::actor --> stream{{"Stream: a frame of DELIVERED or DELIVERY_FAILED → one report; not owed → refused, 13; too large for the log → refused, 12, and stays owed"}}:::policy
  stream --> reportdelivered
  stream --> reportfailed
  delivered --> escalate{{"escalation check over delivery facts: no ack within N wall-clock ticks → escalate"}}:::planned
  ticks[WallClockTicked, reported by deliver]:::planned --> escalate
  escalate --> escalated[Escalated]:::planned
  auditowed -.-> adapters[notification adapters: SMTP, webhook, Slack, PagerDuty, Opsgenie, gregoreo]:::planned
  adapters -.-> receiver([receiver: pager, chat, webhook]):::actor
  oncall([on-call lead]):::actor -.-> override[override: this person instead, from then until then]:::planned
  override -.-> schedule[on-call schedule: layers, final timeline, who is on call now]:::planned
  schedule -.-> policy[escalation policy: levels, timeouts; acknowledge, resolve]:::planned
  escalated -.-> policy
  policy -.-> adapters
  audited[TransitionEntry · CheckRemovedEntry · DeliveredEntry · CheckQuarantinedEntry in audit.log]:::event --> follow[Deliverer.poll, through AuditSource]:::command
  follow --> auditowed[Owed, folded from the audit]:::aggregate
  auditowed --> journalit{{"nothing in flight, the audit read to its end → hand on the oldest owed, at most 100 and one frame, the first whatever its size"}}:::policy
  journalit --> journal[Journal: one synced line per notification]:::read
  journal --> reader([reader of the journal: the end-to-end test, an operator]):::actor
  journalit --> settle[Reports.settle: what went out, or what failed, through the ingest port]:::command
  settle --> stream
  settle --> again{{"not acknowledged → report the same portion at the next poll, hand on nothing more"}}:::policy
  again --> settle
  settle -- acknowledged or refused --> auditowed
  classDef event fill:#ff9f43,stroke:#b35900,color:#000
  classDef notification fill:#ffb3d9,stroke:#a83279,color:#000
  classDef command fill:#54a0ff,stroke:#1e5fa8,color:#000
  classDef policy fill:#c8a2ff,stroke:#6a3fb0,color:#000
  classDef aggregate fill:#feca57,stroke:#a07800,color:#000
  classDef read fill:#7bed9f,stroke:#2e8b57,color:#000
  classDef actor fill:#fff7c2,stroke:#a09000,color:#000
  classDef planned fill:#ffffff,stroke:#666,stroke-dasharray:5 5,color:#000
```

## 3. Change the checks

Checks come from the config repo, read at a start (ADR 0026). A check's identity
is `name@version`, the version a hash of its definition, so a changed check is a
new identity. What runs is said by two facts: `CheckDefined`, a check's whole
definition (ADR 0085), which cites the one it replaces if there is one, and
`CheckRemoved`, which cites the definition it ends (ADR 0086). Both are written in the
record of a bundle, which a start fills with as many as fit (ADR 0087). Each goes through
`Entities`, which hands it to the lifecycle of its entity and keeps the newest end, the LSN of the
last removal. `DefinedChecks`, the lifecycle of a check's name, decides which of
them a start writes (`changes`): the removals by name, then the definitions by
name, each only where the config differs from what is in force. A name that gets
another version has the definition alone. For each record the start writes the quarantines
of its checks that raised as they came, and one audit, before the next record.

A client reports a bundle of definitions and removals. `Entities` judges it as a whole
(`judge`, ADR 0088): what to write, or every refusal, so that a bundle sent again undoes nobody's
change. The running store takes it (`report_bundle`, ADR 0089): one record, then each fact is applied
as a start or a replay applies it, then one audit. A `Stream` of the ingest port hands it the
client's frame and answers with ACCEPTED or REFUSED. A command that reports one is planned.

```mermaid
flowchart LR
  dev([developer: commit to the config repo]):::actor --> start[start with a config: changes]:::command
  start --> store[TimeSeriesStore]:::aggregate
  store --> names[DefinedChecks: which definition of each name is in force]:::aggregate
  client([client of the ingest port]):::actor --> port{{"Stream: a frame of BUNDLE → one report of the whole; accepted → the LSN of each fact, refused → every refusal"}}:::policy
  port --> report[report_bundle: define checks, remove checks]:::command
  report -->|judge| entities
  entities --> twice{{"another fact is in force than the client knew, or something ended since it read → the whole bundle is refused, nothing written"}}:::policy
  entities --> noroom{{"over 100,000 checks, or 33,554,432 bytes of definitions, and more than before → the whole bundle is refused, 18, nothing written"}}:::policy
  report --> large{{"more than one record holds → the whole bundle is refused, nothing written"}}:::policy
  report -->|passed| removed
  report -->|passed| defined
  names --> toomany{{"more than 100,000 checks wanted, one of them a new name → TooManyChecks: the start is refused, nothing written"}}:::policy
  names --> removed[CheckRemoved, cites the CheckDefined it ends]:::event
  names --> defined[CheckDefined, cites the CheckDefined it replaces, if any]:::event
  removed --> entities[Entities: the newest end]:::aggregate
  defined --> entities
  entities -->|apply| names
  removed --> gone{{"identity ended → close all its alerts, end its quarantine"}}:::policy
  defined -->|another version ran| gone
  gone --> closing[CheckClosing]:::notification
  defined --> came{{"a life begins → build the check from the definition; it judges the samples from here on"}}:::policy
  closing --> owed[Owed: decided, neither delivered nor superseded]:::aggregate
  classDef event fill:#ff9f43,stroke:#b35900,color:#000
  classDef notification fill:#ffb3d9,stroke:#a83279,color:#000
  classDef command fill:#54a0ff,stroke:#1e5fa8,color:#000
  classDef policy fill:#c8a2ff,stroke:#6a3fb0,color:#000
  classDef aggregate fill:#feca57,stroke:#a07800,color:#000
  classDef read fill:#7bed9f,stroke:#2e8b57,color:#000
  classDef actor fill:#fff7c2,stroke:#a09000,color:#000
  classDef planned fill:#ffffff,stroke:#666,stroke-dasharray:5 5,color:#000
```

## 4. Drop series on an operator's command

Whole series only (ADR 0030). The drop is a record, and the alerts it
held open close with it, with a cause that says so.

```mermaid
flowchart LR
  operator([operator]):::actor --> drop[drop_series: matcher, note]:::command
  drop --> registry[SeriesRegistry]:::aggregate
  registry --> dropped[SeriesDropped, reason = operator]:::event
  dropped --> forget{{"forget the series: registry, checks, reads"}}:::policy
  dropped --> last{{"last FIRING series of a group dropped → resolve"}}:::policy
  last --> transition[AlertTransition, cause = SERIES_DROPPED]:::notification
  dropped --> ends{{"each dropped series not in OK ends its lifecycle: derived at the drop, audited, never recorded"}}:::policy
  ends --> closing[SeriesPhaseChanged, cause = SERIES_DROPPED]:::event
  transition --> owed[Owed: decided, neither delivered nor superseded]:::aggregate
  classDef event fill:#ff9f43,stroke:#b35900,color:#000
  classDef notification fill:#ffb3d9,stroke:#a83279,color:#000
  classDef command fill:#54a0ff,stroke:#1e5fa8,color:#000
  classDef policy fill:#c8a2ff,stroke:#6a3fb0,color:#000
  classDef aggregate fill:#feca57,stroke:#a07800,color:#000
  classDef read fill:#7bed9f,stroke:#2e8b57,color:#000
  classDef actor fill:#fff7c2,stroke:#a09000,color:#000
  classDef planned fill:#ffffff,stroke:#666,stroke-dasharray:5 5,color:#000
```

## 5. Roll a segment: retention

Everything here happens at a roll, after the new segment's snapshot is
durable (ADR 0027, 0029, 0030). The snapshot carries each series' newest
sample and the manifest of the closed segments (ADR 0042), and the
definitions in force (ADR 0085). The registry
rolls first, then retention runs; the order inside one pass is the order
of the policies below, top to bottom. Every deletion is a
`RetentionForced` before its file goes, for the TTL as for the disk limit,
and it removes the oldest segment from the manifest.

```mermaid
flowchart LR
  full{{"active segment full → roll"}}:::policy --> roll[roll]:::command
  roll --> snap[snapshot: newest samples, manifest, definitions in force]:::read
  roll --> registry[SeriesRegistry]:::aggregate
  registry --> position{{"a segment began → each series drops its samples older than the new hot tail, keeps its newest"}}:::policy
  roll --> log[LogWriter]:::aggregate
  log --> ttl{{"closed segment past the TTL → record why first (reason ttl), then delete it"}}:::policy
  log --> limit{{"over max_disk_bytes → record why first (reason max_disk_bytes), then delete the oldest"}}:::policy
  ttl --> forced[RetentionForced]:::event
  limit --> forced
  forced --> trim{{"dispatch → the registry drops what was written below the segment's end; the manifest drops its entry"}}:::policy
  log --> stale{{"series with no sample within the TTL → drop it"}}:::policy
  stale --> dropped[SeriesDropped, reason = ttl]:::event
  dropped --> resolve[AlertTransition, cause = SERIES_DROPPED]:::notification
  log --> compact{{"a drop's segment is gone → write a new catalog generation without it"}}:::policy
  log --> evict{{"samples older than the TTL leave RAM"}}:::policy
  classDef event fill:#ff9f43,stroke:#b35900,color:#000
  classDef notification fill:#ffb3d9,stroke:#a83279,color:#000
  classDef command fill:#54a0ff,stroke:#1e5fa8,color:#000
  classDef policy fill:#c8a2ff,stroke:#6a3fb0,color:#000
  classDef aggregate fill:#feca57,stroke:#a07800,color:#000
  classDef read fill:#7bed9f,stroke:#2e8b57,color:#000
  classDef actor fill:#fff7c2,stroke:#a09000,color:#000
  classDef planned fill:#ffffff,stroke:#666,stroke-dasharray:5 5,color:#000
```

## 6. Compact a closed segment (ADR 0040)

After a roll, the oldest closed segment that is still a `.seg` (never the
newest closed one: with the active segment it is the hot tail, which
a start replays) is rewritten as a `.col`. A child process builds it;
only `ingest`'s one thread changes the medium. The `Compactor`, a state
machine, takes one `step()` between two frames, and at least twice a
second without any (ADR 0072). The order on the medium is the invariant: the
`.col` complete and synced, then the fact, then the `.seg`'s delete.

Planned (ADR 0032's amendment of 2026-12-13): compaction moves out of
`ingest` into a `compact` process of its own, which builds the `.col`
from the closed `.seg` on disk. `ingest` stays the only WAL writer and
records its `SegmentCompacted`, so every change to the set of segments is
still a fact in the one log.

```mermaid
flowchart LR
  roll[roll]:::command --> next{{"Compactor.step, between two frames: an older .seg than the newest closed one → compact it, oldest first, one at a time"}}:::policy
  next --> child[child process: read the .seg by path, build the .col, expand it back and compare byte for byte]:::command
  child -. failed, died, timed out .-> retry{{"WARNING naming the segment and the backlog; same segment again after 60 s; the .seg stays"}}:::policy
  child --> begin[compaction_begin: an empty .col beside the .seg]:::command
  begin --> slices[compaction_write: slices of at most 256 KiB between frames, every record synced]:::command
  slices --> commit[compaction_commit: seal = the .col's hash equals the builder's]:::command
  commit -. hashes differ .-> abort[compaction_abort: the .col deleted, the .seg kept]:::command
  commit --> compacted[SegmentCompacted]:::event
  compacted --> retire{{"fact durable and audited → retire: reads switch to the .col, the .seg is deleted"}}:::policy
  compacted --> audit[audit kind 12]:::read
  ttl{{"retention deletes a segment under an open job → the job is cancelled"}}:::policy --> begin
  log[LogWriter]:::aggregate --> readseries[read_series: a .col through its index, a .seg by scanning]:::read
  recovery([restart]):::actor --> settle{{"a durable fact, or the manifest standing for it → the .col holds; no fact → the .seg holds; the other form goes in finish_recovery; a .col older than the hot tail is not read"}}:::policy
  cold[cold storage uploads the .col]:::planned
  compacted -.-> cold
  compactp[gregoreo compact: its own process builds the .col; ingest records SegmentCompacted]:::planned
  compactp -.-> compacted
  classDef event fill:#ff9f43,stroke:#b35900,color:#000
  classDef command fill:#54a0ff,stroke:#1e5fa8,color:#000
  classDef policy fill:#c8a2ff,stroke:#6a3fb0,color:#000
  classDef aggregate fill:#feca57,stroke:#a07800,color:#000
  classDef read fill:#7bed9f,stroke:#2e8b57,color:#000
  classDef actor fill:#fff7c2,stroke:#a09000,color:#000
  classDef planned fill:#ffffff,stroke:#666,stroke-dasharray:5 5,color:#000
```

## 7. Audit (ADR 0031)

Every domain event except raw data outlives retention in `audit.log`:
decisions with what decided them (the sample's labels and value, or the
drop's reason and note), checks' definitions and removals, drops, forced
deletions, compactions (`SegmentCompacted`), deliveries, scraping leader changes with the sample that caused each
(its stored labels and value), scrapers' configs, problem facts (a quarantine, delivery failed and
restored), and every
event added later (`Escalated`, once it
exists, is in by default). The store writes it after the WAL, synced,
before the caller hears; after a crash, recovery derives the missing
entries again from the log and appends those the audit lacks.

A sample's decisions are audited from the record (ADR 0049): each
`SeriesPhaseChanged` as a `PhaseEntry` (kind 13) and each `AlertChanged`
as the `TransitionEntry` its `AlertTransition` makes, at the sample's LSN,
so the audit says what was recorded, not what this process decided
again. A drop's phase closings are audited from the drop as derived. The
catch-up after a crash compares a recorded decision's cause, its sample's
LSN, with the audit's last SOURCE_LSN.

Planned (ADR 0031's amendments of 2026-12-13): a separate `audit` process
reads closed segments and copies the events, without samples, into audit
chunks linked by hashes; for each decision it resolves the reference to
the sample's labels, value and time, so entries still read on their own.
Its progress comes back to `ingest` as a fact, and retention waits for it.

```mermaid
flowchart LR
  notifications[AlertTransition · CheckClosing]:::notification --> keep
  facts[SeriesDropped · RetentionForced · SegmentCompacted · Delivered · ScrapingLeaderChanged · ScrapersConfigApplied · CheckQuarantined · DeliveryFailed · DeliveryRestored · CheckDefined · CheckRemoved]:::event --> keep{{"every domain event but raw data, and every notification → audit, after the WAL, before the caller hears"}}:::policy
  escalated[Escalated]:::planned --> keep
  decided[SeriesPhaseChanged · AlertChanged, recorded in the WAL: a PhaseEntry, audit kind 13, and the alert's TransitionEntry, at the sample's LSN]:::event --> keep
  keep --> auditlog[LogWriter: audit.log]:::aggregate
  crash{{"audit behind the WAL after a crash → derive again, append what it lacks"}}:::policy --> auditlog
  auditlog --> audit[audit]:::read
  auditor([auditor]):::actor --> audit
  hold{{"a segment the audit hasn't reached is never deleted"}}:::policy --> auditlog
  walev[decisions in the WAL, each with a reference to its sample]:::event -.-> auditp[gregoreo audit: copies the events, resolves each sample]:::planned
  auditp -.-> chunks[audit chunks, each with the hash of the one before]:::planned
  auditp -.->|progress as a fact| hold
  classDef event fill:#ff9f43,stroke:#b35900,color:#000
  classDef notification fill:#ffb3d9,stroke:#a83279,color:#000
  classDef command fill:#54a0ff,stroke:#1e5fa8,color:#000
  classDef policy fill:#c8a2ff,stroke:#6a3fb0,color:#000
  classDef aggregate fill:#feca57,stroke:#a07800,color:#000
  classDef read fill:#7bed9f,stroke:#2e8b57,color:#000
  classDef actor fill:#fff7c2,stroke:#a09000,color:#000
  classDef planned fill:#ffffff,stroke:#666,stroke-dasharray:5 5,color:#000
```

## 8. Problems (ADR 0038)

When gregoreo cannot do its job, that is a fact in the log, not a log line.
Only transitions are facts. `Problems` is a projection of them (live and on
replay, and part of the snapshot), `StatusView` is its read model, and
the audit keeps them past retention. A client of the ingest port is told that
view in its stream, before each acknowledgement that follows a change (ADR 0079). The
gateway makes `/status` of it, "unknown" when `ingest` does not answer. That a notification
does not go out is no fact: an `OwedWatch` sees it, when the oldest one owed has been
the same for 60 seconds. The gateway has one, drawn here, and `query` another (section 10).

```mermaid
flowchart LR
  check[check] -. apply raised, store live .-> quarantined[CheckQuarantined]:::event
  check -. decided other than its record, DecisionMismatch .-> quarantined
  quarantined --> held{{"its open alerts stay open and firing, quarantined: nothing closes them"}}:::policy
  reportfailed[report_delivery_failed]:::command -. of something owed, none open .-> failing[DeliveryFailed]:::event
  reportdelivered[report_delivered]:::command --> restored[DeliveryRestored]:::event
  restored --> okround{{"any delivery accepted, or a start that owes nothing, a problem open → restored"}}:::policy
  quarantined --> problems[Problems]:::aggregate
  failing --> problems
  restored --> problems
  ended[CheckRemoved, or a CheckDefined of another version]:::event --> closeq{{"identity not in force any more → its quarantine closes"}}:::policy
  closeq --> problems
  problems --> snapshot[snapshot]:::read
  problems --> view[StatusView, built by the store for each frame]:::read
  view --> told[ProblemOpen · ProblemClosed · Owed.Summary: what changed since this client was last told]:::read
  told --> reporter([client of the ingest port]):::actor
  told --> owedwatch{{"OwedWatch (gateway): the same oldest owed for 60 s → degraded, and no fact"}}:::policy
  owedwatch --> gatewaystatus
  told --> gatewaystatus[GET /status of the gateway: 200 ok, 503 degraded or unknown]:::read
  monitor([monitor outside gregoreo]):::actor --> gatewaystatus
  quarantined --> audit[audit kinds 9, 10, 11]:::read
  failing --> audit
  restored --> audit
  agent([AI agent]):::actor --> mcp[MCP: read problems, later re-arm a check]:::planned
  mcp --> audit
  classDef event fill:#ff9f43,stroke:#b35900,color:#000
  classDef command fill:#54a0ff,stroke:#1e5fa8,color:#000
  classDef policy fill:#c8a2ff,stroke:#6a3fb0,color:#000
  classDef aggregate fill:#feca57,stroke:#a07800,color:#000
  classDef read fill:#7bed9f,stroke:#2e8b57,color:#000
  classDef actor fill:#fff7c2,stroke:#a09000,color:#000
  classDef planned fill:#ffffff,stroke:#666,stroke-dasharray:5 5,color:#000
```

Recovery (ADR 0038, 0042) reads the hot tail twice (the newest closed
segment and the active one), checks every older segment against the
manifest without reading it, repairs the medium once nothing can refuse it
any more, and only then writes: first what replay owes the audit and
retention, then the scrapers' config, the removals and the definitions that the
config asks for, as many to a record as fit (a check that raised as it came is quarantined
after the record with its definition, before the next record; one whose definition the audit still lacks, before that catch-up), then
the missing quarantines of the checks in force, each only if there is something to say, then a
`DeliveryRestored` if a delivery problem is open and nothing is owed, with no
roll (`TimeSeriesStore.__init__`, in this order).
`gregoreo verify` reads everything a start skips, read-only, beside `ingest`:

```mermaid
flowchart LR
  start([start]):::actor --> local[read the catalog and the hot tail; older segments: name, form and size against the manifest, unread]:::command
  local --> prepass[pre-pass over the hot tail and the snapshot's problems: the CheckQuarantined in force, earliest failed LSN per identity]:::command
  prepass --> replay[replay from the hot tail, the registry seeded with each series' newest sample: quarantine each check at its L before dispatching L, never append]:::command
  replay -. the store refuses .-> refused{{"refused log, or too many checks: nothing was repaired, the medium is as found"}}:::policy
  replay --> finish[finish_recovery: cut torn tails, complete the catalog, delete stale files]:::command
  finish --> live[live mode: the store may write from here on]:::aggregate
  live --> settle[settle the checks, audit catch-up with the missing quarantine of a definition the audit lacks, a RetentionForced's deletes, evict past the TTL]:::command
  settle --> scrapersconfig[ScrapersConfigApplied, if the scrapers' config is another one]:::event
  scrapersconfig --> removed[CheckRemoved, for each name in force that the config does not have]:::event
  removed --> defined[CheckDefined, for each configured check whose definition is not in force]:::event
  defined --> raised{{"it cannot run, or raised as it was given its series → append its CheckQuarantined after the record with its definition, before the next record; one audit of the record and its quarantines"}}:::policy
  raised --> missing{{"any other quarantined check with no fact in force at its L, also one that did not reproduce its record (DecisionMismatch) → append CheckQuarantined"}}:::policy
  missing --> restored{{"nothing owed and a delivery problem open → append DeliveryRestored; no roll"}}:::policy
  operator([operator]):::actor --> verify[gregoreo verify: the full read, read-only, every segment, chain, .col hash, catalog, snapshots]:::command
  verify --> verdict{{"0 checks out; 65 a mismatch naming the segment; the log moved under it → read again"}}:::policy
  classDef event fill:#ff9f43,stroke:#b35900,color:#000
  classDef command fill:#54a0ff,stroke:#1e5fa8,color:#000
  classDef policy fill:#c8a2ff,stroke:#6a3fb0,color:#000
  classDef aggregate fill:#feca57,stroke:#a07800,color:#000
  classDef read fill:#7bed9f,stroke:#2e8b57,color:#000
  classDef actor fill:#fff7c2,stroke:#a09000,color:#000
  classDef planned fill:#ffffff,stroke:#666,stroke-dasharray:5 5,color:#000
```

## 9. Downsample (planned)

Dashboards over a quarter or a year read aggregates, not raw samples
(ADR 0019's amendment of 2026-12-13). The aggregates are built by their
own process, `downsample`, from closed segments' `.col`. `query` reads them,
and `ingest` never knows they exist. They are derived data: rebuilt from the
raw segments while retention keeps those, so they hold no retention back.
Checks never read stored data, so nothing here can change an alert.

```mermaid
flowchart LR
  col[a closed segment's .col, local or cold]:::read --> down[gregoreo downsample]:::planned
  down --> tiers[tiers, e.g. 5 min and 1 h: min, max, sum, count, last; counter-aware]:::planned
  tiers --> query[gregoreo query: long-range dashboards]:::planned
  rebuild{{"rebuilt from the raw segments while they exist: derived, ADR 0018"}}:::planned --> tiers
  classDef event fill:#ff9f43,stroke:#b35900,color:#000
  classDef command fill:#54a0ff,stroke:#1e5fa8,color:#000
  classDef policy fill:#c8a2ff,stroke:#6a3fb0,color:#000
  classDef aggregate fill:#feca57,stroke:#a07800,color:#000
  classDef read fill:#7bed9f,stroke:#2e8b57,color:#000
  classDef actor fill:#fff7c2,stroke:#a09000,color:#000
  classDef planned fill:#ffffff,stroke:#666,stroke-dasharray:5 5,color:#000
```

## 10. Query: the shard explorer (ADR 0045), PromQL planned (ADR 0032)

A separate process, `gregoreo query`, with its own SLA: a heavy read can
be slow or fail, and alerting doesn't notice. It writes nothing and takes
no lock. Its first job is explaining the shard: it folds `audit.log` into
a `ShardView`, a read model derived from the facts alone and rebuilt at
every start, and keeps the WAL's series in a `SeriesCache` for charts.
Every answer (`evidence`, the check, the shard, the timeline) is built
once from that read model and shown alike by the page, the API,
`gregoreo explain` and, later, the MCP server. Facts flow one way: from
the files `ingest` writes, into read models; nothing here becomes a fact.
That the oldest notification owed is overdue is none either: `query`'s own
`OwedWatch` judges it, as the gateway's does for `/status` (section 8), and
only the status page and the stream say it (ADR 0084).

The rule of a check comes from the facts as well: the `Explorer` keeps the
definition of each `CheckDefined` by the LSN of its fact, those of changed and removed
checks included, and `query` is given none by a config (ADR 0085). A definition of other
semantics is shown and not `interpreted`: no rule, threshold or diagram is
derived from it. An episode names the definition in force where it opened by that LSN, and is
shown with that one alone (ADR 0089).

The `ShardView` gives the two facts of a check to its `CheckLives`: a `CheckDefined` begins a
life of the name or changes its version, a `CheckRemoved` ends that life (ADR 0086). Of a
definition it tells the change, or that the check is defined again. The `CheckClosing` at a
definition's LSN is what that definition did, and no removal.

```mermaid
flowchart LR
  notifications[AlertTransition · CheckClosing]:::notification --> auditlog
  facts[Delivered · CheckQuarantined · DeliveryFailed · DeliveryRestored · ScrapingLeaderChanged · SeriesDropped · RetentionForced · SegmentCompacted · CheckDefined · CheckRemoved]:::event --> auditlog[audit.log, written by ingest]:::aggregate
  auditlog --> follower[AuditFollower: whole writes, by offset, read-only]:::read
  second{{"second look: damage believed when seen again at the same place, then problem; an OSError never (a doubt, retried every poll)"}}:::policy --> follower
  follower --> view[ShardView: checks live, quarantined, removed; episodes; deliveries; Owed; Problems; timeline]:::read
  view --> lives[CheckLives, in the ShardView: which version of a name runs, since when, what each definition changed]:::read
  view --> explorer[Explorer: the view, plus each CheckDefined's definition by its LSN]:::read
  semantics{{"interpreted: a definition of other semantics → shown as stored, no rule derived from it"}}:::policy --> explorer
  wal[WAL: segments + catalog]:::aggregate --> logf[LogFollower: active segment and catalog, by offset, read-only]:::read
  logf --> cache[SeriesCache: hot tail in memory, older segments in an LRU]:::read
  doubt{{"a series poll in doubt → a chart says the last poll could not read the log, not no series; a held series answers with a note"}}:::policy --> cache
  order{{"tick: read the audit, poll the series, apply the audit read → every series the view names is held"}}:::policy --> live[LiveShard]:::read
  explorer --> live
  explorer --> owedwatch{{"OwedWatch (query): told at each tick that read the audit soundly to its end; the same oldest owed for 60 s → overdue, and no fact"}}:::policy
  owedwatch --> boardwatch[BoardWatch: the oldest judged, since when, how often it turned overdue]:::read
  boardwatch --> live
  live --> overdue[the status page's banner, the overdue event of /events]:::read
  operator --> overdue
  cache --> live
  live --> evidence[evidence: an episode's facts, roles, derived claims, definitions; its chart]:::read
  evidence --> api[GET /api/shard, /api/alerts/…, /api/series, /events]:::read
  evidence --> page[the page: server-rendered HTML, htmx, SSE]:::read
  evidence --> cli[gregoreo explain]:::read
  operator([operator]):::actor --> page
  operator --> cli
  agent([AI agent]):::actor --> mcp[MCP: why was it sent, why escalated]:::planned
  mcp -.-> evidence
  grafana([Grafana]):::actor --> promql[query / query_range, PromQL: parser, AST, evaluator, functions]:::planned
  promql -.-> port{{"series matching a selector, points in the window plus lookback"}}:::planned
  port -.-> wal
  port -.-> cold[cold storage]:::planned
  port -.-> blocks[downsampled tiers]:::planned
  classDef event fill:#ff9f43,stroke:#b35900,color:#000
  classDef notification fill:#ffb3d9,stroke:#a83279,color:#000
  classDef command fill:#54a0ff,stroke:#1e5fa8,color:#000
  classDef policy fill:#c8a2ff,stroke:#6a3fb0,color:#000
  classDef aggregate fill:#feca57,stroke:#a07800,color:#000
  classDef read fill:#7bed9f,stroke:#2e8b57,color:#000
  classDef actor fill:#fff7c2,stroke:#a09000,color:#000
  classDef planned fill:#ffffff,stroke:#666,stroke-dasharray:5 5,color:#000
```

## 11. Check language, watermark, wall-clock ticks and config compiler (planned, ADR 0044)

Nothing here is built. A check becomes a pipeline of operators over log
events, not only samples, ending in the one series phase machine (ADR
0043). Time comes only from facts in the log: samples; the watermark,
which says how much data has arrived (late samples, `absent`); and
wall-clock ticks, which `deliver` reports and which say how much time
has passed for people (escalation). So all of them replay the same.
Configs go through an analyzer that returns every diagnostic at once;
`ingest` refuses through it, CI runs it, and a backtest replays the WAL
with a proposed config to show which decisions would change.

```mermaid
flowchart LR
  appended[SampleAppended]:::event --> ops[operators: increase / rate, ratio by key, absent; state per key declared]:::planned
  alerts[AlertTransition]:::notification --> ops
  facts[Delivered · CheckQuarantined · CheckDefined · CheckRemoved · SeriesDropped]:::event --> ops
  watermark[Watermark: shard data time reached T]:::planned --> ops
  ticks[WallClockTicked: the wall clock read T, reported by deliver]:::planned --> ops
  ops --> stale{{"series silent past stale_after in data time → leaves the aggregate, named in the evidence"}}:::planned
  ops --> machine[series phase machine, debounce]:::aggregate
  machine --> transition[AlertTransition with evidence]:::notification
  dag{{"the check graph is a DAG: a cycle is refused at load; a batch is evaluated in topological order"}}:::planned --> ops
  repo([config repo, pull request]):::actor --> analyzer[analyzer: every diagnostic at once, code, severity, location, hint]:::planned
  analyzer --> sarif[SARIF, exit code, PR comment]:::planned
  analyzer --> backtest[backtest: replay the WAL with the proposed config, diff the decisions]:::planned
  analyzer --> load[ingest refuses an invalid config at load]:::command
  classDef event fill:#ff9f43,stroke:#b35900,color:#000
  classDef notification fill:#ffb3d9,stroke:#a83279,color:#000
  classDef command fill:#54a0ff,stroke:#1e5fa8,color:#000
  classDef policy fill:#c8a2ff,stroke:#6a3fb0,color:#000
  classDef aggregate fill:#feca57,stroke:#a07800,color:#000
  classDef read fill:#7bed9f,stroke:#2e8b57,color:#000
  classDef actor fill:#fff7c2,stroke:#a09000,color:#000
  classDef planned fill:#ffffff,stroke:#666,stroke-dasharray:5 5,color:#000
```

## 12. Shards: leaf, aggregating, and the cluster view (planned, ADR 0020)

Nothing here is built; today there is one shard. A shard is a pod of a
StatefulSet, its ordinal the shard id. A leaf shard's `deliver` reports
chosen events, first its alert changes, through the `gregoreo`
notification adapter to an aggregating shard's `ingest`. The aggregating
shard writes each with its provenance (source shard id, source LSN),
drops a duplicate by that key, orders sources by the watermark, records
a source that goes idle as a fact, and runs global checks over the
facts. Shards form a DAG. Its explorer is the cluster view; explain
follows the provenance back to each leaf.

```mermaid
flowchart LR
  leaf[leaf shard: ingest, checks, AlertTransition]:::planned -.-> ldeliver[leaf deliver: gregoreo notification adapter]:::planned
  ldeliver -.->|reported event| port[aggregating shard's ingest port]:::planned
  port -.-> dup{{"same source shard id and source LSN as a held fact → duplicate, nothing written"}}:::planned
  port -.-> reported[reported fact with provenance: source shard id, source LSN]:::planned
  quiet{{"a source stops reporting → idle source fact"}}:::planned -.-> idle[idle source]:::planned
  reported -.-> wm[watermark across sources]:::planned
  idle -.-> wm
  wm -.-> global[global check: all_firing, any_firing]:::planned
  dag{{"shards form a DAG: a cycle is refused in the config"}}:::planned -.-> port
  global -.-> galert[AlertTransition on the aggregating shard]:::planned
  galert -.-> adeliver[aggregating shard's deliver: notification adapters]:::planned
  reported -.-> view[cluster view: each leaf's last LSN and time, reporting or silent; global alerts; links to leaves]:::planned
  idle -.-> view
  operator([operator]):::actor -.-> view
  agent([AI agent]):::actor -.-> mcp[MCP: follows provenance hop by hop, hop limit, shard id → headless Service]:::planned
  mcp -.-> reported
  classDef event fill:#ff9f43,stroke:#b35900,color:#000
  classDef command fill:#54a0ff,stroke:#1e5fa8,color:#000
  classDef policy fill:#c8a2ff,stroke:#6a3fb0,color:#000
  classDef aggregate fill:#feca57,stroke:#a07800,color:#000
  classDef read fill:#7bed9f,stroke:#2e8b57,color:#000
  classDef actor fill:#fff7c2,stroke:#a09000,color:#000
  classDef planned fill:#ffffff,stroke:#666,stroke-dasharray:5 5,color:#000
```
