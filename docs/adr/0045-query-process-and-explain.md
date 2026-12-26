# 45. The query process explains a shard: a fold over the audit, followed without locks, one evidence contract

- Status: Accepted; amended 2026-12-17 by
  [0061](0061-one-word-per-state-one-colour-per-word.md): the derived claim
  `frozen_since` is now `quarantined_since`, `/status`' impact of a
  quarantine counts its open alerts "quarantined", not "frozen", and the
  pages spell every state as the domain does (`firing`, `ok`; a closed
  episode is `closed` with its cause, not "resolved"; a quarantined
  check's alert is `firing`, its `quarantined` marker beside the check's
  name, not "FROZEN"); amended 2026-12-18: the check page is one column at
  every width, and every page's headed sections are ruled 32 px apart
  ("The page's layout"). The text below is amended in place. Amended
  2026-12-18 by [0067](0067-facts-form-a-causal-dag.md) (planned; the
  text below not yet changed): the answers' `"role"` field is renamed
  `"relation"`, its values `"cause"` and `"context"` renamed `"about"`
  and `"during"`, when those answers next change, because a role is a
  position of a fact's cause and the old values collide with a cause's
  words; a relation belongs to the pair (fact, episode) and exists only
  in an episode's fact list, never in the WAL or the audit; and the
  `cause` string becomes an object, `signature` and `roles`. Amended
  2026-12-23 by [0076](0076-the-gates-run-in-parallel.md): the fast gate
  in "The pre-PR gate" holds 100% branch coverage without the fuzz file,
  which runs beside it with no coverage, not in a second full run. Amended
  2026-12-25 by [0038](0038-problems-are-facts.md): `DeliveryFailing` is now `DeliveryFailed`.
  Amended 2026-12-25 by [0082](0082-delivered-names-its-notifications.md): what is
  owed is folded with `ingest`'s own machine, with an outage or without
  ("Notifications owed"). Amended 2026-12-25: the icon sprite's three
  renamed symbols hold their shapes, its version carries its bytes' hash,
  and its Feather icons are all named ("The vendored files"). Amended
  2026-12-25: the status page says what is owed when no delivery problem is
  open ("What the status page says of what is owed"). Amended 2026-12-25 by
  [0085](0085-a-checks-definition-is-a-fact.md): `query` and `explain` read
  definitions from the audit and take no `--config`. Amended 2026-12-26 by
  [0064](0064-a-check-has-no-type-and-a-removed-check-is-removed.md) and
  [0086](0086-a-checks-removal-is-a-fact-that-cites-its-definition.md): a check's life is told
  by its definitions and removals, its state "dead" is `removed`, and the causes are `sample`,
  `defined check`, `dropped series` and `removed check`.
- Date: 2026-12-14
- Refines: [0032](0032-serve-and-query-are-separate-processes.md) (the
  query process exists: its first cut explains alerts; PromQL is still
  planned), [0031](0031-audit-log.md) (the audit is read by a second
  process, beside its writer), [0038](0038-problems-are-facts.md) (the
  problems a reader shows are the ones `/status` shows, from the same
  facts)

## Context

gregoreo's promise is alerting that can be replayed and explained. Before
this decision the explanation existed only as bytes in `audit.log` (ADR
0031) and as the open problems of `GET /status` (ADR 0038): every decision
with the sample that caused it, every delivery, every config, every
problem, and nothing that reads them back for a person or an agent.

What was wanted: a view of one shard that answers, at a glance, what is
burning (open alerts), what is broken in gregoreo itself (problems), which
checks run, which are blind (quarantined) and which were taken away (removed), and,
for each alert, why: the facts that opened and closed it, its deliveries,
and a chart of the series that decided it. The same answers must serve a
command line (`gregoreo explain`) now and an MCP server for agents later,
so that a page and an agent can never disagree about why an alert fired.

Constraints that shape the answer:

- Alerting must not slow down for it: the checks run in `ingest`'s write
  path (ADR 0001), and a heavy read there holds the GIL that `append_batch`
  waits for (ADR 0032).
- One source of truth: the WAL, with the audit derived from it (ADR 0018,
  0031). Whatever the view shows must be a fact or name one.
- Live equals restart, for the reader too: what a reader shows for audit
  LSN N equals what a fresh reader started over the same bytes shows.
- No third-party runtime dependency in the core, no JS build step.

## Options

- **A. A first cut of the `query` process** (chosen). A separate,
  read-only process that reads the files `ingest` writes. A UI read never
  competes with alerting, the reason ADR 0032 split the processes, and
  PromQL and the MCP server grow in the same process later. The cost:
  reading files another process is writing, which must be designed and
  tested as carefully as recovery.
- **B. Endpoints in `ingest`, beside `/status`.** The simplest: the state
  is already in memory. Rejected: it breaks ADR 0032, and every page view
  would compete with alerting for the GIL.
- **C. An export plus a static page.** The cheapest. Rejected: it shows a
  frozen moment, not the current state, and the export would be a second
  format to keep.

## Decision

### The process: `gregoreo query`

`python -m gregoreo query --data DIR [--host 127.0.0.1] [--port 9091]
[--cache-bytes N]`. Standard library only: `http.server`
threads, as `ingest`'s HTTP is. It opens every file read-only
(`DiskMedium(..., read_only=True)`), writes nothing, creates nothing and
takes no lock, so it starts whether `ingest` runs or not, and before
`ingest` ever wrote. It listens on 127.0.0.1 by default: there is no
authentication. A damaged audit or log is not an exit: `query` keeps what
it folded and says why it stopped following.

It holds one `LiveShard` (`application/live_shard.py`): an `Explorer` (the
audit followed into a `ShardView`, plus the definitions it holds)
and a `SeriesCache` (the WAL's series, followed, for charts). One poller
thread calls `tick` every 200 ms; request handlers and stream clients
read. `gregoreo explain` holds an `Explorer` alone, in-process, and prints
the same answers as text (or `--json`, the API's JSON).

The layers hold as everywhere in gregoreo: `domain` and `application`
never import `infrastructure`. `gregoreo.open_explorer`,
`open_series_cache` and `open_live_shard` (the facade) put the read-only
media and the followers together, as `open_tenant_store` does for the
store; a test holds the import rule.

### The state: a fold over the audit (`ShardView`)

The shard's state is a pure function of the audit entries up to an LSN,
as recovery's state is of the WAL. `ShardView` (`domain/shard_view.py`)
reads no clock, file or store:

- **Checks, by name.** A name is *live* while some identity of it
  (`name@version`) is defined and not removed since, *removed* when none is
  and one was, *quarantined* while some identity of it has an open
  quarantine. A name removed and added again is one check, with a gap
  between its live `periods`. A new version is the same check with a new
  definition: a page listing each version as its own check would list
  every edit as a removed check.
- **Alerts, as episodes.** An episode (`domain/episodes.py`, `Episode`) is
  one alert, (check name, group), from the FIRING that opens it to the
  transition or removal that closes it (`closed_by`: `sample`, `drop`,
  `defined` or `removed`), addressed by (check, `group_key`, opening LSN). `group_key`
  is the first 16 hex digits of the sha256 of the group's labels, length
  prefixed: URL-safe, fixed length, the same at every restart. A version
  change inside an episode (the old identity's `CheckRemovedEntry`, then
  the new one announcing FIRING with `Cause.CONFIG`, at the same LSN)
  continues it: the alert never stopped firing, only its definition
  changed.
- **Deliveries, matched exactly** by (check, version, group, lsn), and
  repeats (delivery is at least once) folded into the first, whose
  `also_at` keeps where each repeat is.
- **Problems, through `Problems` itself** (`domain/problems.py`), fed the
  audit's problem facts: one implementation of when a problem opens and
  closes, not two.
- **The timeline**: the facts that belong to no check and no alert (HA,
  delivery failing and restored, drops, retention, compaction, a config
  that changes no check).
- **Positions.** Every entry held carries its place in `audit.log`,
  (offset of its write, index in it), so any claim can be read back from
  the file.

`apply` is O(1) amortized per entry, plus the episodes an entry touches.
The entries the view shows are held in RAM for now (see Consequences).

### Following the files, without locks

Two followers, one per file kind, both read-only, both by offset, both
with the same rule for what they believe:

- **`AuditFollower`** (`infrastructure/audit_follower.py`) returns the
  entries of whole audit writes only: a write is the audit's atomic unit,
  and a write cut by `ingest`'s next start would be entries the audit
  never held. A poll costs what is new plus two anchor records read again
  (the header, for the log id; the last record returned, to prove the
  bytes before the offset are unchanged).
- **`LogFollower`** (`infrastructure/series_follower.py`) follows the
  active WAL segment and the catalog's newest generation the same way, and
  reads cold segments (`.seg` whole, `.col` by its block index) on demand.
  When the segment it followed is gone while newer ones exist (it slept
  past a retention), it folds the log again from the files, as a fresh
  start would: live then equals restart by construction.

**The second look.** Both followers judge each poll with one machine,
`SecondLook` (`infrastructure/second_look.py`): its states are an enum,
its transitions one table, `TRANSITIONS`, and a look from a state the
table does not leave (STOPPED) is refused (`IllegalLook`). A poll's
outcome is one of four: CLEAN, UNREADABLE (an `OSError`), DAMAGED (a
valid record after an invalid one, a record that does not decode) or
CHANGED (another log's id, bytes changed where the follower has read, a
file shorter than what was read, a file gone).

```mermaid
stateDiagram-v2
    [*] --> FOLLOWING
    FOLLOWING --> FOLLOWING: CLEAN
    FOLLOWING --> DOUBTING: UNREADABLE / DAMAGED
    FOLLOWING --> STOPPED: CHANGED
    DOUBTING --> FOLLOWING: CLEAN
    DOUBTING --> DOUBTING: UNREADABLE (any place)
    DOUBTING --> DOUBTING: DAMAGED elsewhere
    DOUBTING --> STOPPED: DAMAGED, same place, same verdict
    DOUBTING --> STOPPED: CHANGED
    STOPPED --> [*]
```

- **Damage is believed on the second look at the same place.** A
  writer's restart cuts a torn write and appends again inside the old
  size, so one look can see bytes that are not there a moment later.
  Until the second look a poll returns what was whole before the verdict
  (`doubt` says why); after it, `problem`, sticky.
- **An `OSError` is never believed.** An EIO, an EMFILE or a permission
  flapping during a remount says nothing about the log, and a reader
  that stops on one stays stopped for a fault that passed a second
  later. It stays a doubt, read again on every poll, for as long as it
  lasts, and the next clean poll clears it. The cost accepted: a file
  made unreadable for good reads as "retrying" for ever, never as
  stopped; the header says so, with the error, on every page.
- **A change is believed at once.** Another log, rewritten bytes or a
  shorter file is not a torn write a moment can heal: a second look
  would only delay the same verdict.

Options were failing at once (a dashboard that cries wolf at every
restart of `ingest`), a count of polls or a time (a parameter to tune),
believing an `OSError` on the second look as damage is (a transient
fault twice in a row stops the reader for good), or this, which needs
no parameter.

**While a poll is in doubt.** The header says "retrying" and a banner
names each doubt with its error (`audit.log could not be read (…);
retrying`). A series poll that stopped short leaves the cache without
what the log appended past it, while the audit, polled in the same tick,
may already name a series defined there. A chart that finds no series
then says, with the error the follower met:

```
the series log could not be read on the last poll ([Errno 5] Input/output error); it is read again on the next one
```

never "no series": the series exists, the log could not be read. Nor
"the log refused the read", which a chart says once a failure is
believed: a doubt is its own refusal, `LogInDoubt`, whose text
`series_window` shows as it is. A series the cache holds answers its
points, with a note (`the series log could not be read on the last poll
(…); the chart may end short`): the points are
true, and only what came after the failed read is missing. `doubt` is a
member of the follower port (`LogFeed`), None after a clean poll and
while stopped. Options were believing the first failure (a transient
read error would stop the reader for good), folding the audit only after
a clean series poll (one bad read would stall the whole view) or this.

**The order of a tick**: read the audit (bounded: at most 1000 whole
writes), then poll the series cache, then apply the audit read. `ingest`
writes a batch to the WAL before its audit entries, so every entry folded
was read before the series poll began, and its WAL record precedes it: a
chart never says "no series" for an alert the view shows. Folding the
audit before the poll, or polling first and reading the audit after, each
leave such a gap.

**What it checks less than a local start does.** Neither follower checks
the chain hash, older segments' files against the manifest, or a `.col`'s
physical hash; a cold segment is checked as it is read (frames, CRCs,
header, whole). Damage in history not read yet is unseen until it is read.
`gregoreo verify` reads it all, and a background scrubber is planned for
that job.

### The series cache, and what it holds in RAM

A chart read the log the way a local start does (the hot tail decoded
whole: up to two 64 MiB segments) for every chart. Options were that read
per chart (correct, O(log) per chart), a cache of answers by episode and
LSN (still a full read per new answer, and per poll for an open
episode), or a long-lived follower that keeps the series in memory
(chosen): O(new records) per poll, O(window) per chart. Choosing the
complexity class is design, not the micro-optimizing ADR 0022 leaves to
the Rust version. The fresh read (`LogSeries`) stays in the code as the
cache's oracle: the tests compare every answer with it.

`SeriesCache` (`application/series_cache.py`, its state's fold in
`application/series_state.py`) holds:

| what | where | bound | cost |
|---|---|---|---|
| the hot tail: per segment, per series, timestamps (u64) and values (float64) in two arrays | always in memory, `hot_bytes` | two segments; NOT under `--cache-bytes` | 16 bytes a sample, plus about 344 bytes per series per segment; about 0.65 x the segments' bytes at 1000 scraped series (63 MiB for two 64 MiB segments); about 690 MB for a million series with few samples each |
| older segments: a `.seg` decoded (whole when its bytes fit the budget, else only the series asked for), a `.col`'s block index and the blocks a window reached | an LRU of whole segments, `cold_bytes` | `--cache-bytes`, 256 MiB by default; evicted least recently used first | what was decoded; one decode per segment in flight beside the budget |
| the catalog's definitions and drops, and the hot tail's | always | the catalog | per series |
| the manifest, and the oldest segment's newest time per series (`beyond_retention`) | always | the retained segments | per segment, per series |

Eviction never changes an answer: what was evicted is read again from its
file when asked for. A load is made once however many reads want it at
the same time (single-flight); a read takes the lock for what is in
memory and reads files without it, so a cold read never holds up the
poller or another read.

### The evidence contract

`application/evidence.py` builds every answer: an episode's evidence, a
check, the shard, a timeline page. `gregoreo explain`, the API, the page
and the planned MCP server are thin clients of these functions. **This
shape is the contract every future check operator meets**: whatever
decides an alert must leave facts that read as these rows, so a new
operator (an aggregate, a rate, an absence) adds rows, not a new answer
shape.

- **Every claim is a fact or names one.** A row in `facts` is an audit
  entry, with its LSN and `position`. A claim computed from facts is a
  *derived claim*: an object with `"derived": true` and `"fact"`, the LSN
  of the fact it rests on, so a reader can check it. Two exist:
  `quarantined_since` (a quarantine of the identity the episode is held under:
  nothing evaluates it from the failed LSN on) and `blocked_by` (why its
  decisions that are owed wait: an open delivery problem).
- **Two roles** on an episode's facts, from the reason the fold joined
  the fact to the episode: `"cause"` (it names this alert, or ends a
  problem that did) and `"context"` (it happened while the alert was open:
  an HA leader change joins every open episode; it is often why an alert
  closed, but it is about none of them). Options were no role (an agent
  would read a leader change as something this alert did) or one role per
  kind (a vocabulary that grows with every kind). A new fact kind picks
  one of two.
- **One `cause` vocabulary** on decisions: `sample`, `defined check`,
  `dropped series`, `removed check`.
- **`inputs`, a list**, on every decision: the samples that decided, each
  `labels`, `value`, `timestamp`. One today for a sample's decision, none
  for a config's announcement or a drop's closing; an aggregate operator
  or a debounce window will list several here, without a new key.
- **Times carry their clock**: `"clock": "data"` (sample time) or
  `"wall"` (a config, a delivery, a drop's closing). NaN is the string
  `"NaN"`; labels are objects; every key is always there.
- **`definitions`, by identity.** Each identity the episode's decisions
  name gets an entry: the definition the audit holds for exactly that
  identity (`CheckDefined`, ADR 0085), of a removed check too, else
  `"definition": null` with a note, "definition not recorded". A decision is
  never paired with another version's definition. One of another semantics
  number is given as it is stored, with a note that names the number.
- **`pending`** says `"recorded from the next release"`: no fact records a
  series over its threshold and waiting for its debounce, so nothing is
  shown and nothing is guessed from samples.

An episode whose version a config changed while it was open, from a real
store (`hot` over `temp` fired at 0.95 under threshold 0.9; a config moved
it to 0.8; 0.5 resolved it), with only the definition of the 0.8 version in the log:

```json
{
  "lsn": 1272,
  "check": "hot",
  "version": "a7bd412dd97dd2a3",
  "identity": "hot@a7bd412dd97dd2a3",
  "definitions": {
    "hot@fd981b52d3db3b2d": {
      "definition": null,
      "source": null,
      "note": "definition not recorded: the log holds none for hot@fd981b52d3db3b2d"
    },
    "hot@a7bd412dd97dd2a3": {
      "definition": {
        "type": "threshold",
        "semantics": 1,
        "name": "hot",
        "matcher": {
          "__name__": "temp"
        },
        "threshold": 0.8,
        "debounce": null,
        "resolve_debounce": null,
        "max_gap": null,
        "independent_by": [
          "host"
        ]
      },
      "source": "config",
      "note": null
    }
  },
  "group": {
    "host": "a"
  },
  "group_key": "a636c0d9d02440df",
  "opened": {
    "lsn": 469,
    "at": 1765000000000,
    "clock": "data",
    "cause": "sample",
    "identity": "hot@fd981b52d3db3b2d",
    "inputs": [
      {
        "labels": {
          "__name__": "temp",
          "host": "a"
        },
        "value": 0.95,
        "timestamp": 1765000000000
      }
    ]
  },
  "closed": {
    "lsn": 1150,
    "at": 1765000120000,
    "clock": "data",
    "cause": "sample",
    "identity": "hot@a7bd412dd97dd2a3",
    "inputs": [
      {
        "labels": {
          "__name__": "temp",
          "host": "a"
        },
        "value": 0.5,
        "timestamp": 1765000120000
      }
    ],
    "drop": null
  },
  "quarantined_since": null,
  "blocked_by": null,
  "facts": [
    {
      "kind": "transition",
      "lsn": 469,
      "at": 1765000000000,
      "clock": "data",
      "role": "cause",
      "position": {
        "offset": 317,
        "index": 1
      },
      "identity": "hot@fd981b52d3db3b2d",
      "from": "ok",
      "to": "firing",
      "cause": "sample",
      "inputs": [
        {
          "labels": {
            "__name__": "temp",
            "host": "a"
          },
          "value": 0.95,
          "timestamp": 1765000000000
        }
      ],
      "drop": null
    },
    {
      "kind": "check_defined",
      "lsn": 698,
      "at": 1765000060000,
      "clock": "wall",
      "role": "cause",
      "position": {
        "offset": 650,
        "index": 0
      },
      "identity": "hot@a7bd412dd97dd2a3",
      "change": {
        "from": "hot@fd981b52d3db3b2d",
        "to": "hot@a7bd412dd97dd2a3",
        "difference": null,
        "note": "definition before: not recorded (hot@fd981b52d3db3b2d)"
      },
      "again": false
    },
    {
      "kind": "transition",
      "lsn": 900,
      "at": 1765000000000,
      "clock": "data",
      "role": "cause",
      "position": {
        "offset": 866,
        "index": 2
      },
      "identity": "hot@a7bd412dd97dd2a3",
      "from": "ok",
      "to": "firing",
      "cause": "defined check",
      "inputs": [],
      "drop": null
    },
    {
      "kind": "transition",
      "lsn": 1150,
      "at": 1765000120000,
      "clock": "data",
      "role": "cause",
      "position": {
        "offset": 1231,
        "index": 1
      },
      "identity": "hot@a7bd412dd97dd2a3",
      "from": "firing",
      "to": "ok",
      "cause": "sample",
      "inputs": [
        {
          "labels": {
            "__name__": "temp",
            "host": "a"
          },
          "value": 0.5,
          "timestamp": 1765000120000
        }
      ],
      "drop": null
    }
  ],
  "deliveries": [
    {
      "lsn": 591,
      "at": 1765000000000,
      "clock": "wall",
      "position": {
        "offset": 529,
        "index": 0
      },
      "also_at": [],
      "decision_lsn": 469,
      "identity": "hot@fd981b52d3db3b2d",
      "state": "firing",
      "recipient": "alice",
      "channel": "slack",
      "target": "#ops",
      "reference": "ref-469"
    },
    {
      "lsn": 953,
      "at": 1765000060000,
      "clock": "wall",
      "position": {
        "offset": 1037,
        "index": 0
      },
      "also_at": [],
      "decision_lsn": 900,
      "identity": "hot@fd981b52d3db3b2d",
      "state": "ok",
      "recipient": "alice",
      "channel": "slack",
      "target": "#ops",
      "reference": "ref-900"
    },
    {
      "lsn": 953,
      "at": 1765000060000,
      "clock": "wall",
      "position": {
        "offset": 1037,
        "index": 0
      },
      "also_at": [],
      "decision_lsn": 900,
      "identity": "hot@a7bd412dd97dd2a3",
      "state": "firing",
      "recipient": "alice",
      "channel": "slack",
      "target": "#ops",
      "reference": "ref-900"
    },
    {
      "lsn": 1272,
      "at": 1765000060000,
      "clock": "wall",
      "position": {
        "offset": 1443,
        "index": 0
      },
      "also_at": [],
      "decision_lsn": 1150,
      "identity": "hot@a7bd412dd97dd2a3",
      "state": "ok",
      "recipient": "alice",
      "channel": "slack",
      "target": "#ops",
      "reference": "ref-1150"
    }
  ],
  "pending": "recorded from the next release"
}
```

**Problem rows are `/status` rows minus `impact` and `remedy`.** The
shard answer's `problems` are serialized by `/status`'s own serializer
(`application/status_json.py`), `cause` included. `impact` (alerts quarantined,
notifications pending) is `ingest`'s live queue state, which no audit
entry holds; deriving it from the audit would be a second reading of the
store's pending queue, one a restart filters and a live store does not:
two answers for one problem. What the audit can show, the fact and the
alerts it holds or blocked, is in the evidence (`quarantined_since`,
`blocked_by`).

### The API, and the `reader` object

```
GET /api/shard                                      what burns, what is broken
GET /api/checks/{name}                              a check and its episodes
GET /api/alerts/{check}/{group_key}/{opening_lsn}   an episode's evidence
GET /api/timeline?before=LSN&limit=N                the shard's facts, newest first
GET /api/series?check=&group_key=&opening_lsn=      an episode's chart
GET /events[?after=ID]                              the live stream (SSE)
```

Every answer carries `lsn`, the last audit entry folded. A chart is
named by its episode, never by labels: the API can't be asked to chart a
series as if an alert were about it. An episode opened by a config names
no series, so it has facts and no chart. Refusals are JSON (400, 404, 405, and
the standard library's 414, 431 and 505) and change nothing.

`/api/shard` also carries `reader`: how this process follows the shard.

```json
{
  "reader": {
    "caught_up": true,
    "audit_problem": null,
    "series_problem": null,
    "poller_failure": null
  }
}
```

`caught_up` is false while the first fold (or a burst) is still being
read in bounded chunks; `audit_problem` and `series_problem` are the
followers' sticky problems; `poller_failure` is a bug in a tick, after
which the answers stay those of the last good fold and say so. Options
were an exit (a dashboard gone for one damaged file) or an HTTP error per
answer (no answer at all where most of it is true); a reader state beside
true answers says what is known and what is not.

### The page: server-rendered HTML, htmx and SSE

The page is HTML rendered by the server (`application/fragments.py`,
`pages.py` (a check's page), `alert_page.py` (an alert's), `page_parts.py`, `marbles.py`, `marble_fold.py`, `strips.py`, `svg_parts.py`,
`svg.py`) from the same answers the API gives.
The live stream is Server-Sent Events: each tick that folded live changes
keeps a delta; an event carries the page's fragments that the delta can
change, swapped by htmx out of band. An event's id is the position of the
last entry it carries, so a reconnect's `Last-Event-ID` resumes exactly.

Options for the page:

- **React (or another SPA framework) over the JSON API.** A build step and
  a dependency tree the project refuses, and, worse, a second
  interpretation of the facts: the client would decide how a fact reads,
  which rows an episode shows, what a derived claim says. Two
  interpretations drift.
- **Vanilla JS over the JSON API.** No build step, the same second
  interpretation, written by hand.
- **Server rendering with htmx and its SSE extension** (chosen). The
  facts are interpreted once, in Python, and the page, the API, `explain`
  and later the MCP server all show that one interpretation. The browser
  only swaps HTML; the page's own script (`static/shard.js`) is a few dozen
  lines: it moves the stream's URL to each event's id, drops an older
  timeline page that a delta made stale, marks a row a delta changed
  for a moment, and on an open episode's page shows the newer facts
  indicator. The alert page's (`static/chart.js`) shows the chart's
  point readout and replays the marble diagram, from what the server wrote.

Options for the stream were polling each section every 2 s (every client
asks whether anything changed or not, up to 2 s late), WebSocket (two-way,
which nothing here needs, and a handshake the standard library lacks), or
SSE (chosen): one long GET, server to browser, reconnecting by itself.

**The vendored files**, unchanged from their npm tarballs
(`package/dist/<name>`; the icons a subset of `package/sprite.svg`), pinned in `infrastructure/static_files.py` and
held to these hashes by a test:

| file | package | version | sha256 | license |
|---|---|---|---|---|
| `htmx.min.js` | `htmx.org` | 2.0.11 | `d6fdc75f204e6bdefa99b69bf1e6d4ac69b8a364f77929f45c13476b4000f717` | 0BSD |
| `sse.js` | `htmx-ext-sse` | 2.2.4 | `3b5992a541619babefc4c169505af474df5c3039da51e59b96ccf9241ecd61d2` | 0BSD |
| `icons.svg` | `lucide-static` | 1.91.0-80e6eba4 | `80e6eba4c664b8a6f166a2eb463796c9384a63f7b9c08a2eae92b9bfec838536` | ISC (Lucide Icons and Contributors); MIT (Feather, Cole Bemis) for `check`, `circle-pause`, `circle-x`, `clock`, `server`, `trash-2`, `triangle-alert` |
| `icons.LICENSE` | `lucide-static` | 1.91.0 | `b495047bd93a9b06913511076f504daba17d5bbeb3e0650f3bb53a4220329c57` | ISC (Lucide Icons and Contributors); MIT (Feather, Cole Bemis) |

`icons.svg` is a subset of the release's `package/sprite.svg`: the 22
symbols the pages use, their shapes unchanged, under a licence comment
naming both licences (the release's own said ISC alone) and a comment
saying what the subset is. The hash is the subset's. Lucide is ISC;
seven of the symbols used (`check`, `circle-pause`, `circle-x`, `clock`,
`server`, `trash-2`, `triangle-alert`) are derived from Feather and
stay under its MIT licence; the release's LICENSE lists three of them by
their old names (`pause-circle`, `x-circle`, `alert-triangle`). The release's
LICENSE (`package/LICENSE`), holding both texts, ships unchanged beside
the sprite as `static/icons.LICENSE`, pinned like the others (not
served: the server serves only the types a page loads). An icon is
`<svg class="i" aria-hidden="true"><use href="/static/icons.svg?v=1.91.0-80e6eba4#name"/></svg>`,
always beside the words it stands for. Its URL is one constant
(`page_parts.ICONS`), not the page's versioned assets: an icon sits inside
fragments the stream sends, and a delta must equal a fresh render byte for
byte, while the stream's renderers are built without the page's assets.
`query` serves the sprite under its vendored version, the one in the
constant.

Amended 2026-12-25: three of the symbols, `file-warning`, `trash-2` and
`triangle-alert`, are in the release only as old names, each a `<use>` of
another symbol (`file-exclamation-point`, `trash`,
`triangle-exclamation-point`). Copied as they stood, without those targets,
they drew nothing: a gap on the page, with no request failing. Decided: each
holds the shapes of the symbol it points at. The other option, adding the
three targets to the subset, leaves a browser one more reference to resolve
inside a sprite it already reaches through a `<use>`, for symbols nothing
else uses. `x`, which no page used, is dropped: a test holds every symbol to
one the code names.

Decided with it: the sprite's version is the release's followed by the first
8 digits of the file's sha256. The file is a subset, so its bytes can change
while the release stays the same, as they did here; under `1.91.0` alone a
browser holding the empty icons would have kept them for the year they were
cached. The cost is that a change to the sprite changes the hash and the
version in `static_files.py`, the constant and the table above; tests hold
them together.

Vendored, not fetched from a CDN: the page must work on a host with no way
out, and must run exactly the bytes that were reviewed. The page's
Content-Security-Policy allows only this server's own files, no inline
script and no eval (htmx runs with `allowEval: false`); static files are
served with a year's `immutable` cache under a `?v=` that changes with
their content.

### The pages are a status board: one question each

Decided: each page answers one question at first glance, and every picture
tells the truth about the model.

- **The status page: is anything wrong, and does anyone know?** First after
  its path (its one crumb, "status", the page's heading), a banner per
  open problem with its impact counted from the very rows the page lists
  below it (a failing delivery: how many
  notifications are owed, below; a quarantine: how many alerts it holds), its
  age, its error and a link that lands on its fact (a delivery's on the
  timeline, a quarantine's on its check's page). A log the reader can't
  read is a banner too, right after them (`log_unreadable`), carried by
  the reader's own event. Then the open alerts, the page's whole width
  (each with its value against its threshold, since when, how long it
  has fired so far, and "sent ✓", "owed" or "not sent ✗"), and under them, side
  by side where the screen holds both, a checks table (a row per check:
  its state as a badge with its count of open alerts, its history strip,
  how many of its open alerts were sent) and the shard timeline,
  newest first. The open alerts sat in the checks' column, half a
  1440 px screen: a since said with its day took three lines there, a
  short alert five lines tall, beside the timeline's short rows; across
  the width a row is one line, its since a second.
- **A check's page: how is this check behaving?** Its path, `status ›
  <check>`, the check's name its h1 with its state's badge (firing with
  its count, quarantined, removed, ok), and under it what it watches (`> 0.9 on
  temp, per host`), a row per series it fired for (its
  state, for how long, `×N / 10 min` when it flaps, and its history
  strip, agreeing by construction: the badge is the strip's last
  segment; those with an open episode first, then by their last change,
  newest first, ties by group key: by first opening, a series firing now
  sat below every quiet one that fired before it), its episodes (open
  ones first, then closed ones by their closing's LSN, newest first,
  across every series (a closing by a sample is in data time and one by
  a removal in wall time, which do not compare; the log's order does),
  each with how long it fired, and "not sent ✗" on one that was
  not sent ("Notifications owed"), closed ones included; a closed one is `closed` with its
  cause (`closed · sample`), never a green ok, since ok is a check's state
  and a closed alert is no check; three or more closed of
  one series next to each other are one line, with how long each lasted: a
  series' run gives way where another's closing falls between), its definitions
  collapsed, its own facts newest first.
- **The check page's lists are paged.** The series, the episodes and the
  check's own facts are each served `PAGE_ROWS` (50) rows a page, the
  timeline's page size, the page in the URL (`series_page`,
  `episodes_page`, `facts_page`, from 1), so a link shows the same rows;
  each pager's links keep the other lists' pages. The definitions are
  not paged: they grow only with the check's own config versions (a
  changed definition is a new check), not with its history.
  Open rows sort first, so the pages walk them first. The headings count
  the whole list (`series · 1240`). A pager is always shown, `page 1 of
  1` included (an empty list too: pages are `max(1, ceil(rows / 50))`),
  with the rows it shows (`1–50 of 51`, or `0 rows`); a link with nowhere
  to go stays in its place, `aria-disabled` and with no `href`. Options
  were every row (a check with thousands of series drew a strip each, the
  page's cost growing with the history), a script that loads more (no
  link reproduces it, and the page runs without script) and server pages:
  chosen, a page drawing at most `PAGE_ROWS` rows and strips whatever the
  list. A page past the last answers the 404 page and a malformed page
  number a 400 page, each with the way back; the route's other refusals
  stay JSON, since no link a page writes makes them.
- **A fact's id is its record's LSN and its place in it.** Every fact row
  is `f-<lsn>-<index>` (the audit's `position.index`), a decision's row on
  an alert page `d-<lsn>`. One record may hold several facts (a
  definition, and the alerts that go on under it), and by LSN alone
  a page held two equal ids, a link reaching the first only. A problem
  banner links to its fact's real place, read from the audit (a quarantine
  is its own record but shares the audit write of the batch that raised
  it, after that batch's transitions: index 1 or more); an alert card's
  link to the shard timeline, which holds one fact per LSN, targets index
  0; the live timeline's trim deletes each row by its full id. A failing
  delivery's banner links to its row while the row is among the status
  page's newest timeline rows, and to the timeline's own page from its
  fact down (`/timeline?before=LSN`) once newer facts pushed it off: an
  outage during which an operator retires a page of hosts would
  otherwise leave the banner pointing at nothing. Options were keeping
  the fact on the status page while its problem is open (a row out of
  order, which the live trim and every older page would have to know
  of, or a second element with its id) or linking to the stream's
  fragment (no style, no way back). While a problem is open, new
  timeline rows re-render the banners, so a live page's link moves when
  its row is trimmed. An alert page links to a timeline fact (the
  failing delivery its decisions wait behind, in its who knows card)
  only by the permalink `/timeline?before=<lsn + 1>#f-<lsn>-<index>`,
  never `/#…`: the log below an LSN never changes, so the link holds for
  as long as the page is kept open, where the status page's rule, read
  once at render, dangled after newer facts. A live open alert page is
  planned; its links stay permalinks. The timeline's page carries the
  log's newest sample time (`data-newest`), so its moments say their day
  as the status page's do, and says "no facts below LSN N" when empty.
  A malformed `before` on it is a page's bad address, the HTML 400 page
  with the way back, as a check page's malformed page number is (its
  echoed value wraps on a phone); a missing one stays JSON. A pager's
  link ends with its list's section (`#series`, `#episodes`, `#audit`),
  and an end with nowhere to go is a `<span aria-disabled="true">`, not an
  `<a>` with no `href`. A page number of any length past the end is the
  same 404 as the first page past it.
- **An alert's page: why did it happen, and who knows?** Its path is its
  heading, the largest text above the chart, 22 px from about 1440 px and
  down to 16 px on a 320 px phone (`clamp()`, so the path takes two short
  lines there, not three of 99 px): `status › <check> › <group> ›
  <opening> <state>`, the group's crumb only for a check that groups by
  labels (a check that groups nothing has one group, and "(one group)"
  took a phone's whole line to say nothing). The crumbs above the
  page are links where there is a page to go to, muted; the last is the
  h1, which names the episode, not the check: its opening time, in the
  text's colour, and its state badges. The path wraps between crumbs,
  never inside one (the h1's time and badges may take two lines), no
  crumb wider than the screen, and stands at least 24 px over the cards. The check is
  named once above the chart, as a crumb, and the opening time once, in
  the h1. Options were a breadcrumb over an h1 (two lines, and the
  opening's time said in both) or this. Then three cards (why: the
  deciding value against the threshold; status, headed "current status"
  while the episode is open and "status" once it is closed: the episode's
  state, how long it has fired so far while open, and once closed when it
  closed and how long it lasted; who knows: each delivery with its wall
  time, or "not sent ✗" since the first decision that was not). Each number
  is said once, and each card that states a fact ends with that fact's
  evidence line, `LSN n`, linked to its row. The check's own card went
  (the check is in the path and the title), and so did a since card,
  whose one line, the opening's time, the h1 says; the opening's LSN is
  why's evidence line. Then a chart fitted to the episode, each
  decision's dot carrying its word beside it, at the
  dot's place plus a px offset so it stays there at every width, and
  ending at the dot near the right edge so it is never clipped. A dot is
  a fact, so its word is its edge's name in the past tense: `fired`,
  `closed`, or `pending entered` and `resolving entered` for a debounce's
  wait; `firing` beside the opening's dot read as the check's state. The
  word is looked up by the state the decision enters, so it is the edge's
  past tense for every edge recorded today (OK to FIRING and back); a
  decision from RESOLVING back to FIRING, an aborted resolve, would read
  `fired`, though nothing fired. Naming such an edge needs the word keyed by
  both states, which waits for phase facts in the log. The
  state words (FIRING, OK) stay with what lasts: the strip's segments and
  the chart's red band. Its time axis has a tick at each dot, besides its
  start and end (see "The page's layout"); no text of the chart over
  another; its time
  strip (each event the sprite's icon for its kind, the facts
  list's and the banners': one mark for one thing; an icon that would
  overprint its neighbour is nudged an icon's width, right, or left from
  the strip's edge), with no legend: each segment and each icon is an
  image of its own whose title names its state or its fact. Then a marble
  diagram per edge drawn at the page's text size, full width, and under
  it two columns: the episode timeline, headed "timeline" (its facts in
  audit order), and the definition of each version the episode ran under,
  open, each with the LSN of a version change inside the episode; where a
  definition came from (today always the config) is in its identity's
  tooltip, not on a line of its own.
  The page is the evidence as of one LSN, which its header names, and is
  never patched live. An open episode goes on, though, so its page listens
  to the status page's stream (`/events`) from the position it was
  rendered at, and shows a hidden link, "newer facts · reload" (the newer
  facts indicator, a polite live region), once a delta names a fact of
  its episode: its check (`data-fact-check`) and its group key
  (`data-fact-group`), or no group for a fact of every episode of the
  check (a removal, a quarantine). Matched on the check alone, a per-host
  check's page lit for every host's fact. The page listens by
  `hx-trigger="sse:delta"`, which hands the message to no swap: an
  `sse-swap` element's message goes to htmx's swap, whose out-of-band
  part `hx-swap="none"` does not stop, and a delta's trim deleted fact
  rows of the episode timeline by their ids. A closed episode's page
  opens no stream. Options were patching the cards live (a second kind of
  delta, rendered per page and per follower, for pages mostly read once)
  or no sign at all (an open page left on screen goes stale without a
  word).
- **Every page's header bar**: the logo about 28 px high and the wordmark
  at 16 px on the left, and right after them which LSN the page is as of,
  muted (on the right, across a wide screen, it was easy to miss),
  12 px of padding above and below and a hairline rule under it, so the
  page has a first thing to look at and the header reads apart from the
  page.

The rules every page keeps:

- **A state is colour plus an icon plus a word.** A badge is never colour
  alone, and an icon is never alone (it is `aria-hidden`; the words are
  what a screen reader reads).
- **Every time says its zone and its clock.** `10:42:00 UTC data` or
  `10:42:05 UTC wall` as served, in a `<time>` whose title holds the ISO
  time; two clocks are labelled, never merged (docs/gotchas.md). A script
  says each time again in the reader's zone, chosen by a `local | UTC`
  toggle (ADR 0055).
- **No sentence on screen**, outside tooltips and empty states: labels,
  numbers and states, the explanations in titles. A test reads every
  visible run of text for one.
- **No full hash on screen**: a version or a group key is cut to four
  digits, whole in the title.
- **No motion on load**, none under `prefers-reduced-motion`, and none that
  loops: a row a delta changed flashes once; a keyed row moves from its
  old place to its new one (htmx runs a board delta as a view transition,
  and `shard.js` names each row from its `data-key`, hashed into a CSS
  identifier); a banner slides in and collapses out. The page itself (the
  view transition's root) never fades or cross-fades, and the reader's
  state, every few seconds while catching up, swaps with no transition
  (`transition:false`) through an element of its own.
  The one flash a load may run is where a link lands (`:target`): it is
  outlined and flashed once, and kept clear of the header
  (`scroll-margin-top`); under reduced motion the outline stays and the
  flash goes.
- **A phone gets its own layout**, not a scaled-down one: nothing is fixed
  wider than 375 px, and the alert page carries a second chart, a second
  strip and a second marble diagram per edge laid out for 343 px, whose
  text is 11 px on a phone (the wide ones scaled to that width would draw
  it at 5 to 8 px). The phone's diagram shows five columns, the wide one
  twelve.
- **A strip under a chart is the chart's axis**: it maps data time onto the
  chart's own plot edges (`svg.plot_x`, the y ticks' gutter left blank),
  so a FIRING segment starts under the chart's red span. An open
  episode's series that went quiet before the chart's end says so: a
  muted `last sample HH:MM:SS data` where its line ends, and a hatched
  band from there to the plot's edge, never a line carried on.
- **The version lane only when the version changed inside the window**: one
  band naming the version the header already names is noise.
- **A row's history strip is bucketed**, on one axis per page. Every row
  strip of a page shares [lo, hi) of LSNs (the status page's ends just past
  the checks' last fact, a check page's at its answer's LSN), cut into at
  most 63 columns, each its worst state (quarantined over firing over ok
  over removed), and a cap at the end, 12 units wide, in the state now: at most
  64 segments whatever the history. Measured before: the checks section
  of two checks was 21 KB at 6 flaps, 96 KB at 60 and 342 KB at 240,
  re-sent with every decision; bucketed it stays under 16 KB, a
  decision's delta under 24 KB, and 180 more flaps add under 512 bytes
  (LSN digits), held by a test. That restores the O(1) delta the board's
  sections were measured at. The cost: a column of many LSNs shows its
  worst state only (a flap inside it reads as FIRING throughout); the
  check's page lists every episode. A row strip fills its cell
  (stretched, `preserveAspectRatio="none"`), so it carries no glyph to
  distort: the state is its colour and its height (taller is worse), its
  title, and, now, the badge beside it. A column's title counts the
  row's transitions inside its LSNs (`FIRING · LSN 4310 to 4402 · 6
  transitions`), so a column that hides a hundred flaps says so; a column
  with none says no count, and the cap none. On the other strips a segment too
  narrow for its glyph carries none, so slivers never pile glyphs into a
  smear.
- **Every link lands on its fact.** A decision's marble links to its
  fact's row (`#d-LSN`) on the page that holds it: this episode's, or the
  neighbour episode's page for the decision before or after it.
- **The chart is fitted to the episode**: a lead-in back to where the wait
  began (the last sample at or below the threshold) and at least half the
  episode, a tail of half the episode past its closing, an open one's to
  the newest sample. A five-second episode drawn in a ten-minute window is
  a sliver (docs/gotchas.md). Its y ticks are round numbers (1, 2, 2.5 or 5
  times a power of ten, computed in decimals: 0.3, not
  0.30000000000000004), the step the smallest whose texts fit the
  gutter's four characters in one form per axis, every tick written whole
  or every one with one SI prefix (`1.5G 1.6G`, `899m 900m`), and the y
  range grows to the outer ticks. A narrow range near
  a long value (`0.8985`) ran past a phone's picture. A wider gutter was
  rejected (it is the strip's too, so a chart and its strip start their
  time at one x), and so were fewer digits (a number off its gridline).
  The cost: a very narrow range gets coarse ticks, the exact value in
  the dot's title and the readout. The threshold line says `> 0.9`, the opening
  decision says `fired`, and a hover or the keyboard shows the value and
  time of the nearest plotted point (focus alone shows one, the arrows
  move it, Escape hides it; a chart with no point takes every key and
  shows nothing): the server writes each vertex's time
  and value (`data-t`, `data-v`), and `static/chart.js` shows them as
  text, computing nothing.

**The marble diagram is the docs' notation**, on the page. The rows the
docs draw a check's behaviour in (docs/checks.md; tests/marble.py runs
them) are the rows an alert's page draws around each edge (its opening,
and its resolving when a sample closed it): the samples' values, the
check as an operator in a check file's words, the window's count, the
phase (OK, PEND, FIRE, RESOLV), and what was notified (● FIRING, ○ OK,
✗ a decision not sent). Each diagram is drawn by the version of the check
that made its decision: an edit that leaves an alert on has one version
open it and another close it. A version whose definition is not recorded,
or is of other semantics, has no diagram, and the section says why. The
notifications are the audit's decisions, never the fold's own, and of the up
to two samples after the edge only those that its version decided are drawn:
the diagram ends where a definition changed the check. That is after the last
sample folded before the change, where the audit has its time (the change
left, opened or ended an alert), or at the first sample where the fold and
the audit disagree on a notification. A change that leaves neither is not
seen. A group of several series can end a diagram with no change (the series
drawn falls, another keeps the alert on), and so can a damaged log, which
`verify` tells. Of two decisions at one data time only the alert's own is
drawn. A diagram is withheld, with the reason, when the series drawn has no
sample at the decision's time (retention deleted it: the audit is kept, the
samples are not) or when another series of the group decided: the nearest
sample would be marked as a decision that it did not make. An opening that a
config made has no diagram either, as no sample made it: the config's version
had folded the samples there were from a start that no fact records, so any
start drawn would be a guess. Known limit: the phase row is folded again from
the samples and not read from the audit's phase entries (ADR 0049). Reading them
is the repair: it needs no guessed start and no cut where the fold and the audit
disagree. Options for the
samples after the edge were none (what the machine did next is
lost) or the new version's fold from the change on (two rules in one
diagram). The page folds the check's own `evaluate` over
the chart's samples, from a sample whose state is known without the
series' history (the last one at or below the threshold before an
opening, the last one above it before a resolving), and a test holds the
rows equal to the docs' engine over the series' every sample. The chart
reaches back one debounce's span, which under a `Duration` debounce starts
one sample into the wait; so the page reads one more window as long
before it (`chart.lead_window`), and the chart's answer stays as it is. A
fold that still starts inside the wait would put the edge where the
machine had not decided it yet (PEND where the audit says FIRING): such a
diagram is not drawn, and the section says why (the honesty guard). A
wait longer than the diagram's columns is cut after its first two, one
marble counting what it skips; a gap between two samples past the
check's `max_gap` breaks the input line there. A replay
button reveals the columns one at a time; each decision links to its
fact. Options were a state diagram of the automaton (true of every check,
so it explains no one alert), a table of the samples (the same numbers,
without the machine's rows) or this.

**Layout B was rejected.** The alternative was a dense list of every alert,
with the selected alert's detail beside it (the master-detail of an
inbox). It reads well once a reader knows which alert to look at, but
"is anything wrong, and does anyone know?" hides in a line of the top
bar: a failing delivery or a quarantine is one more line among the
alerts, not the first thing seen. Layout A (this) puts the answer first,
as banners with their impact, and the evidence under it.

**The facts' words are split into parts** (`fact_text.parts`), each its own
block on screen: partly for the page's words audit (a decision's words
carry the series' labels, data that can be any word, and the audit reads
runs between blocks), and so that a label never runs into the page's own
words. Cut by the formatter at its own separators, never by searching the
text: a value holding `: ` would give its row another shape than its
neighbours'.

**No doubt marker on the board's rows.** A doubted poll (see "While a
poll is in doubt", above) could mark every row the poll might touch.
Decided against: the doubt is the reader's, not the shard's; it clears
on the next clean poll; and a marker on every row would say "something
may be wrong" where nothing is. The header says "retrying" and a banner
names the error, on every page. A chart is another matter: an alert's
page is a snapshot that stays on screen until a reload, and a chart
drawn in a doubt tick would draw "last sample" and a "no samples" band,
a claim of absence made from a read known to be incomplete. So a held
series read in doubt carries its note, and the page shows it.

**Notifications owed.** A failing delivery's banner counts the
notifications owed, over open and closed episodes alike. It was
the open alerts not notified, which after an unnotified resolve read
"0 not notified" while two notifications (the FIRING and the OK) had
never gone out: the rows on screen were the wrong population. The view
folds the audit into `Owed`, the machine that `ingest` keeps what it owes in
(ADR [0082](0082-delivered-names-its-notifications.md)), so the two count the same,
whether delivery fails or not. Until 2026-12-25 the view had a rule of its own,
which owed only while an outage was open and only from the failing notification
on. The count is not the sum of the episodes' `blocked_by`: one closing tells of
every alert it closed.

Every place that says "sent ✓" or "not sent ✗" (the open alerts, the checks'
"N of M sent", a check page's episodes, an alert's card and its marble
diagrams) says it by one rule (`ShardView.unsent`), of a closed episode too: an
episode is not sent when a decision of it is owed, or when its latest decision has
no whole `Delivered`. `blocked_by` only says why
a decision waits, and is null while no delivery problem is open. Options were:

- from `blocked_by`: an alert reads as sent when nobody was told, as when the
  process that delivers is stopped and so reports no failure;
- from what is owed alone: an alert that a quarantine superseded is owed no more,
  so it would read as sent, and nobody was told of it;
- from every decision with no `Delivered`: an opening that a closing superseded would
  keep an alert "not sent" for good, though its closing was delivered;
- this.

The cost: for a moment, until its delivery is recorded, a fresh alert reads "not
sent", which is true; and the view keeps the name of each notification delivered.

What a page says of an alert or a check is read from the view in one hold of the lock
(`LiveShard.alert_page`, `LiveShard.check_page`), with the position its stream starts
at: a fact folded between two reads would be on half of the page, or on neither the
page nor its stream. Episodes are told
apart by group and opening LSN, since two groups' episodes can open at
one LSN. A delta costs what `Owed` costs for one fact: O(1), and for a removal or
a quarantine what is owed of its check. The view holds one entry per
notification owed, as `ingest` does.

**What the status page says of what is owed** (amended 2026-12-25). A `deliver`
that does not run reports no failure, so no delivery problem opens, and the page
said "no open problems" for as long as nobody was told of anything. Decided: the
page says what is owed in one of three cases, or nothing when nothing is owed.

| what is owed | when | under the problems | the header | an open alert with a decision owed |
|---|---|---|---|---|
| failed | a delivery problem is open | nothing more: its banner counts what is owed | counts the problem | "not sent ✗" |
| waiting | no delivery problem, and the oldest is not overdue | a quiet line, "2 notifications owed", linked to the oldest | says nothing of it | "owed" |
| overdue | no delivery problem, and the oldest has been the oldest for 60 s or more | a banner, "delivery overdue": how many, since when, which is the oldest | counts one more | "not sent ✗" |

An alert that a quarantine superseded is "not sent ✗" in every case: it is owed no
more, and nobody will be told of it.

- **Why a quiet line first.** Every notification is owed for a moment, until its
  delivery is recorded. A banner from the first moment would come and go with each
  alert, and teach a reader to pass over banners. Nothing at all would leave a page
  that says "not sent" on a row and never why.
- **Why a failed delivery comes first.** Its banner counts the same notifications and
  has the error. A second banner would tell one outage twice.
- **Why the header counts an overdue delivery**, though no fact opened it and
  `/api/shard` lists no problem for it: the header counts what the page shows as
  wrong, and "no problems" above that banner would deny it. The banner has
  `data-overdue` and no `data-problem`, so the banners with `data-problem` still match
  the answer's problems, but for the reader's own (`log_unreadable`).
- **Why only the status page says "owed".** Its stream patches it when the wait turns
  overdue. A check's page and an alert's page are not patched live: an "owed" there
  would stay on the screen after it stopped being true, so they say "not sent ✗" from
  the start, which is true in every case.

The case is decided in one place (`board.board_model`), from the view and from the
overdue word of the process's own watch (`BoardWatch.Overdue`). The word counts only while
it is about the view's own oldest (`still_overdue`): the view may have moved on since. Options
were each renderer deciding for itself (the line, the header and the rows could then
disagree) or this. The oldest links to its alert's page; a removed check's closing, and
a decision of an alert the audit never saw open, have none and link to their check's.

**Durations: FIRING only, on the data clock.** An open alert's row and a
check page's episode say how long it fired (`firing 4 min so far`,
`data-span="firing"`, `data-running` while open): an open one from its
opening to the newest sample the series log holds, a closed one from
its opening to its closing. Both ends must be data-clock times; a
closing by a removal (no time of its own) or a wall-clock end says no
duration, since a span across two clocks is not a duration. Not the
wall clock: "so far" then moves while no sample arrives, and a replay
would say another thing than the live page. PENDING and RESOLVING
durations wait for explorer part 2, which records the facts of those
states: drawn today they would be inferred from samples, not read from
facts.

**A known limit: the answers carry no contract version.** The query
API's JSON (`/api/shard`, the evidence) is unversioned, against the rule
that formats and HTTP answers are versioned contracts. Decided to
version it in explorer part 2, where the `pending` key changes anyway,
and to put MCP after part 2, so no agent ever reads an unversioned
shape. Until then a client of the API must expect it to change.

### The page's layout

Decided: the page is as wide as the screen, and every picture is drawn at
the page's size.

- **Fluid columns, no breakpoint deciding how many.** The groups of
  sections (`.columns`) and the alert page's cards (`.cards`) are grids of
  `repeat(auto-fit, minmax(min(100%, <least>), 1fr))`: a column is never
  narrower than 600 px (what the open alerts' row needs), a card 240 px,
  so a phone gets one, a 1440 px screen two columns and the alert page's
  three cards side by side, and a wider one more room in each. The page
  is capped only past 2400 px, centred, where lines that long no longer read as one; a cap of 1200 px
  left 700 px of a 1920 px screen empty. A column is `min-width: 0`, so a
  long line in a `<pre>` scrolls inside it instead of widening the page.
  The check page is one column at every width: series, episodes,
  definitions, facts, in the order written, as the status page's lists.
  Two columns (series and episodes beside definitions and facts) left
  about half of a wide screen empty beside the shorter one (50, 49 and
  49% of the sections' area at 1440, 1920 and 2560 px on a 67-series
  check; one column 0%, for a page 5018 px tall instead of 4860 at 1440);
  a grid of rows before that opened a hole under the shorter section of
  each row. Paging (at most 50 rows a list) keeps each list bounded.
  Every headed section after a page's first opens with a 1 px rule in
  `--grid`, 32 px under the section above it, and its h2 is in the text's
  colour, 13 px, weight 500, in capitals: with an h2's 16 px top margin as
  the only spacing, a long page of one column did not tell its sections
  apart.
  An open alert's duration has a track as wide as its text where the row
  has room (`minmax(8em, max-content)`): a fixed 10em held "firing 5s"
  and not "firing 20h 47m data so far". Where the row has no room, the
  duration wraps and the name keeps 10em: taken to one line, the widest
  duration left a name 9 px, one character a line.
  The open alerts, the series and the episodes are each one grid whose
  rows take its columns (`subgrid`), so a state, a time with its zone or
  a duration gets a column as wide as its widest cell and still lines up
  across the rows, the series' strips at one x on their shared axis;
  fixed em tracks either ran over with "UTC+01:00" and long durations
  or, wide enough for those, wasted room in every list.
  The path, the page's heading, is fluid too: `clamp(16px, 0.75rem +
  1.2vw, 22px)`, a crumb is never wider than its line, the h1's time and
  badges wrap, and a cut group and an h1 after a separator leave room
  for it: exactly `1ch` and its margin, as "›" is one advance of the
  monospace font. A lone h1 is not capped, having no separator to leave
  room for. So no crumb is wider than a 320 px phone's line; at a fixed
  22 px the h1's time and badge ran 20 px past a phone's screen.
  Options were fixed breakpoints per layout (a width between them either
  cramped or half empty) or this. The cost: how many columns a screen
  gets follows from the least widths, not from a table a reader can look
  up.
- **A picture at the page's size: two SVGs.** A picture drawn in a viewBox
  and set to its box's width scales everything in it by the box's width
  over the viewBox's: at 2560 px a chart laid out 800 wide was 650 px tall
  and its 11-unit text 32 px. So a chart or a strip is an outer SVG with
  no viewBox, its box's width and a fixed height in px, in which every
  word, icon and dot is drawn at the page's size, its x a share of the
  width plus an offset in px; and inside it a stretched SVG (the layout's
  viewBox, `preserveAspectRatio="none"`, `role="none"`: a container, not
  an image of its own) for what lies on the data's axes: rects, lines,
  the series, their strokes `vector-effect: non-scaling-stroke`. A hatch
  is drawn in the outer SVG, its tile in the page's pixels, so its
  stripes keep their angle. Options were an HTML overlay for the text
  (positioned by `style`, which the CSP forbids), a script re-laying the
  picture out at its real width (the server's markup wrong without it),
  or several layouts picked by the screen's width (their text still
  scaling between the breakpoints). The cost: a text's place is a share
  plus an offset, so whatever must keep clear of another is worked out at
  the least and the most width a picture is shown at (672 and 2400 px for
  the wide one), and holds between, since every edge moves in a straight
  line with the width.
- **A tick on the time axis at each event.** Besides the chart's start
  and end, the axis has a tick under each decision's dot, its label the
  time on the chart's clock (HH:MM:SS; the last tick's label, which may
  say a decision's time, ends in "data", the clock the axis runs on), its title every time it stands for, whole
  (ISO). The date is said on the first tick, and again on a tick where
  the day changes: on every tick it would make each label three times as
  wide. Ticks whose labels would overprint each other (a flap's dots a
  second apart) merge into one, which lists all of its times in its title
  (`g.x-tick`, `data-times`) and says one of them, at that time's place:
  its earliest decision, else the start, else the end. A decision
  outranks the window's ends because the decisions are what the axis is
  for, while the chart's edges already bound its start and end: a merged
  tick that said the start hid `fired`, the alert's own time, 3 s after
  the chart's start, at every width, and on a phone both of its
  decisions. Options were the start and end only (a dot's time read off
  a hover), dropping a colliding label (its time on no tick), or labels
  staggered on two lines (a phone's chart has no height for a third
  collision). The cost: a merged tick shows one time on screen, the rest
  in its tooltip, so a phone's axis may have no label at its start or
  end. On a phone, a chart across midnight may merge into one label,
  the later day's: the earlier day is then named only in the tooltips.
  A merge is decided at the least and the most width, since one picture
  serves every width, so a label that would fit at 2560 px may still be
  merged. The merge is greedy, the first crossing first, and every merge
  works the labels out again: with two dots, all an episode has today,
  it labels as many decisions as the best layout does; with three or
  more it may label fewer (a merged label moves left to its earliest
  decision, and the last grows by "data", so merges cascade leftwards),
  and its work grows with the square of the dots. Both are deferred
  until more point facts (acked, escalated, mute windows) reach the
  axis, by the same rule.
- **No text of a chart over another.** Its texts are placed in order (the
  axis' ticks, a note, the y ticks, the last sample's label, the
  decisions' words, then the threshold's labels), each kept only where it
  stands inside the picture and clear of those placed before it, at both
  widths. The last sample's label is centred on its sample at the plot's
  foot, slid along as far as it must to stand over the plot, so it is
  always clear of the ticks and the axis; a decision's word tries the
  right of its dot, then the left. A decision is a fact, and its word
  gives way only to the axes; a threshold is seen as its dashed line, so
  its label is the one that gives way: at a resolve at the right edge just
  under the threshold, the commonest resolve, `closed` stays and `> 0.9`
  is left out, the line's title still saying the value. A word or a label
  clear nowhere is left out, and its mark's title still says it. Options
  were every word always drawn (a flap's words overprinted each other on
  a phone, and a resolve at the right edge lay on `> 0.9` at every width),
  the threshold's label placed first (it then took `closed`'s place) or
  shrinking the text (unreadable on a phone). The cost: a chart may show
  its threshold without its label, and words a second apart (a flap on a
  phone) may show fewer words than dots.

### The chart's point readout: a dot and a label at the point

Decided: a point pointed at, or picked by the arrow keys, gets a dot on
it in its series' colour and a label beside it that says the series
(`temp{host="e"}`), the value and the moment in the zone chosen, its day
first where the chart's window spans more than one day there; at a
decision's sample, also its transition, cause and LSN (`OK → FIRING
(sample) · LSN 7246`). It replaced a text pinned at the plot's top-right
corner, far from the point, and the decision marker's `<title>`, which a
reader waited a second for, only exactly on the dot.

- **The server says it, the script places it.** Each series line carries
  its selector (`data-series`), each vertex its x and y (`points`), time
  and value; each decision's marker its time and words (`data-t`,
  `data-decision`). `static/chart.js` picks the point nearest the pointer
  on the screen (by x alone it picked the earliest of the up to four
  points one pixel column keeps), writes the label as text and sets only
  SVG attributes (the CSP allows no inline style). The moment comes from
  `static/zone.js`, which announces a switch (`gregoreo:zone`), so a
  label shown is said again without a reload.
- **Placed, not drawn over.** The label lies on a backing in the panel's
  colour at an opacity of 0.85 (`[data-readout-backing]`): what lies under
  it stays a faint hint, never read into the label. It is inside the plot (the gridlines'
  extent across, the crosshair's run down). Of the four places beside the
  dot (right or left, above or below), the script takes the one that
  covers, in this order of weight, the dot (never, where any place can
  help it), the fewest other texts (a tick, `> 0.9`, a decision's word)
  and the fewest points of the line, so it lies on the side away from
  the line. Only where every place covers a text are those texts hidden
  while the label shows, as a tooltip hides what lies under it; they
  return when it goes. The label wraps once, to the plot's width: at its
  ` · ` first, then between words; only a word longer than a line (a long
  selector) is cut, between characters, never inside one. No no-break
  space is written: a no-break space between an LSN and its number,
  tried, was dropped with the rest of that rule. A second wrap, to the wider side
  of the dot, was tried and dropped: no chart needed it to keep the label
  off its dot. The dot is drawn
  under the decisions' dots, so pointing at `fired` or `closed` keeps its
  dot in its state's colour, not the line's. A halo per glyph,
  the first design, read as one smear with a tick or `closed` beneath,
  on a phone and on a wide screen alike. The dot and the label are at the
  page's size (a share of the width), as every word and dot of the chart.
- **One arrow.** Every transition on a page is said with `→`, the label's,
  fact rows, strips and config changes alike (`OK → FIRING`, `@v1→@v2`,
  `HA leader a → b`); the CLI's text is its own.
- **A finger is a pointer.** A tap sends `pointerdown` and no move, and a
  touch pointer leaves as the finger lifts: a press picks the point under
  it, only a mouse leaving hides the label, and a tap elsewhere blurs the
  chart, which hides it. A drag across the chart reads the line
  (`touch-action: pan-y`); up and down it still scrolls the page. Without
  this, a tap showed the newest point (the focus handler's) and every
  later tap nothing. A drag up or down is the browser's scroll, which
  cancels the pointer (`pointercancel`): the label hides, as for a mouse
  leaving; it stayed over the chart, and only a tap that picked another
  point took it away.
- **Every decision is a point of the line.** The line keeps four points
  per pixel column (`decimate`), and besides them every decision's
  sample: its marker is drawn from the fact, and pointing at a thinned
  decision showed its neighbour, 6 px off, with no decision.
- **No moment as epoch milliseconds.** The marker's title said "data
  clock, 1734000480000 ms"; every title, the strips' and the fact rows'
  included, now says ISO UTC and its clock.
- Options were a native `<title>` per vertex (a delay, no phone), an HTML
  tooltip over the chart (a second layout to keep in the plot, and
  positioned by inline style the CSP refuses) or this. The cost: the
  placement is the script's arithmetic over measured text, held by the
  browser tests at every width rather than by the server's own layout.

### How it is measured: only what transfers

Published measures are those that hold on another machine and in another
language: **bytes** (on disk, on the wire, in memory), **I/O operations**
(opens, reads, listings), **operation counts** (rows rendered, records
decoded), **scaling curves** (how each of those grows with history,
series or episodes) and **memory per series**. Python wall-clock timings
are internal evidence for the developer only: they are never published
as results and never compared with another engine's, since this version
is the readable reference (ADR 0022, 0036) and the Rust version is the one
whose timings mean something. Tests assert operation counts, never
timings.

What this cut measured, by that rule:

- An idle tick costs the same system calls at every history size: the
  audit 2 opens and 4 preads, the series 4 listings, 4 opens and 4 preads.
- A chart of a fixed window in an old `.col` costs the same preads beside
  four times the history; the same chart again, or a chart in the hot
  tail, reads nothing (`tests/test_series_cache.py`).
- A JSON answer opens no file at 2, 40 or 200 episodes.
- The status page is 21 073, 21 710 and 22 013 bytes at 100, 1 000 and
  10 000 audit entries, a delta event 430 to 438 bytes rendering one row:
  flat, growing only with the digits of LSNs and offsets.
- A resume renders at most 5 000 rows (`KEPT_ROWS`); one older than the
  deltas kept gets a `reset` (136 bytes on a small shard) where replaying a
  100 000-write audit was 10.6 MB.
- The hot tail costs 16 bytes a sample plus about 344 bytes per series per
  segment (above).

### Tested like the rest (ADR 0024)

- **An equivalence machine** (`tests/test_shard_view_machine.py`) drives a
  real store (samples that fire and resolve, configs that add, remove and
  re-add, drops, quarantines, HA leader changes) and checks after every
  step that the view folded from `audit.log` equals a model kept from the
  store's own state, that its problems equal the store's, and that live
  equals restart: the follower's view equals a fresh fold while no
  problem is set, and is a prefix of it otherwise.
- **A reader beside a writer** (`tests/test_query_beside_ingest.py`):
  `query` reads while a store appends, rolls, compacts and deletes
  segments, with no exception and no wrong state.
- **The series cache** against its oracle, the fresh read, at every step
  of its own machine, at a 0-byte budget too.
- **The page's script** against the server's rule: a node harness runs
  `shard.js` in a fresh context per scenario (`tests/js/`), differential
  against the Python rule for stale older pages, and counts the listeners
  each request leaves (none once `htmx:afterRequest` has fired). Opt-in,
  `uv run pytest -m js --no-cov`, skipped without node.
- **A deep Hypothesis profile**: `GREGOREO_HYPOTHESIS=deep` runs every
  deepened machine at 300 examples or more, random, with no deadline. The
  fast gate stays at a few dozen examples per machine, so it stays a gate
  run before each commit; a rare interleaving found at 300 and not at 25
  is what the deep run is for.
- **The pre-PR gate** is the fast gate (100% branch coverage, with and
  without the fuzz file), `-m process`, `-m js`, and the deep run.

## Consequences

- A heavy page view, a cold chart or a failing reader can't delay or stop
  alerting: `query` shares no process, lock or file handle mode with
  `ingest`.
- `query` folds the whole audit at start, which grows with the shard's
  life (the audit is never deleted); answers are served meanwhile, true as
  of their `lsn`, with `caught_up` false. Bounding the fold is a later
  project, with checkpoints of the view or the hash-linked audit chunks
  (ADR 0031's amendment).
- The view holds every entry it shows in RAM. Positions are kept beside
  each entry so a later layer can hold only positions and read a page of
  entries back from the file.
- A refold of the series cache (after the reader slept past a retention)
  runs inside its poll, on the poller, and competes for the GIL with the
  readers: the stream's events wait meanwhile. Accepted for the Python
  reference; rare.
- A chart of a new series in an uncompacted `.seg` under a budget smaller
  than the segment decodes the whole segment (a `.seg` has no index);
  compaction bounds it.
- `query` holds every definition the audit has in memory, those of removed
  checks too (ADR 0085).
- A drop's closing is stamped in wall time (the TTL drop is decided by the
  wall clock at a roll, a temporary exception, ADR 0032's amendment):
  such a fact is *placed* on a data-time axis, never plotted at its own
  time.
- Pending and near-misses are not shown until their facts exist.
- `query`'s pages and API have no authentication: 127.0.0.1 by default.
