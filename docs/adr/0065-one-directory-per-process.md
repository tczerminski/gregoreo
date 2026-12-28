# 65. One repository, one directory per process, adapters beside their process; everything on one host for an end-to-end test

- Status: Accepted; amended 2026-12-22 by
  [0072](0072-ingest-has-one-thread.md): a build is a plain child process, and
  a third module may import the `.col` codec; amended 2026-12-23 by
  [0075](0075-a-log-reader-and-a-log-writer.md): the log's reader and its
  writer, rules 9 and 12; amended 2026-12-24 by
  [0079](0079-the-ingest-port-is-a-stream-of-facts.md): the ingest port over a
  Unix domain socket exists; amended 2026-12-24 by
  [0080](0080-the-gateway.md): a fifth process, `gateway`; amended 2026-12-25:
  `ingest` has one adapter, the port;
  amended 2026-12-25 by [0038](0038-problems-are-facts.md):
  `DeliveryFailing` is now `DeliveryFailed`; amended 2026-12-25 by
  [0082](0082-delivered-names-its-notifications.md): `deliver` hands on what is
  owed, not every entry;
  amended 2026-12-25 by [0032](0032-serve-and-query-are-separate-processes.md): `ingest` has no notifier;
  amended 2026-12-25 by [0083](0083-deliver-goes-on-from-what-is-owed.md): `deliver`
  goes on from what is owed, not from its journal, and reports;
  amended 2026-12-28 by [0090](0090-checks-are-defined-with-a-command.md): a second tool, `define/`
- Date: 2026-12-18
- Amends: [0018](0018-one-source-of-truth-file-derived-files-allowed.md)
  (`deliver`'s journal is an adapter's output it resumes from, not a
  stateful file of its own), [0032](0032-serve-and-query-are-separate-processes.md)
  (`deliver` exists, minimal, and follows the audit),
  [0036](0036-target-language-rust.md) (what binds the Rust
  implementation), [0044](0044-the-check-language-and-the-config-compiler.md)
  (Decision 7: where adapters live),
  [0059](0059-notification-adapters-on-call-and-escalations.md) (where
  notification adapters live; `deliver` exists)
- Builds on: [0048](0048-domain-driven-design.md) (processes are bounded
  contexts), [0040](0040-compacted-segments.md) (compaction runs inside
  `ingest`)

## Context

ADR 0048 made each process a bounded context: `ingest`, `query`,
`compact` and `deliver` keep their own models and share only the facts'
language and formats. The code does not show it. It is laid out by layer
(`gregoreo/domain/`, `gregoreo/application/`, `gregoreo/infrastructure/`),
so nothing shows or checks which process owns a module, and 12 imports
cross a boundary between processes. The only import rules a test holds
are "domain and application never import infrastructure" and "checks
import only pure modules".

Two more facts shape the layout:

- There is no `deliver` process. Delivery runs in `ingest`'s store, its
  notifier is `Refusing` (ADR 0039), and so nothing ever leaves the host.
  There is no way to run ingest, the checks, a query and a delivery end
  to end and read the result back.
- There is no ingest port over Unix domain sockets yet (ADR 0044,
  Decision 7). Samples enter over HTTP (`POST /api/v1/write`,
  `POST /api/v1/import/prometheus`) or in process (`store.append`).

## Options

**The layout.**

1. Layers at the top (today). Nothing says which process owns a module.
2. **One directory per process, the shared language in `facts/`
   (chosen).**
3. One repository per process. Rejected as in ADR 0032: the formats
   would become a versioned codec library released between
   repositories, for one team and one host.

**Where the checks live.**

- **In `facts/` (chosen).** Their types are in every codec, their state
  is in the snapshot, and the explorer's marble diagram runs their
  `evaluate` on purpose.
- In `ingest/`, with the marble diagram drawn from recorded facts only.
  The read side would lose the diagram of a check that has not seen
  data yet.

**How `deliver` resumes after a restart.**

- Journal again from the start at every restart: a duplicate of every
  notification at every start.
- A cursor file: a stateful file of its own (ADR 0018).
- `Delivered` facts read back through the log: needs the ingest port
  over UDS, which does not exist.
- **Resume from the journal's own last line (chosen).**

**`verify` and `explain`.** Both are read-only tools: they read files
and enter nothing into the system.

- `explain` goes under `query/adapters/cli/`; it reads what `query`
  reads.
- `verify`: under `ingest/adapters/cli/`, under `query/`, or **its own
  top-level package `gregoreo/verify/` (chosen)**: a read-only tool, not a
  process, that knows both log forms and may import `facts`, `ingest`
  and `compact`, imported by nobody but `__main__`. It checks the whole
  log with the very code that wrote it, `ingest` for `.seg`, the catalog,
  the snapshots and the audit, and `compact`'s expand for `.col`, so it
  accepts exactly what they accept: one report, and the snapshot-vs-replay
  check runs across compacted ranges unchanged. Under `query/` it would
  import `ingest`; under `ingest/` it would make `ingest` know `.col`.

**Names.** The one kind of check is named `Check`, with no type name.
The config's `"type"` field stays until checks are submitted as facts,
since dropping it changes a format.

## Decision

Decided: one repository, one directory per process, adapters beside their
process, and everything on one host for an end-to-end test.

- **The layout.** Under `gregoreo/`: `facts/` (shared), one directory per
  process (`ingest/`, `query/`, `compact/`, `deliver/`), the read-only
  tool `verify/`, and `__init__.py` and `__main__.py`. `facts/` holds the
  shared language only: the events, the WAL, snapshot, audit and `.col`
  formats and their versions, the log's one reading, the check language,
  the problem fold, and the shared JSON shape. `TenantLog`'s writer sits
  in `facts/` too, until `tenant_log.py` is split into a reader (`facts/`)
  and a writer (`ingest/`): today one class does both, and splitting it
  is a change of its own.

- **The import rules**, held by `tests/test_architecture.py`, for every
  module under `gregoreo/`. `P` is one of `ingest`, `query`, `compact`,
  `deliver`; `X` is `facts` or a `P`:

  1. Every module lives in `gregoreo/facts/`, a `gregoreo/P/` or
     `gregoreo/verify/`, or is `gregoreo/__init__.py` or
     `gregoreo/__main__.py`; no other directory exists directly under
     `gregoreo/` (a `gregoreo/docs/` too is refused: `docs/` is exempt
     only inside a package, under rule 10). `__pycache__` directories are ignored, except a
     directory that holds **only** `__pycache__` (the ghost of a deleted
     package), which is refused wherever it is.
  2. `gregoreo/__init__.py` imports nothing from `gregoreo`; nothing
     imports `gregoreo.__main__`; only `gregoreo/__main__.py` and
     `gregoreo/verify/` import from more than one process `P` (every
     module may import `facts` and its own package); nothing but
     `gregoreo/__main__.py` imports `gregoreo.verify` (a leaf). "Only
     `__main__.py` and `verify/` import more than one process" is not
     checked a second time: it follows from rules 1 and 3, since rule 1
     puts every other module in a package and rule 3 holds each package
     to `facts` and itself.
  3. A module under `gregoreo/P/` imports from `gregoreo` only
     `gregoreo.facts…` and `gregoreo.P…`; a module under
     `gregoreo/facts/` only `gregoreo.facts…`; a module under
     `gregoreo/verify/` only `gregoreo.facts…`, `gregoreo.ingest…`,
     `gregoreo.compact…` and `gregoreo.verify…`.
  4. `X/domain/` imports only the standard library
     (`sys.stdlib_module_names`), `gregoreo.facts.domain…` and
     `X.domain…`. Any standard module is allowed here (`socket`, `time`),
     which is weaker than AGENTS.md's "no I/O, no clock";
     `tests/test_check_purity.py` keeps the stricter rule for the checks.
  5. `X/application/` imports from `gregoreo` only
     `gregoreo.facts.domain…`, `gregoreo.X.domain…` and
     `gregoreo.X.application…`: an allow-list, so no infrastructure, no
     adapter, and no module beside the layers either, neither a package
     root (`gregoreo`, `gregoreo.<package>`, which wire infrastructure)
     nor a module directly under `P/` (`deliver/compose.py`).
  6. Outside `P/adapters/`, only the composition roots import
     `gregoreo.P.adapters…`: `gregoreo/__main__.py` and
     `gregoreo/deliver/compose.py` (named in the test, each with ADR 0065
     as its reason). The core never imports its adapters.
  7. `P/adapters/<name>/` imports no other adapter
     (`gregoreo.P.adapters.<other>`).
  8. Outside `adapters/`, every non-`gregoreo` import is standard
     library; inside an adapter, a non-standard import is allowed only
     inside a function (lazy).
  9. **The single writer.** (Amended 2026-12-23, at the end.) Outside `gregoreo/ingest/` and
     `gregoreo/__main__.py` (the launcher, which wires the `ingest` role:
     exempt by name), every call to `TenantLog` or `DiskMedium` passes
     the keyword `read_only=True`. Calls are found in the AST (`ast.Call`
     whose callee's name is `TenantLog` or `DiskMedium`), so a docstring
     that says `DiskMedium(...)` is not matched. `ALLOWED_WRITERS` names
     the modules outside `ingest/` that implement a writable mode, each
     with its reason string: `gregoreo/facts/infrastructure/tenant_log.py`,
     `wal.py`, `disk_medium.py`, "ADR 0065: TenantLog's writer stays in
     facts/ until its split". An entry stays valid while its module
     defines a function or method with a `read_only` parameter; when it
     does not, the entry is stale and the test fails, so the list cannot
     outlive the split. `audit_log.py` defines no `read_only` parameter
     and is not listed. Known limits, by name only: a call through an
     alias (`from … import DiskMedium as DM; DM(path)`) and a dynamic
     import (`importlib.import_module`) are not seen.
  10. Every package directory present (`facts`, `verify`, and each of
      `ingest`, `query`, `compact`, `deliver` that exists) has a
      `README.md` and a `docs/` holding at least one `.md`. Besides
      `docs/`, `static/` (under `query/adapters/http/`) and `__pycache__`,
      every directory under `gregoreo/` is a Python package.
  11. **A term is defined only at the root.** A glossary headword is the
      whole bold run that opens a paragraph of `docs/glossary.md`
      (`**…**`, with or without a code span, compared whole:
      `**Evidence.**` is not `**Evidence (the evidence contract).**`). No
      paragraph of `gregoreo/**/README.md` or `gregoreo/**/docs/*.md`
      opens with one; every Markdown file under `gregoreo/` is read, not
      only the READMEs and `docs/`.
  12. **`ingest` does not know `.col`.** (Amended 2026-12-23, at the end.) No module under
      `gregoreo/ingest/` imports the `.col` codec
      (`gregoreo.facts.infrastructure.column_codec` or
      `gregoreo.facts.infrastructure.compacted`), directly or through
      another `gregoreo` module (the transitive import graph), except the
      modules allow-listed in `COL_ALLOWED`. It holds three exceptions,
      each with its reason string:
      `gregoreo/facts/infrastructure/tenant_log.py`, "ADR 0065: TenantLog
      still reads .col on a full read until its reader/writer split",
      `gregoreo/ingest/infrastructure/compactor.py`, "ADR 0065: compaction
      is scheduled inside ingest until compact is its own process", and
      `gregoreo/ingest/infrastructure/build_child.py`, "ADR 0065: ingest
      starts the child that builds a .col until compact is its own
      process"; a path through an entry is not reported. An entry is
      stale, and the test fails, once its module imports neither
      `column_codec` nor `compacted`. The walk also enters the
      `__init__.py` of every ancestor package of each module it visits,
      since Python runs them on import.

- **Adapters live beside their process**, at
  `gregoreo/<process>/adapters/<name>/`. This amends ADR 0044 Decision 7
  and ADR 0059, which said `gregoreo/adapters/<kind>/<name>/`. An
  adapter with dependencies is an optional extra (`gregoreo[<name>]`),
  imported lazily. Slack, mail, S3 and every adapter to another host are
  out of scope here; their place is `deliver/adapters/<name>/` or
  `compact/adapters/<name>/`.

- **`deliver` exists, minimal** (amends ADR 0032 and ADR 0059). It
  follows `audit.log` read-only, as `query` does, and its journal
  adapter appends one JSON line per notification to a local file, each
  line carrying the audit position it came from (`audit_offset`, the
  audit LSN of the write the entry came in, and `audit_index`, the
  entry's index within that write). An alert transition:

  ```json
  {
    "notification": "alert_transition",
    "audit_offset": 40960,
    "audit_index": 0,
    "lsn": 812,
    "check": "hot",
    "version": "<the check's version>",
    "group": {},
    "from": "ok",
    "to": "firing",
    "timestamp": 1765000000000,
    "cause": "sample",
    "series": {
      "__name__": "temp",
      "host": "a"
    },
    "value": 0.95
  }
  ```

  `series` and `value` come from the sample for cause `sample`; for
  `series_dropped`, `series` is the dropped series and `value` is null;
  for `config`, both are null. A check removal:

  ```json
  {
    "notification": "check_removed",
    "audit_offset": 45056,
    "audit_index": 1,
    "lsn": 900,
    "check": "hot",
    "version": "<the check's version>"
  }
  ```

  On disk each line is compact JSON, as wire data. `deliver` follows the
  audit, not the WAL's tail, because `ingest` writes the audit after each
  WAL write and before acknowledging it, so the audit does not lag
  today. ADR 0032's "the audit lags" is about the planned `audit`
  process; once it makes the audit lag, `deliver` moves to the WAL's
  tail.

- **`deliver` resumes from its own journal** (amends ADR 0018's "ask
  before any other stateful file"). At start it reads the last complete
  line's audit position and journals only what is owed after it (amended
  2026-12-25, below). There is no
  cursor file and no duplicate after a clean restart. A torn last line
  (a crash mid-write) is not complete, so its notification is journaled
  again, after a `\n` that seals the torn line. The journal is the
  adapter's output, not a second source of truth: deleting it loses
  nothing, because the next start journals all that the audit still
  owes. The rule fits an adapter that can read its own output
  back. One that cannot (a chat, mail) needs the ingest port and
  `Delivered` facts.

- **The gap, said plainly.** There is no ingest port over UDS yet
  (ADR 0044, Decision 7). Samples enter by remote write, and `deliver`
  reports no `Delivered`: `ingest` keeps its `Refusing` notifier, and
  `/status` keeps saying `delivery_failing` while the journal holds the
  notification. No CLI is a way in either: the ingest port is the only
  one, over HTTP today and over UDS once it exists. (Since 2026-12-24 it
  exists and takes samples, beside HTTP, ADR 0079. `deliver` still reports
  nothing through it, so the rest of this point holds.) Everything runs on
  one host, so the end-to-end test enters by remote write, lets the
  checks decide, reads the result through `query`, and reads the
  journal back.

- **The docs split** (rules 10 and 11 check its shape). One for the system, at the repository root:
  `docs/adr/` (decisions often span processes), `docs/glossary.md` (one
  language, no synonyms; a term is defined only here),
  `docs/event-storming.md`, `docs/development.md`, `docs/features.md`,
  and the root `README.md` (what gregoreo is, how the processes fit, the
  end-to-end path). One per process, in its directory:
  `gregoreo/<package>/README.md` (its role, what it reads and writes, its
  ports and adapters, its SLA and failure behaviour, how to run and test
  it) and `gregoreo/<package>/docs/` (its own gotchas, split out of
  `docs/gotchas.md`, and the formats or protocols it owns). Root docs
  link to process docs and never repeat them. A gotcha about two or more
  processes stays in the root `docs/gotchas.md`. `docs/checks.md` and
  `docs/check-language.md` move to `gregoreo/facts/docs/` with the check.

- **The single writer, checked** by rule 9. `ingest` stays the log's
  only writer (ADR 0032), and the allow-list in rule 9 lasts only until
  `tenant_log.py` is split.

- **`compact` stays inside `ingest`** (ADR 0040): a spawn pool that
  commits through `ingest`'s writer (since 2026-12-22 a plain child process
  per build, and `ingest`'s one thread commits). `compact/` holds a docstring only,
  and the place for its code once it is its own process.

- **`ingest` does not know the `.col` format**, checked by rule 12. No
  module under `gregoreo/ingest/` imports the `.col` codec, except the
  modules allow-listed in `COL_ALLOWED`. There are three named exceptions,
  each with this ADR as its reason:
  - `gregoreo/facts/infrastructure/tenant_log.py`: `TenantLog` still
    reads `.col` on a full read, and `ingest` reaches it through
    `TenantLog`. Removed once `tenant_log.py` is split into a reader and
    a writer.
  - `gregoreo/ingest/infrastructure/compactor.py`: the compaction
    scheduler in `ingest` starts the build in a child process and commits
    its result, so it imports the build directly. Removed once `compact`
    runs as its own process.
  - `gregoreo/ingest/infrastructure/build_child.py`: the plain child
    process that builds a `.col` and frames it on its standard output. It
    runs the build, so it imports it. Moves with the build once `compact`
    runs as its own process.

- **`verify` is a leaf package**, `gregoreo/verify/`, as chosen above.
  The background scrubber (`verify --watch`), once built, grows from it.

- **The Rust implementation is bound by two criteria only** (amends
  ADR 0036): correctness, the same facts and decisions as the Python
  oracle, checked by differential tests; and performance. Nothing else
  binds it: not DDD, not this layout, not the Python reference's
  structure. The layout and the architecture test cover `gregoreo/`, the
  Python reference, only.

- **Older ADRs keep their paths.** An accepted ADR before 0065 keeps the
  paths of its date in prose (`gregoreo/domain/…`); a relative link
  target to a moved document is updated, so the links still resolve.

## Consequences

- **Cost.** Every import path changes once, in tests, benchmarks and
  docs too. `query.application.facts` sits beside `gregoreo.facts`, two
  modules with one word in their path; the first is `query`'s read of
  the facts, the second the shared language.
- **What the test now catches.** A process importing another, a core
  importing its adapters, a domain importing I/O libraries, a writable
  `TenantLog` or `DiskMedium` opened outside `ingest`, `ingest` reaching
  the `.col` codec, a ghost package left by a deleted directory, a
  package without its README or docs, and a term defined outside the
  glossary.
- **What `deliver` gives today.** Ingest, the checks, a query and a
  delivery run end to end on one host, and the journal can be read
  back. A deleted journal means the whole audit is journaled again.
- **What stays open.** `Delivered` reported by `deliver` through the ingest
  port (ADR 0079); the `TenantLog` reader/writer split, which removes the
  allow-list entries; `compact` and `audit` as processes of their own;
  notification adapters to other hosts (Slack, mail, PagerDuty) and cold
  storage (S3), each in its place in this layout.

## Amended 2026-12-22: a plain child builds, and a third exception

`ingest` has one thread (ADR [0072](0072-ingest-has-one-thread.md)), so the
spawn pool is gone: `compactor.py` starts one plain child process per build,
and the child runs `build_child.py`. That module runs the build, so
`COL_ALLOWED` in rule 12 has three exceptions where it had two. All else in
the layout and its rules is unchanged.

## Amended 2026-12-23: the log's reader and its writer

`TenantLog` is split (ADR [0075](0075-a-log-reader-and-a-log-writer.md)):
`LogReader` stays in `facts/` and has no method that writes, `LogWriter` is `ingest`'s. The
text above keeps the old name and the old rules. What changed:

**Rule 9.** Outside `gregoreo/ingest/` and `gregoreo/__main__.py`:

- a log is opened as a `LogReader`. No module imports `LogWriter`'s module or
  its two parts (`compaction.py`, `catalog_writer.py`), nor the package root
  `gregoreo.ingest`, which holds the openers that make one (`open_store`,
  `open_memory_store`). None imports, names or calls `LogWriter` or an opener.
  `verify`, which rule 3 lets import `ingest`, is held to this too, and may
  import what lies below that root, such as `gregoreo.ingest.application`;
- the files a reader opened are not taken from it: `take_over` and
  `take_begun` are refused. `OpenLog` is used in `log_reader.py` alone, and
  `WriteAheadLog` in `disk_medium.py` alone;
- a call of `DiskMedium` still passes `read_only=True`, and the class is named
  only in an import or to call it. `ALLOWED_WRITERS` holds
  `wal.py` and `disk_medium.py`, for a medium alone, with a reason of their own
  where they had the split's: every process shares the medium, and its flag
  also decides the directory's lock. They stay.

An import of the writer is seen under an alias too. The rule goes by names, so
some ways are still not seen, among them `DiskMedium` imported under another
name and a dynamic import. ADR 0075, "Consequences", lists them.

**Rule 12, and a correction.** This ADR said that the exception for
`tenant_log.py` would be removed by the split. That was wrong. It took the
`.col` codec for something the reader alone needs, on a full read. `ingest`
uses it itself: it writes and seals a `.col`, checks one a crash left beside
its `.seg`, skims one before retention deletes it, and serves reads from it.
One entry hid all of that. `COL_ALLOWED` has six now. Five last until `compact`
is its own process. The first below does not depend on that: it lasts as long
as `ingest` deletes segments and says which to compact.

| Module | Why it needs the codec |
|---|---|
| `gregoreo/ingest/infrastructure/log_writer.py` | skims a `.col` before retention deletes it, and compacts no segment longer than a `.col` may span |
| `gregoreo/ingest/infrastructure/compaction.py` | writes a `.col` and seals it |
| `gregoreo/ingest/infrastructure/compactor.py` | starts the build, as before |
| `gregoreo/ingest/infrastructure/build_child.py` | runs the build, as before |
| `gregoreo/facts/infrastructure/log_reader.py` | `ingest`'s start reads through it |
| `gregoreo/facts/infrastructure/segments.py` | `ingest` reads its retained segments through it |

`gregoreo/facts/infrastructure/files_check.py` imports the codec too and needs
no entry: `ingest` reaches it only through `log_reader.py`.

The other rules are unchanged.

## Amended 2026-12-25: `ingest` has one adapter

`gregoreo/ingest/adapters/remote_write/` is deleted: HTTP is the gateway's (ADR
[0080](0080-the-gateway.md)). What is left under `ingest/adapters/` is `port/`, with
the socket's server and the process's loop. Samples enter `ingest` over the Unix domain
socket only. The rules are unchanged.

## Amended 2026-12-25: `deliver` hands on what is owed

`deliver` journaled every transition and removal after its journal's position. It
now folds the audit into `Owed`, the machine that `ingest` and `query` use (ADR
[0082](0082-delivered-names-its-notifications.md)), and journals what is owed at the
end of a poll and lies after that position. What a closing or a quarantine superseded
in the meantime, or a `Delivered` names, is not journaled. So a deleted journal means
that all the audit still owes is journaled again, not the whole audit. The resume is
unchanged.

## Amended 2026-12-25: `ingest` has no notifier

"The gap, said plainly" has changed its form. `ingest` sends nothing (ADR
[0032](0032-serve-and-query-are-separate-processes.md)): there is no `Refusing`, and `/status` no
longer says `delivery_failed` for an alert that nobody tried to send. `deliver` still journals and
reports no `Delivered`, so the journal holds a notification that stays owed in `ingest`.

## Amended 2026-12-25: `deliver` goes on from what is owed, and reports

"`deliver` resumes from its own journal" no longer holds, nor does what is left of "The gap, said
plainly" (ADR [0083](0083-deliver-goes-on-from-what-is-owed.md)). `deliver` reports each
notification that it handed on through the ingest port, and a start hands on what the audit says
is owed. A deleted journal means nothing is told again. `Delivered` reported by `deliver` is off
the list of what stays open.

The layout is unchanged but for two files. The client's socket of the port,
`port_connection.py`, is in `facts/infrastructure/`, as two processes use it. `deliver` has a second
driven adapter, `deliver/adapters/port/`, behind its port `Reports`.

## Amended 2026-12-28: a second tool, `define`

`gregoreo/define/` holds `gregoreo checks`, the command that defines, removes and lists checks (ADR
[0090](0090-checks-are-defined-with-a-command.md)). As `verify/` it is a leaf that only `__main__.py`
imports. It imports less, `facts` and itself, as it is a client of the ingest port.
