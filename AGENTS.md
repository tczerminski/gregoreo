# AGENTS.md

The standing rules for every agent and every person changing this repository. This file is canonical for everything about the repository's content; a rule changes here, together with an ADR that says why.

## What gregoreo is

A time-series database that runs alerting checks in the write path, so every alert can be replayed and explained, by people and by agents, from one log: the WAL.

## Gates

All green before a branch is offered for review or a PR. The one exception is the test author's RED commit, which records the failing output in its message.

gregoreo supports Linux only (ADR 0052), so the gates run in a Linux container. On macOS, and anywhere else, run all of them with:

```sh
docker compose --profile dev run --rm gates
```

The service mounts the worktree read-only and runs the commands below on a copy, so nothing leaks into the host tree. One test file or a slow suite runs the same way in the `dev` service: `docker compose --profile dev run --rm dev uv run pytest <arguments>`. Inside a Linux environment (the container, CI) the commands run directly:

```sh
find . \( -name .venv -o -name .git -o -name .worktrees \) -prune -o -type d -name __pycache__ -prune -exec rm -rf {} +
PYTHONDONTWRITEBYTECODE=1 uv run pytest -q -n logical --dist worksteal --ignore=tests/test_fuzz_decoders.py
PYTHONDONTWRITEBYTECODE=1 uv run pytest -q -n logical --dist worksteal --no-cov tests/test_fuzz_decoders.py
uv run ruff check
uv run ruff format --check
uv run mypy
uv run vulture gregoreo/ vulture_whitelist.py --min-confidence 60 --ignore-decorators @override
```

The first line clears stale bytecode, skipping the virtualenv and other worktrees. A deleted package whose directory still holds a `__pycache__` imports as an empty namespace package, so a test can pass against a package that no longer exists. `PYTHONDONTWRITEBYTECODE=1` stops the runs from leaving new caches behind. The first run holds the suite to 100% branch coverage without the fuzzer, so the coverage comes from behaviour tests; the second runs the fuzzer beside it, with no coverage (ADR 0076). Both use every CPU, so a test may not depend on its neighbours or on an idle machine. vulture reports dead code; a name kept without a caller in `gregoreo/` is an entry in `vulture_whitelist.py` with its reason (ADR 0069). Slow suites are opt-in: `uv run pytest -m <process|containers|lazyfs|timelapse> --no-cov`. Off Linux, `-m process` and `-m timelapse` run in the `dev` service; `-m js`, `-m containers` and `-m lazyfs` need more than the image has and run in CI (docs/development.md, "What runs where").

## Two implementations, two roles

- **Python is the reference** (ADR 0022, ADR 0036). It is written for a human reader: the best-tested, best-commented version. Don't trade clarity, comments or tests for speed. Choosing the right complexity class is design, not optimization: a read-side process may keep in-memory caches rebuilt from the logs, tested against a fresh read as the oracle.
- **Rust comes later** (ADR 0036, ADR 0065): two criteria bind it, correctness (the same facts and decisions as the Python oracle, checked by differential tests) and performance. Nothing else binds it: not DDD, not the layout, not the Python reference's structure.
- **Formats are contracts** (ADR 0036). WAL, snapshot, `.col`, audit and HTTP answers are versioned; a new version lands in Python first. An unknown version is refused, and no reader of an older one is kept while nothing is deployed (ADR 0042).

## Architecture rules

These rules apply to the Python reference, `gregoreo/`.

- **Layout** (ADR 0065). One directory per process under `gregoreo/`: `facts/` (the shared language only: events, formats and their versions, the log's one reading, the check language), `ingest/`, `query/`, `compact/` and `deliver/`, plus the read-only tool `verify/`; besides them only `__init__.py` and `__main__.py`. A process imports from `gregoreo` only `facts` and itself; `facts` only itself; `verify` only `facts`, `ingest`, `compact` and itself, and nothing but `__main__` imports it. `gregoreo/__init__.py` imports nothing from `gregoreo`, and only `__main__.py` and `verify/` import more than one process. A `domain/` imports only the standard library, `facts.domain` and its own domain; an `application/` imports from `gregoreo` only `facts.domain`, its own domain and its own application; only the composition roots (`__main__.py`, `deliver/compose.py`) import a process's adapters, and an adapter imports no other adapter. Outside `ingest/` and `__main__.py`, a log is opened as a `LogReader`, which has no method that writes, over a `DiskMedium` with `read_only=True`; `LogWriter`, its parts, the openers that make one and the hand-over of a reader's open files (`take_over`, `take_begun`) are `ingest`'s alone, and `OpenLog` and `WriteAheadLog` are used only by the module of `facts/` that needs each (ADR 0075). `tests/test_architecture.py` holds these rules.
- **Source of truth** (ADR 0001, ADR 0018). Anything that must survive a restart is a record in the WAL. A derived file is allowed only if deleting it loses nothing, it is rebuilt from the log, and nothing reads it back as input. Approved exceptions: the audit log (ADR 0031) and the series catalog (ADR 0025). The WAL is the truth within retention (ADR 0019). Ask before adding any other stateful file.
- **Processes** (ADR 0032). `ingest` is the only process that writes the WAL, and that is a permanent invariant (ADR 0032, amended 2026-12-22): no second writer is ever added, and under replication each node's `ingest` writes its own WAL. Every other process reads only the WAL and the audit, and produces either events reported to `ingest` or derived files that can be rebuilt. Processes never talk to each other directly. In the Python reference `ingest` has one thread, an invariant (ADR 0072): it serves one request at a time and moves the compaction between requests. `deliver` exists, minimal (ADR 0065): it follows the audit read-only and appends each notification to a journal on the host, resuming from the journal's last complete line; it reports no `Delivered` yet. The ingest port (ADR 0079, `gregoreo/facts/docs/port.md`) is a stream of reported facts over a Unix domain socket; it takes samples, beside HTTP until a gateway takes HTTP over, and is then the only way in (no CLI is one). `verify` is a read-only leaf package (`gregoreo/verify/`) that knows both log forms; `explain` is `query`'s tool. `ingest` does not know the `.col` format (six allow-listed exceptions, ADR 0065, amended 2026-12-23. Until `compact` is its own process: `compaction.py`, `compactor.py` and `build_child.py` in `ingest/`, and `log_reader.py` and `segments.py` in `facts/`, through which `ingest` reads. As long as `ingest` deletes segments and says which to compact: `log_writer.py`, which skims a `.col` before retention deletes it and asks how long a segment a `.col` may span).
- **Domain-driven design** (ADR 0048):
  - **One language.** A domain term has one name, the same in code, docs, ADRs, HTTP answers, the page and commits, and defined in `docs/glossary.md` with its code name. A new or changed term updates the glossary in the same change. There are no synonyms: a better name is renamed everywhere.
  - **Facts are domain events.** Past tense, immutable (`frozen=True`), defined in `gregoreo/facts/domain/`, and written to the WAL.
  - **Facts name their causes** (ADR 0067). Everything in the WAL is a fact, identified by its LSN. A fact kind declares a closed list of cause signatures in one table, on its state machine's transition rows; a fact carries one signature tag and one ordered tuple of LSNs. A derived fact (decided while another fact was applied) cites its trigger first (in the same record, `BACK`), then context roles (earlier facts); a reported fact (reported by a client of the ingest port) has no trigger, only context roles. In answers `cause` is an object with `signature` and `roles`, each role a `role` and an `lsn`, plus `beyond_retention` only when the reader finds that LSN below the retention floor (ADR 0067; today a string, the tag, until those answers next change). No alternatives; evidence, definitions in force and actors are payload, not causes; a non-occurrence is a derived claim between two cited facts, never a timer. Every cause is earlier (a distance back, never 0) and of the kind its role requires, or the fact is refused. Derived causes are recomputed on replay, reported ones validated. A new fact kind brings signature refusal tests, a biased round-trip fuzz of its cause decoder, a replay test that catches a wrong cause, a counterfactual scenario per role, and a time-lapse across compaction and retention.
  - **Aggregates decide; `apply` changes state.** An aggregate (`SeriesRegistry`, a check) decides which events a command produces (`record`). State changes only in `apply`, which is the same code live and at recovery, deterministic, and free of side effects (ADR 0001, ADR 0042).
  - **Lifecycles are explicit finite state machines** wherever something has a lifecycle (a check's series, delivery, alerts with escalation, silences, quarantine and re-arm). The states are an `Enum`, the allowed transitions sit in one place, and each transition is caused by a fact and emits one when others must see it. A transition that is not allowed is refused, never ignored. Each machine is drawn (marble diagrams in `gregoreo/facts/docs/checks.md`, or a state diagram) and tested edge by edge with an equivalence state machine. Never model a lifecycle with booleans and timestamps.
  - **Policies and read models** (projections, `ShardView`) are derived from facts. They are never the truth, and they can be rebuilt from the log.
  - **A pure domain.** `<package>/domain/` imports only the standard library, `gregoreo.facts.domain` and itself: no I/O, no clock, no threads. `<package>/application/` imports from `gregoreo` only `gregoreo.facts.domain`, its own domain and its own application: never infrastructure or adapters. Infrastructure adapts protocols and files through ports: the one inbound `ingest` port (ADR 0044, Decision 7) and the output adapters. `tests/test_architecture.py` holds the imports; `tests/test_check_purity.py` holds the stricter rule (no clock, no I/O modules) for the checks.
  - **Processes are bounded contexts.** `ingest`, `query`, `compact` and `deliver` each keep their own model and share only the facts' language and formats. A read side never reaches into the write side's memory.
  - **Event storming is the map.** A new event, command, policy, aggregate or read model updates `docs/event-storming.md` in the same change, with the code's names; planned parts are drawn dashed.
- **The check contract** (ADR 0044, Decision 8). A check is a pure function, `(state, event) -> (new state, decisions)`: no I/O, no clock, no randomness, no threads. Its time comes only from facts: sample timestamps, never the wall clock (ADR 0005).
- **One kind of check, `Check`** (ADR 0043, ADR 0066). Its config `"type"` is `threshold`, the only one. New expressiveness comes from operators feeding it (ADR 0044), never from a new kind of check.
- **A check's identity** is its name and a hash of its definition: a changed check is a new check (ADR 0026).
- **Facts, not log lines** (ADR 0031, ADR 0038). A new domain event is audited by default: it needs an encoder in `AUDITED` (`gregoreo/facts/infrastructure/audit_log.py`) or a place in `DATA_EVENTS` (`gregoreo/facts/domain/audit.py`), and a test fails otherwise. An operational problem is a fact in the WAL, seen at `/status` and in the audit. Logging stays minimal diagnostics; no structured logging.
- **Compatibility where it pays** (ADR 0033, ADR 0044). Prometheus remote write at ingest and the Prometheus query API for Grafana on the read path. Checks have their own language, not PromQL. The admin API, `/status` included, is gregoreo's own (ADR 0038).
- **Dependencies.** The core is standard library only. An output adapter (a notifier, a cold-storage backend) may have dependencies only when the config names it (ADR 0032); it lives under `gregoreo/<process>/adapters/<name>/` (ADR 0065), is an optional extra `gregoreo[<name>]`, and is imported lazily. `tests/test_architecture.py` holds that the core never imports an adapter.
- **Labels** (ADR 0035). A label gregoreo defines and keeps in the data is `gregoreo_*`; one never stored is `__x__`. Prometheus' own labels (`__name__`) and users' labels are out of scope. Breaking the rule needs its own ADR.
- **Modules.** New modules stay under about 600 lines; don't grow `gregoreo/ingest/application/store.py`, which is due to be split (ADR 0044, "Order"), nor the two modules of the log that are over the bound for a reason, `log_reader.py` and `log_writer.py` (ADR 0075). `tests/test_module_sizes.py` holds the ceilings.

## Code style

- **Inner types and closures** (ADR 0066). Use nested types and closures wherever they fit; no helper or outside class that describes the state of another class. A type that is one class's state lives inside that class (`Alert.State`, `Check.State`, `Deliverer.State`, `Journal.Tail`); a function used by one function only is a closure inside it, not a module-level helper. A function shared by several, or a domain function an outer layer calls across the layer boundary (`owed`), stays at module level. `tests/test_code_style.py` holds the closure rule for all of `gregoreo/` (its exact definition and its exemptions: ADR 0066, amended 2026-12-20); reviewers judge what it cannot, the inner types, in new or touched code; existing code elsewhere is not rewritten in passing.
- **Acronyms in CapWords names are all capitals**, as PEP 8 says ("HTTPServerError is better than HttpServerError"): `WALCorrupted`, `TTLDropEntry`, `UDSNotifier`, not `WalCorrupted`, `TtlDropEntry`. The rule covers code names only; stored and wire strings stay as they are.

## Testing: SQLite-style (ADR 0024)

- 100% branch coverage of `gregoreo/` without `tests/test_fuzz_decoders.py`, which runs beside it with no coverage (ADR 0076).
- Crash sweeps, fuzzing of every decoder and parser, refusal tests (a refused recovery leaves the medium byte for byte as it was), equivalence state machines, differential tests, and time-lapse scenario tests wherever mechanisms meet over time.
- **Every regression gets its own permanent test**: RED first, deterministic (hooks, never sleeps), in the fast gate.
- **A test closes what it opens**, also when it fails: a file left open fails the test that left it (`tests/conftest.py`, ADR 0076).
- Tests use real stores and bytes a real writer produced. An expected value never comes from gregoreo's own output.
- **Tests use the public API only** (ADR 0070). A test drives and observes public names; so does `bench/`. What it may use: public API, a documented test seam (`LiveShard.parked`), an injected option (`coalescing_wait`, a clock, a feed, a pool), and damage written through the medium. A public method may be replaced on one instance through `vars(x)["name"]`, a private one never. ruff's `SLF` holds member access; `test_no_module_takes_a_private_name_of_another` (`tests/test_code_style.py`) holds imports and names given as a string, over `gregoreo/`, `bench/` and `tests/`, and `tests/test_private_names.py` holds its scenarios. What neither sees, such as a name put together at run time, is a reviewer's to see (the ADR lists it). A comparison of live state with a restart through one method shows agreement, not correctness: each field also needs an expected value that did not come through that method.
- **Real senders** (ADR 0024). A change to ingestion is proven against real Prometheus and vmagent in containers (`-m containers`), asserting on the log read back, never on the running store's memory.
- **Processes end to end** (`-m process`, ADR 0065). The process tests start `ingest`, `query` and `deliver` as real processes on one host: samples enter by remote write, and the test reads the answer from `query` and the notification back from `deliver`'s journal.
- **Measure what transfers** (ADR 0046). Publish bytes, I/O and operation counts, outcome counts, scaling curves and memory per series. Python timings, CPU and RSS stay internal and are never compared with other engines. Prefer an op-count assertion to a timing one.

## Way of working

- **Tests by a separate author** (ADR 0047). Tests first, by a different author than the code. The test commit comes first and fails for the right reason. The implementation commits leave `tests/` and the coverage settings untouched: `git diff --stat <test-commit>..HEAD -- tests/` is empty. A wrong test, or a branch no test covers, goes back to the test author. After the implementer's commits and before review, the test author mutates that diff and pins every survivor with a test; an equivalent survivor goes back to the implementer to simplify the code, unless the mutant is no simpler than the code (ADR 0047, amended 2026-12-20). Bench code is written by an implementer too; the test author writes only its tests.
- **UI: a prototype first** (ADR 0062). A change to a page starts with a throwaway prototype on target data: a static site from one script and a mock dataset, every state derived by gregoreo's own series phase machine and drawn by its own renderers, including entities not built yet. It is never committed. The owner accepts it; its numbers become the requirements the test author pins. The product then shows the whole prototype: where the model has no facts yet, its mocked entities come from one read-side port with a deterministic mock in infrastructure, never from the WAL, the audit or the domain, and each carries a "mock" marker; the product is checked against the prototype by a layout snapshot.
- **Small changes** (ADR 0047). A change with no behaviour (docs, comments, a rename with no logic change) needs only the gates. Any change of behaviour, even one line, gets the full process, including a regression test.
- **Reviews.** Each task is reviewed, and each fix round re-reviewed, with probes and mutants; reviewers check that the test commit came first. The final whole-branch review runs on the strongest model available, runs the long time-lapses (`-m timelapse`), which no other step of a branch does, proposes SQLite-style test scenarios, and reviews the UI/UX (a running demo, screenshots, Lighthouse) when the branch has a UI. It always checks the inner types and the closures' fold quality: no parameter duplicating what the outer scope holds, `nonlocal` only for real accumulation, late binding guarded, a long outer kept readable with phase comments, a chain folded as sibling closures. For each thread, queue, lock, Future, Event or process in the Python reference a review asks (ADR 0072): remove it, does anything stop being correct or does the process architecture break? Speed alone is a finding. Does a simpler mechanism give the same guarantee? Do a why-comment and an ADR name the reason? Every finding is fixed or ruled on.
- **Report honestly.** A failing test, a skipped step or a mistake is said plainly, with the fix.
- **Docs in the same change, unasked:**
  - an ADR per decision: `docs/adr/NNNN-kebab-title.md`, the next free number, with context, options, decision, consequences, status and date, listed in `docs/adr/README.md`. Self-contained, with no links to specs or plans. A replaced ADR is marked "Superseded by NNNN", never deleted (ADR 0000);
  - why-comments at every decision: the options, the trade-offs, the cost accepted;
  - the docs split (ADR 0065): what is one for the system stays at the root (`docs/adr/`, `docs/glossary.md`, `docs/event-storming.md`, `docs/development.md`, `docs/features.md` and the root `README.md`); each package has its own `gregoreo/<package>/README.md` (its role, what it reads and writes, its ports and adapters, its SLA and failure behaviour, how to run and test it) and `gregoreo/<package>/docs/` (its gotchas and the formats or protocols it owns). Root docs link to package docs and never repeat them; a term is defined only in the glossary;
  - gotchas for correct-but-surprising behaviour and testing lessons: a gotcha goes to the package it is about (`gregoreo/<package>/docs/gotchas.md`); one that spans packages stays in `docs/gotchas.md`;
  - `docs/glossary.md` for terms, with the exact code names;
  - `gregoreo/facts/docs/checks.md` when check behaviour changes (its `marble` diagrams run as tests, ADR 0043);
  - `docs/features.md`, `docs/event-storming.md` and the README when a feature, the domain or the architecture changes.
- **Wording** in docs, ADRs, comments, commits and PR bodies:
  - impersonal ("Decided: …"), never "the user decided"; "user" is fine for an end user or an operator;
  - no workflow labels (task numbers, plan or finding ids);
  - JSON pretty-printed (2-space indent, one key per line). Fixtures and wire data stay as the code needs them.
- **Specs and plans** are local scaffolding and are never committed; the ADRs are the only design record.
- **Writing for readers** (blog, README): a finding, the number that proves it, a chart. The details go to ADRs and reports.

## Git

- Work on a branch, never on `master`. Stage files by name; never commit secrets.
- A commit subject is a third-person sentence: "Records …", "Writes …".
- Push or open a PR only after the owner's OK for that branch. Never merge, and never delete a branch or a worktree.
