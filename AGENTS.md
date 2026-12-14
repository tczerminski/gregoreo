# AGENTS.md

How gregoreo is built: rules for every agent and every person changing this repository. They are the project's standing decisions. When one of them changes, change it here and record the reason in an ADR.

## What gregoreo is

A time-series database that runs alerting checks in the write path. Alerting is something you can replay and explain, for people and for agents. The WAL is the only source of truth: every decision is a fact in a log, and every view can be rebuilt from the logs.

## Two implementations, two roles

- **Python is the reference** (ADR 0022). It is written for a human reader and is the best-tested, best-commented version. Don't trade clarity, comments or tests for speed. Choosing the right complexity class is design, not optimization: a read-side process may keep in-memory caches rebuilt from the logs, always tested against a fresh-read oracle.
- **Rust comes later** (ADR 0036). Its two goals are maximum performance and full compatibility with the Python oracle, checked by differential tests. Formats (WAL, snapshot, `.col`, audit, HTTP answers) are a shared contract, and a new format lands in Python first.

## Architecture rules

- **Source of truth.** Anything that must survive a restart is a record in the WAL. A derived file is allowed only if it can be deleted without loss, is rebuilt from the log, and is never read back as input (ADR 0018). Ask before adding any other stateful file.
- **Processes.** `ingest` is the only writer. `query`, `compact` and the others read the WAL and the audit and never write to the data directory. Local IPC between processes uses Unix domain sockets, with length-prefixed, versioned frames in the WAL codec.
- **Layering.** `domain` and `application` never import `infrastructure`. HTTP modules do routing and JSON only.
- **Dependencies.** The core is standard library only. An output adapter (a notifier, a cold-storage backend) may have dependencies only when the config names it explicitly; it lives isolated under `gregoreo/adapters/<kind>/<name>/` and is imported lazily.
- **Labels** (ADR 0035). A label gregoreo keeps in the data is `gregoreo_*`. A label that is never stored is `__x__`.
- **Modules** stay under about 600 lines. Split by responsibility.

## Testing: SQLite-style (ADR 0024)

- 100% branch coverage of `gregoreo/`, both with and without `tests/test_fuzz_decoders.py`.
- Crash sweeps, fuzzing of every decoder and parser, refusal tests (a refused recovery never modifies the medium), equivalence state machines, differential tests, and time-lapse scenario tests wherever mechanisms meet over time.
- **Every regression gets its own permanent test.** It is RED first, deterministic (hooks, never sleeps), and in the fast gate.
- Tests use real stores, and only the shapes the store and scanner really produce.
- **Measure what transfers to Rust.** Publish bytes, I/O and operation counts, scaling curves and memory per series. Python wall-clock times stay internal and are never compared with other engines. Performance comparisons are whole stack against whole stack, over the same input path.

Gates, all green before a commit is offered:

```sh
find . -name __pycache__ -not -path './.venv/*' -exec rm -rf {} +
PYTHONDONTWRITEBYTECODE=1 uv run pytest -q
PYTHONDONTWRITEBYTECODE=1 uv run pytest -q --ignore=tests/test_fuzz_decoders.py
uv run ruff check
uv run ruff format --check
```

Slow suites are opt-in markers: `-m process`, `-m containers`, `-m lazyfs`, `-m timelapse`.

## Way of working

- **Two-agent TDD.** One agent writes the tests from the requirements and commits them with RED. A separate agent implements, and may not change anything under `tests/` or the coverage settings. A test that looks wrong goes back to its author.
- **Reviews.**
  - Each task is reviewed, and each fix round re-reviewed, with probes and mutants.
  - The final whole-branch review runs on the strongest model available. It also proposes SQLite-style test scenarios, and reviews the UI/UX (running demo, screenshots, Lighthouse) when the branch has a UI.
  - Every finding is fixed or ruled on.
- **Docs in the same change, unasked:**
  - an ADR per decision, self-contained, with no links to specs or plans;
  - why-comments at every decision;
  - `docs/gotchas.md` for correct-but-surprising behaviour and testing lessons;
  - `docs/glossary.md` for terms, with the exact code names;
  - `docs/event-storming.md` and the README when the domain or architecture changes.
- **Wording:**
  - impersonal ("Decided: …"), never "the user decided";
  - no workflow labels in code, docs or commits;
  - JSON in comments, docstrings and Markdown is pretty-printed (2-space indent, one key per line).
- **Specs and plans** are local scaffolding under `.superpowers/`, never committed.
- **Writing for readers** (blog, README): a finding, the number that proves it, a chart. The details go to ADRs and reports.
