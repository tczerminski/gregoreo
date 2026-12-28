# Developing, testing and benchmarking gregoreo

gregoreo supports Linux only ([ADR 0052](adr/0052-linux-only.md)), so the
gates run in a Linux container. Requires [Docker](https://docs.docker.com/get-docker/).

```sh
docker compose --profile dev run --rm gates
```

The service builds the `dev` stage of the `Dockerfile` (Python 3.14, uv, the
project's dependencies, a non-root user), mounts the worktree read-only, copies
it into a writable directory and runs the gates of `AGENTS.md` there, so no
`.hypothesis`, `__pycache__` or `.coverage` reaches the host tree. The `dev`
service does the same for any other command:

```sh
docker compose --profile dev run --rm dev uv run pytest -m process --no-cov
docker compose --profile dev run --rm dev uv run pytest tests/test_wal.py --no-cov
docker compose --profile dev run --rm -e GREGOREO_HYPOTHESIS=deep dev uv run pytest -q -n logical --dist worksteal
docker compose --profile dev run --rm dev   # a shell
```

Both services rebuild the image on every run (`pull_policy: build`; about a
second when nothing changed), so a changed `Dockerfile` is never gated on the
image built before it. The copy lives as long as the container: what a command
writes into it (a data directory, caches) is gone after the run. Each worktree
is its own compose project, with its own image and its own uv cache, a named
volume: a changed lock file downloads only the packages that changed. `docker
compose --profile dev down -v` removes it.

On macOS, and on any system but Linux, the tests do not run: `pytest` stops
before collecting anything, and `python -m gregoreo` exits 2 before it opens
anything, each with one line naming the container.

Inside a Linux environment with Python 3.14 and
[uv](https://docs.astral.sh/uv/) the commands run directly:

```sh
uv run pytest -n logical --dist worksteal --ignore=tests/test_fuzz_decoders.py
uv run pytest -n logical --dist worksteal --no-cov tests/test_fuzz_decoders.py
uv run ruff check
uv run ruff format
uv run mypy
uv run vulture gregoreo/ vulture_whitelist.py --min-confidence 60 --ignore-decorators @override
```

CI runs the linter and the formatting check, and the gates in the same image
as above, on every push to `master` and on pull requests (ADR 0052).

### What runs where

| Suite | In the container (`gates`, `dev`) | CI |
| --- | --- | --- |
| The gates: `pytest` over the suite without the fuzzer, then over the fuzzer (ADR 0076), `ruff` (its rule families: ADR 0071), `mypy` (ADR 0068), `vulture` (ADR 0069) | yes, `gates` | `test` job, same image |
| `-m process`, the real processes, together and killed | yes, `dev` | `test` job, same image |
| The deep profile | yes, `dev` | nightly, `deep`, same image |
| `-m timelapse`, in the final review of a branch | yes, `dev` | nightly, `timelapse`, same image |
| `-m js` | no: the image has no node and no Chrome | `js` job, runner's CPython |
| `-m containers`, `-m lazyfs` | no: the image has no container runtime, and the tests run gregoreo in the test process | `containers` and `lazyfs` jobs; the corpus replay in `corpus-replay.yml` and nightly's `codec-corpus`; runner's CPython |
| pip-audit over `uv.lock`, not a gate (below) | yes, `dev`, by hand | `pip-audit` job in `ci.yml` and in nightly |

The suites marked "no" run on a Linux host that has what they need, or in CI
only. The CI jobs that run on the runner's CPython (whatever patch
ubuntu-latest carries) rather than the image's: `lint` (ruff does not depend
on CPython's patch, and runs in the image too, as a gate), `js` (node and
Chrome), `containers`, `lazyfs`, `corpus-replay` and `codec-corpus` (a
container runtime), and `bench-smoke` (it runs where `bench.yml` measures).
A failure only one of them shows may come from that difference.

### A check that is not a gate

One more CI job checks the tree without being a gate: nothing in a change
has to make it green before review, and it is red for a reason the gates
cannot see. The tool is not in `uv.lock` or in the gates' image; it is
pinned where it runs ([ADR 0024](adr/0024-tested-like-sqlite.md),
amendment of 2026-12-20).

**pip-audit: known vulnerabilities in the locked packages.** pip-audit
2.10.1 reads an export of `uv.lock` (every group and extra; the runtime
has no dependencies) and looks each pinned version up in the OSV and PyPI
advisory databases. It runs in `ci.yml` on every pull request and every
push to `master`, which catches a change that locks a known-vulnerable
version, and in `nightly.yml` every night, which catches an advisory
published with no commit. Not a gate: nothing in the tree can make it
green, as an advisory published today turns it red with no change. By
hand, in the container:

```sh
docker compose --profile dev run --rm dev bash -euo pipefail -c 'uv export --locked --all-groups --all-extras --no-emit-project --format requirements.txt --output-file /tmp/requirements.txt && uvx pip-audit==2.10.1 --disable-pip --strict -r /tmp/requirements.txt'
```

On a finding, bump the package in a change of its own. The first run,
2026-12-20: 44 pinned packages, no known vulnerabilities.

## How it is tested

gregoreo is a database whose WAL is the source of truth: a bug in it loses
acknowledged samples or alert history for good, and nobody notices until an
incident isn't alerted. So it is tested the way
[SQLite is](https://www.sqlite.org/testing.html), adapted to a Python
prototype ([ADR 0024](adr/0024-tested-like-sqlite.md)). Correctness first,
speed later ([ADR 0022](adr/0022-python-prototype-correctness-first-rust-later.md)).

- **100% branch coverage, enforced.** `pytest` runs coverage with
  `branch = true` and `fail_under = 100`, in CI too. Branch,
  not line: an `if` whose `else` never ran is an untested decision. Below
  100, a new untested branch would hide among old ones. The gate leaves the
  fuzzer's file out, so coverage comes from behaviour tests, not from random
  inputs that happen to pass through; the fuzzer runs beside it, with no
  coverage (ADR [0076](adr/0076-the-gates-run-in-parallel.md)). The handful of
  `# pragma: no cover` lines each say why (code that ends the process or
  runs only in a spawned child, an exhaustive `match`).
- **A failure at every write.** `tests/faults.for_each_failure` runs a
  scenario on an in-memory medium that fails at write 1, then 2, 3, ...,
  once cleanly and once leaving a torn, half-written record, and after
  each checks what a restart sees: nothing acknowledged is lost, and the
  log always opens again. SQLite's anomaly loop, for every scenario that
  writes durably: appends, deliveries, rolls, retention, drops, catalog
  compaction, the audit log.
- **Every decoder fuzzed.** Each decoder of bytes from disk or from the
  network (snappy, protobuf, zstd) has a Hypothesis test: any bytes,
  damaged or random, give either exactly what was written (it re-encodes to
  the same bytes) or `WALCorrupted`, never another exception. The first run
  found two real bugs.
- **A power cut at every system call.** On disk, every system call goes
  through an injectable `FileOps`. A model of it with a page cache for file
  data and directory entries cuts the power at call 1, 2, 3, ... of a run
  with rolls, retention and drops; recovery must keep every acknowledged
  sample. It found a real bug: recovery trusted unsynced page-cache data
  (ADR [0039](adr/0039-the-disk-medium.md)).
- **Real processes killed, and a real page cache dropped.** `ingest` is
  killed with `kill -9` at random points, and on Linux run over LazyFS,
  which drops unsynced data like a power cut. Every acknowledged batch must
  come back, unless retention deleted it.
- **Recovery refuses, and refusing changes nothing.** Each check recovery
  makes (a record of another log, a broken hash chain, a catalog that
  disagrees with the segments, an audit that leads the log, ...) has a
  test that it refuses to start, and that the files on the medium are byte
  for byte what they were before. An operator can always look at the
  evidence.
- **Equivalence state machines.** Hypothesis drives random sequences of
  writes, crashes, rolls, restarts and retention, and checks that a store
  recovered from a snapshot is indistinguishable from one replayed from the
  whole log: the same state, the same alerts, the same audit, the same
  bytes on disk. Another holds a local start (the hot tail only) to a
  full-read start and to the live store at every step, a resend at the hot
  tail's boundary included; `gregoreo verify` is held to the full read by a
  differential over drawn damage.
- **Checked against references and real senders.** The hand-written remote
  write decoders are compared with `protobuf` and `cramjam` on the same
  inputs. In a separate CI job, real Prometheus and vmagent containers
  write to gregoreo, and the WAL read back must equal what the sender
  scraped, with every acknowledged sample in it. One of them has Prometheus
  send a real node_exporter's metrics while gregoreo compacts, and prints
  the bytes per sample of each segment as WAL and as `.col`
  (`tests/containers/test_compacted_size.py`; no number asserted).
- **Time-lapses.** Compaction and retention run over simulated weeks of
  data and over drawn scripts, checked at every step (the `timelapse`
  marker below).
- **The same randomness in CI.** CI loads a derandomized Hypothesis
  profile, so a run is reproducible and coverage doesn't depend on luck;
  locally the tests keep exploring new inputs.
- **Links checked.** `tests/test_readme_links.py` fails when a relative
  link or image in the README or in `docs/*.md` points at a file or a
  heading that doesn't exist.

What isn't there, and why: MC/DC (no maintained tool measures it for
Python; mutation testing is the stronger check, done by hand on every
change, ADR 0047) and
out-of-memory injection (Python has no reliable hook, and the prototype
doesn't promise to survive it).

## Running the tests

The gates run the unit tests on every CPU, held to 100% branch coverage
(ADR 0024), and the fuzzer's file after them. One file needs neither the
workers nor the coverage bound, which one file cannot reach:

```sh
uv run pytest tests/test_wal.py --no-cov
```

pytest starts workers only when asked: each imports and collects the tests
before it runs one, which costs one file more than it saves. A slow run by
hand (the whole suite, the deep profile) asks for one worker per logical CPU
with `-n logical --dist worksteal` (pytest-xdist, ADR
[0076](adr/0076-the-gates-run-in-parallel.md)). Give it `-n 4`, say, where
memory is short: every worker is a process with the whole suite imported. `-n 0`
runs the same command in one process, to see whether a failure needs its
neighbours. With `-s`, what a test prints to stdout is lost under workers.

Tests against real Prometheus and vmagent containers
(`tests/containers`, ADR 0024 "Real senders") are left out of the gates: they need
a container runtime and take about seven minutes. Run them with:

```sh
uv run pytest -m containers --no-cov
```

They skip, with the reason, when no runtime answers. With Docker nothing is
to set. With Podman, point testcontainers at its socket and turn off Ryuk,
testcontainers' reaper container, which often fails on Podman:

```sh
export DOCKER_HOST="unix://$XDG_RUNTIME_DIR/podman/podman.sock"
export TESTCONTAINERS_RYUK_DISABLED=true
```

The containers reach gregoreo on the host as `host.containers.internal`
under Podman and `host.docker.internal` under Docker; `GREGOREO_IT_HOST`
overrides the name. CI runs them on Linux with Docker, with
`GREGOREO_IT_REQUIRE_RUNTIME=1`, which turns a missing runtime from a skip
into a failure. The `containers` job runs all of them but one; the corpus
replay (`test_the_committed_corpora_replay_completely`: 16:01 and 22:56 in two
finished runs, and one run cancelled inside it after 23:38) runs on a pull
request only when it changes the codec, the WAL, compaction, the replay's test
or harness, or the corpora
([corpus-replay.yml](../.github/workflows/corpus-replay.yml), a timeout of
50 minutes), and every night in the `codec-corpus` job of
[nightly.yml](../.github/workflows/nightly.yml).

Four more markers are left out of the plain run too:

- `process` starts and kills real `python -m gregoreo` processes:
  `ingest`, `query`, `deliver` and `gateway`:
  `uv run pytest -m process --no-cov`. CI runs it, in the gates' image.
  Its end-to-end test (`tests/test_end_to_end.py`) runs all four on one
  host: samples enter the `gateway` by remote write, `query` shows the alert,
  and `deliver`'s journal is read back, also after a restart and after a
  torn last line. `tests/test_gateway_process.py` runs the gateway before an
  `ingest` that is killed and stopped. `tests/test_processes_together.py` and
  `tests/test_processes_killed.py` run all four together and kill them, at chosen points and at
  random ones. `tests/test_checks_changed_while_running.py` changes the checks of a running
  `ingest` while samples come. `tests/test_checks_process.py` does it with `gregoreo checks`, as a
  person at a terminal does, beside processes that are killed.
- `js` runs the status page's script (`gregoreo/query/adapters/http/static/shard.js`)
  in node, through `tests/js/shard_harness.js`: the stale older page rule
  against the Python one, and the listeners each request leaves (about
  1 s): `uv run pytest -m js --no-cov`. Skipped without `node`, so a
  skipped run is not a green one. CI runs it in its own `js` job, which
  fails on a skip as on a failing test.
- `lazyfs` runs `ingest` over LazyFS in a Linux container and cuts the
  power 15 times (about 30 s warm, a few minutes for the first image
  build): `uv run pytest -m lazyfs --no-cov`, with `DOCKER_HOST` set as
  above for Podman; see [tests/lazyfs/README.md](../tests/lazyfs/README.md).
  CI runs it on Linux.
- `timelapse` runs the long compaction and retention time-lapses, a
  simulated week over 36 series and 200 drawn scripts among them (526 s
  on 10 CPUs):
  `uv run pytest -m timelapse -n logical --dist worksteal --no-cov -v -o faulthandler_timeout=1800`.
  The fixed ones compare each simulated hour in a forked child, beside the
  script (ADR [0077](adr/0077-a-time-lapse-compares-in-a-forked-child.md)). They are no part
  of the gate, which keeps the short ones: they run in the final review of a
  branch, in the `dev` service, and nightly or on demand in CI, in
  [.github/workflows/nightly.yml](../.github/workflows/nightly.yml).
  `tests/test_check_lives_timelapse.py`, checks that come, change, go and come back, runs one week in
  the gate and four here. `tests/test_lives_of_many_checks.py`, 24 random lives of shards whose
  starts write several records and are cut anywhere, runs here alone.

The machines run a few dozen examples each in the plain run, to keep it
a gate run before each commit. The deep run is the same tests with 300
examples or more per deepened machine, random, with no deadline
(`tests/hypothesis_profiles.py`, ADR 0045); it belongs to the gate before
a pull request, with `-m process` (both in the `dev` service on a Mac) and
`-m js` (CI only on a Mac):

```sh
GREGOREO_HYPOTHESIS=deep uv run pytest -q -n logical --dist worksteal
```

CI runs the deep profile nightly and on demand, as the `deep` job of
[.github/workflows/nightly.yml](../.github/workflows/nightly.yml): new
random examples every night, outside the coverage gate.

## Running the benchmarks

The README shows the latest master's charts, regenerated by CI on every
change ([`bench.yml`](../.github/workflows/bench.yml), ADR
[0016](adr/0016-benchmarks-in-ci-charts-in-the-readme.md)).

### Push vs poll

`bench/` compares checks evaluated in the write path (push) with a
Prometheus-like evaluator that polls the store every T seconds (poll). Both
run the same `Check` over the same seeded data; only the
evaluation model differs (ADR [0012](adr/0012-benchmark-methodology.md)).

```sh
uv run python -m bench run --preset quick   # about a minute; a smoke test
uv run python -m bench run --preset full    # about half an hour
uv run python -m bench validate bench/results/<run>   # one minute in real time
uv run python -m bench charts bench/results/<run>     # re-render charts and SUMMARY.md
```

Each run writes `bench/results/<UTC timestamp>/`: `results.csv` (one row
per configuration), `timeline.csv` (per second, spike and storm),
`meta.json` (commit, sync method, Python, OS, CPU, preset, seed, caps),
`charts/` (SVG and 2x PNG, plus 16:9 slide variants) and `SUMMARY.md`.

Data time is virtual: nothing sleeps, and push's latency is data-time delay
plus the measured processing time; poll's rows give the data-time delay alone.
`validate` checks that against a real-time run; it also shows that a process
sleeping between scrapes processes several times slower than the busy loop,
so push's microsecond latencies are lower bounds. Read the caveats in
`SUMMARY.md` before quoting a number.

### The whole stack against VictoriaMetrics + vmalert

Poll above runs in gregoreo's own process, so it models *when* a poller
looks (outcomes and data-time delay), not what polling costs. For cost, `stack` runs the
real competitor: VictoriaMetrics and vmalert as native processes (pinned,
checksum-verified binaries, downloaded to `bench/.tools/` on first use),
against gregoreo's two: `ingest` and the `gateway` that takes its HTTP.
Every figure covers both processes of either stack. Both are fed the same scrapes the way
production feeds them: Prometheus remote write (snappy, at most 2,000
samples per request, one request at a time) to `/api/v1/write`:

```sh
uv run python -m bench stack --preset quick   # about 15.5 minutes
uv run python -m bench stack --preset full    # about 1 h 40 min
uv run python -m bench stack --preset quick --scraping-cluster  # fed by two replicas
uv run python -m bench stack --preset quick --protocol text  # the text format, as before
uv run python -m bench stack-report bench/results/stack-<run>
```

`--scraping-cluster` sends every scrape twice, from replicas
`__replica__="r0"` and `"r1"` of one `gregoreo_cluster`. gregoreo runs with
the default scrapers' config and keeps the leader's samples; VictoriaMetrics
runs its documented setup for such senders, the replica label dropped on
ingestion and `-dedup.minScrapeInterval` set to the scrape interval. It
reports the whole stack (CPU, RSS, disk, detection latency) first, and
storage alone and alerting alone as a breakdown, in `STACK.md` (ADR [0014](adr/0014-alerting-cost-against-a-real-stack.md)).

### Recovery

What a start costs, by how many closed segments the log holds (the numbers
in ADR 0042, "Measurements"; their raw lines in
[docs/bench/recovery](bench/recovery/)):

```sh
uv run python -m bench.recovery --closed 40 --series 200 --repeat 5
```

It prints one JSON line: start time, time to the first acknowledged write,
peak RSS and bytes read, median and spread, and the `gregoreo` it imported
(the working directory decides which checkout that is).

### Syncs per request

What a sync per request costs, by senders and samples per request (the
numbers in ADR [0072](adr/0072-ingest-has-one-thread.md), "Costs"):

```sh
uv run python -m bench.ingest_syncs   # about 15 seconds
```

It counts the WAL's syncs and bytes where the store makes them, each request
a batch of its own beside every sender's request merged into one. No clock is
read, so a run prints the same JSON on any machine.

### Many checks

What a snapshot and a restart cost a shard with up to 100,000 checks, and what a bundle
that defines checks costs a running one (the numbers and what they say are in
[docs/bench/checks-cost.md](bench/checks-cost.md)):

```sh
uv run python -m bench checks-cost   # about 2 minutes
```

It prints a JSON object of rows. Every count in it is the same on any machine; `seconds` is
the machine's.

### The same samples by remote write and by the port

Where the CPU of the `gateway` and `ingest` goes on a remote write (ADR
[0014](adr/0014-alerting-cost-against-a-real-stack.md), "Where ingest's CPU goes", and its
amendment "The gateway in the benchmarks"),
then what the same samples cost through the ingest port (ADR
[0079](adr/0079-the-ingest-port-is-a-stream-of-facts.md), "Measured through the
port"):

```sh
uv run python -m bench.ingest_profile   # [--per-frame 100 2000]
```

The profile's shares are times, and stay internal. The port's part, printed last as
JSON, is counts: bytes, receives, sends, and the WAL's writes and syncs.

The bytes per sample of each layout the port could have had (ADR
[0079](adr/0079-the-ingest-port-is-a-stream-of-facts.md), "Samples by id, in columns"):

```sh
uv run python -m bench.port_layouts
```
