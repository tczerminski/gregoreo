"""CI's partition of the container tests: each runs in exactly one job of a run.

The container tests (`-m containers`) are split between jobs: the corpus
replay alone takes 16 to over 23 minutes on a GitHub runner, so it has a job
of its own, and the containers job deselects it. A split by hand can drop a
test (a renamed test that one job deselects and the other no longer names)
or run one twice. This test reads the workflows and asserts, for each kind
of run, how many jobs run each container test:

- a pull request that touches none of the codec, the WAL or compaction:
  every container test once, except the corpus replay, which is not run;
- a pull request that touches the codec, the WAL, compaction, the replay's
  test or the committed corpora: every container test once, the replay
  included;
- a push to master: every container test once, the replay at most once;
- the nightly schedule: the replay once, no test twice.

Every `--deselect` id must name a collected test: pytest deselects an id
that matches nothing without a word.

How a job's set is found: its `pytest` command's arguments, run again here
with `--collect-only`, so pytest itself resolves the marker expression,
the paths, the node ids and the deselects, as the job's run would.

Why a parser of its own and not a YAML library: the tests depend only on
the standard library, pytest and hypothesis. The workflows use a small,
regular part of YAML (block mappings and lists, `|` and `>-` scalars, flow
lists of plain strings, comments), and that is all `parse` reads.
Constructs a run's job set depends on and this test does not model fail
the test instead of being misread; extend the test with them. They are: an
`if:` on a job or a step that runs pytest, `continue-on-error` there (a
failing replay would pass the run), a `matrix`, `paths-ignore`, and
`PYTEST_ADDOPTS` in any `env` (workflow, job or step), which changes what
the command line selects without showing in it.
"""

import functools
import re
import shlex
import subprocess
import sys
from collections import Counter
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parent.parent
WORKFLOWS = ROOT / ".github" / "workflows"
REPLAY = "tests/containers/test_codec_corpus.py::test_the_committed_corpora_replay_completely"

# Files whose change must run the replay on a pull request: everything it
# runs through. The replay (bench.corpus_compare.compare) appends decoded remote write
# to the store on a DiskMedium, so it reaches the codec, the WAL (wal,
# event_log, disk_medium) and the compacted segment in
# gregoreo/facts/infrastructure/, the log's writer and compaction in
# gregoreo/ingest/infrastructure/, the decoder in
# gregoreo/gateway/adapters/http/; in bench/ the corpora, their reader, the
# remote-write client and the pinned VictoriaMetrics image; in tests/ its own
# test and the one it imports; and the workflow that runs it. One file of each, so a
# filter that lists only the codec, the WAL file and compaction fails here.
REPLAY_PATHS = [
    "gregoreo/facts/infrastructure/column_codec.py",
    "gregoreo/facts/infrastructure/wal.py",
    "gregoreo/facts/infrastructure/event_log.py",
    "gregoreo/ingest/infrastructure/log_writer.py",
    "gregoreo/facts/infrastructure/disk_medium.py",
    "gregoreo/ingest/infrastructure/compactor.py",
    "gregoreo/facts/infrastructure/compacted.py",
    "gregoreo/gateway/adapters/http/remote_write.py",
    "gregoreo/gateway/adapters/http/http_gateway.py",
    "bench/corpus/node-15s.jsonl.zst",
    "bench/corpus.py",
    "bench/corpus_compare.py",
    "bench/remote_write_client.py",
    "bench/images.py",
    "tests/containers/test_codec_corpus.py",
    "tests/test_corpus_compare.py",
    ".github/workflows/corpus-replay.yml",
]
# Files whose change must not: the replay would cost a runner its 16 to 23
# minutes for a change that cannot move it.
OTHER_PATHS = [
    "docs/glossary.md",
    "README.md",
    "gregoreo/query/application/explorer.py",
    "gregoreo/ingest/adapters/port/port_server.py",
    "tests/test_page.py",
]


# --- A reader for the part of YAML the workflows use ------------------------


def _strip_comment(line: str) -> str:
    quote = None
    for i, char in enumerate(line):
        if quote:
            if char == quote:
                quote = None
        elif char in "\"'":
            quote = char
        elif char == "#" and (i == 0 or line[i - 1] in " \t"):
            return line[:i].rstrip()
    return line.rstrip()


def _scalar(text: str) -> Any:
    text = text.strip()
    if text.startswith("[") and text.endswith("]"):
        return [_scalar(item) for item in text[1:-1].split(",") if item.strip()]
    if len(text) >= 2 and text[0] == text[-1] and text[0] in "\"'":
        return text[1:-1]
    return text


_KEY = re.compile(r"^([^\s:#'\"][^:]*?|\"[^\"]*\"|'[^']*'):(?:\s+(.*))?$")


def parse(text: str) -> Any:
    """The document `text` as dicts, lists and strings."""
    lines: list[tuple[int, str, str]] = []
    for raw in text.splitlines():
        stripped = _strip_comment(raw)
        lines.append((len(raw) - len(raw.lstrip(" ")), stripped.strip(), raw))
    value, _ = _block(lines, 0, 0)
    return value


def _next(lines: list[tuple[int, str, str]], i: int) -> int:
    while i < len(lines) and not lines[i][1]:
        i += 1
    return i


def _block(lines: list[tuple[int, str, str]], i: int, indent: int) -> tuple[Any, int]:
    i = _next(lines, i)
    if i >= len(lines) or lines[i][0] < indent:
        return None, i
    indent = lines[i][0]
    if lines[i][1].startswith("- ") or lines[i][1] == "-":
        return _sequence(lines, i, indent)
    return _mapping(lines, i, indent)


def _sequence(lines: list[tuple[int, str, str]], i: int, indent: int) -> tuple[list[Any], int]:
    items: list[Any] = []
    while (i := _next(lines, i)) < len(lines) and lines[i][0] == indent:
        content = lines[i][1]
        assert content.startswith("-"), f"expected a list item: {lines[i][2]!r}"
        rest = content[1:].strip()
        if not rest:
            value, i = _block(lines, i + 1, indent + 1)
        elif _KEY.match(rest):
            # A mapping that starts on the item's line: read it as if that
            # line were indented like the keys under it.
            shifted = indent + (len(content) - len(rest))
            lines[i] = (shifted, rest, lines[i][2])
            value, i = _mapping(lines, i, shifted)
        else:
            value, i = _scalar(rest), i + 1
        items.append(value)
    return items, i


def _mapping(lines: list[tuple[int, str, str]], i: int, indent: int) -> tuple[dict[str, Any], int]:
    result: dict[str, Any] = {}
    while (i := _next(lines, i)) < len(lines) and lines[i][0] == indent:
        match = _KEY.match(lines[i][1])
        assert match, f"not a key the reader knows: {lines[i][2]!r}"
        key, rest = _scalar(match[1]), (match[2] or "").strip()
        if rest in ("|", "|-", "|+", ">", ">-", ">+"):
            body: list[str] = []
            i += 1
            while i < len(lines) and (not lines[i][2].strip() or lines[i][0] > indent):
                body.append(lines[i][2])
                i += 1
            margin = min((len(b) - len(b.lstrip(" ")) for b in body if b.strip()), default=0)
            body = [b[margin:] for b in body]
            joined = "\n".join(body) if rest[0] == "|" else " ".join(b for b in body if b.strip())
            joined = joined.strip("\n")
            result[key] = joined if rest.endswith("-") else joined + "\n"
        elif rest:
            result[key], i = _scalar(rest), i + 1
        else:
            result[key], i = _block(lines, i + 1, indent + 1)
    return result, i


def test_the_reader_reads_what_the_workflows_use() -> None:
    text = (
        "on:\n"
        "  pull_request:\n"
        "    paths:\n"
        '      - "a/**" # a comment\n'
        "  push:\n"
        "    branches: [master, 'x']\n"
        "jobs:\n"
        "  one:\n"
        "    steps:\n"
        "      - uses: x@y # v1\n"
        "        with:\n"
        "          k: v\n"
        "      - name: two lines\n"
        "        run: >-\n"
        "          uv run pytest -m containers\n"
        "          --deselect a::b\n"
        "      - run: |\n"
        "          echo '# not a comment'\n"
        "          uv run pytest -m js | tee js.log\n"
    )
    assert parse(text) == {
        "on": {"pull_request": {"paths": ["a/**"]}, "push": {"branches": ["master", "x"]}},
        "jobs": {
            "one": {
                "steps": [
                    {"uses": "x@y", "with": {"k": "v"}},
                    {
                        "name": "two lines",
                        "run": "uv run pytest -m containers --deselect a::b",
                    },
                    {"run": "echo '# not a comment'\nuv run pytest -m js | tee js.log\n"},
                ]
            }
        },
    }


# --- Workflows, triggers and jobs -------------------------------------------


@functools.cache
def _workflows() -> dict[str, dict[str, Any]]:
    return {path.name: parse(path.read_text()) for path in sorted(WORKFLOWS.glob("*.yml"))}


def _glob(pattern: str) -> re.Pattern[str]:
    """A GitHub Actions path filter: `**` crosses `/`, `*` and `?` do not."""
    out, i = "", 0
    while i < len(pattern):
        if pattern.startswith("**/", i):
            out, i = out + "(?:.*/)?", i + 3
        elif pattern.startswith("**", i):
            out, i = out + ".*", i + 2
        elif pattern[i] == "*":
            out, i = out + "[^/]*", i + 1
        elif pattern[i] == "?":
            out, i = out + "[^/]", i + 1
        else:
            out, i = out + re.escape(pattern[i]), i + 1
    return re.compile(out)


def _path_matches(patterns: list[str], path: str) -> bool:
    # The last pattern that matches decides; a `!` pattern excludes.
    matched = False
    for pattern in patterns:
        negated = pattern.startswith("!")
        if _glob(pattern.removeprefix("!")).fullmatch(path):
            matched = not negated
    return matched


def _triggered(on: Any, event: str, changed: str | None = None) -> bool:
    """Whether a workflow with `on` runs for `event` (a PR to master changing `changed`)."""
    if isinstance(on, str):
        on = {on: None}
    elif isinstance(on, list):
        on = dict.fromkeys(on)
    if event not in on:
        return False
    spec = on[event] or {}
    if not isinstance(spec, dict):
        return True
    assert "paths-ignore" not in spec, "paths-ignore is not modelled; extend the test"
    assert "branches-ignore" not in spec, "branches-ignore is not modelled; extend the test"
    if "branches" in spec and "master" not in spec["branches"]:
        return False
    if "paths" in spec:
        return changed is not None and _path_matches(spec["paths"], changed)
    return True


def test_the_path_filter_reads_globs_as_github_does() -> None:
    assert _path_matches(["gregoreo/**"], "gregoreo/facts/infrastructure/wal.py")
    assert not _path_matches(["gregoreo/*"], "gregoreo/facts/infrastructure/wal.py")
    assert _path_matches(["**/wal.py"], "wal.py")
    assert _path_matches(["**.py"], "a/b.py")
    assert not _path_matches(["gregoreo/**", "!gregoreo/application/**"], "gregoreo/application/x")


def pytest_arguments(command: str) -> list[list[str]]:
    """The arguments of every `pytest` in a shell command, up to a pipe or `&&`."""
    found = []
    for line in command.splitlines():
        tokens = shlex.split(line, comments=True)
        for n, token in enumerate(tokens):
            if " " in token and "pytest" in token:
                found += pytest_arguments(token)
            elif token == "pytest" or token.endswith("/pytest"):  # noqa: S105 (a command-line token, no secret)
                rest = []
                for argument in tokens[n + 1 :]:
                    if argument in {"|", "||", "&&", ";"}:
                        break
                    rest.append(argument)
                found.append(rest)
    return found


def _jobs(workflow: Mapping[str, Any]) -> dict[str, list[list[str]]]:
    """Each job of `workflow`, with the arguments of each pytest it runs."""
    assert "PYTEST_ADDOPTS" not in (workflow.get("env") or {}), "PYTEST_ADDOPTS is not modelled"
    jobs = {}
    for name, job in workflow["jobs"].items():
        assert "PYTEST_ADDOPTS" not in (job.get("env") or {}), f"job {name}: PYTEST_ADDOPTS"
        commands = []
        for step in job.get("steps") or []:
            assert "PYTEST_ADDOPTS" not in (step.get("env") or {}), f"job {name}: PYTEST_ADDOPTS"
            found = pytest_arguments(step.get("run") or "")
            if found:
                # Which runs a step runs in is read from `on` alone; a
                # condition of its own changes the count, and
                # continue-on-error hides the failure the count is for.
                assert "if" not in step, f"job {name}: a step-level `if` is not modelled"
                assert "continue-on-error" not in step, f"job {name}: continue-on-error"
            commands += found
        if commands:
            # The same for the job: a condition, continue-on-error, or a
            # matrix that repeats it.
            assert "if" not in job, f"job {name}: a job-level `if` is not modelled"
            assert "continue-on-error" not in job, f"job {name}: continue-on-error"
            assert "matrix" not in (job.get("strategy") or {}), f"job {name}: a matrix"
        jobs[name] = commands
    return jobs


# --- What each pytest command selects ---------------------------------------

_OUTPUT_ONLY = {"-v", "-vv", "-q", "-s", "-rs", "--no-cov"}


@functools.cache
def _collected(arguments: tuple[str, ...]) -> frozenset[str]:
    # `--assert=plain`: pytest otherwise rewrites the asserts of every test
    # module as it imports it, for the messages of tests that fail. Nothing
    # runs here, and it was 5 of a collection's 8.6 s.
    run = subprocess.run(
        [
            *(sys.executable, "-m", "pytest", "--collect-only", "-q", "--no-cov"),
            *("--assert=plain", "-p", "no:cacheprovider", *arguments),
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=300,
        check=False,
    )
    assert run.returncode == 0, f"pytest {' '.join(arguments)}:\n{run.stdout}{run.stderr}"
    return frozenset(line for line in run.stdout.splitlines() if "::" in line)


def collected(arguments: Iterable[str]) -> frozenset[str]:
    """The tests `pytest <arguments>` runs; asked once per selection."""
    return _collected(tuple(a for a in arguments if a not in _OUTPUT_ONLY))


def _container_tests(arguments: list[str]) -> frozenset[str]:
    """The container tests a job's `pytest <arguments>` runs."""
    markers = [arguments[n + 1] for n, a in enumerate(arguments) if a == "-m"]
    if not markers:
        return frozenset()  # pytest's addopts: `-m "not containers and ..."`
    expression = markers[-1]  # the last -m wins, over addopts' too
    if expression != "containers":
        assert not re.search(r"(?<!not )\bcontainers\b", expression), (
            f"-m {expression!r} is not modelled; extend the test"
        )
        return frozenset()
    return collected(arguments)


@functools.cache
def _all_container_tests() -> frozenset[str]:
    return collected(("-m", "containers"))


def _runs(event: str, changed: str | None = None) -> Counter[Any]:
    """How many jobs run each container test in a run caused by `event`."""
    counts: Counter[Any] = Counter()
    for workflow in _workflows().values():
        if _triggered(workflow["on"], event, changed):
            for commands in _jobs(workflow).values():
                for arguments in commands:
                    counts.update(_container_tests(arguments))
    return counts


def _expected(replay: int) -> Counter[Any]:
    counts = Counter(dict.fromkeys(_all_container_tests(), 1))
    counts[REPLAY] = replay
    return +counts


def test_the_replay_is_a_container_test() -> None:
    # Its id is spelled out in the workflows; a rename must fail here first.
    assert REPLAY in _all_container_tests()
    assert len(_all_container_tests()) > 1


def test_every_deselected_id_names_a_collected_test() -> None:
    for name, workflow in _workflows().items():
        for job, commands in _jobs(workflow).items():
            for arguments in commands:
                for n, argument in enumerate(arguments):
                    if argument == "--deselect":
                        assert arguments[n + 1] in _all_container_tests(), (name, job)


@pytest.mark.parametrize("changed", OTHER_PATHS)
def test_a_pull_request_elsewhere_runs_every_container_test_once_but_not_the_replay(
    changed: str,
) -> None:
    assert _runs("pull_request", changed) == _expected(replay=0)


@pytest.mark.parametrize("changed", REPLAY_PATHS)
def test_a_pull_request_on_the_codec_the_wal_or_compaction_runs_the_replay_too(
    changed: str,
) -> None:
    assert _runs("pull_request", changed) == _expected(replay=1)


def test_a_push_to_master_runs_every_container_test_once() -> None:
    runs = _runs("push", "gregoreo/facts/infrastructure/wal.py")
    assert runs[REPLAY] <= 1
    runs[REPLAY] = 1
    assert runs == _expected(replay=1)


def test_the_nightly_schedule_runs_the_replay_once_and_nothing_twice() -> None:
    runs = _runs("schedule")
    assert runs[REPLAY] == 1
    assert max(runs.values()) == 1
