"""The CI checks that are not gates: `pip-audit` and the nightly `mutmut`.

Neither blocks a merge by being green; each exists to bring news. pip-audit
reads the locked packages against the advisory databases, on every pull
request and every push to master (a change to uv.lock) and every night (an
advisory published with no commit at all). mutmut mutates the functions of
`gregoreo/` changed lately and runs the fast gate's tests against each
mutant; a mutant that survives is a missing test.

The workflows are read by the YAML reader of tests/test_ci_partition.py (the
tests depend only on the standard library, pytest and hypothesis), and the
mutmut job's steps run here under bash, as GitHub's runner runs them, with
stand-ins on PATH: a `git` that answers from trees the test holds
(tests/fake_git.py; the image has no git), a `docker` that runs the
container's command here, and a `uv` that plays mutmut. What a night selects,
runs, keeps and reports is checked, not how the steps' text looks; the
selection's real git semantics (that the base is the tree of a day ago, a
merge included) are git's and were checked by hand.
"""

import os
import re
import subprocess
import sys
import tomllib
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

from tests import fake_git
from tests.test_ci_partition import _parse

ROOT = Path(__file__).resolve().parent.parent
WORKFLOWS = ROOT / ".github" / "workflows"

MUTMUT = re.compile(r"--with mutmut==(\d+\.\d+\.\d+)\s")


def _workflow(name: str) -> Any:
    return _parse((WORKFLOWS / name).read_text())


def _step(job: dict[str, Any], **match: str) -> Any:
    [step] = [s for s in job["steps"] if all(s.get(k) == v for k, v in match.items())]
    return step


def _uses(job: dict[str, Any], action: str) -> list[dict[str, Any]]:
    return [s for s in job["steps"] if (s.get("uses") or "").startswith(action + "@")]


# --- pip-audit --------------------------------------------------------------

# The audit, whole: the export of every group of uv.lock (`--locked` fails on
# a lock that disagrees with pyproject.toml), then pip-audit, pinned, over
# that file and nothing else (`-r`), with pip kept out (`--disable-pip`: the
# export is pinned and hashed, and pip resolving it again could audit other
# versions) and a package it cannot collect failing the audit (`--strict`).
# Whole lines, so a flag dropped, an `|| true` added or another file read
# fails here.
AUDIT = [
    'uv export --locked --all-groups --all-extras --no-emit-project --format requirements.txt --output-file "$RUNNER_TEMP/requirements.txt"',
    'uvx pip-audit==2.10.1 --disable-pip --strict -r "$RUNNER_TEMP/requirements.txt"',
]


def _audits(job: dict[str, Any]) -> None:
    """The job runs the audit on every event it is started by."""
    assert "if" not in job
    assert all("if" not in step for step in job["steps"])
    assert "continue-on-error" not in job
    [step] = [s for s in job["steps"] if s.get("run")]
    assert step["run"].splitlines() == AUDIT
    assert "shell" not in step
    assert "timeout-minutes" in job


def test_every_pull_request_and_push_to_master_audits_the_locked_packages() -> None:
    ci = _workflow("ci.yml")
    assert "pull_request" in ci["on"]
    assert ci["on"]["push"]["branches"] == ["master"]
    _audits(ci["jobs"]["pip-audit"])


def test_the_nightly_audits_them_too_with_the_same_pip_audit() -> None:
    nightly = _workflow("nightly.yml")
    assert "schedule" in nightly["on"]
    _audits(nightly["jobs"]["pip-audit"])


def test_pip_audit_stays_out_of_the_lock() -> None:
    # A pinned tool run by uvx: a lock entry would put it, and its own
    # dependencies, into the image every gate runs in.
    assert "pip-audit" not in (ROOT / "uv.lock").read_text()
    assert "mutmut" not in (ROOT / "uv.lock").read_text()


# --- mutmut: the job ---------------------------------------------------------


def _mutmut() -> Any:
    return _workflow("nightly.yml")["jobs"]["mutmut"]


def test_mutmut_runs_on_the_schedule_and_by_hand() -> None:
    on = _workflow("nightly.yml")["on"]
    assert on["schedule"][0]["cron"]
    assert "workflow_dispatch" in on
    assert "timeout-minutes" in _mutmut()


def test_the_checkout_has_the_history_the_selection_reads() -> None:
    # A shallow clone (checkout's default depth 1) has neither the tree of a
    # day ago nor origin/master.
    [checkout] = _uses(_mutmut(), "actions/checkout")
    assert str(checkout["with"]["fetch-depth"]) == "0"


def test_the_selection_runs_on_the_projects_uv() -> None:
    job = _mutmut()
    [setup] = _uses(job, "astral-sh/setup-uv")
    assert setup["with"]["version-file"] == ".tool-versions"
    assert job["steps"].index(setup) < job["steps"].index(_step(job, id="changed"))


def test_mutmut_is_pinned_and_runs_only_when_a_function_was_selected() -> None:
    step = _mutation_step()
    pins = MUTMUT.findall(step["run"])
    assert set(pins) == {"3.10.0"}
    assert len(pins) == len(re.findall(r"\bmutmut (?:run|results)\b", step["run"]))
    assert step["if"] == "steps.changed.outputs.globs != ''"
    assert step["env"]["GLOBS"] == "${{ steps.changed.outputs.globs }}"


def test_mutmut_mutates_gregoreo_with_the_gates_tests_and_no_coverage_gate() -> None:
    config = tomllib.loads((ROOT / "pyproject.toml").read_text())["tool"]["mutmut"]
    assert config["source_paths"] == ["gregoreo/"]
    assert "--no-cov" in config["pytest_add_cli_args"]
    # The fast gate's selection is pytest's addopts; nothing here widens it.
    assert not any(a.startswith("-m") for a in config["pytest_add_cli_args"])
    # The tests run in mutmut's copy, which holds only what it is told to
    # copy: these tests run tools/changed_functions.py.
    assert "tools/" in config["also_copy"]


def test_the_lists_are_kept_whatever_the_night_did_and_before_it_fails() -> None:
    job = _mutmut()
    [upload] = _uses(job, "actions/upload-artifact")
    assert upload["if"] == "always()"
    assert upload["with"]["path"].split() == ["survivors.txt", "problems.txt"]
    assert upload["with"]["if-no-files-found"] == "ignore"
    sort = _sort_step()
    assert sort["if"] == "always() && steps.changed.outputs.globs != ''"
    # Sorted after the run, kept after the sort, judged last, so a red night
    # still leaves its lists.
    steps = job["steps"]
    order = [steps.index(s) for s in (_mutation_step(), sort, upload, _check_step())]
    assert order == sorted(order)
    assert "if" not in _check_step()


# --- mutmut: the steps, run under bash ----------------------------------------


def _mutation_step() -> Any:
    return _step(_mutmut(), name="Mutants of the changed functions")


def _sort_step() -> Any:
    return _step(_mutmut(), name="Survivors and run problems")


def _check_step() -> Any:
    return _step(_mutmut(), name="No mutant survived")


def _run_step(
    step: dict[str, Any], cwd: Path, env: dict[str, str]
) -> subprocess.CompletedProcess[str]:
    """Runs a step's `run` as GitHub's runner does: written to a file, then
    `bash -e <file>`, or `bash --noprofile --norc -eo pipefail <file>` under
    `shell: bash`. `env` holds the step's own `env` resolved: GitHub
    evaluates its `${{ }}` expressions, which the step's text keeps."""
    script = cwd.parent / f"step-{abs(hash(step['run']))}.sh"
    script.write_text(step["run"])
    if step.get("shell") == "bash":
        shell = ["bash", "--noprofile", "--norc", "-eo", "pipefail"]
    else:
        assert "shell" not in step
        shell = ["bash", "-e"]
    return subprocess.run(
        [*shell, str(script)],
        cwd=cwd,
        env={**(step.get("env") or {}), **env},
        capture_output=True,
        text=True,
        timeout=60,
    )


# The container: `docker compose --profile dev run --rm -T dev <command>`
# runs the command in a copy of the tree, here in `work`. The image's build
# prints to stdout first, as it does under Podman.
_DOCKER = """#!/bin/sh
printf '%s\\n' "$@" > "$STANDIN/docker.args"
echo "#1 [dev internal] load build definition from Dockerfile"
echo "#9 naming to localhost/audit-fixes-dev:latest done"
if [ "$1 $2 $3 $4 $5 $6 $7" != "compose --profile dev run --rm -T dev" ]; then
  echo "the test's stand-in docker does not know: docker $*" >&2
  exit 2
fi
shift 7
cd "$STANDIN/work"
exec "$@"
"""

# uv, as the steps call it: the selection script (run for real), and mutmut,
# played from files: `mutmut run` prints mutmut-run.out and exits with
# mutmut-run.status, `mutmut results` prints mutmut-results.
_UV = """#!/bin/sh
case "$*" in
  "run --locked --no-default-groups python tools/changed_functions.py "*)
    printf '%s\\n' "$@" > "$STANDIN/uv-python.args"
    shift 5
    exec "$PYTHON" "$ROOT/tools/changed_functions.py" "$@" ;;
  "run --locked --with mutmut==3.10.0 mutmut run "*)
    shift 6
    printf '%s\\n' "$@" > "$STANDIN/mutmut-run.args"
    cat "$STANDIN/mutmut-run.out"
    exit "$(cat "$STANDIN/mutmut-run.status")" ;;
  "run --locked --with mutmut==3.10.0 mutmut results")
    cat "$STANDIN/mutmut-results"
    exit 0 ;;
esac
echo "the test's stand-in uv does not know: uv $*" >&2
exit 2
"""

# timeout(1): records its arguments and runs the command; with an `expire`
# file it reports the deadline passed (124) after the command, as timeout
# does when it had to stop it.
_TIMEOUT = """#!/bin/sh
printf '%s\\n' "$@" > "$STANDIN/timeout.args"
while [ "${1#-}" != "$1" ]; do shift; done
shift
if [ -e "$STANDIN/expire" ]; then "$@"; exit 124; fi
exec "$@"
"""


def _standins(tmp_path: Path) -> tuple[Path, dict[str, str]]:
    """The stand-ins and the environment the steps run in."""
    standin = tmp_path / "standin"
    tools = standin / "bin"
    tools.mkdir(parents=True)
    (standin / "work").mkdir()
    for name, text in (("docker", _DOCKER), ("uv", _UV), ("timeout", _TIMEOUT)):
        (tools / name).write_text(text)
        (tools / name).chmod(0o755)
    fake_git.install(tools)
    fake_git.write(standin / "git-state.json", {})
    (standin / "mutmut-run.out").write_text("")
    (standin / "mutmut-run.status").write_text("0")
    (standin / "mutmut-results").write_text("")
    runner = tmp_path / "runner"
    runner.mkdir()
    (runner / "github_output").write_text("")
    return standin, {
        "PATH": f"{tools}{os.pathsep}/usr/bin{os.pathsep}/bin",
        "STANDIN": str(standin),
        "PYTHON": sys.executable,
        "ROOT": str(ROOT),
        "GITHUB_OUTPUT": str(runner / "github_output"),
        "GIT_STATE": str(standin / "git-state.json"),
        "GIT_CALLS": str(standin / "git-calls"),
    }


def _lines(path: Path) -> list[str] | None:
    return path.read_text().splitlines() if path.exists() else None


# --- the selection --------------------------------------------------------------

M = "gregoreo/facts/m.py"
BASE = {
    M: "def f():\n    return 1\n\nclass C:\n    def g(self):\n        return 1\n",
    "gregoreo/facts/n.py": 'def h():\n    """Old."""\n    return 1\n',
    "tests/test_m.py": "def test_f():\n    pass\n",
    "docs/glossary.md": "words\n",
}
HEAD = {
    M: "def f():\n    return 2\n\nclass C:\n    def g(self):\n        return 2\n",
    "gregoreo/facts/n.py": 'def h():\n    """New."""\n    return 1\n',
    "tests/test_m.py": "def test_f():\n    assert True\n",
    "docs/glossary.md": "other words\n",
}
SELECTED = ["gregoreo.facts.m.x_f__mutmut_*", "gregoreo.facts.m.xǁCǁg__mutmut_*"]

SCHEDULE_BASE = "rev-list -1 --first-parent --before=26 hours ago HEAD"
DISPATCH_BASE = "merge-base origin/master HEAD"


@dataclass
class Selection:
    run: subprocess.CompletedProcess[str]
    globs: str | None
    git: list[list[str]]
    uv: list[str] | None


def _select(
    tmp_path: Path,
    event: str,
    answers: dict[str, str | None],
    trees: dict[str, dict[str, str]],
) -> Selection:
    """Runs the selection step as GitHub would for `event`, git answering
    `answers` and holding `trees`."""
    standin, env = _standins(tmp_path)
    fake_git.write(standin / "git-state.json", trees, answers)
    run = _run_step(
        _step(_mutmut(), id="changed"), tmp_path / "runner", {**env, "GITHUB_EVENT_NAME": event}
    )
    output = Path(env["GITHUB_OUTPUT"]).read_text().splitlines()
    globs = None
    if run.returncode == 0:
        [line] = output
        assert line.startswith("globs=")
        globs = line.removeprefix("globs=")
    return Selection(
        run, globs, fake_git.calls(standin / "git-calls"), _lines(standin / "uv-python.args")
    )


def test_the_schedule_selects_the_functions_changed_since_the_tree_of_a_day_ago(
    tmp_path: Path,
) -> None:
    selection = _select(
        tmp_path, "schedule", {SCHEDULE_BASE: "0123abc\n"}, {"0123abc": BASE, "HEAD": HEAD}
    )
    assert selection.run.returncode == 0, selection.run.stderr
    # The base is a tree: master's first-parent line as it stood 26 hours
    # ago, whatever the dates of the commits a merge brought in.
    assert selection.git[0] == ["rev-list", "-1", "--first-parent", "--before=26 hours ago", "HEAD"]
    assert selection.uv == [
        "run", "--locked", "--no-default-groups", "python", "tools/changed_functions.py",
        "0123abc", "HEAD",
    ]  # fmt: skip
    assert selection.globs is not None
    assert selection.globs.split(" ") == SELECTED


def test_a_dispatch_selects_the_branch_against_where_it_left_master(tmp_path: Path) -> None:
    selection = _select(
        tmp_path, "workflow_dispatch", {DISPATCH_BASE: "4567def\n"}, {"4567def": BASE, "HEAD": HEAD}
    )
    assert selection.run.returncode == 0, selection.run.stderr
    assert selection.git[0] == ["merge-base", "origin/master", "HEAD"]
    assert selection.uv is not None
    assert selection.uv[-2:] == ["4567def", "HEAD"]
    assert selection.globs is not None
    assert selection.globs.split(" ") == SELECTED


@pytest.mark.parametrize(
    ("event", "base"), [("schedule", SCHEDULE_BASE), ("workflow_dispatch", DISPATCH_BASE)]
)
def test_no_function_changed_selects_nothing_and_exits_cleanly(
    tmp_path: Path, event: str, base: str
) -> None:
    docs_only = {**BASE, "gregoreo/facts/n.py": HEAD["gregoreo/facts/n.py"]}
    selection = _select(tmp_path, event, {base: "0123abc\n"}, {"0123abc": BASE, "HEAD": docs_only})
    assert selection.run.returncode == 0, selection.run.stderr
    assert selection.globs == ""


def test_a_history_younger_than_the_window_selects_nothing(tmp_path: Path) -> None:
    # No commit of master's line is 26 hours old: rev-list prints nothing.
    selection = _select(tmp_path, "schedule", {SCHEDULE_BASE: ""}, {"HEAD": HEAD})
    assert selection.run.returncode == 0, selection.run.stderr
    assert selection.globs == ""
    assert selection.git == [["rev-list", "-1", "--first-parent", "--before=26 hours ago", "HEAD"]]
    assert selection.uv is None


@pytest.mark.parametrize(
    ("event", "base"), [("schedule", SCHEDULE_BASE), ("workflow_dispatch", DISPATCH_BASE)]
)
def test_a_base_git_cannot_find_fails_the_night(tmp_path: Path, event: str, base: str) -> None:
    selection = _select(tmp_path, event, {base: None}, {"HEAD": HEAD})
    assert selection.run.returncode != 0
    assert selection.uv is None


def test_a_selection_script_that_fails_fails_the_night(tmp_path: Path) -> None:
    broken = {**HEAD, M: "def f(:\n"}
    selection = _select(
        tmp_path, "schedule", {SCHEDULE_BASE: "0123abc\n"}, {"0123abc": BASE, "HEAD": broken}
    )
    assert selection.run.returncode != 0
    assert Path(tmp_path / "runner" / "github_output").read_text() == ""


# --- the night ------------------------------------------------------------------

GLOBS = " ".join(SELECTED)
F1 = "    gregoreo.facts.m.x_f__mutmut_1"
F2 = "    gregoreo.facts.m.x_f__mutmut_2"
G1 = "    gregoreo.facts.m.xǁCǁg__mutmut_1"
OTHER = "    gregoreo.facts.n.x_h__mutmut_1"


@dataclass
class Night:
    mutation: subprocess.CompletedProcess[str] | None
    survivors: list[str] | None
    problems: list[str] | None
    check: subprocess.CompletedProcess[str] | None
    run_args: list[str] | None
    timeout_args: list[str] | None
    out: list[str] | None


def _night(
    tmp_path: Path,
    globs: str = GLOBS,
    *,
    run_out: str = "",
    run_status: int = 0,
    results: tuple[str, ...] = (),
    expire: bool = False,
) -> Night:
    """The mutation step, the sort and the final check, run as GitHub runs
    them after a selection of `globs`: each step only where its `if` holds
    (pinned in test_the_lists_are_kept_whatever_the_night_did_and_before_it_fails)."""
    standin, env = _standins(tmp_path)
    (standin / "mutmut-run.out").write_text(run_out)
    (standin / "mutmut-run.status").write_text(str(run_status))
    (standin / "mutmut-results").write_text("".join(line + "\n" for line in results))
    if expire:
        (standin / "expire").write_text("")
    runner = tmp_path / "runner"
    # A file in the runner's directory named as a selected mutant: the globs
    # must reach mutmut as globs, not as the names they match here.
    (runner / "gregoreo.facts.m.x_f__mutmut_1").write_text("")
    mutation = check = None
    ok = True
    if globs != "":
        mutation = _run_step(_mutation_step(), runner, {**env, "GLOBS": globs})
        ok = mutation.returncode == 0
        sort = _run_step(_sort_step(), runner, env)
        ok = ok and sort.returncode == 0
    if ok:
        check = _run_step(_check_step(), runner, env)
    return Night(
        mutation,
        _lines(runner / "survivors.txt"),
        _lines(runner / "problems.txt"),
        check,
        _lines(standin / "mutmut-run.args"),
        _lines(standin / "timeout.args"),
        _lines(runner / "mutmut.out"),
    )


# mutmut's own report at the end of a run over named mutants, on its stdout:
# it repeats the results, killed ones included.
RUN_REPORT = f"""⠋ Generating mutants
done in 61000ms
Running stats
Mutant results
--------------
{F1}: survived
{F2}: killed
{G1}: survived
"""


def test_survivors_are_listed_and_fail_the_night(tmp_path: Path) -> None:
    night = _night(
        tmp_path,
        run_out=RUN_REPORT,
        results=(f"{F1}: survived", f"{G1}: survived", f"{OTHER}: not checked"),
    )
    assert night.mutation is not None
    assert night.mutation.returncode == 0, night.mutation.stderr
    # Each once, from `mutmut results`, not from the run's progress or the
    # image's build output; the unselected functions' "not checked" dropped.
    assert night.survivors == [f"{F1}: survived", f"{G1}: survived"]
    assert night.problems == []
    assert night.check is not None
    assert night.check.returncode == 1
    assert f"{F1}: survived" in night.check.stdout
    assert f"{G1}: survived" in night.check.stdout


def test_a_night_without_survivors_is_green(tmp_path: Path) -> None:
    night = _night(tmp_path, run_out=RUN_REPORT, results=(f"{OTHER}: not checked",))
    assert night.mutation is not None
    assert night.mutation.returncode == 0, night.mutation.stderr
    assert night.survivors == []
    assert night.problems == []
    assert night.check is not None
    assert night.check.returncode == 0, night.check.stdout


def test_a_night_with_nothing_selected_is_green_at_once(tmp_path: Path) -> None:
    night = _night(tmp_path, "")
    assert night.mutation is None
    assert night.run_args is None
    assert night.check is not None
    assert night.check.returncode == 0, night.check.stdout


def test_the_selected_names_reach_mutmut_each_its_own_word_unexpanded(tmp_path: Path) -> None:
    night = _night(tmp_path)
    assert night.run_args == SELECTED
    # In the gates' image: the copy of the tree, the same CPython.
    docker = _lines(tmp_path / "standin" / "docker.args")
    assert docker is not None
    assert docker[:7] == ["compose", "--profile", "dev", "run", "--rm", "-T", "dev"]


def test_a_failed_mutmut_fails_the_night_and_keeps_what_it_judged(tmp_path: Path) -> None:
    night = _night(
        tmp_path,
        run_out="Traceback (most recent call last):\nRuntimeError: a worker died\n",
        run_status=1,
        results=(f"{F1}: survived", f"{G1}: not checked"),
    )
    assert night.mutation is not None
    assert night.mutation.returncode != 0
    assert night.survivors == [f"{F1}: survived"]
    assert night.check is None


def test_a_failed_container_fails_the_night(tmp_path: Path) -> None:
    standin, env = _standins(tmp_path)
    (standin / "bin" / "docker").write_text(
        "#!/bin/sh\necho 'Error: no such image' >&2\nexit 125\n"
    )
    runner = tmp_path / "runner"
    mutation = _run_step(_mutation_step(), runner, {**env, "GLOBS": GLOBS})
    assert mutation.returncode != 0
    sort = _run_step(_sort_step(), runner, env)
    assert sort.returncode == 0, sort.stderr
    assert _lines(runner / "survivors.txt") == []


def test_a_night_out_of_time_stops_mutmut_keeps_what_it_judged_and_fails(tmp_path: Path) -> None:
    night = _night(tmp_path, expire=True, results=(f"{F1}: survived", f"{G1}: not checked"))
    assert night.mutation is not None
    assert night.mutation.returncode != 0
    assert night.survivors == [f"{F1}: survived"]
    assert night.check is None
    # mutmut is stopped by SIGINT, which it handles by stopping its
    # children, and early enough that the container is not killed with the
    # job (and the list with it): the image's build and `mutmut results`
    # need minutes of the job's timeout after the deadline.
    assert night.timeout_args is not None
    options = [a for a in night.timeout_args if a.startswith("-")]
    [deadline, *_] = [a for a in night.timeout_args if not a.startswith("-")]
    assert "--signal=INT" in options
    assert deadline.endswith("m")
    assert int(deadline.removesuffix("m")) + 20 <= int(_mutmut()["timeout-minutes"])


def test_names_that_match_no_mutant_are_nothing_to_run(tmp_path: Path) -> None:
    # A changed function can have no mutant (a decorated one, a Protocol's,
    # a body with nothing to mutate), and mutmut refuses a run whose names
    # match none.
    night = _night(
        tmp_path,
        run_out=(
            "Traceback (most recent call last):\n"
            "AssertionError: Filtered for specific mutants, but nothing matches\n\n"
            f"Filter: {SELECTED}\n"
        ),
        run_status=1,
        results=(f"{OTHER}: not checked",),
    )
    assert night.mutation is not None
    assert night.mutation.returncode == 0, night.mutation.stderr
    assert night.check is not None
    assert night.check.returncode == 0, night.check.stdout


@pytest.mark.parametrize(
    ("status", "listed_in", "red"),
    [
        ("survived", "survivors", True),
        # No test of the fast gate reaches it: code only the slow suites run.
        ("no tests", "survivors", True),
        # Killed by its timeout: a mutant that makes a loop endless.
        ("timeout", None, False),
        # A problem of the run, not a missing test: -9, an out-of-memory kill.
        ("segfault", "problems", True),
        ("suspicious", "problems", True),
        ("check was interrupted by user", "problems", True),
        ("skipped", "problems", True),
    ],
)
def test_each_status_of_mutmut_has_its_place(
    tmp_path: Path, status: str, listed_in: str | None, red: bool
) -> None:
    line = f"{F1}: {status}"
    night = _night(tmp_path, results=(line,))
    assert night.mutation is not None
    assert night.mutation.returncode == 0, night.mutation.stderr
    assert night.survivors == ([line] if listed_in == "survivors" else [])
    assert night.problems == ([line] if listed_in == "problems" else [])
    assert night.check is not None
    assert night.check.returncode == (1 if red else 0)
    assert (line in night.check.stdout) == red


def test_survivors_and_problems_are_reported_under_their_own_headings(tmp_path: Path) -> None:
    night = _night(tmp_path, results=(f"{F1}: survived", f"{G1}: segfault"))
    assert night.check is not None
    assert night.check.returncode == 1
    # Each list under a heading of its own, the survivors first.
    lines = night.check.stdout.splitlines()
    headings = [i for i, line in enumerate(lines) if not line.startswith("    ")]
    assert len(headings) == 2
    assert (
        headings[0] < lines.index(f"{F1}: survived") < headings[1] < lines.index(f"{G1}: segfault")
    )
