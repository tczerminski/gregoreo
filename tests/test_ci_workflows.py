"""The CI checks that are not gates: `pip-audit` and the nightly `mutmut`.

Neither blocks a merge by being green; each exists to bring news. pip-audit
reads the locked packages against the advisory databases, on every push and
pull request (a change to uv.lock) and every night (an advisory published
with no commit at all). mutmut mutates the `gregoreo/` files changed lately
and runs the fast gate's tests against each mutant; a mutant that survives
is a missing test.

The workflows are read by the YAML reader of tests/test_ci_partition.py (the
tests depend only on the standard library, pytest and hypothesis), and the
step that chooses mutmut's files runs here under bash, with a stand-in
`git` that answers a fixed list of changed files: what it selects is
checked, not how its text looks. The image has no git, and the selection is
about the list git prints, not about git.
"""

import re
import subprocess
import tomllib
from pathlib import Path
from typing import Any

import pytest

from tests.test_ci_partition import _parse

ROOT = Path(__file__).resolve().parent.parent
WORKFLOWS = ROOT / ".github" / "workflows"

PIP_AUDIT = re.compile(r"\buvx pip-audit==(\d+\.\d+\.\d+)\s")
MUTMUT = re.compile(r"--with mutmut==(\d+\.\d+\.\d+)\s")


def _workflow(name: str) -> Any:
    return _parse((WORKFLOWS / name).read_text())


def _runs(job: dict[str, Any]) -> str:
    return "\n".join(step.get("run") or "" for step in job["steps"])


def _step(job: dict[str, Any], **match: str) -> Any:
    [step] = [s for s in job["steps"] if all(s.get(k) == v for k, v in match.items())]
    return step


def _uses(job: dict[str, Any], action: str) -> list[dict[str, Any]]:
    return [s for s in job["steps"] if (s.get("uses") or "").startswith(action + "@")]


# --- pip-audit --------------------------------------------------------------


def _pip_audit_version(job: dict[str, Any]) -> str:
    """The pinned pip-audit a job runs, over an export of uv.lock."""
    commands = _runs(job)
    [version] = PIP_AUDIT.findall(commands)
    # The lock, not the environment: `--locked` fails on a lock that
    # disagrees with pyproject.toml, and every group is audited, the
    # benchmark's included.
    assert "uv export --locked" in commands
    assert "--all-groups" in commands
    # The export is fully pinned and hashed, so pip-audit reads it as it
    # is; letting pip resolve it again could audit other versions.
    assert "--disable-pip" in commands
    assert "--no-deps" not in commands
    assert "timeout-minutes" in job
    return str(version)


def test_every_push_and_pull_request_audits_the_locked_packages() -> None:
    ci = _workflow("ci.yml")
    assert "pull_request" in ci["on"]
    assert ci["on"]["push"]["branches"] == ["master"]
    assert _pip_audit_version(ci["jobs"]["pip-audit"])


def test_the_nightly_audits_them_too_with_the_same_pip_audit() -> None:
    nightly = _workflow("nightly.yml")
    assert "schedule" in nightly["on"]
    assert _pip_audit_version(nightly["jobs"]["pip-audit"]) == _pip_audit_version(
        _workflow("ci.yml")["jobs"]["pip-audit"]
    )


def test_pip_audit_stays_out_of_the_lock() -> None:
    # A pinned tool run by uvx: a lock entry would put it, and its own
    # dependencies, into the image every gate runs in.
    assert "pip-audit" not in (ROOT / "uv.lock").read_text()
    assert "mutmut" not in (ROOT / "uv.lock").read_text()


# --- mutmut -----------------------------------------------------------------


def _mutmut() -> Any:
    return _workflow("nightly.yml")["jobs"]["mutmut"]


def test_mutmut_runs_on_the_schedule_and_by_hand() -> None:
    on = _workflow("nightly.yml")["on"]
    assert on["schedule"][0]["cron"]
    assert "workflow_dispatch" in on
    assert "timeout-minutes" in _mutmut()


def test_the_checkout_has_the_history_the_selection_reads() -> None:
    # A shallow clone (checkout's default depth 1) has neither the last
    # day's commits nor origin/master.
    [checkout] = _uses(_mutmut(), "actions/checkout")
    assert str(checkout["with"]["fetch-depth"]) == "0"


def test_mutmut_is_pinned_and_runs_only_when_a_file_was_selected() -> None:
    job = _mutmut()
    step = _step(job, name="Mutants of the changed files")
    # Pinned at every call (`mutmut run`, `mutmut results`), to one version.
    pins = MUTMUT.findall(step["run"])
    assert len(set(pins)) == 1
    assert len(pins) == step["run"].count(" mutmut run ") + step["run"].count(" mutmut results ")
    assert "mutmut run" in step["run"]
    assert "mutmut results" in step["run"]
    # In the gates' image, so a survivor reproduces in the `dev` service.
    assert "docker compose --profile dev run" in step["run"]
    assert step["if"] == "steps.changed.outputs.globs != ''"
    assert step["env"]["GLOBS"] == "${{ steps.changed.outputs.globs }}"


def test_mutmut_mutates_gregoreo_with_the_gates_tests_and_no_coverage_gate() -> None:
    config = tomllib.loads((ROOT / "pyproject.toml").read_text())["tool"]["mutmut"]
    assert config["source_paths"] == ["gregoreo/"]
    assert "--no-cov" in config["pytest_add_cli_args"]
    # The fast gate's selection is pytest's addopts; nothing here widens it.
    assert not any(a.startswith("-m") for a in config["pytest_add_cli_args"])


def test_the_survivors_are_kept_and_fail_the_night() -> None:
    job = _mutmut()
    [upload] = _uses(job, "actions/upload-artifact")
    assert upload["if"] == "always()"
    assert upload["with"]["path"] == "survivors.txt"
    assert upload["with"]["if-no-files-found"] == "ignore"
    # After the upload, so a red night still leaves its list.
    names = [s.get("name") for s in job["steps"]]
    check = _step(job, name="No mutant survived")
    assert names.index("No mutant survived") > job["steps"].index(upload)
    assert "survivors.txt" in check["run"]


# --- The selection, run under bash ------------------------------------------

_GIT = """#!/bin/sh
printf '%s\\n' "$@" > "$GIT_ARGUMENTS"
cat "$GIT_ANSWER"
"""


def _select(
    tmp_path: Path, event: str, answer: list[str], present: dict[str, str]
) -> tuple[str, str]:
    """Runs the selection step as GitHub would for `event`, git answering
    `answer`, in a tree holding `present` (path: text); returns its `globs`
    output and the arguments git was called with."""
    script = _step(_mutmut(), id="changed")["run"]
    tree, tools = tmp_path / "tree", tmp_path / "tools"
    tools.mkdir(parents=True)
    tree.mkdir()
    for path, text in present.items():
        (tree / path).parent.mkdir(parents=True, exist_ok=True)
        (tree / path).write_text(text)
    (tools / "git").write_text(_GIT)
    (tools / "git").chmod(0o755)
    (tmp_path / "answer").write_text("".join(line + "\n" for line in answer))
    output = tmp_path / "github_output"
    output.write_text("")
    run = subprocess.run(
        ["bash", "-e", "-c", script],  # GitHub's shell for `run` without `shell:`
        cwd=tree,
        env={
            "PATH": f"{tools}:/usr/bin:/bin",
            "GITHUB_EVENT_NAME": event,
            "GITHUB_OUTPUT": str(output),
            "GIT_ARGUMENTS": str(tmp_path / "arguments"),
            "GIT_ANSWER": str(tmp_path / "answer"),
        },
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert run.returncode == 0, run.stderr
    [line] = output.read_text().splitlines()
    assert line.startswith("globs=")
    return line.removeprefix("globs="), (tmp_path / "arguments").read_text()


CHANGED = [
    "gregoreo/facts/domain/checks/check.py",
    "docs/glossary.md",
    "tests/test_checks.py",
    "gregoreo/facts/domain/checks/check.py",
    "gregoreo/ingest/__init__.py",
    "gregoreo/facts/domain/checks/kinds.py",
    "gregoreo/query/application/gone.py",
    "bench/report.py",
    "gregoreo/facts/docs/checks.md",
]
FUNCTION = "class Check:\n    async def evaluate(self) -> None: ...\n"
PRESENT = {
    "gregoreo/facts/domain/checks/check.py": FUNCTION,
    "gregoreo/ingest/__init__.py": "def open_store() -> None: ...\n",
    # No function, so no mutant: mutmut refuses a run whose names match no
    # mutant, and a night must not fail for a file of imports or constants.
    "gregoreo/facts/domain/checks/kinds.py": "KINDS = ('threshold',)  # def in a comment\n",
    "tests/test_checks.py": FUNCTION,
    "bench/report.py": FUNCTION,
}


def test_the_schedule_selects_the_last_26_hours_of_commits(tmp_path: Path) -> None:
    globs, arguments = _select(tmp_path, "schedule", CHANGED, PRESENT)
    assert arguments.splitlines()[0] == "log"
    assert "--since=26 hours ago" in arguments.splitlines()
    assert "origin/master" not in arguments
    # Python files of gregoreo/ that still exist and define a function, each
    # once, as mutmut's mutant names: the module's dotted path, then its
    # functions (`x…`).
    assert globs.split() == ["gregoreo.facts.domain.checks.check.x*", "gregoreo.ingest.x*"]


def test_a_dispatch_selects_the_branch_against_master(tmp_path: Path) -> None:
    globs, arguments = _select(tmp_path, "workflow_dispatch", CHANGED, PRESENT)
    assert arguments.splitlines()[0] == "diff"
    assert "origin/master...HEAD" in arguments.splitlines()
    assert globs.split() == ["gregoreo.facts.domain.checks.check.x*", "gregoreo.ingest.x*"]


@pytest.mark.parametrize("event", ["schedule", "workflow_dispatch"])
def test_nothing_changed_in_gregoreo_selects_nothing_and_exits_cleanly(
    tmp_path: Path, event: str
) -> None:
    globs, _ = _select(tmp_path, event, ["docs/glossary.md", "tests/test_checks.py"], PRESENT)
    assert globs == ""
    globs, _ = _select(tmp_path / "empty", event, [], {})
    assert globs == ""
