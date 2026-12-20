"""The CI check that is not a gate: `pip-audit`.

It does not block a merge by being green; it exists to bring news. It reads
the locked packages against the advisory databases, on every pull request
and every push to master (a change to uv.lock) and every night (an advisory
published with no commit at all).

The workflows are read by the YAML reader of tests/test_ci_partition.py (the
tests depend only on the standard library, pytest and hypothesis). The
audit's step also runs here under bash, as GitHub's runner runs it, with a
stand-in `uv` and `uvx` on PATH: that a finding fails the job is checked,
not only how the step's text looks.
"""

import os
import subprocess
from pathlib import Path
from typing import Any

import pytest

from tests.test_ci_partition import _parse

ROOT = Path(__file__).resolve().parent.parent
WORKFLOWS = ROOT / ".github" / "workflows"


def _workflow(name: str) -> Any:
    return _parse((WORKFLOWS / name).read_text())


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
    assert all("continue-on-error" not in step for step in job["steps"])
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


# uv writes the export where it is told; uvx is pip-audit, which exits with
# the status in uvx.status (1: a known vulnerability found).
_UV = """#!/bin/sh
printf '%s\\n' "$@" > "$STANDIN/uv.args"
while [ "$1" != "--output-file" ]; do shift; done
echo "requests==2.19.0" > "$2"
"""
_UVX = """#!/bin/sh
printf '%s\\n' "$@" > "$STANDIN/uvx.args"
echo "Found 1 known vulnerability in 1 package"
exit "$(cat "$STANDIN/uvx.status")"
"""


def _audit(tmp_path: Path, workflow: str, status: int) -> subprocess.CompletedProcess[str]:
    """Runs the job's audit step as GitHub's runner does (`bash -e <file>`),
    pip-audit exiting with `status`."""
    standin, temp = tmp_path / "standin", tmp_path / "runner_temp"
    tools = standin / "bin"
    tools.mkdir(parents=True)
    temp.mkdir()
    for name, text in (("uv", _UV), ("uvx", _UVX)):
        (tools / name).write_text(text)
        (tools / name).chmod(0o755)
    (standin / "uvx.status").write_text(str(status))
    [step] = [s for s in _workflow(workflow)["jobs"]["pip-audit"]["steps"] if s.get("run")]
    assert "shell" not in step
    script = tmp_path / "step.sh"
    script.write_text(step["run"])
    return subprocess.run(
        ["bash", "-e", str(script)],
        cwd=tmp_path,
        env={
            "PATH": f"{tools}{os.pathsep}/usr/bin{os.pathsep}/bin",
            "STANDIN": str(standin),
            "RUNNER_TEMP": str(temp),
        },
        capture_output=True,
        text=True,
        timeout=60,
    )


@pytest.mark.parametrize("workflow", ["ci.yml", "nightly.yml"])
def test_a_known_vulnerability_fails_the_audit(tmp_path: Path, workflow: str) -> None:
    run = _audit(tmp_path, workflow, 1)
    assert run.returncode != 0
    # pip-audit read the export uv wrote, not the environment.
    uvx = (tmp_path / "standin" / "uvx.args").read_text().splitlines()
    assert uvx[uvx.index("-r") + 1] == str(tmp_path / "runner_temp" / "requirements.txt")


@pytest.mark.parametrize("workflow", ["ci.yml", "nightly.yml"])
def test_a_clean_lock_passes_the_audit(tmp_path: Path, workflow: str) -> None:
    run = _audit(tmp_path, workflow, 0)
    assert run.returncode == 0, run.stderr
