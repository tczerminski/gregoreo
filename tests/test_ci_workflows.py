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
import re
import subprocess
from pathlib import Path
from typing import Any

import pytest

from tests.test_ci_partition import parse

ROOT = Path(__file__).resolve().parent.parent
WORKFLOWS = ROOT / ".github" / "workflows"


def _workflow(name: str) -> Any:
    return parse((WORKFLOWS / name).read_text())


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
    # A job it waits for would skip it whenever that job fails: with `needs:
    # timelapse`, no audit on a night the time-lapses are red.
    assert "needs" not in job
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


# A nightly cron is "M H * * *": a fixed minute and hour, every day, month
# and weekday. A looser line is valid YAML and a schedule GitHub accepts, but
# it may not fire every night (31 February never comes, "* * * * 0" is a
# Sunday job); the shape is checked rather than the calendar read, because
# the jobs are meant to be nightly.
_EVERY_NIGHT = re.compile(r"(\d{1,2}) (\d{1,2}) \* \* \*")


def _fires_every_night(cron: str) -> bool:
    shape = _EVERY_NIGHT.fullmatch(cron)
    return shape is not None and int(shape[1]) < 60 and int(shape[2]) < 24


@pytest.mark.parametrize(
    ("cron", "nightly"),
    [
        ("17 3 * * *", True),
        ("0 0 * * *", True),
        ("59 23 * * *", True),
        ("17 3 31 2 *", False),
        ("17 3 1 1 *", False),
        ("17 3 1 * *", False),
        ("17 3 * 2 *", False),
        ("17 3 * * 0", False),
        ("60 3 * * *", False),
        ("17 24 * * *", False),
        ("*/15 3 * * *", False),
    ],
)
def test_only_a_fixed_minute_and_hour_every_day_is_a_nightly_cron(
    cron: str, *, nightly: bool
) -> None:
    assert _fires_every_night(cron) is nightly


def test_every_nightly_schedule_fires_every_night() -> None:
    crons = [entry["cron"] for entry in _workflow("nightly.yml")["on"]["schedule"]]
    assert crons
    for cron in crons:
        assert _fires_every_night(cron), cron


def test_pip_audit_stays_out_of_the_lock() -> None:
    # A pinned tool run by uvx: a lock entry would put it, and its own
    # dependencies, into the image every gate runs in.
    assert "pip-audit" not in (ROOT / "uv.lock").read_text()


# uv writes the export where it is told; uvx is pip-audit, which reads the
# file it is given with `-r` and exits with the status in uvx.status (1: a
# known vulnerability found), or with 2 when that file is not the export uv
# wrote (another file, or no export at all).
_UV = """#!/bin/sh
printf '%s\\n' "$@" > "$STANDIN/uv.args"
while [ "$1" != "--output-file" ]; do shift; done
echo "requests==2.19.0" > "$2"
"""
_UVX = """#!/bin/sh
while [ $# -gt 0 ]; do [ "$1" = "-r" ] && requirements="$2"; shift; done
grep -qxF "requests==2.19.0" "${requirements:-/nonexistent}" || exit 2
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
        check=False,
    )


@pytest.mark.parametrize("workflow", ["ci.yml", "nightly.yml"])
def test_a_known_vulnerability_fails_the_audit(tmp_path: Path, workflow: str) -> None:
    run = _audit(tmp_path, workflow, 1)
    # 1, pip-audit's finding, not 2: it read the export uv wrote.
    assert run.returncode == 1, run.stderr


@pytest.mark.parametrize("workflow", ["ci.yml", "nightly.yml"])
def test_a_clean_lock_passes_the_audit(tmp_path: Path, workflow: str) -> None:
    run = _audit(tmp_path, workflow, 0)
    assert run.returncode == 0, run.stderr
