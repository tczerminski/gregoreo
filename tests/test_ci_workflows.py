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

import datetime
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


# The five fields of a cron line, with the values each may take (GitHub's
# POSIX cron: Sunday is 0).
_CRON_FIELDS = (range(60), range(24), range(1, 32), range(1, 13), range(7))


def _cron_values(field: str, allowed: range) -> set[int]:
    """The values `field` (`*`, `a`, `a-b`, any with `/step`, comma lists)
    matches; a value outside `allowed` fails the test."""
    values: set[int] = set()
    for part in field.split(","):
        span, _, step = part.partition("/")
        if span == "*":
            first, last = allowed[0], allowed[-1]
        else:
            low, _, high = span.partition("-")
            first, last = int(low), int(high or low)
        assert first in allowed and last in allowed and first <= last, field
        values.update(range(first, last + 1, int(step or 1)))
    return values


def _fires_in(cron: str, year: int) -> bool:
    """Whether `cron` matches some minute of `year`. When both the day of the
    month and the day of the week are restricted, either one matching is
    enough, as cron reads them."""
    fields = cron.split()
    assert len(fields) == 5, cron
    minutes, hours, days, months, weekdays = (
        _cron_values(f, a) for f, a in zip(fields, _CRON_FIELDS, strict=True)
    )
    either = fields[2] != "*" and fields[4] != "*"
    day = datetime.date(year, 1, 1)
    while day.year == year:
        on_day, on_weekday = day.day in days, day.isoweekday() % 7 in weekdays
        if day.month in months and ((on_day or on_weekday) if either else (on_day and on_weekday)):
            return bool(minutes and hours)
        day += datetime.timedelta(days=1)
    return False


@pytest.mark.parametrize(
    ("cron", "fires"),
    [
        ("17 3 * * *", True),
        ("*/15 1-3,5 * * 1-5", True),
        ("17 3 31 2 *", False),
        ("17 3 29 2 *", False),
        # Day of month or day of week: 30 February never comes, Fridays do.
        ("17 3 30 2 5", True),
    ],
)
def test_the_cron_reader_finds_the_nights_cron_would(cron: str, *, fires: bool) -> None:
    assert _fires_in(cron, 2027) is fires


def test_every_nightly_schedule_fires() -> None:
    # A cron that never matches (31 February) is valid YAML and a schedule
    # GitHub accepts: the nightly, and its audit, would then never run. 2027
    # is not a leap year, so a night that comes once in four years fails too.
    crons = [entry["cron"] for entry in _workflow("nightly.yml")["on"]["schedule"]]
    assert crons
    for cron in crons:
        assert _fires_in(cron, 2027), cron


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
