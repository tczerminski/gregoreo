"""The deep Hypothesis profile: it exists, `GREGOREO_HYPOTHESIS=deep` selects it, and
the machines that set their own example count deepen with it
(tests/hypothesis_profiles.py)."""

import os
import subprocess
import sys
from pathlib import Path

import pytest
from hypothesis import settings

from tests.hypothesis_profiles import DEEP, DEEP_EXAMPLES, ENV, examples, profile_for

ROOT = Path(__file__).resolve().parent.parent


def test_the_deep_profile_runs_at_least_300_examples_without_a_deadline():
    deep = settings.get_profile(DEEP)
    assert DEEP_EXAMPLES >= 300
    assert deep.max_examples >= 300
    assert deep.deadline is None
    # Random, so the deep run explores: a derandomized one would run the
    # same 300 inputs every time.
    assert deep.derandomize is False


@pytest.mark.parametrize(
    ("environ", "profile"),
    [
        ({}, None),
        ({ENV: ""}, None),
        ({"CI": "true"}, "ci"),
        ({ENV: "deep"}, "deep"),
        ({ENV: "deep", "CI": "true"}, "deep"),  # the explicit choice wins
        ({ENV: "ci"}, "ci"),
    ],
)
def test_the_environment_selects_the_profile(environ, profile):
    assert profile_for(environ) == profile


@pytest.mark.parametrize("name", ["Deep", "deeper", "default", " deep"])
def test_an_unknown_profile_name_is_refused_not_ignored(name):
    # A typo in the pre-PR gate must not quietly run the fast gate.
    with pytest.raises(ValueError, match=f"{ENV}="):
        profile_for({ENV: name})


def test_the_loaded_profile_is_the_one_the_environment_names():
    assert settings.get_current_profile_name() == (profile_for(os.environ) or "default")


def test_a_run_with_the_variable_set_loads_the_deep_profile():
    """The whole path, as the pre-PR gate runs it: pytest's conftest reads the
    variable, and a machine's own count rises to the deep one. Two tests of
    this file, run again in a child pytest with the variable set (they
    check the deep branch there, and the default one here)."""
    this = "tests/test_hypothesis_profiles.py"
    done = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "-q",
            "--no-cov",
            "-p",
            "no:cacheprovider",
            f"{this}::test_the_loaded_profile_is_the_one_the_environment_names",
            f"{this}::test_examples_keeps_the_fast_count_outside_the_deep_run",
        ],
        cwd=ROOT,
        env={**os.environ, ENV: DEEP},
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert done.returncode == 0, done.stdout + done.stderr
    assert "2 passed" in done.stdout, done.stdout


def test_examples_keeps_the_fast_count_outside_the_deep_run():
    if settings.get_current_profile_name() == DEEP:
        assert settings().max_examples >= 300
        assert examples(25) == DEEP_EXAMPLES
        assert examples(1000) == 1000
    else:
        assert examples(25) == 25


def test_the_explorer_machines_deepen_with_the_profile():
    """The machines that set their own count take it through `examples`, or the
    deep run would leave them at their fast count (an explicit max_examples
    wins over any profile)."""
    for name in ("test_series_cache_machine.py", "test_shard_view_machine.py"):
        source = (ROOT / "tests" / name).read_text(encoding="utf-8")
        assert "max_examples=examples(" in source, name
