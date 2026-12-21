"""The deep Hypothesis profile: it exists, `GREGOREO_HYPOTHESIS=deep` selects it, and
the machines that set their own example count deepen with it
(tests/hypothesis_profiles.py)."""

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest
from hypothesis import settings

from tests.hypothesis_profiles import DEEP, DEEP_EXAMPLES, ENV, examples, profile_for

ROOT = Path(__file__).resolve().parent.parent


def test_the_deep_profile_runs_at_least_300_examples_without_a_deadline() -> None:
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
def test_the_environment_selects_the_profile(environ: dict[str, str], profile: str | None) -> None:
    assert profile_for(environ) == profile


@pytest.mark.parametrize("name", ["Deep", "deeper", "default", " deep"])
def test_an_unknown_profile_name_is_refused_not_ignored(name: str) -> None:
    # A typo in the pre-PR gate must not quietly run the fast gate.
    with pytest.raises(ValueError, match=f"{ENV}="):
        profile_for({ENV: name})


def test_the_loaded_profile_is_the_one_the_environment_names() -> None:
    assert settings.get_current_profile_name() == (profile_for(os.environ) or "default")


def test_a_run_with_the_variable_set_loads_the_deep_profile() -> None:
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
        check=False,
    )
    assert done.returncode == 0, done.stdout + done.stderr
    assert "2 passed" in done.stdout, done.stdout


def test_examples_keeps_the_fast_count_outside_the_deep_run() -> None:
    if settings.get_current_profile_name() == DEEP:
        assert settings().max_examples >= 300
        assert examples(25) == DEEP_EXAMPLES
        assert examples(1000) == 1000
    else:
        assert examples(25) == 25


def test_the_explorer_machines_deepen_with_the_profile() -> None:
    """The machines that set their own count take it through `examples`, or the
    deep run would leave them at their fast count (an explicit max_examples
    wins over any profile)."""
    for name in ("test_series_cache_machine.py", "test_shard_view_machine.py"):
        source = (ROOT / "tests" / name).read_text(encoding="utf-8")
        assert "max_examples=examples(" in source, name


_UNDER_CI = """
import json
from hypothesis import settings
import tests.hypothesis_profiles as profiles
deep, ci = settings.get_profile("deep"), settings.get_profile("ci")
try:
    profiles.profile_for({"GREGOREO_HYPOTHESIS": "deeep"})
    refused = False
except ValueError:
    refused = True
print(json.dumps({
    "deep_derandomize": deep.derandomize,
    "deep_examples": deep.max_examples,
    "ci_derandomize": ci.derandomize,
    "refused": refused,
}))
"""


def test_under_a_ci_environment_the_deep_profile_stays_random() -> None:
    """Hypothesis loads a CI profile of its own when it sees a CI variable,
    derandomized, before this module registers `deep`; a profile that does
    not say `derandomize` inherits it, and the nightly deep run then repeats
    the same 300 inputs every night. In a fresh interpreter with `CI=true`
    (as a runner has it): `deep` is random with at least 300 examples, `ci`
    is derandomized, an unknown name is refused."""
    environ = {k: v for k, v in os.environ.items() if k != ENV}
    environ |= {"CI": "true", "GITHUB_ACTIONS": "true"}
    done = subprocess.run(
        [sys.executable, "-c", _UNDER_CI],
        cwd=Path(__file__).resolve().parent.parent,
        env=environ,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    said = json.loads(done.stdout)
    assert said["deep_derandomize"] is False, said
    assert said["deep_examples"] >= DEEP_EXAMPLES, said
    assert said["ci_derandomize"] is True, said
    assert said["refused"] is True, said
