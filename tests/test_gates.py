"""The gates' two pytest commands: one for the suite, one for the fuzzer.

The suite runs once, on every CPU, held to 100% branch coverage without the
fuzzer's file. The fuzzer runs beside it with no coverage, so a line only it
reaches cannot pass for a tested one. Between them they must run every test:
one that neither selects would be missing from a green gate.

Read from compose.yaml, as the container runs them, and from AGENTS.md, as
they are run by hand.
"""

import re
import shlex
import tomllib
from collections import Counter

from tests.test_ci_partition import collected, pytest_arguments
from tests.test_vulture_gate import ROOT, compose_gates

SUITE = (
    "PYTHONDONTWRITEBYTECODE=1 uv run --locked pytest -q -n logical --dist worksteal"
    " --ignore=tests/test_fuzz_decoders.py"
)
FUZZER = (
    "PYTHONDONTWRITEBYTECODE=1 uv run --locked pytest -q -n logical --dist worksteal"
    " --no-cov tests/test_fuzz_decoders.py"
)

PROJECT = tomllib.loads((ROOT / "pyproject.toml").read_text())


def _composed() -> list[str]:
    return [line for line in compose_gates() if "pytest" in line]


def _composed_arguments() -> list[list[str]]:
    return pytest_arguments("\n".join(_composed()))


def test_compose_gates_run_the_suite_then_the_fuzzer() -> None:
    assert _composed() == [SUITE, FUZZER]


def test_agents_md_lists_the_same_two_commands() -> None:
    # Without `--locked`: by hand, a lock file behind pyproject.toml is updated.
    section = re.search(
        r"^## Gates\n(.*?)^## ", (ROOT / "AGENTS.md").read_text(), re.MULTILINE | re.DOTALL
    )
    assert section is not None
    listed = [
        line
        for block in re.findall(r"^```sh\n(.*?)^```", section[1], re.MULTILINE | re.DOTALL)
        for line in block.splitlines()
        if "pytest" in line
    ]
    assert listed == [command.replace(" --locked", "") for command in (SUITE, FUZZER)]


def test_the_two_commands_run_every_test_exactly_once() -> None:
    # What each selects is pytest's own answer. pytest-xdist starts no worker
    # to collect only, so `-n` stays in the arguments.
    runs = Counter(test for arguments in _composed_arguments() for test in collected(arguments))
    every = Counter(collected(()))
    missing, repeated = every - runs, runs - every
    assert (len(missing), len(repeated)) == (0, 0), (min(missing | repeated), "for one")


def test_only_the_fuzzers_command_runs_without_the_coverage_bound() -> None:
    addopts = shlex.split(PROJECT["tool"]["pytest"]["ini_options"]["addopts"])
    assert "--cov" in addopts
    assert PROJECT["tool"]["coverage"]["run"] == {"branch": True, "source": ["gregoreo"]}
    assert PROJECT["tool"]["coverage"]["report"]["fail_under"] == 100
    coverage = [
        [a for a in arguments if a.startswith(("--cov", "--no-cov"))]
        for arguments in _composed_arguments()
    ]
    assert coverage == [[], ["--no-cov"]]


def test_a_file_run_by_hand_starts_no_workers() -> None:
    # Every worker imports and collects before it runs a test: more than one
    # file takes. Only the gates' commands ask for workers.
    addopts = shlex.split(PROJECT["tool"]["pytest"]["ini_options"]["addopts"])
    assert not [a for a in addopts if a.startswith(("-n", "--numprocesses", "--dist", "--tx"))]


def test_pytest_xdist_is_in_the_dev_group_only() -> None:
    project = PROJECT["project"]
    places = {
        "dependencies": project["dependencies"],
        **project.get("optional-dependencies", {}),
        **PROJECT["dependency-groups"],
    }
    holding = [
        place
        for place, requirements in places.items()
        if any(re.match(r"pytest-xdist\b", str(requirement)) for requirement in requirements)
    ]
    assert holding == ["dev"]
