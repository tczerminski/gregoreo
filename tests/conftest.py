import sys

import pytest

# The Hypothesis profiles (ci, deep) and the rule for which one a run loads
# live in tests/hypothesis_profiles.py, where tests can import them
# (`examples`) and test them (tests/test_hypothesis_profiles.py).
from tests.drawn_types import check_drawn_types
from tests.hypothesis_profiles import load

load()

# gregoreo supports Linux only (ADR 0052): on any other host the store's
# first sync is `os.fdatasync`, which macOS does not have, and a plain run
# there ends in hundreds of failures and errors with 2,900 tests green among
# them, which reads as a broken branch, not an unsupported platform. Options
# were letting it fail that way, skipping the disk tests off Linux (a green
# run that tested less than the gate does), or stopping the run before
# collection with one sentence saying where it runs (this). tests/test_platform.py
# runs it in a subprocess with `sys.platform` patched.
# Both commands: `gates` runs the whole gate (minutes; docs/adr/0076 has the
# times measured), and `dev` runs any one command, such as a single test file
# or a slow suite.
NOT_LINUX = (
    "gregoreo supports Linux only (ADR 0052); run the gates in its container with "
    "docker compose --profile dev run --rm gates, or one test or a slow suite with "
    "docker compose --profile dev run --rm dev uv run pytest <arguments>"
)


def pytest_configure() -> None:
    if sys.platform != "linux":
        pytest.exit(NOT_LINUX, returncode=2)


# A drawn argument's type is checked against its annotation on every example
# (tests/drawn_types.py says why and what it checks). Each test function once:
# the items of a parametrized test share its function (`item.function`; each
# has its own bound method, `item.obj`), and a second wrap would check twice.
# An inherited @given method is not among them: Hypothesis' differing_executors
# health check fails its second heir, with or without this hook.
def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    for test in {item.function for item in items if isinstance(item, pytest.Function)}:
        check_drawn_types(test)
