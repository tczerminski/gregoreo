import sys

import pytest

# The Hypothesis profiles (ci, deep) and the rule for which one a run loads
# live in tests/hypothesis_profiles.py, where tests can import them
# (`examples`) and test them (tests/test_hypothesis_profiles.py).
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
NOT_LINUX = (
    "gregoreo supports Linux only (ADR 0052); "
    "run the tests in its container: docker compose --profile dev run --rm gates"
)


def pytest_configure(config: pytest.Config) -> None:
    if sys.platform != "linux":
        pytest.exit(NOT_LINUX, returncode=2)
