"""The dev service, started for real with a bind mount under /work, refuses to
run and leaves the mounted host directory as it was.

tests/test_compose_guard.py runs the entrypoint's guard on mount tables
written by hand; this runs compose itself, so the guard is checked against
the mount table a real container sees. The mount is read-only: were the
guard to fail, the clearing could not delete what it holds either, and this
test would still fail on the exit code and the message.
"""

import os
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent.parent

pytestmark = pytest.mark.containers


def _compose() -> None:
    """Skips without `docker compose`; GREGOREO_IT_REQUIRE_RUNTIME=1 fails instead."""
    found = shutil.which("docker") is not None and (
        subprocess.run(
            ["docker", "compose", "version"], capture_output=True, check=False
        ).returncode
        == 0
    )
    if not found:
        reason = "no `docker compose` to start the dev service with"
        if os.environ.get("GREGOREO_IT_REQUIRE_RUNTIME") == "1":
            pytest.fail(f"GREGOREO_IT_REQUIRE_RUNTIME=1, but {reason}")
        pytest.skip(reason)


def test_the_dev_service_refuses_a_mount_under_work_and_leaves_it_as_it_was(
    tmp_path: Path,
) -> None:
    _compose()
    host = tmp_path / "kept"
    host.mkdir()
    (host / "file").write_text("kept")
    run = subprocess.run(
        [
            "docker",
            "compose",
            "--profile",
            "dev",
            "run",
            "--rm",
            "--volume",
            f"{host}:/work/kept:ro",
            "dev",
            "true",
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=1_200,
        check=False,
    )
    assert run.returncode == 1, run.stderr
    assert "refused: /work/kept is mounted at or under /work" in run.stderr
    assert [p.name for p in host.iterdir()] == ["file"]
    assert (host / "file").read_text() == "kept"
