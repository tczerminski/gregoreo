"""The dev container's entrypoint clears /work before it copies the worktree
there, so a bind mount at or under /work would have its host files deleted.
The entrypoint's guard refuses such a run before the clearing: these tests
run that guard, as compose.yaml holds it, on mount tables written here."""

import subprocess
from pathlib import Path

import pytest

COMPOSE = Path(__file__).resolve().parent.parent / "compose.yaml"
MOUNTINFO = "/proc/self/mountinfo"


def _guard() -> str:
    """The guard's lines of the entrypoint, as bash runs them: from the `if`
    reading the mount table to its `fi`, with compose's `$$` unescaped."""
    lines = COMPOSE.read_text().splitlines()
    [start] = [i for i, line in enumerate(lines) if MOUNTINFO in line]
    end = next(i for i in range(start, len(lines)) if lines[i].strip() == "fi")
    return "\n".join(line.strip() for line in lines[start : end + 1]).replace("$$", "$")


def _mount(target: str) -> str:
    """One line of a mount table (proc(5)): the mount point is field 5."""
    return f"36 35 98:0 /host {target} rw,noatime master:1 - ext3 /dev/root rw"


def _run(tmp_path: Path, *targets: str) -> subprocess.CompletedProcess[str]:
    table = tmp_path / "mountinfo"
    table.write_text("".join(_mount(t) + "\n" for t in targets))
    script = _guard().replace(MOUNTINFO, str(table)) + "\necho cleared"
    return subprocess.run(
        ["bash", "-euo", "pipefail", "-c", script], capture_output=True, text=True, check=False
    )


@pytest.mark.parametrize("target", ["/work", "/work/gregoreo", "/work/tests/data"])
def test_a_mount_at_or_under_work_is_refused_before_the_clearing(
    tmp_path: Path, target: str
) -> None:
    run = _run(tmp_path, "/", "/src", target, "/uv-cache")
    assert run.returncode == 1
    assert "cleared" not in run.stdout
    assert target in run.stderr
    assert "refused" in run.stderr


@pytest.mark.parametrize("target", ["/src", "/workspace", "/srv/work", "/uv-cache"])
def test_mounts_elsewhere_let_the_clearing_run(tmp_path: Path, target: str) -> None:
    run = _run(tmp_path, "/", target)
    assert run.returncode == 0, run.stderr
    assert run.stdout == "cleared\n"
