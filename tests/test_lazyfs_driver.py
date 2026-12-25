"""The LazyFS driver's mount wait, without FUSE (tests/lazyfs/driver.py, `wait_mounted`).

The `-m lazyfs` tests run only where a container can mount FUSE (CI). What
the driver reports when a mount fails is plain Python over a process and a
directory, so it is tested here, in the fast gate, with a stand-in process:
one that has exited, and one still running at the deadline. The mount point
is an ordinary directory, never a mount, so the wait can end only through
the diagnosis under test.
"""

import importlib.util
import shutil
import subprocess
import sys
import tempfile
from collections.abc import Iterator
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any

import pytest

from tests.ingest_process import IngestProcess

DRIVER = Path(__file__).resolve().parent / "lazyfs" / "driver.py"


@pytest.fixture(scope="module")
def driver() -> ModuleType:
    spec = importlib.util.spec_from_file_location("lazyfs_driver", DRIVER)
    assert spec is not None, DRIVER
    assert spec.loader is not None, DRIVER
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_a_lazyfs_that_exited_fails_at_once_with_its_code_and_stderr(
    driver: ModuleType, tmp_path: Path
) -> None:
    stderr = tmp_path / "lazyfs.stderr"
    with open(stderr, "wb") as sink:
        process = subprocess.Popen(
            [
                sys.executable,
                "-c",
                "import sys; sys.stderr.write('fuse: device not found'); sys.exit(3)",
            ],
            stderr=sink,
        )
    process.wait()
    with pytest.raises(AssertionError) as failed:
        # A deadline the wait must not reach: only the exit ends it, so a
        # wait that ignored the exit would fail with "still running".
        driver.wait_mounted(process, tmp_path, stderr, deadline_s=30)
    message = str(failed.value)
    assert "exited with 3 before mounting" in message
    assert "fuse: device not found" in message


def test_a_lazyfs_still_running_at_the_deadline_fails_with_its_output_so_far(
    driver: ModuleType, tmp_path: Path
) -> None:
    stderr = tmp_path / "lazyfs.stderr"
    stderr.write_text("lazyfs: allocating the cache")
    # Running until its stdin closes: alive for the whole wait, whatever the
    # machine's speed.
    process = subprocess.Popen(
        [sys.executable, "-c", "import sys; sys.stdin.read()"], stdin=subprocess.PIPE
    )
    assert process.stdin is not None  # piped
    try:
        with pytest.raises(AssertionError) as failed:
            driver.wait_mounted(process, tmp_path, stderr, deadline_s=0.05)
        assert process.poll() is None
    finally:
        process.stdin.close()
        process.wait(10)
    message = str(failed.value)
    assert "still running but not mounted after" in message
    assert "lazyfs: allocating the cache" in message


def test_a_mounted_point_returns_at_once(driver: ModuleType, tmp_path: Path) -> None:
    # "/" is a mount point on every Linux system: the wait returns before
    # it looks at the process, which here has already exited.
    process = subprocess.Popen([sys.executable, "-c", "pass"])
    process.wait()
    driver.wait_mounted(process, Path("/"), tmp_path / "none", deadline_s=600)


# LazyFS (main.cpp, pinned commit 3edad01) finds its configuration file with
# `strcasestr(argv[i + 1], "-o")` on the argument after `--config-path`: a
# match is taken for the next FUSE option, the path is treated as missing, and
# LazyFS falls back to the relative config/default.toml, aborting with "toml::parse: file open
# error". Any work directory whose name contains "-o", whatever the case,
# breaks the mount; tempfile.mkdtemp makes the suffix from [a-z0-9_], so a
# suffix starting with "o" (1 in 37) is a flaky CI failure.


class _Exited:
    """A stand-in for a LazyFS that has exited, so the mount wait ends at once."""

    returncode = 1

    def poll(self) -> int:
        return self.returncode


def _started_with(
    driver: ModuleType, monkeypatch: pytest.MonkeyPatch, work: Path
) -> tuple[str, Path]:
    """The argument after `--config-path` and the directory LazyFS starts in."""
    recorded: list[tuple[list[str], dict[str, Any]]] = []

    def popen(argv: list[str], **kwargs: Any) -> _Exited:
        recorded.append((argv, kwargs))
        return _Exited()

    monkeypatch.setattr(driver.subprocess, "Popen", popen)
    with pytest.raises(AssertionError):  # "exited ... before mounting"
        driver.LazyFS(work)
    argv, kwargs = recorded[0]
    return argv[argv.index("--config-path") + 1], Path(kwargs["cwd"])


@pytest.fixture
def base() -> Iterator[Path]:
    # Not tmp_path: pytest's own "pytest-of-<user>" directory contains "-o".
    directory = Path(tempfile.mkdtemp(prefix="base"))
    assert "-o" not in str(directory).lower()
    yield directory
    shutil.rmtree(directory)


def test_the_config_path_argument_has_no_dash_o_for_a_work_directory_named_o(
    driver: ModuleType, base: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    work = base / "lazyfs-o0000000"
    work.mkdir()
    argument, _ = _started_with(driver, monkeypatch, work)
    assert "-o" not in argument.lower()


def test_lazyfs_resolves_the_config_path_to_the_file_the_driver_wrote(
    driver: ModuleType, base: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # LazyFS opens the argument relative to its working directory, so the
    # pair must name the written lazyfs.toml, whatever form the argument has.
    work = base / "lazyfs-o0000000"
    work.mkdir()
    argument, cwd = _started_with(driver, monkeypatch, work)
    assert (cwd / argument).resolve() == (work / "lazyfs.toml").resolve()
    assert (cwd / argument).is_file()


def test_a_503_during_a_slow_clear_is_the_cut_s(driver: ModuleType, tmp_path: Path) -> None:
    # A clear may outlast the gateway's wait for a stopped `ingest`. The sender takes the
    # 503 for the cut's only once `killed` says so, and else for a fault of the gateway.
    sleeps = (sys.executable, "-c", "import time; time.sleep(60)")
    process = IngestProcess(tmp_path, tmp_path, wait=False, command=sleeps)
    seen: list[bool] = []
    lazyfs = SimpleNamespace(clear_cache=lambda: seen.append(process.killed))
    try:
        driver.power_cut(process, lazyfs)
    finally:
        process.proc.kill()
        process.proc.wait(10)
    assert seen == [True]
