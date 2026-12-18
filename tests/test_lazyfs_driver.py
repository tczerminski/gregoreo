"""The LazyFS driver's mount wait, without FUSE (tests/lazyfs/driver.py, `_wait_mounted`).

The `-m lazyfs` tests run only where a container can mount FUSE (CI). What
the driver reports when a mount fails is plain Python over a process and a
directory, so it is tested here, in the fast gate, with a stand-in process:
one that has exited, and one still running at the deadline. The mount point
is an ordinary directory, never a mount, so the wait can end only through
the diagnosis under test.
"""

import importlib.util
import shutil
import string
import subprocess
import sys
import tempfile
from pathlib import Path

import pytest

DRIVER = Path(__file__).resolve().parent / "lazyfs" / "driver.py"


@pytest.fixture(scope="module")
def driver():
    spec = importlib.util.spec_from_file_location("lazyfs_driver", DRIVER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_a_lazyfs_that_exited_fails_at_once_with_its_code_and_stderr(driver, tmp_path):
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
        driver._wait_mounted(process, tmp_path, stderr, deadline_s=30)
    message = str(failed.value)
    assert "exited with 3 before mounting" in message
    assert "fuse: device not found" in message


def test_a_lazyfs_still_running_at_the_deadline_fails_with_its_output_so_far(driver, tmp_path):
    stderr = tmp_path / "lazyfs.stderr"
    stderr.write_text("lazyfs: allocating the cache")
    # Running until its stdin closes: alive for the whole wait, whatever the
    # machine's speed.
    process = subprocess.Popen(
        [sys.executable, "-c", "import sys; sys.stdin.read()"], stdin=subprocess.PIPE
    )
    try:
        with pytest.raises(AssertionError) as failed:
            driver._wait_mounted(process, tmp_path, stderr, deadline_s=0.05)
        assert process.poll() is None
    finally:
        process.stdin.close()
        process.wait(10)
    message = str(failed.value)
    assert "still running but not mounted after" in message
    assert "lazyfs: allocating the cache" in message


def test_a_mounted_point_returns_at_once(driver, tmp_path):
    # "/" is a mount point on every Linux system: the wait returns before
    # it looks at the process, which here has already exited.
    process = subprocess.Popen([sys.executable, "-c", "pass"])
    process.wait()
    driver._wait_mounted(process, Path("/"), tmp_path / "none", deadline_s=600)


# LazyFS (main.cpp, pinned commit 3edad01) finds its configuration file with
#
#     strcasestr(argv[i + 1], "-o")
#
# on the argument after `--config-path`: a match is taken for the next FUSE
# option, the path is treated as missing, and LazyFS falls back to the
# relative config/default.toml, aborting with "toml::parse: file open
# error". Any work directory whose name contains "-o", whatever the case,
# breaks the mount; tempfile.mkdtemp makes the suffix from [a-z0-9_], so a
# suffix starting with "o" (1 in 37) is a flaky CI failure.


class _Exited:
    """A stand-in for a LazyFS that has exited, so the mount wait ends at once."""

    returncode = 1

    def poll(self):
        return self.returncode


def _config_path_argument(driver, work: Path) -> str:
    recorded = []

    def popen(argv, **_):
        recorded.append(argv)
        return _Exited()

    real = driver.subprocess.Popen
    driver.subprocess.Popen = popen
    try:
        with pytest.raises(AssertionError):  # "exited ... before mounting"
            driver.LazyFS(work)
    finally:
        driver.subprocess.Popen = real
    argv = recorded[0]
    return argv[argv.index("--config-path") + 1]


@pytest.fixture
def base():
    # Not tmp_path: pytest's own "pytest-of-<user>" directory contains "-o".
    directory = Path(tempfile.mkdtemp(prefix="base"))
    assert "-o" not in str(directory).lower()
    yield directory
    shutil.rmtree(directory)


def test_the_config_path_argument_has_no_dash_o_for_a_work_directory_named_o(driver, base):
    work = base / "lazyfs-o0000000"
    work.mkdir()
    assert "-o" not in _config_path_argument(driver, work).lower()


@pytest.mark.parametrize("make", ["run", "shrink"])
def test_every_work_directory_the_driver_makes_keeps_dash_o_out_of_the_config_path(
    driver, base, monkeypatch, make
):
    class Made(Exception):
        pass

    prefixes = []

    def mkdtemp(prefix="", **_):
        prefixes.append(prefix)
        raise Made

    monkeypatch.setattr(driver.tempfile, "mkdtemp", mkdtemp)
    with pytest.raises(Made):
        driver.run(0, 0) if make == "run" else driver.shrink()
    (prefix,) = prefixes
    # mkdtemp's suffix alphabet; the first character is the one that was
    # seen to break, any of them may start the suffix.
    for first in string.ascii_lowercase + string.digits + "_":
        work = base / f"{prefix}{first}0000000"
        work.mkdir()
        assert "-o" not in _config_path_argument(driver, work).lower(), work.name
