"""The LazyFS driver's mount wait, without FUSE (tests/lazyfs/driver.py, `_wait_mounted`).

The `-m lazyfs` tests run only where a container can mount FUSE (CI). What
the driver reports when a mount fails is plain Python over a process and a
directory, so it is tested here, in the fast gate, with a stand-in process:
one that has exited, and one still running at the deadline. The mount point
is an ordinary directory, never a mount, so the wait can end only through
the diagnosis under test.
"""

import importlib.util
import subprocess
import sys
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
