"""The layout harness (tests/js/layout_harness.js) says why Chrome failed to
start, not only that it did.

A js job failed on "Chrome never opened its DevTools port" and nothing more:
no exit code, no stderr (Chrome's was thrown away), so a slow cold start, a
missing sandbox and a crash read alike. The harness keeps Chrome's stderr
and puts it, with the exit code (or "still running"), in the error.

Exercised with a fake Chrome: node itself, run with a script that writes to
stderr and exits, or never opens a port. No browser is started, so these
run in well under a second wherever node is.
"""

import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

HARNESS = Path(__file__).resolve().parent / "js" / "layout_harness.js"

pytestmark = [
    pytest.mark.js,
    pytest.mark.skipif(shutil.which("node") is None, reason="node is not installed"),
]

DRIVER = r"""
const [harness, profile, script, bound] = process.argv.slice(1);
const { launch, port } = require(harness);
const fake = launch(process.execPath, ["-e", script]);
port(profile, fake, Number(bound)).then(
  (url) => { fake.kill("SIGKILL"); console.log(JSON.stringify({ url })); },
  (error) => { fake.kill("SIGKILL"); console.log(JSON.stringify({ error: error.message })); },
);
"""
"""Starts the fake Chrome with the harness' own `launch` and waits for its
port with the harness' own `port`, bounded by `bound` ms: what `port`
answered, as JSON."""


def wait_for_port(tmp_path: Path, script: str, bound: int) -> dict[str, Any]:
    found = subprocess.run(
        ["node", "-e", DRIVER, str(HARNESS), str(tmp_path), script, str(bound)],
        capture_output=True,
        text=True,
        stdin=subprocess.DEVNULL,
        timeout=30,
        check=False,
    )
    assert found.returncode == 0, found.stderr
    measured: dict[str, Any] = json.loads(found.stdout.strip().splitlines()[-1])
    return measured


def test_a_chrome_that_exits_says_its_exit_code_and_its_stderr(tmp_path: Path) -> None:
    script = "process.stderr.write('No usable sandbox!'); process.exit(3)"
    error = wait_for_port(tmp_path, script, 10_000)["error"]
    assert "exit code 3" in error, error
    assert "No usable sandbox!" in error, error


def test_a_chrome_that_never_opens_its_port_says_it_still_runs_and_its_stderr(
    tmp_path: Path,
) -> None:
    script = "process.stderr.write('Fontconfig: building caches'); setInterval(() => {}, 1000)"
    error = wait_for_port(tmp_path, script, 1_500)["error"]
    assert "never opened its DevTools port" in error, error
    assert "still running" in error, error
    assert "Fontconfig: building caches" in error, error


def test_a_port_written_is_the_browsers_websocket_url(tmp_path: Path) -> None:
    """The one success path, with the same fake: it writes the file Chrome
    writes (its port, then its browser target's path)."""
    file = json.dumps(str(tmp_path / "DevToolsActivePort"))
    script = (
        f"require('node:fs').writeFileSync({file}, '9222\\n/devtools/browser/x');"
        " setInterval(() => {}, 1000)"
    )
    assert wait_for_port(tmp_path, script, 10_000) == {
        "url": "ws://127.0.0.1:9222/devtools/browser/x"
    }


FAKE = """#!{python}
import os, signal, sys
[profile] = [a.partition("=")[2] for a in sys.argv if a.startswith("--user-data-dir=")]
held = os.path.join(profile, "Default")
os.mkdir(held)
open(os.path.join(held, "Cookies"), "w").close()
os.chmod(held, 0o500)
{then}
"""
"""A Chrome whose profile cannot be removed as it is: a directory in it refuses to lose
its file. What it does `then` is the test's."""


def lay_out(tmp_path: Path, then: str) -> tuple[str, list[Path]]:
    """The whole harness run with FAKE as its Chrome: its stderr, and the profiles it left."""
    fake = tmp_path / "chrome"
    fake.write_text(FAKE.format(python=sys.executable, then=then))
    fake.chmod(0o755)
    done = subprocess.run(
        ["node", str(HARNESS)],
        input=json.dumps({"chrome": str(fake)}),
        env={**os.environ, "TMPDIR": str(tmp_path)},
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert done.returncode == 1, done.stderr
    left = [*tmp_path.glob("gregoreo-layout-*")]
    for profile in left:
        (profile / "Default").chmod(0o700)  # else pytest could not remove it either
    return done.stderr, left


def test_a_profile_that_cannot_be_removed_does_not_hide_why_the_harness_failed(
    tmp_path: Path,
) -> None:
    error, left = lay_out(tmp_path, "sys.exit(3)")
    assert "Chrome exited before it opened its DevTools port (exit code 3)" in error, error
    [profile] = left
    assert str(profile) in error, error  # what was left behind is said too


def test_the_profile_is_removed_once_chrome_and_its_children_are_gone(tmp_path: Path) -> None:
    """Chrome's children outlive its kill for a moment, and still use the profile. Here one
    writes to it once Chrome is dead, and only then lets go of it. The port it says is nobody's, so the harness
    fails while Chrome runs."""
    then = """
gone, alive = os.pipe()
if os.fork() == 0:
    os.close(alive)
    os.read(gone, 1)
    for n in range(3_000):
        open(os.path.join(profile, str(n)), "w").close()
    os.chmod(held, 0o700)
    os._exit(0)
with open(os.path.join(profile, "DevToolsActivePort"), "w") as port:
    port.write("1\\n/devtools/browser/x")
signal.pause()
"""
    error, left = lay_out(tmp_path, then)
    assert error
    assert left == [], error


def test_the_first_launchs_wait_says_what_was_measured() -> None:
    """The bound is a decision: its why-comment keeps what was measured (15 s
    failed, the next Chrome started about 4 s later), with no workflow ids
    (a CI run's or a PR's number)."""
    harness = HARNESS.read_text()
    comment = harness[: harness.index("const PORT_BOUND_MS")].rpartition("\n\n")[2]
    assert "15 s" in comment, comment
    assert "4 s later" in comment, comment
    assert not re.search(r"PR #\d+|\brun \d{6,}|\d{9,}", comment), comment
