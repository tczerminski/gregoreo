"""Linux only (docs/adr/0052-linux-only.md), held in three places.

- Every `python -m gregoreo` command refuses another platform before it
  opens anything: one sentence on stderr naming Linux and the `docker
  compose` command, exit code 2, and the data directory as it was.
- The test run itself stops on another host (tests/conftest.py), before
  collection, with one sentence naming the `docker compose` command.
- No other platform branch anywhere in gregoreo/: the composition root's
  check is the only place that reads the platform.

The seam, in all three: `sys.platform`, read when the check runs. It is
what ADR 0052 names (the kernel, not a feature such as `os.fdatasync`, which
other unsupported systems have too), and what a check in `main` reads
without a new parameter. Patching it in this process (the CLI), or in a
subprocess pytest's first `pytest_configure` (the conftest guard), is the
narrowest change that makes the code under test see another platform.
"""

import ast
import os
import subprocess
import sys
import threading
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from gregoreo.__main__ import main
from tests.conftest import NOT_LINUX
from tests.stores import log_of, open_disk_store

ROOT = Path(__file__).resolve().parent.parent
PACKAGE = ROOT / "gregoreo"
OTHER_PLATFORMS = ["darwin", "win32", "freebsd14"]

CHECK = '{"type": "threshold", "name": "hot", "matcher": {"__name__": "temp"}, "threshold": 0.9}'


# --- The composition root refuses another platform --------------------------


@pytest.fixture
def config(tmp_path: Path) -> Path:
    directory = tmp_path / "config"
    (directory / "checks").mkdir(parents=True)
    (directory / "checks" / "hot.json").write_text(CHECK)
    return directory


def _empty(data: Path) -> None:
    data.mkdir()


def _populated(data: Path) -> None:
    # A real log, written by the real store on this (Linux) host: several
    # segments, a catalog and the audit.
    store = open_disk_store(data, segment_size=256)
    t = 1
    while len(log_of(store).segments()) < 3:
        store.append({"__name__": "temp"}, t, 0.95)
        t += 1
    store.close()


def _commands(config: Path, data: Path) -> dict[str, list[str]]:
    return {
        "ingest": ["ingest", "--config", str(config), "--data", str(data), "--socket", "s"],
        "verify": ["verify", "--data", str(data), "--config", str(config)],
        "explain": ["explain", "hot", "--data", str(data), "--config", str(config)],
        "query": ["query", "--data", str(data), "--config", str(config), "--port", "0"],
        "gateway": ["gateway", "--socket", str(data / "port"), "--port", "0"],
    }


def _snapshot(path: Path) -> list[tuple[str, int, bytes]]:
    """Every entry under `path`: its name, its mode and, for a file, its bytes."""
    return sorted(
        (str(p.relative_to(path)), p.lstat().st_mode, p.read_bytes() if p.is_file() else b"")
        for p in path.rglob("*")
    )


def _run(argv: list[str]) -> int | None:
    """`main(argv)` in a thread; its exit code, or None if it went on to serve.

    A command that gets past the platform check (`ingest`, `query`) serves
    until a signal: its handlers are kept, not installed, and called once
    both are, so a missing check fails the test instead of hanging it.
    """
    settled = threading.Event()
    handlers: dict[int, Callable[[int, object], object]] = {}
    result: list[int] = []

    def keep(number: int, handler: Callable[[int, object], object]) -> None:
        handlers[number] = handler
        if len(handlers) == 2:
            settled.set()

    def run() -> None:
        try:
            result.append(main(argv, on_signal=keep))
        finally:
            settled.set()

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    assert settled.wait(30), "main neither returned nor served within 30 s"
    if result:
        return result[0]
    for number, handler in handlers.items():
        handler(number, None)
        break
    thread.join(30)
    return None


@pytest.mark.parametrize("platform", OTHER_PLATFORMS)
@pytest.mark.parametrize("layout", [_empty, _populated], ids=["empty", "populated"])
@pytest.mark.parametrize("command", ["ingest", "verify", "explain", "query", "gateway"])
def test_every_command_refuses_another_platform_and_changes_nothing(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    config: Path,
    platform: str,
    layout: Callable[[Path], object],
    command: str,
) -> None:
    data = tmp_path / "data"
    layout(data)
    before, config_before = _snapshot(data), _snapshot(config)
    capsys.readouterr()
    monkeypatch.setattr(sys, "platform", platform)

    code = _run(_commands(config, data)[command])

    out, err = capsys.readouterr()
    assert code == 2, f"exit code {code}, stderr: {err!r}"
    assert out == ""
    # One sentence, on one line: what is supported, and the command to run instead.
    assert err.count("\n") == 1, err
    assert err.endswith("\n"), err
    assert "Linux" in err, err
    assert "docker compose up" in err, err
    # A refusal changes nothing: the data directory is byte for byte as it
    # was, the config too, and no catalog appeared (before the check existed,
    # a start on macOS left a 0-byte series.*.catalog behind).
    assert _snapshot(data) == before
    assert _snapshot(config) == config_before
    if layout is _empty:
        assert list(data.iterdir()) == []


def test_linux_is_not_refused(
    capsys: pytest.CaptureFixture[str], tmp_path: Path, config: Path
) -> None:
    # The other side of the check, on the real platform: a command runs.
    data = tmp_path / "data"
    _populated(data)
    assert sys.platform == "linux"
    assert main(_commands(config, data)["verify"]) == 0
    assert capsys.readouterr().out.startswith("verified ")


# --- The test run stops on another host (tests/conftest.py) -----------------


def _pytest_as_if_on(platform: str | None, plugins: Path) -> subprocess.CompletedProcess[Any]:
    """A collection of one small test file, in a new pytest, as if on `platform`.

    `sys.platform` is patched by a plugin's `pytest_configure`, run first:
    after the interpreter, pytest and the conftest have been imported on the
    real platform (`shutil`, `sysconfig` and Hypothesis read it at import
    and fail on a foreign one), and before the conftest's own
    `pytest_configure`, where the guard reads it.
    """
    arguments = []
    if platform is not None:
        (plugins / "foreign_platform.py").write_text(
            "import sys\n"
            "import pytest\n\n\n"
            "@pytest.hookimpl(tryfirst=True)\n"
            "def pytest_configure(config):\n"
            f"    sys.platform = {platform!r}\n"
        )
        arguments = ["-p", "foreign_platform"]
    path = os.pathsep.join(filter(None, [str(plugins), os.environ.get("PYTHONPATH")]))
    return subprocess.run(
        [
            *(sys.executable, "-m", "pytest", *arguments, "tests/test_check_purity.py"),
            *("--collect-only", "-q", "--no-cov", "-p", "no:cacheprovider"),
        ],
        cwd=ROOT,
        env={**os.environ, "PYTHONDONTWRITEBYTECODE": "1", "PYTHONPATH": path},
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )


@pytest.mark.parametrize("platform", OTHER_PLATFORMS)
def test_a_run_on_another_host_stops_with_one_sentence(tmp_path: Path, platform: str) -> None:
    run = _pytest_as_if_on(platform, tmp_path)
    output = run.stdout + run.stderr
    assert run.returncode == 2, output
    assert NOT_LINUX in output
    assert "docker compose --profile dev run --rm gates" in NOT_LINUX
    assert "docker compose --profile dev run --rm dev uv run pytest" in NOT_LINUX
    assert "\n" not in NOT_LINUX
    assert ". " not in NOT_LINUX
    # Stopped before collection: no test was collected.
    assert "test_check_purity.py::" not in output, output


def test_a_run_on_linux_goes_on(tmp_path: Path) -> None:
    run = _pytest_as_if_on(None, tmp_path)
    output = run.stdout + run.stderr
    assert run.returncode == 0, output
    assert "test_check_purity.py::" in output
    assert NOT_LINUX not in output


# --- No platform branch in gregoreo/ ----------------------------------------

# The one place gregoreo/ may read the platform: the composition root's
# check, in `main` of gregoreo/__main__.py, read when `main` runs (in its
# body, not as a default argument, which would be read once at import and
# hide the platform a test patches).
EXCEPTION = ("gregoreo/__main__.py", "main", "sys.platform")

# What reads the platform, or probes for one platform's calls. `os.name` and
# `sys.getwindowsversion` too: a branch on either is a platform branch under
# another name. `hasattr` / `getattr` on fcntl, os or sys is how the macOS
# sync was chosen (`hasattr(fcntl, "F_FULLFSYNC")`), so it is refused as such.
_ATTRIBUTES = {
    ("sys", "platform"),
    ("sys", "getwindowsversion"),
    ("os", "uname"),
    ("os", "name"),
    ("platform", "system"),
}
_FROM_IMPORTS = {("sys", "platform"), ("os", "uname"), ("os", "name")}
_PROBED_MODULES = {"fcntl", "os", "sys"}


def _platform_reads(tree: ast.AST) -> list[tuple[ast.expr | ast.stmt, str]]:
    """Every node of `tree` that reads the platform, with what it reads."""
    found: list[tuple[ast.expr | ast.stmt, str]] = []
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Attribute)
            and isinstance(node.value, ast.Name)
            and (node.value.id, node.attr) in _ATTRIBUTES
        ):
            found.append((node, f"{node.value.id}.{node.attr}"))
        elif isinstance(node, ast.Import):
            found += [(node, "import platform") for a in node.names if a.name == "platform"]
        elif isinstance(node, ast.ImportFrom):
            if node.module == "platform":
                found.append((node, "from platform import"))
            found += [
                (node, f"from {node.module} import {a.name}")
                for a in node.names
                if (node.module, a.name) in _FROM_IMPORTS
            ]
        elif (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id in {"hasattr", "getattr"}
            and node.args
            and isinstance(node.args[0], ast.Name)
            and node.args[0].id in _PROBED_MODULES
        ):
            found.append((node, f"{node.func.id}({node.args[0].id}, ...)"))
    return found


def _modules() -> list[Path]:
    return sorted(PACKAGE.rglob("*.py"))


def _in_main_body(tree: ast.Module) -> set[int]:
    """The ids of every node in the body of `tree`'s top-level `main` (not its signature)."""
    return {
        id(inner)
        for function in tree.body
        if isinstance(function, ast.FunctionDef) and function.name == EXCEPTION[1]
        for statement in function.body
        for inner in ast.walk(statement)
    }


def test_no_module_of_gregoreo_branches_on_the_platform_but_the_root_check() -> None:
    others = []
    for module in _modules():
        relative = str(module.relative_to(ROOT))
        tree = ast.parse(module.read_text())
        main_body = _in_main_body(tree)
        for node, what in _platform_reads(tree):
            allowed = (relative, what) == (EXCEPTION[0], EXCEPTION[2]) and id(node) in main_body
            if not allowed:
                others.append(f"{relative}:{node.lineno}: {what}")
    assert others == [], "a platform branch outside the composition root (ADR 0052)"


def test_the_composition_root_reads_the_platform_exactly_once_in_main() -> None:
    tree = ast.parse((ROOT / EXCEPTION[0]).read_text())
    main_body = _in_main_body(tree)
    reads = [
        node
        for node, what in _platform_reads(tree)
        if what == EXCEPTION[2] and id(node) in main_body
    ]
    assert len(reads) == 1, f"{len(reads)} reads of sys.platform in main's body"


@pytest.mark.parametrize(
    "source",
    [
        "import sys\nif sys.platform == 'darwin': pass",
        "import os\nos.uname()",
        "import os\nx = os.name",
        "import platform",
        "from platform import system",
        "from sys import platform",
        "from os import uname",
        "import fcntl\nhasattr(fcntl, 'F_FULLFSYNC')",
        "import os\ngetattr(os, 'fdatasync', None)",
        "import sys\nsys.getwindowsversion()",
    ],
)
def test_the_scan_finds_each_kind_of_platform_read(source: str) -> None:
    # The scan itself, on one example of each kind it must refuse: a scan
    # that finds nothing would pass the test above vacuously.
    assert len(_platform_reads(ast.parse(source))) == 1


def test_the_scan_leaves_ordinary_code_alone() -> None:
    source = "import os, sys\nos.fdatasync(0)\nsys.argv\nhasattr(object(), 'x')\nos.path.join('a')"
    assert _platform_reads(ast.parse(source)) == []
