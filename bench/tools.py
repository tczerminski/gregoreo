"""Pinned VictoriaMetrics binaries for `python -m bench stack`.

The stack benchmark runs the real thing, single-node VictoriaMetrics and
vmalert, as native processes: the same OS, disk and clock as gregoreo, so
their CPU and RSS can be read directly. (Docker on macOS would put them in a
VM with another kernel and disk; the comparison would be less fair.)

Binaries go to bench/.tools/ (git-ignored), from GitHub Releases, checked
against pinned SHA-256 sums: a new version is a deliberate change here, not
whatever "latest" is on the day of a run.
"""

import hashlib
import io
import platform
import tarfile
import urllib.request
from pathlib import Path

VERSION = "v1.158.0"
TOOLS = Path(__file__).parent / ".tools" / f"vm-{VERSION}"
_BASE = f"https://github.com/VictoriaMetrics/VictoriaMetrics/releases/download/{VERSION}"
# (archive, member) -> sha256 of the member, from the release's *_checksums.txt.
_PINNED = {
    "darwin-arm64": {
        "victoria-metrics-prod": (
            f"victoria-metrics-darwin-arm64-{VERSION}.tar.gz",
            "d31088f7dd27faa066c2eb15bcb77941e281411688503740fbd6dd4fadd02121",
        ),
        "vmalert-prod": (
            f"vmutils-darwin-arm64-{VERSION}.tar.gz",
            "0100eddd8506d0f20a8b017147e39aabf8338c5d5053519b514fa51dd3fdeb81",
        ),
    },
    # CI runs the benchmark on GitHub's ubuntu-latest (x86-64): see
    # .github/workflows/bench.yml and ADR 0016.
    "linux-amd64": {
        "victoria-metrics-prod": (
            f"victoria-metrics-linux-amd64-{VERSION}.tar.gz",
            "5018ff8b29c76a9cb798ddee9d0e7f191679c2b41498973039252a10381e2737",
        ),
        "vmalert-prod": (
            f"vmutils-linux-amd64-{VERSION}.tar.gz",
            "a24b9ba3a27d2db3f7f97613addfc10f95ae726d520e25e55e76490494032255",
        ),
    },
}


def _platform() -> str:
    system, machine = platform.system().lower(), platform.machine().lower()
    machine = {"x86_64": "amd64", "aarch64": "arm64"}.get(machine, machine)
    key = f"{system}-{machine}"
    if key not in _PINNED:
        raise SystemExit(
            f"no pinned VictoriaMetrics binaries for {key}; add them to bench/tools.py"
        )
    return key


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def binary(name: str) -> Path:
    """Path to a pinned binary, downloaded and verified on first use."""
    archive, digest = _PINNED[_platform()][name]
    path = TOOLS / name
    if path.exists() and _sha256(path) == digest:
        return path
    TOOLS.mkdir(parents=True, exist_ok=True)
    with urllib.request.urlopen(f"{_BASE}/{archive}") as response:  # noqa: S310 (pinned URL)
        data = response.read()
    with tarfile.open(fileobj=io.BytesIO(data)) as tar:
        member = tar.extractfile(name)
        if member is None:
            raise SystemExit(f"{name} not in {archive}")
        content = member.read()
    if hashlib.sha256(content).hexdigest() != digest:
        raise SystemExit(f"{name} from {archive}: checksum mismatch, refusing to run it")
    path.write_bytes(content)
    path.chmod(0o755)
    return path
