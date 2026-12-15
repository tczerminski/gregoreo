"""Power cuts over LazyFS, in a Linux container (docs/adr/0039).

How to run (deselected by default: `addopts` has `-m "not ... lazyfs"`):

    uv run pytest -m lazyfs --no-cov -v

With Podman, as for tests/containers (README.md here has the whole line):

    export DOCKER_HOST="unix://$(podman machine inspect --format '{{.ConnectionInfo.PodmanSocket.Path}}')"

The test builds the image (tests/lazyfs/Containerfile: LazyFS at a pinned
commit, Python 3.14, the locked dev dependencies; a cache hit after the
first build) and runs tests/lazyfs/driver.py in it, with the repo mounted
read-only. Everything that touches LazyFS happens in the container; here
only the driver's exit code and output are judged. Options were the driver
in the container (this) or the test here talking to a LazyFS in a
container (the store would run on the host, which before ADR 0052 could be
macOS, over a mount it can't see: a FUSE mount lives in the Linux VM).

The container needs /dev/fuse and CAP_SYS_ADMIN, to mount; on Docker also
an unconfined AppArmor profile, whose default denies mount(2) even with the
capability. Podman on a Mac (podman-machine, rootful) runs it as is.
"""

import io
import os
import tarfile
from pathlib import Path

import docker
import pytest
from docker.errors import BuildError, DockerException

ROOT = Path(__file__).resolve().parent.parent.parent
HERE = Path(__file__).resolve().parent
IMAGE = "gregoreo-lazyfs:test"
# A run is about 20 s on a Mac; a hung mount must not hold a runner.
RUN_TIMEOUT_S = 600

pytestmark = pytest.mark.lazyfs


def _context() -> io.BytesIO:
    """The build context: the Containerfile, pyproject.toml and uv.lock, as a tar.

    Not the repo (see the Containerfile's head): sending .venv to the builder
    on every build would be most of the build's time.
    """
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w") as tar:
        tar.add(HERE / "Containerfile", arcname="Containerfile")
        for name in ("pyproject.toml", "uv.lock"):
            tar.add(ROOT / name, arcname=name)
    buffer.seek(0)
    return buffer


@pytest.fixture(scope="session")
def client():
    """The container runtime's client, or a skip (a failure with GREGOREO_IT_REQUIRE_RUNTIME=1)."""
    try:
        client = docker.from_env()
        client.version()
    except DockerException as error:
        reason = f"no container runtime answers ({error.__class__.__name__}: {error})"
        if os.environ.get("GREGOREO_IT_REQUIRE_RUNTIME") == "1":
            pytest.fail(f"GREGOREO_IT_REQUIRE_RUNTIME=1, but {reason}")
        pytest.skip(reason)
    yield client
    client.close()


@pytest.fixture(scope="session")
def image(client) -> str:
    """Built once per session; the runtime's layer cache makes a rebuild a no-op."""
    try:
        client.images.build(
            fileobj=_context(),
            custom_context=True,
            dockerfile="Containerfile",
            tag=IMAGE,
            rm=True,
        )
    except BuildError as error:
        log = "".join(str(line.get("stream", line)) for line in error.build_log)
        pytest.fail(f"building {IMAGE} failed: {error}\n{log}")
    return IMAGE


def _driver(client, image: str, mutant: str | None = None) -> tuple[int, str]:
    """Run the driver in a container: its exit code and its output."""
    container = client.containers.run(
        image,
        ["python", "tests/lazyfs/driver.py", "run"],
        detach=True,
        environment={} if mutant is None else {"GREGOREO_LAZYFS_MUTANT": mutant},
        volumes={str(ROOT): {"bind": "/src", "mode": "ro"}},
        devices=["/dev/fuse:/dev/fuse:rwm"],
        cap_add=["SYS_ADMIN"],
        security_opt=["apparmor:unconfined"],
    )
    try:
        code = container.wait(timeout=RUN_TIMEOUT_S)["StatusCode"]
        return code, container.logs().decode(errors="replace")
    finally:
        container.remove(force=True)


def test_power_cut_at_random_points_recovers(client, image):
    code, output = _driver(client, image)
    assert code == 0, output
    assert "PASSED" in output, output


def test_lazyfs_catches_a_medium_that_skips_the_segment_fsync(client, image):
    """The cut drops batches acknowledged and never synced: the acknowledgement rule fails.

    Proves the clear reaches the store and that the rule judges it: a run
    that passes with this mutant would pass with any medium. What LazyFS
    can't see (a missing directory sync) is in README.md here: no run, since
    one would only test LazyFS, for 20 s.
    """
    code, output = _driver(client, image, "skip-segment-fsync")
    assert code != 0, output
    assert "acknowledged batch" in output, output
