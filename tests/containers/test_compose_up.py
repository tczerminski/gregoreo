"""`docker compose up`, as README.md tells a reader to run it: four containers, and a
sample that goes in at the gateway comes out of `query`, and its alert out of `deliver`
(docs/adr/0081, docs/adr/0083).

compose.yaml as it is, but for the two things a second gregoreo on the host needs apart:
the config directory, and the host's ports, any free ones. The project has a name of its
own, so its containers, volumes and images are its own too, and all of them go at the end.
"""

import http.client
import json
import secrets
import subprocess
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from gregoreo.facts.domain.checks import canonical
from tests.containers.test_compose_guard_real import ROOT, needs_compose
from tests.given_checks import check_from
from tests.ingest_process import series, status, write
from tests.test_end_to_end import CHECK, HEALTHY, SERIES
from tests.test_query_http import get

pytestmark = pytest.mark.containers

# Seconds. The first build pulls the base image; the others are of containers that start.
BUILD, WAIT = 1_200, 120

type Compose = Callable[..., str]

# What defines a check in the `ingest` container, whose image has gregoreo and no tests: a
# client that has read of a log with no check yet, given the data directory, the socket and
# the definition.
DEFINE = """
import sys
from pathlib import Path
from gregoreo.facts.domain.bundle import Accepted, Bundle, Refused
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.port_connection import connect
from gregoreo.facts.infrastructure.segments import base_of

data, port, definition = sys.argv[1:]
with DiskMedium(data, base_of, read_only=True) as medium:
    _, _, header = next(medium.open("audit.log").follow(0))
report = Bundle.Report(Bundle.FactKind.CHECK_DEFINED, 0, definition.encode())
connection = connect(Path(port), 10.0)
connection.send(Bundle(header[1:], 0, (report,)))
while not isinstance(answer := connection.receive(), Accepted | Refused | None):
    pass
assert isinstance(answer, Accepted), answer
"""


@pytest.fixture
def compose(tmp_path: Path) -> Iterator[Compose]:
    needs_compose()
    config = tmp_path / "config"
    config.mkdir()
    override = tmp_path / "override.yaml"
    # `!override` replaces the ports of compose.yaml; without it compose would add to them.
    override.write_text(f"""
services:
  ingest:
    volumes: ["{config}:/config:ro"]
  gateway:
    ports: !override ["127.0.0.1::8428"]
  query:
    volumes: ["{config}:/config:ro"]
    ports: !override ["127.0.0.1::9091"]
""")
    project = f"gregoreo-up-{secrets.token_hex(4)}"
    files = ["--file", str(ROOT / "compose.yaml"), "--file", str(override)]

    def run(*arguments: str) -> str:
        done = subprocess.run(
            ["docker", "compose", "--project-name", project, *files, *arguments],
            cwd=ROOT,
            capture_output=True,
            text=True,
            timeout=BUILD,
            check=False,
        )
        assert done.returncode == 0, f"{arguments}: {done.stderr}"
        return done.stdout.strip()

    try:
        yield run
    finally:
        # pytest shows it when the test failed.
        print(run("logs", "--no-color"))
        # `all`, not `local`, which leaves an image that has a name; this one has the project's.
        run("down", "--volumes", "--rmi", "all")
    assert run("ps", "--all", "--quiet") == ""


def _until[T](found: Callable[[], T | None], what: str) -> T:
    """What `found` answers, once it does. A port that nobody serves yet is no answer:
    the runtime's proxy refuses the connection, or takes it and drops it."""
    deadline = time.monotonic() + WAIT
    while True:
        try:
            if (answer := found()) is not None:
                return answer
        except OSError, http.client.HTTPException:
            pass
        assert time.monotonic() < deadline, f"timed out waiting for {what}"
        time.sleep(0.1)


def test_a_sample_goes_through_the_stack_before_and_after_ingest_is_made_anew(
    compose: Compose,
) -> None:
    compose("up", "--detach")
    gateway = "http://" + compose("port", "gateway", "8428")
    query = "http://" + compose("port", "query", "9091")
    start = int(time.time() * 1000) - 60_000

    def sent(at: int, value: float) -> None:
        # Again until it is taken, as a sender does: 503 while there is no `ingest`.
        sample = [series(SERIES, at, value)]
        _until(lambda: write(gateway, sample) == 204 or None, "a 204")

    def shown(which: str) -> dict[str, Any]:
        """The one episode of the check, once `query` shows it `opened` or `closed`."""

        def episode() -> dict[str, Any] | None:
            status, _, body = get(query, "/api/checks/hot")
            episodes = json.loads(body)["episodes"] if status == 200 else []
            return episodes[0] if episodes and episodes[0][which] else None

        return _until(episode, f"an episode that is {which}")

    def journaled() -> list[str]:
        """The states that the check's one alert went to, by `deliver`'s journal."""
        lines = compose("exec", "-T", "deliver", "cat", "/journal/journal.jsonl").splitlines()
        return [json.loads(line)["to"] for line in lines]

    def nothing_owed() -> bool | None:
        return status(gateway) == (200, HEALTHY) or None

    _until(nothing_owed, "ingest to answer")
    where = "/data", "/run/gregoreo/port"
    definition = canonical(check_from(CHECK)).decode()
    compose("exec", "-T", "ingest", "python", "-c", DEFINE, *where, definition)
    sent(start, 0.95)
    opened = shown("opened")["opened"]
    _until(nothing_owed, "the alert to be delivered")
    assert journaled() == ["firing"]
    first = compose("ps", "--quiet", "ingest")

    compose("up", "--detach", "--force-recreate", "--no-deps", "ingest")
    assert compose("ps", "--quiet", "ingest") != first
    sent(start + 15_000, 0.5)
    # Only a log that outlived the first container has an alert for this sample to close.
    assert shown("closed")["opened"] == opened
    # And `deliver`, which was not started again, reports to the new `ingest`.
    _until(nothing_owed, "its end to be delivered")
    assert journaled() == ["firing", "ok"]
    running = compose("ps", "--services", "--status", "running")
    assert set(running.split()) == {"ingest", "gateway", "query", "deliver"}
