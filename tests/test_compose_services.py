"""What compose.yaml lets each container do (docs/adr/0081), read from the file.

tests/containers/test_compose_up.py starts the services, and could not tell a mount that
is writable for no reason, or a port open to the network, from the right ones.
"""

import re
from pathlib import Path
from typing import Any

import pytest

from tests.test_ci_partition import parse

COMPOSE = Path(__file__).resolve().parent.parent / "compose.yaml"
PROCESSES = {"ingest", "gateway", "query", "deliver"}


@pytest.fixture(scope="module")
def services() -> dict[str, Any]:
    """The services, each with the keys of the `x-` block it merges in."""
    # `parse` reads neither a script as an item of a list nor an anchor: the scripts and the
    # anchors' names go, and the merges are made here.
    text = re.sub(r"(?m)^( +)- \|\n(?:\1 .*\n|\n)+", r"\1- a script\n", COMPOSE.read_text())
    document = parse(re.sub(r"(?m)^(x-[a-z]+): &[a-z]+$", r"\1:", text))
    return {
        name: document[f"x-{service['<<'].removeprefix('*')}"] | service
        for name, service in document["services"].items()
    }


def test_a_volume_has_one_writer(services: dict[str, Any]) -> None:
    # Of the data, `ingest` alone. And `gateway` connects to the socket: it has no reason
    # to remove or replace it.
    writers: dict[str, set[str]] = {}
    for name in PROCESSES:
        for mount in services[name]["volumes"]:
            source, _, *mode = mount.split(":")
            if mode != ["ro"]:
                writers.setdefault(source, set()).add(name)
    assert writers == {"data": {"ingest"}, "port": {"ingest"}, "journal": {"deliver"}}


def test_the_processes_run_from_one_image(services: dict[str, Any]) -> None:
    # Each with an image of its own, `docker compose run query` would build a new `query`
    # and leave the old `ingest`: two versions over one log. And the name is the project's,
    # or two worktrees would share it.
    images = {services[name]["image"] for name in PROCESSES}
    assert images == {"${COMPOSE_PROJECT_NAME}-runtime"}
    assert [name for name in sorted(PROCESSES) if "build" in services[name]] == ["ingest"]


def test_no_process_runs_an_image_older_than_the_tree(services: dict[str, Any]) -> None:
    # `ingest` builds on every start, not only when there is no image. The others only take
    # that image, as no registry has it, and bring `ingest` up first, which builds it.
    starts = {
        name: (services[name]["pull_policy"], services[name].get("depends_on"))
        for name in PROCESSES
    }
    assert starts == {
        "ingest": ("build", None),
        **dict.fromkeys(PROCESSES - {"ingest"}, ("never", ["ingest"])),
    }


def test_a_signal_reaches_every_process(services: dict[str, Any]) -> None:
    # The kernel ignores a SIGTERM to PID 1 that has no handler for it, as before a process
    # serves: without an init, a stop then waits for the SIGKILL.
    assert {name: service["init"] for name, service in services.items()} == dict.fromkeys(
        services, "true"
    )


def test_a_port_is_published_on_the_loopback_only(services: dict[str, Any]) -> None:
    # A port without an address is open to the host's network, and nothing here asks
    # who is there.
    published = {name: service["ports"] for name, service in services.items() if "ports" in service}
    assert set(published) == {"gateway", "query"}
    assert all(port.startswith("127.0.0.1:") for ports in published.values() for port in ports)
    assert not any("network_mode" in service for service in services.values())


def test_a_bare_up_starts_gregoreo_and_not_the_gates(services: dict[str, Any]) -> None:
    profiles = {name: service.get("profiles") for name, service in services.items()}
    assert profiles == dict.fromkeys(PROCESSES) | {"gates": ["dev"], "dev": ["dev"]}
