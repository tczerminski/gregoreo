"""What compose.yaml lets each container do (docs/adr/0081), read from the file.

tests/containers/test_compose_up.py starts the services, and could not tell a mount that
is writable for no reason, or a port open to the network, from the right ones.
"""

import re
from pathlib import Path
from typing import Any

import pytest

from gregoreo.deliver.compose import ACKNOWLEDGEMENT_TIMEOUT
from tests.checks_tool import Tool, never, port_over
from tests.test_ci_partition import parse

UP = {"type": "threshold", "name": "up", "matcher": {"__name__": "up"}, "threshold": 0.5}
COMPOSE = Path(__file__).resolve().parent.parent / "compose.yaml"
PROCESSES = {"ingest", "gateway", "query", "deliver"}
DEFINE = "define"
"""The command that a person runs: no process, and started by no `up`."""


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
    for name in (*PROCESSES, DEFINE):
        for mount in services[name]["volumes"]:
            source, _, *mode = mount.split(":")
            if mode != ["ro"]:
                writers.setdefault(source, set()).add(name)
    assert writers == {"data": {"ingest"}, "port": {"ingest"}, "journal": {"deliver"}}


def test_who_mounts_the_socket_s_volume_is_told_where_the_socket_is(
    services: dict[str, Any],
) -> None:
    # The gateway and `deliver` connect to the socket that `ingest` made. A path that is not
    # there is no error of theirs, but an `ingest` that is away, for ever.
    sockets, mounts = {}, {}
    for name in PROCESSES:
        command = services[name]["command"]
        if "--socket" in command:
            sockets[name] = command[command.index("--socket") + 1]
        for mount in services[name]["volumes"]:
            source, target, *_ = mount.split(":")
            if source == "port":
                mounts[name] = f"{target}/port"
    assert sockets == dict.fromkeys(["ingest", "gateway", "deliver"], "/run/gregoreo/port")
    assert mounts == sockets


def test_query_reads_the_data_and_no_config(services: dict[str, Any]) -> None:
    # The definitions are in the log. A mount of the config would be a second place to read
    # them from, that an edit moves away from what `ingest` runs.
    assert services["query"]["command"] == ["query", "--data", "/data", "--host", "0.0.0.0"]  # noqa: S104 (in its container; the published port is on the loopback)
    assert services["query"]["volumes"] == ["data:/data:ro"]


def test_deliver_has_the_time_that_a_stop_may_take(services: dict[str, Any]) -> None:
    # With an `ingest` that is silent, two frames of 10 s each. Compose kills after 10 s
    # unless told otherwise, and `deliver` then exits with 137 and not 0.
    grace = re.fullmatch(r"(\d+)s", services["deliver"].get("stop_grace_period", "10s"))
    assert grace is not None
    assert int(grace[1]) > 2 * ACKNOWLEDGEMENT_TIMEOUT


def test_no_process_is_started_again_by_itself(services: dict[str, Any]) -> None:
    # Compose cannot start again after a 70 and leave a 2 and a 65 alone.
    for name in PROCESSES:
        assert not {"restart", "deploy"} & services[name].keys(), name


def test_the_processes_run_from_one_image(services: dict[str, Any]) -> None:
    # Each with an image of its own, `docker compose run query` would build a new `query`
    # and leave the old `ingest`: two versions over one log. And the name is the project's,
    # or two worktrees would share it.
    images = {services[name]["image"] for name in (*PROCESSES, DEFINE)}
    assert images == {"${COMPOSE_PROJECT_NAME}-runtime"}
    assert [name for name in sorted((*PROCESSES, DEFINE)) if "build" in services[name]] == [
        "ingest"
    ]


def test_no_process_runs_an_image_older_than_the_tree(services: dict[str, Any]) -> None:
    # `ingest` builds on every start, not only when there is no image. The others only take
    # that image, as no registry has it, and bring `ingest` up first, which builds it.
    starts = {
        name: (services[name]["pull_policy"], services[name].get("depends_on"))
        for name in (*PROCESSES, DEFINE)
    }
    assert starts == {
        "ingest": ("build", None),
        **dict.fromkeys({*PROCESSES, DEFINE} - {"ingest"}, ("never", ["ingest"])),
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
    assert profiles == dict.fromkeys(PROCESSES) | {
        "gates": ["dev"],
        "dev": ["dev"],
        DEFINE: ["tools"],
    }


def test_define_is_given_a_verb_and_the_files_of_checks(
    services: dict[str, Any], tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # `docker compose run --rm define define /checks/cpu_high.json`: what is typed after the
    # service's name follows its entrypoint, and the data and the socket are where they are for
    # `ingest`. It is run here with those places made in a directory of the test's. The files of
    # checks have a directory of their own and the config is not there: `ingest` refuses a
    # config with `checks` in it, and shard.json beside them would be taken for a check.
    service = services[DEFINE]
    assert "command" not in service
    assert service["entrypoint"][:4] == ["python", "-m", "gregoreo", "checks"]
    assert sorted(service["volumes"]) == [
        "./checks:/checks:ro",
        "data:/data:ro",
        "port:/run/gregoreo:ro",
    ]
    given = service["entrypoint"][4:]
    assert "/data" in given
    assert "/run/gregoreo/port" in given
    tool = Tool(tmp_path, tmp_path / "data", capsys)
    with port_over(tool.data) as port:
        here = {"/data": tool.data, "/run/gregoreo/port": port.path}
        typed = [here.get(one, one) for one in given]
        file = tool.file("up.json", UP)
        ran = tool.run(*typed, "define", file, clock=port.clock, sleep=never)
        assert (ran.code, ran.err) == (0, [])
        assert tool.run(*typed, "list", clock=never, sleep=never).out == [
            ran.out[0].removeprefix("defined ")
        ]
