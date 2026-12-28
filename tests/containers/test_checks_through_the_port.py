"""Checks defined, replaced and removed through the port while real senders write (docs/adr/0024).

A Prometheus and a vmagent each scrape a target of their own and send what they scraped to the
gateway, which is one client of the port. The command `gregoreo checks` is another, a process of
its own with nothing but the socket and the audit on the disk. What is held to account is the log read back: no sample is lost or refused because of a bundle, and
each alert is what the definition in force at its sample says.
"""

import contextlib
import dataclasses
import json
import os
import re
import subprocess
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest

from gregoreo.facts.domain.checks import Alert
from gregoreo.facts.domain.checks.decisions import AlertChanged
from gregoreo.facts.domain.checks.definition import CheckDefined, CheckRemoved
from tests.containers.conftest import (
    Gregoreo,
    Sender,
    WALContents,
    assert_acked_are_in_the_wal,
    assert_counter_has_no_gap_and_no_repeat,
    assert_one_definition_per_series,
    eventually,
    prometheus_config,
)
from tests.containers.targets import COUNTER, GAUGE, MetricsTarget
from tests.ingest_process import GREGOREO, ROOT

pytestmark = pytest.mark.containers

CHECK = "high"
TURNS = 4


def _above(threshold: float) -> bytes:
    """One alert for each target."""
    return (
        f'{{"debounce":null,"independent_by":["instance"],"matcher":{{"__name__":"{GAUGE}"}},'
        f'"max_gap":null,"name":"{CHECK}","resolve_debounce":null,"semantics":1,'
        f'"threshold":{threshold},"type":"threshold"}}'
    ).encode()


def _ran(gregoreo: Gregoreo, *arguments: object) -> tuple[int, str, str]:
    """`gregoreo checks` with these arguments: its exit code, and what it printed."""
    where = ["--data", gregoreo.data, "--socket", gregoreo.gateway.path]
    ran = subprocess.run(
        [*GREGOREO, "checks", *map(str, (*where, *arguments))],
        cwd=ROOT,
        env={**os.environ, "PYTHONPATH": str(ROOT)},
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    return ran.returncode, ran.stdout, ran.stderr


def _expected(contents: WALContents) -> list[tuple[str, str, bool]]:
    """The alerts that open and resolve, by the rule in words: each version of the check goes
    by the samples between its definition and the fact that ends it, and a target's alert is
    open while its newest one of those is above the threshold. The version, the target, and
    whether it opens, by rising LSN."""
    ends = {
        r.lsn: r.event for r in contents.events if isinstance(r.event, CheckDefined | CheckRemoved)
    }
    version, threshold, firing = "", 0.0, set[str]()
    found: list[tuple[str, str, bool]] = []
    for lsn in sorted([*ends, *contents.sample_at]):
        if (fact := ends.get(lsn)) is not None:
            if fact.check == CHECK:
                version, firing = "", set()
                if isinstance(fact, CheckDefined):
                    [(version, threshold)] = [
                        (fact.version, t) for t in (90.0, 99.0) if fact.definition == _above(t)
                    ]
            continue
        labels, _, value = contents.sample_at[lsn]
        target = dict(labels)["instance"]
        if (
            version
            and dict(labels)["__name__"] == GAUGE
            and (value > threshold) != (target in firing)
        ):
            (firing.add if value > threshold else firing.discard)(target)
            found.append((version, target, target in firing))
    return found


@pytest.fixture
def other_target() -> Iterator[MetricsTarget]:
    with contextlib.closing(MetricsTarget()) as target:
        yield target


def test_checks_change_while_prometheus_and_vmagent_send(
    gregoreo_server: Callable[..., Gregoreo],
    tmp_path: Path,
    metrics_target: MetricsTarget,
    other_target: MetricsTarget,
    prometheus: Callable[[str], Sender],
    vmagent: Callable[..., Sender],
) -> None:
    targets = metrics_target, other_target
    for target in targets:
        target.gauge = 95.0
    gregoreo = gregoreo_server()
    scraper = prometheus(prometheus_config(metrics_target, gregoreo))
    agent = vmagent(other_target, gregoreo, "-remoteWrite.queues=1")

    def scraped(more: int = 2) -> None:
        """Both targets were scraped `more` times from now on, and all of it is acknowledged."""
        wanted = {f"{gregoreo.host_alias}:{t.port}": t.scrapes + more for t in targets}
        for instance, count in wanted.items():
            eventually(
                lambda: any(
                    labels["instance"] == instance and value >= count  # noqa: B023 (awaited here)
                    for labels, _, value in gregoreo.acked(COUNTER)
                ),
                what=f"scrape {count} of {instance}",
            )

    def fired(version: str) -> int:
        return len(
            [
                one
                for one in gregoreo.receiver.sent
                if one.version == version and getattr(one, "to_state", None) is Alert.State.FIRING
            ]
        )

    lsns: list[int] = []

    def defined(threshold: float) -> str:
        """`high` with this threshold in force: the version."""
        check = {"type": "threshold", "name": CHECK, "threshold": threshold}
        check |= {"matcher": {"__name__": GAUGE}, "independent_by": ["instance"]}
        file = tmp_path / f"{CHECK}.json"
        file.write_text(json.dumps(check))
        version = CheckDefined.of(_above(threshold), 0).version
        code, out, err = _ran(gregoreo, "define", file)
        assert (code, err) == (0, "")
        took(out)
        # And once more, as a person does who lost the answer.
        again = f"unchanged {CHECK}@{version} at LSN {lsns[-1]}\n"
        assert _ran(gregoreo, "define", file) == (0, again, "")
        return version

    def removed() -> None:
        code, out, err = _ran(gregoreo, "remove", CHECK)
        assert (code, err) == (0, "")
        took(out)
        code, out, err = _ran(gregoreo, "remove", CHECK)
        assert (code, out) == (65, "")
        assert err.startswith(f"{CHECK}: no check of this name is in force\n")

    def took(said: str) -> None:
        found = re.search(r" at LSN (\d+)[,\n]", said)
        assert found is not None, said
        lsns.append(int(found[1]))

    scraped()
    for _ in range(TURNS):
        for target in targets:
            target.gauge = 95.0
        before = fired(CheckDefined.of(_above(90.0), 0).version)
        low = defined(90.0)
        eventually(lambda: fired(low) == before + 2, what="both over 90")  # noqa: B023
        high = defined(99.0)
        scraped()  # 95 is not over it: nobody is told of more
        before = fired(high)
        for target in targets:
            target.gauge = 100.0
        eventually(lambda: fired(high) == before + 2, what="both over 99")  # noqa: B023
        removed()
        scraped()
    assert {request.status for request in gregoreo.requests} == {204}
    assert [batch.rejected for batch in gregoreo.batches if batch.rejected] == []
    assert scraper.metric("prometheus_remote_storage_samples_failed_total") == 0
    assert agent.metric("vmagent_remotewrite_packets_dropped_total") == 0

    contents = gregoreo.read_back()
    assert_one_definition_per_series(contents)
    assert assert_acked_are_in_the_wal(gregoreo, contents) > 0
    for target in targets:
        instance = f"{gregoreo.host_alias}:{target.port}"
        its = {k: v for k, v in contents.samples.items() if dict(k)["instance"] == instance}
        values = assert_counter_has_no_gap_and_no_repeat(
            dataclasses.replace(contents, samples=its), COUNTER
        )
        assert len(values) >= 2 * TURNS
    changed = [
        (entry.lsn, type(entry.event))
        for entry in contents.events
        if isinstance(entry.event, CheckDefined | CheckRemoved) and entry.event.check == CHECK
    ]
    assert changed == list(
        zip(lsns, [CheckDefined, CheckDefined, CheckRemoved] * TURNS, strict=True)
    )
    decided = [
        (one.version, dict(one.group.pairs)["instance"], one.to_state is Alert.State.FIRING)
        for one in contents.of(AlertChanged)
        if one.check == CHECK
    ]
    assert decided == _expected(contents)
    assert len([one for one in decided if one[2]]) >= 4 * TURNS
    assert contents.segments > 1
