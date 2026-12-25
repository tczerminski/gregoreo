"""The whole body of a 400, for each kind of refusal, in both formats: the text and remote write.

A sender's log shows these words, so giving a refusal a type must leave every byte of
them. One request each to a gateway before a real store, with a sample before it where
the refusal needs one. The words are `ingest`'s, but for what no frame can carry, which
the gateway refuses itself.
"""

import struct
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import pytest

from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.scraping import ScrapersConfig
from gregoreo.gateway.adapters.http.remote_write import TimeSeries
from gregoreo.ingest.application.config import Retention
from tests.gateway_peers import Served
from tests.gateway_serving import Front
from tests.medium_tools import files
from tests.port_client import socket_directory
from tests.port_serving import AT, written
from tests.rw_reference import encode_write_request

type Pairs = tuple[tuple[str, str], ...]

M: Pairs = (("__name__", "m"),)
SCRAPER: Pairs = (("gregoreo_cluster", "eu"), ("__replica__", "a"))
OLDEST, NEWEST = AT - 10_000, AT + 100  # with the retention below


def _pack_error(layout: str, *values: float) -> str:
    """What `struct` says of values its fields cannot hold: its words are Python's, and
    so may differ between versions."""
    with pytest.raises(struct.error) as caught:
        struct.pack(layout, *values)
    return str(caught.value)


@dataclass(frozen=True)
class Case:
    name: str
    pairs: Pairs
    time: int
    reason: str  # after "sample 0: "
    held: tuple[int, float] | None = None  # a sample of the series, written before
    retention: Retention | None = None
    check_names: int = 0  # bytes in the name of each of three checks the sample fires


BOUNDS = Retention(ttl_ms=10_000, future_margin_ms=100)
OVER_A_STRING = "a label name or value of 65536 bytes, over 65535"
LARGE = M + tuple((f"l{i:03}".ljust(255, "n"), "v" * 255) for i in range(130))
CASES = [
    Case("out-of-order", M, 500, "series 1: sample at 500 is not after 600", held=(600, 1.0)),
    Case(
        "another-value",
        M,
        600,
        "series 1: sample at 600 is 2.0, but 1.0 is already written there",
        held=(600, 1.0),
    ),
    Case(
        "too-old",
        M,
        OLDEST - 1,
        f"sample at {OLDEST - 1} is older than {OLDEST}",
        retention=BOUNDS,
    ),
    Case(
        "too-far-ahead",
        M,
        NEWEST + 1,
        f"sample at {NEWEST + 1} is after {NEWEST}",
        retention=BOUNDS,
    ),
    Case("replica-alone", M + SCRAPER[1:], 500, "replica label without a cluster label"),
    Case("cluster-alone", M + SCRAPER[:1], 500, "cluster label without a replica label"),
    # An empty label is no label, so it names no replica.
    Case(
        "cluster-and-an-empty-replica",
        (*M, *SCRAPER[:1], ("__replica__", "")),
        500,
        "cluster label without a replica label",
    ),
    Case("too-many-labels", M + tuple((f"l{i}", "v") for i in range(255)), 500, "too many labels"),
    Case("name-too-long", (*M, ("n" * 256, "v")), 500, f"label too long: '{'n' * 256}'"),
    Case("value-too-long", (*M, ("a", "v" * 256)), 500, f"label too long: '{'v' * 256}'"),
    Case(
        "below-0",
        M,
        -1,
        f"sample can't be encoded: {_pack_error('<QQd', 1, -1, 2.0)}",
    ),
    Case(
        "below-0-electing",
        M + SCRAPER,
        -1,
        f"leader change can't be encoded: {_pack_error('<QB', -1, 0)}",
    ),
    Case("labels-too-large", LARGE, 500, "WAL - one sample's events exceed a record"),
    Case(
        "decisions-too-large",
        M,
        500,
        "WAL - one sample's events exceed a record",
        check_names=13_000,
        held=(400, 0.0),
    ),
    Case(
        # The sample's 25 bytes, two checks' two entries (45 + n and 37 + n bytes) and
        # the third's first: decision_codec.py's layouts, with n = 13,200.
        "decisions-too-far-back",
        M,
        500,
        f"BACK {25 + 2 * (45 + 37 + 2 * 13_200) + 45 + 13_200} is outside 1..65535",
        check_names=13_200,
        held=(400, 0.0),
    ),
    Case(
        "replica-over-a-string",
        M + SCRAPER[:1] + (("__replica__", "r" * 65_536),),
        500,
        OVER_A_STRING,
    ),
    # An electing sample's unit starts with the leader change, which holds the time, the
    # cluster and the replica. The labels are judged first all the same (the port's page),
    # so each of these says what a sample that elects nobody is told for the same fault. A
    # string that no frame can carry is refused before all of them, by the gateway.
    Case(
        "value-too-long-and-below-0-electing",
        (*M, ("a", "v" * 256), *SCRAPER),
        -1,
        f"label too long: '{'v' * 256}'",
    ),
    Case(
        "too-many-labels-and-below-0-electing",
        M + tuple((f"l{i}", "v") for i in range(255)) + SCRAPER,
        -1,
        "too many labels",
    ),
    Case(
        "cluster-over-a-string",
        (*M, ("gregoreo_cluster", "c" * 65_536), *SCRAPER[1:]),
        500,
        OVER_A_STRING,
    ),
    Case(
        "value-too-long-and-replica-over-a-string",
        (*M, ("a", "v" * 256), *SCRAPER[:1], ("__replica__", "r" * 65_536)),
        500,
        OVER_A_STRING,
    ),
]


@pytest.fixture
def path() -> Iterator[Path]:
    with socket_directory() as directory:
        yield directory / "port"


def _sent(path: Path, case: Case, way: str) -> tuple[int, str]:
    """The answer to one request with the case's sample, value 2.0; the medium holds
    what it held before."""

    checks = [Check(c * case.check_names, {}, 0.0) for c in "abc"] if case.check_names else []
    with (
        Served(
            path, projections=checks, retention=case.retention, scrapers=ScrapersConfig()
        ) as served,
        Front(served.gateway) as front,
    ):
        if case.held is not None:
            served.store.append(dict(case.pairs), *case.held)
        before = files(served.medium)
        if way == "text":
            labels = ",".join(f'{name}="{value}"' for name, value in case.pairs)
            answer = front.text(f"{{{labels}}} 2.0 {case.time}\n")
        else:
            series = TimeSeries(case.pairs, ((case.time, 2.0),), 0)
            answer = front.write(encode_write_request([series]))
        assert files(served.medium) == before
    return answer


@pytest.mark.parametrize("way", ["text", "remote-write"])
@pytest.mark.parametrize("case", CASES, ids=lambda case: case.name)
def test_a_refused_sample_is_a_400_with_its_reason(path: Path, case: Case, way: str) -> None:
    if way == "text" and case.time < 0:
        said = f"line 1: bad timestamp '{case.time}'"  # the text format has none below 0
    else:
        said = f"sample 0: {case.reason[:256]}"  # `ingest` cuts a text to 256 bytes
    assert _sent(path, case, way) == (400, f"{said}\n")


@pytest.mark.parametrize("way", ["text", "remote-write"])
@pytest.mark.parametrize(
    ("pairs", "reason"),
    [
        ((*M, ("a", "1"), ("a", "2")), "duplicate label name 'a'"),
        ((("a", "1"),), "no __name__ label"),
    ],
    ids=["name-twice", "no-metric-name"],
)
def test_refused_labels_are_a_400_with_their_reason(
    path: Path, pairs: Pairs, reason: str, way: str
) -> None:
    case = Case("labels", pairs, 500, reason)
    assert _sent(path, case, way) == (400, f"sample 0: {reason}\n")


@pytest.mark.parametrize("way", ["text", "remote-write"])
def test_a_sample_of_a_replica_that_does_not_lead_is_a_204(path: Path, way: str) -> None:
    # It is left out by design, so its sender must not count it as failed.
    def sent(replica: str, time: int) -> tuple[int, str]:
        pairs = (*M, *SCRAPER[:1], ("__replica__", replica))
        if way == "text":
            labels = ",".join(f'{name}="{value}"' for name, value in pairs)
            return front.text(f"{{{labels}}} 1 {time}\n")
        return front.write(encode_write_request([TimeSeries(pairs, ((time, 1.0),), 0)]))

    with Served(path, scrapers=ScrapersConfig()) as served, Front(served.gateway) as front:
        assert [sent("a", 1), sent("b", 2)] == [(204, "")] * 2
        assert [time for _, time, _ in written(served.store)] == [1]
