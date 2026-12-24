"""The whole body of a 400, for each kind of refusal, on both ways in over HTTP.

A sender's log shows these words, so giving a refusal a type must leave every byte of
them. One request each to a real server, over a real store, with a sample before it
where the refusal needs one.
"""

import http.client
import struct
from dataclasses import dataclass

import pytest

from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.scraping import ScrapersConfig
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.ingest.adapters.remote_write.http_ingest import PATH, WRITE_PATH
from gregoreo.ingest.adapters.remote_write.remote_write import TimeSeries
from gregoreo.ingest.application.config import Retention
from tests.medium_tools import files
from tests.rw_reference import encode_write_request
from tests.serving import WAIT, serving_store, woken_and_stopped
from tests.stores import open_test_store

type Pairs = tuple[tuple[str, str], ...]

M: Pairs = (("__name__", "m"),)
SCRAPER: Pairs = (("gregoreo_cluster", "eu"), ("__replica__", "a"))
NOW = 100_000  # with the retention below: from 90,000 to 100,100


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
    Case("too-old", M, 89_999, "sample at 89999 is older than 90000", retention=BOUNDS),
    Case(
        "too-far-ahead",
        M,
        100_101,
        "sample at 100101 is after 100100",
        retention=BOUNDS,
    ),
    Case("replica-alone", M + SCRAPER[1:], 500, "replica label without a cluster label"),
    Case("cluster-alone", M + SCRAPER[:1], 500, "cluster label without a replica label"),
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
        f"string too long for the log: '{'r' * 40}'...",
    ),
    # An electing sample's unit starts with the leader change, which holds the time, the
    # cluster and the replica. The labels are judged first all the same (the port's page),
    # so each of these says what a sample that elects nobody is told for the same fault.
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
        f"label too long: '{'c' * 65_536}'",
    ),
    Case(
        "value-too-long-and-replica-over-a-string",
        (*M, ("a", "v" * 256), *SCRAPER[:1], ("__replica__", "r" * 65_536)),
        500,
        f"label too long: '{'v' * 256}'",
    ),
]


def _sent(case: Case, way: str) -> tuple[int, str]:
    """The answer to one request with the case's sample, value 2.0; the medium holds
    what it held before."""

    def _request() -> tuple[str, bytes, dict[str, str]]:
        if way == "text":
            labels = ",".join(f'{name}="{value}"' for name, value in case.pairs)
            return PATH, f"{{{labels}}} 2.0 {case.time}\n".encode(), {}
        series = TimeSeries(case.pairs, ((case.time, 2.0),), 0)
        headers = {"Content-Type": "application/x-protobuf", "Content-Encoding": "snappy"}
        return WRITE_PATH, encode_write_request([series]), headers

    medium = MemoryMedium()
    checks = [Check(c * case.check_names, {}, 0.0) for c in "abc"] if case.check_names else []
    store = open_test_store(
        medium,
        checks,
        clock=lambda: NOW,
        retention=case.retention,
        scrapers=ScrapersConfig(),
    )
    if case.held is not None:
        store.append(dict(case.pairs), *case.held)
    before = files(medium)
    path, body, headers = _request()
    with serving_store(store) as (url, server, _):
        client = http.client.HTTPConnection(url.removeprefix("http://"), timeout=WAIT)
        client.request("POST", path, body, headers)
        answer = client.getresponse()
        status, said = answer.status, answer.read().decode()
        client.close()
        assert files(medium) == before
        woken_and_stopped(server)
    return status, said


@pytest.mark.parametrize("way", ["text", "remote-write"])
@pytest.mark.parametrize("case", CASES, ids=lambda case: case.name)
def test_a_refused_sample_is_a_400_with_its_reason(case: Case, way: str) -> None:
    assert _sent(case, way) == (400, f"sample 0: {case.reason}\n")


@pytest.mark.parametrize(
    ("pairs", "reason"),
    [
        ((*M, ("a", "1"), ("a", "2")), "duplicate label name 'a'"),
        ((("a", "1"),), "no __name__ label"),
    ],
    ids=["name-twice", "no-metric-name"],
)
def test_refused_labels_are_a_400_with_their_reason(pairs: Pairs, reason: str) -> None:
    case = Case("labels", pairs, 500, reason)
    head = "{" + ",".join(f'{name}="{value}"' for name, value in pairs) + "}"
    assert _sent(case, "text") == (400, f"line 1: {reason}: {head!r}\n")
    assert _sent(case, "remote-write") == (400, f"series 0: {reason}\n")
