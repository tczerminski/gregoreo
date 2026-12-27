"""The example of the port's page, played against a real `PortServer`.

The page (gregoreo/facts/docs/port.md) is what a client is written from, and an
example is what its author replays first. So its hex is read from the page itself: the
client's bytes are sent, and `ingest` must answer with the bytes that stand there. They
stand here a second time, worked out by hand from the page's tables, so that the page
and the server cannot change together unseen.
"""

import json
import re
from collections.abc import Iterator
from pathlib import Path

import pytest

from tests.port_client import socket_directory
from tests.port_serving import Loop, port_store, received, written

ROOT = Path(__file__).resolve().parent.parent
PAGE = ROOT / "gregoreo" / "facts" / "docs" / "port.md"
VECTORS = Path(__file__).parent / "vectors" / "port"

# Nothing is owed: 8 bytes of head, COUNT, OLDEST. Then the acknowledgement. Its text has
# 41 bytes (0x29), so its LENGTH is 16 + 8 for the series + 8 and 41 for the refusal: 73
# (0x49), and 7 bytes of padding follow.
ANSWER = bytes.fromhex(
    "10000000 84 000000  0000000000000000 0000000000000000"
    "49000000 80 000000  0200000000000000 01000000 01000000"
    "01000000 00000000"  # id 1, no replica
    "02000000 0700 2900"  # place 2, out of order, the text's length
    + b"series 1: sample at 500 is not after 1000".hex()
    + "00" * 7
)
# 1.0 at time 2000 for series 1, and four zeros after an odd block.
BY_ID = bytes.fromhex(
    "20000000 01 000000  d007000000000000 01000000 00000000 000000000000f03f 01000000 00000000"
)
SETTLED = bytes.fromhex("10000000 80 000000  0300000000000000 00000000 00000000")


@pytest.fixture
def path() -> Iterator[Path]:
    with socket_directory() as directory:
        yield directory / "port"


def _blocks(heading: str = "## Example") -> list[bytes]:
    """The bytes of each block of a section: on a line, the pairs of hex digits up to
    the two spaces before what they mean."""
    _, _, section = PAGE.read_text(encoding="utf-8").partition(f"\n{heading}\n")
    section = re.split(r"^##", section, maxsplit=1, flags=re.MULTILINE)[0]
    found = []
    for block in re.findall(r"^```text\n(.*?)^```$", section, re.DOTALL | re.MULTILINE):
        lines = [line for line in block.splitlines() if line]
        pairs = [re.match(r"(?:[0-9a-f]{2} )*[0-9a-f]{2}(?=  |$)", line) for line in lines]
        assert all(pairs), f"a line that does not start with bytes in: {block}"
        found.append(bytes.fromhex("".join(pair[0] for pair in pairs if pair)))
    return found


def test_the_example_is_what_ingest_answers(path: Path) -> None:
    opening, by_labels, answer, by_id = _blocks()
    # Its times are small: a store without retention, as nothing is too old for one.
    with port_store() as store, Loop(store, path) as loop:
        client = loop.raw(opening + by_labels)
        loop.settle()
        assert received(client)[0].hex(" ") == answer.hex(" ")
        client.sendall(by_id)
        loop.settle()
        assert received(client) == (SETTLED, False)
        assert [(time, value) for _, time, value in written(store)] == [(1000, 1.0), (2000, 1.0)]


def test_the_example_is_what_the_tables_say() -> None:
    _, _, answer, by_id = _blocks()
    assert answer.hex(" ") == ANSWER.hex(" ")
    assert by_id.hex(" ") == BY_ID.hex(" ")


def test_a_vector_that_claims_to_be_the_example_is() -> None:
    example = b"".join(_blocks())
    vectors = sorted(VECTORS.glob("example_*.json"))
    assert len(vectors) == 3  # the opening, the samples by labels, nothing owed
    for file in vectors:
        assert bytes.fromhex(json.loads(file.read_text(encoding="utf-8"))["bytes"]) in example


@pytest.mark.parametrize(
    ("heading", "names"),
    [
        ("### BUNDLE (5)", ["bundle_a_check_defined", "bundle_a_check_removed"]),
        ("### ACCEPTED (133)", ["accepted_one_report", "accepted_no_reports"]),
        ("### REFUSED (134)", ["refused_another_definition_in_force"]),
    ],
)
def test_the_frames_drawn_on_the_page_are_vectors(heading: str, names: list[str]) -> None:
    # The page's own examples, written out by hand twice: there and in the vectors.
    files = [VECTORS / f"{name}.json" for name in names]
    vectors = [json.loads(file.read_text(encoding="utf-8"))["bytes"] for file in files]
    assert [block.hex(" ") for block in _blocks(heading)] == vectors


def test_the_page_plans_no_kind_that_ingest_takes() -> None:
    # A client is written from the page: "planned" on a kind that works keeps one from
    # being written, and one missing there is known to this implementation only.
    page = PAGE.read_text(encoding="utf-8")
    table = re.findall(
        r"^\| (\d+) \| ([A-Z_]+)([^|]*) \| (client|`ingest`) \|$", page, re.MULTILINE
    )
    assert [
        (int(kind), name, more) for kind, name, more, sender in table if sender == "client"
    ] == [
        (1, "SAMPLES", ""),
        (2, "DELIVERED", ""),
        (3, "DELIVERY_FAILED", ""),
        (4, "LABELLED_SAMPLES", ""),
        (5, "BUNDLE", ""),
    ]
    assert [(int(kind), name) for kind, name, _, sender in table if sender != "client"] == [
        (128, "ACKNOWLEDGED"),
        (129, "STREAM_ENDED"),
        (130, "PROBLEM_OPEN"),
        (131, "PROBLEM_CLOSED"),
        (132, "OWED"),
        (133, "ACCEPTED"),
        (134, "REFUSED"),
    ]
    headings = re.findall(r"^### ([A-Z_]+ \(\d+\).*)$", page, re.MULTILINE)
    assert {"DELIVERED (2)", "DELIVERY_FAILED (3)"} <= set(headings)
    assert {"BUNDLE (5)", "ACCEPTED (133)", "REFUSED (134)"} <= set(headings)


def test_the_page_gives_the_codes_of_a_delivery_and_no_promise_against_them() -> None:
    page = PAGE.read_text(encoding="utf-8")
    # The table of ACKNOWLEDGED: that of REFUSED has some of its codes and no kinds.
    _, _, rows = page.partition("\n| Code | Refusal | Kinds |\n")
    table, _, _ = rows.partition("\n\n")
    kinds = dict(re.findall(r"^\| (\d+) \| [^|]+ \| ([^|]+) \|$", table, re.MULTILINE))
    assert kinds["12"] == "both kinds of samples, DELIVERED, DELIVERY_FAILED"
    assert kinds["13"] == "DELIVERED, DELIVERY_FAILED"
    assert "never refused for its size" not in " ".join(page.split())


def test_the_page_gives_the_bounds_of_a_bundle() -> None:
    # A client refuses by itself what is over a bound, so it has them from here alone.
    # tests/test_port_bundle_frames.py holds the codec to the same numbers.
    page = PAGE.read_text(encoding="utf-8")
    _, _, section = page.partition("\n### BUNDLE (5)\n")
    assert "| COUNT | `u32` | 0 to 4,096 |" in section
    kinds = re.findall(
        r"^\| (\d+) \| (CHECK_\w+) \| [^|]+ \| ([\d,]+) bytes \|$", section, re.MULTILINE
    )
    assert kinds == [("1", "CHECK_DEFINED", "16,384"), ("2", "CHECK_REMOVED", "255")]
    # 12 bytes, then 16 for each refusal, and the 100 texts there can be.
    assert 12 + 4_096 * 16 + 100 * 256 == 91_148
    assert "with every one of 4,096 reports refused the body has 91,148 bytes" in " ".join(
        section.split()
    )
