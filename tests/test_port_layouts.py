"""bench/port_layouts.py: the bytes per sample of the layouts the port could have had.

The table of ADR 0079. The rows of the port's own frames follow from the page
(gregoreo/facts/docs/port.md) and are worked out here by hand. What protobuf and the
compressors make of the same scrape has no such page: those rows are held to the
record, the compressed ones loosely, as another version may pack a little better.
"""

import json

import pytest

from bench import port_layouts

SERIES = 2_000
HEAD = 8  # of a frame
BLOCK = 8 + 4 + 4  # TIME, COUNT, REPLICA
SAMPLE = 8 + 4  # VALUE, and the series' id

ROWS = {
    "labels_with_every_sample",
    "rows",
    "blocks_of_1_time",
    "blocks_of_20_times",
    "blocks_of_200_times",
    "blocks_of_2000_times",
    "blocks_of_1_time_zstd",
    "protobuf",
    "protobuf_snappy",
}


def test_the_scrape_is_said_with_the_figures() -> None:
    result = port_layouts.measure()
    assert set(result) == {"series", "labels", "label_bytes_per_series", "bytes_per_sample"}
    labels = port_layouts.series_labels(SERIES)
    assert len(set(labels)) == SERIES
    assert {len(pairs) for pairs in labels} == {8}
    # As LABELS on the page: COUNT, then each name and value with its LENGTH.
    size = sum(4 + sum(2 + len(n) + 2 + len(v) for n, v in pairs) for pairs in labels)
    assert (result["series"], result["labels"]) == (SERIES, 8)
    assert result["label_bytes_per_series"] == pytest.approx(size / SERIES, rel=0.0005)
    assert round(result["label_bytes_per_series"]) == 158
    assert set(result["bytes_per_sample"]) == ROWS


@pytest.mark.parametrize("times", [1, 20, 200, 2_000])
def test_a_block_costs_its_head_and_twelve_bytes_a_sample(times: int) -> None:
    each = SERIES // times
    padding = 4 * (each % 2)
    size = HEAD + times * (BLOCK + each * SAMPLE + padding)
    name = f"blocks_of_{times}_time{'s' if times > 1 else ''}"
    figure = port_layouts.measure()["bytes_per_sample"][name]
    assert figure == pytest.approx(size / SERIES, rel=0.0005)


def test_labels_with_every_sample_cost_their_bytes_each_time() -> None:
    figures = port_layouts.measure()
    # Then COUNT, TIME and VALUE. More than one frame, as 256 KiB do not hold them all:
    # their heads and padding are a hundredth of a byte per sample.
    size = figures["label_bytes_per_series"] + 4 + 8 + 8
    assert figures["bytes_per_sample"]["labels_with_every_sample"] == pytest.approx(size, abs=0.1)
    assert figures["bytes_per_sample"]["rows"] == 4 + 8 + 8  # id, time and value


def test_the_figures_are_those_of_the_record() -> None:
    figures = port_layouts.measure()["bytes_per_sample"]
    assert round(figures["labels_with_every_sample"]) == 178
    assert figures["protobuf"] == pytest.approx(191, abs=1)
    assert figures["protobuf_snappy"] == pytest.approx(18, rel=0.1)
    assert figures["blocks_of_1_time_zstd"] == pytest.approx(3.8, rel=0.1)


def test_main_prints_the_figures_as_json(capsys: pytest.CaptureFixture[str]) -> None:
    port_layouts.main()
    assert capsys.readouterr().out == json.dumps(port_layouts.measure(), indent=2) + "\n"
