"""The bytes per sample of each layout ADR 0079 weighs for the ingest port.

`python -m bench.port_layouts`

One sample for each of 2,000 series of 8 labels, as the frames of `port_codec.encode`,
heads included, and as remote write. The labels are made up here, shaped like
node_exporter's: they decide the figures of the layouts that carry labels. No clock is
read, so the figures hold on any machine; those after compression, for one version of
the library.
"""

import json
import struct
from compression import zstd
from typing import Any

import cramjam

from bench.remote_write_client import encode_write_request
from gregoreo.facts.domain.port import Block, LabelledSamples, LabelledSeries, Samples
from gregoreo.facts.infrastructure.port_codec import encode
from gregoreo.ingest.adapters.remote_write.remote_write import TimeSeries

SERIES = 2_000
TIME = 1_800_000_000_000


def series_labels(n: int) -> list[tuple[tuple[str, str], ...]]:
    """`n` series of 8 labels: 50 metric names per host, a `cpu` label among 8 values."""
    return [
        (
            ("__name__", f"node_metric_{i % 50}_total"),
            ("instance", f"host-{i // 50}.example:9100"),
            ("job", "node"),
            ("cpu", str(i % 8)),
            ("mode", "idle"),
            ("datacenter", "eu-central-1"),
            ("env", "production"),
            ("team", "platform"),
        )
        for i in range(n)
    ]


def measure() -> dict[str, Any]:
    """The scrape, and the bytes per sample of each layout."""
    labels = series_labels(SERIES)
    values = [i * 1.1 for i in range(SERIES)]

    def labelled(of: range) -> bytes:
        series = (LabelledSeries(labels[i], ((TIME, values[i]),)) for i in of)
        return encode(LabelledSamples(tuple(series)))

    def blocks(times: int) -> bytes:
        """The samples shared out evenly between `times` blocks, each of its own time."""
        per = SERIES // times
        starts = range(0, SERIES, per)
        return encode(
            Samples(
                tuple(
                    Block(TIME + start, 0, values[start : start + per], range(start, start + per))
                    for start in starts
                )
            )
        )

    half = SERIES // 2  # with labels the scrape is over one frame's bound
    with_labels = labelled(range(half)) + labelled(range(half, SERIES))
    # What the labels take in a frame: a count per series, two lengths per label, the text.
    label_bytes = sum(4 + sum(4 + len(name) + len(value) for name, value in of) for of in labels)
    snappy = encode_write_request(
        [TimeSeries(labels[i], ((TIME, values[i]),), 0) for i in range(SERIES)]
    )
    sizes = {
        "labels_with_every_sample": len(with_labels),
        "rows": SERIES * struct.calcsize("<Iqd"),  # id, time, value: computed, no such frame
        "blocks_of_1_time": len(blocks(1)),
        **{f"blocks_of_{times}_times": len(blocks(times)) for times in (20, 200, SERIES)},
        "blocks_of_1_time_zstd": len(zstd.compress(blocks(1))),
        "protobuf": len(bytes(cramjam.snappy.decompress_raw(snappy))),
        "protobuf_snappy": len(snappy),
    }

    def each(size: int) -> float:
        return float(f"{size / SERIES:.4g}")

    return {
        "series": SERIES,
        "labels": len(labels[0]),
        "label_bytes_per_series": each(label_bytes),
        "bytes_per_sample": {name: each(size) for name, size in sizes.items()},
    }


def main() -> None:
    print(json.dumps(measure(), indent=2))


if __name__ == "__main__":
    main()
