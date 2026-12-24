"""The benchmark's remote write sender: a WriteRequest encoder and the headers Prometheus sends.

`python -m bench stack` feeds both stacks through `POST /api/v1/write`, the
path Prometheus and vmagent use in production (ADR 0014, ADR 0033). This
encodes the bodies.

Why a copy of tests/rw_reference.py and not an import of it: bench/ must
not depend on tests/ (the tests are not a library, and a test helper changed
for a test would silently change what the benchmark sends). Options were to
move the encoder here and have the tests import it from bench/, or to keep
two copies pinned to each other. Two copies (this): the reference encoder
stays the tests' oracle, owned by the tests, and
`tests/test_stack.py::test_bench_encoder_matches_the_reference_byte_for_byte`
fails the day they drift.

Built on the official `protobuf` package and cramjam's snappy, not on
gregoreo's own decoder modules: what is measured must not be encoded by the
same hands that decode it. Both packages are in the `bench` and `dev`
dependency groups, never runtime dependencies (gregoreo has none).

Snappy, not zstd: snappy is what Prometheus sends and what every remote
write receiver must read; vmagent v1.116+ sends zstd to receivers that
announce VictoriaMetrics' protocol, and gregoreo reads both (ADR 0033).
One encoding for both stacks keeps the input identical; snappy is the
common denominator.
"""

from email.message import Message
from typing import Any

import cramjam
from google.protobuf import descriptor_pb2, descriptor_pool, message_factory

from gregoreo.gateway.adapters.http.remote_write import TimeSeries

# What Prometheus' remote write 1.0 sends with every request. VictoriaMetrics
# and gregoreo both need Content-Encoding (without it the body is not known
# to be snappy); the version header is what tells a receiver it is 1.0.
HEADERS = {
    "Content-Encoding": "snappy",
    "Content-Type": "application/x-protobuf",
    "User-Agent": "gregoreo-bench",
    "X-Prometheus-Remote-Write-Version": "0.1.0",
}


def received_headers() -> Message:
    """`HEADERS` as a server's handler gets them, for a bench that decodes a body itself."""
    message = Message()
    for name, value in HEADERS.items():
        message[name] = value
    return message


_F = descriptor_pb2.FieldDescriptorProto


def _build_classes() -> dict[str, Any]:
    # Any: protobuf makes these classes at run time, so their fields have no
    # static type.
    proto = descriptor_pb2.FileDescriptorProto(
        name="bench_remote_write.proto", package="benchrw", syntax="proto3"
    )

    def message(name: str, *fields: tuple[str, int, int, str | None, bool]) -> None:
        msg = proto.message_type.add(name=name)
        for field_name, number, type_, type_name, repeated in fields:
            field = msg.field.add(
                name=field_name,
                number=number,
                type=type_,
                label=_F.LABEL_REPEATED if repeated else _F.LABEL_OPTIONAL,
            )
            if type_name:  # an empty type_name on a scalar is refused by the pool
                field.type_name = type_name

    message(
        "Label", ("name", 1, _F.TYPE_STRING, None, False), ("value", 2, _F.TYPE_STRING, None, False)
    )
    message(
        "Sample",
        ("value", 1, _F.TYPE_DOUBLE, None, False),
        ("timestamp", 2, _F.TYPE_INT64, None, False),
    )
    message("Exemplar")
    message("Histogram")
    message("MetricMetadata")
    message(
        "TimeSeries",
        ("labels", 1, _F.TYPE_MESSAGE, ".benchrw.Label", True),
        ("samples", 2, _F.TYPE_MESSAGE, ".benchrw.Sample", True),
        ("exemplars", 3, _F.TYPE_MESSAGE, ".benchrw.Exemplar", True),
        ("histograms", 4, _F.TYPE_MESSAGE, ".benchrw.Histogram", True),
    )
    message(
        "WriteRequest",
        ("timeseries", 1, _F.TYPE_MESSAGE, ".benchrw.TimeSeries", True),
        ("metadata", 3, _F.TYPE_MESSAGE, ".benchrw.MetricMetadata", True),
    )

    # A pool of its own: the default pool is process-wide, and the tests'
    # reference encoder may be loaded in the same process.
    pool = descriptor_pool.DescriptorPool()
    pool.Add(proto)
    return {
        name: message_factory.GetMessageClass(pool.FindMessageTypeByName(f"benchrw.{name}"))
        for name in ("Label", "Sample", "TimeSeries", "WriteRequest", "Histogram")
    }


_CLASSES = _build_classes()


def encode_write_request(series: list[TimeSeries], *, snappy: bool = True) -> bytes:
    """Encode `series` as a WriteRequest; snappy-compressed unless `snappy=False`."""
    request = _CLASSES["WriteRequest"]()
    for item in series:
        out = request.timeseries.add()
        for name, value in item.labels:
            out.labels.append(_CLASSES["Label"](name=name, value=value))
        for timestamp, sample_value in item.samples:
            out.samples.append(_CLASSES["Sample"](value=sample_value, timestamp=timestamp))
        for _ in range(item.histograms):
            out.histograms.append(_CLASSES["Histogram"]())
    body = request.SerializeToString()
    return bytes(cramjam.snappy.compress_raw(body)) if snappy else body
