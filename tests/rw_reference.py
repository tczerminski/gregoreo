"""A reference encoder for remote write 1.0, built on the official protobuf package.

`encode_write_request(series)` returns the body a Prometheus would POST: a
WriteRequest, snappy-compressed. It is the oracle for the hand-written decoder
(gregoreo/gateway/adapters/http/remote_write.py): it uses `google.protobuf` and
cramjam, so the encoding is not written by the same hands as the decoding.

Why descriptors and not protoc: a generated `_pb2.py` would be a checked-in
build artefact; `descriptor_pb2` builds the same message classes in a few lines
of Python from the field numbers in the spec, with no tool to install.

Imports nothing from pytest. The benchmark has its own copy
(bench/remote_write_client.py: bench/ does not import tests/), pinned to this
one byte for byte by tests/test_stack.py.
"""

from collections.abc import Sequence
from typing import Any, Protocol

import cramjam
from google.protobuf import descriptor_pb2, descriptor_pool, message_factory

from gregoreo.gateway.adapters.http.remote_write import TimeSeries

_F = descriptor_pb2.FieldDescriptorProto


class Series(Protocol):
    """What the encoder reads: the `TimeSeries` of the gateway's decoder, or of `ingest`'s,
    of which the first is a copy (two classes that are never equal)."""

    @property
    def labels(self) -> tuple[tuple[str, str], ...]: ...
    @property
    def samples(self) -> tuple[tuple[int, float], ...]: ...
    @property
    def histograms(self) -> int: ...


def _build_classes() -> dict[str, Any]:
    # Any: the classes are built at run time from the descriptor below, so
    # their fields (`timeseries`, `labels`, ...) exist for no type checker.
    proto = descriptor_pb2.FileDescriptorProto(
        name="rw_reference.proto", package="rwref", syntax="proto3"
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
    message("Exemplar")  # present so exemplars can be sent empty; never decoded
    message("Histogram")  # only counted by the decoder, so no fields are needed
    message("MetricMetadata")
    message(
        "TimeSeries",
        ("labels", 1, _F.TYPE_MESSAGE, ".rwref.Label", True),
        ("samples", 2, _F.TYPE_MESSAGE, ".rwref.Sample", True),
        ("exemplars", 3, _F.TYPE_MESSAGE, ".rwref.Exemplar", True),
        ("histograms", 4, _F.TYPE_MESSAGE, ".rwref.Histogram", True),
    )
    message(
        "WriteRequest",
        ("timeseries", 1, _F.TYPE_MESSAGE, ".rwref.TimeSeries", True),
        ("metadata", 3, _F.TYPE_MESSAGE, ".rwref.MetricMetadata", True),
    )

    pool = descriptor_pool.DescriptorPool()
    pool.Add(proto)
    return {
        name: message_factory.GetMessageClass(pool.FindMessageTypeByName(f"rwref.{name}"))
        for name in ("Label", "Sample", "TimeSeries", "WriteRequest", "Histogram")
    }


_CLASSES = _build_classes()


def encode_write_request(series: Sequence[Series], *, snappy: bool = True) -> bytes:
    """Encode `series` as a WriteRequest; snappy-compressed unless `snappy=False`."""
    request = _CLASSES["WriteRequest"]()
    for item in series:
        out = request.timeseries.add()
        for name, value in item.labels:
            out.labels.append(_CLASSES["Label"](name=name, value=value))
        for timestamp, number in item.samples:
            out.samples.append(_CLASSES["Sample"](value=number, timestamp=timestamp))
        for _ in range(item.histograms):
            out.histograms.append(_CLASSES["Histogram"]())
    body = request.SerializeToString()
    return bytes(cramjam.snappy.compress_raw(body)) if snappy else body


def decode_write_request(body: bytes) -> list[TimeSeries]:
    """The official parser's reading of an un-snappied WriteRequest, as TimeSeries.

    The other direction of the oracle: hand-built bytes (unknown fields,
    fields out of order, a singular field sent twice) go to both decoders,
    and the hand-written one must read them as protobuf does.
    """
    request = _CLASSES["WriteRequest"]()
    request.ParseFromString(body)
    return [
        TimeSeries(
            tuple((label.name, label.value) for label in item.labels),
            tuple((sample.timestamp, sample.value) for sample in item.samples),
            len(item.histograms),
        )
        for item in request.timeseries
    ]
