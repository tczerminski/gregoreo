"""BUNDLE, ACCEPTED and REFUSED as gregoreo/facts/docs/port.md lays them out.

The bytes are put together here field by field, from the page and never by gregoreo's
encoder, so a test can say what a frame must look like, or damage one field and keep the
rest. `meant` reads what the shared vectors say of these three kinds.
"""

import struct
from typing import Any

from gregoreo.facts.domain import bundle, port
from tests.port_deliveries import text

BUNDLE, ACCEPTED, REFUSED = 5, 133, 134  # KIND
CHECK_DEFINED, CHECK_REMOVED = 1, 2  # FACT_KIND

LOG_ID = bytes(range(16))

type Told = tuple[int, int, int, str | bytes]
"""A refusal: PLACE, CODE, LSN, TEXT."""


def defined(definition: str | bytes, *, replaces: int = 0) -> bytes:
    """One report of a BUNDLE, a definition."""
    return struct.pack("<BQ", CHECK_DEFINED, replaces) + text(definition)


def removed(check: str | bytes = "up", *, replaces: int = 500) -> bytes:
    """One report of a BUNDLE, a removal."""
    return struct.pack("<BQ", CHECK_REMOVED, replaces) + text(check)


def bundled(
    *reports: bytes, log_id: bytes = LOG_ID, read_up_to: int = 900, count: int | None = None
) -> bytes:
    """The BODY of a BUNDLE; `count` says something else than the truth if given."""
    said = len(reports) if count is None else count
    return log_id + struct.pack("<QI", read_up_to, said) + b"".join(reports)


def accepted(up_to: int, *lsns: int) -> bytes:
    """The BODY of ACCEPTED."""
    return struct.pack(f"<QI4x{len(lsns)}Q", up_to, len(lsns), *lsns)


def refused(up_to: int, *refusals: Told) -> bytes:
    """The BODY of REFUSED."""
    told = (struct.pack("<IHQ", place, code, lsn) + text(why) for place, code, lsn, why in refusals)
    return struct.pack("<QI", up_to, len(refusals)) + b"".join(told)


def meant(means: dict[str, Any]) -> port.Frame:
    """The frame of these kinds that a vector's `means` describes."""

    def report(told: dict[str, Any]) -> bundle.Bundle.Report:
        kind = bundle.Bundle.FactKind(told["fact_kind"])
        content = told["definition" if kind == CHECK_DEFINED else "check"]
        return bundle.Bundle.Report(kind, told["replaces"], content.encode())

    def refusal(told: dict[str, Any]) -> bundle.BundleRefusal:
        return bundle.BundleRefusal(told["place"], told["code"], told["lsn"], told["text"])

    match means["kind"]:
        case "BUNDLE":
            log_id = bytes.fromhex(means["log_id"])
            return bundle.Bundle(log_id, means["read_up_to"], tuple(map(report, means["reports"])))
        case "ACCEPTED":
            return bundle.Accepted(means["up_to"], tuple(means["lsns"]))
        case _:
            return bundle.Refused(means["up_to"], tuple(map(refusal, means["refused"])))
