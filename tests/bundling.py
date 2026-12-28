"""Bundles reported to a store by a client that has read all of its log."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

import pytest

from gregoreo.facts.domain.audit import CheckDefinedEntry, CheckRemovedEntry
from gregoreo.facts.domain.bundle import Accepted, Bundle, BundleRefusal
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest.application import TimeSeriesStore, bundles
from tests.bundle_bytes import Told
from tests.definitions_kept import records
from tests.given_checks import File, definitions_of
from tests.port_client import PortClient
from tests.reported_kinds import define, remove
from tests.stores import audit_writes, log_of, report_what_differs


def at_most_pairs(patched: pytest.MonkeyPatch, bound: int) -> None:
    """From now on a bundle's definitions may bring so many pairs of a check and a series.

    The seam is the public constant, read at each bundle, as `MAX_CHECKS` is: the real bound costs
    some 270 MB to reach. Not `raising`, so that without it a test tells what a store does that has
    no bound. That the constant is there, and is 1,000,000, is held in tests/test_bundle_pairs.py."""
    patched.setattr(bundles, "MAX_NEW_PAIRS", bound, raising=False)


def end_of(store: TimeSeriesStore) -> int:
    """The LSN at which the next record will begin."""
    return log_of(store).segments()[-1].end


def in_force(store: TimeSeriesStore) -> dict[str, int]:
    """By name, the LSN of each definition in force."""
    return {entry.event.check: entry.lsn for entry in store.defined()}


def bundle_of(
    store: TimeSeriesStore,
    *reports: Bundle.Report,
    read_up_to: int | None = None,
    log_id: bytes | None = None,
) -> Bundle:
    return Bundle(
        store.log_id if log_id is None else log_id,
        end_of(store) if read_up_to is None else read_up_to,
        reports,
    )


def accepted(store: TimeSeriesStore, *reports: Bundle.Report) -> tuple[int, ...]:
    """The LSN of each report of a bundle that passes."""
    answer = store.report_bundle(bundle_of(store, *reports))
    assert len(answer) == len(reports)
    lsns = tuple(one for one in answer if not isinstance(one, BundleRefusal))
    assert len(lsns) == len(answer), f"refused: {answer}"
    return lsns


def changes(store: TimeSeriesStore, wanted: Mapping[str, bytes | None]) -> list[Bundle.Report]:
    """In this order: the definition of each name, or for None its removal. Each cites what is
    in force now."""
    held = in_force(store)
    return [
        remove(name, held[name]) if definition is None else define(definition, held.get(name, 0))
        for name, definition in wanted.items()
    ]


def change(store: TimeSeriesStore, wanted: Mapping[str, bytes | None]) -> tuple[int, ...]:
    return accepted(store, *changes(store, wanted))


def on_disk(data: Path) -> dict[str, bytes]:
    """Every file of a data directory, byte for byte."""
    return {
        str(path.relative_to(data)): path.read_bytes() for path in data.rglob("*") if path.is_file()
    }


@dataclass(frozen=True)
class Read:
    """What a client reads in one go of the audit of a data directory, and nothing else: how
    is in gregoreo/facts/docs/port.md, "Where a client reads LOG_ID, READ_UP_TO and REPLACES"."""

    log_id: bytes
    read_up_to: int
    in_force: Mapping[str, int]
    definitions: Mapping[str, bytes]  # of those in force, by name too

    @classmethod
    def of(cls, data: Path) -> Read:
        with DiskMedium(data, base_of, read_only=True) as medium:
            audit = medium.open("audit.log")
            try:
                _, _, header = next(audit.follow(0))
            finally:
                audit.close()
        entries = [entry for write in audit_writes(data).values() for entry in write]
        held: dict[str, int] = {}
        definitions: dict[str, bytes] = {}
        for entry in entries:
            match entry:
                case CheckDefinedEntry(lsn=lsn, defined=defined):
                    held[defined.check] = lsn
                    definitions[defined.check] = defined.definition
                case CheckRemovedEntry(lsn=lsn, check=check) if held.get(check) != lsn:
                    del held[check], definitions[check]
                case _:
                    pass
        return cls(header[1:], entries[-1].lsn if entries else 0, held, definitions)

    def bundle(self, *reports: Bundle.Report) -> Bundle:
        """Of these reports, decided by this read."""
        return Bundle(self.log_id, self.read_up_to, reports)


def records_of(data: Path) -> list[tuple[int, int, list[Told]]]:
    """The BUNDLE records of a data directory: LSN, AT and facts."""
    with DiskMedium(data, base_of, read_only=True) as medium:
        return records(medium)


def report(socket: Path, data: Path, *files: File) -> None:
    """These checks in force, and no others: a client that has the audit of `data` and the
    socket of the `ingest` that runs, and nothing else, reports what differs."""
    read = Read.of(data)
    held = {name: (lsn, read.definitions[name]) for name, lsn in read.in_force.items()}
    with PortClient.connected(socket) as client:

        def _answered(
            read_up_to: int, reports: Sequence[Bundle.Report]
        ) -> Sequence[int | BundleRefusal]:
            answer = client.report_bundle(Bundle(read.log_id, read_up_to, tuple(reports)))
            return answer.lsns if isinstance(answer, Accepted) else answer.refusals

        report_what_differs(held, definitions_of(files), read.read_up_to, _answered)
