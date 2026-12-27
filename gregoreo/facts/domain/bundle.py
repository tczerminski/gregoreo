"""A bundle, on both sides of the write: what a client reports, and the facts written for it.
With its two answers, and one table of the kinds of fact, a row each (docs/adr/0087,
docs/adr/0088).

A bundle is reports sent together, accepted or refused as a whole. Each is a decision about
an entity, which is what has a lifecycle: a check, by its name. A report is no fact: `ingest`
writes a fact for it, or refuses it, or answers that it is so already.

`Bundle`, `Accepted` and `Refused` are frames of the ingest port, like those of port.py, and
what they mean is in gregoreo/facts/docs/port.md. They too hold what was sent and judge
nothing.
"""

from collections.abc import Mapping
from dataclasses import dataclass
from enum import IntEnum
from types import MappingProxyType

from gregoreo.facts.domain.checks.check import MAX_NAME_BYTES
from gregoreo.facts.domain.checks.definition import (
    MAX_DEFINITION_BYTES,
    CheckDefined,
    CheckRemoved,
)

# The most reports of a bundle. It bounds the answer: with every report refused, REFUSED is
# 91,148 bytes, and fits a frame. A record holds 2,113 of the smallest facts, so
# of 4,097 reports at least 1,984 would need no write.
MAX_BUNDLE_REPORTS = 4_096


@dataclass(frozen=True, slots=True)
class Bundle:
    """BUNDLE: reports that pass together or not at all, decided by a client that had read the
    log with the id `log_id` up to the LSN `read_up_to`.

    `Report` is what the client sends, and `Fact` what is written for it.
    """

    type Fact = CheckDefined | CheckRemoved
    """A fact that is written in the record of a bundle."""

    class FactKind(IntEnum):
        """The number a kind of fact has in a record. In a frame it says which kind of fact a
        report is to become. Stored, so never given a second meaning."""

        CHECK_DEFINED = 1
        CHECK_REMOVED = 2

    @dataclass(frozen=True, slots=True)
    class FactTraits:
        """What is said of one kind of fact: the kind of `entity` it is about, whether it `ends`
        that entity, and how many bytes the `greatest` content of a report of one has."""

        kind: Bundle.FactKind
        entity: str
        ends: bool
        greatest: int

    @dataclass(frozen=True, slots=True)
    class Report:
        """One decision of the bundle as its client sent it: no fact until one is written for it.

        `replaces` is the LSN of the fact in force that it replaces or ends, 0 for none. `content`
        is a check's definition, or the name of the check removed. Bytes, not text: a definition
        is its bytes, and those are compared with the ones in force and hashed.
        """

        kind: Bundle.FactKind
        replaces: int
        content: bytes

    log_id: bytes
    read_up_to: int
    reports: tuple[Report, ...]


# A table and not a branch where each is asked: the next kinds, a schedule or a policy of the
# on-call, are then a row each, and nothing that takes a bundle learns their names.
BUNDLE_FACTS: Mapping[Bundle.FactKind, Bundle.FactTraits] = MappingProxyType(
    {
        row.kind: row
        for row in (
            Bundle.FactTraits(
                Bundle.FactKind.CHECK_DEFINED, "check", ends=False, greatest=MAX_DEFINITION_BYTES
            ),
            Bundle.FactTraits(
                Bundle.FactKind.CHECK_REMOVED, "check", ends=True, greatest=MAX_NAME_BYTES
            ),
        )
    }
)


@dataclass(frozen=True, slots=True)
class BundleRefusal:
    """Why the report at `place`, from 1, refuses its bundle. `lsn` is the fact it met: the one
    in force, or the newest end; 0 for none, and with any other code.

    `code` is a `RefusalCode`, or a plain number when this version has no name for it, as in
    `port.Refusal`.
    """

    place: int
    code: int
    lsn: int
    text: str


@dataclass(frozen=True, slots=True)
class Accepted:
    """ACCEPTED: the whole bundle is in force. `lsns` has an LSN for each of its reports, in
    their order: of the fact written, of an earlier one that was in force already, or 0 for a
    removal of nothing."""

    up_to: int
    lsns: tuple[int, ...]


@dataclass(frozen=True, slots=True)
class Refused:
    """REFUSED: nothing of the bundle is written. A report that `refusals` does not name had
    no fault of its own."""

    up_to: int
    refusals: tuple[BundleRefusal, ...]
