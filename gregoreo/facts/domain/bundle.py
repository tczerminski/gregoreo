"""A bundle as a client reports it, its two answers, and the kinds of fact it holds: one
table, a row per kind (docs/adr/0087, docs/adr/0088).

A bundle is facts reported together, accepted or refused as a whole. Each is a decision about
an entity, which is what has a lifecycle: a check, by its name.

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

# The most facts of a bundle. It bounds the answer: with every fact refused, REFUSED is
# 91,148 bytes, and fits a frame. A record holds 2,113 of the smallest facts, so a larger
# bundle could only be one whose facts are mostly in force already.
MAX_BUNDLE_FACTS = 4_096

type BundleFact = CheckDefined | CheckRemoved
"""A fact that is written in the record of a bundle."""


class BundleFactKind(IntEnum):
    """The number a kind of fact has in a record and in a frame. Stored, so never given a
    second meaning."""

    CHECK_DEFINED = 1
    CHECK_REMOVED = 2


@dataclass(frozen=True, slots=True)
class BundleFactTraits:
    """What is said of one kind of fact: the kind of `entity` it is about, whether it `ends`
    that entity, and how many bytes the `greatest` content of one has in a frame."""

    kind: BundleFactKind
    entity: str
    ends: bool
    greatest: int


# A table and not a branch where each is asked: the next kinds, a schedule or a policy of the
# on-call, are then a row each, and nothing that takes a bundle learns their names.
BUNDLE_FACTS: Mapping[BundleFactKind, BundleFactTraits] = MappingProxyType(
    {
        row.kind: row
        for row in (
            BundleFactTraits(
                BundleFactKind.CHECK_DEFINED, "check", ends=False, greatest=MAX_DEFINITION_BYTES
            ),
            BundleFactTraits(
                BundleFactKind.CHECK_REMOVED, "check", ends=True, greatest=MAX_NAME_BYTES
            ),
        )
    }
)


@dataclass(frozen=True, slots=True)
class ReportedFact:
    """One fact of a bundle as its client sent it.

    `replaces` is the LSN of the fact in force that it replaces or ends, 0 for none. `content`
    is a check's definition, or the name of the check removed. Bytes, not text: a definition
    is its bytes, and those are compared with the ones in force and hashed.
    """

    kind: BundleFactKind
    replaces: int
    content: bytes


@dataclass(frozen=True, slots=True)
class Bundle:
    """BUNDLE: facts that pass together or not at all, decided by a client that had read the
    log with the id `log_id` up to the LSN `read_up_to`."""

    log_id: bytes
    read_up_to: int
    facts: tuple[ReportedFact, ...]


@dataclass(frozen=True, slots=True)
class BundleRefusal:
    """Why the fact at `place`, from 1, refuses its bundle. `lsn` is the fact it met: the one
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
    """ACCEPTED: the whole bundle is in force. `lsns` has the LSN of each of its facts, in its
    order: an earlier one for a fact that was in force already, 0 for a removal of nothing."""

    up_to: int
    lsns: tuple[int, ...]


@dataclass(frozen=True, slots=True)
class Refused:
    """REFUSED: nothing of the bundle is written. A fact that `refusals` does not name had no
    fault of its own."""

    up_to: int
    refusals: tuple[BundleRefusal, ...]
