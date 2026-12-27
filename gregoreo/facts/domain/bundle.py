"""The kinds of fact a bundle holds (docs/adr/0087): one table, a row per kind.

A bundle is facts reported together, accepted or refused as a whole. Each is a decision about
an entity, which is what has a lifecycle: a check, by its name.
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

type ReportedEvent = CheckDefined | CheckRemoved
"""A fact that is written in the record of a bundle."""


class FactKind(IntEnum):
    """The number a kind of fact has in a record. Stored, so never given a second meaning."""

    CHECK_DEFINED = 1
    CHECK_REMOVED = 2


@dataclass(frozen=True, slots=True)
class ReportedKind:
    """What is said of one kind of fact: the kind of `entity` it is about, whether it `ends`
    that entity, and the `greatest` content it may be reported with, in bytes."""

    kind: FactKind
    entity: str
    ends: bool
    greatest: int


# A table and not a branch where each is asked: the next kinds, a schedule or a policy of the
# on-call, are then a row each, and nothing that takes a bundle learns their names.
REPORTED_KINDS: Mapping[FactKind, ReportedKind] = MappingProxyType(
    {
        row.kind: row
        for row in (
            ReportedKind(
                FactKind.CHECK_DEFINED, "check", ends=False, greatest=MAX_DEFINITION_BYTES
            ),
            ReportedKind(FactKind.CHECK_REMOVED, "check", ends=True, greatest=MAX_NAME_BYTES),
        )
    }
)
