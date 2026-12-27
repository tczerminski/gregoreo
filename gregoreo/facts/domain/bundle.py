"""The kinds of fact a bundle holds (docs/adr/0087): one table, a row per kind.

A bundle is facts reported together, accepted or refused as a whole. Each is a decision about
an entity, which is what has a lifecycle: a check, by its name.
"""

from collections.abc import Mapping
from dataclasses import dataclass
from enum import IntEnum
from types import MappingProxyType

from gregoreo.facts.domain.checks.definition import CheckDefined, CheckRemoved

type BundleFact = CheckDefined | CheckRemoved
"""A fact that is written in the record of a bundle."""


class BundleFactKind(IntEnum):
    """The number a kind of fact has in a record. Stored, so never given a second meaning."""

    CHECK_DEFINED = 1
    CHECK_REMOVED = 2


@dataclass(frozen=True, slots=True)
class BundleFactTraits:
    """What is said of one kind of fact: the kind of `entity` it is about, and whether it
    `ends` that entity."""

    kind: BundleFactKind
    entity: str
    ends: bool


# A table and not a branch where each is asked: the next kinds, a schedule or a policy of the
# on-call, are then a row each, and nothing that takes a bundle learns their names.
BUNDLE_FACTS: Mapping[BundleFactKind, BundleFactTraits] = MappingProxyType(
    {
        row.kind: row
        for row in (
            BundleFactTraits(BundleFactKind.CHECK_DEFINED, "check", ends=False),
            BundleFactTraits(BundleFactKind.CHECK_REMOVED, "check", ends=True),
        )
    }
)
