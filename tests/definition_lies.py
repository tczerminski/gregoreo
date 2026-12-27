"""Sound sections that are not their log's, as a store with a fault would write them.

Each is sorted, each definition under its own name and at an LSN of its own, so the codec
takes it, and the chain is right, as the lie was hashed with the rest. Only the log before it
says otherwise.
"""

import dataclasses
from collections.abc import Callable

from gregoreo.facts.domain import Recorded
from tests.check_facts import AT, ESCAPED
from tests.definitions_in_force import Definitions, defined

# The name in `ESCAPED`, after every ASCII one.
ESCAPED_NAME = "\u00e9\U0001f600"


def _first_missing(said: Definitions) -> Definitions | None:
    return dict(list(said.items())[1:]) if said else None


def _none_held(said: Definitions) -> Definitions | None:
    return {} if len(said) > 1 else None


def _moved(said: Definitions, by: int) -> Definitions | None:
    if not said:
        return None
    first, entry = next(iter(said.items()))
    lsn = entry.lsn + by
    if lsn < 0 or lsn in {held.lsn for held in said.values()}:
        return None
    return said | {first: Recorded(lsn, entry.event)}


def _exchanged(said: Definitions) -> Definitions | None:
    if len(said) < 2:
        return None
    (a, one), (b, other), *_ = said.items()
    return said | {a: Recorded(other.lsn, one.event), b: Recorded(one.lsn, other.event)}


def _another_time(said: Definitions) -> Definitions | None:
    if not said:
        return None
    first, entry = next(iter(said.items()))
    event = dataclasses.replace(entry.event, at=entry.event.at ^ 1)
    return said | {first: Recorded(entry.lsn, event)}


def _another_version(said: Definitions) -> Definitions | None:
    """The first check's name and record, with a rule the log never gave it."""
    if not said:
        return None
    first, entry = next(iter(said.items()))
    definition = entry.event.definition.replace(b'"semantics":', b'"semantics":9')
    return said | {first: Recorded(entry.lsn, defined(definition, entry.event.at))}


def _never_defined(said: Definitions) -> Definitions | None:
    """`ESCAPED`, which no log here defines, held at an LSN where nothing begins."""
    return said | {ESCAPED_NAME: Recorded(1, defined(ESCAPED, AT))}


LIES: dict[str, Callable[[Definitions], Definitions | None]] = {
    "one definition missing": _first_missing,
    "none at all": _none_held,
    "an LSN one byte lower": lambda said: _moved(said, -1),
    "an LSN one byte higher": lambda said: _moved(said, 1),
    "the LSNs of two exchanged": _exchanged,
    "another time": _another_time,
    "another version of a check": _another_version,
    "a definition the log never had": _never_defined,
}
"""What is said instead of the truth; None where there is nothing to say it of."""
