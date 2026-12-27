"""Sound sections that are not their log's, as a store with a fault would write them.

Each is sorted, each definition under its own name and at an LSN of its own, so the codec
takes it, and the chain is right, as the lie was hashed with the rest. Only the log before it
says otherwise.
"""

from collections.abc import Callable
from dataclasses import replace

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
    return said | {first: replace(entry, lsn=lsn)}


def _exchanged(said: Definitions) -> Definitions | None:
    if len(said) < 2:
        return None
    (a, one), (b, other), *_ = said.items()
    if any(cited >= one.lsn for cited in other.context) or any(
        cited >= other.lsn for cited in one.context
    ):
        return None  # that one has no bytes: a definition replaces an earlier one
    return said | {a: replace(one, lsn=other.lsn), b: replace(other, lsn=one.lsn)}


def _another_time(said: Definitions) -> Definitions | None:
    if not said:
        return None
    first, entry = next(iter(said.items()))
    event = replace(entry.event, at=entry.event.at ^ 1)
    return said | {first: replace(entry, event=event)}


def _another_version(said: Definitions) -> Definitions | None:
    """The first check's name and record, with a rule the log never gave it."""
    if not said:
        return None
    first, entry = next(iter(said.items()))
    definition = entry.event.definition.replace(b'"semantics":', b'"semantics":9')
    return said | {first: replace(entry, event=defined(definition, entry.event.at))}


def _cites_nothing(said: Definitions) -> Definitions | None:
    """The first one that replaced another, as if its name had been free."""
    for name, entry in said.items():
        if entry.context:
            return said | {name: Recorded(entry.lsn, entry.event)}
    return None


def _cites_another(said: Definitions) -> Definitions | None:
    """The first one that replaced another, as if that one lay a byte lower."""
    for name, entry in said.items():
        if entry.context:
            [cited] = entry.context
            return said | {name: Recorded(entry.lsn, entry.event, context=(cited - 1,))}
    return None


def _replaces_one(said: Definitions) -> Definitions | None:
    """The first one that was the first of its name, as if it had replaced one."""
    for name, entry in said.items():
        if not entry.context:
            return said | {name: Recorded(entry.lsn, entry.event, context=(entry.lsn - 1,))}
    return None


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
    "what a definition replaced missing": _cites_nothing,
    "what a definition replaced a byte lower": _cites_another,
    "a first definition that replaced one": _replaces_one,
    "a definition the log never had": _never_defined,
}
"""What is said instead of the truth; None where there is nothing to say it of."""
