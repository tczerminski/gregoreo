"""Sound sections that are not their log's, as a store with a fault would write them.

Each is a config and the definitions it lists, so the codec takes it, and the chain is right, as
the lie was hashed with the rest. Only the log before it says otherwise.
"""

import dataclasses
from collections.abc import Callable

from gregoreo.facts.domain import ConfigApplied, Recorded
from tests.check_facts import AT, ESCAPED, ESCAPED_IDENTITY
from tests.definitions_in_force import Said, defined


def _config(said: Said) -> ConfigApplied:
    assert said[0] is not None
    return said[0]


def _first_missing(said: Said) -> Said | None:
    config, definitions = said
    return (config, dict(list(definitions.items())[1:])) if definitions else None


def _none_held(said: Said) -> Said | None:
    return (said[0], {}) if len(said[1]) > 1 else None


def _moved(said: Said, by: int) -> Said | None:
    config, definitions = said
    if not definitions:
        return None
    first, entry = next(iter(definitions.items()))
    lsn = entry.lsn + by
    if lsn < 0 or lsn in {held.lsn for held in definitions.values()}:
        return None
    return config, definitions | {first: Recorded(lsn, entry.event)}


def _exchanged(said: Said) -> Said | None:
    config, definitions = said
    if len(definitions) < 2:
        return None
    (a, one), (b, other), *_ = definitions.items()
    return config, definitions | {
        a: Recorded(other.lsn, one.event),
        b: Recorded(one.lsn, other.event),
    }


def _another_time(said: Said) -> Said | None:
    config, definitions = said
    if not definitions:
        return None
    first, entry = next(iter(definitions.items()))
    event = dataclasses.replace(entry.event, at=entry.event.at ^ 1)
    return config, definitions | {first: Recorded(entry.lsn, event)}


def _never_defined(said: Said) -> Said | None:
    """`ESCAPED`, which no log here defines, listed and held at an LSN where nothing begins."""
    identities = tuple(sorted({*_config(said).identities, ESCAPED_IDENTITY}))
    held = said[1] | {ESCAPED_IDENTITY: Recorded(1, defined(ESCAPED))}
    return dataclasses.replace(_config(said), identities=identities), held


def _one_check_fewer(said: Said) -> Said | None:
    definitions = said[1]
    if not definitions:
        return None
    first = next(iter(definitions))
    listed = tuple(i for i in _config(said).identities if i != first)
    return (
        dataclasses.replace(_config(said), identities=listed),
        {i: held for i, held in definitions.items() if i != first},
    )


def _config_of_another_time(said: Said) -> Said | None:
    return dataclasses.replace(_config(said), at=_config(said).at + AT), said[1]


LIES: dict[str, Callable[[Said], Said | None]] = {
    "one definition missing": _first_missing,
    "none at all": _none_held,
    "an LSN one byte lower": lambda said: _moved(said, -1),
    "an LSN one byte higher": lambda said: _moved(said, 1),
    "the LSNs of two exchanged": _exchanged,
    "another time": _another_time,
    "a definition the log never had, listed": _never_defined,
    "the config and the section of one check fewer": _one_check_fewer,
    "no config": lambda _said: (None, {}),
    "a config of another time": _config_of_another_time,
}
"""What is said instead of the truth, for a config that is there; None where there is nothing
to say it of."""
