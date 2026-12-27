"""The lives of the checks, as the audit tells them: which version of a name runs, since
when, and what each definition was to the ones before it (docs/adr/0085, 0086).

A check's name is live from a definition to its removal. Another definition of a live name
changes its version, and is no end of its life. A name removed and defined again is one check
with two lives. Why by name and not by identity: a page that listed each version as a check
of its own would list every edit as a removed check.

`CheckLives` folds the two facts that say so, `CheckDefinedEntry` and `CheckRemovedEntry`,
and keeps what is a check's own beside them. ShardView (shard_view.py) feeds it, and folds
the alerts.
"""

from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Literal

from gregoreo.facts.domain.audit import (
    AuditEntry,
    CheckDefinedEntry,
    CheckRemovedEntry,
)
from gregoreo.facts.domain.checks.check import Check
from gregoreo.query.domain.episodes import Held


@dataclass(frozen=True, slots=True)
class CheckSummary:
    """A check as the audit tells it.

    `identities`: every name@version a fact named, in the order first named.
    `live_identity`: the one that runs, None if none does.
    `periods`: (from, to) LSNs of each life, `to` None while it lasts; a
    version change is not a gap.
    """

    name: str
    section: Check.State
    identities: tuple[str, ...]
    live_identity: str | None
    periods: tuple[tuple[int, int | None], ...]


class CheckLives:
    """The fold, over every name. It trusts its caller with the order of the entries, as
    ShardView does (AuditScanner decides what is valid)."""

    @dataclass(slots=True)
    class Record:
        """A check while it is folded."""

        # identity -> its definitions, each by its bytes with the LSN of its newest fact; both
        # in the order they first came. By the bytes, because two definitions may share an
        # identity (its version is 64 bits of a hash). None for an identity that only a fact
        # defining nothing named.
        identities: dict[str, dict[bytes, int]] = field(default_factory=dict)
        periods: list[tuple[int, int | None]] = field(default_factory=list)
        facts: list[Held[AuditEntry]] = field(default_factory=list)
        # The definition of the version that runs. None when none does: that of another life
        # would give an alert a reason it did not have.
        definition: Held[CheckDefinedEntry] | None = None

    @dataclass(frozen=True, slots=True)
    class Before:
        """What there was before a definition: `replaced`, the one that ran until it (None:
        the check was not live), and `again`, whether a removed check gets a definition it had
        before, byte for byte. An edit that is undone is a change, not a check defined again."""

        replaced: CheckDefinedEntry | None
        again: bool

    def __init__(self) -> None:
        self._checks: dict[str, CheckLives.Record] = {}
        # name -> the identity that runs.
        self._live: dict[str, str] = {}
        # A definition's LSN -> what there was before it.
        self._before: dict[int, CheckLives.Before] = {}
        # The LSN of the last definition: a removal there is its closing.
        self._said_at = -1

    def named(self, identity: str) -> Record:
        """The record of the check that `identity` is a version of, made when no fact has
        named it before."""
        check = self._checks.setdefault(check_name(identity), CheckLives.Record())
        check.identities.setdefault(identity, {})
        return check

    def defined(self, held: Held[CheckDefinedEntry]) -> None:
        """A definition begins a life, or changes the version of the one that lasts. Written
        again while it runs it is no second fact."""
        entry = held.entry
        name, identity = entry.defined.check, entry.defined.identity
        self._said_at = entry.lsn
        running = self._live.get(name)
        check = self.named(identity)
        if running == identity:
            return
        definitions = check.identities[identity]
        again = running is None and entry.defined.definition in definitions
        definitions[entry.defined.definition] = entry.lsn
        replaced = None if check.definition is None else check.definition.entry
        self._before[entry.lsn] = CheckLives.Before(replaced, again)
        if running is None:
            check.periods.append((entry.lsn, None))
        self._live[name] = identity
        check.definition = held
        check.facts.append(held)

    def removed(self, held: Held[CheckRemovedEntry]) -> Literal["defined", "removed"]:
        """What ended the version that the entry names, in the words of an episode's
        `ClosedBy`. Beside the fact that gave the name another version, the entry is that
        fact's closing of the one before, and no fact of the check. Else the check was
        removed, and its life ends if this version is the one that ran."""
        entry = held.entry
        identity = f"{entry.check}@{entry.version}"
        check = self.named(identity)
        if entry.lsn == self._said_at:
            return "defined"
        if self._live.get(entry.check) == identity:
            del self._live[entry.check]
            start, _ = check.periods[-1]
            check.periods[-1] = (start, entry.lsn)
            check.definition = None
        check.facts.append(held)
        return "removed"

    # Answers.

    def before(self, lsn: int) -> Before:
        """What there was before the definition at `lsn`, one of a check's facts."""
        return self._before[lsn]

    def record(self, name: str) -> Record | None:
        return self._checks.get(name)

    def definitions(self, name: str) -> list[tuple[str, int | None]]:
        """Each definition of the check `name`, which a fact named: its identity and the LSN of
        its newest fact. An identity that no fact defined has one, with no LSN."""
        return [
            (identity, lsn)
            for identity, definitions in self._checks[name].identities.items()
            for lsn in definitions.values() or (None,)
        ]

    def summaries(self, quarantined: Callable[[str], bool]) -> dict[str, CheckSummary]:
        """Every check a fact named, by name; `quarantined` says whether an identity is."""

        def _summary(name: str, check: CheckLives.Record) -> CheckSummary:
            # Quarantined wins over live: a live check that is blind is the news.
            # Any identity of the name, not only the live one: the quarantine of a
            # subscribed check, which nothing defines, is open too, and the name
            # must not read as healthy meanwhile.
            live = self._live.get(name)
            section: Check.State = "removed" if live is None else "live"
            if any(quarantined(identity) for identity in check.identities):
                section = "quarantined"
            return CheckSummary(name, section, tuple(check.identities), live, tuple(check.periods))

        return {name: _summary(name, self._checks[name]) for name in sorted(self._checks)}


def check_name(identity: str) -> str:
    """The name in name@version. A version is a hash and holds no "@"; a name may."""
    return identity.rpartition("@")[0]
