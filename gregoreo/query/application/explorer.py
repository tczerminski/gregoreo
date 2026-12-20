"""The shard as a reader sees it: the audit followed into a `ShardView`, and the
definitions a config gives (docs/adr/0031, 0032).

`gregoreo explain` and `query` each hold one. It writes nothing and takes no
lock: its audit source reads audit.log read-only (AuditFollower over a
read-only DiskMedium, put together by `gregoreo.query.open_explorer`).

Why the source is passed in rather than opened here from a path: the
application layer imports nothing from infrastructure (the store is built
the same way, by `open_tenant_store` in gregoreo/ingest/__init__.py). Options were
opening the medium here (an application module that knows the disk) or a
composition function beside `open_tenant_store` that does (this), which
also owns the medium and closes it, as the opener of a medium always does.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Protocol

from gregoreo.facts.domain.audit import AuditEntry
from gregoreo.facts.domain.checks import DecidingProjection
from gregoreo.facts.domain.checks.check import Check
from gregoreo.query.domain.shard_view import ShardView


class AuditSource(Protocol):
    """Whole audit writes as they arrive: what `AuditFollower` gives.

    Read-only properties, not plain attributes: a protocol attribute is
    read-write, so only a settable attribute of exactly its type would
    satisfy it, while the explorer only reads them (a `list[int]` is a
    `Sequence[int]` to read, not to assign)."""

    @property
    def last_offsets(self) -> Sequence[int]: ...

    @property
    def behind(self) -> bool: ...

    @property
    def problem(self) -> str | None: ...

    @property
    def doubt(self) -> str | None: ...

    def poll(self, max_writes: int | None = None) -> list[AuditEntry]: ...


class ConfiguredChecks(Protocol):
    """The checks a config gives: what `ingest`'s `Config` has.

    A read-only property, not a plain attribute: a protocol attribute is
    read-write, which a frozen `Config` cannot satisfy."""

    @property
    def checks(self) -> Sequence[DecidingProjection]: ...


@dataclass(frozen=True)
class AuditRead:
    """Whole audit writes read and not applied yet: each entry with the offset of
    its write; `behind` when the read stopped at its bound."""

    entries: tuple[tuple[AuditEntry, int], ...]
    behind: bool


def config_definitions(config: ConfiguredChecks | None) -> dict[str, Check.Definition]:
    """Each check's identity (name@version) in `config` to its definition.
    `definition()` is Check's, which every check a config builds is (one
    kind of check, ADR 0066); the DecidingProjection protocol the config
    holds doesn't name it, so the checks are taken as what they are. Options
    were `definition()` on the protocol (a facts-wide contract for one
    reader) or a cast (an unchecked claim); the filter keeps nothing out."""
    checks = () if config is None else config.checks
    return {check.identity: check.definition() for check in checks if isinstance(check, Check)}


class Explorer:
    """A `ShardView` kept up to date from `source`, and `config`'s definitions.

    `refresh` folds what was appended since the last one; `view` answers.
    `problem` is why following stopped (the source's), None while it follows:
    the view then holds what was whole before it, and nothing after.
    """

    def __init__(self, source: AuditSource, config: ConfiguredChecks | None) -> None:
        self._source = source
        self.view = ShardView()
        self._caught_up = False
        # identity -> definition, built once: the config is fixed for the
        # reader's life, and a check's definition() is pure. Options were
        # asking the config at each answer (a loop over every check per
        # request) or this map.
        self._definitions = config_definitions(config)

    @property
    def problem(self) -> str | None:
        return self._source.problem

    @property
    def doubt(self) -> str | None:
        """Why the last read stopped short, while it is retried (the source's)."""
        return self._source.doubt

    @property
    def caught_up(self) -> bool:
        """Whether the last read applied held every whole write there was: False
        before the first, and after one that stopped at its `max_writes`."""
        return self._caught_up

    def read(self, max_writes: int | None = None) -> AuditRead:
        """The whole writes appended since the last read, at most `max_writes` of
        them (all with None), not applied yet: `apply` folds them. Two steps
        so a reader can do something between reading the audit and changing
        the view (`query` polls its series cache there: live_shard.py, `tick`)."""
        entries = self._source.poll(max_writes)
        return AuditRead(
            tuple(zip(entries, self._source.last_offsets, strict=True)), self._source.behind
        )

    def apply(self, read: AuditRead) -> list[tuple[tuple[int, int], AuditEntry]]:
        """Fold what `read` read, in order; each entry folded, with its place in
        audit.log, the view's `position` once it was applied."""
        folded = []
        for entry, offset in read.entries:
            self.view.apply(entry, offset)
            folded.append((self.view.position, entry))
        self._caught_up = not read.behind
        return folded

    def refresh(self, max_writes: int | None = None) -> list[tuple[tuple[int, int], AuditEntry]]:
        """`read`, then `apply`: the whole writes appended since the last read."""
        return self.apply(self.read(max_writes))

    def definition(self, identity: str) -> Check.Definition | None:
        """The definition of the config's check whose identity is `identity`
        (name@version), None if the config has none (or there is no config).

        By identity, never by name: the version is the hash of the definition,
        so a match is the definition that decided, and a config that drifted
        (the same name, another definition) has no match. The evidence asks
        for every identity an episode names (each decision's, and the one a
        config change moved it to) and keeps the answers in its per-identity
        `definitions` map, each with its source or a note saying it is not
        recorded (evidence.py, `_definitions`).
        """
        return self._definitions.get(identity)
