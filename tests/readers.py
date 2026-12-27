"""`query`'s openers for a test that says which definitions the audit holds.

`gregoreo.query`'s own openers read whatever the audit has. Many tests are about a page or
an answer of a check whose definition is recorded, or is not, and not about how it came
there. They open the shard with these two and name the checks: a page then finds the
definitions of those checks, and reads "not recorded" of any other. What the definitions did
is folded all the same, each at its place: the audit is the one on disk.

What a reader makes of the definitions that are on disk is tested with `gregoreo.query`'s
openers (`query_of`), in tests/test_definitions_from_the_log.py. `define` puts them there.
"""

import json
import os
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Unpack, override

import pytest

from gregoreo import query
from gregoreo.__main__ import main
from gregoreo.facts.domain.audit import Audited, AuditEntry
from gregoreo.facts.domain.checks import Check, canonical
from gregoreo.facts.domain.checks.definition import CheckDefined
from gregoreo.facts.infrastructure.audit_follower import AuditFollower
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest.application.config import Config
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from gregoreo.query import open_series_cache
from gregoreo.query.application.definitions import ParsedDefinition
from gregoreo.query.application.explorer import AuditSource, Explorer
from gregoreo.query.application.fragments import page_renderers
from gregoreo.query.application.live_shard import Event, LiveShard, Position
from gregoreo.query.application.series_cache import DEFAULT_CACHE_BYTES
from tests.audit_entries import writes
from tests.background import in_background
from tests.page_tools import answered
from tests.serving import WAIT

AT = 1_765_000_000_000


class DefinedOnly(Explorer):
    """An explorer that finds the definitions of `config`'s checks and no others."""

    def __init__(self, source: AuditSource, config: Config | None) -> None:
        super().__init__(source)
        checks = () if config is None else config.checks
        self._found = {check.identity for check in checks if isinstance(check, Check)}

    @override
    def definition(self, identity: str) -> ParsedDefinition | None:
        return super().definition(identity) if identity in self._found else None


@contextmanager
def open_explorer(data: str | os.PathLike[str], config: Config | None) -> Iterator[Explorer]:
    """`gregoreo.query.open_explorer`, finding the definitions of `config`'s checks and no
    others."""
    with DiskMedium(data, base_of, read_only=True) as medium:
        yield DefinedOnly(AuditFollower(medium), config)


@contextmanager
def open_live_shard(
    data: str | os.PathLike[str],
    config: Config | None,
    cache_bytes: int = DEFAULT_CACHE_BYTES,
    **options: Unpack[LiveShard.Options],
) -> Iterator[LiveShard]:
    """`gregoreo.query.open_live_shard`, the same way."""
    with open_explorer(data, config) as explorer, open_series_cache(data, cache_bytes) as cache:
        yield LiveShard(explorer, cache, **options)


def define(data: Path, *definitions: Check | bytes, at: int = AT) -> list[int]:
    """Writes each definition to the log and the audit in `data` (made if missing), a write
    each, as `ingest` does; their LSNs. No store may have `data` open."""
    data.mkdir(exist_ok=True)
    lsns = []
    with DiskMedium(data, base_of) as medium:
        log = LogWriter(medium)
        try:
            for _ in log.recover()[1]:
                pass
            log.finish_recovery()
            for given in definitions:
                definition = canonical(given) if isinstance(given, Check) else given
                [written] = log.append(CheckDefined.of(definition, at))
                log.audit([Audited(written.lsn, written.event)])
                lsns.append(written.lsn)
        finally:
            log.close()
    return lsns


class GivenAudit(AuditSource):
    """An audit given by hand: a write for each LSN, `poll` reads what `add` gave."""

    behind = False
    problem = None
    doubt = None
    last_offsets: Sequence[int] = ()

    def __init__(self, *entries: AuditEntry) -> None:
        self._waiting = list(entries)
        self._first = 100

    def add(self, *entries: AuditEntry) -> None:
        self._waiting += entries

    @override
    def poll(self, max_writes: int | None = None) -> list[AuditEntry]:
        placed = writes(self._waiting, self._first)
        self._waiting = []
        self.last_offsets = [offset for offset, _ in placed]
        self._first = max(self.last_offsets, default=self._first - 1) + 1
        return [entry for _, entry in placed]


@contextmanager
def query_of(data: Path, **options: Any) -> Iterator[LiveShard]:
    """The shard in `data` as the command serves it: its openers, its renderers."""
    renderers = page_renderers(
        lambda identity: live.definition(identity), lambda: live.newest(), lambda: live.overdue
    )
    with query.open_live_shard(data, **renderers, **options) as live:
        yield live


def bounded[T](work: Callable[[], T]) -> T:
    """`work` on a thread. A renderer that waits for a lock its own thread holds then fails the
    test, and does not hang the run."""
    return in_background(work).result(WAIT)


def caught_up(live: LiveShard) -> LiveShard:
    def follow() -> None:
        while live.tick():
            pass

    bounded(follow)
    return live


def told_since(live: LiveShard, position: Position) -> Event:
    """What the stream tells a browser at `position`, once what was appended is read."""
    told = bounded(lambda: caught_up(live).changes_after(position))
    assert told is not None
    return told


def page_of(live: LiveShard, target: str) -> str:
    """A page, or an answer."""
    reply = bounded(lambda: answered(live, "GET", target))
    assert reply.status == 200, (target, reply.body)
    return reply.body.decode()


def answer_of(live: LiveShard, target: str) -> dict[str, Any]:
    answer: dict[str, Any] = json.loads(page_of(live, target))
    return answer


def explained(capsys: pytest.CaptureFixture[str], data: Path, *argv: str) -> str:
    assert main(["explain", *argv, "--data", str(data)]) == 0
    out, err = capsys.readouterr()
    assert err == ""
    return out
