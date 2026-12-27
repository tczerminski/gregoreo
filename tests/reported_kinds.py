"""The kinds of fact a client may report in a bundle, a row each, and the shard they are judged in.

`KINDS` is the only place where the suite of the rule against accepting twice
(tests/test_reported_kinds.py) says what a kind is. A kind that is added gets a row, and that
suite is then about it too.

`Shard.judge` is how every test judges a bundle. It asks twice and compares the state before
and after, so each case of each test also says that judging changes nothing.
"""

from collections.abc import Mapping
from dataclasses import dataclass

import pytest

from gregoreo.facts.domain.bundle import Bundle, BundleRefusal
from gregoreo.facts.domain.checks.definition import CheckDefined, CheckRemoved
from gregoreo.facts.domain.events import Recorded
from gregoreo.ingest.domain import defined_checks, entities
from gregoreo.ingest.domain.defined_checks import DefinedChecks
from gregoreo.ingest.domain.entities import Entities
from tests.check_facts import (
    AT,
    HOT_60,
    HOT_60_IDENTITY,
    HOT_65,
    HOT_65_IDENTITY,
    HOT_70,
    NEW,
    NEW_IDENTITY,
)
from tests.drawn_definitions import up_of_size, up_with

DEFINED, REMOVED = Bundle.FactKind.CHECK_DEFINED, Bundle.FactKind.CHECK_REMOVED
LOG_ID = bytes(range(16))
END = 2000
"""The end of the log in these tests: past every fact that they apply."""

type Entry = Recorded[Bundle.Fact]
type Verdict = entities.Judged | tuple[BundleRefusal, ...]


def defined(definition: bytes, lsn: int, *cited: int) -> Recorded[CheckDefined]:
    return Recorded(lsn, CheckDefined.of(definition, AT), context=cited)


def removed(identity: str, lsn: int, cited: int) -> Recorded[CheckRemoved]:
    check, version = identity.rsplit("@", 1)
    return Recorded(lsn, CheckRemoved(check, version, AT), context=(cited,))


class Shard:
    """The entities of a shard as these facts of its log leave them."""

    def __init__(self, *facts: Entry, checks: DefinedChecks | None = None) -> None:
        self.checks = DefinedChecks() if checks is None else checks
        self.entities = Entities({"check": self.checks})
        self.apply(*facts)

    def apply(self, *facts: Entry) -> None:
        for fact in facts:
            self.entities.apply(fact)

    def judge(
        self,
        *reports: Bundle.Report,
        read_up_to: int = END,
        log_id: bytes = LOG_ID,
        end: int = END,
        at: int = AT,
    ) -> Verdict:
        """The verdict on a bundle of these reports, in a log whose id is `LOG_ID`."""

        def _state() -> tuple[int, dict[str, Recorded[CheckDefined]]]:
            return self.entities.newest_end, self.checks.snapshot()

        before = _state()
        bundle = Bundle(log_id, read_up_to, reports)
        verdict = self.entities.judge(bundle, LOG_ID, end, at)
        assert self.entities.judge(bundle, LOG_ID, end, at) == verdict
        assert _state() == before
        return verdict


def define(definition: bytes, replaces: int = 0) -> Bundle.Report:
    return Bundle.Report(DEFINED, replaces, definition)


def remove(check: str, replaces: int) -> Bundle.Report:
    return Bundle.Report(REMOVED, replaces, check.encode())


def refused(verdict: Verdict) -> list[tuple[int, int, int]]:
    """Place, code and LSN of each refusal. Each has a text for whoever reads it."""
    assert not isinstance(verdict, entities.Judged), f"accepted: {verdict}"
    assert verdict, "neither accepted nor refused"
    assert all(refusal.text for refusal in verdict)
    return [(refusal.place, refusal.code, refusal.lsn) for refusal in verdict]


def holds_bytes(checks: DefinedChecks, total: int) -> bool:
    """Whether `checks` takes its definitions for `total` bytes together. Two limits tell:
    with just the room for one more it is accepted, and with a byte less it is refused."""
    more = up_with(name=b'"one more"')
    accepted = []
    with pytest.MonkeyPatch.context() as patched:
        for limit in (total + len(more), total + len(more) - 1):
            patched.setattr(defined_checks, "MAX_DEFINITIONS_BYTES", limit)
            verdict = Shard(checks=checks).judge(define(more))
            accepted.append(isinstance(verdict, entities.Judged))
    return accepted == [True, False]


BEFORE = defined(HOT_60, 500)
REPLACED = defined(HOT_70, 1200, 500)
ENDED = removed(HOT_60_IDENTITY, 1200, 500)
OF_OTHER_SEMANTICS = HOT_65.replace(b'"semantics":1', b'"semantics":2')

# Two definitions of `up`, both valid, whose SHA-256 begin with the same 16 hex digits: other
# bytes and one identity. Found by a search, and written out here.
ONE_IDENTITY = "up@9957071334c328b2"
OF_ONE_IDENTITY = (
    b'{"debounce":null,"matcher":{"__name__":"up"},"max_gap":null,"name":"up",'
    b'"resolve_debounce":{"ms":1024921207645955404},"semantics":1,"threshold":0.3,'
    b'"type":"threshold"}',
    b'{"debounce":null,"matcher":{"__name__":"up"},"max_gap":null,"name":"up",'
    b'"resolve_debounce":{"ms":1224037093595212579},"semantics":1,"threshold":0.6,'
    b'"type":"threshold"}',
)


@dataclass(frozen=True)
class Kind:
    """What a test may do with one kind of fact without knowing which it is.

    The entity of each row is in force at 500 by `before`. `replaced` is another fact in
    force in its place at 1200, `ended` its end at 1200.
    """

    kind: Bundle.FactKind
    content: bytes
    event: Bundle.Fact  # the fact that `content` becomes when it takes the place of `before`
    same: Recorded[CheckDefined] | None  # `content` in force already, at 900; None: it ends
    another: bytes | None  # other content about the same entity; None: there is none
    no_entity: tuple[bytes, ...]  # content that names no entity
    not_valid: bytes | None  # content that names the entity, and is refused
    greatest: tuple[int, bytes]  # the most bytes a frame may carry, and content of that size
    before: Recorded[CheckDefined] = BEFORE
    replaced: Recorded[CheckDefined] = REPLACED
    ended: Recorded[CheckRemoved] = ENDED

    @property
    def begins(self) -> bool:
        """It makes the entity from nothing. A kind that does not, ends it."""
        return self.same is not None

    def reported(self, replaces: int, content: bytes | None = None) -> Bundle.Report:
        return Bundle.Report(self.kind, replaces, self.content if content is None else content)


KINDS: Mapping[str, Kind] = {
    "a definition of a check": Kind(
        DEFINED,
        content=HOT_65,
        event=CheckDefined("hot", HOT_65_IDENTITY.removeprefix("hot@"), HOT_65, AT),
        same=defined(HOT_65, 900, 500),
        another=HOT_70,
        # A name can be seen in most of them. Of the semantics implemented a definition has one
        # only if all of it is valid, of any other if its spelling, limits and name are.
        no_entity=(
            b"{",
            b"",
            b"\xff",
            b"{}",
            HOT_65 + b" ",
            HOT_65.replace(b'"type":"threshold"', b'"type":"another"'),
            HOT_65.replace(b'"semantics":1', b'"semantics":0'),
            OF_OTHER_SEMANTICS + b" ",
            b'{"a":' + b"[" * 32 + b"]" * 32 + b',"name":"hot","semantics":2}',
            b'{"name":"","semantics":2}',
        ),
        not_valid=OF_OTHER_SEMANTICS,
        greatest=(16_384, up_of_size(16_384)),
    ),
    "a removal of a check": Kind(
        REMOVED,
        content=b"hot",
        event=CheckRemoved("hot", HOT_60_IDENTITY.removeprefix("hot@"), AT),
        same=None,
        another=None,
        no_entity=(b"\xff", b"ho\xc3"),
        not_valid=None,
        greatest=(255, b"n" * 255),
    ),
}

# Another entity, defined and ended: it moves the newest end to 1200.
ENDED_ELSEWHERE: tuple[Entry, ...] = (defined(NEW, 700), removed(NEW_IDENTITY, 1200, 700))
