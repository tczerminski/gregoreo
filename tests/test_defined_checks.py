"""The lifecycle of a check's name, `DefinedChecks`: which definition of it is in force.

A bundle is judged against it (`Entities.judge`), which decides the facts `ingest` writes,
and `apply` alone changes the state, live and at a replay. What is held here: the table and its drawing, each of its
rows, every refusal with the state equal before and after, and the LSN a removal or a
redefinition cites as its cause, which is that of the definition in force and of no earlier
life of the name; and the limit of checks. Which report is refused for what its client had
not read is in tests/test_reported_kinds.py and tests/test_judging_a_bundle.py. Random
histories against a model are in tests/test_defined_checks_machine.py.

The identities are those of tests/check_facts.py, worked out with `sha256sum`.
"""

import functools
import hashlib
import re
from collections.abc import Callable
from dataclasses import FrozenInstanceError
from pathlib import Path
from typing import Any

import pytest

from gregoreo.facts.domain.bundle import Bundle
from gregoreo.facts.domain.checks.definition import CheckDefined, CheckRemoved, InvalidDefinition
from gregoreo.facts.domain.events import Recorded
from gregoreo.facts.domain.port import RefusalCode
from gregoreo.ingest.domain import defined_checks, entities
from gregoreo.ingest.domain.defined_checks import MAX_CHECKS, DefinedChecks, TooManyChecks
from gregoreo.ingest.domain.entities import IllegalFact
from tests.check_facts import (
    AT,
    CPU_80,
    CPU_80_IDENTITY,
    CPU_90,
    CPU_90_IDENTITY,
    ESCAPED,
    ESCAPED_IDENTITY,
    HOT_60,
    NEW,
    OTHER_SEMANTICS,
    OTHER_SEMANTICS_IDENTITY,
    UP,
    UP_07,
    UP_IDENTITY,
)
from tests.drawn_definitions import up_with
from tests.reported_kinds import OF_ONE_IDENTITY, Shard, Verdict, define, remove
from tests.reported_kinds import refused as refusals

ROOT = Path(__file__).resolve().parent.parent
UNDEFINED, DEFINED = DefinedChecks.State.UNDEFINED, DefinedChecks.State.DEFINED
UP_VERSION = "e1b2d5cd41b197ca"
CPU_90_VERSION = "f28eb6c4bca665e9"
CPU_80_VERSION = "090f20e6dd22216f"
OTHER_VERSION = "f9d3c1cecf6ccd32"
OTHER_CPU = up_with(name=b'"cpu_high"')
END = 1_000_000  # of the log: past every fact here
INVALID_CONTENT, NO_ROOM = RefusalCode.INVALID_CONTENT, RefusalCode.NO_ROOM

type Fact = Recorded[CheckDefined | CheckRemoved]


def defined(definition: bytes, lsn: int, *cited: int) -> Recorded[CheckDefined]:
    """A definition at `lsn` that cites the ones at `cited`: the one it replaces, or none."""
    return Recorded(lsn, CheckDefined.of(definition, AT), context=cited)


def removed(check: str, version: str, lsn: int, *cited: int) -> Recorded[CheckRemoved]:
    """A removal at `lsn` that cites the definitions at `cited`: one, if it is sound."""
    return Recorded(lsn, CheckRemoved(check, version, AT), context=cited)


def after(*facts: Fact) -> DefinedChecks:
    """The checks as these facts leave them, as a replay of them would."""
    checks = DefinedChecks()
    for fact in facts:
        checks.apply(fact)
    return checks


def ended(checks: DefinedChecks, fact: Fact) -> str | None:
    """Apply `fact`; the identity in force before it, which it ends. `apply` answers nothing:
    whoever wants to know what a fact ends asks `in_force` before it."""
    name = fact.event.check
    before = checks.in_force(name)
    apply: Callable[[Fact], object] = checks.apply
    assert apply(fact) is None
    # What is in force is the whole fact, with what it replaced.
    assert checks.in_force(name) == (fact if isinstance(fact.event, CheckDefined) else None)
    return None if before is None else before.event.identity


def judged(checks: DefinedChecks, *reports: Bundle.Report, at: int = AT) -> Verdict:
    """The verdict on a bundle of these, whose client had read all there is."""
    return Shard(checks=checks).judge(*reports, read_up_to=END, end=END, at=at)


def news(checks: DefinedChecks, report: Bundle.Report, at: int = AT) -> Fact | None:
    """What this report becomes, with what it cites, as it would lie at `END`; None if it is
    so already."""
    verdict = judged(checks, report, at=at)
    assert isinstance(verdict, entities.Judged), verdict
    if not verdict.written:
        return None
    [(_, event, cited)] = verdict.written
    return Recorded(END, event, context=cited)


def refused(checks: DefinedChecks, kind: type[ValueError], act: Callable[[], object]) -> None:
    """`act` raises exactly `kind` and leaves what is defined as it was."""
    names = ("up", "cpu_high", "down")
    before = checks.snapshot(), [(checks.state(n), checks.in_force(n)) for n in names]
    with pytest.raises(kind) as raised:
        act()
    if kind is not ValueError:  # `apply` promises no more than a ValueError
        assert raised.type is kind
    assert (checks.snapshot(), [(checks.state(n), checks.in_force(n)) for n in names]) == before


# --- the table ----------------------------------------------------------------------------

TABLE = {
    (UNDEFINED, CheckDefined): (DEFINED, "reported", ()),
    (DEFINED, CheckDefined): (DEFINED, "replacing", ("replaced",)),
    (DEFINED, CheckRemoved): (UNDEFINED, "reported", ("defined",)),
}


def test_the_table_is_the_whole_life_of_a_name() -> None:
    assert dict(DefinedChecks.TRANSITIONS) == TABLE
    assert {state.name: state.value for state in DefinedChecks.State} == {
        "UNDEFINED": "undefined",
        "DEFINED": "defined",
    }


def test_the_table_cannot_be_changed() -> None:
    """A row added at run time would be a transition that no replay elsewhere has."""
    table: Any = DefinedChecks.TRANSITIONS
    with pytest.raises(TypeError):
        table[UNDEFINED, CheckRemoved] = (UNDEFINED, "reported", ())
    with pytest.raises(TypeError):
        del table[DEFINED, CheckRemoved]
    assert dict(DefinedChecks.TRANSITIONS) == TABLE


def test_the_diagram_draws_exactly_the_table() -> None:
    text = (ROOT / "gregoreo" / "ingest" / "README.md").read_text(encoding="utf-8")
    blocks = re.findall(r"```mermaid\n(.*?)```", text, flags=re.DOTALL)
    drawn = [block for block in blocks if "UNDEFINED" in block]
    assert len(drawn) == 1
    arrows = [line.strip() for line in drawn[0].splitlines() if "-->" in line]
    assert sorted(arrows) == [
        "DEFINED --> DEFINED : CheckDefined",
        "DEFINED --> UNDEFINED : CheckRemoved",
        "UNDEFINED --> DEFINED : CheckDefined",
    ]


# --- the fact and the refusals --------------------------------------------------------------


def test_a_removal_is_a_fact_that_cannot_change() -> None:
    fact: Any = CheckRemoved("up", UP_VERSION, AT)
    assert (fact.check, fact.version, fact.at) == ("up", UP_VERSION, AT)
    assert fact == CheckRemoved("up", UP_VERSION, AT)
    assert fact != CheckRemoved("up", UP_VERSION, AT + 1)
    with pytest.raises(FrozenInstanceError):
        fact.version = CPU_90_VERSION


def test_each_refusal_has_an_error_of_its_own() -> None:
    """A start answers each with words of its own, so none may be taken for another."""
    kinds = (TooManyChecks, InvalidDefinition)
    for kind in kinds:
        assert issubclass(kind, ValueError)
        assert not any(issubclass(kind, other) for other in kinds if other is not kind)


# --- each row, live -------------------------------------------------------------------------


def test_each_row_is_taken() -> None:
    checks = DefinedChecks()
    assert checks.state("up") is UNDEFINED
    assert checks.in_force("up") is None

    assert news(checks, define(UP)) == Recorded(END, CheckDefined("up", UP_VERSION, UP, AT))
    assert ended(checks, defined(UP, 100)) is None
    assert checks.state("up") is DEFINED
    assert checks.in_force("up") == defined(UP, 100)

    first = CheckDefined("cpu_high", CPU_90_VERSION, CPU_90, AT + 1)
    assert news(checks, define(CPU_90), AT + 1) == Recorded(END, first)
    assert ended(checks, Recorded(200, first)) is None

    second = CheckDefined("cpu_high", CPU_80_VERSION, CPU_80, AT + 2)
    assert news(checks, define(CPU_80, 200), AT + 2) == Recorded(END, second, context=(200,))
    assert ended(checks, Recorded(300, second, context=(200,))) == CPU_90_IDENTITY
    assert checks.state("cpu_high") is DEFINED
    assert checks.in_force("cpu_high") == Recorded(300, second, context=(200,))
    assert checks.snapshot() == {
        "up": defined(UP, 100),
        "cpu_high": Recorded(300, second, context=(200,)),
    }

    removal = CheckRemoved("up", UP_VERSION, AT + 3)
    assert news(checks, remove("up", 100), AT + 3) == Recorded(END, removal, context=(100,))
    assert ended(checks, Recorded(400, removal, context=(100,))) == UP_IDENTITY
    assert checks.state("up") is UNDEFINED
    assert checks.in_force("up") is None
    assert checks.snapshot() == {"cpu_high": Recorded(300, second, context=(200,))}


def test_a_definition_no_longer_in_force_is_a_new_fact() -> None:
    checks = after(defined(CPU_90, 100), defined(CPU_80, 200, 100))
    assert news(checks, define(CPU_80)) is None
    assert news(checks, define(CPU_90, 200)) == defined(CPU_90, END, 200)


# --- one identity, several lives --------------------------------------------------------------


def test_a_redefinition_back_is_cited_by_its_newest_definition() -> None:
    """One identity has two definitions in the log, and the first of them is over: a removal
    that cited it would name a cause that another definition had already ended."""
    checks = after(defined(CPU_90, 100), defined(CPU_80, 200, 100))
    assert ended(checks, defined(CPU_90, 300, 200)) == CPU_80_IDENTITY
    assert checks.in_force("cpu_high") == defined(CPU_90, 300, 200)
    assert checks.snapshot() == {"cpu_high": defined(CPU_90, 300, 200)}
    assert news(checks, remove("cpu_high", 300)) == removed("cpu_high", CPU_90_VERSION, END, 300)


def test_a_definition_after_a_removal_is_a_new_life() -> None:
    checks = after(defined(UP, 100), removed("up", UP_VERSION, 200, 100))
    assert news(checks, define(UP)) == defined(UP, END)
    assert ended(checks, defined(UP, 300)) is None  # the first life closed at 200
    assert checks.in_force("up") == defined(UP, 300)
    assert news(checks, remove("up", 300)) == removed("up", UP_VERSION, END, 300)
    assert ended(checks, removed("up", UP_VERSION, 400, 300)) == UP_IDENTITY
    assert checks.snapshot() == {}


def test_another_definition_after_a_removal_closes_nothing() -> None:
    checks = after(defined(CPU_90, 100), removed("cpu_high", CPU_90_VERSION, 200, 100))
    assert ended(checks, defined(CPU_80, 300)) is None
    assert checks.snapshot() == {"cpu_high": defined(CPU_80, 300)}


def test_a_name_may_look_like_an_identity() -> None:
    """A name may hold an "@", so an identity cannot be cut in two at the first one, and a
    check named as another's identity is another check."""
    like = up_with(name=f'"{UP_IDENTITY}"'.encode())
    checks = after(defined(UP, 100))
    version = hashlib.sha256(like).hexdigest()[:16]
    fact = CheckDefined(UP_IDENTITY, version, like, AT)
    assert news(checks, define(like)) == Recorded(END, fact)
    assert ended(checks, Recorded(200, fact)) is None
    assert checks.in_force("up") == defined(UP, 100)
    removal = removed(UP_IDENTITY, version, 300, 200)
    assert news(checks, remove(UP_IDENTITY, 200)) == Recorded(END, removal.event, context=(200,))
    assert ended(checks, removal) == f"{UP_IDENTITY}@{version}"
    assert checks.state("up") is DEFINED


def test_a_name_past_ascii_is_a_name() -> None:
    name, version = ESCAPED_IDENTITY.split("@")
    checks = after(defined(ESCAPED, 100))
    assert checks.state(name) is DEFINED
    assert news(checks, remove(name, 100)) == removed(name, version, END, 100)
    assert ended(checks, removed(name, version, 200, 100)) == ESCAPED_IDENTITY


# --- refusals ---------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("check", "version"),
    [
        ("up", "0" * 16),  # a version nobody defined
        ("up", CPU_80_VERSION),  # in force, under another name
        ("up", UP_VERSION[:15]),
        ("up", UP_VERSION.upper()),
        ("up", ""),
        ("cpu_high", CPU_90_VERSION),  # it was in force, and was redefined
        ("down", UP_VERSION),
        ("", ""),
    ],
)
def test_a_removal_of_what_is_not_in_force_is_refused(check: str, version: str) -> None:
    """By the whole identity, though the LSN it cites is the right one: the log would say
    that another check was removed than was."""
    checks = after(defined(UP, 100), defined(CPU_90, 200), defined(CPU_80, 300, 200))
    cited = 300 if check == "cpu_high" else 100  # in force, so that only the identity is wrong
    refused(checks, ValueError, lambda: checks.apply(removed(check, version, 400, cited)))
    assert ended(checks, removed("up", UP_VERSION, 400, 100)) == UP_IDENTITY  # still taken


def test_a_removal_from_nothing_is_refused() -> None:
    checks = DefinedChecks()
    refused(checks, ValueError, lambda: checks.apply(removed("up", UP_VERSION, 100, 50)))


def test_a_fact_with_no_transition_is_refused_by_its_kind_and_the_state() -> None:
    """Whoever reads it has a damaged log: what the fact is, where, and what it met."""
    checks = after(defined(UP, 5), removed("up", UP_VERSION, 7, 5))
    says = rf"^no CheckRemoved of {UP_IDENTITY} at LSN 9: 'up' is undefined$"
    with pytest.raises(ValueError, match=says):
        checks.apply(removed("up", UP_VERSION, 9, 5))


def test_a_second_removal_is_refused() -> None:
    checks = after(defined(UP, 100), defined(CPU_90, 200), removed("up", UP_VERSION, 300, 100))
    refused(checks, ValueError, lambda: checks.apply(removed("up", UP_VERSION, 400, 100)))


@pytest.mark.parametrize(
    "definition",
    [
        b"",
        b"{}",
        UP + b" ",  # another spelling of a definition in force
        up_with(name=b'""'),
        up_with(threshold=b"-0.0"),
        OTHER_SEMANTICS,  # a sound stored one, which nothing here can run
    ],
)
def test_bytes_that_are_no_definition_are_refused(definition: bytes) -> None:
    checks = after(defined(UP, 100))
    assert refusals(judged(checks, define(definition, 100))) == [(1, INVALID_CONTENT, 0)]
    # A start asks for a whole config.
    refused(checks, InvalidDefinition, lambda: checks.changes({"up": definition}, AT))


@pytest.mark.parametrize(("held", "other"), [OF_ONE_IDENTITY, OF_ONE_IDENTITY[::-1]])
def test_a_config_s_other_definition_of_the_identity_in_force_is_refused(
    held: bytes, other: bytes
) -> None:
    """Written, `apply` would refuse it at this start and at every later one."""
    checks = after(defined(held, 100), defined(CPU_90, 200))
    for wanted in ({"up": other}, {"up": other, "cpu_high": CPU_80}):
        refused(checks, InvalidDefinition, functools.partial(checks.changes, wanted, AT))
    assert checks.changes({"up": held, "cpu_high": CPU_90}, AT) == []


@pytest.mark.parametrize("cited", [(), (100,)])
@pytest.mark.parametrize("lsn", [100, 200])
def test_a_fact_that_defines_what_is_in_force_is_refused(lsn: int, cited: tuple[int, ...]) -> None:
    """`ingest` writes no such fact, so a log that holds one is damaged, whatever it cites."""
    checks = after(defined(UP, 100))
    refused(checks, ValueError, lambda: checks.apply(defined(UP, lsn, *cited)))


@pytest.mark.parametrize(
    "cited",
    [
        (),  # a first definition of a name that has one
        (500, 500),
        (500, 400),
        (400,),  # the definition before the one in force
        (300,),  # another check's
        (499,),
        (501,),
        (0,),
        (600,),  # the redefinition itself
    ],
)
def test_a_redefinition_that_cites_anything_but_the_definition_in_force_is_refused(
    cited: tuple[int, ...],
) -> None:
    checks = after(defined(UP, 300), defined(CPU_90, 400), defined(CPU_80, 500, 400))
    refused(checks, IllegalFact, lambda: checks.apply(defined(CPU_90, 600, *cited)))
    assert ended(checks, defined(CPU_90, 600, 500)) == CPU_80_IDENTITY


@pytest.mark.parametrize("before", [[], [defined(UP, 500), removed("up", UP_VERSION, 550, 500)]])
def test_a_first_definition_that_cites_one_is_refused(before: list[Fact]) -> None:
    """The one of an earlier life replaces nothing either: the removal ended it."""
    checks = after(*before)
    refused(checks, IllegalFact, lambda: checks.apply(defined(UP_07, 600, 500)))
    assert ended(checks, defined(UP_07, 600)) is None


@pytest.mark.parametrize("without", [[], [defined(CPU_90, 100)]])
def test_without_the_one_it_replaced_a_redefinition_is_refused(without: list[Fact]) -> None:
    """The counterfactual of the role `replaced`: with no definition the name is undefined, and
    with the one before it another is in force. Neither history has this redefinition."""
    redefinition = defined(OTHER_CPU, 300, 200)
    whole = after(defined(CPU_90, 100), defined(CPU_80, 200, 100), redefinition)
    assert whole.in_force("cpu_high") == redefinition
    checks = after(*without)
    refused(checks, IllegalFact, lambda: checks.apply(redefinition))


def test_a_config_s_changes_cite_what_each_ends() -> None:
    checks = after(defined(UP, 400), defined(UP_07, 450, 400), defined(UP, 500, 450))
    assert checks.changes({"up": UP_07}, AT) == [(CheckDefined.of(UP_07, AT), (500,))]
    # What is in force and wanted is no change; a first definition cites nothing.
    checks.apply(defined(CPU_90, 600))
    assert checks.changes({"up": UP, "cpu_high": CPU_80, "hot": HOT_60}, AT) == [
        (CheckDefined.of(CPU_80, AT), (600,)),
        (CheckDefined.of(HOT_60, AT), ()),
    ]
    assert checks.changes({"up": UP_07}, AT) == [
        (CheckRemoved("cpu_high", CPU_90_VERSION, AT), (600,)),
        (CheckDefined.of(UP_07, AT), (500,)),
    ]
    # By name, whatever the order they are wanted in.
    wanted = {"up": UP, "new": NEW, "hot": HOT_60, "cpu_high": CPU_90}
    assert checks.changes(wanted, AT) == [
        (CheckDefined.of(HOT_60, AT), ()),
        (CheckDefined.of(NEW, AT), ()),
    ]


def test_a_config_is_not_asked_for_the_room_of_its_bytes(monkeypatch: pytest.MonkeyPatch) -> None:
    """That limit is of what a client reports, and the count of checks is of both."""
    monkeypatch.setattr(defined_checks, "MAX_DEFINITIONS_BYTES", len(UP))
    checks = after(defined(UP, 100))
    assert refusals(judged(checks, define(CPU_90))) == [(1, NO_ROOM, 0)]
    assert checks.changes({"up": UP, "cpu_high": CPU_90}, AT) == [(CheckDefined.of(CPU_90, AT), ())]


def test_a_fact_refused_leaves_the_next_one_as_it_would_have_been() -> None:
    checks = after(defined(CPU_90, 100))
    refused(checks, ValueError, lambda: checks.apply(defined(CPU_90, 200, 100)))
    refused(checks, ValueError, lambda: checks.apply(removed("cpu_high", CPU_80_VERSION, 300, 100)))
    assert news(checks, remove("cpu_high", 100)) == removed("cpu_high", CPU_90_VERSION, END, 100)
    assert ended(checks, defined(CPU_80, 400, 100)) == CPU_90_IDENTITY


@pytest.mark.parametrize("without", [[], [defined(CPU_90, 100)]])
def test_without_its_definition_a_removal_is_refused(without: list[Fact]) -> None:
    """The counterfactual of the role `defined`. In the second history the name is defined all
    the same: what a removal needs is the definition it cites, not any one of that name."""
    removal = removed("cpu_high", CPU_80_VERSION, 300, 200)
    whole = after(defined(CPU_90, 100), defined(CPU_80, 200, 100), removal)
    assert whole.state("cpu_high") is UNDEFINED
    checks = after(*without)
    refused(checks, ValueError, lambda: checks.apply(removal))


@pytest.mark.parametrize(
    "cited",
    [
        (),
        (400, 400),
        (400, 100),
        (100,),  # the same identity, before the name was redefined
        (200,),  # another definition of the name
        (300,),  # another check's
        (399,),
        (401,),
        (0,),
        (500,),  # the removal itself
    ],
)
def test_a_removal_that_cites_anything_but_the_definition_in_force_is_refused(
    cited: tuple[int, ...],
) -> None:
    """Its cause is checked at a replay too: `explain` answers from the LSN the log holds."""
    checks = after(
        defined(CPU_90, 100), defined(CPU_80, 200, 100), defined(UP, 300), defined(CPU_90, 400, 200)
    )
    removal = removed("cpu_high", CPU_90_VERSION, 500, *cited)
    refused(checks, ValueError, lambda: checks.apply(removal))
    assert ended(checks, removed("cpu_high", CPU_90_VERSION, 500, 400)) == CPU_90_IDENTITY


@pytest.mark.parametrize("cited", [(100,), (200,), (100, 300)])
def test_a_removal_cites_the_life_it_ends(cited: tuple[int, ...]) -> None:
    """Defined, removed and defined again: the first definition is the same, and it is over."""
    checks = after(defined(UP, 100), removed("up", UP_VERSION, 200, 100), defined(UP, 300))
    refused(checks, ValueError, lambda: checks.apply(removed("up", UP_VERSION, 400, *cited)))
    assert ended(checks, removed("up", UP_VERSION, 400, 300)) == UP_IDENTITY


# --- a definition of other semantics -------------------------------------------------------------


def test_a_stored_definition_of_other_semantics_is_in_force_like_any() -> None:
    """The log outlives a release: what an earlier one defined is still defined, though no
    check can be built from it here, and it can be removed and replaced."""
    checks = after(defined(OTHER_SEMANTICS, 100))
    assert checks.state("up") is DEFINED
    assert checks.in_force("up") == defined(OTHER_SEMANTICS, 100)
    assert news(checks, remove("up", 100)) == removed("up", OTHER_VERSION, END, 100)
    # Its bytes are refused as news (above). In force they are none, and a start that wants
    # them has nothing to write.
    assert news(checks, define(OTHER_SEMANTICS, 100)) is None
    assert checks.changes({"up": OTHER_SEMANTICS}, AT) == []

    assert news(checks, define(UP, 100)) == defined(UP, END, 100)
    assert ended(checks, defined(UP, 200, 100)) == OTHER_SEMANTICS_IDENTITY


# --- the limit --------------------------------------------------------------------------------


def one_of_many(number: int) -> bytes:
    """Of semantics nobody implements here, for its few bytes: a definition is parsed as its
    fact is made, and 100,000 of `UP`'s size would take most of this file's time."""
    return b'{"name":"check_%06d","semantics":2}' % number


FIRST = up_with(name=b'"check_000000"')
OTHER_FIRST = up_with(name=b'"check_000000"', threshold=b"0.75")


def restored(snapshot: dict[str, Recorded[CheckDefined]]) -> DefinedChecks:
    checks = DefinedChecks()
    checks.restore(snapshot)
    return checks


@pytest.fixture(scope="module")
def looped() -> DefinedChecks:
    """99,999 names in 100,000 definitions, by a loop over `apply`: one name is redefined.
    Made once, so only to be asked: the tests that apply restore its snapshot into an
    aggregate of their own."""
    many = (defined(one_of_many(number), 200 + number) for number in range(1, 99_999))
    return after(defined(OTHER_FIRST, 100), defined(FIRST, 101, 100), *many)


@pytest.fixture(scope="module")
def one_short(looped: DefinedChecks) -> dict[str, Recorded[CheckDefined]]:
    return looped.snapshot()


@pytest.fixture
def full(one_short: dict[str, Recorded[CheckDefined]]) -> DefinedChecks:
    """100,000 names, `UP` the last of them."""
    checks = restored(one_short)
    checks.apply(defined(UP, 200_000))
    return checks


def test_the_limit_is_a_hundred_thousand_names(
    looped: DefinedChecks, one_short: dict[str, Recorded[CheckDefined]]
) -> None:
    """Names, not definitions: after 100,000 of those there is a place still."""
    assert MAX_CHECKS == 100_000
    assert len(one_short) == 99_999
    assert news(looped, define(UP)) == defined(UP, END)
    # A redefinition beside it takes no second place.
    assert isinstance(judged(looped, define(OTHER_FIRST, 101), define(UP)), entities.Judged)
    assert refusals(judged(looped, define(UP), define(CPU_90))) == [(2, NO_ROOM, 0)]
    assert refusals(judged(looped, define(CPU_90), define(UP))) == [(2, NO_ROOM, 0)]


def test_a_config_of_a_hundred_thousand_checks_is_taken_and_of_one_more_refused(
    one_short: dict[str, Recorded[CheckDefined]],
) -> None:
    checks = restored(one_short)
    wanted = {name: held.event.definition for name, held in one_short.items()} | {"up": UP}
    assert len(wanted) == 100_000
    assert checks.changes(wanted, AT) == [(CheckDefined("up", UP_VERSION, UP, AT), ())]
    more = wanted | {"cpu_high": CPU_90}
    refused(checks, TooManyChecks, lambda: checks.changes(more, AT))


def test_at_the_limit_only_a_new_name_is_refused(full: DefinedChecks) -> None:
    assert refusals(judged(full, define(CPU_90))) == [(1, NO_ROOM, 0)]
    assert news(full, define(UP)) is None  # in force already
    assert news(full, define(OTHER_FIRST, 101)) == defined(OTHER_FIRST, END, 101)
    # What is not written is not counted, wherever it stands.
    for bundle in ((define(UP), define(CPU_90)), (define(CPU_90), define(UP))):
        place = 1 + bundle.index(define(CPU_90))
        assert refusals(judged(full, *bundle)) == [(place, NO_ROOM, 0)]


def test_at_the_limit_bytes_no_check_is_built_from_are_refused_for_that(
    full: DefinedChecks,
) -> None:
    """The answer says what is wrong with the request itself: told that there is no room, a
    client would remove a check, send the same bytes again and only then learn of the rest."""
    new = one_of_many(100_000)
    assert refusals(judged(full, define(new))) == [(1, INVALID_CONTENT, 0)]
    assert refusals(judged(full, define(CPU_90), define(new))) == [(2, INVALID_CONTENT, 0)]


def test_the_limit_counts_the_state_the_bundle_leaves(full: DefinedChecks) -> None:
    """A removal makes room for one, before the definition or after it: the bundle is one
    change, and nothing sees the shard between its facts."""
    gone, first, second = remove("check_000000", 101), define(CPU_90), define(ESCAPED)
    for bundle in ((gone, first), (first, gone)):
        verdict = judged(full, *bundle)
        assert isinstance(verdict, entities.Judged)
        assert [place for place, _, _ in verdict.written] == [1, 2]
    assert refusals(judged(full, first, second, gone)) == [(2, NO_ROOM, 0)]
    assert refusals(judged(full, gone, first, second)) == [(3, NO_ROOM, 0)]
    # One that was gone already makes no room.
    assert refusals(judged(full, remove("gone", 50), first)) == [(2, NO_ROOM, 0)]


def test_a_history_past_the_limit_is_applied_and_restored(full: DefinedChecks) -> None:
    """The limit is of the way in. What the log holds was accepted under the limit of its day:
    if `apply` asked too, a release with a lower one could not read the log of the one before."""
    assert ended(full, defined(CPU_90, 200_001)) is None
    assert ended(full, defined(ESCAPED, 200_002)) is None
    again = restored(full.snapshot())
    assert len(again.snapshot()) == 100_002
    assert again.in_force("cpu_high") == defined(CPU_90, 200_001)
    # A start with the checks it has, or with one of them changed, is not refused for them.
    wanted = {name: held.event.definition for name, held in again.snapshot().items()}
    assert again.changes(wanted, AT) == []
    assert again.changes(wanted | {"cpu_high": CPU_80}, AT) == [
        (CheckDefined.of(CPU_80, AT), (200_001,))
    ]
    # Over it a name that is defined may still be redefined, and one removal is not enough.
    assert news(again, define(CPU_80, 200_001)) == defined(CPU_80, END, 200_001)
    # A longer one too: there is room for its bytes, and that is another limit.
    longer = define(
        up_with(name=b'"cpu_high"', threshold=b"0.123456789", max_gap=b"60000"), 200_001
    )
    assert len(longer.content) > len(CPU_90)
    assert isinstance(judged(again, longer), entities.Judged)
    another = define(up_with(name=b'"another"'))
    assert refusals(judged(again, another)) == [(1, NO_ROOM, 0)]
    # One for one leaves no more names than there were; one more does, whatever goes first.
    gone, more = remove("cpu_high", 200_001), define(up_with(name=b'"more"'))
    for bundle in ((gone, another), (another, gone)):
        assert isinstance(judged(again, *bundle), entities.Judged)
    assert refusals(judged(again, gone, another, more)) == [(3, NO_ROOM, 0)]
    assert refusals(judged(again, another, more, gone)) == [(2, NO_ROOM, 0)]
    again.apply(removed("cpu_high", CPU_90_VERSION, 200_003, 200_001))
    assert refusals(judged(again, another)) == [(1, NO_ROOM, 0)]


# --- the snapshot ------------------------------------------------------------------------------------


def test_a_restored_aggregate_is_the_same_one() -> None:
    """With the LSNs: past retention only the snapshot says what a removal has to cite."""
    original = after(
        defined(CPU_90, 100), defined(CPU_80, 200, 100), defined(CPU_90, 300, 200), defined(UP, 400)
    )
    checks = DefinedChecks()
    checks.restore(original.snapshot())
    assert checks.snapshot() == original.snapshot()
    assert checks.in_force("cpu_high") == defined(CPU_90, 300, 200)
    assert news(checks, define(UP)) is None
    assert news(checks, remove("cpu_high", 300)) == removed("cpu_high", CPU_90_VERSION, END, 300)
    assert ended(checks, defined(CPU_80, 500, 300)) == CPU_90_IDENTITY
    assert ended(checks, removed("up", UP_VERSION, 600, 400)) == UP_IDENTITY


def test_a_restore_replaces_what_was_defined() -> None:
    """A name of before that stayed would be in force here and in no log."""
    checks = after(defined(UP, 100), defined(CPU_90, 200))
    checks.restore({"cpu_high": defined(CPU_80, 300)})
    assert checks.snapshot() == {"cpu_high": defined(CPU_80, 300)}
    assert checks.state("up") is UNDEFINED
    checks.restore({})
    assert checks.snapshot() == {}


def test_a_snapshot_is_by_name_in_ascending_order() -> None:
    """Whatever the order they were defined in, so that one state has one snapshot. "up@" is
    after "up", and a name past ASCII after both, as their bytes are."""
    like, name = up_with(name=b'"up@"'), ESCAPED_IDENTITY.split("@")[0]
    facts = [defined(ESCAPED, 100), defined(like, 200), defined(UP, 300), defined(CPU_90, 400)]
    expected = [("cpu_high", facts[3]), ("up", facts[2]), ("up@", facts[1]), (name, facts[0])]
    assert list(after(*facts).snapshot().items()) == expected
    assert list(after(*reversed(facts)).snapshot().items()) == expected
    # A name redefined, or removed and defined again, keeps its place.
    again = after(*facts, defined(CPU_80, 500, 400), removed("up", UP_VERSION, 600, 300))
    again.apply(defined(UP, 700))
    assert list(again.snapshot()) == ["cpu_high", "up", "up@", name]


def test_nothing_defined_is_an_empty_snapshot() -> None:
    assert DefinedChecks().snapshot() == {}
    assert after(defined(UP, 100), removed("up", UP_VERSION, 200, 100)).snapshot() == {}
    checks = DefinedChecks()
    checks.restore({})
    assert checks.state("up") is UNDEFINED
    assert news(checks, define(UP)) == defined(UP, END)


def test_a_snapshot_is_a_copy_both_ways() -> None:
    """The writer encodes it while the aggregate goes on."""
    checks = after(defined(UP, 100))
    taken = checks.snapshot()
    checks.apply(defined(CPU_90, 200))
    assert list(taken.values()) == [defined(UP, 100)]
    taken.clear()
    assert checks.snapshot() == {"up": defined(UP, 100), "cpu_high": defined(CPU_90, 200)}


def test_what_was_restored_from_changes_nothing_later() -> None:
    source = after(defined(UP, 100)).snapshot()
    checks = DefinedChecks()
    checks.restore(source)
    source.clear()
    assert checks.in_force("up") == defined(UP, 100)
    given = after(defined(UP, 100)).snapshot()
    checks.restore(given)
    checks.apply(removed("up", UP_VERSION, 200, 100))
    assert list(given.values()) == [defined(UP, 100)]


def test_two_aggregates_share_nothing() -> None:
    after(defined(UP, 100))
    assert DefinedChecks().state("up") is UNDEFINED
