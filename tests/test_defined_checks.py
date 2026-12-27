"""The lifecycle of a check's name, `DefinedChecks`: which definition of it is in force.

`define` and `remove` decide which fact `ingest` writes, and `apply` alone changes the
state, live and at a replay. What is held here: the table and its drawing, each of its
rows, every refusal with the state equal before and after, and the LSN a removal or a
redefinition cites as its cause, which is that of the definition in force and of no earlier life of the name.
Random histories against a model are in tests/test_defined_checks_machine.py.

The identities are those of tests/check_facts.py, worked out with `sha256sum`.
"""

import hashlib
import re
from collections.abc import Callable
from dataclasses import FrozenInstanceError
from pathlib import Path
from typing import Any

import pytest

from gregoreo.facts.domain.checks.definition import CheckDefined, CheckRemoved, InvalidDefinition
from gregoreo.facts.domain.events import Recorded
from gregoreo.ingest.domain.defined_checks import (
    MAX_CHECKS,
    DefinedChecks,
    IllegalFact,
    NotDefined,
    TooManyChecks,
)
from tests.check_facts import (
    AT,
    CPU_80,
    CPU_80_IDENTITY,
    CPU_90,
    CPU_90_IDENTITY,
    ESCAPED,
    ESCAPED_IDENTITY,
    HOT_60,
    OTHER_SEMANTICS,
    OTHER_SEMANTICS_IDENTITY,
    UP,
    UP_07,
    UP_IDENTITY,
)
from tests.drawn_definitions import up_with

ROOT = Path(__file__).resolve().parent.parent
UNDEFINED, DEFINED = DefinedChecks.State.UNDEFINED, DefinedChecks.State.DEFINED
UP_VERSION = "e1b2d5cd41b197ca"
CPU_90_VERSION = "f28eb6c4bca665e9"
CPU_80_VERSION = "090f20e6dd22216f"
OTHER_VERSION = "f9d3c1cecf6ccd32"
OTHER_CPU = up_with(name=b'"cpu_high"')

type Fact = Recorded[CheckDefined] | Recorded[CheckRemoved]


def defined(definition: bytes, lsn: int, *cited: int) -> Recorded[CheckDefined]:
    """A definition at `lsn` that cites the ones at `cited`: the one it replaces, or none."""
    return Recorded(lsn, CheckDefined.of(definition, AT), context=cited)


def held(definition: bytes, lsn: int) -> Recorded[CheckDefined]:
    """A definition as it is in force: what it says and where, not what it replaced."""
    return Recorded(lsn, CheckDefined.of(definition, AT))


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
    now = Recorded(fact.lsn, fact.event) if isinstance(fact.event, CheckDefined) else None
    assert checks.in_force(name) == now
    return None if before is None else before.event.identity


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
    """A client is answered with a code for each, so none may be taken for another."""
    kinds = (NotDefined, TooManyChecks, InvalidDefinition)
    for kind in kinds:
        assert issubclass(kind, ValueError)
        assert not any(issubclass(kind, other) for other in kinds if other is not kind)


# --- each row, live -------------------------------------------------------------------------


def test_each_row_is_taken() -> None:
    checks = DefinedChecks()
    assert checks.state("up") is UNDEFINED
    assert checks.in_force("up") is None

    fact = checks.define(UP, AT)
    assert fact == CheckDefined("up", UP_VERSION, UP, AT)
    assert ended(checks, Recorded(100, fact)) is None
    assert checks.state("up") is DEFINED
    assert checks.in_force("up") == Recorded(100, fact)

    first = checks.define(CPU_90, AT + 1)
    assert first == CheckDefined("cpu_high", CPU_90_VERSION, CPU_90, AT + 1)
    assert ended(checks, Recorded(200, first)) is None

    second = checks.define(CPU_80, AT + 2)
    assert second == CheckDefined("cpu_high", CPU_80_VERSION, CPU_80, AT + 2)
    assert ended(checks, Recorded(300, second, context=(200,))) == CPU_90_IDENTITY
    assert checks.state("cpu_high") is DEFINED
    assert checks.in_force("cpu_high") == Recorded(300, second)
    assert checks.snapshot() == {
        "up": Recorded(100, fact),
        "cpu_high": Recorded(300, second),
    }

    removal, cited = checks.remove("up", UP_VERSION, AT + 3)
    assert removal == CheckRemoved("up", UP_VERSION, AT + 3)
    assert cited == 100
    assert ended(checks, Recorded(400, removal, context=(cited,))) == UP_IDENTITY
    assert checks.state("up") is UNDEFINED
    assert checks.in_force("up") is None
    assert checks.snapshot() == {"cpu_high": Recorded(300, second)}


def test_a_decision_changes_nothing_until_it_is_applied() -> None:
    """Between the two the fact is written and synced. If that fails nothing happened, so the
    same question asked again has the same answer."""
    checks = after(defined(CPU_90, 100))
    before = checks.snapshot()
    for _ in range(2):
        assert checks.define(UP, AT) == CheckDefined("up", UP_VERSION, UP, AT)
        assert checks.define(CPU_80, AT) == CheckDefined("cpu_high", CPU_80_VERSION, CPU_80, AT)
        assert checks.remove("cpu_high", CPU_90_VERSION, AT) == (
            CheckRemoved("cpu_high", CPU_90_VERSION, AT),
            100,
        )
        assert checks.snapshot() == before
        assert checks.state("up") is UNDEFINED
        assert checks.in_force("up") is None
        assert checks.state("cpu_high") is DEFINED
        assert checks.in_force("cpu_high") == held(CPU_90, 100)


def test_a_definition_in_force_is_no_new_fact() -> None:
    """The repeat of a definition whose acknowledgement was lost, at a later time, too."""
    checks = after(defined(UP, 100))
    assert checks.define(UP, AT) is None
    assert checks.define(UP, AT + 60_000) is None
    assert checks.in_force("up") == held(UP, 100)


def test_a_definition_no_longer_in_force_is_a_new_fact() -> None:
    checks = after(defined(CPU_90, 100), defined(CPU_80, 200, 100))
    assert checks.define(CPU_80, AT) is None
    assert checks.define(CPU_90, AT) == CheckDefined("cpu_high", CPU_90_VERSION, CPU_90, AT)


# --- one identity, several lives --------------------------------------------------------------


def test_a_redefinition_back_is_cited_by_its_newest_definition() -> None:
    """One identity has two definitions in the log, and the first of them is over: a removal
    that cited it would name a cause that another definition had already ended."""
    checks = after(defined(CPU_90, 100), defined(CPU_80, 200, 100))
    assert ended(checks, defined(CPU_90, 300, 200)) == CPU_80_IDENTITY
    assert checks.in_force("cpu_high") == held(CPU_90, 300)
    assert checks.snapshot() == {"cpu_high": held(CPU_90, 300)}
    assert checks.remove("cpu_high", CPU_90_VERSION, AT)[1] == 300


def test_a_definition_after_a_removal_is_a_new_life() -> None:
    checks = after(defined(UP, 100), removed("up", UP_VERSION, 200, 100))
    again = checks.define(UP, AT)
    assert again == CheckDefined("up", UP_VERSION, UP, AT)
    assert ended(checks, Recorded(300, again)) is None  # the first life closed at 200
    assert checks.in_force("up") == Recorded(300, again)
    removal, cited = checks.remove("up", UP_VERSION, AT)
    assert cited == 300
    assert ended(checks, Recorded(400, removal, context=(cited,))) == UP_IDENTITY
    assert checks.snapshot() == {}


def test_another_definition_after_a_removal_closes_nothing() -> None:
    checks = after(defined(CPU_90, 100), removed("cpu_high", CPU_90_VERSION, 200, 100))
    assert ended(checks, defined(CPU_80, 300)) is None
    assert checks.snapshot() == {"cpu_high": held(CPU_80, 300)}


def test_a_name_may_look_like_an_identity() -> None:
    """A name may hold an "@", so an identity cannot be cut in two at the first one, and a
    check named as another's identity is another check."""
    like = up_with(name=f'"{UP_IDENTITY}"'.encode())
    checks = after(defined(UP, 100))
    fact = checks.define(like, AT)
    assert fact is not None
    assert fact.check == UP_IDENTITY
    assert ended(checks, Recorded(200, fact)) is None
    assert checks.in_force("up") == held(UP, 100)
    removal, cited = checks.remove(UP_IDENTITY, fact.version, AT)
    assert cited == 200
    assert (
        ended(checks, Recorded(300, removal, context=(cited,))) == f"{UP_IDENTITY}@{fact.version}"
    )
    assert checks.state("up") is DEFINED


def test_a_name_past_ascii_is_a_name() -> None:
    name, version = ESCAPED_IDENTITY.split("@")
    checks = after(defined(ESCAPED, 100))
    assert checks.state(name) is DEFINED
    removal, cited = checks.remove(name, version, AT)
    assert cited == 100
    assert ended(checks, Recorded(200, removal, context=(cited,))) == ESCAPED_IDENTITY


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
    """By the whole identity: a removal by name alone, sent again, would remove a check that
    somebody defined in between."""
    checks = after(defined(UP, 100), defined(CPU_90, 200), defined(CPU_80, 300, 200))
    refused(checks, NotDefined, lambda: checks.remove(check, version, AT))
    cited = 300 if check == "cpu_high" else 100  # in force, so that only the identity is wrong
    refused(checks, ValueError, lambda: checks.apply(removed(check, version, 400, cited)))
    assert checks.remove("up", UP_VERSION, AT)[1] == 100  # still answered


def test_a_removal_from_nothing_is_refused() -> None:
    checks = DefinedChecks()
    refused(checks, NotDefined, lambda: checks.remove("up", UP_VERSION, AT))
    refused(checks, ValueError, lambda: checks.apply(removed("up", UP_VERSION, 100, 50)))


def test_a_fact_with_no_transition_is_refused_by_its_kind_and_the_state() -> None:
    """Whoever reads it has a damaged log: what the fact is, where, and what it met."""
    checks = after(defined(UP, 5), removed("up", UP_VERSION, 7, 5))
    says = rf"^no CheckRemoved of {UP_IDENTITY} at LSN 9: 'up' is undefined$"
    with pytest.raises(ValueError, match=says):
        checks.apply(removed("up", UP_VERSION, 9, 5))


def test_a_second_removal_is_refused() -> None:
    checks = after(defined(UP, 100), defined(CPU_90, 200), removed("up", UP_VERSION, 300, 100))
    refused(checks, NotDefined, lambda: checks.remove("up", UP_VERSION, AT))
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
    refused(checks, InvalidDefinition, lambda: checks.define(definition, AT))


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
    assert whole.in_force("cpu_high") == held(OTHER_CPU, 300)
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


def test_a_fact_refused_leaves_the_next_one_as_it_would_have_been() -> None:
    checks = after(defined(CPU_90, 100))
    refused(checks, ValueError, lambda: checks.apply(defined(CPU_90, 200, 100)))
    refused(checks, ValueError, lambda: checks.apply(removed("cpu_high", CPU_80_VERSION, 300, 100)))
    assert checks.remove("cpu_high", CPU_90_VERSION, AT)[1] == 100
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
    assert checks.in_force("up") == held(OTHER_SEMANTICS, 100)
    assert checks.remove("up", OTHER_VERSION, AT) == (CheckRemoved("up", OTHER_VERSION, AT), 100)
    # `define` refuses its bytes as news (above). In force they are none: the repeat of what
    # is there is answered before anything is judged.
    assert checks.define(OTHER_SEMANTICS, AT) is None

    fact = checks.define(UP, AT)
    assert fact == CheckDefined("up", UP_VERSION, UP, AT)
    assert ended(checks, Recorded(200, fact, context=(100,))) == OTHER_SEMANTICS_IDENTITY


# --- the limit --------------------------------------------------------------------------------


def one_of_many(number: int) -> bytes:
    """Of semantics nobody implements here, for its few bytes: a definition is parsed as its
    fact is made, and 100,000 of `UP`'s size would take most of this file's time."""
    return b'{"name":"check_%06d","semantics":2}' % number


FIRST = up_with(name=b'"check_000000"')
FIRST_VERSION = hashlib.sha256(FIRST).hexdigest()[:16]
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
    assert looped.define(UP, AT) == CheckDefined("up", UP_VERSION, UP, AT)
    checks = restored(one_short)
    last = checks.define(UP, AT)
    assert last == CheckDefined("up", UP_VERSION, UP, AT)
    checks.apply(Recorded(200_000, last))
    refused(checks, TooManyChecks, lambda: checks.define(CPU_90, AT))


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
    refused(full, TooManyChecks, lambda: full.define(CPU_90, AT))
    assert full.define(UP, AT) is None  # in force already
    refused(full, InvalidDefinition, lambda: full.define(b"{}", AT))
    for lsn, definition in ((200_001, OTHER_FIRST), (200_002, FIRST)):  # and back
        fact = full.define(definition, AT)
        replaced = full.in_force("check_000000")
        assert fact is not None
        assert replaced is not None
        full.apply(Recorded(lsn, fact, context=(replaced.lsn,)))
        assert full.in_force("check_000000") == Recorded(lsn, fact)
    refused(full, TooManyChecks, lambda: full.define(CPU_90, AT))


def test_at_the_limit_bytes_no_check_is_built_from_are_refused_for_that(
    full: DefinedChecks,
) -> None:
    """The answer says what is wrong with the request itself: told that there is no room, a
    client would remove a check, send the same bytes again and only then learn of the rest."""
    new = one_of_many(100_000)
    refused(full, InvalidDefinition, lambda: full.define(new, AT))
    refused(full, TooManyChecks, lambda: full.define(CPU_90, AT))  # there is no room either


def test_a_removal_makes_room_for_one(full: DefinedChecks) -> None:
    removal, cited = full.remove("check_000000", FIRST_VERSION, AT)
    refused(full, TooManyChecks, lambda: full.define(CPU_90, AT))  # decided, not yet applied
    full.apply(Recorded(200_001, removal, context=(cited,)))
    fact = full.define(CPU_90, AT)
    assert fact is not None
    full.apply(Recorded(200_002, fact))
    refused(full, TooManyChecks, lambda: full.define(ESCAPED, AT))
    refused(full, TooManyChecks, lambda: full.define(FIRST, AT))  # its place is taken


def test_a_history_past_the_limit_is_applied_and_restored(full: DefinedChecks) -> None:
    """The limit is of the way in. What the log holds was accepted under the limit of its day:
    if `apply` asked too, a release with a lower one could not read the log of the one before."""
    assert ended(full, defined(CPU_90, 200_001)) is None
    assert ended(full, defined(ESCAPED, 200_002)) is None
    again = restored(full.snapshot())
    assert len(again.snapshot()) == 100_002
    assert again.in_force("cpu_high") == held(CPU_90, 200_001)
    # Over it a name that is defined may still be redefined, and one removal is not enough.
    assert again.define(CPU_80, AT) is not None
    another = up_with(name=b'"another"')
    refused(again, TooManyChecks, lambda: again.define(another, AT))
    again.apply(removed("cpu_high", CPU_90_VERSION, 200_003, 200_001))
    refused(again, TooManyChecks, lambda: again.define(another, AT))


# --- the snapshot ------------------------------------------------------------------------------------


def test_a_restored_aggregate_is_the_same_one() -> None:
    """With the LSNs: past retention only the snapshot says what a removal has to cite."""
    original = after(
        defined(CPU_90, 100), defined(CPU_80, 200, 100), defined(CPU_90, 300, 200), defined(UP, 400)
    )
    checks = DefinedChecks()
    checks.restore(original.snapshot())
    assert checks.snapshot() == original.snapshot()
    assert checks.in_force("cpu_high") == held(CPU_90, 300)
    assert checks.define(UP, AT) is None
    refused(checks, NotDefined, lambda: checks.remove("cpu_high", CPU_80_VERSION, AT))
    assert checks.remove("cpu_high", CPU_90_VERSION, AT)[1] == 300
    assert ended(checks, defined(CPU_80, 500, 300)) == CPU_90_IDENTITY
    assert ended(checks, removed("up", UP_VERSION, 600, 400)) == UP_IDENTITY


def test_a_restore_replaces_what_was_defined() -> None:
    """A name of before that stayed would be in force here and in no log."""
    checks = after(defined(UP, 100), defined(CPU_90, 200))
    checks.restore({"cpu_high": defined(CPU_80, 300)})
    assert checks.snapshot() == {"cpu_high": held(CPU_80, 300)}
    assert checks.state("up") is UNDEFINED
    refused(checks, NotDefined, lambda: checks.remove("up", UP_VERSION, AT))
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
    assert checks.define(UP, AT) is not None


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
    assert checks.in_force("up") == held(UP, 100)
    given = after(defined(UP, 100)).snapshot()
    checks.restore(given)
    checks.apply(removed("up", UP_VERSION, 200, 100))
    assert list(given.values()) == [defined(UP, 100)]


def test_two_aggregates_share_nothing() -> None:
    after(defined(UP, 100))
    assert DefinedChecks().state("up") is UNDEFINED
