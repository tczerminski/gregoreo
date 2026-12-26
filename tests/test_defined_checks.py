"""The lifecycle of a check's name, `DefinedChecks`: which definition of it is in force.

`define` and `remove` decide which fact `ingest` writes, and `apply` alone changes the
state, live and at a replay. What is held here: the table and its drawing, each of its
rows, every refusal with the state equal before and after, and the LSN a removal cites as
its cause, which is that of the definition in force and of no earlier life of the name.
Random histories against a model are in tests/test_defined_checks_machine.py.

The identities are those of tests/check_facts.py, worked out with `sha256sum`.
"""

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
    OTHER_SEMANTICS,
    OTHER_SEMANTICS_IDENTITY,
    UP,
    UP_IDENTITY,
)
from tests.drawn_definitions import up_with

ROOT = Path(__file__).resolve().parent.parent
UNDEFINED, DEFINED = DefinedChecks.State.UNDEFINED, DefinedChecks.State.DEFINED
UP_VERSION = "e1b2d5cd41b197ca"
CPU_90_VERSION = "f28eb6c4bca665e9"
CPU_80_VERSION = "090f20e6dd22216f"
OTHER_VERSION = "f9d3c1cecf6ccd32"

type Fact = Recorded[CheckDefined] | Recorded[CheckRemoved]


def defined(definition: bytes, lsn: int) -> Recorded[CheckDefined]:
    return Recorded(lsn, CheckDefined.of(definition, AT))


def removed(check: str, version: str, lsn: int) -> Recorded[CheckRemoved]:
    return Recorded(lsn, CheckRemoved(check, version, AT))


def after(*facts: Fact) -> DefinedChecks:
    """The checks as these facts leave them, as a replay of them would."""
    checks = DefinedChecks()
    for fact in facts:
        checks.apply(fact)
    return checks


def held(checks: DefinedChecks) -> dict[str, Recorded[CheckDefined]]:
    """The snapshot by identity, whatever its own keys are."""
    return {entry.event.identity: entry for entry in checks.snapshot().values()}


def refused(checks: DefinedChecks, kind: type[ValueError], act: Callable[[], object]) -> None:
    """`act` raises exactly `kind` and leaves what is defined as it was."""
    names = ("up", "cpu_high", "down")
    before = held(checks), [(checks.state(n), checks.in_force(n)) for n in names]
    with pytest.raises(kind) as raised:
        act()
    if kind is not ValueError:  # `apply` promises no more than a ValueError
        assert raised.type is kind
    assert (held(checks), [(checks.state(n), checks.in_force(n)) for n in names]) == before


# --- the table ----------------------------------------------------------------------------

TABLE = {
    (UNDEFINED, CheckDefined): (DEFINED, "reported", ()),
    (DEFINED, CheckDefined): (DEFINED, "reported", ()),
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
    assert checks.apply(Recorded(100, fact)) is None
    assert checks.state("up") is DEFINED
    assert checks.in_force("up") == Recorded(100, fact)

    first = checks.define(CPU_90, AT + 1)
    assert first == CheckDefined("cpu_high", CPU_90_VERSION, CPU_90, AT + 1)
    assert checks.apply(Recorded(200, first)) is None

    second = checks.define(CPU_80, AT + 2)
    assert second == CheckDefined("cpu_high", CPU_80_VERSION, CPU_80, AT + 2)
    assert checks.apply(Recorded(300, second)) == CPU_90_IDENTITY
    assert checks.state("cpu_high") is DEFINED
    assert checks.in_force("cpu_high") == Recorded(300, second)
    assert held(checks) == {
        UP_IDENTITY: Recorded(100, fact),
        CPU_80_IDENTITY: Recorded(300, second),
    }

    removal, cited = checks.remove("up", UP_VERSION, AT + 3)
    assert removal == CheckRemoved("up", UP_VERSION, AT + 3)
    assert cited == 100
    assert checks.apply(Recorded(400, removal)) == UP_IDENTITY
    assert checks.state("up") is UNDEFINED
    assert checks.in_force("up") is None
    assert held(checks) == {CPU_80_IDENTITY: Recorded(300, second)}


def test_a_decision_changes_nothing_until_it_is_applied() -> None:
    """Between the two the fact is written and synced. If that fails nothing happened, so the
    same question asked again has the same answer."""
    checks = after(defined(CPU_90, 100))
    before = held(checks)
    for _ in range(2):
        assert checks.define(UP, AT) == CheckDefined("up", UP_VERSION, UP, AT)
        assert checks.define(CPU_80, AT) == CheckDefined("cpu_high", CPU_80_VERSION, CPU_80, AT)
        assert checks.remove("cpu_high", CPU_90_VERSION, AT) == (
            CheckRemoved("cpu_high", CPU_90_VERSION, AT),
            100,
        )
        assert held(checks) == before
        assert checks.state("up") is UNDEFINED
        assert checks.in_force("up") is None
        assert checks.state("cpu_high") is DEFINED
        assert checks.in_force("cpu_high") == defined(CPU_90, 100)


def test_a_definition_in_force_is_no_new_fact() -> None:
    """The repeat of a definition whose acknowledgement was lost, at a later time, too."""
    checks = after(defined(UP, 100))
    assert checks.define(UP, AT) is None
    assert checks.define(UP, AT + 60_000) is None
    assert checks.in_force("up") == defined(UP, 100)


def test_a_definition_no_longer_in_force_is_a_new_fact() -> None:
    checks = after(defined(CPU_90, 100), defined(CPU_80, 200))
    assert checks.define(CPU_80, AT) is None
    assert checks.define(CPU_90, AT) == CheckDefined("cpu_high", CPU_90_VERSION, CPU_90, AT)


# --- one identity, several lives --------------------------------------------------------------


def test_a_redefinition_back_is_cited_by_its_newest_definition() -> None:
    """One identity has two definitions in the log, and the first of them is over: a removal
    that cited it would name a cause that another definition had already ended."""
    checks = after(defined(CPU_90, 100), defined(CPU_80, 200))
    assert checks.apply(defined(CPU_90, 300)) == CPU_80_IDENTITY
    assert checks.in_force("cpu_high") == defined(CPU_90, 300)
    assert held(checks) == {CPU_90_IDENTITY: defined(CPU_90, 300)}
    assert checks.remove("cpu_high", CPU_90_VERSION, AT)[1] == 300


def test_a_definition_after_a_removal_is_a_new_life() -> None:
    checks = after(defined(UP, 100), removed("up", UP_VERSION, 200))
    again = checks.define(UP, AT)
    assert again == CheckDefined("up", UP_VERSION, UP, AT)
    assert checks.apply(Recorded(300, again)) is None  # the first life closed at 200
    assert checks.in_force("up") == Recorded(300, again)
    removal, cited = checks.remove("up", UP_VERSION, AT)
    assert cited == 300
    assert checks.apply(Recorded(400, removal)) == UP_IDENTITY
    assert held(checks) == {}


def test_another_definition_after_a_removal_closes_nothing() -> None:
    checks = after(defined(CPU_90, 100), removed("cpu_high", CPU_90_VERSION, 200))
    assert checks.apply(defined(CPU_80, 300)) is None
    assert held(checks) == {CPU_80_IDENTITY: defined(CPU_80, 300)}


def test_a_name_may_look_like_an_identity() -> None:
    """A name may hold an "@", so an identity cannot be cut in two at the first one, and a
    check named as another's identity is another check."""
    like = up_with(name=f'"{UP_IDENTITY}"'.encode())
    checks = after(defined(UP, 100))
    fact = checks.define(like, AT)
    assert fact is not None
    assert fact.check == UP_IDENTITY
    assert checks.apply(Recorded(200, fact)) is None
    assert checks.in_force("up") == defined(UP, 100)
    removal, cited = checks.remove(UP_IDENTITY, fact.version, AT)
    assert cited == 200
    assert checks.apply(Recorded(300, removal)) == f"{UP_IDENTITY}@{fact.version}"
    assert checks.state("up") is DEFINED


def test_a_name_past_ascii_is_a_name() -> None:
    name, version = ESCAPED_IDENTITY.split("@")
    checks = after(defined(ESCAPED, 100))
    assert checks.state(name) is DEFINED
    removal, cited = checks.remove(name, version, AT)
    assert cited == 100
    assert checks.apply(Recorded(200, removal)) == ESCAPED_IDENTITY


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
    checks = after(defined(UP, 100), defined(CPU_90, 200), defined(CPU_80, 300))
    refused(checks, NotDefined, lambda: checks.remove(check, version, AT))
    refused(checks, ValueError, lambda: checks.apply(removed(check, version, 400)))
    assert checks.remove("up", UP_VERSION, AT)[1] == 100  # still answered


def test_a_removal_from_nothing_is_refused() -> None:
    checks = DefinedChecks()
    refused(checks, NotDefined, lambda: checks.remove("up", UP_VERSION, AT))
    refused(checks, ValueError, lambda: checks.apply(removed("up", UP_VERSION, 100)))


def test_a_second_removal_is_refused() -> None:
    checks = after(defined(UP, 100), defined(CPU_90, 200), removed("up", UP_VERSION, 300))
    refused(checks, NotDefined, lambda: checks.remove("up", UP_VERSION, AT))
    refused(checks, ValueError, lambda: checks.apply(removed("up", UP_VERSION, 400)))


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


@pytest.mark.parametrize("lsn", [100, 200])
def test_a_fact_that_defines_what_is_in_force_is_refused(lsn: int) -> None:
    """`ingest` writes no such fact, so a log that holds one is damaged."""
    checks = after(defined(UP, 100))
    refused(checks, ValueError, lambda: checks.apply(defined(UP, lsn)))


def test_a_fact_refused_leaves_the_next_one_as_it_would_have_been() -> None:
    checks = after(defined(CPU_90, 100))
    refused(checks, ValueError, lambda: checks.apply(defined(CPU_90, 200)))
    refused(checks, ValueError, lambda: checks.apply(removed("cpu_high", CPU_80_VERSION, 300)))
    assert checks.remove("cpu_high", CPU_90_VERSION, AT)[1] == 100
    assert checks.apply(defined(CPU_80, 400)) == CPU_90_IDENTITY


@pytest.mark.parametrize("without", [[], [defined(CPU_90, 100)]])
def test_without_its_definition_a_removal_is_refused(without: list[Fact]) -> None:
    """The counterfactual of the role `defined`. In the second history the name is defined all
    the same: what a removal needs is the definition it cites, not any one of that name."""
    removal = removed("cpu_high", CPU_80_VERSION, 300)
    whole = after(defined(CPU_90, 100), defined(CPU_80, 200), removal)
    assert whole.state("cpu_high") is UNDEFINED
    checks = after(*without)
    refused(checks, ValueError, lambda: checks.apply(removal))


# --- a definition of other semantics -------------------------------------------------------------


def test_a_stored_definition_of_other_semantics_is_in_force_like_any() -> None:
    """The log outlives a release: what an earlier one defined is still defined, though no
    check can be built from it here, and it can be removed and replaced."""
    checks = after(defined(OTHER_SEMANTICS, 100))
    assert checks.state("up") is DEFINED
    assert checks.in_force("up") == defined(OTHER_SEMANTICS, 100)
    assert checks.remove("up", OTHER_VERSION, AT) == (CheckRemoved("up", OTHER_VERSION, AT), 100)

    fact = checks.define(UP, AT)
    assert fact == CheckDefined("up", UP_VERSION, UP, AT)
    assert checks.apply(Recorded(200, fact)) == OTHER_SEMANTICS_IDENTITY


# --- the limit --------------------------------------------------------------------------------------


def one_of_many(number: int) -> bytes:
    return up_with(name=b'"check_%05d"' % number)


@pytest.fixture(scope="module")
def many() -> list[Recorded[CheckDefined]]:
    """10,000 definitions, a name each. Made once: each is parsed as it is made."""
    return [defined(one_of_many(number), 100 + number) for number in range(10_000)]


def test_the_limit_is_ten_thousand_names(many: list[Recorded[CheckDefined]]) -> None:
    assert MAX_CHECKS == 10_000
    checks = after(*many[:-1])
    last = checks.define(many[-1].event.definition, AT)  # the 10,000th has a place
    assert last == many[-1].event
    checks.apply(Recorded(20_000, last))
    assert len(checks.snapshot()) == 10_000
    refused(checks, TooManyChecks, lambda: checks.define(UP, AT))


def test_at_the_limit_only_a_new_name_is_refused(many: list[Recorded[CheckDefined]]) -> None:
    checks = after(*many)
    assert checks.define(many[0].event.definition, AT) is None  # in force already
    refused(checks, InvalidDefinition, lambda: checks.define(b"{}", AT))

    # A name counts once, however often it is redefined, and in either direction.
    other = up_with(name=b'"check_00000"', threshold=b"0.75")
    for lsn, definition, closing in (
        (20_000, other, many[0].event.identity),
        (20_001, many[0].event.definition, CheckDefined.of(other, AT).identity),
    ):
        fact = checks.define(definition, AT)
        assert fact is not None
        assert checks.apply(Recorded(lsn, fact)) == closing
    assert len(checks.snapshot()) == 10_000
    refused(checks, TooManyChecks, lambda: checks.define(UP, AT))


def test_redefinitions_take_no_place(many: list[Recorded[CheckDefined]]) -> None:
    """One name short of the limit, with a name redefined: there is a place still."""
    checks = after(*many[:-1], defined(up_with(name=b'"check_00000"', threshold=b"0.75"), 20_000))
    assert checks.define(UP, AT) is not None


def test_a_removal_makes_room_for_one(many: list[Recorded[CheckDefined]]) -> None:
    checks = after(*many)
    gone = many[5_000].event
    removal, _ = checks.remove(gone.check, gone.version, AT)
    refused(checks, TooManyChecks, lambda: checks.define(UP, AT))  # decided, not yet applied
    checks.apply(Recorded(20_000, removal))
    fact = checks.define(UP, AT)
    assert fact is not None
    checks.apply(Recorded(20_001, fact))
    refused(checks, TooManyChecks, lambda: checks.define(CPU_90, AT))
    refused(checks, TooManyChecks, lambda: checks.define(gone.definition, AT))  # its place is taken


def test_the_limit_holds_after_a_restore(many: list[Recorded[CheckDefined]]) -> None:
    checks = DefinedChecks()
    checks.restore(after(*many).snapshot())
    refused(checks, TooManyChecks, lambda: checks.define(UP, AT))
    gone = many[0].event
    checks.apply(removed(gone.check, gone.version, 20_000))
    assert checks.define(UP, AT) is not None


# --- the snapshot ------------------------------------------------------------------------------------


def test_a_restored_aggregate_is_the_same_one() -> None:
    """With the LSNs: past retention only the snapshot says what a removal has to cite."""
    original = after(
        defined(CPU_90, 100), defined(CPU_80, 200), defined(CPU_90, 300), defined(UP, 400)
    )
    checks = DefinedChecks()
    checks.restore(original.snapshot())
    assert checks.snapshot() == original.snapshot()
    assert checks.in_force("cpu_high") == defined(CPU_90, 300)
    assert checks.define(UP, AT) is None
    refused(checks, NotDefined, lambda: checks.remove("cpu_high", CPU_80_VERSION, AT))
    assert checks.remove("cpu_high", CPU_90_VERSION, AT)[1] == 300
    assert checks.apply(defined(CPU_80, 500)) == CPU_90_IDENTITY
    assert checks.apply(removed("up", UP_VERSION, 600)) == UP_IDENTITY


def test_nothing_defined_is_an_empty_snapshot() -> None:
    assert DefinedChecks().snapshot() == {}
    assert after(defined(UP, 100), removed("up", UP_VERSION, 200)).snapshot() == {}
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
    assert held(checks) == {UP_IDENTITY: defined(UP, 100), CPU_90_IDENTITY: defined(CPU_90, 200)}


def test_what_was_restored_from_changes_nothing_later() -> None:
    source = after(defined(UP, 100)).snapshot()
    checks = DefinedChecks()
    checks.restore(source)
    source.clear()
    assert checks.in_force("up") == defined(UP, 100)
    given = after(defined(UP, 100)).snapshot()
    checks.restore(given)
    checks.apply(removed("up", UP_VERSION, 200))
    assert list(given.values()) == [defined(UP, 100)]


def test_two_aggregates_share_nothing() -> None:
    after(defined(UP, 100))
    assert DefinedChecks().state("up") is UNDEFINED
