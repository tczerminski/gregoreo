"""No fact is accepted twice, the same for every kind of fact a bundle may hold.

A client whose answer was lost reports its bundle again. In between somebody else may have
changed the same entity, and the repeat may not undo that. So a report says which one it
replaces, and the bundle up to where its client had read the log. Each test here is asked of
every kind there is (tests/reported_kinds.py): what a kind may do besides is its lifecycle's.
Bundles of several reports are in tests/test_judging_a_bundle.py.
"""

import itertools

import pytest

from gregoreo.facts.domain.bundle import BUNDLE_FACTS, Bundle
from gregoreo.facts.domain.port import RefusalCode
from gregoreo.ingest.domain import entities
from tests.check_facts import AT, HOT_60, HOT_70, NEW, UP
from tests.reported_kinds import (
    END,
    ENDED_ELSEWHERE,
    KINDS,
    OF_OTHER_SEMANTICS,
    Kind,
    Shard,
    define,
    defined,
    refused,
    remove,
)

ANOTHER_IN_FORCE, INVALID_CONTENT = RefusalCode.ANOTHER_IN_FORCE, RefusalCode.INVALID_CONTENT
ENTITY_TWICE, ENDED_SINCE_READ = RefusalCode.ENTITY_TWICE, RefusalCode.ENDED_SINCE_READ
ANOTHER_LOG = RefusalCode.ANOTHER_LOG
ANOTHER_ID = bytes(range(1, 17))

every_kind = pytest.mark.parametrize("kind", KINDS.values(), ids=KINDS.keys())
begins = pytest.mark.parametrize(
    "kind", [k for k in KINDS.values() if k.begins], ids=[n for n, k in KINDS.items() if k.begins]
)
ends = pytest.mark.parametrize(
    "kind",
    [k for k in KINDS.values() if not k.begins],
    ids=[n for n, k in KINDS.items() if not k.begins],
)


def test_there_is_a_row_for_every_kind() -> None:
    rows = list(KINDS.values())
    assert sorted(row.kind for row in rows) == sorted(BUNDLE_FACTS)
    assert all(BUNDLE_FACTS[row.kind].ends is not row.begins for row in rows)


# --- the five rules ----------------------------------------------------------------------------


@begins
@pytest.mark.parametrize("replaces", [500, 900, 0, 1999, END])
def test_the_same_in_force_is_accepted_and_not_written(kind: Kind, replaces: int) -> None:
    """The repeat of a report that was written, whatever it says it replaces: what it asks for
    is so. It is answered with the LSN that the lost answer had."""
    assert kind.same is not None
    shard = Shard(kind.before, kind.same)
    for read_up_to in (0, 500, END):
        verdict = shard.judge(kind.reported(replaces), read_up_to=read_up_to)
        assert verdict == entities.Judged((), {1: 900})


@begins
def test_the_same_in_force_is_accepted_after_an_end_elsewhere(kind: Kind) -> None:
    assert kind.same is not None
    shard = Shard(kind.before, kind.same, *ENDED_ELSEWHERE)
    assert shard.judge(kind.reported(0), read_up_to=0) == entities.Judged((), {1: 900})


@every_kind
def test_a_report_that_names_the_one_in_force_is_written(kind: Kind) -> None:
    shard = Shard(kind.before)
    assert shard.judge(kind.reported(500)) == entities.Judged(((1, kind.event, (500,)),), {})
    # Who names it has read it: what ended elsewhere since is nothing to this report.
    shard.apply(*ENDED_ELSEWHERE)
    verdict = shard.judge(kind.reported(500), read_up_to=500)
    assert verdict == entities.Judged(((1, kind.event, (500,)),), {})


@every_kind
def test_another_in_force_is_refused_with_its_lsn(kind: Kind) -> None:
    """Somebody changed it at 1200: written, the report would undo a change its client never saw."""
    shard = Shard(kind.before, kind.replaced)
    content = kind.content if kind.another is None else HOT_60
    for replaces in (500, 1199, 1201):
        for read_up_to in (500, END):
            verdict = shard.judge(kind.reported(replaces, content), read_up_to=read_up_to)
            assert refused(verdict) == [(1, ANOTHER_IN_FORCE, 1200)]


@begins
def test_a_first_report_about_what_is_in_force_is_refused_with_its_lsn(kind: Kind) -> None:
    """With an end since its client read too: the LSN in force says more than the newest end."""
    shard = Shard(kind.before)
    assert refused(shard.judge(kind.reported(0))) == [(1, ANOTHER_IN_FORCE, 500)]
    shard.apply(*ENDED_ELSEWHERE)
    verdict = shard.judge(kind.reported(0), read_up_to=600)
    assert refused(verdict) == [(1, ANOTHER_IN_FORCE, 500)]


@begins
def test_nothing_in_force_refuses_a_report_that_names_one(kind: Kind) -> None:
    """The entity ended at 1200. Not 19, though the client had not read the end: to read on
    and send the same again would not help it."""
    shard = Shard(kind.before, kind.ended)
    for replaces in (500, 1200, 1999):
        for read_up_to in (500, 1200, END):
            verdict = shard.judge(kind.reported(replaces), read_up_to=read_up_to)
            assert refused(verdict) == [(1, ANOTHER_IN_FORCE, 0)]


@ends
def test_an_end_of_what_has_ended_is_accepted_and_not_written(kind: Kind) -> None:
    """The repeat of a removal, or a second person's: what it asks for is so. Up to the end
    of the log, whatever the client had read."""
    for shard in (Shard(kind.before, kind.ended), Shard()):
        for replaces in (500, 1199, END):
            for read_up_to in (0, 500, END):
                verdict = shard.judge(kind.reported(replaces), read_up_to=read_up_to)
                assert verdict == entities.Judged((), {1: 0})


@every_kind
def test_a_report_that_names_what_no_log_held_yet_is_refused(kind: Kind) -> None:
    """It names an LSN with no fact yet, so it fits nothing, not even what is so
    already. Accepted, its repeat would end whatever is written there."""
    shards = [(Shard(), 0), (Shard(kind.before, kind.ended), 0), (Shard(kind.before), 500)]
    if kind.same is not None:
        shards.append((Shard(kind.before, kind.same), 900))
    for shard, in_force in shards:
        for replaces in (END + 1, 2**64 - 1):
            for read_up_to in (0, END):
                verdict = shard.judge(kind.reported(replaces), read_up_to=read_up_to)
                assert refused(verdict) == [(1, ANOTHER_IN_FORCE, in_force)]


@ends
def test_an_end_that_names_nothing_is_refused(kind: Kind) -> None:
    for shard in (Shard(kind.before), Shard(kind.before, kind.ended), Shard()):
        assert refused(shard.judge(kind.reported(0))) == [(1, INVALID_CONTENT, 0)]


@begins
def test_a_first_report_passes_only_if_nothing_ended_since_it_was_read(kind: Kind) -> None:
    """Nothing in force does not say that nothing was: the entity may have been made by this
    very report and ended by somebody since. One number is kept for all entities, so the end of
    any other refuses it too."""
    first = ((1, kind.event, ()),)
    for shard in (Shard(*ENDED_ELSEWHERE), Shard(kind.before, kind.ended)):
        for read_up_to in (1200, 1999, END):
            verdict = shard.judge(kind.reported(0), read_up_to=read_up_to)
            assert verdict == entities.Judged(first, {})
        for read_up_to in (1199, 0):
            verdict = shard.judge(kind.reported(0), read_up_to=read_up_to)
            assert refused(verdict) == [(1, ENDED_SINCE_READ, 1200)]
    assert Shard().judge(kind.reported(0), read_up_to=0, end=0) == entities.Judged(first, {})


# --- the bundle's own two numbers ----------------------------------------------------------------


@every_kind
def test_read_up_to_beyond_the_end_refuses_the_whole_bundle(kind: Kind) -> None:
    """Such a client has read another log than this one, so nothing it says is judged."""
    shard = Shard(kind.before, *ENDED_ELSEWHERE)
    for report in (kind.reported(500), kind.reported(0), kind.reported(1, b"\xff")):
        verdict = shard.judge(report, define(UP), read_up_to=END + 1)
        assert refused(verdict) == [(1, ENDED_SINCE_READ, 1200)]
    assert isinstance(shard.judge(kind.reported(500)), entities.Judged)
    assert refused(Shard().judge(kind.reported(500), read_up_to=1, end=0)) == [
        (1, ENDED_SINCE_READ, 0)
    ]


@every_kind
def test_another_log_s_id_refuses_the_whole_bundle(kind: Kind) -> None:
    shard = Shard(kind.before, *ENDED_ELSEWHERE)
    for report in (kind.reported(500), kind.reported(0), kind.reported(1, b"\xff")):
        for read_up_to in (0, END, END + 1):  # beyond the end too: the id is asked first
            verdict = shard.judge(report, define(UP), read_up_to=read_up_to, log_id=ANOTHER_ID)
            assert refused(verdict) == [(1, ANOTHER_LOG, 0)]


# --- the content -----------------------------------------------------------------------------------


@every_kind
def test_content_that_names_no_entity_is_refused(kind: Kind) -> None:
    for shard in (Shard(), Shard(kind.before)):
        for content in kind.no_entity:
            for replaces in (0, 500, 999):
                verdict = shard.judge(kind.reported(replaces, content))
                assert refused(verdict) == [(1, INVALID_CONTENT, 0)]


@pytest.mark.parametrize(
    ("kind", "content"),
    [(k, k.not_valid) for k in KINDS.values() if k.not_valid is not None],
    ids=[name for name, k in KINDS.items() if k.not_valid is not None],
)
def test_content_that_is_refused_is_refused_after_the_rules(kind: Kind, content: bytes) -> None:
    """Which are asked first: its bytes may be in force since an earlier release, and
    sent again they are no news."""
    held = Shard(kind.before)
    assert refused(held.judge(kind.reported(500, content))) == [(1, INVALID_CONTENT, 0)]
    assert refused(Shard().judge(kind.reported(0, content))) == [(1, INVALID_CONTENT, 0)]
    # A report that is refused by the rules is not looked into.
    assert refused(held.judge(kind.reported(499, content))) == [(1, ANOTHER_IN_FORCE, 500)]
    ended = Shard(*ENDED_ELSEWHERE)
    verdict = ended.judge(kind.reported(0, content), read_up_to=1199)
    assert refused(verdict) == [(1, ENDED_SINCE_READ, 1200)]

    in_force = Shard(kind.before, defined(content, 900, 500))
    for replaces in (0, 500, 900):
        assert in_force.judge(kind.reported(replaces, content)) == entities.Judged((), {1: 900})
    # And what is in force of an earlier release can be replaced and ended.
    assert isinstance(in_force.judge(kind.reported(900)), entities.Judged)
    assert isinstance(in_force.judge(remove("hot", 900)), entities.Judged)


@every_kind
def test_content_of_the_most_bytes_is_judged(kind: Kind) -> None:
    size, content = kind.greatest
    assert len(content) == size
    verdict = Shard().judge(kind.reported(0 if kind.begins else 1, content))
    assert isinstance(verdict, entities.Judged)
    assert len(verdict.written) == (1 if kind.begins else 0)


# --- two reports about one entity -----------------------------------------------------------------


def _about_hot() -> dict[str, Bundle.Report]:
    """Reports about the entity of the rows, each of which passes alone."""
    found = {name: kind.reported(500) for name, kind in KINDS.items()}
    return found | {"the definition in force": define(HOT_60, 0)}


@pytest.mark.parametrize(("first", "second"), list(itertools.product(_about_hot(), repeat=2)))
def test_a_second_report_about_one_entity_refuses_the_bundle(first: str, second: str) -> None:
    """Which of two holds would be a matter of their order, and the second could not name the
    first, which has no LSN yet. So also for one that would not be written."""
    shard, reports = Shard(KINDS["a definition of a check"].before), _about_hot()
    pair = reports[first], reports[second]
    assert all(isinstance(shard.judge(report), entities.Judged) for report in pair)
    assert refused(shard.judge(*pair)) == [(2, ENTITY_TWICE, 0)]
    assert refused(shard.judge(define(UP), pair[0], define(NEW), *pair)) == [
        (4, ENTITY_TWICE, 0),
        (5, ENTITY_TWICE, 0),
    ]


@ends
def test_a_report_s_own_fault_is_named_before_that_it_is_the_second(kind: Kind) -> None:
    """One place has one code. And a report that is refused is about its entity all the same."""
    shard, nothing = Shard(kind.before), kind.reported(0)
    twice = [(1, INVALID_CONTENT, 0), (2, INVALID_CONTENT, 0)]
    assert refused(shard.judge(nothing, nothing)) == twice
    assert refused(shard.judge(define(HOT_60), nothing)) == [(2, INVALID_CONTENT, 0)]
    assert refused(shard.judge(nothing, define(HOT_60))) == [
        (1, INVALID_CONTENT, 0),
        (2, ENTITY_TWICE, 0),
    ]


def test_content_that_is_refused_is_about_the_entity_it_names_if_it_names_one() -> None:
    """Of semantics not implemented a definition has a name all the same. Of those that are,
    one that is not valid names nothing, however well its name can be seen."""
    shard, sound = Shard(defined(HOT_60, 500)), define(HOT_70, 500)
    unnamed = define(HOT_70.replace(b'"type":"threshold"', b'"type":"another"'), 500)
    assert refused(shard.judge(unnamed, sound)) == [(1, INVALID_CONTENT, 0)]
    assert refused(shard.judge(define(OF_OTHER_SEMANTICS, 500), sound)) == [
        (1, INVALID_CONTENT, 0),
        (2, ENTITY_TWICE, 0),
    ]


# --- a data directory made again ------------------------------------------------------------------


@every_kind
def test_a_directory_made_again_takes_nothing_reported_to_the_one_before(kind: Kind) -> None:
    """From one config two directories get the same facts at the same LSNs: only the id says
    that a fact in force at 500 is not the one the client read."""
    one, two = Shard(kind.before), Shard(kind.before)
    for report in (kind.reported(500), define(NEW)):
        assert isinstance(one.judge(report, read_up_to=500), entities.Judged)
        verdict = two.judge(report, read_up_to=500, log_id=ANOTHER_ID)
        assert refused(verdict) == [(1, ANOTHER_LOG, 0)]


# --- the time -------------------------------------------------------------------------------------


@every_kind
def test_what_is_written_has_the_time_it_was_judged_at(kind: Kind) -> None:
    verdict = Shard(kind.before).judge(kind.reported(500), at=AT + 7)
    assert isinstance(verdict, entities.Judged)
    [(place, event, cited)] = verdict.written
    assert (place, event.at, cited) == (1, AT + 7, (500,))
    assert event.identity == kind.event.identity
