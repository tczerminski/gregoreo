"""A bundle is judged as a whole, against the state before it, and changes nothing.

`Entities.judge` answers which facts are to be written, with what each cites, and which are
so already, or every refusal there is. What one report alone is answered is in
tests/test_reported_kinds.py, for each kind; here are the examples that the rule exists for,
the bundles of several reports and the limits. The count of checks has its limit's tests in
tests/test_defined_checks.py, where a shard with 100,000 of them stands already. Two clients
over random histories are in tests/test_two_clients_machine.py.
"""

import hashlib
import re
from collections import Counter
from collections.abc import Sequence
from dataclasses import replace

import pytest
from hypothesis import event, given, settings
from hypothesis import strategies as st

from gregoreo.facts.domain.bundle import BUNDLE_FACTS, Bundle
from gregoreo.facts.domain.checks.definition import CheckDefined, CheckRemoved
from gregoreo.facts.domain.events import Recorded
from gregoreo.facts.domain.port import RefusalCode
from gregoreo.ingest.domain import defined_checks, entities
from gregoreo.ingest.domain.defined_checks import DefinedChecks
from gregoreo.ingest.domain.entities import Entities, IllegalFact
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests.check_facts import (
    AT,
    CPU_80,
    CPU_90,
    HOT_60,
    HOT_60_IDENTITY,
    HOT_65,
    HOT_65_IDENTITY,
    HOT_70,
    HOT_70_IDENTITY,
    NEW,
    NEW_IDENTITY,
    UP,
    UP_07,
    UP_IDENTITY,
)
from tests.drawn_definitions import up_with
from tests.reported_kinds import (
    END,
    ENDED_ELSEWHERE,
    LOG_ID,
    OF_ONE_IDENTITY,
    OF_OTHER_SEMANTICS,
    ONE_IDENTITY,
    REMOVED,
    Entry,
    Shard,
    Verdict,
    define,
    defined,
    holds_bytes,
    refused,
    remove,
    removed,
)

ANOTHER_IN_FORCE, INVALID_CONTENT = RefusalCode.ANOTHER_IN_FORCE, RefusalCode.INVALID_CONTENT
ENTITY_TWICE, NO_ROOM = RefusalCode.ENTITY_TWICE, RefusalCode.NO_ROOM
ENDED_SINCE_READ, ANOTHER_LOG = RefusalCode.ENDED_SINCE_READ, RefusalCode.ANOTHER_LOG


def fact(definition: bytes) -> CheckDefined:
    return CheckDefined.of(definition, AT)


def removal(identity: str) -> CheckRemoved:
    check, version = identity.split("@")
    return CheckRemoved(check, version, AT)


# --- a repeat, and what somebody did before it ----------------------------------------------------


def test_a_repeat_of_a_redefinition_undoes_nobody_s_change() -> None:
    """`hot` is redefined at 900, the answer is lost, and the client sends the same again."""
    shard = Shard(defined(HOT_60, 500))
    sent = define(HOT_65, 500)
    first = shard.judge(sent, read_up_to=500, end=800)
    assert first == entities.Judged(((1, fact(HOT_65), (500,)),), {})

    shard.apply(defined(HOT_65, 900, 500))
    assert shard.judge(sent, read_up_to=500) == entities.Judged((), {1: 900})

    changed = Shard(defined(HOT_60, 500), defined(HOT_65, 900, 500), defined(HOT_70, 1200, 900))
    assert refused(changed.judge(sent, read_up_to=500)) == [(1, ANOTHER_IN_FORCE, 1200)]
    # Changed and changed back, what it asks for is so again, by somebody else's fact.
    changed.apply(defined(HOT_65, 1300, 1200))
    assert changed.judge(sent, read_up_to=500) == entities.Judged((), {1: 1300})
    # Somebody took the first one back: its bytes are those the client knew, its LSN is not.
    back = Shard(defined(HOT_60, 500), defined(HOT_65, 900, 500), defined(HOT_60, 1200, 900))
    assert refused(back.judge(sent, read_up_to=500)) == [(1, ANOTHER_IN_FORCE, 1200)]

    shard.apply(removed(HOT_65_IDENTITY, 1200, 900))
    assert refused(shard.judge(sent, read_up_to=500)) == [(1, ANOTHER_IN_FORCE, 0)]


def test_a_repeat_of_a_first_definition_brings_no_removed_check_back() -> None:
    """Nothing is in force and the report says that it replaces nothing, which is true twice."""
    shard = Shard()
    sent = define(NEW)
    first = shard.judge(sent, read_up_to=800, end=850)
    assert first == entities.Judged(((1, fact(NEW), ()),), {})
    shard.apply(defined(NEW, 900), removed(NEW_IDENTITY, 1200, 900))
    assert refused(shard.judge(sent, read_up_to=800)) == [(1, ENDED_SINCE_READ, 1200)]
    # Whoever has read the removal may define it anew.
    assert isinstance(shard.judge(sent, read_up_to=1200), entities.Judged)


def test_a_repeat_of_a_removal_removes_nothing_defined_since() -> None:
    shard = Shard(defined(HOT_60, 500))
    sent = remove("hot", 500)
    assert shard.judge(sent) == entities.Judged(((1, removal(HOT_60_IDENTITY), (500,)),), {})
    shard.apply(removed(HOT_60_IDENTITY, 900, 500))
    assert shard.judge(sent, read_up_to=500) == entities.Judged((), {1: 0})
    shard.apply(defined(HOT_60, 1200))  # the very same definition: a life of its own
    assert refused(shard.judge(sent, read_up_to=500)) == [(1, ANOTHER_IN_FORCE, 1200)]


def test_a_repeat_of_a_rename_undoes_no_part_of_what_came_after() -> None:
    """[remove `hot`, define `new`] is written at 900 and 933. Its own removal is the newest
    end, above what its client had read, and yet its repeat is no news."""
    bundle = remove("hot", 500), define(NEW)
    shard = Shard(defined(HOT_60, 500))
    assert shard.judge(*bundle, read_up_to=500) == entities.Judged(
        ((1, removal(HOT_60_IDENTITY), (500,)), (2, fact(NEW), ())), {}
    )
    shard.apply(removed(HOT_60_IDENTITY, 900, 500), defined(NEW, 933))
    assert shard.judge(*bundle, read_up_to=500) == entities.Judged((), {1: 0, 2: 933})
    # The one is removed: the other alone would pass, and nothing of the bundle does.
    shard.apply(removed(NEW_IDENTITY, 1200, 933))
    assert refused(shard.judge(*bundle, read_up_to=500)) == [(2, ENDED_SINCE_READ, 1200)]
    # Taken back whole.
    shard.apply(defined(HOT_60, 1300))
    assert refused(shard.judge(*bundle, read_up_to=500)) == [
        (1, ANOTHER_IN_FORCE, 1300),
        (2, ENDED_SINCE_READ, 1200),
    ]


def test_a_report_that_was_no_news_the_first_time_undoes_nothing_either() -> None:
    """Accepted without a write, a report has no LSN of its own that a repeat could miss."""
    same = define(HOT_65, 500)  # somebody defined the same at 900
    shard = Shard(defined(HOT_60, 500), defined(HOT_65, 900, 500))
    assert shard.judge(same, read_up_to=500, end=1000) == entities.Judged((), {1: 900})
    shard.apply(defined(HOT_70, 1200, 900))
    assert refused(shard.judge(same, read_up_to=500)) == [(1, ANOTHER_IN_FORCE, 1200)]

    gone = remove("hot", 500)  # somebody removed it at 900
    shard = Shard(defined(HOT_60, 500), removed(HOT_60_IDENTITY, 900, 500))
    assert shard.judge(gone, read_up_to=500, end=1000) == entities.Judged((), {1: 0})
    shard.apply(defined(HOT_70, 1200))
    assert refused(shard.judge(gone, read_up_to=500)) == [(1, ANOTHER_IN_FORCE, 1200)]


def test_a_report_accepted_once_never_matches_one_written_later() -> None:
    """65 is in force at 900 and a faulty client reports it again as replacing 2500, where
    the log has not come yet. Taken as so already, its repeat would name another's 70, which
    comes to lie at 2500, and undo it."""
    shard = Shard(defined(HOT_65, 900))
    sent = define(HOT_65, 2500)
    assert refused(shard.judge(sent, end=2000)) == [(1, ANOTHER_IN_FORCE, 900)]
    assert refused(shard.judge(sent, define(b"{"), end=2000)) == [
        (1, ANOTHER_IN_FORCE, 900),
        (2, INVALID_CONTENT, 0),
    ]
    assert shard.judge(define(HOT_65, 2000), end=2000) == entities.Judged((), {1: 900})
    # So its client was never told that it is accepted, and has no reason to repeat it now,
    # when nothing could tell it from a change of the 70 by somebody who has seen it.
    shard.apply(defined(HOT_70, 2500, 900))
    assert shard.judge(sent, end=3000) == entities.Judged(((1, fact(HOT_65), (2500,)),), {})


def test_a_removal_of_the_empty_name_is_answered_as_any() -> None:
    """No definition has that name, so nothing can be in force by it."""
    for definition in (up_with(name=b'""'), b'{"name":"","semantics":2}'):
        assert refused(Shard().judge(define(definition))) == [(1, INVALID_CONTENT, 0)]
    shard = Shard(defined(UP, 500))
    assert shard.judge(remove("", 500)) == entities.Judged((), {1: 0})
    assert refused(shard.judge(remove("", 0))) == [(1, INVALID_CONTENT, 0)]


def test_two_clients_that_replace_the_same_fact_are_not_both_written() -> None:
    shard = Shard(defined(HOT_60, 500))
    one, other = define(HOT_65, 500), define(HOT_70, 500)
    assert isinstance(shard.judge(one), entities.Judged)
    assert isinstance(shard.judge(other), entities.Judged)
    shard.apply(defined(HOT_65, 900, 500))
    assert refused(shard.judge(other)) == [(1, ANOTHER_IN_FORCE, 900)]


# --- two definitions of one identity ----------------------------------------------------------------


@pytest.mark.parametrize(("held", "other"), [OF_ONE_IDENTITY, OF_ONE_IDENTITY[::-1]])
def test_another_definition_of_the_identity_in_force_is_refused(held: bytes, other: bytes) -> None:
    """An identity is 64 bits of a hash, and a log that defines the one in force again is
    refused as damaged. Written, this definition would leave a log that never opens again."""
    assert held != other
    assert {f"up@{hashlib.sha256(d).hexdigest()[:16]}" for d in (held, other)} == {ONE_IDENTITY}
    shard = Shard(defined(held, 500))
    assert refused(shard.judge(define(other, 500))) == [(1, INVALID_CONTENT, 0)]
    # With its bundle, as for any other fault.
    assert refused(shard.judge(define(NEW), define(other, 500))) == [(2, INVALID_CONTENT, 0)]
    assert refused(shard.judge(define(other, 500), define(NEW))) == [(1, INVALID_CONTENT, 0)]
    # Whatever it says that it replaces: no REPLACES would make it pass. So it is about no
    # check, and a sound report about the same one is judged as if it stood alone.
    for replaces in (0, 499, 500, END + 1):
        lie = define(other, replaces)
        assert refused(shard.judge(lie)) == [(1, INVALID_CONTENT, 0)]
        for sound in (define(UP, 500), define(held), remove("up", 500)):
            assert refused(shard.judge(lie, sound)) == [(1, INVALID_CONTENT, 0)]
            assert refused(shard.judge(sound, lie)) == [(2, INVALID_CONTENT, 0)]
        late = define(UP, 499)
        assert refused(shard.judge(lie, late)) == [
            (1, INVALID_CONTENT, 0),
            (2, ANOTHER_IN_FORCE, 500),
        ]
    # The bytes in force are no news, and a definition of another identity is one like any.
    for replaces in (0, 500):
        assert shard.judge(define(held, replaces)) == entities.Judged((), {1: 500})
    assert isinstance(shard.judge(define(UP, 500)), entities.Judged)
    # A log that has it all the same is still refused: closings and the audit go by identity.
    with pytest.raises(IllegalFact):
        shard.apply(defined(other, 900, 500))
    assert shard.checks.in_force("up") == defined(held, 500)


@pytest.mark.parametrize(("held", "other"), [OF_ONE_IDENTITY, OF_ONE_IDENTITY[::-1]])
def test_the_identity_of_a_definition_no_longer_in_force_is_free(held: bytes, other: bytes) -> None:
    """Only what is in force is compared: nothing else of the past is kept, and a definition
    may come back after another one too."""
    gone = Shard(defined(held, 500), removed(ONE_IDENTITY, 900, 500))
    replaced = Shard(defined(held, 500), defined(UP, 900, 500))
    for shard, cited in ((gone, ()), (replaced, (900,))):
        verdict = shard.judge(define(other, *cited))
        assert verdict == entities.Judged(((1, fact(other), cited),), {})
        shard.apply(defined(other, 1200, *cited))
        assert shard.checks.in_force("up") == defined(other, 1200, *cited)


@pytest.mark.parametrize(
    "versions",
    [
        # The first 12 digits are the same.
        {18_646_104: "d20ca313401118cf", 16_026_294: "d20ca3134011b687"},
        # The last 10 are.
        {12_972_351: "91dd68894b93a60d", 18_367_790: "6d896e894b93a60d"},
    ],
    ids=["one beginning", "one end"],
)
def test_versions_that_are_the_same_in_part_are_two(versions: dict[int, str]) -> None:
    """Compared in part only, now and then a sound definition would be refused. Both pairs
    were found by a search over the milliseconds."""
    pair = [up_with(resolve_debounce=b'{"ms":%d}' % ms) for ms in versions]
    assert [hashlib.sha256(d).hexdigest()[:16] for d in pair] == list(versions.values())
    for held, other in (pair, pair[::-1]):
        shard = Shard(defined(held, 500))
        verdict = shard.judge(define(other, 500))
        assert verdict == entities.Judged(((1, fact(other), (500,)),), {})
        shard.apply(defined(other, 900, 500))
        assert shard.checks.in_force("up") == defined(other, 900, 500)


# --- a bundle of several reports ------------------------------------------------------------------


@pytest.mark.parametrize("read_up_to", [0, 1999, END, END + 1])
@pytest.mark.parametrize("log_id", [LOG_ID, bytes(16)])
def test_a_bundle_of_no_reports_is_accepted(read_up_to: int, log_id: bytes) -> None:
    """It asks for nothing, so there is nothing that its client could have misread."""
    for shard in (Shard(), Shard(*ENDED_ELSEWHERE)):
        assert shard.judge(read_up_to=read_up_to, log_id=log_id) == entities.Judged((), {})


BUNDLES: dict[str, tuple[Bundle.Report, ...]] = {
    "a replacement": (define(HOT_65, 500),),
    "a removal": (remove("hot", 500),),
    "a first definition": (define(UP),),
    "the same as in force": (define(HOT_60, 500),),
    "a removal of nothing": (remove("up", 500),),
    "three, the second refused": (define(HOT_65, 500), define(b"{"), define(UP)),
}


@pytest.mark.parametrize("bundle", BUNDLES.values(), ids=BUNDLES.keys())
def test_beyond_the_end_nothing_else_is_judged(bundle: tuple[Bundle.Report, ...]) -> None:
    shard = Shard(defined(HOT_60, 500), *ENDED_ELSEWHERE)
    verdict = shard.judge(*bundle, read_up_to=END + 1)
    assert refused(verdict) == [(1, ANOTHER_LOG, 0)]
    # One code for a log that is not the client's, and the text says how it is known.
    assert isinstance(verdict, tuple)
    [longer] = verdict
    assert {str(END), str(END + 1)} <= set(re.findall(r"\d+", longer.text))
    verdict = shard.judge(*bundle, read_up_to=END + 1, log_id=bytes(16))
    assert refused(verdict) == [(1, ANOTHER_LOG, 0)]
    assert isinstance(verdict, tuple)
    [another] = verdict
    assert not {str(END), str(END + 1)} & set(re.findall(r"\d+", another.text))
    # At the end it is judged as if it had not said where it read.
    at_the_end = shard.judge(*bundle)
    if len(bundle) == 3:
        assert refused(at_the_end) == [(2, INVALID_CONTENT, 0)]
    else:
        assert isinstance(at_the_end, entities.Judged)


def test_any_refusal_refuses_the_bundle_and_names_every_refused_report() -> None:
    shard = Shard(defined(HOT_60, 500), defined(CPU_90, 600), *ENDED_ELSEWHERE)
    bundle = [define(UP), define(HOT_65, 499), define(CPU_90), define(b"{"), remove("cpu_high", 1)]
    assert refused(shard.judge(*bundle)) == [
        (2, ANOTHER_IN_FORCE, 500),
        (4, INVALID_CONTENT, 0),
        (5, ENTITY_TWICE, 0),
    ]
    assert refused(shard.judge(*bundle, read_up_to=1199)) == [
        (1, ENDED_SINCE_READ, 1200),
        (2, ANOTHER_IN_FORCE, 500),
        (4, INVALID_CONTENT, 0),
        (5, ENTITY_TWICE, 0),
    ]


def test_what_is_written_and_what_is_so_already_keep_their_places() -> None:
    shard = Shard(defined(HOT_60, 500), defined(CPU_90, 600), defined(NEW, 700))
    verdict = shard.judge(
        define(UP), define(CPU_90), remove("gone", 400), remove("new", 700), define(HOT_65, 500)
    )
    written = (
        (1, fact(UP), ()),
        (4, removal(NEW_IDENTITY), (700,)),
        (5, fact(HOT_65), (500,)),
    )
    assert verdict == entities.Judged(written, {2: 600, 3: 0})


def test_a_report_that_is_not_valid_is_no_second_one_about_its_check() -> None:
    """Whatever made it so, what it would do is not known, so it is about no check. Told of a
    second report (17), a client would look for a fault in the sound one."""
    shard = Shard(defined(HOT_60, 500))
    for sound in (define(HOT_65, 500), define(HOT_60), remove("hot", 500)):
        for lie in (define(b"{"), define(OF_OTHER_SEMANTICS, 500), remove("hot", 0)):
            assert refused(shard.judge(lie, sound)) == [(1, INVALID_CONTENT, 0)]
            assert refused(shard.judge(sound, lie)) == [(2, INVALID_CONTENT, 0)]
            # Between two sound ones it hides neither from the other.
            assert refused(shard.judge(sound, lie, sound)) == [
                (2, INVALID_CONTENT, 0),
                (3, ENTITY_TWICE, 0),
            ]


def test_names_that_differ_by_a_byte_are_two_entities() -> None:
    like = up_with(name=b'"up@"'), up_with(name=b'"Up"')
    verdict = Shard().judge(define(UP), *map(define, like))
    assert isinstance(verdict, entities.Judged)
    assert [event.check for _, event, _ in verdict.written] == ["up", "up@", "Up"]


# Reports about four entities of `_shard`, some for each verdict that a report alone may get.
_SHARD: tuple[Entry, ...] = (
    defined(HOT_60, 500),
    defined(CPU_90, 600),
    defined(UP, 650),
    removed(UP_IDENTITY, 800, 650),
    *ENDED_ELSEWHERE,
)
_ABOUT = {
    "hot": [
        define(HOT_65, 500),
        define(HOT_60),
        define(HOT_70, 499),
        define(HOT_70),
        remove("hot", 500),
        remove("hot", 501),
        remove("hot", 0),
    ],
    "cpu_high": [define(CPU_80, 600), define(CPU_90, 1), remove("cpu_high", 600)],
    "up": [define(UP), define(UP_07, 650), remove("up", 650), remove("up", END + 1)],
    "new": [define(NEW), remove("new", 700)],
    "none": [define(b"{"), define(HOT_65.replace(b":1,", b":true,"), 500)],
}
_ALONE = st.lists(st.sampled_from(sorted(_ABOUT)), min_size=1, max_size=5, unique=True).flatmap(
    lambda names: st.tuples(*(st.sampled_from(_ABOUT[name]) for name in names))
)
_ANY = st.lists(st.sampled_from([one for some in _ABOUT.values() for one in some]), max_size=5)


@settings(max_examples=100, deadline=None)
@given(data=st.data(), read_up_to=st.sampled_from([0, 1199, 1200, END, END + 1]))
def test_the_order_of_a_bundle_s_reports_does_not_change_its_verdict(
    data: st.DataObject, read_up_to: int
) -> None:
    """Each is judged against the state before the bundle, and never against its neighbours.
    Two reports about one entity are told apart by their order alone, and so are only refused
    in any order."""
    bundle = tuple(data.draw(_ALONE))
    other = tuple(data.draw(st.permutations(bundle)))
    shard = Shard(*_SHARD)
    one = shard.judge(*bundle, read_up_to=read_up_to)
    two = shard.judge(*other, read_up_to=read_up_to)

    def _by_report(reports: tuple[Bundle.Report, ...], verdict: Verdict) -> Counter[object]:
        """What each report is answered, without its place."""
        if isinstance(verdict, entities.Judged):
            wrote = [(reports[place - 1], event, cited) for place, event, cited in verdict.written]
            return Counter([*wrote, *((reports[p - 1], lsn) for p, lsn in verdict.known.items())])
        places = [place for place, _, _ in refused(verdict)]
        assert places == sorted(set(places))
        return Counter((reports[place - 1], code, lsn) for place, code, lsn in refused(verdict))

    if read_up_to > END:
        assert refused(one) == refused(two) == [(1, ANOTHER_LOG, 0)]
    else:
        assert _by_report(bundle, one) == _by_report(other, two)
    event("accepted" if isinstance(one, entities.Judged) else "refused")

    drawn = data.draw(_ANY)
    again = data.draw(st.permutations(drawn))
    assert isinstance(shard.judge(*drawn), entities.Judged) == isinstance(
        shard.judge(*again), entities.Judged
    )


# --- the room for definitions --------------------------------------------------------------------

LIMIT = 4 * 16_384


def big(name: str, size: int = 16_384) -> bytes:
    """A definition of exactly `size` bytes."""
    quoted = b'"%s"' % name.encode()
    room = size - len(up_with(name=quoted, matcher=b'{"job":""}'))
    return up_with(name=quoted, matcher=b'{"job":"' + b"x" * room + b'"}')


@pytest.fixture
def nearly_full(monkeypatch: pytest.MonkeyPatch) -> Shard:
    """A limit of four definitions of the greatest size, and three in force at 100, 200, 300.
    The real one takes 2,048, whose bytes take 3 s to parse, and says nothing more."""
    monkeypatch.setattr(defined_checks, "MAX_DEFINITIONS_BYTES", LIMIT)
    return Shard(*(defined(big(f"big_{n}"), n * 100) for n in (1, 2, 3)))


def test_the_bytes_of_all_definitions_have_a_limit(nearly_full: Shard) -> None:
    """The count of checks does not bound the snapshot that each segment begins with: 100,000
    of the greatest size are 1.6 GB. This does, at half a segment."""
    last, small = define(big("last")), define(UP)
    assert isinstance(nearly_full.judge(last), entities.Judged)  # to the last byte
    assert refused(nearly_full.judge(last, small)) == [(2, NO_ROOM, 0)]
    assert refused(nearly_full.judge(small, last)) == [(2, NO_ROOM, 0)]

    nearly_full.apply(defined(big("last"), 400))
    assert refused(nearly_full.judge(small)) == [(1, NO_ROOM, 0)]
    # The same size, and a shorter one, in the place of another.
    same_size = big("big_1").replace(b"0.5", b"0.7")
    assert isinstance(nearly_full.judge(define(same_size, 100)), entities.Judged)
    assert isinstance(nearly_full.judge(define(big("big_1", 16_000), 100)), entities.Judged)


def test_the_limit_of_bytes_counts_the_state_the_bundle_leaves(nearly_full: Shard) -> None:
    nearly_full.apply(defined(big("last"), 400))
    gone, shorter = remove("big_1", 100), define(big("big_2", 16_384 - 145), 200)
    for room in (gone, shorter):  # `UP` is 145 bytes
        assert isinstance(nearly_full.judge(room, define(UP)), entities.Judged)
        assert isinstance(nearly_full.judge(define(UP), room), entities.Judged)
    one_more = define(up_with(threshold=b"0.55"))
    # What makes room is counted first, wherever it stands, and is never the one to blame.
    assert refused(nearly_full.judge(shorter, one_more)) == [(2, NO_ROOM, 0)]
    assert refused(nearly_full.judge(one_more, shorter)) == [(1, NO_ROOM, 0)]
    # What is not written takes no room, and what is gone already makes none.
    assert isinstance(nearly_full.judge(define(big("big_3"))), entities.Judged)
    assert refused(nearly_full.judge(remove("gone", 50), define(UP))) == [(2, NO_ROOM, 0)]


def test_a_longer_definition_in_the_place_of_another_needs_room(nearly_full: Shard) -> None:
    """It is no new name, and it fills the snapshot all the same."""
    nearly_full.apply(defined(big("last", 16_000), 400))
    assert isinstance(nearly_full.judge(define(big("last"), 400)), entities.Judged)
    nearly_full.apply(defined(UP, 500))
    assert refused(nearly_full.judge(define(big("last"), 400))) == [(1, NO_ROOM, 0)]


def test_over_the_limit_of_bytes_a_bundle_may_not_leave_more(nearly_full: Shard) -> None:
    """A log may be over it, written under a higher one. Then what leaves no more bytes than
    there were passes, or nothing could be made shorter but by removing it."""
    nearly_full.apply(defined(big("last"), 400), defined(big("past", 1_000), 500))
    same_size = big("big_1").replace(b"0.5", b"0.7")
    for sound in (define(same_size, 100), define(big("big_1", 16_383), 100), remove("big_1", 100)):
        assert isinstance(nearly_full.judge(sound), entities.Judged)
    assert refused(nearly_full.judge(define(big("past", 1_001), 500))) == [(1, NO_ROOM, 0)]
    assert refused(nearly_full.judge(define(UP))) == [(1, NO_ROOM, 0)]

    # `UP` is 145 bytes: as many leave as come, and one fewer.
    even, short = (define(big("past", 1_000 - size), 500) for size in (145, 144))
    for bundle in ((even, define(UP)), (define(UP), even), (remove("past", 500), define(UP))):
        assert isinstance(nearly_full.judge(*bundle), entities.Judged)
    assert refused(nearly_full.judge(short, define(UP))) == [(2, NO_ROOM, 0)]
    assert refused(nearly_full.judge(define(UP), short)) == [(1, NO_ROOM, 0)]
    # The first that takes more than was left by the others, not the first that grows.
    grows = define(big("past", 1_100), 500)
    shorter = define(big("big_1", 16_284), 100)
    assert isinstance(nearly_full.judge(grows, shorter), entities.Judged)
    assert refused(nearly_full.judge(grows, define(UP), shorter)) == [(2, NO_ROOM, 0)]
    assert refused(nearly_full.judge(define(UP), grows, shorter)) == [(1, NO_ROOM, 0)]


def test_the_bytes_in_force_are_counted_through_every_change() -> None:
    """The count is kept and not summed anew, so each change has to move it. Random
    histories are in tests/test_defined_checks_machine.py."""
    checks = Shard().checks
    assert holds_bytes(checks, 0)
    shard = Shard(defined(UP, 100), defined(big("a", 300), 200), checks=checks)
    assert holds_bytes(checks, 145 + 300)
    shard.apply(defined(big("a", 400), 300, 200))
    assert holds_bytes(checks, 145 + 400)
    shard.apply(defined(big("a", 200), 400, 300))
    assert holds_bytes(checks, 145 + 200)
    shard.apply(removed(UP_IDENTITY, 500, 100))
    assert holds_bytes(checks, 200)

    another = Shard(defined(big("b", 1_000), 100)).checks
    another.restore(checks.snapshot())
    assert holds_bytes(another, 200)
    another.restore({})
    assert holds_bytes(another, 0)


def test_of_two_limits_passed_the_earlier_place_is_named(monkeypatch: pytest.MonkeyPatch) -> None:
    """Both are asked, whichever comes first in the code. The text says which it is."""
    shard = Shard(defined(UP, 100), defined(HOT_60, 200))
    # No room for a name, and for just the bytes of `NEW`.
    monkeypatch.setattr(defined_checks, "MAX_CHECKS", 2)
    monkeypatch.setattr(defined_checks, "MAX_DEFINITIONS_BYTES", len(UP + HOT_60 + NEW))
    new, longer = define(NEW), define(big("hot", len(HOT_60 + NEW) + 1), 200)
    for bundle, limit in (((longer, new), "bytes"), ((new, longer), "checks")):
        verdict = shard.judge(*bundle)
        assert refused(verdict) == [(1, NO_ROOM, 0)]
        assert not isinstance(verdict, entities.Judged)
        assert limit in verdict[0].text


def test_a_replay_asks_no_limit_of_bytes(nearly_full: Shard) -> None:
    """A log written under a higher limit must still be read. The limit of the count is
    asked for in the same way (tests/test_defined_checks.py)."""
    nearly_full.apply(defined(big("last"), 400), defined(big("past"), 500), defined(UP, 600))
    assert nearly_full.checks.in_force("past") == defined(big("past"), 500)
    assert refused(nearly_full.judge(define(NEW))) == [(1, NO_ROOM, 0)]
    assert isinstance(nearly_full.judge(remove("past", 500)), entities.Judged)
    # And the repeat of what is in force asks for no room.
    assert nearly_full.judge(define(UP)) == entities.Judged((), {1: 600})


def test_the_limit_of_bytes_is_half_a_segment() -> None:
    assert defined_checks.MAX_DEFINITIONS_BYTES == 33_554_432 == 64 * 1024 * 1024 // 2


def test_room_is_asked_only_of_a_bundle_that_nothing_else_refuses(nearly_full: Shard) -> None:
    """Told that there is no room, a client would remove a check, send the bundle again and
    only then hear of the rest."""
    nearly_full.apply(defined(big("last"), 400))
    wrong = define(big("big_1", 200), 99)
    assert refused(nearly_full.judge(define(UP), wrong)) == [(2, ANOTHER_IN_FORCE, 100)]
    assert refused(nearly_full.judge(define(UP), define(b"{"))) == [(2, INVALID_CONTENT, 0)]


# --- two kinds of entity --------------------------------------------------------------------------


class Notes:
    """The lifecycle of a second kind of entity, called by its content. None is ever in force."""

    def __init__(self, room: int) -> None:
        self._room = room

    def entity(self, report: Bundle.Report) -> str:
        return report.content.decode()

    def in_force(self, entity: str) -> None:
        del entity

    def says(self, entity: str, report: Bundle.Report) -> bool:
        raise AssertionError(f"{report} is asked for, and {entity} is not in force")

    def event(self, report: Bundle.Report, at: int) -> tuple[Bundle.Fact, tuple[int, ...]]:
        return CheckRemoved(self.entity(report), "a note", at), ()

    def room(self, facts: Sequence[Bundle.Fact]) -> tuple[int, str] | None:
        assert {event.version for event in facts} <= {"a note"}, "asked of another kind's"
        return (self._room, "no room for a note") if len(facts) > self._room else None

    def apply(self, entry: Recorded[Bundle.Fact]) -> None:
        raise AssertionError(f"nothing is applied here: {entry}")


def test_each_kind_of_entity_has_names_and_room_of_its_own(monkeypatch: pytest.MonkeyPatch) -> None:
    """Checks are the only kind there is, so the removal's row stands in for a kind that is
    first reported. The rule reads the table and names no kind."""
    row = replace(BUNDLE_FACTS[REMOVED], entity="note", ends=False)
    monkeypatch.setattr(entities, "BUNDLE_FACTS", {**BUNDLE_FACTS, REMOVED: row})
    monkeypatch.setattr(defined_checks, "MAX_CHECKS", 1)
    shard = Entities({"check": DefinedChecks(), "note": Notes(room=1)})

    def _judge(*reports: Bundle.Report) -> Verdict:
        return shard.judge(Bundle(LOG_ID, END, reports), LOG_ID, END, AT)

    note, other, up, new = remove("up", 0), remove("other", 0), define(UP), define(NEW)
    # One name, and two entities.
    for bundle in ((note, up), (up, note)):
        verdict = _judge(*bundle)
        assert isinstance(verdict, entities.Judged)
        assert [place for place, _, _ in verdict.written] == [1, 2]
    assert refused(_judge(note, up, note)) == [(3, ENTITY_TWICE, 0)]
    # Each kind says where its own room ends, and the places rise.
    assert refused(_judge(note, up, other)) == [(3, NO_ROOM, 0)]
    assert refused(_judge(up, note, new)) == [(3, NO_ROOM, 0)]
    for four in ((up, note, new, other), (note, up, other, new)):
        assert refused(_judge(*four)) == [(3, NO_ROOM, 0), (4, NO_ROOM, 0)]


# --- what the record has no room for ----------------------------------------------------------------


def no_room_in_a_record(verdict: Verdict) -> int | None:
    """The place of the first fact that one record cannot hold, as the log is asked.

    How many facts fit is the log's layout, which the domain does not know. So the verdict
    has all it takes to ask: the facts to be written alone, each with what it cites, which
    has a size too, and its place."""
    assert isinstance(verdict, entities.Judged)
    facts: list[tuple[Bundle.Fact, tuple[int, ...]]] = [(e, c) for _, e, c in verdict.written]
    over = LogWriter.fits(facts)
    return None if over is None else verdict.written[over][0]


def many(first: int, last: int) -> list[bytes]:
    return [big(f"check_{n:03}", 250) for n in range(first, last + 1)]


def test_a_verdict_says_which_fact_a_record_has_no_room_for() -> None:
    definitions = many(1, 258)
    shard = Shard()
    assert no_room_in_a_record(shard.judge(*map(define, definitions[:257]))) is None
    assert no_room_in_a_record(shard.judge(*map(define, definitions))) == 258

    # One in force already is not written, wherever it stands.
    for place in (1, 100, 258):
        shard = Shard(defined(definitions[place - 1], 500))
        assert no_room_in_a_record(shard.judge(*map(define, definitions))) is None
    shard = Shard(defined(definitions[0], 500))
    assert no_room_in_a_record(shard.judge(*map(define, many(1, 260)))) == 259


# --- applied ----------------------------------------------------------------------------------------


def test_the_facts_of_a_verdict_are_those_the_lifecycle_takes() -> None:
    """Written and applied, in their order, they leave what was asked for."""
    shard = Shard(defined(HOT_60, 500), defined(CPU_90, 600), defined(NEW, 700))
    verdict = shard.judge(define(HOT_70, 500), remove("new", 700), define(UP), define(CPU_90))
    assert isinstance(verdict, entities.Judged)
    [hot, new, up] = verdict.written
    assert hot[1].identity == HOT_70_IDENTITY
    shard.apply(defined(HOT_70, 2029, *hot[2]), removed(new[1].identity, 2190, *new[2]))
    shard.apply(defined(UP, 2222, *up[2]))
    assert shard.checks.snapshot() == {
        "cpu_high": defined(CPU_90, 600),
        "hot": defined(HOT_70, 2029, 500),
        "up": defined(UP, 2222),
    }
    assert shard.entities.newest_end == 2190
